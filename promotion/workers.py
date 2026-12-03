# -*- coding: utf-8 -*-
"""
独立推广工作台 4 个并行核心任务 (`promotion/workers.py`)
======================================================
1. `collect_posts`            : 按 `promo_items.keywords` 搜新帖（不截断已拉回评论）
2. `patrol_comments`          : 全量巡逻近 24h 内及未首查评论（按时间排序），客观保存楼中楼并回写公共库
3. `generate_replies`         : 彻底拆分为分支 A（批量初筛→单帖精写，含>=5条增量）与分支 B（独立追问），全量处理且全链路留因
4. `dispatch_replies`         : 先查账号资格 -> 先专用后通用原子领取 -> 领即不可逆永不重发
"""
import inspect
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from common.common_utils import DEFAULT_LOG_DIR
from common.llm_gateway import call_llm_json, render_prompt_template
from common.post_utils import get_unified_post_text
from platforms.harvester_runner import PLATFORM_HARVEST_CONFIGS, harvest_by_keywords
from platforms.xhs_actions import XhsClient, build_xhs_note_url, parse_xhs_note_url
from promotion.config import (
    BATCH_SCREEN_SIZE,
    COLLECT_DOWNLOAD_MEDIA,
    COLLECT_HEADLESS,
    COLLECT_LIMIT,
    COLLECT_TARGET_COMMENTS,
    CONSECUTIVE_FOLDED_LIMIT,
    DISPATCH_HEADLESS,
    DISPATCH_LIMIT,
    INCREMENTAL_COMMENT_MIN_DELTA,
    OBSERVER_USER_DATA_DIR,
    PATROL_HEADLESS,
    PATROL_TARGET_COMMENTS,
    PATROL_WINDOW_HOURS,
    PLATFORM,
    POSTER_ACCOUNTS,
    POST_BODY_MAX_CHARS,
    REPLY_MODEL_GROUP,
    SCREEN_MODEL_GROUP,
    SEARCH_SORT,
)
from promotion.safety_gate import check_comment_safety
from promotion.store import PromoStore, make_action

BATCH_SCREEN_PROMPT_REL = "promotion/batch_screen.md"
DEEP_REPLY_PROMPT_REL = "promotion/reply_post_and_comments.md"
FOLLOWUP_PROMPT_REL = "promotion/reply_followup.md"

_PLATFORM_LABELS = {"xiaohongshu": "小红书", "zhihu": "知乎", "x": "X", "reddit": "Reddit"}
_ACCOUNT_ISSUE_CODES = frozenset({"ACCOUNT_OFFLINE", "LOCK_TIMEOUT", "RISK_CONTROL_BLOCKED", "SUBMIT_BUTTON_NOT_FOUND"})


def _get_logger() -> logging.Logger:
    logger = logging.getLogger("promotion")
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        try:
            DEFAULT_LOG_DIR.mkdir(parents=True, exist_ok=True)
            fh = RotatingFileHandler(
                DEFAULT_LOG_DIR / "promotion.log",
                maxBytes=1024 * 1024,
                backupCount=3,
                encoding="utf-8",
            )
            fh.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
            logger.addHandler(fh)
        except Exception:
            pass
    return logger


def _norm_dir(path_str: str) -> str:
    raw = str(path_str or "").strip()
    return os.path.normcase(os.path.abspath(str(Path(raw).expanduser()))) if raw else ""


def resolve_xhs_note_url(
    post_url: str,
    post_id: str = "",
    platform_extra: Optional[Dict[str, Any]] = None,
) -> str:
    raw_url = str(post_url or "").strip()
    extra = platform_extra or {}
    uid_id, uid_tok, uid_src = parse_xhs_note_url(raw_url)
    nid = str(post_id or uid_id).strip()
    tok = str(extra.get("xsec_token") or uid_tok).strip()
    src = str(extra.get("xsec_source") or uid_src or "pc_search").strip()
    if raw_url.startswith("http") and ("xsec_token=" in raw_url or not tok):
        return raw_url
    return build_xhs_note_url(nid, xsec_token=tok, xsec_source=src) if nid else raw_url


def _invoke_llm(
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]],
    prompt: str,
    prompt_meta: Dict[str, str],
    *,
    preset_model_group: str,
    task_label: str,
) -> Optional[Dict[str, Any]]:
    if llm_fn is None:
        data, _trace = call_llm_json(
            prompt,
            prompt_meta=prompt_meta,
            model=None,
            preset_model_group=preset_model_group,
            expected_type=dict,
            schema_retries=2,
            timeout=180,
            task_label=task_label,
        )
        return data if isinstance(data, dict) else None
    try:
        param_count = len(inspect.signature(llm_fn).parameters)
    except Exception:
        param_count = 1
    return llm_fn(prompt, prompt_meta) if param_count >= 2 else llm_fn(prompt)


# ==============================================================================
# 任务 1：按选品库上游 keywords 搜帖（collect_posts）
# ==============================================================================
def collect_posts(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    keywords: Optional[Sequence[str]] = None,
    item_ids: Optional[Sequence[str]] = None,
    limit: int = COLLECT_LIMIT,
    max_comments: int = COLLECT_TARGET_COMMENTS,
    sort: str = SEARCH_SORT,
    download_media: bool = COLLECT_DOWNLOAD_MEDIA,
    headless: bool = COLLECT_HEADLESS,
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """直接读取上游在 `promo_items.keywords` 中填入的搜索词拉帖入公共原帖库（不对已拉回评论截断）。"""
    target_kws = (
        [str(k).strip() for k in keywords if str(k).strip()]
        if keywords
        else store.get_active_keywords(item_ids=item_ids)
    )
    if not target_kws:
        return {
            "ok": False,
            "message": "选品库 (promo_items) 中没有启用商品的搜索关键词 (keywords)，请先由上游填入后再拉取",
        }

    p_cfgs = {k: dict(v) for k, v in PLATFORM_HARVEST_CONFIGS.items()}
    xhs_cfg = dict(p_cfgs.get("xiaohongshu") or {})
    if observer_user_data_dir:
        xhs_cfg["burner_user_data_dir"] = observer_user_data_dir
    xhs_cfg["max_comments"] = int(max_comments)
    xhs_cfg["headless"] = bool(headless)
    xhs_cfg["sort"] = str(sort or SEARCH_SORT)
    p_cfgs["xiaohongshu"] = xhs_cfg

    eff_harvest = harvest_fn or harvest_by_keywords
    res = eff_harvest(
        target_kws,
        platforms=[str(platform or PLATFORM).strip().lower()],
        per_platform_limit=max(1, int(limit)),
        hours_back=0,
        fetch_comments=True,
        fetch_external_links=False,
        download_media=download_media,
        save_to_mongo=True,
        collection_name=store.raw_posts_name,
        platform_configs=p_cfgs,
    )

    p_health = res.get("platform_health") or {}
    has_critical = any(
        isinstance(h, dict) and str(h.get("health_status") or "").lower() == "critical"
        for h in p_health.values()
    )
    res["ok"] = not bool(res.get("platform_errors")) and not has_critical
    if not res["ok"] and not res.get("message"):
        alerts = res.get("ops_alerts") or []
        res["message"] = "; ".join(str(a) for a in alerts[:3]) or "平台拉取异常或观察账号处于冷却/风控状态"
    return {k: v for k, v in res.items() if k != "posts"}


# ==============================================================================
# 任务 2：观察号全量巡逻验存 + 客观保存子回复 + 同步公共库（patrol_comments）
# ==============================================================================
def patrol_comments(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    window_hours: int = PATROL_WINDOW_HOURS,
    max_comments: int = PATROL_TARGET_COMMENTS,
    headless: bool = PATROL_HEADLESS,
    now_ts: Optional[int] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    全量巡逻近 N 小时（默认 24 小时）内发出及尚未首查的已发评论（按发送时间倒序，不截断）：
    1. 严禁发评账号目录与观察号目录相同；
    2. 客观保存挂在我方评论下的全部楼中楼子回复（含我方自己的回复，不做过滤）；
    3. 把本趟访问顺带拉回的最新评论列表与帖子详情同步更新回公共原帖库。
    """
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    client = xhs_client or XhsClient()
    logger = _get_logger()

    observer_norm = _norm_dir(observer_user_data_dir)
    poster_dirs = {
        str(acc.get("account_id") or ""): _norm_dir(str(acc.get("user_data_dir") or ""))
        for acc in poster_accounts
    }

    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "checked": 0,
        "visible": 0,
        "folded": 0,
        "inconclusive": 0,
        "synced_raw_posts": 0,
        "errors": [],
        "details": [],
    }
    synced_post_keys: set[str] = set()

    for post, action in store.find_actions_to_patrol(plat, window_hours=window_hours, now_ts=now):
        aid = str(action.get("sent_by_account") or "")
        if observer_norm and poster_dirs.get(aid) and observer_norm == poster_dirs[aid]:
            msg = f"严禁使用发评账号 ({aid}) 同目录自我巡逻，请改用独立观察号"
            summary["errors"].append(msg)
            summary["inconclusive"] += 1
            summary["details"].append(
                {
                    "post_key": post["post_key"],
                    "action_id": action["action_id"],
                    "account_id": aid,
                    "verdict": "inconclusive",
                    "error_code": "SELF_VERIFY_FORBIDDEN",
                    "message": msg,
                }
            )
            continue

        note_url = resolve_xhs_note_url(
            post.get("post_url", ""),
            post_id=post.get("post_id", ""),
            platform_extra=post.get("platform_extra"),
        )
        v_res = client.verify_comment_visible(
            note_url,
            comment_id=action.get("sent_comment_id", ""),
            expected_text=action.get("text", ""),
            reply_to_comment_id=action.get("target_comment_id", "") if action.get("target_type") == "comment" else "",
            viewer_user_data_dir=observer_user_data_dir,
            max_comments=max(1, int(max_comments)),
            headless=headless,
        )
        summary["checked"] += 1
        verdict = str(v_res.get("verdict") or "inconclusive")
        likes = int(v_res.get("likes") or 0)
        sub_replies = list(v_res.get("sub_replies") or [])
        err_msg = str(v_res.get("message") or "")
        err_code = str(v_res.get("error_code") or "")

        rec = store.save_patrol_result(
            post["post_key"],
            action["action_id"],
            verdict=verdict,
            likes=likes,
            raw_sub_replies=sub_replies,
            error_message=err_msg if verdict != "visible" else "",
            now_ts=now,
        )
        vis = str(rec.get("visibility") or "inconclusive")

        # 顺手将拉回的新评论与最新帖子详情非破坏性合并回公共原帖库
        all_comments = v_res.get("all_comments") or []
        note_detail = v_res.get("note_detail")
        if all_comments or note_detail:
            if store.sync_patrol_snapshot_to_raw_posts(post, all_comments=all_comments, note_detail=note_detail):
                if post["post_key"] not in synced_post_keys:
                    synced_post_keys.add(post["post_key"])
                    summary["synced_raw_posts"] += 1

        if vis == "visible":
            summary["visible"] += 1
        elif vis == "folded":
            summary["folded"] += 1
            logger.warning(f"[{plat}:{aid}] 巡逻发现评论被折叠 post={post['post_key']}: {err_msg}")
        else:
            summary["inconclusive"] += 1

        summary["details"].append(
            {
                "post_key": post["post_key"],
                "action_id": action["action_id"],
                "account_id": aid,
                "visibility": vis,
                "likes": likes,
                "thread_replies_count": int(rec.get("thread_replies_count") or 0),
                "error_code": err_code,
                "message": err_msg,
            }
        )

    return summary


# ==============================================================================
# 候选商品直白匹配（无魔法打分）
# ==============================================================================
def match_candidate_items(
    raw_post: Optional[Dict[str, Any]],
    linked_item_ids: Sequence[str],
    enabled_items: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    selected: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    by_id = {it["item_id"]: it for it in enabled_items}

    for lid in linked_item_ids:
        if lid in by_id and lid not in seen_ids:
            seen_ids.add(lid)
            selected.append(by_id[lid])

    if raw_post is None:
        return selected

    meta = raw_post.get("metadata") or {}
    pextra = meta.get("platform_extra") or {}
    content_obj = raw_post.get("content") or {}
    search_kws = {str(x or "").strip().lower() for x in (pextra.get("search_keywords") or []) if str(x or "").strip()}
    comments_text = " ".join(str(c.get("content") or "") for c in (raw_post.get("comments") or []) if isinstance(c, dict))
    haystack = " ".join(
        [
            get_unified_post_text(raw_post, include_comments=False),
            " ".join(str(t) for t in (content_obj.get("hashtags") or [])),
            " ".join(search_kws),
            comments_text,
        ]
    ).lower()

    for item in enabled_items:
        iid = item["item_id"]
        if iid in seen_ids:
            continue
        for kw in item.get("keywords") or []:
            k = str(kw or "").strip().lower()
            if not k:
                continue
            if k in search_kws or k in haystack:
                seen_ids.add(iid)
                selected.append(item)
                break

    return selected


def _build_item_cards_view(candidates: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [
        {
            "item_id": it["item_id"],
            "名称": it["title"],
            "价格": f"{it['price']:g}元" if it.get("price") is not None else "未填数字价",
            "价格与门槛说明": it.get("price_desc", ""),
            "核心卖点": it.get("summary", ""),
            "操作与使用详情": it.get("detail", ""),
            "是否备有图片": bool(it.get("images")),
        }
        for it in candidates
    ]


# ==============================================================================
# 任务 3 分支 A：全量新帖 + >=5条新增评论增量 -> 批量初筛 -> 单帖精写（全留因）
# ==============================================================================
def generate_post_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    batch_size: int = BATCH_SCREEN_SIZE,
    incremental_min_delta: int = INCREMENTAL_COMMENT_MIN_DELTA,
    now_ts: Optional[int] = None,
    screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """
    分支 A（独立处理原帖与原帖网友评论）：
    - 全量拉取未处理新帖与新增评论 >= 5 条的老帖；
    - 阶段 1：按批打包调 `batch_screen.md`（low 组）初筛，无论过与不过均落库保存原因；
    - 阶段 2：仅初筛通过的单帖调 `reply_post_and_comments.md`（medium 组）精写，产出通用动作（`designated_account=""`）并保留全部采纳/跳过原因。
    """
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    enabled_items = store.list_items(enabled_only=True, limit=200)
    if not enabled_items:
        return {"ok": False, "message": "promo_items 中没有已启用的待推广标的，请先运行 select_items.py 添加"}

    work_list = store.find_posts_for_branch_a(source=plat, incremental_min_delta=incremental_min_delta)
    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "posts_scanned": len(work_list),
        "screen_batches": 0,
        "screen_passed": 0,
        "screen_rejected": 0,
        "actions_created": 0,
        "actions_ready": 0,
        "actions_failed": 0,
        "posts_skipped": 0,
        "llm_errors": 0,
    }

    screen_queue: List[Dict[str, Any]] = []
    for work in work_list:
        raw_post = work["raw_post"]
        promo_post = work["promo_post"]
        is_incremental = bool(work["is_incremental"])
        delta_comments = int(work["delta_comments"])

        src = str(raw_post.get("source") or plat).strip().lower()
        pid = str(raw_post.get("post_id") or "").strip()
        meta = raw_post.get("metadata") or {}
        content_obj = raw_post.get("content") or {}
        post_url = str(meta.get("url") or (promo_post or {}).get("post_url") or "")
        post_title = str(content_obj.get("title") or (promo_post or {}).get("post_title") or "")
        post_body = get_unified_post_text(raw_post, include_comments=False).strip()
        pextra = dict(meta.get("platform_extra") or (promo_post or {}).get("platform_extra") or {})
        raw_comments = [c for c in (raw_post.get("comments") or []) if isinstance(c, dict)]
        cmt_count = len(raw_comments)

        post_meta = {
            "source": src,
            "post_id": pid,
            "post_key": f"{src}:{pid}",
            "post_url": post_url,
            "post_title": post_title,
            "platform_extra": pextra,
        }

        existing_actions = list((promo_post or {}).get("actions") or [])
        existing_targets = {
            (a.get("target_type"), a.get("target_comment_id") or "")
            for a in existing_actions
            if a.get("status") in ("ready", "claimed", "sent")
        }
        our_comment_ids = {a.get("sent_comment_id") for a in existing_actions if a.get("sent_comment_id")}
        skipped_ids = set((promo_post or {}).get("skipped_target_ids") or [])
        has_prior_valid = any(a.get("status") != "failed" for a in existing_actions)

        targets_to_judge: List[Dict[str, Any]] = []
        judge_cids: set[str] = set()
        for c in raw_comments:
            cid = str(c.get("reply_id") or "").strip()
            content = str(c.get("content") or "").strip()
            if not cid or not content:
                continue
            if ("comment", cid) in existing_targets or cid in skipped_ids or cid in our_comment_ids or cid in judge_cids:
                continue
            judge_cids.add(cid)
            targets_to_judge.append(
                {
                    "comment_id": cid,
                    "网友昵称": str(c.get("author_name") or ""),
                    "评论内容": content,
                    "点赞数": int(c.get("likes") or 0),
                }
            )

        if not post_body:
            can_comment_post, post_deny_reason = False, "主帖正文为空"
        elif bool(pextra.get("is_commercial")):
            can_comment_post, post_deny_reason = False, "商业或带货推广主帖跳过评论主帖"
        elif ("post", "") in existing_targets:
            can_comment_post, post_deny_reason = False, "此前已针对主帖生成或发送过评论"
        elif "__post__" in skipped_ids:
            can_comment_post, post_deny_reason = False, "此前已判定主帖无需回复"
        else:
            can_comment_post, post_deny_reason = True, ""

        candidates = match_candidate_items(raw_post, [], enabled_items)

        if (not can_comment_post and not targets_to_judge) or not candidates:
            if not can_comment_post and not targets_to_judge:
                reason = post_deny_reason or "无新增待判断目标"
            else:
                reason = "待推广选品关键词与本帖文本均未产生匹配"
            store.save_deep_gen_result(
                post_meta,
                scan_status="matched" if has_prior_valid else "skipped",
                scan_note=reason,
                comments_count=cmt_count,
                skipped_target_ids=list(judge_cids) + (["__post__"] if can_comment_post else []),
                decision_logs=[
                    {
                        "at": now,
                        "stage": "pre_check",
                        "target_type": "post",
                        "target_comment_id": "",
                        "passed": False,
                        "reason": reason,
                    }
                ],
                now_ts=now,
            )
            if not has_prior_valid:
                summary["posts_skipped"] += 1
            continue

        screen_queue.append(
            {
                "post_meta": post_meta,
                "post_title": post_title,
                "post_body": post_body,
                "pextra": pextra,
                "raw_comments": raw_comments,
                "cmt_count": cmt_count,
                "is_incremental": is_incremental,
                "delta_comments": delta_comments,
                "existing_actions": existing_actions,
                "existing_targets": existing_targets,
                "our_comment_ids": our_comment_ids,
                "has_prior_valid": has_prior_valid,
                "targets_to_judge": targets_to_judge,
                "judge_cids": judge_cids,
                "can_comment_post": can_comment_post,
                "post_deny_reason": post_deny_reason,
                "candidates": candidates,
            }
        )

    # 阶段 1：批量初筛
    deep_queue: List[Dict[str, Any]] = []
    eff_batch = max(1, int(batch_size))
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")

    for start_idx in range(0, len(screen_queue), eff_batch):
        batch = screen_queue[start_idx : start_idx + eff_batch]
        batch_view = [
            {
                "post_key": ctx["post_meta"]["post_key"],
                "是否增量重扫": ctx["is_incremental"],
                "本次新增评论数": ctx["delta_comments"],
                "是否允许评论主帖": ctx["can_comment_post"],
                "帖子标题": ctx["post_title"] or "（无标题）",
                "帖子正文": ctx["post_body"][:POST_BODY_MAX_CHARS],
                "待判断网友评论": [{"comment_id": t["comment_id"], "评论内容": t["评论内容"]} for t in ctx["targets_to_judge"]],
                "候选待推广标的摘要": [
                    {"item_id": it["item_id"], "名称": it["title"], "核心卖点": it.get("summary", "")}
                    for it in ctx["candidates"]
                ],
            }
            for ctx in batch
        ]
        prompt, prompt_meta = render_prompt_template(
            BATCH_SCREEN_PROMPT_REL,
            {
                "PLATFORM_NAME": plat_name,
                "POSTS_BATCH_JSON": json.dumps(batch_view, ensure_ascii=False, indent=2),
            },
        )
        summary["screen_batches"] += 1
        parsed = _invoke_llm(
            screen_llm_fn,
            prompt,
            prompt_meta,
            preset_model_group=SCREEN_MODEL_GROUP,
            task_label="promo_batch_screen",
        )
        if not isinstance(parsed, dict) or not isinstance(parsed.get("results"), list):
            summary["llm_errors"] += 1
            continue

        result_by_key = {
            str(r.get("post_key") or "").strip(): r
            for r in parsed["results"]
            if isinstance(r, dict) and r.get("post_key")
        }

        for ctx in batch:
            pk = ctx["post_meta"]["post_key"]
            res_entry = result_by_key.get(pk)
            if res_entry is None:
                # 缺失条目保持 Fail-Closed，等待下次重筛
                continue
            worth = bool(res_entry.get("worth_deep_gen"))
            s_reason = str(res_entry.get("reason") or "").strip() or ("初筛认为存在可回复需求" if worth else "初筛认为暂无有效需求")
            skip_ids_on_reject = list(ctx["judge_cids"]) + (["__post__"] if ctx["can_comment_post"] else [])

            store.save_batch_screen_result(
                ctx["post_meta"],
                passed=worth,
                reason=s_reason,
                comments_count=ctx["cmt_count"],
                is_incremental=ctx["is_incremental"],
                new_comments_count=ctx["delta_comments"],
                skipped_target_ids=() if worth else skip_ids_on_reject,
                now_ts=now,
            )
            if worth:
                summary["screen_passed"] += 1
                deep_queue.append(ctx)
            else:
                summary["screen_rejected"] += 1
                if not ctx["has_prior_valid"]:
                    summary["posts_skipped"] += 1

    # 阶段 2：单帖精写（仅初筛通过的帖子进入）
    for ctx in deep_queue:
        existing_actions = ctx["existing_actions"]
        our_comment_ids = ctx["our_comment_ids"]
        judge_cids = ctx["judge_cids"]
        context_lines: List[str] = []
        for a in existing_actions:
            if a.get("status") != "failed":
                context_lines.append(f"- [我方过往发言 ({a.get('target_type')})] {a.get('text')}")
        for c in ctx["raw_comments"]:
            cid = str(c.get("reply_id") or "")
            if cid in our_comment_ids or cid not in judge_cids:
                context_lines.append(f"- [{c.get('author_name') or '网友'}] {c.get('content') or ''}")
        existing_ctx = "\n".join(context_lines) if context_lines else "暂无其他参考评论"

        prompt, prompt_meta = render_prompt_template(
            DEEP_REPLY_PROMPT_REL,
            {
                "PLATFORM_NAME": plat_name,
                "POST_TITLE": ctx["post_title"] or "（无标题）",
                "POST_BODY": ctx["post_body"][:POST_BODY_MAX_CHARS],
                "CAN_COMMENT_POST": "是" if ctx["can_comment_post"] else f"否（{ctx['post_deny_reason']}）",
                "EXISTING_COMMENTS_CONTEXT": existing_ctx,
                "TARGETS_TO_JUDGE_JSON": json.dumps(ctx["targets_to_judge"], ensure_ascii=False, indent=2),
                "CANDIDATE_ITEMS_JSON": json.dumps(_build_item_cards_view(ctx["candidates"]), ensure_ascii=False, indent=2),
            },
        )
        parsed = _invoke_llm(
            reply_llm_fn,
            prompt,
            prompt_meta,
            preset_model_group=REPLY_MODEL_GROUP,
            task_label="promo_deep_reply",
        )
        if not isinstance(parsed, dict) or not isinstance(parsed.get("replies"), list):
            # 精写异常同样 Fail-Closed：不写 comments_count_at_scan，下次重扫可继续补全
            summary["llm_errors"] += 1
            continue

        cand_by_id = {it["item_id"]: it for it in ctx["candidates"]}
        generated_actions: List[Dict[str, Any]] = []
        decision_logs: List[Dict[str, Any]] = []
        handled_targets: set[Tuple[str, str]] = set()
        ready_cnt = 0

        for raw_rep in parsed.get("replies") or []:
            if not isinstance(raw_rep, dict):
                continue
            ttype = str(raw_rep.get("target_type") or "").strip()
            tcid = str(raw_rep.get("target_comment_id") or "").strip() if ttype == "comment" else ""
            text = str(raw_rep.get("text") or "").strip()
            picked_id = str(raw_rep.get("item_id") or "").strip()
            reason = str(raw_rep.get("reason") or "").strip()
            if not text:
                continue

            if ttype == "post":
                if not ctx["can_comment_post"]:
                    continue
                tkey = ("post", "")
                target_author, target_text = "", ""
            elif ttype == "comment":
                if not tcid or tcid not in judge_cids:
                    continue
                tkey = ("comment", tcid)
                matched_entry = next((e for e in ctx["targets_to_judge"] if e["comment_id"] == tcid), {})
                target_author = str(matched_entry.get("网友昵称") or "")
                target_text = str(matched_entry.get("评论内容") or "")
            else:
                continue

            if tkey in handled_targets or tkey in ctx["existing_targets"]:
                continue

            matched_item = cand_by_id.get(picked_id)
            if matched_item is None and len(ctx["candidates"]) == 1:
                matched_item = ctx["candidates"][0]
            if matched_item is None:
                continue

            safety = check_comment_safety(text)
            use_images = raw_rep.get("use_images", False)
            attached_imgs = list(matched_item.get("images") or []) if (matched_item.get("images") and use_images is True) else []
            act = make_action(
                item_id=matched_item["item_id"],
                target_type=ttype,
                target_comment_id=tcid,
                target_comment_author=target_author,
                target_comment_text=target_text,
                parent_action_id="",
                designated_account="",  # 分支 A 通用评论，所有健康发评号都可领取
                text=text,
                images=attached_imgs,
                reason=reason,
                status="ready" if safety["passed"] else "failed",
                error_code="" if safety["passed"] else "SAFETY_GATE_REJECTED",
                error_message="; ".join(safety["violations"]) if not safety["passed"] else "",
            )
            generated_actions.append(act)
            handled_targets.add(tkey)
            decision_logs.append(
                {
                    "at": now,
                    "stage": "deep_gen",
                    "target_type": ttype,
                    "target_comment_id": tcid,
                    "passed": bool(safety["passed"]),
                    "reason": reason if safety["passed"] else f"安全门禁拦截: {act['error_message']}",
                }
            )
            if safety["passed"]:
                ready_cnt += 1
                summary["actions_ready"] += 1
            else:
                summary["actions_failed"] += 1

        skip_reason_map: Dict[Tuple[str, str], str] = {}
        for sk in parsed.get("skipped_targets") or []:
            if not isinstance(sk, dict):
                continue
            st_type = "comment" if str(sk.get("target_type") or "").strip() == "comment" else "post"
            st_cid = str(sk.get("target_comment_id") or "").strip() if st_type == "comment" else ""
            skip_reason_map[(st_type, st_cid)] = str(sk.get("reason") or "").strip()

        post_decision_reason = str(parsed.get("post_decision_reason") or "").strip()
        new_skipped_ids: List[str] = []
        for cid in judge_cids:
            if ("comment", cid) not in handled_targets:
                new_skipped_ids.append(cid)
                decision_logs.append(
                    {
                        "at": now,
                        "stage": "deep_gen",
                        "target_type": "comment",
                        "target_comment_id": cid,
                        "passed": False,
                        "reason": skip_reason_map.get(("comment", cid)) or post_decision_reason or "大模型判定无需回复该评论",
                    }
                )
        if ctx["can_comment_post"] and ("post", "") not in handled_targets:
            new_skipped_ids.append("__post__")
            decision_logs.append(
                {
                    "at": now,
                    "stage": "deep_gen",
                    "target_type": "post",
                    "target_comment_id": "",
                    "passed": False,
                    "reason": skip_reason_map.get(("post", "")) or post_decision_reason or "大模型判定无需评论主帖",
                }
            )

        if post_decision_reason:
            decision_logs.append(
                {
                    "at": now,
                    "stage": "deep_gen_summary",
                    "target_type": "post",
                    "target_comment_id": "",
                    "passed": ready_cnt > 0,
                    "reason": post_decision_reason,
                }
            )

        scan_note = post_decision_reason or (f"已精写 {ready_cnt} 条待发评论" if ready_cnt > 0 else "大模型精写判断暂不回复")
        before_cnt = len(existing_actions)
        saved = store.save_deep_gen_result(
            ctx["post_meta"],
            scan_status="matched" if (ready_cnt > 0 or ctx["has_prior_valid"]) else "skipped",
            scan_note=scan_note,
            comments_count=ctx["cmt_count"],
            new_actions=generated_actions,
            skipped_target_ids=new_skipped_ids,
            decision_logs=decision_logs,
            now_ts=now,
        )
        summary["actions_created"] += max(0, len(saved.get("actions") or []) - before_cnt)
        if ready_cnt == 0 and not ctx["has_prior_valid"]:
            summary["posts_skipped"] += 1

    return summary


# ==============================================================================
# 任务 3 分支 B：独立追问回复（基于客观保存的楼中楼完整对话，绑定原发送账号）
# ==============================================================================
def generate_followup_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    now_ts: Optional[int] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """
    分支 B（独立处理针对我方评论的追问）：
    - 使用独立提示词 `reply_followup.md`；
    - 传入巡逻客观保留的全部楼中楼对话（含我方自己的过往回复）；
    - 无论回否皆在 `decision_logs` 中留存原因；决定回复的动作锁定 `designated_account = 原评论发送账号`。
    """
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    enabled_items = store.list_items(enabled_only=True, limit=200)
    item_by_id = {it["item_id"]: it for it in enabled_items}
    work_list = store.find_followups_for_branch_b(source=plat)
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")

    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "followups_scanned": len(work_list),
        "actions_ready": 0,
        "actions_failed": 0,
        "followups_skipped": 0,
        "llm_errors": 0,
    }

    for fw in work_list:
        pk = fw["post_key"]
        promo_post = fw["promo_post"]
        raw_post = fw.get("raw_post")
        parent_action = fw["parent_action"]
        new_reply = fw["new_reply"]
        full_thread = fw["full_thread"]
        cid = str(new_reply.get("comment_id") or "").strip()

        linked_item = item_by_id.get(parent_action.get("item_id", ""))
        if linked_item is None:
            summary["followups_skipped"] += 1
            store.save_followup_result(
                pk,
                handled_comment_id=cid,
                new_action=None,
                decision_log={
                    "at": now,
                    "stage": "followup",
                    "target_type": "comment",
                    "target_comment_id": cid,
                    "passed": False,
                    "reason": "原推荐商品已停用或删除，跳过追问",
                },
                now_ts=now,
            )
            continue

        our_comment_ids = {a.get("sent_comment_id") for a in (promo_post.get("actions") or []) if a.get("sent_comment_id")}
        conversation_view: List[Dict[str, Any]] = [
            {
                "发言身份": "我方原发评论（楼层起点）",
                "comment_id": parent_action.get("sent_comment_id", ""),
                "内容": parent_action.get("text", ""),
                "时间": int(parent_action.get("sent_at") or 0),
            }
        ]
        for sub in full_thread:
            sub_cid = str(sub.get("comment_id") or "")
            conversation_view.append(
                {
                    "发言身份": "我方后续回复" if sub_cid in our_comment_ids else "网友回复",
                    "comment_id": sub_cid,
                    "作者昵称": sub.get("author_name", ""),
                    "内容": sub.get("content", ""),
                    "点赞数": int(sub.get("likes") or 0),
                    "时间": int(sub.get("create_time") or 0),
                }
            )

        post_title = str(promo_post.get("post_title") or "")
        post_body = get_unified_post_text(raw_post, include_comments=False).strip() if raw_post else ""

        prompt, prompt_meta = render_prompt_template(
            FOLLOWUP_PROMPT_REL,
            {
                "PLATFORM_NAME": plat_name,
                "POST_TITLE": post_title or "（无标题）",
                "POST_BODY": post_body[:POST_BODY_MAX_CHARS] if post_body else "（原帖正文未附带）",
                "ITEM_INFO_JSON": json.dumps(_build_item_cards_view([linked_item])[0], ensure_ascii=False, indent=2),
                "THREAD_CONVERSATION_JSON": json.dumps(conversation_view, ensure_ascii=False, indent=2),
                "NEW_REPLY_JSON": json.dumps(
                    {
                        "comment_id": cid,
                        "作者昵称": new_reply.get("author_name", ""),
                        "评论内容": new_reply.get("content", ""),
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
            },
        )

        parsed = _invoke_llm(
            followup_llm_fn,
            prompt,
            prompt_meta,
            preset_model_group=REPLY_MODEL_GROUP,
            task_label="promo_followup_reply",
        )
        if not isinstance(parsed, dict) or "should_reply" not in parsed:
            # 接口失败不标记已处理，留到下轮自动重试
            summary["llm_errors"] += 1
            continue

        should_reply = bool(parsed.get("should_reply"))
        text = str(parsed.get("text") or "").strip()
        reason = str(parsed.get("reason") or "").strip()

        if should_reply and text:
            safety = check_comment_safety(text)
            act = make_action(
                item_id=linked_item["item_id"],
                target_type="comment",
                target_comment_id=cid,
                target_comment_author=str(new_reply.get("author_name") or ""),
                target_comment_text=str(new_reply.get("content") or ""),
                parent_action_id=parent_action.get("action_id", ""),
                designated_account=parent_action.get("sent_by_account", ""),  # 追问固定交回原账号发送
                text=text,
                images=[],
                reason=reason,
                status="ready" if safety["passed"] else "failed",
                error_code="" if safety["passed"] else "SAFETY_GATE_REJECTED",
                error_message="; ".join(safety["violations"]) if not safety["passed"] else "",
            )
            store.save_followup_result(
                pk,
                handled_comment_id=cid,
                new_action=act,
                decision_log={
                    "at": now,
                    "stage": "followup",
                    "target_type": "comment",
                    "target_comment_id": cid,
                    "passed": bool(safety["passed"]),
                    "reason": reason if safety["passed"] else f"安全门禁拦截: {act['error_message']}",
                },
                now_ts=now,
            )
            if safety["passed"]:
                summary["actions_ready"] += 1
            else:
                summary["actions_failed"] += 1
        else:
            summary["followups_skipped"] += 1
            store.save_followup_result(
                pk,
                handled_comment_id=cid,
                new_action=None,
                decision_log={
                    "at": now,
                    "stage": "followup",
                    "target_type": "comment",
                    "target_comment_id": cid,
                    "passed": False,
                    "reason": reason or "大模型判定该追问无需继续回复",
                },
                now_ts=now,
            )

    return summary


def generate_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    batch_size: int = BATCH_SCREEN_SIZE,
    incremental_min_delta: int = INCREMENTAL_COMMENT_MIN_DELTA,
    now_ts: Optional[int] = None,
    screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """统一运行分支 A（原帖批量初筛→单帖精写）与分支 B（追问独立生成）。"""
    branch_a = generate_post_replies(
        store,
        platform=platform,
        batch_size=batch_size,
        incremental_min_delta=incremental_min_delta,
        now_ts=now_ts,
        screen_llm_fn=screen_llm_fn,
        reply_llm_fn=reply_llm_fn,
    )
    branch_b = generate_followup_replies(
        store,
        platform=platform,
        now_ts=now_ts,
        followup_llm_fn=followup_llm_fn or reply_llm_fn,
    )
    return {
        "ok": bool(branch_a.get("ok")) and bool(branch_b.get("ok")),
        "platform": str(platform or PLATFORM).strip().lower(),
        "post_branch": branch_a,
        "followup_branch": branch_b,
        "actions_created": int(branch_a.get("actions_created") or 0) + int(branch_b.get("actions_ready") or 0) + int(branch_b.get("actions_failed") or 0),
        "actions_ready": int(branch_a.get("actions_ready") or 0) + int(branch_b.get("actions_ready") or 0),
        "actions_failed": int(branch_a.get("actions_failed") or 0) + int(branch_b.get("actions_failed") or 0),
        "llm_errors": int(branch_a.get("llm_errors") or 0) + int(branch_b.get("llm_errors") or 0),
    }


# ==============================================================================
# 任务 4：极简安全发评（先查资格 -> 先专用后通用 -> 领即不可逆锁定，永不重发）
# ==============================================================================
def dispatch_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    limit: int = DISPATCH_LIMIT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    dry_run: bool = False,
    headless: bool = DISPATCH_HEADLESS,
    now_ts: Optional[int] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """
    消耗待发评论队列（最高安全准则）：
    1. 先逐个检查账号资格（停用或连续折叠 >= N 直接跳过）；
    2. 每个有资格账号优先领「专属于自己」的追问回复，再领「通用」待发评论；
    3. 一旦领走立即锁为 `claimed`，发成功转 `sent`，无论掉线、风控还是断电**绝不退回 `ready`**，彻底杜绝重复发送。
    """
    plat = str(platform or PLATFORM).strip().lower()
    client = xhs_client or XhsClient()
    logger = _get_logger()

    def _now() -> int:
        return int(now_ts if now_ts is not None else time.time())

    enabled_accounts = [
        acc for acc in poster_accounts if str(acc.get("platform") or "").strip().lower() == plat and bool(acc.get("enabled", True))
    ]
    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "dry_run": bool(dry_run),
        "accounts_configured": len(enabled_accounts),
        "account_statuses": {},
        "attempted": 0,
        "sent": 0,
        "failed": 0,
        "results": [],
    }
    if not enabled_accounts:
        summary["ok"] = False
        summary["message"] = f"平台 `{plat}` 没有已启用的发评账号"
        return summary

    healthy_pool: List[Dict[str, Any]] = []
    for acc in enabled_accounts:
        st = store.check_account_available(acc, consecutive_folded_limit=consecutive_folded_limit, now_ts=_now())
        summary["account_statuses"][acc["account_id"]] = st
        if st["allowed"]:
            healthy_pool.append(acc)
        else:
            logger.warning(f"[{plat}:{acc['account_id']}] 无发评资格，已跳过 ({st['state']}): {st['reason']}")

    if not healthy_pool:
        summary["message"] = "当前所有发评账号均无发评资格（已暂停或停用）"
        return summary

    budget = max(0, int(limit or 0))
    if dry_run:
        acc_by_id = {a["account_id"]: a for a in healthy_pool}
        for i, (post, action) in enumerate(store.list_ready_actions(source=plat, limit=budget)):
            des = str(action.get("designated_account") or "").strip()
            acc = acc_by_id.get(des) if des else healthy_pool[i % len(healthy_pool)]
            if acc is None:
                continue
            safety = check_comment_safety(action.get("text", ""))
            if not safety["passed"]:
                summary["attempted"] += 1
                summary["failed"] += 1
                summary["results"].append(
                    {
                        "ok": False,
                        "dry_run": True,
                        "account_id": acc["account_id"],
                        "post_key": post["post_key"],
                        "action_id": action["action_id"],
                        "error_code": "SAFETY_GATE_REJECTED",
                        "message": "; ".join(safety["violations"]),
                    }
                )
                continue
            note_url = resolve_xhs_note_url(post.get("post_url", ""), post_id=post.get("post_id", ""), platform_extra=post.get("platform_extra"))
            res = client.post_comment(
                note_url,
                action["text"],
                acc["user_data_dir"],
                reply_to_comment_id=action.get("target_comment_id", ""),
                image_paths=None,
                dry_run=True,
                headless=headless,
            )
            summary["attempted"] += 1
            summary["sent" if res.get("ok") else "failed"] += 1
            summary["results"].append(
                {
                    "ok": bool(res.get("ok")),
                    "dry_run": True,
                    "account_id": acc["account_id"],
                    "post_key": post["post_key"],
                    "action_id": action["action_id"],
                    "target_type": action.get("target_type", "post"),
                    "designated_account": des,
                    "error_code": str(res.get("error_code") or ""),
                    "message": str(res.get("message") or ""),
                    "text": action["text"],
                }
            )
        return summary

    idx = 0
    while healthy_pool and (budget == 0 or summary["sent"] < budget):
        cur_ts = _now()
        acc = healthy_pool[idx % len(healthy_pool)]
        st = store.check_account_available(acc, consecutive_folded_limit=consecutive_folded_limit, now_ts=cur_ts)
        summary["account_statuses"][acc["account_id"]] = st
        if not st["allowed"]:
            healthy_pool.remove(acc)
            if healthy_pool:
                idx %= len(healthy_pool)
            continue

        claimed = store.claim_next_ready_action(plat, acc["account_id"], now_ts=cur_ts)
        if claimed is None:
            healthy_pool.remove(acc)
            if healthy_pool:
                idx %= len(healthy_pool)
            continue

        post, action = claimed
        safety = check_comment_safety(action.get("text", ""))
        if not safety["passed"]:
            store.mark_action_failed(
                post["post_key"],
                action["action_id"],
                account_id=acc["account_id"],
                error_code="SAFETY_GATE_REJECTED",
                error_message="; ".join(safety["violations"]),
                now_ts=cur_ts,
            )
            summary["attempted"] += 1
            summary["failed"] += 1
            idx += 1
            continue

        summary["attempted"] += 1
        note_url = resolve_xhs_note_url(post.get("post_url", ""), post_id=post.get("post_id", ""), platform_extra=post.get("platform_extra"))
        res = client.post_comment(
            note_url,
            action["text"],
            acc["user_data_dir"],
            reply_to_comment_id=action.get("target_comment_id", ""),
            image_paths=None,
            dry_run=False,
            headless=headless,
        )
        after_ts = _now()

        if res.get("ok"):
            cid = str(res.get("comment_id") or "")
            store.mark_action_sent(post["post_key"], action["action_id"], account_id=acc["account_id"], comment_id=cid, sent_at=after_ts)
            logger.info(f"[{plat}:{acc['account_id']}] 发送成功 ({action.get('target_type')}) post={post['post_key']} comment_id={cid}")
            summary["sent"] += 1
            summary["results"].append(
                {
                    "ok": True,
                    "account_id": acc["account_id"],
                    "post_key": post["post_key"],
                    "action_id": action["action_id"],
                    "target_type": action.get("target_type", "post"),
                    "designated_account": action.get("designated_account", ""),
                    "comment_id": cid,
                    "text": action["text"],
                }
            )
            idx += 1
        else:
            err_code = str(res.get("error_code") or "")
            err_msg = str(res.get("message") or "")
            # 最高安全铁律：即使失败或账号受阻也绝不退回 ready，一律标 failed 杜绝任何重复发评
            store.mark_action_failed(
                post["post_key"],
                action["action_id"],
                account_id=acc["account_id"],
                error_code=err_code,
                error_message=err_msg,
                now_ts=after_ts,
            )
            is_account_issue = err_code in _ACCOUNT_ISSUE_CODES or bool(res.get("is_offline")) or bool(res.get("is_risk_blocked"))
            if is_account_issue:
                healthy_pool.remove(acc)
                if healthy_pool:
                    idx %= len(healthy_pool)
            else:
                idx += 1

            logger.warning(f"[{plat}:{acc['account_id']}] 发送失败已终止不重发 [{err_code}] post={post['post_key']}: {err_msg}")
            summary["failed"] += 1
            summary["results"].append(
                {
                    "ok": False,
                    "account_id": acc["account_id"],
                    "post_key": post["post_key"],
                    "action_id": action["action_id"],
                    "target_type": action.get("target_type", "post"),
                    "designated_account": action.get("designated_account", ""),
                    "error_code": err_code,
                    "message": err_msg,
                }
            )

    return summary
