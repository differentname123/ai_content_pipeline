# -*- coding: utf-8 -*-
"""
独立推广工作台 4 个并行核心任务 (`promotion/workers.py`)
======================================================
彻底扁平直白、零多层包装，各自独立运行并通过 `PromoStore` 2 张表原子协作：
1. `collect_posts`   : 按 `promo_items.keywords` 搜新帖存入只读公共原帖库
2. `patrol_comments` : 观察号巡逻检查已发评论是否被折叠，并收集新网友追问写回 `incoming_comments`
3. `generate_replies`: 读取外部抽象提示词，一帖一次调用大模型统判主帖与未处理评论
4. `dispatch_replies`: 多账号轮转发送 `ready` 评论（连续折叠达到阈值自动跳过暂停）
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
    COLLECT_DOWNLOAD_MEDIA,
    COLLECT_HEADLESS,
    COLLECT_LIMIT,
    COLLECT_MAX_COMMENTS,
    CONSECUTIVE_FOLDED_LIMIT,
    DISPATCH_HEADLESS,
    DISPATCH_LIMIT,
    GENERATE_LIMIT,
    OBSERVER_USER_DATA_DIR,
    PATROL_HEADLESS,
    PATROL_LIMIT,
    PLATFORM,
    POSTER_ACCOUNTS,
    POST_BODY_MAX_CHARS,
    SEARCH_SORT,
    STALE_SENDING_TIMEOUT_SEC,
    VERIFY_MAX_COMMENTS,
)
from promotion.safety_gate import check_comment_safety
from promotion.store import PromoStore, make_action

PROMPT_TEMPLATE_REL = "promotion/reply_generation.md"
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
    max_comments: int = COLLECT_MAX_COMMENTS,
    sort: str = SEARCH_SORT,
    download_media: bool = COLLECT_DOWNLOAD_MEDIA,
    headless: bool = COLLECT_HEADLESS,
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """直接读取上游在 `promo_items.keywords` 中填入的搜索词拉帖入公共原帖库。"""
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
# 任务 2：观察号巡逻验存 + 抓取新网友追问（patrol_comments）
# ==============================================================================
def patrol_comments(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    limit: int = PATROL_LIMIT,
    max_comments: int = VERIFY_MAX_COMMENTS,
    headless: bool = PATROL_HEADLESS,
    now_ts: Optional[int] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """用独立观察号验证已发评论是否公开可见或被折叠，并收集回复我方评论的新网友。"""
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
        "new_incoming_comments": 0,
        "errors": [],
        "details": [],
    }

    for post, action in store.find_actions_to_patrol(plat, limit=limit):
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
        new_inc = int(rec.get("new_incoming_count") or 0)

        if vis == "visible":
            summary["visible"] += 1
            if new_inc > 0:
                summary["new_incoming_comments"] += new_inc
                logger.info(f"[{plat}:{aid}] 发现 {new_inc} 条新网友追问 post={post['post_key']}")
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
                "new_incoming_comments": new_inc,
                "error_code": err_code,
                "message": err_msg,
            }
        )

    return summary


# ==============================================================================
# 任务 3：离线统一生成评论（generate_replies）
# ==============================================================================
def match_candidate_items(
    raw_post: Optional[Dict[str, Any]],
    linked_item_ids: Sequence[str],
    enabled_items: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    透明简单的候选标的筛选（无魔法权重评分）：
    1. 追问场景关联的原商品（且仍在启用状态）必入候选；
    2. 对原帖/新评论：商品 `keywords` 中任一词命中该帖 `search_keywords`，或出现在标题/正文/标签/评论文本中即入选。
    """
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


def _default_llm_call(prompt: str, prompt_meta: Optional[Dict[str, str]] = None) -> Optional[Dict[str, Any]]:
    data, _trace = call_llm_json(
        prompt,
        prompt_meta=prompt_meta,
        model=None,
        preset_model_group="medium",
        expected_type=dict,
        schema_retries=2,
        timeout=180,
        task_label="promo_reply_gen",
    )
    return data if isinstance(data, dict) else None


def _invoke_llm(
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]],
    prompt: str,
    prompt_meta: Dict[str, str],
) -> Optional[Dict[str, Any]]:
    if llm_fn is None:
        return _default_llm_call(prompt, prompt_meta)
    try:
        param_count = len(inspect.signature(llm_fn).parameters)
    except Exception:
        param_count = 1
    return llm_fn(prompt, prompt_meta) if param_count >= 2 else llm_fn(prompt)


def generate_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    limit: int = GENERATE_LIMIT,
    now_ts: Optional[int] = None,
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """一帖一次加载外部抽象提示词，统筹判断主帖、原帖网友评论及我方评论区新追问。"""
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    enabled_items = store.list_items(enabled_only=True, limit=200)
    if not enabled_items:
        return {"ok": False, "message": "promo_items 中没有已启用的待推广标的，请先运行 select_items.py 添加"}

    item_by_id = {it["item_id"]: it for it in enabled_items}
    work_list = store.find_posts_to_generate(source=plat, limit=limit)
    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "posts_processed": 0,
        "actions_created": 0,
        "actions_ready": 0,
        "actions_failed": 0,
        "posts_skipped": 0,
        "llm_errors": 0,
    }

    for work in work_list:
        summary["posts_processed"] += 1
        raw_post: Optional[Dict[str, Any]] = work.get("raw_post")
        promo_post: Optional[Dict[str, Any]] = work.get("promo_post")

        if raw_post is not None:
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
        elif promo_post is not None:
            src = str(promo_post.get("source") or plat).strip().lower()
            pid = str(promo_post.get("post_id") or "").strip()
            post_url = str(promo_post.get("post_url") or "")
            post_title = str(promo_post.get("post_title") or "")
            post_body = ""
            pextra = dict(promo_post.get("platform_extra") or {})
            raw_comments = []
            cmt_count = int(promo_post.get("comments_count_at_scan") or 0)
        else:
            continue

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
            if a.get("status") in ("ready", "sending", "sent")
        }
        our_comment_ids = {a.get("sent_comment_id") for a in existing_actions if a.get("sent_comment_id")}
        skipped_ids = set((promo_post or {}).get("skipped_target_ids") or [])
        action_by_id = {a.get("action_id"): a for a in existing_actions if a.get("action_id")}
        has_prior_valid = any(a.get("status") != "failed" for a in existing_actions)

        # 1. 组装统一待判断目标（无硬编码 intent 关键词拦截）
        targets_to_judge: List[Dict[str, Any]] = []
        judge_meta_by_cid: Dict[str, Optional[Dict[str, Any]]] = {}
        processed_incoming_ids: List[str] = []
        auto_skipped_ids: List[str] = []
        linked_item_ids: List[str] = []

        for inc in (promo_post or {}).get("incoming_comments") or []:
            cid = str(inc.get("comment_id") or "").strip()
            if not cid:
                continue
            processed_incoming_ids.append(cid)
            if ("comment", cid) in existing_targets or cid in skipped_ids or cid in our_comment_ids or cid in judge_meta_by_cid:
                continue
            prev_act = action_by_id.get(inc.get("parent_action_id", ""))
            if prev_act is not None and prev_act.get("item_id") not in item_by_id:
                auto_skipped_ids.append(cid)
                continue
            judge_meta_by_cid[cid] = prev_act
            entry: Dict[str, Any] = {
                "comment_id": cid,
                "来源": "回复了我方此前评论",
                "网友昵称": str(inc.get("author_name") or ""),
                "评论内容": str(inc.get("content") or ""),
            }
            if prev_act is not None:
                entry["我方此前评论"] = prev_act.get("text", "")
                entry["我方此前推荐商品ID"] = prev_act.get("item_id", "")
                linked_item_ids.append(prev_act.get("item_id", ""))
            targets_to_judge.append(entry)

        for c in raw_comments:
            cid = str(c.get("reply_id") or "").strip()
            content = str(c.get("content") or "").strip()
            if not cid or not content:
                continue
            if ("comment", cid) in existing_targets or cid in skipped_ids or cid in our_comment_ids or cid in judge_meta_by_cid:
                continue
            judge_meta_by_cid[cid] = None
            targets_to_judge.append(
                {
                    "comment_id": cid,
                    "来源": "原帖网友评论",
                    "网友昵称": str(c.get("author_name") or ""),
                    "评论内容": content,
                    "点赞数": int(c.get("likes") or 0),
                }
            )

        # 2. 判断是否允许评论主帖
        if raw_post is None:
            can_comment_post, post_deny_reason = False, "仅处理巡逻抓到的追问，未附带主帖全文"
        elif not post_body:
            can_comment_post, post_deny_reason = False, "主帖正文为空"
        elif bool(pextra.get("is_commercial")):
            can_comment_post, post_deny_reason = False, "商业或带货推广主帖跳过评论主帖"
        elif ("post", "") in existing_targets:
            can_comment_post, post_deny_reason = False, "此前已针对主帖生成或发送过评论"
        elif "__post__" in skipped_ids:
            can_comment_post, post_deny_reason = False, "此前已判定主帖无需回复"
        else:
            can_comment_post, post_deny_reason = True, ""

        candidates = match_candidate_items(raw_post, linked_item_ids, enabled_items)

        if (not can_comment_post and not targets_to_judge) or not candidates:
            if not can_comment_post and not targets_to_judge:
                reason = post_deny_reason or "无新增待判断目标"
            else:
                reason = "待推广选品关键词与本帖文本均未产生匹配"
            store.save_generation_result(
                post_meta,
                scan_status="matched" if has_prior_valid else "skipped",
                scan_note=reason,
                comments_count=cmt_count,
                skipped_target_ids=auto_skipped_ids,
                processed_incoming_ids=processed_incoming_ids,
                now_ts=now,
            )
            if not has_prior_valid:
                summary["posts_skipped"] += 1
            continue

        # 3. 整理已有上下文，加载外部抽象提示词并一次调用大模型
        context_lines: List[str] = []
        for a in existing_actions:
            if a.get("status") != "failed":
                context_lines.append(f"- [我方此前已发出/待发 ({a.get('target_type')})] {a.get('text')}")
        for c in raw_comments:
            cid = str(c.get("reply_id") or "")
            if cid in our_comment_ids or cid not in judge_meta_by_cid:
                context_lines.append(f"- [{c.get('author_name') or '网友'}] {c.get('content') or ''}")
        existing_ctx = "\n".join(context_lines) if context_lines else "暂无其他参考评论"

        cand_view = [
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

        prompt, prompt_meta = render_prompt_template(
            PROMPT_TEMPLATE_REL,
            {
                "PLATFORM_NAME": _PLATFORM_LABELS.get(src, src or "社区平台"),
                "POST_TITLE": post_title or "（无标题）",
                "POST_BODY": post_body[:POST_BODY_MAX_CHARS] if post_body else "（无正文）",
                "CAN_COMMENT_POST": "是" if can_comment_post else f"否（{post_deny_reason}）",
                "EXISTING_COMMENTS_CONTEXT": existing_ctx,
                "TARGETS_TO_JUDGE_JSON": json.dumps(targets_to_judge, ensure_ascii=False, indent=2),
                "CANDIDATE_ITEMS_JSON": json.dumps(cand_view, ensure_ascii=False, indent=2),
            },
        )

        parsed = _invoke_llm(llm_fn, prompt, prompt_meta)
        if not isinstance(parsed, dict) or not isinstance(parsed.get("replies"), list):
            # 接口失败不标跳过、不消掉 incoming_comments，等待下轮重试
            summary["llm_errors"] += 1
            continue

        cand_by_id = {it["item_id"]: it for it in candidates}
        generated_actions: List[Dict[str, Any]] = []
        handled_targets: set[Tuple[str, str]] = set()
        ready_cnt = 0
        notes: List[str] = []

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
                if not can_comment_post:
                    continue
                tkey = ("post", "")
                prev_act = None
                target_author, target_text = "", ""
            elif ttype == "comment":
                if not tcid or tcid not in judge_meta_by_cid:
                    continue
                tkey = ("comment", tcid)
                prev_act = judge_meta_by_cid[tcid]
                matched_entry = next((e for e in targets_to_judge if e["comment_id"] == tcid), {})
                target_author = str(matched_entry.get("网友昵称") or "")
                target_text = str(matched_entry.get("评论内容") or "")
            else:
                continue

            if tkey in handled_targets or tkey in existing_targets:
                continue

            matched_item = cand_by_id.get(picked_id)
            if matched_item is None and len(candidates) == 1:
                matched_item = candidates[0]
            if matched_item is None:
                continue

            safety = check_comment_safety(text)
            use_images = raw_rep.get("use_images", False)
            attached_imgs = (
                list(matched_item.get("images") or [])
                if (matched_item.get("images") and use_images is True and prev_act is None)
                else []
            )
            act = make_action(
                item_id=matched_item["item_id"],
                target_type=ttype,
                target_comment_id=tcid,
                target_comment_author=target_author,
                target_comment_text=target_text,
                parent_action_id=prev_act["action_id"] if prev_act is not None else "",
                preferred_account=prev_act.get("sent_by_account", "") if prev_act is not None else "",
                text=text,
                images=attached_imgs,
                reason=reason,
                status="ready" if safety["passed"] else "failed",
                error_code="" if safety["passed"] else "SAFETY_GATE_REJECTED",
                error_message="; ".join(safety["violations"]) if not safety["passed"] else "",
            )
            generated_actions.append(act)
            handled_targets.add(tkey)

            if act["status"] == "ready":
                ready_cnt += 1
                summary["actions_ready"] += 1
            else:
                summary["actions_failed"] += 1
                notes.append(f"安全门禁拦截: {act['error_message']}")

        new_skipped_ids = list(auto_skipped_ids)
        for cid in judge_meta_by_cid:
            if ("comment", cid) not in handled_targets:
                new_skipped_ids.append(cid)
        if can_comment_post and ("post", "") not in handled_targets:
            new_skipped_ids.append("__post__")

        skip_reason = str(parsed.get("skip_reason") or "").strip()
        scan_note = " | ".join(notes[:3]) if notes else (f"已生成 {ready_cnt} 条待发评论" if ready_cnt > 0 else (skip_reason or "大模型判定无需回复"))

        before_cnt = len(existing_actions)
        saved = store.save_generation_result(
            post_meta,
            scan_status="matched" if (ready_cnt > 0 or has_prior_valid) else "skipped",
            scan_note=scan_note,
            comments_count=cmt_count,
            new_actions=generated_actions,
            skipped_target_ids=new_skipped_ids,
            processed_incoming_ids=processed_incoming_ids,
            now_ts=now,
        )
        summary["actions_created"] += max(0, len(saved.get("actions") or []) - before_cnt)
        if ready_cnt == 0 and not has_prior_valid:
            summary["posts_skipped"] += 1

    return summary


# ==============================================================================
# 任务 4：多账号轮转发送（dispatch_replies）
# ==============================================================================
def dispatch_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    limit: int = DISPATCH_LIMIT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    stale_sending_timeout_sec: int = STALE_SENDING_TIMEOUT_SEC,
    dry_run: bool = False,
    headless: bool = DISPATCH_HEADLESS,
    now_ts: Optional[int] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """发评号轮转消费 `ready` 队列（发前直查连续折叠阈值与安全门禁，掉线/风控立刻踢号接力）。"""
    plat = str(platform or PLATFORM).strip().lower()
    client = xhs_client or XhsClient()
    logger = _get_logger()

    def _now() -> int:
        return int(now_ts if now_ts is not None else time.time())

    reclaimed = 0 if dry_run else store.reclaim_stale_sending(stale_seconds=stale_sending_timeout_sec, now_ts=_now())
    if reclaimed > 0:
        logger.warning(f"[{plat}] 自动回收了 {reclaimed} 条超时滞留的 sending 锁")

    enabled_accounts = [
        acc for acc in poster_accounts if str(acc.get("platform") or "").strip().lower() == plat and bool(acc.get("enabled", True))
    ]
    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "dry_run": bool(dry_run),
        "reclaimed_sending": reclaimed,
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
            logger.warning(f"[{plat}:{acc['account_id']}] 跳过账号 ({st['state']}): {st['reason']}")

    if not healthy_pool:
        summary["message"] = "当前所有发评账号均已暂停或停用"
        return summary

    budget = max(1, int(limit))
    if dry_run:
        acc_by_id = {a["account_id"]: a for a in healthy_pool}
        for i, (post, action) in enumerate(store.list_ready_actions(source=plat, limit=budget)):
            pref = str(action.get("preferred_account") or "").strip()
            acc = acc_by_id.get(pref) if pref else healthy_pool[i % len(healthy_pool)]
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
                    "is_thread_reply": bool(action.get("parent_action_id")),
                    "error_code": str(res.get("error_code") or ""),
                    "message": str(res.get("message") or ""),
                    "text": action["text"],
                }
            )
        return summary

    idx = 0
    while healthy_pool and summary["sent"] < budget and summary["attempted"] < budget * 3:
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
                error_code="SAFETY_GATE_REJECTED",
                error_message="; ".join(safety["violations"]),
                now_ts=cur_ts,
            )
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
                    "is_thread_reply": bool(action.get("parent_action_id")),
                    "comment_id": cid,
                    "text": action["text"],
                }
            )
            idx += 1
        else:
            err_code = str(res.get("error_code") or "")
            err_msg = str(res.get("message") or "")
            is_account_issue = err_code in _ACCOUNT_ISSUE_CODES or bool(res.get("is_offline")) or bool(res.get("is_risk_blocked"))
            if is_account_issue:
                store.release_action_claim(post["post_key"], action["action_id"], error_code=err_code, error_message=err_msg, now_ts=after_ts)
                healthy_pool.remove(acc)
                if healthy_pool:
                    idx %= len(healthy_pool)
            else:
                store.mark_action_failed(
                    post["post_key"],
                    action["action_id"],
                    account_id=acc["account_id"],
                    error_code=err_code,
                    error_message=err_msg,
                    now_ts=after_ts,
                )
                idx += 1

            logger.warning(f"[{plat}:{acc['account_id']}] 发送失败 [{err_code}] post={post['post_key']}: {err_msg}")
            summary["failed"] += 1
            summary["results"].append(
                {
                    "ok": False,
                    "account_id": acc["account_id"],
                    "post_key": post["post_key"],
                    "action_id": action["action_id"],
                    "target_type": action.get("target_type", "post"),
                    "is_thread_reply": bool(action.get("parent_action_id")),
                    "error_code": err_code,
                    "message": err_msg,
                }
            )

    return summary
