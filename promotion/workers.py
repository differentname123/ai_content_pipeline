# -*- coding: utf-8 -*-
"""
独立推广工作台 4 个并行核心任务 (`promotion/workers.py`)
======================================================
1. `collect_posts`   : 按 `promo_items.keywords` 搜新帖（不截断已拉回评论）
2. `patrol_comments` : 全量巡逻近 24h 内及未首查评论（按时间排序），客观保存楼中楼并回写公共库
3. `generate_replies`: 分支 A（每批 20 篇初筛→单帖精写，含>=5条增量）与分支 B（独立追问），零擅自限制，全链路留因
4. `dispatch_replies`: 先查账号资格 -> 先专用后通用原子领取 -> 领即不可逆永不重发
"""
import inspect
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from common.common_utils import setup_logger
from common.llm_gateway import call_llm_json, render_prompt_template
from common.post_utils import get_unified_post_text
from platforms.harvester_runner import PLATFORM_HARVEST_CONFIGS, harvest_by_keywords
from platforms.harvesters.runtime_guards import BurnerHealthGuard, create_xhs_observer_guard
from platforms.xhs_actions import XhsClient, build_xhs_note_url, parse_xhs_note_url
from promotion.config import (
    BATCH_SCREEN_SIZE,
    COLLECT_CARDS_PER_KEYWORD,
    COLLECT_DETAIL_LIMIT,
    COLLECT_DOWNLOAD_MEDIA,
    COLLECT_HEADLESS,
    COLLECT_TARGET_COMMENTS,
    CONSECUTIVE_FOLDED_LIMIT,
    DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
    DISPATCH_HEADLESS,
    DISPATCH_LIMIT,
    INCREMENTAL_COMMENT_MIN_DELTA,
    OBSERVER_USER_DATA_DIR,
    PATROL_HEADLESS,
    PATROL_TARGET_COMMENTS,
    PATROL_WINDOW_HOURS,
    PLATFORM,
    POSTER_ACCOUNTS,
    REPLY_MODEL_GROUP,
    SCREEN_MODEL_GROUP,
    SEARCH_SORT,
)
from promotion.store import PromoStore, make_action

CARD_SCREEN_PROMPT_REL = "promotion/card_screen.md"
BATCH_SCREEN_PROMPT_REL = "promotion/batch_screen.md"
DEEP_REPLY_PROMPT_REL = "promotion/reply_post_and_comments.md"
FOLLOWUP_PROMPT_REL = "promotion/reply_followup.md"

_PLATFORM_LABELS = {"xiaohongshu": "小红书", "zhihu": "知乎", "x": "X", "reddit": "Reddit"}
_ACCOUNT_ISSUE_CODES = frozenset({"ACCOUNT_OFFLINE", "LOCK_TIMEOUT", "RISK_CONTROL_BLOCKED", "SUBMIT_BUTTON_NOT_FOUND"})


def _get_logger() -> logging.Logger:
    return setup_logger(app_name="promotion")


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


def _build_item_cards_view(
    items: Sequence[Dict[str, Any]],
    *,
    include_templates: bool = False,
    template_usage: Optional[Dict[str, int]] = None,
    rotate_offset: int = 0,
) -> List[Dict[str, Any]]:
    usage = template_usage or {}
    cards: List[Dict[str, Any]] = []
    for it in items:
        card: Dict[str, Any] = {
            "item_id": it["item_id"],
            "名称": it["title"],
            "价格": f"{it['price']:g}元" if it.get("price") is not None else "未填数字价",
            "价格与门槛说明": it.get("price_desc", ""),
            "核心卖点": it.get("summary", ""),
            "操作与使用详情": it.get("detail", ""),
            "关键词": list(it.get("keywords") or []),
            "是否备有图片": bool(it.get("images")),
            "当前是否启用": bool(it.get("enabled", True)),
        }
        if include_templates:
            raw_tpls = [t for t in (it.get("comment_templates") or []) if isinstance(t, dict) and str(t.get("text") or "").strip()]
            if raw_tpls:
                n = len(raw_tpls)
                ordered = sorted(
                    enumerate(raw_tpls),
                    key=lambda pair: (
                        int(usage.get(str(pair[1].get("id") or ""), 0)),
                        (pair[0] - rotate_offset) % n,
                    ),
                )
                card["预制评论母句池"] = [
                    {
                        "id": str(t.get("id") or ""),
                        "适用场景": str(t.get("scene") or ""),
                        "母句": str(t.get("text") or ""),
                    }
                    for _, t in ordered
                ]
        cards.append(card)
    return cards


def _screen_and_rank_search_cards(
    store: PromoStore,
    merged_cards: List[Dict[str, Any]],
    kw_by_note_id: Dict[str, List[str]],
    *,
    platform: str,
    items: Sequence[Dict[str, Any]],
    detail_limit: int,
    incremental_min_delta: int,
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]],
    logger: logging.Logger,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    方案 A 卡面预筛与优先级排序：
    1. 先查出已有公共库与推广台账快照，再把本轮全部搜索卡片非破坏性写入公共库（绝不覆盖已抓正文/评论）；
    2. 仅淘汰能 100% 判定无潜力的卡片；无法判定（含空标题）或有潜力的均保留，由大模型排优先级；
    3. 仅返回前 `detail_limit` 篇高优先级帖去同会话抓完整详情（0 表示全部非淘汰帖均抓）。
    """
    plat = str(platform or PLATFORM).strip().lower()
    note_ids = [str(c.get("note_id") or "").strip() for c in merged_cards if str(c.get("note_id") or "").strip()]
    post_keys = [f"{plat}:{nid}" for nid in note_ids]

    old_raw_map: Dict[str, Dict[str, Any]] = {}
    if note_ids:
        for doc in store.raw_posts.find({"source": plat, "post_id": {"$in": note_ids}}, {"_id": 0}):
            old_raw_map[str(doc.get("post_id") or "")] = doc

    old_promo_map: Dict[str, Dict[str, Any]] = {}
    if post_keys:
        for doc in store.posts.find({"post_key": {"$in": post_keys}}, {"_id": 0}):
            old_promo_map[str(doc.get("post_key") or "")] = doc

    save_stat = store.save_search_cards_to_raw_posts(merged_cards, kw_by_note_id, source=plat)

    screen_candidates: List[Dict[str, Any]] = []
    incremental_candidates: List[Dict[str, Any]] = []
    skipped_already_fetched = 0
    skipped_prior_rejected = 0
    min_delta = max(1, int(incremental_min_delta or 5))

    for card in merged_cards:
        nid = str(card.get("note_id") or "").strip()
        if not nid:
            continue
        pk = f"{plat}:{nid}"
        old_raw = old_raw_map.get(nid)
        old_promo = old_promo_map.get(pk)
        if old_raw is not None:
            old_extra = ((old_raw.get("metadata") or {}).get("platform_extra") or {})
            if old_extra.get("detail_fetched") is not False:
                cur_cmt_cnt = int(card.get("comment_count") or 0)
                old_cmt_cnt = len(old_raw.get("comments") or [])
                if cur_cmt_cnt - old_cmt_cnt >= min_delta:
                    incremental_candidates.append(card)
                else:
                    skipped_already_fetched += 1
                continue

        if old_promo is not None and old_promo.get("card_screen_passed") is False:
            skipped_prior_rejected += 1
            continue

        screen_candidates.append(card)

    survivors: List[Tuple[Tuple[int, int, int], Dict[str, Any], str, str]] = []
    kept_cnt = 0
    uncertain_cnt = 0
    rejected_cnt = 0
    llm_errors = 0

    if screen_candidates:
        cards_catalog = _build_item_cards_view(items)
        limit_num = max(0, int(detail_limit or 0))
        detail_limit_text = f"前 {limit_num} 篇" if limit_num > 0 else "不限（保留全部非 reject 帖子）"

        chunk_size = 100
        idx_offset = 0
        for chunk_start in range(0, len(screen_candidates), chunk_size):
            chunk = screen_candidates[chunk_start : chunk_start + chunk_size]
            cards_view = [
                {
                    "post_key": f"{plat}:{c.get('note_id')}",
                    "title": str(c.get("title") or "").strip(),
                    "author_name": str(c.get("author_name") or "").strip(),
                    "note_type": str(c.get("note_type") or "unknown"),
                    "publish_time_text": str(c.get("publish_time_text") or "").strip(),
                    "like_count": int(c.get("liked_count") or 0),
                    "collected_count": int(c.get("collected_count") or 0),
                    "comment_count": int(c.get("comment_count") or 0),
                    "search_keywords": list(kw_by_note_id.get(str(c.get("note_id") or ""), [])),
                    "has_cover_image": bool(c.get("images")),
                }
                for c in chunk
            ]
            prompt, meta = render_prompt_template(
                CARD_SCREEN_PROMPT_REL,
                {
                    "PLATFORM_NAME": _PLATFORM_LABELS.get(plat, plat),
                    "DETAIL_LIMIT_TEXT": detail_limit_text,
                    "ITEMS_CATALOG_JSON": json.dumps(cards_catalog, ensure_ascii=False, indent=2),
                    "CARDS_BATCH_JSON": json.dumps(cards_view, ensure_ascii=False, indent=2),
                },
            )
            ai_res = _invoke_llm(
                llm_fn,
                prompt,
                meta,
                preset_model_group=SCREEN_MODEL_GROUP,
                task_label="promo_card_screen",
            )
            if ai_res is None:
                llm_errors += 1

            by_pk: Dict[str, Dict[str, Any]] = {}
            for row in (ai_res or {}).get("results") or []:
                if isinstance(row, dict) and row.get("post_key"):
                    by_pk[str(row["post_key"]).strip()] = row

            for local_idx, card in enumerate(chunk):
                orig_idx = idx_offset + local_idx
                nid = str(card.get("note_id") or "").strip()
                pk = f"{plat}:{nid}"
                row = by_pk.get(pk)
                if row is None:
                    decision = "uncertain"
                    priority_val: Optional[int] = None
                    reason = "AI 未返回本卡结论（或调用异常），按防误杀原则保留待详抓"
                else:
                    raw_dec = str(row.get("decision") or "").strip().lower()
                    decision = raw_dec if raw_dec in ("keep", "uncertain", "reject") else "uncertain"
                    raw_prio = row.get("priority")
                    try:
                        p_int = int(raw_prio) if raw_prio is not None and str(raw_prio).strip() != "" else None
                    except (TypeError, ValueError):
                        p_int = None
                    priority_val = p_int if (decision != "reject" and p_int is not None and p_int > 0) else None
                    reason = str(row.get("reason") or "").strip() or (
                        "卡面有潜力" if decision == "keep" else ("卡面无法判定，保留待详抓" if decision == "uncertain" else "卡面判定无潜力")
                    )

                post_meta = {
                    "post_key": pk,
                    "source": plat,
                    "post_id": nid,
                    "post_url": str(card.get("note_url") or ""),
                    "post_title": str(card.get("title") or "").strip(),
                    "platform_extra": {
                        "xsec_token": str(card.get("xsec_token") or "").strip(),
                        "xsec_source": str(card.get("xsec_source") or "pc_search").strip(),
                        "publish_time_text": str(card.get("publish_time_text") or "").strip(),
                        "search_keywords": list(kw_by_note_id.get(nid, [])),
                    },
                }
                store.save_card_screen_result(
                    post_meta,
                    decision=decision,
                    priority=priority_val,
                    reason=reason,
                )

                if decision == "reject":
                    rejected_cnt += 1
                else:
                    if decision == "keep":
                        kept_cnt += 1
                    else:
                        uncertain_cnt += 1
                    sort_key = (
                        priority_val if priority_val is not None else (999999 + orig_idx),
                        0 if decision == "keep" else 1,
                        orig_idx,
                    )
                    survivors.append((sort_key, card, decision, reason))
            idx_offset += len(chunk)

    survivors.sort(key=lambda x: x[0])
    ordered_selected: List[Dict[str, Any]] = [c for _, c, _, _ in survivors]
    seen_sel_ids = {str(c.get("note_id") or "") for c in ordered_selected}
    for inc in incremental_candidates:
        nid = str(inc.get("note_id") or "")
        if nid and nid not in seen_sel_ids:
            seen_sel_ids.add(nid)
            ordered_selected.append(inc)

    limit_n = max(0, int(detail_limit or 0))
    final_selected = ordered_selected[:limit_n] if limit_n > 0 else ordered_selected
    selected_meta_by_id = {str(c.get("note_id") or ""): (dec, rsn) for _, c, dec, rsn in survivors}

    logger.info(
        f"🔎 [搜帖] 卡面预筛 {len(merged_cards)}张(新{save_stat['new']}/旧{save_stat['updated']}) "
        f"审{len(screen_candidates)} → 荐{kept_cnt}/待定{uncertain_cnt}/汰{rejected_cnt}"
        + (f"/增量{len(incremental_candidates)}" if incremental_candidates else "")
        + f" | 选中详抓 {len(final_selected)} 篇:"
    )
    for rank_i, card in enumerate(final_selected, start=1):
        nid = str(card.get("note_id") or "")
        dec, rsn = selected_meta_by_id.get(nid, ("incremental", "评论增量待刷新"))
        dec_zh = {"keep": "荐", "uncertain": "待定", "incremental": "增量"}.get(dec, dec)
        label = str(card.get("title") or "").strip() or f"(无标题:{nid})"
        logger.info(f"   Top{rank_i} [{dec_zh}] 《{label}》 | {rsn}")

    stats = {
        "cards_total": len(merged_cards),
        "cards_new": save_stat["new"],
        "cards_updated": save_stat["updated"],
        "skipped_already_fetched": skipped_already_fetched,
        "skipped_prior_rejected": skipped_prior_rejected,
        "screened": len(screen_candidates),
        "kept": kept_cnt,
        "uncertain": uncertain_cnt,
        "rejected": rejected_cnt,
        "incremental": len(incremental_candidates),
        "selected_for_detail": len(final_selected),
        "llm_errors": llm_errors,
    }
    return final_selected, stats


# ==============================================================================
# 任务 1：按选品库上游 keywords 搜帖（collect_posts）
# ==============================================================================
def collect_posts(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    keywords: Optional[Sequence[str]] = None,
    item_ids: Optional[Sequence[str]] = None,
    limit: int = COLLECT_CARDS_PER_KEYWORD,
    detail_limit: int = COLLECT_DETAIL_LIMIT,
    incremental_min_delta: int = INCREMENTAL_COMMENT_MIN_DELTA,
    max_comments: int = COLLECT_TARGET_COMMENTS,
    sort: str = SEARCH_SORT,
    download_media: bool = COLLECT_DOWNLOAD_MEDIA,
    headless: bool = COLLECT_HEADLESS,
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    card_screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """直接读取上游在 `promo_items.keywords` 中填入的搜索词扫卡片入库，经 AI 卡面预筛排序后仅抓高优先级帖子详情与评论。"""
    logger = _get_logger()
    t0 = time.monotonic()
    target_kws = (
        [str(k).strip() for k in keywords if str(k).strip()]
        if keywords
        else store.get_active_keywords(item_ids=item_ids)
    )
    if not target_kws:
        logger.warning("[搜帖任务] 选品库 (promo_items) 中没有启用商品的搜索关键词，本轮退出")
        return {
            "ok": False,
            "message": "选品库 (promo_items) 中没有启用商品的搜索关键词 (keywords)，请先由上游填入后再拉取",
        }

    eff_detail_limit = max(0, int(detail_limit or 0))
    kw_preview = "/".join(target_kws)
    logger.info(
        f"🔎 [搜帖] 开始 | {len(target_kws)}词: {kw_preview} | 每词{limit}卡 / 详抓上限={eff_detail_limit or '不限'}"
    )

    active_items = store.list_items(enabled_only=True)
    if item_ids:
        wanted = set(str(x).strip() for x in item_ids if str(x).strip())
        active_items = [it for it in active_items if it["item_id"] in wanted]

    card_screen_stats: Dict[str, Any] = {}
    plat_lower = str(platform or PLATFORM).strip().lower()

    p_cfgs = {k: dict(v) for k, v in PLATFORM_HARVEST_CONFIGS.items()}
    xhs_cfg = dict(p_cfgs.get("xiaohongshu") or {})
    if observer_user_data_dir:
        xhs_cfg["burner_user_data_dir"] = observer_user_data_dir
    xhs_cfg["max_comments"] = int(max_comments)
    xhs_cfg["headless"] = bool(headless)
    xhs_cfg["sort"] = str(sort or SEARCH_SORT)
    if plat_lower == "xiaohongshu" and active_items:
        def _card_selector(merged_cards: List[Dict[str, Any]], kw_by_note_id: Dict[str, List[str]]) -> List[Dict[str, Any]]:
            selected, stats = _screen_and_rank_search_cards(
                store,
                merged_cards,
                kw_by_note_id,
                platform=plat_lower,
                items=active_items,
                detail_limit=eff_detail_limit,
                incremental_min_delta=incremental_min_delta,
                llm_fn=card_screen_llm_fn,
                logger=logger,
            )
            card_screen_stats.update(stats)
            return selected

        xhs_cfg["card_selector"] = _card_selector
    p_cfgs["xiaohongshu"] = xhs_cfg

    eff_harvest = harvest_fn or harvest_by_keywords
    res = eff_harvest(
        target_kws,
        platforms=[plat_lower],
        per_platform_limit=max(1, int(limit)),
        hours_back=0,
        fetch_comments=True,
        fetch_external_links=False,
        download_media=download_media,
        save_to_mongo=True,
        collection_name=store.raw_posts_name,
        platform_configs=p_cfgs,
    )
    if card_screen_stats:
        res["card_screen"] = card_screen_stats

    p_health = res.get("platform_health") or {}
    has_critical = any(
        isinstance(h, dict) and str(h.get("health_status") or "").lower() == "critical"
        for h in p_health.values()
    )
    res["ok"] = not bool(res.get("platform_errors")) and not has_critical
    elapsed = round(time.monotonic() - t0, 1)
    if not res["ok"] and not res.get("message"):
        alerts = res.get("ops_alerts") or []
        res["message"] = "; ".join(str(a) for a in alerts[:3]) or "平台拉取异常或观察账号处于冷却/风控状态"
    if not res["ok"]:
        logger.warning(f"⚠️ [搜帖] 异常或受限 ({elapsed}s): {res.get('message')}")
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
    health_guard: Optional[BurnerHealthGuard] = None,
) -> Dict[str, Any]:
    """
    全量巡逻近 N 小时（默认 24 小时）内发出及尚未首查的已发评论（按发送时间倒序，不截断）：
    1. 严禁发评账号目录与观察号目录相同；
    2. 与搜帖采集共享观察号冷却护栏；巡逻途中一旦遭遇验证码或掉线，立即熔断本轮后续帖子并挂起冷却；
    3. 客观保存挂在我方评论下的全部楼中楼子回复（含我方自己的回复，不做过滤）；
    4. 把本趟访问顺带拉回的最新评论列表与帖子详情同步更新回公共原帖库。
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
    t0 = time.monotonic()
    synced_post_keys: set[str] = set()
    to_patrol = store.find_actions_to_patrol(plat, window_hours=window_hours, now_ts=now)
    if not to_patrol:
        return summary

    eff_guard: Optional[BurnerHealthGuard] = health_guard
    if eff_guard is None and plat == "xiaohongshu" and observer_norm and observer_norm == _norm_dir(OBSERVER_USER_DATA_DIR):
        eff_guard = create_xhs_observer_guard(observer_user_data_dir)
    if eff_guard is not None:
        in_cd, left_sec, cd_reason = eff_guard.check_cooldown("xhs_pull")
        if in_cd:
            msg = f"观察号处于冷却保护期（剩余 {left_sec // 60 + 1} 分钟），本轮跳过巡逻: {cd_reason}"
            logger.warning(f"👀 [巡逻] ⏸ {msg}")
            summary["errors"].append(msg)
            summary["skipped_cooldown"] = True
            return summary

    for idx, (post, action) in enumerate(to_patrol, start=1):
        aid = str(action.get("sent_by_account") or "")
        if observer_norm and poster_dirs.get(aid) and observer_norm == poster_dirs[aid]:
            msg = f"严禁使用发评账号 ({aid}) 同目录自我巡逻，请改用独立观察号"
            logger.warning(f"👀 [巡逻] ⛔拦截 ({aid}): {msg}")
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

        all_comments = v_res.get("all_comments") or []
        note_detail = v_res.get("note_detail")
        if all_comments or note_detail:
            if store.sync_patrol_snapshot_to_raw_posts(post, all_comments=all_comments, note_detail=note_detail):
                if post["post_key"] not in synced_post_keys:
                    synced_post_keys.add(post["post_key"])
                    summary["synced_raw_posts"] += 1

        if vis == "visible":
            summary["visible"] += 1
            if int(rec.get("thread_replies_count") or 0) > 0:
                logger.info(
                    f"👀 [巡逻] ✅可见+新回复 [{aid}] 《{post.get('post_title') or post['post_key']}》 | 赞{likes} / 楼层回复{rec.get('thread_replies_count', 0)}条"
                )
        elif vis == "folded":
            summary["folded"] += 1
            logger.warning(f"👀 [巡逻] ⚠️折叠 [{aid}] 《{post.get('post_title') or post['post_key']}》: {err_msg}")
        else:
            summary["inconclusive"] += 1
            logger.warning(f"👀 [巡逻] ❓未决 [{aid}|{err_code}] 《{post.get('post_title') or post['post_key']}》: {err_msg}")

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

        is_risk_or_offline = bool(
            v_res.get("is_risk_blocked")
            or v_res.get("is_offline")
            or err_code in ("RISK_CONTROL_BLOCKED", "ACCOUNT_OFFLINE")
        )
        if is_risk_or_offline:
            if eff_guard is not None:
                eff_guard.mark_cooldown(
                    "xhs_pull",
                    reason=f"{err_code or 'RISK_CONTROL_BLOCKED'}: {err_msg[:120]}",
                    channel="巡逻验存",
                    status="offline" if v_res.get("is_offline") else "risk",
                )
            remaining = len(to_patrol) - idx
            stop_msg = (
                f"巡逻遇到{'账号掉线' if v_res.get('is_offline') else '验证码/风控'}拦截，"
                f"立即熔断本轮剩余 {remaining} 条验存并挂起冷却"
            )
            logger.warning(f"👀 [巡逻] 🛑 {stop_msg}")
            summary["errors"].append(stop_msg)
            break

    return summary


# ==============================================================================
# 任务 3 分支 A：全量新帖 + >=5条增量 -> 每批 20 篇初筛 -> 单帖精写（零擅自过滤）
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
    - 不以关键词过滤帖子、不以商业标签跳过主帖、不截断原帖正文、不做内容/敏感词拦截；
    - 全量拉取未处理新帖与新增评论 >= 5 条的老帖，每批 20 篇打包调 `batch_screen.md` 初筛；
    - 初筛过关后调 `reply_post_and_comments.md` 单帖精写，全量保存过与不过的判断原因。
    """
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    t0 = time.monotonic()
    logger = _get_logger()
    enabled_items = store.list_items(enabled_only=True, limit=200)
    items_catalog_json = json.dumps(_build_item_cards_view(enabled_items), ensure_ascii=False, indent=2)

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

        if ("post", "") in existing_targets:
            can_comment_post, post_deny_reason = False, "此前已针对主帖生成或发送过评论"
        elif "__post__" in skipped_ids:
            can_comment_post, post_deny_reason = False, "此前已判定主帖无需回复"
        else:
            can_comment_post, post_deny_reason = True, ""

        # 唯一跳过调用情况：整篇帖子主帖已判定且本轮没有任何新增待审评论（纯防重复）
        if not can_comment_post and not targets_to_judge:
            reason = post_deny_reason or "无新增待判断目标"
            store.save_deep_gen_result(
                post_meta,
                scan_status="matched" if has_prior_valid else "skipped",
                scan_note=reason,
                comments_count=cmt_count,
                decision_logs=[
                    {
                        "at": now,
                        "stage": "dedup_skip",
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
            }
        )

    # 阶段 1：每批 20 篇批量初筛
    deep_queue: List[Dict[str, Any]] = []
    eff_batch = max(1, int(batch_size))
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")
    total_batches = (len(screen_queue) + eff_batch - 1) // eff_batch if screen_queue else 0

    for batch_idx, start_idx in enumerate(range(0, len(screen_queue), eff_batch), start=1):
        batch = screen_queue[start_idx : start_idx + eff_batch]
        batch_view = [
            {
                "post_key": ctx["post_meta"]["post_key"],
                "是否增量重扫": ctx["is_incremental"],
                "本次新增评论数": ctx["delta_comments"],
                "是否允许评论主帖": ctx["can_comment_post"],
                "帖子标题": ctx["post_title"] or "（无标题）",
                "帖子正文": ctx["post_body"],
                "待判断网友评论": [{"comment_id": t["comment_id"], "评论内容": t["评论内容"]} for t in ctx["targets_to_judge"]],
            }
            for ctx in batch
        ]
        prompt, prompt_meta = render_prompt_template(
            BATCH_SCREEN_PROMPT_REL,
            {
                "PLATFORM_NAME": plat_name,
                "ITEMS_CATALOG_JSON": items_catalog_json,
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
            logger.warning(f"⚠️ [生成] 初筛批 {batch_idx}/{total_batches} 模型异常，留待下轮重试")
            continue

        result_by_key = {
            str(r.get("post_key") or "").strip(): r
            for r in parsed["results"]
            if isinstance(r, dict) and r.get("post_key")
        }

        batch_pass = 0
        batch_rej = 0
        for ctx in batch:
            pk = ctx["post_meta"]["post_key"]
            res_entry = result_by_key.get(pk)
            if res_entry is None:
                continue
            worth = bool(res_entry.get("worth_deep_gen"))
            s_reason = str(res_entry.get("reason") or "").strip() or ("初筛通过" if worth else "初筛未通过")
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
                batch_pass += 1
                summary["screen_passed"] += 1
                deep_queue.append(ctx)
            else:
                batch_rej += 1
                summary["screen_rejected"] += 1
                if not ctx["has_prior_valid"]:
                    summary["posts_skipped"] += 1

    # 阶段 2：单帖精写（仅初筛通过的帖子进入）
    template_usage: Dict[str, int] = store.get_recent_template_usage(source=plat, limit_posts=100) if deep_queue else {}
    for deep_idx, ctx in enumerate(deep_queue, start=1):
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

        deep_items_catalog_json = json.dumps(
            _build_item_cards_view(
                enabled_items,
                include_templates=True,
                template_usage=template_usage,
                rotate_offset=deep_idx - 1,
            ),
            ensure_ascii=False,
            indent=2,
        )
        prompt, prompt_meta = render_prompt_template(
            DEEP_REPLY_PROMPT_REL,
            {
                "PLATFORM_NAME": plat_name,
                "POST_TITLE": ctx["post_title"] or "（无标题）",
                "POST_BODY": ctx["post_body"] or "（无正文）",
                "CAN_COMMENT_POST": "是" if ctx["can_comment_post"] else f"否（{ctx['post_deny_reason']}）",
                "EXISTING_COMMENTS_CONTEXT": existing_ctx,
                "TARGETS_TO_JUDGE_JSON": json.dumps(ctx["targets_to_judge"], ensure_ascii=False, indent=2),
                "ITEMS_CATALOG_JSON": deep_items_catalog_json,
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
            summary["llm_errors"] += 1
            logger.warning(f"⚠️ [生成] 精写异常 《{ctx['post_title'] or ctx['post_meta']['post_key']}》，留待下轮重试")
            continue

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
            template_id = str(raw_rep.get("template_id") or "").strip()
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

            act = make_action(
                item_id=picked_id,
                template_id=template_id,
                target_type=ttype,
                target_comment_id=tcid,
                target_comment_author=target_author,
                target_comment_text=target_text,
                parent_action_id="",
                designated_account="",  # 分支 A 通用评论，所有健康发评号都可领取
                text=text,
                images=[],
                reason=reason,
                status="ready",
            )
            generated_actions.append(act)
            handled_targets.add(tkey)
            if template_id:
                template_usage[template_id] = int(template_usage.get(template_id, 0)) + 1
            target_tag = "主帖" if ttype == "post" else "评"
            tpl_tag = f"|{template_id}" if template_id else ""
            post_label = ctx["post_title"] or ctx["post_meta"]["post_key"]
            logger.info(f'✍️ [生成] +待发 [{target_tag}{tpl_tag}] 《{post_label}》 -> "{text}"')
            decision_logs.append(
                {
                    "at": now,
                    "stage": "deep_gen",
                    "target_type": ttype,
                    "target_comment_id": tcid,
                    "passed": True,
                    "template_id": template_id,
                    "reason": reason,
                }
            )
            ready_cnt += 1
            summary["actions_ready"] += 1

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
# 任务 3 分支 B：独立追问回复（无原商品停用过滤，允许自由推荐其他商品或整体网站）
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
    - 直接传入原关联商品（如有，不限制其是否仍启用）、当前全部启用商品清单及完整客观楼层对话；
    - 无论回否皆在 `decision_logs` 中留存原因；决定回复时锁定 `designated_account = 原评论发送账号`。
    """
    plat = str(platform or PLATFORM).strip().lower()
    now = int(now_ts if now_ts is not None else time.time())
    t0 = time.monotonic()
    logger = _get_logger()
    enabled_items = store.list_items(enabled_only=True, limit=200)
    items_catalog_json = json.dumps(_build_item_cards_view(enabled_items), ensure_ascii=False, indent=2)
    work_list = store.find_followups_for_branch_b(source=plat)
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")

    summary: Dict[str, Any] = {
        "ok": True,
        "platform": plat,
        "followups_scanned": len(work_list),
        "actions_ready": 0,
        "followups_skipped": 0,
        "llm_errors": 0,
    }

    for idx, fw in enumerate(work_list, start=1):
        pk = fw["post_key"]
        promo_post = fw["promo_post"]
        raw_post = fw.get("raw_post")
        parent_action = fw["parent_action"]
        new_reply = fw["new_reply"]
        full_thread = fw["full_thread"]
        cid = str(new_reply.get("comment_id") or "").strip()

        orig_item_id = str(parent_action.get("item_id") or "").strip()
        orig_item = store.get_item(orig_item_id) if orig_item_id else None
        orig_item_view = _build_item_cards_view([orig_item])[0] if orig_item else None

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
                "POST_BODY": post_body or "（原帖正文未附带）",
                "ORIGINAL_ITEM_JSON": json.dumps(orig_item_view, ensure_ascii=False, indent=2),
                "ITEMS_CATALOG_JSON": items_catalog_json,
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
            summary["llm_errors"] += 1
            logger.warning(f"⚠️ [追问] 模型异常 《{post_title or pk}》，留待下轮重试")
            continue

        should_reply = bool(parsed.get("should_reply"))
        text = str(parsed.get("text") or "").strip()
        picked_item_id = str(parsed.get("item_id") or "").strip()
        reason = str(parsed.get("reason") or "").strip()

        if should_reply and text:
            act = make_action(
                item_id=picked_item_id,
                target_type="comment",
                target_comment_id=cid,
                target_comment_author=str(new_reply.get("author_name") or ""),
                target_comment_text=str(new_reply.get("content") or ""),
                parent_action_id=parent_action.get("action_id", ""),
                designated_account=parent_action.get("sent_by_account", ""),  # 追问固定交回原账号发送
                text=text,
                images=[],
                reason=reason,
                status="ready",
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
                    "passed": True,
                    "reason": reason,
                },
                now_ts=now,
            )
            summary["actions_ready"] += 1
            logger.info(
                f'✍️ [追问] +待发 [{act["designated_account"] or "通用"}] 《{post_title or pk}》 回复「{new_reply.get("author_name") or "网友"}」 -> "{text}"'
            )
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
    """统一运行分支 A（每批 20 篇初筛→单帖精写）与分支 B（追问独立生成）。"""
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
        "actions_created": int(branch_a.get("actions_created") or 0) + int(branch_b.get("actions_ready") or 0),
        "actions_ready": int(branch_a.get("actions_ready") or 0) + int(branch_b.get("actions_ready") or 0),
        "llm_errors": int(branch_a.get("llm_errors") or 0) + int(branch_b.get("llm_errors") or 0),
    }


# ==============================================================================
# 任务 4：极简安全发评（先查资格 -> 先专用后通用 -> 领即不可逆锁定，永不重发）
# ==============================================================================
def _resolve_reply_parent_id(store: PromoStore, post: Dict[str, Any], action: Dict[str, Any]) -> str:
    """当待发评论目标是某条楼中楼子评论时，解析其所属顶层主评 ID 以便直达展开。"""
    if str(action.get("target_type") or "") != "comment":
        return ""
    tcid = str(action.get("target_comment_id") or "").strip()
    if not tcid:
        return ""
    post_id = str(post.get("post_id") or "").strip()

    try:
        raw = store.get_raw_post(post.get("source", ""), post_id)
    except Exception:
        raw = None
    if isinstance(raw, dict):
        for c in raw.get("comments") or []:
            if not isinstance(c, dict):
                continue
            if str(c.get("reply_id") or c.get("comment_id") or "").strip() == tcid:
                pid = str(c.get("parent_id") or "").strip()
                if pid and pid != post_id and pid != tcid:
                    return pid
                break

    parent_aid = str(action.get("parent_action_id") or "").strip()
    if parent_aid:
        for act in post.get("actions") or []:
            if str(act.get("action_id") or "").strip() == parent_aid:
                scid = str(act.get("sent_comment_id") or "").strip()
                if scid and scid != tcid:
                    return scid
    return ""


def _invoke_post_comment(
    client: Any,
    store: PromoStore,
    post: Dict[str, Any],
    action: Dict[str, Any],
    *,
    note_url: str,
    text: str,
    user_data_dir: str,
    dry_run: bool,
    headless: bool,
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "reply_to_comment_id": action.get("target_comment_id", ""),
        "image_paths": None,
        "dry_run": dry_run,
        "headless": headless,
    }
    reply_parent_id = _resolve_reply_parent_id(store, post, action)
    if reply_parent_id:
        try:
            if "reply_parent_comment_id" in inspect.signature(client.post_comment).parameters:
                kwargs["reply_parent_comment_id"] = reply_parent_id
        except Exception:
            pass
    return client.post_comment(note_url, text, user_data_dir, **kwargs)


def dispatch_replies(
    store: PromoStore,
    *,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    limit: int = DISPATCH_LIMIT,
    daily_limit: int = DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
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
    t0 = time.monotonic()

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
        logger.warning(f"📤 [发评] ⚠️ {summary['message']}")
        return summary

    healthy_pool: List[Dict[str, Any]] = []
    for acc in enabled_accounts:
        st = store.check_account_available(
            acc,
            consecutive_folded_limit=consecutive_folded_limit,
            daily_limit=daily_limit,
            now_ts=_now(),
        )
        summary["account_statuses"][acc["account_id"]] = st
        if st["allowed"]:
            healthy_pool.append(acc)
        else:
            logger.warning(f"📤 [发评] ⏸ 账号跳过 {acc['account_id']} ({st['state']}): {st['reason']}")

    if not healthy_pool:
        summary["message"] = "当前所有发评账号均无发评资格（已暂停或停用）"
        logger.warning(f"📤 [发评] ⚠️ {summary['message']}")
        return summary

    budget = max(0, int(limit or 0))
    if dry_run:
        acc_by_id = {a["account_id"]: a for a in healthy_pool}
        for i, (post, action) in enumerate(store.list_ready_actions(source=plat, limit=budget)):
            des = str(action.get("designated_account") or "").strip()
            acc = acc_by_id.get(des) if des else healthy_pool[i % len(healthy_pool)]
            if acc is None:
                continue
            text = str(action.get("text") or "").strip()
            if not text:
                summary["attempted"] += 1
                summary["failed"] += 1
                summary["results"].append(
                    {
                        "ok": False,
                        "dry_run": True,
                        "account_id": acc["account_id"],
                        "post_key": post["post_key"],
                        "action_id": action["action_id"],
                        "error_code": "EMPTY_CONTENT",
                        "message": "评论正文为空",
                    }
                )
                continue
            note_url = resolve_xhs_note_url(post.get("post_url", ""), post_id=post.get("post_id", ""), platform_extra=post.get("platform_extra"))
            res = _invoke_post_comment(
                client,
                store,
                post,
                action,
                note_url=note_url,
                text=text,
                user_data_dir=acc["user_data_dir"],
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
                    "text": text,
                }
            )
        logger.info(
            f"[发评任务-预演] 完成 | 尝试: {summary['attempted']} | 模拟成功: {summary['sent']} | 模拟失败: {summary['failed']} "
            f"| 耗时: {round(time.monotonic() - t0, 1)}s"
        )
        return summary

    idx = 0
    while healthy_pool and (budget == 0 or summary["sent"] < budget):
        cur_ts = _now()
        acc = healthy_pool[idx % len(healthy_pool)]
        st = store.check_account_available(
            acc,
            consecutive_folded_limit=consecutive_folded_limit,
            daily_limit=daily_limit,
            now_ts=cur_ts,
        )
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
        text = str(action.get("text") or "").strip()
        if not text:
            store.mark_action_failed(
                post["post_key"],
                action["action_id"],
                account_id=acc["account_id"],
                error_code="EMPTY_CONTENT",
                error_message="评论正文为空",
                now_ts=cur_ts,
            )
            summary["attempted"] += 1
            summary["failed"] += 1
            idx += 1
            continue

        summary["attempted"] += 1
        note_url = resolve_xhs_note_url(post.get("post_url", ""), post_id=post.get("post_id", ""), platform_extra=post.get("platform_extra"))
        res = _invoke_post_comment(
            client,
            store,
            post,
            action,
            note_url=note_url,
            text=text,
            user_data_dir=acc["user_data_dir"],
            dry_run=False,
            headless=headless,
        )
        after_ts = _now()

        if res.get("ok"):
            cid = str(res.get("comment_id") or "")
            store.mark_action_sent(post["post_key"], action["action_id"], account_id=acc["account_id"], comment_id=cid, sent_at=after_ts)
            target_tag = "主帖" if action.get("target_type") == "post" else "评"
            post_label = post.get("post_title") or post["post_key"]
            logger.info(f'📤 [发评] ✅ [{acc["account_id"]}|{target_tag}] 《{post_label}》 -> "{text}" (cid={cid})')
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
                    "text": text,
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

            post_label = post.get("post_title") or post["post_key"]
            logger.warning(f"📤 [发评] ❌ [{acc['account_id']}|{err_code}] 《{post_label}》: {err_msg}（已停发不重发）")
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
