# -*- coding: utf-8 -*-
"""
推广工作台 3 个独立微流程 (`promotion/flows.py`)
==============================================
每个账号完全对等，各自独立运行以下 3 个互不耦合的微流程：
1. `run_browse_comment_flow` : 轮换搜 1 词 -> 卡面挑卡 -> 点卡进弹窗看详情与前排评论 -> 当场评主帖/回指定评论（每轮至多 1 条）
2. `run_followup_flow`       : 点进「通知->评论和@」-> 查网友追问 -> 当场行内回复（每轮至多 1 条）
3. `run_verify_others_flow`  : 抽检其他账号发出满 30 分钟且未首查的评论（每条一生只查 1 次）
"""
import time
from typing import Any, Callable, Dict, Optional

from common.common_utils import setup_logger
from common.post_utils import get_unified_post_text
from platforms.xhs_actions import build_xhs_note_url, parse_xhs_note_url
from promotion.brain import decide_followup_reply, decide_note_comment, pick_cards_to_open
from promotion.config import (
    CONSECUTIVE_FOLDED_LIMIT,
    DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    INCREMENTAL_COMMENT_MIN_DELTA,
    OPEN_NOTES_PER_ROUND,
    PLATFORM,
    READ_COMMENTS_LIMIT,
    SEARCH_CARDS_LIMIT,
    SEARCH_SORT,
    VERIFY_COMMENTS_LIMIT,
    VERIFY_MAX_PER_ROUND,
    VERIFY_MIN_AGE_SEC,
)
from promotion.store import PromoStore


def _get_logger():
    return setup_logger(app_name="promotion")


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


def _mark_session_cooldown_if_needed(store: PromoStore, account_id: str, res: Dict[str, Any]) -> bool:
    if not (res.get("is_risk_blocked") or res.get("is_offline")):
        return False
    status = "offline" if res.get("is_offline") else "risk"
    store.mark_account_cooldown(account_id, str(res.get("message") or res.get("error_code") or "blocked"), status=status)
    return True


def run_browse_comment_flow(
    session: Any,
    store: PromoStore,
    account: Dict[str, Any],
    *,
    keyword: str = "",
    dry_run: bool = False,
    sort: str = SEARCH_SORT,
    search_limit: int = SEARCH_CARDS_LIMIT,
    open_limit: int = OPEN_NOTES_PER_ROUND,
    max_comments: int = READ_COMMENTS_LIMIT,
    daily_limit: int = DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    incremental_min_delta: int = INCREMENTAL_COMMENT_MIN_DELTA,
    card_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    """微流程 1：搜 1 词 -> 挑卡 -> 点开弹窗看详情 -> 当场评主帖或回复眼前指定评论（每轮至多 1 条）。"""
    logger = _get_logger()
    now = int(now_ts if now_ts is not None else time.time())
    aid = str(account.get("account_id") or "").strip()
    plat = str(account.get("platform") or PLATFORM).strip().lower()

    st = store.check_account_available(
        account,
        consecutive_folded_limit=consecutive_folded_limit,
        daily_limit=daily_limit,
        now_ts=now,
        require_comment_quota=True,
    )
    if not st["allowed"]:
        return {
            "ok": True,
            "task": "browse_comment",
            "account_id": aid,
            "skipped": True,
            "skip_reason": st["state"],
            "message": st["reason"],
            "opened": 0,
            "sent": 0,
            "failed": 0,
        }

    enabled_items = store.list_items(enabled_only=True, limit=200)
    eff_kw = str(keyword or "").strip()
    if not eff_kw:
        kws = store.get_active_keywords()
        eff_kw = kws[0] if kws else ""
    if not eff_kw:
        return {
            "ok": False,
            "task": "browse_comment",
            "account_id": aid,
            "message": "选品库 (promo_items) 中没有启用商品的搜索关键词",
            "opened": 0,
            "sent": 0,
            "failed": 0,
        }

    s_res = session.search_keyword(eff_kw, sort=sort, limit=search_limit)
    if not s_res.get("ok"):
        _mark_session_cooldown_if_needed(store, aid, s_res)
        return {
            "ok": False,
            "task": "browse_comment",
            "account_id": aid,
            "keyword": eff_kw,
            "error_code": s_res.get("error_code", ""),
            "message": s_res.get("message", "搜索失败"),
            "opened": 0,
            "sent": 0,
            "failed": 0,
        }

    cards = list(s_res.get("items") or [])
    kw_map = {str(c.get("note_id") or ""): [eff_kw] for c in cards if c.get("note_id")}
    store.save_search_cards_to_raw_posts(cards, kw_map, source=plat)

    candidates = []
    for c in cards:
        nid = str(c.get("note_id") or "").strip()
        if not nid:
            continue
        skip, _why = store.should_skip_card(
            f"{plat}:{nid}",
            current_comment_count=int(c.get("comment_count") or 0),
            incremental_min_delta=incremental_min_delta,
        )
        if not skip:
            candidates.append(c)

    selected_cards, decisions = pick_cards_to_open(
        candidates,
        enabled_items,
        open_limit=open_limit,
        keyword=eff_kw,
        platform=plat,
        llm_fn=card_llm_fn,
    )
    for c in candidates:
        nid = str(c.get("note_id") or "").strip()
        pk = f"{plat}:{nid}"
        dec_info = decisions.get(pk) or {}
        store.save_card_screen_result(
            {
                "post_key": pk,
                "source": plat,
                "post_id": nid,
                "post_url": str(c.get("note_url") or ""),
                "post_title": str(c.get("title") or "").strip(),
                "platform_extra": {
                    "xsec_token": str(c.get("xsec_token") or "").strip(),
                    "xsec_source": str(c.get("xsec_source") or "pc_search").strip(),
                    "search_keywords": [eff_kw],
                },
            },
            decision=str(dec_info.get("decision") or "uncertain"),
            priority=dec_info.get("priority"),
            reason=str(dec_info.get("reason") or ""),
            now_ts=now,
        )

    summary: Dict[str, Any] = {
        "ok": True,
        "task": "browse_comment",
        "account_id": aid,
        "keyword": eff_kw,
        "cards_found": len(cards),
        "candidates": len(candidates),
        "selected": len(selected_cards),
        "opened": 0,
        "sent": 0,
        "failed": 0,
        "llm_errors": 0,
    }
    if not selected_cards:
        return summary

    template_usage = store.get_recent_template_usage(source=plat, limit_posts=100)
    for idx, card in enumerate(selected_cards):
        nid = str(card.get("note_id") or "").strip()
        pk = f"{plat}:{nid}"
        if store.has_proactive_comment(pk):
            continue

        det_res = session.open_card_and_read(nid, summary_hint=card, max_comments=max_comments)
        try:
            if not det_res.get("ok"):
                if _mark_session_cooldown_if_needed(store, aid, det_res):
                    summary["ok"] = False
                    summary["message"] = det_res.get("message", "")
                    break
                continue

            summary["opened"] += 1
            detail = det_res["detail"]
            visible_cids = det_res.get("visible_comment_ids")
            store.save_note_detail_to_raw_posts(detail, search_keywords=[eff_kw], source=plat)

            dec = decide_note_comment(
                detail,
                enabled_items,
                visible_comment_ids=visible_cids,
                can_comment_post=not store.has_proactive_comment(pk),
                template_usage=template_usage,
                rotate_offset=idx,
                platform=plat,
                llm_fn=reply_llm_fn,
            )
            if not dec.get("ok"):
                summary["llm_errors"] += 1
                continue

            post_meta = {
                "source": plat,
                "post_id": nid,
                "post_key": pk,
                "post_url": str(detail.get("note_url") or card.get("note_url") or ""),
                "post_title": str(detail.get("title") or card.get("title") or "").strip(),
                "platform_extra": {
                    "xsec_token": str(detail.get("xsec_token") or card.get("xsec_token") or "").strip(),
                    "xsec_source": str(detail.get("xsec_source") or "pc_search").strip(),
                    "search_keywords": [eff_kw],
                },
            }
            cmt_count = len(detail.get("comments") or [])
            chosen = dec.get("reply")
            if chosen is None:
                store.record_post_skipped(
                    post_meta,
                    comments_count=cmt_count,
                    reason=dec.get("post_decision_reason") or "大模型判断暂不回复",
                    skipped_target_ids=list(dec.get("judge_cids") or []) + ["__post__"],
                    decision_logs=[
                        {
                            "at": now,
                            "stage": "deep_gen_summary",
                            "target_type": "post",
                            "target_comment_id": "",
                            "passed": False,
                            "reason": dec.get("post_decision_reason") or "大模型判断暂不回复",
                        }
                    ],
                    now_ts=now,
                )
                continue

            if dry_run:
                c_res = session.comment_on_current_note(
                    chosen["text"],
                    note_id=nid,
                    reply_to_comment_id=chosen["target_comment_id"],
                    dry_run=True,
                )
                if c_res.get("ok"):
                    summary["sent"] += 1
                else:
                    summary["failed"] += 1
                    _mark_session_cooldown_if_needed(store, aid, c_res)
                break

            claimed = store.claim_proactive_action(
                post_meta,
                chosen,
                aid,
                comments_count=cmt_count,
                decision_logs=[
                    {
                        "at": now,
                        "stage": "deep_gen",
                        "target_type": chosen["target_type"],
                        "target_comment_id": chosen["target_comment_id"],
                        "passed": True,
                        "template_id": chosen.get("template_id", ""),
                        "reason": chosen.get("reason", ""),
                    }
                ],
                scan_note=dec.get("post_decision_reason") or chosen.get("reason", ""),
                now_ts=now,
            )
            if claimed is None:
                continue

            c_res = session.comment_on_current_note(
                chosen["text"],
                note_id=nid,
                reply_to_comment_id=chosen["target_comment_id"],
                dry_run=False,
            )
            after_ts = int(now_ts) if now_ts is not None else int(time.time())
            if c_res.get("ok"):
                cid = str(c_res.get("comment_id") or "")
                store.mark_action_sent(pk, claimed["action_id"], account_id=aid, comment_id=cid, sent_at=after_ts)
                summary["sent"] += 1
                tag = "主帖" if chosen["target_type"] == "post" else "指定评"
                logger.info(f'📤 [搜看评] ✅ [{aid}|{tag}] 《{post_meta["post_title"] or pk}》 -> "{chosen["text"]}" (cid={cid})')
            else:
                store.mark_action_failed(
                    pk,
                    claimed["action_id"],
                    account_id=aid,
                    error_code=str(c_res.get("error_code") or ""),
                    error_message=str(c_res.get("message") or ""),
                    now_ts=after_ts,
                )
                if _mark_session_cooldown_if_needed(store, aid, c_res):
                    summary["ok"] = False
                    summary["message"] = c_res.get("message", "")
                summary["failed"] += 1
                logger.warning(f"📤 [搜看评] ❌ [{aid}|{c_res.get('error_code', '')}] 《{post_meta['post_title'] or pk}》: {c_res.get('message', '')}")
            break
        finally:
            session.close_note_modal()

    return summary


def run_followup_flow(
    session: Any,
    store: PromoStore,
    account: Dict[str, Any],
    *,
    dry_run: bool = False,
    daily_limit: int = DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    """微流程 2：查看自己「通知 -> 评论和@」，发现网友追问即行内回复（每轮至多 1 条）。"""
    logger = _get_logger()
    now = int(now_ts if now_ts is not None else time.time())
    aid = str(account.get("account_id") or "").strip()
    plat = str(account.get("platform") or PLATFORM).strip().lower()

    st = store.check_account_available(
        account,
        consecutive_folded_limit=consecutive_folded_limit,
        daily_limit=daily_limit,
        now_ts=now,
        require_comment_quota=True,
    )
    if not st["allowed"]:
        return {
            "ok": True,
            "task": "reply_followup",
            "account_id": aid,
            "skipped": True,
            "skip_reason": st["state"],
            "message": st["reason"],
            "checked": 0,
            "sent": 0,
            "failed": 0,
        }

    if store.count_sent_actions_by_account(aid, source=plat) == 0:
        return {
            "ok": True,
            "task": "reply_followup",
            "account_id": aid,
            "skipped": True,
            "skip_reason": "no_sent_history",
            "message": "该账号暂无已发评论记录，跳过看通知",
            "checked": 0,
            "sent": 0,
            "failed": 0,
        }

    n_res = session.list_comment_notifications()
    if not n_res.get("ok"):
        _mark_session_cooldown_if_needed(store, aid, n_res)
        return {
            "ok": False,
            "task": "reply_followup",
            "account_id": aid,
            "error_code": n_res.get("error_code", ""),
            "message": n_res.get("message", "通知列表读取失败"),
            "checked": 0,
            "sent": 0,
            "failed": 0,
        }

    enabled_items = store.list_items(enabled_only=True, limit=200)
    notifications = list(n_res.get("items") or [])
    summary: Dict[str, Any] = {
        "ok": True,
        "task": "reply_followup",
        "account_id": aid,
        "notifications": len(notifications),
        "checked": 0,
        "sent": 0,
        "failed": 0,
        "llm_errors": 0,
    }

    for notif in notifications:
        if notif.get("type") != "comment/comment":
            continue
        reply_cid = str(notif.get("comment_id") or "").strip()
        target_our_cid = str(notif.get("target_comment_id") or "").strip()
        content = str(notif.get("comment_content") or "").strip()
        if not reply_cid or not target_our_cid or not content:
            continue

        parent = store.find_parent_action_by_comment_id(aid, target_our_cid, source=plat)
        if parent is None:
            continue
        promo_post, parent_action = parent
        pk = promo_post["post_key"]
        if store.is_followup_handled(pk, reply_cid):
            continue

        summary["checked"] += 1
        orig_item_id = str(parent_action.get("item_id") or "").strip()
        orig_item = store.get_item(orig_item_id) if orig_item_id else None
        raw_post = store.get_raw_post(plat, promo_post.get("post_id", ""))
        post_title = str(promo_post.get("post_title") or notif.get("note_title") or "")
        post_body = get_unified_post_text(raw_post, include_comments=False).strip() if raw_post else ""

        dec = decide_followup_reply(
            notif,
            parent_action=parent_action,
            orig_item=orig_item,
            enabled_items=enabled_items,
            post_title=post_title,
            post_body=post_body,
            platform=plat,
            llm_fn=followup_llm_fn,
        )
        if not dec.get("ok"):
            summary["llm_errors"] += 1
            continue

        if not dec.get("should_reply"):
            store.record_followup_skipped(
                pk,
                handled_comment_id=reply_cid,
                decision_log={
                    "at": now,
                    "stage": "followup",
                    "target_type": "comment",
                    "target_comment_id": reply_cid,
                    "passed": False,
                    "reason": dec.get("reason") or "无需继续回复",
                },
                now_ts=now,
            )
            continue

        if dry_run:
            r_res = session.reply_notification_row(
                int(notif.get("row_index") or 0),
                str(notif.get("from_nickname") or ""),
                dec["text"],
                note_id=str(notif.get("note_id") or promo_post.get("post_id") or ""),
                reply_to_comment_id=reply_cid,
                dry_run=True,
            )
            if r_res.get("ok"):
                summary["sent"] += 1
            else:
                summary["failed"] += 1
                _mark_session_cooldown_if_needed(store, aid, r_res)
            break

        claimed = store.claim_followup_action(
            pk,
            handled_comment_id=reply_cid,
            action_dict={
                "item_id": dec.get("item_id", ""),
                "target_comment_author": str(notif.get("from_nickname") or ""),
                "target_comment_text": content,
                "parent_action_id": str(parent_action.get("action_id") or ""),
                "designated_account": aid,
                "text": dec["text"],
                "reason": dec.get("reason", ""),
            },
            account_id=aid,
            decision_log={
                "at": now,
                "stage": "followup",
                "target_type": "comment",
                "target_comment_id": reply_cid,
                "passed": True,
                "reason": dec.get("reason", ""),
            },
            now_ts=now,
        )
        if claimed is None:
            continue

        r_res = session.reply_notification_row(
            int(notif.get("row_index") or 0),
            str(notif.get("from_nickname") or ""),
            dec["text"],
            note_id=str(notif.get("note_id") or promo_post.get("post_id") or ""),
            reply_to_comment_id=reply_cid,
            dry_run=False,
        )
        after_ts = int(now_ts) if now_ts is not None else int(time.time())
        if r_res.get("ok"):
            cid = str(r_res.get("comment_id") or "")
            store.mark_action_sent(pk, claimed["action_id"], account_id=aid, comment_id=cid, sent_at=after_ts)
            summary["sent"] += 1
            logger.info(f'💬 [通知追问] ✅ [{aid}] 回复「{notif.get("from_nickname") or "网友"}」 -> "{dec["text"]}" (cid={cid})')
        else:
            store.mark_action_failed(
                pk,
                claimed["action_id"],
                account_id=aid,
                error_code=str(r_res.get("error_code") or ""),
                error_message=str(r_res.get("message") or ""),
                now_ts=after_ts,
            )
            if _mark_session_cooldown_if_needed(store, aid, r_res):
                summary["ok"] = False
                summary["message"] = r_res.get("message", "")
            summary["failed"] += 1
            logger.warning(f"💬 [通知追问] ❌ [{aid}|{r_res.get('error_code', '')}]: {r_res.get('message', '')}")
        break

    return summary


def run_verify_others_flow(
    session: Any,
    store: PromoStore,
    account: Dict[str, Any],
    *,
    min_age_sec: int = VERIFY_MIN_AGE_SEC,
    limit: int = VERIFY_MAX_PER_ROUND,
    max_comments: int = VERIFY_COMMENTS_LIMIT,
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    """微流程 3：抽检其他账号发出已满 30 分钟且尚未查验的评论（每条一生只查 1 次）。"""
    logger = _get_logger()
    now = int(now_ts if now_ts is not None else time.time())
    aid = str(account.get("account_id") or "").strip()
    plat = str(account.get("platform") or PLATFORM).strip().lower()

    st = store.check_account_available(account, now_ts=now, require_comment_quota=False)
    if not st["allowed"]:
        return {
            "ok": True,
            "task": "verify_others",
            "account_id": aid,
            "skipped": True,
            "skip_reason": st["state"],
            "message": st["reason"],
            "checked": 0,
            "visible": 0,
            "folded": 0,
            "inconclusive": 0,
        }

    targets = store.find_actions_to_verify_once(
        aid,
        source=plat,
        min_age_sec=min_age_sec,
        limit=limit,
        now_ts=now,
    )
    if not targets:
        return {
            "ok": True,
            "task": "verify_others",
            "account_id": aid,
            "skipped": True,
            "skip_reason": "nothing_to_verify",
            "message": "暂无待抽检的他号评论",
            "checked": 0,
            "visible": 0,
            "folded": 0,
            "inconclusive": 0,
        }

    summary: Dict[str, Any] = {
        "ok": True,
        "task": "verify_others",
        "account_id": aid,
        "checked": 0,
        "visible": 0,
        "folded": 0,
        "inconclusive": 0,
    }
    for post_doc, act in targets:
        note_url = resolve_xhs_note_url(
            post_doc.get("post_url", ""),
            post_id=post_doc.get("post_id", ""),
            platform_extra=post_doc.get("platform_extra"),
        )
        v_res = session.verify_comment_by_url(
            note_url,
            comment_id=str(act.get("sent_comment_id") or ""),
            expected_text=str(act.get("text") or ""),
            max_comments=max_comments,
        )
        summary["checked"] += 1
        vis = store.save_verify_result(
            post_doc["post_key"],
            act["action_id"],
            verdict=str(v_res.get("verdict") or "inconclusive"),
            likes=int(v_res.get("likes") or 0),
            error_message=str(v_res.get("message") or ""),
            now_ts=int(now_ts) if now_ts is not None else int(time.time()),
        )
        summary[vis] = summary.get(vis, 0) + 1

        sender = str(act.get("sent_by_account") or "")
        title = post_doc.get("post_title") or post_doc["post_key"]
        if vis == "folded":
            logger.warning(f"👀 [抽检他号] ⚠️折叠 [{aid}查{sender}] 《{title}》: {v_res.get('message', '')}")
        elif vis == "visible":
            logger.info(f"👀 [抽检他号] ✅可见 [{aid}查{sender}] 《{title}》")
        else:
            logger.warning(f"👀 [抽检他号] ❓未决 [{aid}查{sender}] 《{title}》: {v_res.get('message', '')}")

        if _mark_session_cooldown_if_needed(store, aid, v_res):
            summary["ok"] = False
            summary["message"] = v_res.get("message", "")
            break

    return summary
