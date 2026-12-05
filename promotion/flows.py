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
from platforms.xhs_actions import build_xhs_note_url, parse_xhs_note_url
from promotion.brain import decide_followup_reply, decide_note_comment, pick_cards_to_open
from promotion.config import (
    CONSECUTIVE_FOLDED_LIMIT,
    DAILY_COMMENT_LIMIT_PER_ACCOUNT,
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


def _clip(text: Any, max_len: int = 22) -> str:
    s = " ".join(str(text or "").split())
    return s if len(s) <= max_len else s[: max(1, max_len - 1)] + "…"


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

    logger.info(f"🔎 [搜看评|{aid}] ▶️ 开始执行：准备搜索关键词「{eff_kw}」（上限 {search_limit} 张，最多详看 {open_limit} 篇）")
    s_res = session.search_keyword(eff_kw, sort=sort, limit=search_limit)
    if not s_res.get("ok"):
        _mark_session_cooldown_if_needed(store, aid, s_res)
        logger.warning(f"🔎 [搜看评|{aid}] ❌ 搜索「{eff_kw}」失败 ({s_res.get('error_code', '')}): {s_res.get('message', '')}")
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
    candidates = []
    for c in cards:
        nid = str(c.get("note_id") or "").strip()
        if not nid:
            continue
        skip, _why = store.should_skip_card(f"{plat}:{nid}")
        if not skip:
            candidates.append(c)

    if not cards:
        logger.info(f"🔎 [搜看评|{aid}] ℹ️ 搜索「{eff_kw}」返回 0 张卡片，本轮结束")
    elif not candidates:
        logger.info(f"🔎 [搜看评|{aid}] ℹ️ 搜到 {len(cards)} 张卡片，全部已处理/跳过，无新候选，本轮结束")
    else:
        logger.info(f"🔎 [搜看评|{aid}] 📋 搜到 {len(cards)} 张卡片，过滤已处理 {len(cards) - len(candidates)} 张，剩余 {len(candidates)} 张交由 AI 卡面初筛...")

    selected_cards, decisions = pick_cards_to_open(
        candidates,
        enabled_items,
        open_limit=open_limit,
        keyword=eff_kw,
        platform=plat,
        llm_fn=card_llm_fn,
    )
    if candidates and not selected_cards:
        logger.info(f"🔎 [搜看评|{aid}] ⏭ AI 卡面初筛未挑中合适帖子（{len(candidates)} 张均淘汰），本轮不看详情，结束")
    elif selected_cards:
        picked_str = " ".join(f"{i + 1}.《{_clip(c.get('title') or c.get('note_id'), 16)}》" for i, c in enumerate(selected_cards))
        logger.info(f"🔎 [搜看评|{aid}] ✅ AI 挑中 {len(selected_cards)} 篇待看详情：{picked_str}")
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
    total_sel = len(selected_cards)
    for idx, card in enumerate(selected_cards):
        nid = str(card.get("note_id") or "").strip()
        pk = f"{plat}:{nid}"
        step = f"[{idx + 1}/{total_sel}]"
        card_title = _clip(card.get("title") or nid, 20)
        if store.has_proactive_comment(pk):
            logger.info(f"🔎 [搜看评|{aid}] {step} ⏭ 《{card_title}》已有主动评论记录，换下一篇")
            continue

        logger.info(f"🔎 [搜看评|{aid}] {step} 🖱️ 点开卡片《{card_title}》读取正文与评论...")
        det_res = session.open_card_and_read(nid, summary_hint=card, max_comments=max_comments)
        try:
            if not det_res.get("ok"):
                logger.warning(f"🔎 [搜看评|{aid}] {step} ⚠️ 打开《{card_title}》失败 ({det_res.get('error_code', '')}): {det_res.get('message', '')}")
                if _mark_session_cooldown_if_needed(store, aid, det_res):
                    summary["ok"] = False
                    summary["message"] = det_res.get("message", "")
                    break
                continue

            summary["opened"] += 1
            detail = det_res["detail"]
            visible_cids = det_res.get("visible_comment_ids")
            real_title = _clip(detail.get("title") or card.get("title") or nid, 20)
            logger.info(
                f"🔎 [搜看评|{aid}] {step} 📖 已读《{real_title}》（抓到 {len(detail.get('comments') or [])} 条评论，"
                f"眼前可见 {len(visible_cids or [])} 条），交由 AI 决策..."
            )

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
                logger.warning(f"🔎 [搜看评|{aid}] {step} ⚠️ AI 决策返回异常，跳过《{real_title}》: {dec.get('post_decision_reason', '')}")
                continue

            post_meta = {
                "source": plat,
                "post_id": nid,
                "post_key": pk,
                "post_url": str(detail.get("note_url") or card.get("note_url") or ""),
                "post_title": str(detail.get("title") or card.get("title") or "").strip(),
                "post_body": str(detail.get("desc") or "").strip(),
                "platform_extra": {
                    "xsec_token": str(detail.get("xsec_token") or card.get("xsec_token") or "").strip(),
                    "xsec_source": str(detail.get("xsec_source") or "pc_search").strip(),
                    "search_keywords": [eff_kw],
                },
            }
            chosen = dec.get("reply")
            if chosen is None:
                skip_why = dec.get("post_decision_reason") or "大模型判断暂不回复"
                logger.info(f"🔎 [搜看评|{aid}] {step} ⏭ AI 判定不回复《{real_title}》：{skip_why}")
                store.record_post_skipped(
                    post_meta,
                    reason=skip_why,
                    now_ts=now,
                )
                continue

            target_desc = (
                "评论主帖"
                if chosen["target_type"] == "post"
                else f"回复网友「{chosen.get('target_comment_author') or '路人'}」(\"{_clip(chosen.get('target_comment_text'), 18)}\")"
            )
            tpl_tag = f" [模板:{chosen['template_id']}]" if chosen.get("template_id") else ""
            mode_tag = "（演练不真发）" if dry_run else ""
            logger.info(f'🔎 [搜看评|{aid}] {step} 🎯 AI 决定{target_desc}{tpl_tag}{mode_tag} -> "{chosen["text"]}"')

            if dry_run:
                c_res = session.comment_on_current_note(
                    chosen["text"],
                    note_id=nid,
                    reply_to_comment_id=chosen["target_comment_id"],
                    dry_run=True,
                )
                if c_res.get("ok"):
                    summary["sent"] += 1
                    logger.info(f"🔎 [搜看评|{aid}] {step} ✅ 演练校验通过（未真实发送），本轮收工")
                else:
                    summary["failed"] += 1
                    logger.warning(f"🔎 [搜看评|{aid}] {step} ❌ 演练校验失败 ({c_res.get('error_code', '')}): {c_res.get('message', '')}")
                    _mark_session_cooldown_if_needed(store, aid, c_res)
                break

            c_res = session.comment_on_current_note(
                chosen["text"],
                note_id=nid,
                reply_to_comment_id=chosen["target_comment_id"],
                dry_run=False,
            )
            after_ts = int(now_ts) if now_ts is not None else int(time.time())
            ok_sent = bool(c_res.get("ok"))
            cid = str(c_res.get("comment_id") or "")
            store.record_comment_action(
                post_meta,
                chosen,
                aid,
                ok=ok_sent,
                comment_id=cid,
                error_code=str(c_res.get("error_code") or ""),
                error_message=str(c_res.get("message") or ""),
                scan_note=dec.get("post_decision_reason") or chosen.get("reason", ""),
                now_ts=after_ts,
            )
            if ok_sent:
                summary["sent"] += 1
                tag = "主帖" if chosen["target_type"] == "post" else "指定评"
                logger.info(f'📤 [搜看评] ✅ [{aid}|{tag}] 《{post_meta["post_title"] or pk}》 -> "{chosen["text"]}" (cid={cid})，本轮已发满 1 条，收工')
            else:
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

    if st.get("total_sent", 0) == 0:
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

    logger.info(f"💬 [通知追问|{aid}] ▶️ 开始执行：准备点击「通知」查看网友最新追问")
    n_res = session.list_comment_notifications()
    if not n_res.get("ok"):
        _mark_session_cooldown_if_needed(store, aid, n_res)
        logger.warning(f"💬 [通知追问|{aid}] ❌ 读取通知列表失败 ({n_res.get('error_code', '')}): {n_res.get('message', '')}")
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
    logger.info(f"💬 [通知追问|{aid}] 📬 收到 {len(notifications)} 条通知，正在比对我方历史评论找未处理的新追问...")
    template_usage = store.get_recent_template_usage(source=plat, limit_posts=100)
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

    skip_non_reply = 0
    skip_not_ours = 0
    skip_already_handled = 0

    for notif in notifications:
        if notif.get("type") != "comment/comment":
            skip_non_reply += 1
            continue
        reply_cid = str(notif.get("comment_id") or "").strip()
        target_our_cid = str(notif.get("target_comment_id") or "").strip()
        content = str(notif.get("comment_content") or "").strip()
        if not reply_cid or not target_our_cid or not content:
            skip_non_reply += 1
            continue

        parent = store.find_parent_action_by_comment_id(aid, target_our_cid, source=plat)
        if parent is None:
            skip_not_ours += 1
            continue
        promo_post, parent_action = parent
        pk = promo_post["post_key"]
        if store.is_followup_handled(pk, reply_cid):
            skip_already_handled += 1
            continue

        summary["checked"] += 1
        orig_item_id = str(parent_action.get("item_id") or "").strip()
        orig_item = store.get_item(orig_item_id) if orig_item_id else None
        post_title = str(promo_post.get("post_title") or notif.get("note_title") or "")
        post_body = str(promo_post.get("post_body") or "").strip()
        asker = str(notif.get("from_nickname") or "网友")
        logger.info(f'💬 [通知追问|{aid}] 🔍 发现新追问：「{asker}」问 "{_clip(content, 24)}"（原帖《{_clip(post_title, 18)}》），交由 AI 匹配追问预制池...')

        dec = decide_followup_reply(
            notif,
            parent_action=parent_action,
            orig_item=orig_item,
            enabled_items=enabled_items,
            post_title=post_title,
            post_body=post_body,
            template_usage=template_usage,
            rotate_offset=summary["checked"],
            platform=plat,
            llm_fn=followup_llm_fn,
        )
        if not dec.get("ok"):
            summary["llm_errors"] += 1
            logger.warning(f"💬 [通知追问|{aid}] ⚠️ AI 判断追问异常，暂跳过「{asker}」")
            continue

        if not dec.get("should_reply"):
            logger.info(f"💬 [通知追问|{aid}] ⏭ 决定不回复「{asker}」：{dec.get('reason') or '未命中追问预制场景'}")
            store.record_followup_skipped(
                pk,
                handled_comment_id=reply_cid,
                now_ts=now,
            )
            continue

        tpl_tag = f" [模板:{dec['template_id']}]" if dec.get("template_id") else ""
        mode_tag = "（演练不真发）" if dry_run else ""
        logger.info(f'💬 [通知追问|{aid}] 🎯 命中追问回复「{asker}」{tpl_tag}{mode_tag} -> "{dec["text"]}"')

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
                logger.info(f"💬 [通知追问|{aid}] ✅ 演练校验通过（未真实发送），本轮收工")
            else:
                summary["failed"] += 1
                logger.warning(f"💬 [通知追问|{aid}] ❌ 演练校验失败 ({r_res.get('error_code', '')}): {r_res.get('message', '')}")
                _mark_session_cooldown_if_needed(store, aid, r_res)
            break

        r_res = session.reply_notification_row(
            int(notif.get("row_index") or 0),
            str(notif.get("from_nickname") or ""),
            dec["text"],
            note_id=str(notif.get("note_id") or promo_post.get("post_id") or ""),
            reply_to_comment_id=reply_cid,
            dry_run=False,
        )
        after_ts = int(now_ts) if now_ts is not None else int(time.time())
        ok_sent = bool(r_res.get("ok"))
        cid = str(r_res.get("comment_id") or "")
        store.record_followup_action(
            pk,
            handled_comment_id=reply_cid,
            action_dict={
                "item_id": dec.get("item_id", ""),
                "template_id": dec.get("template_id", ""),
                "target_comment_author": str(notif.get("from_nickname") or ""),
                "target_comment_text": content,
                "parent_action_id": str(parent_action.get("action_id") or ""),
                "designated_account": aid,
                "text": dec["text"],
                "reason": dec.get("reason", ""),
            },
            account_id=aid,
            ok=ok_sent,
            comment_id=cid,
            error_code=str(r_res.get("error_code") or ""),
            error_message=str(r_res.get("message") or ""),
            now_ts=after_ts,
        )
        if ok_sent:
            summary["sent"] += 1
            logger.info(f'💬 [通知追问] ✅ [{aid}] 回复「{asker}」 -> "{dec["text"]}" (cid={cid})')
        else:
            if _mark_session_cooldown_if_needed(store, aid, r_res):
                summary["ok"] = False
                summary["message"] = r_res.get("message", "")
            summary["failed"] += 1
            logger.warning(f"💬 [通知追问] ❌ [{aid}|{r_res.get('error_code', '')}]: {r_res.get('message', '')}")
        break

    if summary["checked"] == 0:
        skip_parts: List[str] = []
        if skip_non_reply:
            skip_parts.append(f"{skip_non_reply} 条非评论回复")
        if skip_not_ours:
            skip_parts.append(f"{skip_not_ours} 条非本系统评论")
        if skip_already_handled:
            skip_parts.append(f"{skip_already_handled} 条此前已处理")
        detail_str = f"（{'、'.join(skip_parts)}）" if skip_parts else ""
        logger.info(f"💬 [通知追问|{aid}] ℹ️ 共检查 {len(notifications)} 条通知{detail_str}，暂无新的待回追问，本轮无需回复")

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

    logger.info(f"👀 [抽检他号|{aid}] ▶️ 开始执行：发现 {len(targets)} 条他号发出满 {max(0, int(min_age_sec) // 60)} 分钟的待抽检评论")
    summary: Dict[str, Any] = {
        "ok": True,
        "task": "verify_others",
        "account_id": aid,
        "checked": 0,
        "visible": 0,
        "folded": 0,
        "inconclusive": 0,
    }
    for idx, (post_doc, act) in enumerate(targets, start=1):
        sender = str(act.get("sent_by_account") or "")
        title = _clip(post_doc.get("post_title") or post_doc["post_key"], 20)
        logger.info(f"👀 [抽检他号|{aid}] [{idx}/{len(targets)}] 🔍 打开原帖《{title}》核验 {sender} 的评论...")
        note_url = resolve_xhs_note_url(
            post_doc.get("post_url", ""),
            post_id=post_doc.get("post_id", ""),
            platform_extra=post_doc.get("platform_extra"),
        )
        parent_cid = ""
        p_aid = str(act.get("parent_action_id") or "").strip()
        if p_aid:
            for cand_act in post_doc.get("actions") or []:
                if isinstance(cand_act, dict) and str(cand_act.get("action_id") or "").strip() == p_aid:
                    parent_cid = str(cand_act.get("sent_comment_id") or "").strip()
                    break
        elif str(act.get("target_type") or "") == "comment":
            parent_cid = str(act.get("target_comment_id") or "").strip()

        v_res = session.verify_comment_by_url(
            note_url,
            comment_id=str(act.get("sent_comment_id") or ""),
            expected_text=str(act.get("text") or ""),
            parent_comment_id=parent_cid,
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
