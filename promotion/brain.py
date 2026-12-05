# -*- coding: utf-8 -*-
"""
推广工作台纯离线 AI 决策模块 (`promotion/brain.py`)
===================================================
完全不碰浏览器、不碰 MongoDB；只负责提示词组装与 JSON 决策解析。
"""
import inspect
import json
import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from common.llm_gateway import call_llm_json, render_prompt_template
from promotion.config import REPLY_MODEL_GROUP, SCREEN_MODEL_GROUP

CARD_SCREEN_PROMPT_REL = "promotion/card_screen.md"
DEEP_REPLY_PROMPT_REL = "promotion/reply_post_and_comments.md"
FOLLOWUP_PROMPT_REL = "promotion/reply_followup.md"

_PLATFORM_LABELS = {"xiaohongshu": "小红书", "zhihu": "知乎", "x": "X", "reddit": "Reddit"}

_XHS_OFFSITE_PATTERN = re.compile(
    r"(?:微信|威信|微芯|薇信|绿泡泡|v信|加\s*v(?![a-z0-9])|加微|(?<![a-z0-9])(?:vx|wx|gzh)(?![a-z0-9])|公众号|公重号|宫中号|公粽号)",
    re.IGNORECASE,
)


def _check_forbidden_comment_text(text: str, platform: str) -> str:
    """硬校验拟发评论正文：通用拦截网址链接，小红书额外拦截站外导流词与常见谐音词。"""
    raw = str(text or "").strip()
    if not raw:
        return ""
    lower = raw.lower()
    if any(tok in lower for tok in ("http://", "https://", "www.")):
        return "网址链接"
    if str(platform or "").strip().lower() == "xiaohongshu" and _XHS_OFFSITE_PATTERN.search(raw):
        return "小红书站外导流敏感词"
    return ""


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


def _format_templates_pool(
    raw_list: Any,
    usage: Dict[str, int],
    rotate_offset: int,
) -> List[Dict[str, str]]:
    raw_tpls = [
        t
        for t in (raw_list or [])
        if isinstance(t, dict) and str(t.get("text") or "").strip()
    ]
    if not raw_tpls:
        return []
    n = len(raw_tpls)
    ordered = sorted(
        enumerate(raw_tpls),
        key=lambda pair: (
            int(usage.get(str(pair[1].get("id") or ""), 0)),
            (pair[0] - rotate_offset) % n,
        ),
    )
    return [
        {
            "id": str(t.get("id") or ""),
            "适用场景": str(t.get("scene") or ""),
            "母句": str(t.get("text") or ""),
        }
        for _, t in ordered
    ]


def build_item_cards_view(
    items: Sequence[Dict[str, Any]],
    *,
    include_templates: bool = False,
    include_followup_templates: bool = False,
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
            pool = _format_templates_pool(it.get("comment_templates"), usage, rotate_offset)
            if pool:
                card["预制评论母句池"] = pool
        if include_followup_templates:
            fpool = _format_templates_pool(it.get("followup_templates"), usage, rotate_offset)
            if fpool:
                card["追问预制回复母句池"] = fpool
        cards.append(card)
    return cards


def pick_cards_to_open(
    cards: Sequence[Dict[str, Any]],
    items: Sequence[Dict[str, Any]],
    *,
    open_limit: int = 4,
    keyword: str = "",
    platform: str = "xiaohongshu",
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """用快速小模型对候选搜索卡片做淘汰与优先级排序，选出最值得点开查看详情的前 N 篇。"""
    plat = str(platform or "xiaohongshu").strip().lower()
    if not cards:
        return [], {}

    limit_n = max(0, int(open_limit or 0))
    detail_limit_text = f"前 {limit_n} 篇" if limit_n > 0 else "不限（保留全部非 reject 帖子）"
    cards_catalog = build_item_cards_view(items)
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
            "search_keywords": [keyword] if keyword else list(c.get("search_keywords") or []),
            "has_cover_image": bool(c.get("images")),
        }
        for c in cards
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

    by_pk: Dict[str, Dict[str, Any]] = {}
    for row in (ai_res or {}).get("results") or []:
        if isinstance(row, dict) and row.get("post_key"):
            by_pk[str(row["post_key"]).strip()] = row

    decisions: Dict[str, Dict[str, Any]] = {}
    survivors: List[Tuple[Tuple[int, int, int], Dict[str, Any]]] = []
    for idx, card in enumerate(cards):
        nid = str(card.get("note_id") or "").strip()
        pk = f"{plat}:{nid}"
        row = by_pk.get(pk)
        if row is None:
            decision = "uncertain"
            prio: Optional[int] = None
            reason = "AI 未返回本卡结论，按防误杀原则保留待详看"
        else:
            raw_dec = str(row.get("decision") or "").strip().lower()
            decision = raw_dec if raw_dec in ("keep", "uncertain", "reject") else "uncertain"
            try:
                p_int = int(row.get("priority")) if row.get("priority") is not None and str(row.get("priority")).strip() != "" else None
            except (TypeError, ValueError):
                p_int = None
            prio = p_int if (decision != "reject" and p_int is not None and p_int > 0) else None
            reason = str(row.get("reason") or "").strip() or (
                "卡面有潜力" if decision == "keep" else ("卡面无法判定，保留待详看" if decision == "uncertain" else "卡面判定无潜力")
            )

        decisions[pk] = {"decision": decision, "priority": prio, "reason": reason}
        if decision != "reject":
            sort_key = (
                prio if prio is not None else (999999 + idx),
                0 if decision == "keep" else 1,
                idx,
            )
            survivors.append((sort_key, card))

    survivors.sort(key=lambda x: x[0])
    ordered = [c for _, c in survivors]
    selected = ordered[:limit_n] if limit_n > 0 else ordered
    return selected, decisions


def decide_note_comment(
    note_detail: Dict[str, Any],
    items: Sequence[Dict[str, Any]],
    *,
    visible_comment_ids: Optional[Sequence[str]] = None,
    can_comment_post: bool = True,
    existing_context: str = "",
    template_usage: Optional[Dict[str, int]] = None,
    rotate_offset: int = 0,
    platform: str = "xiaohongshu",
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """根据当前打开详情页的正文与眼前评论，决定跳过、评主帖或回复其中某条指定评论（至多 1 条）。"""
    plat = str(platform or "xiaohongshu").strip().lower()
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")

    visible_set: Optional[Set[str]] = (
        {str(x).strip() for x in visible_comment_ids if str(x).strip()}
        if visible_comment_ids is not None
        else None
    )

    raw_comments = [c for c in (note_detail.get("comments") or []) if isinstance(c, dict)]
    targets_to_judge: List[Dict[str, Any]] = []
    target_by_cid: Dict[str, Dict[str, Any]] = {}
    context_lines: List[str] = [existing_context] if existing_context else []

    for c in raw_comments:
        cid = str(c.get("reply_id") or "").strip()
        content = str(c.get("content") or "").strip()
        if not cid or not content:
            continue
        if visible_set is not None and cid not in visible_set:
            context_lines.append(f"- [{c.get('author_name') or '网友'}] {content}")
            continue
        if cid in target_by_cid:
            continue
        entry = {
            "comment_id": cid,
            "网友昵称": str(c.get("author_name") or ""),
            "评论内容": content,
            "点赞数": int(c.get("likes") or 0),
        }
        target_by_cid[cid] = entry
        targets_to_judge.append(entry)

    items_catalog_json = json.dumps(
        build_item_cards_view(
            items,
            include_templates=True,
            template_usage=template_usage,
            rotate_offset=rotate_offset,
        ),
        ensure_ascii=False,
        indent=2,
    )
    title = str(note_detail.get("title") or "").strip()
    desc = str(note_detail.get("desc") or "").strip()
    tags = [str(t).strip() for t in (note_detail.get("tags") or []) if str(t).strip()]
    body_text = desc + (f"\n标签: {' '.join('#' + t for t in tags)}" if tags else "")

    prompt, prompt_meta = render_prompt_template(
        DEEP_REPLY_PROMPT_REL,
        {
            "PLATFORM_NAME": plat_name,
            "POST_TITLE": title or "（无标题）",
            "POST_BODY": body_text.strip() or "（无正文）",
            "CAN_COMMENT_POST": "是" if can_comment_post else "否（已评过或跳过）",
            "EXISTING_COMMENTS_CONTEXT": "\n".join(context_lines) if context_lines else "暂无其他参考评论",
            "TARGETS_TO_JUDGE_JSON": json.dumps(targets_to_judge, ensure_ascii=False, indent=2),
            "ITEMS_CATALOG_JSON": items_catalog_json,
        },
    )
    parsed = _invoke_llm(
        llm_fn,
        prompt,
        prompt_meta,
        preset_model_group=REPLY_MODEL_GROUP,
        task_label="promo_deep_reply",
    )
    if not isinstance(parsed, dict) or not isinstance(parsed.get("replies"), list):
        return {
            "ok": False,
            "reply": None,
            "skipped_targets": [],
            "post_decision_reason": "大模型返回异常",
            "judge_cids": list(target_by_cid.keys()),
        }

    chosen: Optional[Dict[str, Any]] = None
    for raw_rep in parsed.get("replies") or []:
        if not isinstance(raw_rep, dict):
            continue
        ttype = str(raw_rep.get("target_type") or "").strip()
        tcid = str(raw_rep.get("target_comment_id") or "").strip() if ttype == "comment" else ""
        text = str(raw_rep.get("text") or "").strip()
        if not text:
            continue
        if _check_forbidden_comment_text(text, plat):
            continue
        if ttype == "post":
            if not can_comment_post:
                continue
            target_author, target_text = "", ""
        elif ttype == "comment":
            if not tcid or tcid not in target_by_cid:
                continue
            target_author = str(target_by_cid[tcid].get("网友昵称") or "")
            target_text = str(target_by_cid[tcid].get("评论内容") or "")
        else:
            continue

        chosen = {
            "target_type": ttype,
            "target_comment_id": tcid,
            "target_comment_author": target_author,
            "target_comment_text": target_text,
            "item_id": str(raw_rep.get("item_id") or "").strip(),
            "template_id": str(raw_rep.get("template_id") or "").strip(),
            "text": text,
            "reason": str(raw_rep.get("reason") or "").strip(),
        }
        break

    return {
        "ok": True,
        "reply": chosen,
        "skipped_targets": [x for x in (parsed.get("skipped_targets") or []) if isinstance(x, dict)],
        "post_decision_reason": str(parsed.get("post_decision_reason") or "").strip(),
        "judge_cids": list(target_by_cid.keys()),
    }


def decide_followup_reply(
    notification: Dict[str, Any],
    *,
    parent_action: Dict[str, Any],
    orig_item: Optional[Dict[str, Any]],
    enabled_items: Sequence[Dict[str, Any]],
    post_title: str = "",
    post_body: str = "",
    template_usage: Optional[Dict[str, int]] = None,
    rotate_offset: int = 0,
    platform: str = "xiaohongshu",
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """针对「通知->评论和@」收到的网友新追问，严格按追问预制母句池匹配决定是否回复。"""
    plat = str(platform or "xiaohongshu").strip().lower()
    plat_name = _PLATFORM_LABELS.get(plat, plat or "社区平台")

    orig_item_view = (
        build_item_cards_view(
            [orig_item],
            include_followup_templates=True,
            template_usage=template_usage,
            rotate_offset=rotate_offset,
        )[0]
        if orig_item
        else None
    )
    items_catalog_json = json.dumps(
        build_item_cards_view(
            enabled_items,
            include_followup_templates=True,
            template_usage=template_usage,
            rotate_offset=rotate_offset,
        ),
        ensure_ascii=False,
        indent=2,
    )

    valid_ftpl_ids: Set[str] = set()
    for item_obj in ([orig_item] if orig_item else []) + list(enabled_items):
        if not isinstance(item_obj, dict):
            continue
        for t in item_obj.get("followup_templates") or []:
            if isinstance(t, dict):
                tid = str(t.get("id") or "").strip()
                if tid and str(t.get("text") or "").strip():
                    valid_ftpl_ids.add(tid)

    conversation_view: List[Dict[str, Any]] = [
        {
            "发言身份": "我方原发评论（楼层起点）",
            "comment_id": parent_action.get("sent_comment_id", ""),
            "内容": parent_action.get("text", ""),
            "时间": int(parent_action.get("sent_at") or 0),
        }
    ]
    for sub in parent_action.get("thread_replies") or []:
        if isinstance(sub, dict) and sub.get("comment_id"):
            conversation_view.append(
                {
                    "发言身份": "楼层历史回复",
                    "comment_id": sub.get("comment_id", ""),
                    "作者昵称": sub.get("author_name", ""),
                    "内容": sub.get("content", ""),
                    "时间": int(sub.get("create_time") or 0),
                }
            )
    conversation_view.append(
        {
            "发言身份": "网友最新追问",
            "comment_id": notification.get("comment_id", ""),
            "作者昵称": notification.get("from_nickname", ""),
            "内容": notification.get("comment_content", ""),
            "时间": int(notification.get("time") or 0),
        }
    )

    prompt, prompt_meta = render_prompt_template(
        FOLLOWUP_PROMPT_REL,
        {
            "PLATFORM_NAME": plat_name,
            "POST_TITLE": post_title or str(notification.get("note_title") or "") or "（无标题）",
            "POST_BODY": post_body or "（原帖正文未附带）",
            "ORIGINAL_ITEM_JSON": json.dumps(orig_item_view, ensure_ascii=False, indent=2),
            "ITEMS_CATALOG_JSON": items_catalog_json,
            "THREAD_CONVERSATION_JSON": json.dumps(conversation_view, ensure_ascii=False, indent=2),
            "NEW_REPLY_JSON": json.dumps(
                {
                    "comment_id": notification.get("comment_id", ""),
                    "作者昵称": notification.get("from_nickname", ""),
                    "评论内容": notification.get("comment_content", ""),
                },
                ensure_ascii=False,
                indent=2,
            ),
        },
    )
    parsed = _invoke_llm(
        llm_fn,
        prompt,
        prompt_meta,
        preset_model_group=REPLY_MODEL_GROUP,
        task_label="promo_followup_reply",
    )
    if not isinstance(parsed, dict) or "should_reply" not in parsed:
        return {"ok": False, "should_reply": False, "item_id": "", "template_id": "", "text": "", "reason": "大模型返回异常"}

    should_reply = bool(parsed.get("should_reply"))
    template_id = str(parsed.get("template_id") or "").strip()
    text = str(parsed.get("text") or "").strip()
    reason = str(parsed.get("reason") or "").strip()

    if should_reply and valid_ftpl_ids and template_id not in valid_ftpl_ids:
        should_reply = False
        text = ""
        reason = f"未命中有效追问预制模板 ({template_id or '空'})，按规则不回复" + (f" | 原说明: {reason}" if reason else "")
        template_id = ""

    forbidden_hit = _check_forbidden_comment_text(text, plat) if should_reply else ""
    if should_reply and forbidden_hit:
        should_reply = False
        text = ""
        template_id = ""
        reason = f"回复包含{forbidden_hit}，已按平台防吞评规则拦截跳过"

    eff_reply = bool(should_reply and text)
    return {
        "ok": True,
        "should_reply": eff_reply,
        "item_id": str(parsed.get("item_id") or "").strip(),
        "template_id": template_id if eff_reply else "",
        "text": text if eff_reply else "",
        "reason": reason,
    }
