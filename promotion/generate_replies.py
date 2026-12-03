# -*- coding: utf-8 -*-
"""
模块三：独立离线评论生成模块 (`promotion/generate_replies.py`)
================================================================
100% 平台无关、100% 无浏览器操作、对 `harvested_social_posts` 严格只读：
1. 读取 `harvested_social_posts` 中尚未扫描（或评论区新增回复）的统一结构帖子与启用中的 `promo_items`；
2. 过滤商业带货主帖，优先挑选评论区真实问价/求途径楼层（识别楼中楼子评论 `parent_id != post_id`）；
3. 先做零成本关键词初筛，再通过 `common.llm_gateway.call_llm_json`（preset_model_group="medium"）生成大白话回复；
4. 强制过 `safety_gate.check_comment_safety` 硬门禁并挂接商品配图，写入独立台账 `promo_replies` 与扫描游标 `promo_post_scans`。
"""
import json
from pathlib import Path
import re
import sys
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.llm_gateway import call_llm_json
from common.post_utils import get_unified_post_text
from promotion.safety_gate import check_comment_safety
from promotion.schemas import PromoItem, PromoReply
from promotion.store import PromoStore

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行 `python promotion/generate_replies.py`
# ==============================================================================

# 限定生成哪个来源的帖子（"" = 全部平台，例如 "xiaohongshu" / "reddit"）
SOURCE_PLATFORM = "xiaohongshu"

# 单轮最多扫描多少篇待处理原帖，以及单帖最多生成几条回复
LIMIT_POSTS = 10
MAX_REPLIES_PER_POST = 2

# False = 生成后状态为 pending_review 待人工审核；True = 安全检查通过直接进 ready
AUTO_APPROVE = False

# ==============================================================================

_INTENT_KEYWORDS = (
    "?",
    "？",
    "怎么买",
    "怎么能买",
    "哪里买",
    "哪里能买",
    "在哪买",
    "哪买",
    "哪有卖",
    "怎么领",
    "如何买",
    "多少钱",
    "多少一",
    "好价",
    "划算",
    "便宜",
    "低价",
    "贵",
    "平替",
    "推荐",
    "凑单",
    "领券",
    "买不到",
    "蹲",
    "作业",
    "求",
    "值不值",
    "值得",
)

_TOKEN_SPLIT_RE = re.compile(r"[\s,，。！？、/\\|()（）【】\[\]:：;；\"'~～\-_+]+")

_PLATFORM_LABELS = {
    "xiaohongshu": "小红书",
    "zhihu": "知乎",
    "x": "X",
    "reddit": "Reddit",
}


def is_high_intent_comment(content: str) -> bool:
    text = str(content or "").strip()
    if len(text) < 3:
        return False
    return any(kw in text for kw in _INTENT_KEYWORDS)


def _post_plain_text(post: Dict[str, Any]) -> str:
    """借助 `get_unified_post_text` 去除 `[插图: ...]` 与标题重复拼接，还原干净帖子文本。"""
    unified = get_unified_post_text(post, include_comments=False)
    return unified.strip()


def _extract_reply_targets(post: Dict[str, Any]) -> List[Tuple[str, Optional[Dict[str, Any]], int]]:
    post_id = str(post.get("post_id") or "").strip()
    meta = post.get("metadata") or {}
    pextra = meta.get("platform_extra") or {}
    is_commercial = bool(pextra.get("is_commercial"))

    targets: List[Tuple[str, Optional[Dict[str, Any]], int]] = []
    for c in post.get("comments") or []:
        if not isinstance(c, dict):
            continue
        cid = str(c.get("reply_id") or "").strip()
        txt = str(c.get("content") or "").strip()
        if not cid or not is_high_intent_comment(txt):
            continue
        prio = 90 + min(20, int(c.get("likes") or 0))
        parent_id = str(c.get("parent_id") or "").strip()
        if parent_id and parent_id != post_id:
            prio += 5
        targets.append(("comment", c, prio))

    post_text = _post_plain_text(post)
    if post_text and not is_commercial:
        prio = 75 if is_high_intent_comment(post_text) else 45
        targets.append(("post", None, prio))

    targets.sort(key=lambda t: t[2], reverse=True)
    return targets


def prefilter_items_for_target(
    post: Dict[str, Any],
    target_comment: Optional[Dict[str, Any]],
    items: Sequence[PromoItem],
    top_k: int = 3,
) -> Tuple[bool, str, List[PromoItem]]:
    meta = post.get("metadata") or {}
    pextra = meta.get("platform_extra") or {}
    if target_comment is None and bool(pextra.get("is_commercial")):
        return False, "商业/带货主帖跳过（避免与博主利益冲突被删评）", []

    content_obj = post.get("content") or {}
    haystack = " ".join(
        [
            _post_plain_text(post),
            str((target_comment or {}).get("content") or ""),
            " ".join(str(x) for x in (pextra.get("search_keywords") or [])),
            " ".join(str(t) for t in (content_obj.get("hashtags") or [])),
        ]
    ).lower()
    if not haystack.strip():
        return False, "帖子正文与评论文本均为空", []

    scored: List[Tuple[float, PromoItem]] = []
    for item in items:
        if not item.enabled:
            continue
        score = 0.0
        for kw in item.keywords:
            k = str(kw or "").strip().lower()
            if len(k) >= 2 and k in haystack:
                score += 10.0
        for tag in item.tags:
            t = str(tag or "").strip().lower()
            if len(t) >= 2 and t in haystack:
                score += 4.0
        for tok in _TOKEN_SPLIT_RE.split(item.title.lower()):
            if len(tok) >= 2 and tok in haystack:
                score += 1.5
        if score > 0:
            scored.append((score, item))

    if not scored:
        return False, "初筛未命中任何相关待推广商品/服务", []

    scored.sort(key=lambda pair: pair[0], reverse=True)
    return True, "初筛命中候选标的", [it for _, it in scored[: max(1, int(top_k))]]


def _build_prompt(
    post: Dict[str, Any],
    target_comment: Optional[Dict[str, Any]],
    candidates: Sequence[PromoItem],
) -> str:
    source = str(post.get("source") or "").strip().lower()
    plat_name = _PLATFORM_LABELS.get(source, source or "公域内容平台")
    content_obj = post.get("content") or {}
    comments_preview = [
        {
            "comment_id": str(c.get("reply_id") or ""),
            "author": str(c.get("author_name") or ""),
            "content": str(c.get("content") or "")[:140],
            "likes": int(c.get("likes") or 0),
        }
        for c in (post.get("comments") or [])[:6]
        if isinstance(c, dict)
    ]

    ctx_view = {
        "平台": plat_name,
        "回复位置": "回复网友评论楼层" if target_comment is not None else "在帖子下发主评论",
        "帖子标题": str(content_obj.get("title") or ""),
        "帖子正文": _post_plain_text(post)[:450],
        "目标评论正文": str((target_comment or {}).get("content") or ""),
        "目标评论作者": str((target_comment or {}).get("author_name") or ""),
        "已有评论区摘要": comments_preview,
    }
    cand_view = [
        {
            "item_id": item.item_id,
            "名称": item.title,
            "价格": f"{item.price:g}元" if item.price is not None else "未填数字价",
            "价格与门槛说明": item.price_desc,
            "核心卖点": item.summary,
            "操作/使用详情": item.detail[:260],
            "标签": item.tags,
            "是否备有推广图片": bool(item.images),
        }
        for item in candidates
    ]

    return (
        f"你是一个热心、务实的普通用户，正在{plat_name}评论区回复网友对商品、服务或性价比的真实讨论。\n"
        "请严格判断「帖子/评论需求」与「待推广标的清单」是否真正匹配：\n\n"
        "【严格铁律（违反任何一条必须拒绝生成）】\n"
        "1. 宁缺毋滥：如果候选标的和对方要的东西品类、规格或核心诉求不搭边（或强行硬凑），必须返回 `should_reply: false`。\n"
        "2. 真人普通口吻：像自己用过/算过账一样客观分享，20岁和50岁长辈都能一眼看懂，字数控制在 25~110 字。\n"
        "3. 只讲实账与门槛：只引用下方标的里明确写出来的价格、折合单价、门槛或使用方式，绝不编造价格或虚高对比原价。\n"
        "4. 绝对零引流与零敏感词：严禁出现“私信、私我、主页、公众号、关注我、加群、vx、wx、链接、返现、返利、提现、佣金、闭眼入、全网最低、神车、上车、亓”等任何导流词、合规红线词或空洞营销词。\n"
        "5. 只输出合法 JSON 对象，不要包含额外废话：\n"
        '   {"should_reply": true/false, "item_id": "选中的item_id或空串", "match_score": 0到100整数, "text": "评论正文", "use_images": true/false, "reason": "简短理由"}\n\n'
        f"【当前帖子与提问上下文】\n{json.dumps(ctx_view, ensure_ascii=False, indent=2)}\n\n"
        f"【待推广标的清单】\n{json.dumps(cand_view, ensure_ascii=False, indent=2)}\n"
    )


def _default_llm_call(prompt: str) -> Optional[Dict[str, Any]]:
    data, _trace = call_llm_json(
        prompt,
        model=None,
        preset_model_group="medium",
        expected_type=dict,
        schema_retries=2,
        timeout=180,
        task_label="promo_reply_gen",
    )
    return data if isinstance(data, dict) else None


class ReplyGenerator:
    """离线评论生成模块：只读 `harvested_social_posts` 与 `promo_items`，输出至 `promo_replies`。"""

    def __init__(
        self,
        store: PromoStore,
        llm_fn: Optional[Callable[[str], Optional[Dict[str, Any]]]] = None,
    ) -> None:
        self.store = store
        self.llm_fn = llm_fn or _default_llm_call

    def _generate_one(
        self,
        post: Dict[str, Any],
        target_comment: Optional[Dict[str, Any]],
        candidates: Sequence[PromoItem],
        *,
        auto_approve: bool,
    ) -> Tuple[Optional[PromoReply], str]:
        prompt = _build_prompt(post, target_comment, candidates)
        parsed = self.llm_fn(prompt)
        if not isinstance(parsed, dict):
            return None, "AI 未返回合法 JSON 对象"

        should_reply = bool(parsed.get("should_reply"))
        item_map = {it.item_id: it for it in candidates}
        picked_id = str(parsed.get("item_id") or "").strip()
        text = str(parsed.get("text") or "").strip()
        reason = str(parsed.get("reason") or "").strip()
        try:
            match_score = max(0, min(100, int(parsed.get("match_score") or 0)))
        except Exception:
            match_score = 0

        if not should_reply or not text:
            return None, reason or "AI 判定需求不匹配，主动跳过"

        matched_item = item_map.get(picked_id) or candidates[0]
        safety = check_comment_safety(text)

        use_images = parsed.get("use_images", True)
        attached_images = list(matched_item.images) if (matched_item.images and use_images is not False) else []
        status = ("ready" if auto_approve else "pending_review") if safety.passed else "rejected"

        meta = post.get("metadata") or {}
        content_obj = post.get("content") or {}
        pextra = dict(meta.get("platform_extra") or {})

        reply = PromoReply(
            source=str(post.get("source") or ""),
            post_id=str(post.get("post_id") or ""),
            post_url=str(meta.get("url") or ""),
            post_title=str(content_obj.get("title") or ""),
            platform_extra=pextra,
            item_id=matched_item.item_id,
            target_type="comment" if target_comment is not None else "post",
            target_comment_id=str((target_comment or {}).get("reply_id") or ""),
            target_comment_text=str((target_comment or {}).get("content") or "")[:200],
            text=text,
            images=attached_images,
            match_score=match_score,
            reason=reason,
            safety_passed=safety.passed,
            safety_violations=list(safety.violations),
            status=status,
            error_code="" if safety.passed else "SAFETY_GATE_REJECTED",
            error_message="; ".join(safety.violations) if not safety.passed else "",
        )
        return reply, reason

    def generate_for_pending_posts(
        self,
        *,
        source: str = "",
        limit: int = 10,
        max_replies_per_post: int = 2,
        auto_approve: bool = False,
    ) -> Dict[str, Any]:
        items = self.store.list_items(enabled_only=True, limit=200)
        if not items:
            return {"ok": False, "message": "promo_items 中没有已启用的待推广标的，请先运行 select_items.py 添加"}

        posts = self.store.find_posts_for_generation(source=source, limit=limit)
        summary: Dict[str, Any] = {
            "ok": True,
            "source": source or "all",
            "posts_processed": 0,
            "replies_created": 0,
            "replies_ready": 0,
            "replies_pending_review": 0,
            "replies_rejected": 0,
            "posts_skipped": 0,
        }

        for post in posts:
            summary["posts_processed"] += 1
            src = str(post.get("source") or "")
            pid = str(post.get("post_id") or "")
            cmt_count = len(post.get("comments") or [])

            targets = _extract_reply_targets(post)
            if not targets:
                self.store.mark_post_scanned(
                    src, pid, scan_status="skipped", comments_count=cmt_count, note="无合适回复目标（商业帖或正文为空）"
                )
                summary["posts_skipped"] += 1
                continue

            generated: List[PromoReply] = []
            valid_count = 0
            notes: List[str] = []

            for _ttype, target_comment, _prio in targets:
                if valid_count >= max(1, int(max_replies_per_post)):
                    break
                ok_pre, pre_reason, candidates = prefilter_items_for_target(post, target_comment, items, top_k=3)
                if not ok_pre:
                    notes.append(pre_reason)
                    continue

                reply, note = self._generate_one(post, target_comment, candidates, auto_approve=auto_approve)
                if reply is None:
                    notes.append(note)
                    continue

                generated.append(reply)
                if reply.status == "rejected":
                    summary["replies_rejected"] += 1
                    notes.append(f"安全门禁拦截: {reply.error_message}")
                else:
                    valid_count += 1
                    if reply.status == "ready":
                        summary["replies_ready"] += 1
                    else:
                        summary["replies_pending_review"] += 1

            saved = self.store.save_replies_for_post(generated)
            summary["replies_created"] += len(saved)
            self.store.mark_post_scanned(
                src,
                pid,
                scan_status="done" if valid_count > 0 else "skipped",
                comments_count=cmt_count,
                note=" | ".join(notes[:3]) if notes else ("已生成评论" if valid_count > 0 else "未生成有效评论"),
            )
            if valid_count == 0:
                summary["posts_skipped"] += 1

        return summary


def main() -> int:
    with PromoStore() as store:
        res = ReplyGenerator(store).generate_for_pending_posts(
            source=SOURCE_PLATFORM,
            limit=LIMIT_POSTS,
            max_replies_per_post=MAX_REPLIES_PER_POST,
            auto_approve=AUTO_APPROVE,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
