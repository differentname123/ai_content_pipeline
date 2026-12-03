# -*- coding: utf-8 -*-
"""
公域推广确定性安全门禁 (`promotion/safety_gate.py`)
===================================================
只守住两条核心硬底线，不对评论长短做任何字数上限或下限限制：
1. 正文非空；
2. 剥离空白、标点与零宽字符后，拦截公域必吞的站外引流词/网址/口令，以及违规返利/黑话词。
"""
import re
from typing import Any, Dict, List, Tuple

_ZERO_WIDTH_AND_SEP_RE = re.compile(r"[\s\u200b-\u200f\ufeff·•.|_\\/~`^*'\"\-+]+")

_DIVERSION_WORDS: Tuple[str, ...] = (
    "私信",
    "私我",
    "私聊",
    "看主页",
    "点主页",
    "主页看",
    "个人主页",
    "主页",
    "简介",
    "公众号",
    "公粽号",
    "关注我",
    "加我",
    "加v",
    "加微",
    "微信号",
    "威信",
    "vx",
    "wx",
    "企微",
    "进群",
    "加群",
    "拉群",
    "粉丝群",
    "二维码",
    "搜同名",
    "u.jd.com",
    "s.click",
    "tb.cn",
)

_RAW_DIVERSION_PATTERNS: Tuple[Tuple[str, re.Pattern], ...] = (
    ("禁止包含 +v / +V 导流符号", re.compile(r"\+\s*[vV微]", re.IGNORECASE)),
    ("禁止包含网址或域名引导", re.compile(r"(?:https?://|www\.)", re.IGNORECASE)),
    ("禁止包含淘口令/京口令格式", re.compile(r"[￥$€][A-Za-z0-9]{6,}[￥$€]|^[！!][A-Za-z0-9]{8,}[！!]$")),
)

_COMPLIANCE_WORDS: Tuple[str, ...] = (
    "返现",
    "返利",
    "提现",
    "秒到账",
    "现金补贴",
    "佣金",
    "推手",
    "赚差价",
    "防失联",
    "发车",
    "神车",
    "上车",
    "肖废卷",
)

_RAW_COMPLIANCE_PATTERNS: Tuple[Tuple[str, re.Pattern], ...] = (
    ("禁止使用黑话字符「亓」", re.compile(r"亓")),
)


def normalize_for_safety_scan(text: str) -> str:
    return _ZERO_WIDTH_AND_SEP_RE.sub("", str(text or "")).lower()


def check_comment_safety(text: str) -> Dict[str, Any]:
    raw = str(text or "").strip()
    compact = normalize_for_safety_scan(raw)
    violations: List[str] = []

    if not raw:
        violations.append("评论正文为空")
        return {"passed": False, "violations": violations, "normalized_text": compact}

    for label, pat in _RAW_DIVERSION_PATTERNS:
        if pat.search(raw):
            violations.append(label)

    for w in _DIVERSION_WORDS:
        if w in compact:
            violations.append(f"命中公域引流高危词: {w}")

    for label, pat in _RAW_COMPLIANCE_PATTERNS:
        if pat.search(raw):
            violations.append(label)

    for w in _COMPLIANCE_WORDS:
        if w in compact:
            violations.append(f"命中合规/黑话红线词: {w}")

    return {
        "passed": len(violations) == 0,
        "violations": violations,
        "normalized_text": compact,
    }
