# -*- coding: utf-8 -*-
"""
公域推广出站硬规则安全门禁 (`promotion/safety_gate.py`, Fail-Closed)。
=====================================================================
在「生成入库」与「真实发评前」双重拦截：
1. 公域防吞评引流词与变形拆分（私信/主页/公众号/vx/加群/链接/口令）
2. 零资金交易合规词与黑话红线（返现/返利/提现/佣金/神车/上车/亓）
3. 空洞营销腔、连发感叹号与长度边界
"""
from dataclasses import asdict, dataclass, field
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

_HYPE_WORDS: Tuple[str, ...] = (
    "闭眼入",
    "全网最低",
    "抄底福利",
    "超值严选",
    "底价雷达",
    "精选好价",
)


@dataclass
class SafetyCheckResult:
    passed: bool
    violations: List[str] = field(default_factory=list)
    normalized_text: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def normalize_for_safety_scan(text: str) -> str:
    return _ZERO_WIDTH_AND_SEP_RE.sub("", str(text or "")).lower()


def check_comment_safety(
    text: str,
    min_len: int = 10,
    max_len: int = 180,
) -> SafetyCheckResult:
    raw = str(text or "").strip()
    compact = normalize_for_safety_scan(raw)
    violations: List[str] = []

    if not raw:
        violations.append("评论正文为空")
        return SafetyCheckResult(passed=False, violations=violations, normalized_text=compact)

    if len(raw) < int(min_len):
        violations.append(f"字数过短（{len(raw)} < {min_len}），信息量不足易被判水评")
    if len(raw) > int(max_len):
        violations.append(f"字数过长（{len(raw)} > {max_len}），在评论区易显广告/机器腔")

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

    for w in _HYPE_WORDS:
        if w in compact:
            violations.append(f"命中空洞营销禁用词: {w}")

    if re.search(r"[!！]{3,}", raw):
        violations.append("连续感叹号过多（>=3），存在廉价营销腔风险")

    return SafetyCheckResult(
        passed=(len(violations) == 0),
        violations=violations,
        normalized_text=compact,
    )
