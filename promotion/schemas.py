# -*- coding: utf-8 -*-
"""
独立推广工作台统一数据契约 (`promotion/schemas.py`)。
======================================================
完全不绑定具体商品来源，也不污染公共原帖集合 `harvested_social_posts`：
1. PromoItem          : 待推广商品/虚拟服务统一结构 (`promo_items`)
2. PromoReply         : 拟发/已发/已验存的推广评论台账 (`promo_replies`)，通过 `post_key = source:post_id` 关联原帖
3. PromoAccountConfig : 多平台多账号独立运行配置
4. PromoAccountRecord : 持久化到 `promo_accounts` 的配额与观测者健康态
"""
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Sequence
import uuid

BJ_TZ = timezone(timedelta(hours=8))


def now_bj_iso(ts: Optional[int] = None) -> str:
    if ts is not None:
        return datetime.fromtimestamp(int(ts), tz=BJ_TZ).isoformat(timespec="seconds")
    return datetime.now(BJ_TZ).isoformat(timespec="seconds")


def make_account_id(platform: str, user_data_dir: str, custom_id: str = "") -> str:
    clean_custom = str(custom_id or "").strip()
    if clean_custom:
        return clean_custom
    plat = str(platform or "").strip().lower() or "unknown"
    raw_dir = str(user_data_dir or "").strip()
    if not raw_dir:
        return f"{plat}:anonymous"
    resolved = os.path.normcase(os.path.abspath(str(Path(raw_dir).expanduser())))
    digest = hashlib.sha1(resolved.encode("utf-8")).hexdigest()[:8]
    name = Path(resolved).name or "root"
    return f"{plat}:{name}:{digest}"


def _clean_str_list(values: Optional[Sequence[Any]]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for v in values or []:
        s = str(v or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


@dataclass
class PromoItem:
    """待推广标的统一结构（不区分实体商品、AI 会员等虚拟服务）。"""

    title: str
    item_id: str = ""
    price: Optional[float] = None
    price_desc: str = ""
    summary: str = ""
    detail: str = ""
    keywords: List[str] = field(default_factory=list)
    images: List[str] = field(default_factory=list)
    tags: List[str] = field(default_factory=list)
    enabled: bool = True
    extra: Dict[str, Any] = field(default_factory=dict)
    created_at: int = 0
    updated_at: int = 0

    def __post_init__(self) -> None:
        self.title = str(self.title or "").strip()
        self.item_id = str(self.item_id or "").strip() or f"item_{uuid.uuid4().hex[:10]}"
        if self.price is not None:
            self.price = round(float(self.price), 2)
        self.price_desc = str(self.price_desc or "").strip()
        self.summary = str(self.summary or "").strip()
        self.detail = str(self.detail or "").strip()
        self.keywords = _clean_str_list(self.keywords)
        self.images = _clean_str_list(self.images)
        self.tags = _clean_str_list(self.tags)
        self.enabled = bool(self.enabled)
        self.extra = dict(self.extra) if isinstance(self.extra, dict) else {}
        self.created_at = int(self.created_at or 0)
        self.updated_at = int(self.updated_at or 0)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PromoItem":
        raw_price = data.get("price")
        price_val: Optional[float] = None
        if raw_price is not None and str(raw_price).strip() != "":
            price_val = float(raw_price)
        return cls(
            item_id=str(data.get("item_id") or "").strip(),
            title=str(data.get("title") or "").strip(),
            price=price_val,
            price_desc=str(data.get("price_desc") or ""),
            summary=str(data.get("summary") or ""),
            detail=str(data.get("detail") or ""),
            keywords=list(data.get("keywords") or []),
            images=list(data.get("images") or []),
            tags=list(data.get("tags") or []),
            enabled=bool(data.get("enabled", True)),
            extra=dict(data.get("extra") or {}),
            created_at=int(data.get("created_at") or 0),
            updated_at=int(data.get("updated_at") or 0),
        )


@dataclass
class PromoReply:
    """
    关联至 `harvested_social_posts` 原帖的推广评论生命周期台账（独立存放在 `promo_replies` 集合）。
    状态流转：
      pending_review -> ready -> sending -> sent -> verified_alive / shadowbanned
                                                 -> failed / rejected
    """

    source: str
    post_id: str
    post_key: str = ""
    post_url: str = ""
    post_title: str = ""
    platform_extra: Dict[str, Any] = field(default_factory=dict)
    reply_id: str = ""
    item_id: str = ""
    target_type: Literal["post", "comment"] = "post"
    target_comment_id: str = ""
    target_comment_text: str = ""
    text: str = ""
    images: List[str] = field(default_factory=list)
    match_score: int = 0
    reason: str = ""
    safety_passed: bool = False
    safety_violations: List[str] = field(default_factory=list)
    status: str = "pending_review"
    claim_token: str = ""
    sent_by_account: str = ""
    sent_comment_id: str = ""
    sent_with_images: bool = False
    sent_at: int = 0
    verified_at: int = 0
    verify_verdict: str = ""
    verify_likes: int = 0
    verify_sub_replies: List[Dict[str, Any]] = field(default_factory=list)
    error_code: str = ""
    error_message: str = ""
    created_at: int = 0
    updated_at: int = 0

    def __post_init__(self) -> None:
        self.source = str(self.source or "").strip().lower()
        self.post_id = str(self.post_id or "").strip()
        self.post_key = str(self.post_key or "").strip() or f"{self.source}:{self.post_id}"
        self.post_url = str(self.post_url or "").strip()
        self.post_title = str(self.post_title or "").strip()
        self.platform_extra = dict(self.platform_extra) if isinstance(self.platform_extra, dict) else {}
        self.reply_id = str(self.reply_id or "").strip() or f"rp_{uuid.uuid4().hex[:12]}"
        self.item_id = str(self.item_id or "").strip()
        self.target_type = "comment" if str(self.target_type or "").strip() == "comment" else "post"
        self.target_comment_id = str(self.target_comment_id or "").strip()
        self.target_comment_text = str(self.target_comment_text or "").strip()
        self.text = str(self.text or "").strip()
        self.images = _clean_str_list(self.images)
        self.match_score = max(0, min(100, int(self.match_score or 0)))
        self.reason = str(self.reason or "").strip()
        self.safety_passed = bool(self.safety_passed)
        self.safety_violations = [str(v) for v in (self.safety_violations or []) if str(v).strip()]
        self.status = str(self.status or "pending_review").strip()
        self.claim_token = str(self.claim_token or "").strip()
        self.sent_by_account = str(self.sent_by_account or "").strip()
        self.sent_comment_id = str(self.sent_comment_id or "").strip()
        self.sent_with_images = bool(self.sent_with_images)
        self.sent_at = int(self.sent_at or 0)
        self.verified_at = int(self.verified_at or 0)
        self.verify_verdict = str(self.verify_verdict or "").strip()
        self.verify_likes = max(0, int(self.verify_likes or 0))
        self.verify_sub_replies = list(self.verify_sub_replies or [])
        self.error_code = str(self.error_code or "").strip()
        self.error_message = str(self.error_message or "").strip()
        self.created_at = int(self.created_at or 0)
        self.updated_at = int(self.updated_at or 0)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PromoReply":
        return cls(
            source=str(data.get("source") or "").strip(),
            post_id=str(data.get("post_id") or "").strip(),
            post_key=str(data.get("post_key") or "").strip(),
            post_url=str(data.get("post_url") or "").strip(),
            post_title=str(data.get("post_title") or "").strip(),
            platform_extra=dict(data.get("platform_extra") or {}),
            reply_id=str(data.get("reply_id") or "").strip(),
            item_id=str(data.get("item_id") or "").strip(),
            target_type="comment" if data.get("target_type") == "comment" else "post",
            target_comment_id=str(data.get("target_comment_id") or "").strip(),
            target_comment_text=str(data.get("target_comment_text") or "").strip(),
            text=str(data.get("text") or "").strip(),
            images=list(data.get("images") or []),
            match_score=int(data.get("match_score") or 0),
            reason=str(data.get("reason") or "").strip(),
            safety_passed=bool(data.get("safety_passed")),
            safety_violations=list(data.get("safety_violations") or []),
            status=str(data.get("status") or "pending_review").strip(),
            claim_token=str(data.get("claim_token") or "").strip(),
            sent_by_account=str(data.get("sent_by_account") or "").strip(),
            sent_comment_id=str(data.get("sent_comment_id") or "").strip(),
            sent_with_images=bool(data.get("sent_with_images")),
            sent_at=int(data.get("sent_at") or 0),
            verified_at=int(data.get("verified_at") or 0),
            verify_verdict=str(data.get("verify_verdict") or "").strip(),
            verify_likes=int(data.get("verify_likes") or 0),
            verify_sub_replies=list(data.get("verify_sub_replies") or []),
            error_code=str(data.get("error_code") or "").strip(),
            error_message=str(data.get("error_message") or "").strip(),
            created_at=int(data.get("created_at") or 0),
            updated_at=int(data.get("updated_at") or 0),
        )


@dataclass
class PromoAccountConfig:
    """运行配置层使用的多平台账号描述。"""

    platform: str
    user_data_dir: str
    account_id: str = ""
    role: Literal["reader", "poster", "viewer"] = "poster"
    enabled: bool = True
    max_per_hour: Optional[int] = None
    max_per_day: Optional[int] = None
    min_interval_sec: Optional[int] = None

    def __post_init__(self) -> None:
        self.platform = str(self.platform or "").strip().lower()
        self.user_data_dir = str(self.user_data_dir or "").strip()
        self.account_id = make_account_id(self.platform, self.user_data_dir, self.account_id)
        self.enabled = bool(self.enabled)
        if self.max_per_hour is not None:
            self.max_per_hour = max(1, int(self.max_per_hour))
        if self.max_per_day is not None:
            self.max_per_day = max(1, int(self.max_per_day))
        if self.min_interval_sec is not None:
            self.min_interval_sec = max(0, int(self.min_interval_sec))


@dataclass
class PromoAccountRecord:
    """MongoDB `promo_accounts` 集合持久化的账号配额与观测者健康态。"""

    account_id: str
    platform: str = "xiaohongshu"
    role: str = "poster"
    user_data_dir: str = ""
    enabled: bool = True
    max_per_hour: Optional[int] = None
    max_per_day: Optional[int] = None
    min_interval_sec: Optional[int] = None
    health_state: str = "healthy"
    risk_score: int = 0
    consecutive_failures: int = 0
    consecutive_shadowbans: int = 0
    consecutive_risk_hits: int = 0
    consecutive_empty_searches: int = 0
    last_post_at: int = 0
    last_verify_at: int = 0
    cooldown_until: int = 0
    recovery_at: int = 0
    trip_reason: str = ""
    updated_at: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PromoAccountRecord":
        return cls(
            account_id=str(data.get("account_id") or "").strip(),
            platform=str(data.get("platform") or "xiaohongshu").strip().lower(),
            role=str(data.get("role") or "poster").strip(),
            user_data_dir=str(data.get("user_data_dir") or "").strip(),
            enabled=bool(data.get("enabled", True)),
            max_per_hour=int(data["max_per_hour"]) if data.get("max_per_hour") is not None else None,
            max_per_day=int(data["max_per_day"]) if data.get("max_per_day") is not None else None,
            min_interval_sec=int(data["min_interval_sec"]) if data.get("min_interval_sec") is not None else None,
            health_state=str(data.get("health_state") or "healthy").strip(),
            risk_score=int(data.get("risk_score") or 0),
            consecutive_failures=int(data.get("consecutive_failures") or 0),
            consecutive_shadowbans=int(data.get("consecutive_shadowbans") or 0),
            consecutive_risk_hits=int(data.get("consecutive_risk_hits") or 0),
            consecutive_empty_searches=int(data.get("consecutive_empty_searches") or 0),
            last_post_at=int(data.get("last_post_at") or 0),
            last_verify_at=int(data.get("last_verify_at") or 0),
            cooldown_until=int(data.get("cooldown_until") or 0),
            recovery_at=int(data.get("recovery_at") or 0),
            trip_reason=str(data.get("trip_reason") or "").strip(),
            updated_at=int(data.get("updated_at") or 0),
        )
