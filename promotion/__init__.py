# -*- coding: utf-8 -*-
"""
`promotion` — 与 `content_pipeline`、`x_growth` 完全正交的独立多平台推广工作台。
===============================================================================
四大彻底解耦的独立模块：
1. `select_items.py`       : 待推广商品/虚拟服务选品台 (`promo_items`)
2. `collect_posts.py`      : 按关键词调用主仓 `harvest_by_keywords` 统一拉取帖子入 `harvested_social_posts`
3. `generate_replies.py`   : 纯离线只读原帖库并生成合规回复存入 `promo_replies`
4. `dispatch_and_verify.py`: 多平台多账号独立消费发送 + 第三方公开验存与早停熔断
"""

from promotion.collect_posts import collect_posts_for_items
from promotion.dispatch_and_verify import MultiAccountDispatcher, ReplyVerifier
from promotion.generate_replies import ReplyGenerator, is_high_intent_comment, prefilter_items_for_target
from promotion.item_manager import DEFAULT_IMAGE_STORE_DIR, ItemManager
from promotion.observer import GateDecision, HealthObserver, ObserverPolicy
from promotion.platform_actions import (
    PromoPlatformAdapter,
    PromoPlatformCapabilities,
    XhsPromoAdapter,
    get_promo_platform,
    list_promo_platforms,
    register_promo_platform,
)
from promotion.safety_gate import SafetyCheckResult, check_comment_safety
from promotion.schemas import PromoAccountConfig, PromoAccountRecord, PromoItem, PromoReply
from promotion.store import PromoStore

__all__ = [
    "DEFAULT_IMAGE_STORE_DIR",
    "GateDecision",
    "HealthObserver",
    "ItemManager",
    "MultiAccountDispatcher",
    "ObserverPolicy",
    "PromoAccountConfig",
    "PromoAccountRecord",
    "PromoItem",
    "PromoPlatformAdapter",
    "PromoPlatformCapabilities",
    "PromoReply",
    "PromoStore",
    "ReplyGenerator",
    "ReplyVerifier",
    "SafetyCheckResult",
    "XhsPromoAdapter",
    "check_comment_safety",
    "collect_posts_for_items",
    "get_promo_platform",
    "is_high_intent_comment",
    "list_promo_platforms",
    "prefilter_items_for_target",
    "register_promo_platform",
]
