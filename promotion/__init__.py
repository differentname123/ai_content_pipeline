# -*- coding: utf-8 -*-
"""
`promotion` — 极简并行 2 表独立推广工作台
===========================================
1. `promo_items` : 待推广商品/服务选品库（`keywords` 由上游直接提供）
2. `promo_posts` : 一帖一行推广总台账（两阶段全留因决策日志 + 2 类评论动作 + 客观楼中楼全集）
"""

from promotion.config import CONSECUTIVE_FOLDED_LIMIT, OBSERVER_USER_DATA_DIR, PLATFORM, POSTER_ACCOUNTS
from promotion.runner import format_status_report, run_once, run_parallel_workers
from promotion.safety_gate import check_comment_safety
from promotion.store import DEFAULT_IMAGE_STORE_DIR, PromoStore, make_action, normalize_item
from promotion.workers import (
    collect_posts,
    dispatch_replies,
    generate_followup_replies,
    generate_post_replies,
    generate_replies,
    match_candidate_items,
    patrol_comments,
    resolve_xhs_note_url,
)

__all__ = [
    "CONSECUTIVE_FOLDED_LIMIT",
    "DEFAULT_IMAGE_STORE_DIR",
    "OBSERVER_USER_DATA_DIR",
    "PLATFORM",
    "POSTER_ACCOUNTS",
    "PromoStore",
    "check_comment_safety",
    "collect_posts",
    "dispatch_replies",
    "format_status_report",
    "generate_followup_replies",
    "generate_post_replies",
    "generate_replies",
    "make_action",
    "match_candidate_items",
    "normalize_item",
    "patrol_comments",
    "resolve_xhs_note_url",
    "run_once",
    "run_parallel_workers",
]
