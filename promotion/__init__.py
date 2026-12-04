# -*- coding: utf-8 -*-
"""
`promotion` — 对等账号常驻串行独立推广工作台
=============================================
1. `promo_items` : 待推广商品/服务选品库（`keywords` 由上游直接提供）
2. `promo_posts` : 一帖一行推广总台账（卡面筛选、决策留因、动作状态与一次性抽检）
"""

from promotion.brain import (
    build_item_cards_view,
    decide_followup_reply,
    decide_note_comment,
    pick_cards_to_open,
)
from promotion.config import ACCOUNTS, CONSECUTIVE_FOLDED_LIMIT, PLATFORM
from promotion.flows import (
    resolve_xhs_note_url,
    run_browse_comment_flow,
    run_followup_flow,
    run_verify_others_flow,
)
from promotion.runner import format_status_report, run_once, run_serial_daemon
from promotion.store import DEFAULT_IMAGE_STORE_DIR, PromoStore, make_action, normalize_item

__all__ = [
    "ACCOUNTS",
    "CONSECUTIVE_FOLDED_LIMIT",
    "DEFAULT_IMAGE_STORE_DIR",
    "PLATFORM",
    "PromoStore",
    "build_item_cards_view",
    "decide_followup_reply",
    "decide_note_comment",
    "format_status_report",
    "make_action",
    "normalize_item",
    "pick_cards_to_open",
    "resolve_xhs_note_url",
    "run_browse_comment_flow",
    "run_followup_flow",
    "run_once",
    "run_serial_daemon",
    "run_verify_others_flow",
]
