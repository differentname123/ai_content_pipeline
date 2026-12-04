# -*- coding: utf-8 -*-
"""
独立推广工作台配置 (`promotion/config.py`)
=========================================
全部账号完全对等（无角色区分），各自按 3 个独立微流程串行调度。
"""
from typing import Any, Dict, List, Tuple

from common.common_utils import DEFAULT_SESSION_ROOT

PLATFORM = "xiaohongshu"

# 对等账号池（无角色开关；每个启用账号各自自动运行「搜看评 / 通知追问 / 抽检他号」3 个独立任务）
ACCOUNTS: List[Dict[str, Any]] = [
    {
        "account_id": "xhs_post_1",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_1"),
        "enabled": True,
        "resume_after": "",
    },
    {
        "account_id": "xhs_pull",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_pull"),
        "enabled": True,
        "resume_after": "",
    },
]

# 浏览器运行载体：
# - False（推荐）：常驻单实例真桌面 Chrome（放在 Windows 虚拟桌面 2，永不弹窗抢桌面 1 焦点）
# - True         ：常驻洁净无头模式
HEADLESS = False
AUTO_RESTART_BROWSER = True
MAX_CONSECUTIVE_BROWSER_CRASHES = 3

# 3 个独立微流程的轮次随机间隔（秒）与跨号切换呼吸间距（秒）
BROWSE_COMMENT_INTERVAL_RANGE: Tuple[int, int] = (35 * 60, 65 * 60)
FOLLOWUP_INTERVAL_RANGE: Tuple[int, int] = (70 * 60, 110 * 60)
VERIFY_INTERVAL_RANGE: Tuple[int, int] = (90 * 60, 150 * 60)
CROSS_ACCOUNT_GAP_RANGE: Tuple[int, int] = (120, 300)

# 搜索、看详情与抽检参数
SEARCH_SORT = "latest"
SEARCH_CARDS_LIMIT = 20
OPEN_NOTES_PER_ROUND = 4
READ_COMMENTS_LIMIT = 25
INCREMENTAL_COMMENT_MIN_DELTA = 5

# 抽检他号参数（每条评论一生最多抽检 1 次）
VERIFY_COMMENTS_LIMIT = 60
VERIFY_MIN_AGE_SEC = 1800
VERIFY_MAX_PER_ROUND = 3

# 单号安全配额与统一持久化风控熔断时长
DAILY_COMMENT_LIMIT_PER_ACCOUNT = 10
CONSECUTIVE_FOLDED_LIMIT = 2
RISK_COOLDOWN_SEC = 24 * 3600

# 离线 LLM 模型组
SCREEN_MODEL_GROUP = "low"
REPLY_MODEL_GROUP = "medium"
