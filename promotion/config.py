# -*- coding: utf-8 -*-
"""
独立推广工作台配置 (`promotion/config.py`)
=========================================
全部账号完全对等（无角色区分），各自按 3 个独立微流程串行调度。
"""
from typing import Any, Dict, List

from common.common_utils import DEFAULT_SESSION_ROOT

PLATFORM = "xiaohongshu"

# 对等账号池（can_comment=True 承担搜看评/追问/抽检；False 专职做他号防折叠抽检）
# 支持按账号单独设置 headless：True=后台静默无头，False=保留桌面窗口（可随时最小化）
ACCOUNTS: List[Dict[str, Any]] = [
    {
        "account_id": "xhs_post_1",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_1"),
        "enabled": False,  # 风控静养中，暂不发评/发帖，恢复后改回 True
        "can_comment": True,
        "headless": False,
        "resume_after": "",
    },
    {
        "account_id": "xhs_pull",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_pull"),
        "enabled": False,  # 预警静养中，恢复后再开启他号只读抽检
        "can_comment": False,  # 仅用于他号抽检，不发送任何评论或追问
        "headless": True,      # 纯抽检号后台静默无头运行，不弹窗且节省图形内存
        "resume_after": "",
    },
    {
        "account_id": "xhs_post_2",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_2"),
        "enabled": True,
        "can_comment": True,
        "headless": False,
        "resume_after": "",
    },
]

# 浏览器运行载体：
# - False（推荐）：常驻单实例真桌面 Chrome（放在 Windows 虚拟桌面 2，永不弹窗抢桌面 1 焦点）
# - True         ：常驻洁净无头模式
HEADLESS = False
MAX_CONSECUTIVE_BROWSER_CRASHES = 3

# 调度巡检与 3 个独立微流程固定间隔（秒）
DAEMON_POLL_INTERVAL_SEC = 60
BROWSE_COMMENT_INTERVAL_SEC = 60 * 60
FOLLOWUP_INTERVAL_SEC = 60 * 60
VERIFY_INTERVAL_SEC = 120 * 60

# 搜索、看详情与抽检参数
SEARCH_SORT = "latest"
SEARCH_CARDS_LIMIT = 20
OPEN_NOTES_PER_ROUND = 4
READ_COMMENTS_LIMIT = 25

# 抽检他号参数（每条评论一生最多抽检 1 次）
VERIFY_COMMENTS_LIMIT = 150
VERIFY_MIN_AGE_SEC = 1800
VERIFY_MAX_PER_ROUND = 3

# 单号安全配额与统一持久化风控熔断时长
DAILY_COMMENT_LIMIT_PER_ACCOUNT = 24
CONSECUTIVE_FOLDED_LIMIT = 2
RISK_COOLDOWN_SEC = 24 * 3600

# 离线 LLM 模型组
SCREEN_MODEL_GROUP = "low"
REPLY_MODEL_GROUP = "medium"
