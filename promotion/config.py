# -*- coding: utf-8 -*-
"""
独立推广工作台配置 (`promotion/config.py`)
=========================================
全部运行参数、默认阈值与账号配置均在此显式声明，无任何隐藏启发式参数。
"""
from typing import Any, Dict, List

from common.common_utils import DEFAULT_SESSION_ROOT, resolve_session_dir

PLATFORM = "xiaohongshu"

# 观察号目录（用于搜帖与巡逻，与发评账号物理隔离，严禁自查）
OBSERVER_USER_DATA_DIR = resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull")

# 发评账号配置：
# - resume_after 可选人工解冻时间（格式 "YYYY-MM-DD HH:MM:SS"，北京时间），留空表示统计全部历史记录；
#   填了时间后仅统计该时间之后发出的已裁决评论是否连续折叠，不篡改历史台账。
POSTER_ACCOUNTS: List[Dict[str, Any]] = [
    {
        "account_id": "xhs_post_1",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_1"),
        "enabled": True,
        "resume_after": "",
    },
    # 第二个发送号示例（扫码登录后取消注释即可轮流发送）：
    # {
    #     "account_id": "xhs_post_2",
    #     "platform": "xiaohongshu",
    #     "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_2"),
    #     "enabled": True,
    #     "resume_after": "",
    # },
]

# 观察号发现同一账号最近已裁决评论连续 N 条被折叠不可见，自动暂停跳过该账号
CONSECUTIVE_FOLDED_LIMIT = 2

# 1. 搜帖配置
SEARCH_SORT = "latest"
COLLECT_LIMIT = 5
COLLECT_MAX_COMMENTS = 20
COLLECT_DOWNLOAD_MEDIA = False
COLLECT_HEADLESS = True
COLLECT_INTERVAL_SEC = 1800

# 2. 观察号巡逻配置
PATROL_LIMIT = 10
VERIFY_MAX_COMMENTS = 80
PATROL_HEADLESS = True
PATROL_INTERVAL_SEC = 1800

# 3. 离线 AI 生成配置
GENERATE_LIMIT = 10
POST_BODY_MAX_CHARS = 2000
GENERATE_INTERVAL_SEC = 1800

# 4. 发评配置
DISPATCH_LIMIT = 5
DISPATCH_HEADLESS = False
STALE_SENDING_TIMEOUT_SEC = 600
DISPATCH_INTERVAL_SEC = 300
