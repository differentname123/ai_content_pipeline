# -*- coding: utf-8 -*-
"""
独立推广工作台配置 (`promotion/config.py`)
=========================================
全部运行参数、默认阈值与账号配置均在此显式声明，无任何隐藏限制。
"""
from typing import Any, Dict, List

from common.common_utils import DEFAULT_SESSION_ROOT, resolve_session_dir

PLATFORM = "xiaohongshu"

# 观察号目录（用于搜帖与巡逻，与发评账号物理隔离，严禁自查）
OBSERVER_USER_DATA_DIR = resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull")

# 发评账号配置：
# - resume_after 可选人工解冻时间（格式 "YYYY-MM-DD HH:MM:SS"，北京时间），留空表示统计全部历史记录；
#   填写后仅从该时间点之后重新统计连续折叠次数，不篡改历史台账。
POSTER_ACCOUNTS: List[Dict[str, Any]] = [
    {
        "account_id": "xhs_post_1",
        "platform": "xiaohongshu",
        "user_data_dir": str(DEFAULT_SESSION_ROOT / "xhs_post_1"),
        "enabled": True,
        "resume_after": "",
    },
    # 第二个发送号示例（扫码登录后取消注释即可加入发评池）：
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

# 1. 搜帖配置（单浏览器会话先扫全部卡片入库 → AI 卡面预筛排序 → 仅点开前 N 篇详情；COLLECT_DETAIL_LIMIT=0 表示全部非淘汰均点开）
SEARCH_SORT = "latest"
COLLECT_CARDS_PER_KEYWORD = 20
COLLECT_DETAIL_LIMIT = 5
COLLECT_TARGET_COMMENTS = 100
COLLECT_DOWNLOAD_MEDIA = False
COLLECT_HEADLESS = False
COLLECT_INTERVAL_SEC = 1800

# 2. 观察号巡逻配置（全量巡逻近 N 小时内发出及尚未首查的已发评论，按时间排序，不截断条数）
PATROL_WINDOW_HOURS = 24
PATROL_TARGET_COMMENTS = 100
PATROL_HEADLESS = False
PATROL_INTERVAL_SEC = 1800

# 3. 离线 AI 生成配置（全量处理待处理帖子，不设单轮上限；每批 20 篇初筛）
BATCH_SCREEN_SIZE = 20
INCREMENTAL_COMMENT_MIN_DELTA = 5
SCREEN_MODEL_GROUP = "low"
REPLY_MODEL_GROUP = "medium"
GENERATE_INTERVAL_SEC = 1800

# 4. 发评配置（单轮限发 + 单号 24h 上限防刷屏；0 表示不限；领取即不可逆锁定，绝不退回重发）
DISPATCH_LIMIT = 1
DISPATCH_DAILY_LIMIT_PER_ACCOUNT = 10
DISPATCH_HEADLESS = False
DISPATCH_INTERVAL_SEC = 300
