# -*- coding: utf-8 -*-
"""
多平台内容统一采集总控与分频定时调度器 (`platforms/harvester_runner.py`)

================================================================================
【直接运行（无需命令行参数）】
1. 启停数据源：修改下方 `PLATFORM_SWITCHES`（True 开启 / False 关闭）。
2. 切换运行模式：修改 `GLOBAL_SCHEDULE_CONFIG["continuous_loop"]`（True = 分频常驻轮询；False = 跑 1 轮退出）。
3. 调整各源频率与条数：修改 `PLATFORM_HARVEST_CONFIGS` 中对应源的 `interval_seconds` 与条数参数。
4. 运维复盘文件：
   - `logs/harvester_runner.log`：精简轮次日志（正常仅 1 行摘要，异常/告警完整记录，按天轮转保留 30 天）
   - `logs/runtime/harvester_incidents.jsonl`：异常/降级/限流退避/自愈恢复事件账本（正常 0 写入，最多保留 500 条）
   - `logs/runtime/harvester_schedule_status.json`：各源当前倒计时与累计成功/失败/新增统计
5. 各数据源采集期望、边界与故意不做事项：详见根目录 [`DATA_SOURCE_EXPECTATIONS.md`](../DATA_SOURCE_EXPECTATIONS.md)。
================================================================================
"""
import argparse
import json
import logging
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import (
    get_runtime_file_path,
    resolve_session_dir,
    safe_int,
    save_json,
    setup_logger,
)
from common.mongo_db.mongo_base import gen_db_object
from common.mongo_db.mongo_manager import HarvestedPostManager
from platforms.harvesters import (
    HARVESTER_REGISTRY,
    NEW_HARVESTED_COLLECTION_NAME,
)
from platforms.harvesters.news_source_config import load_news_sources_config
from platforms.harvesters.runtime_guards import read_active_subsource_cooldowns

TZ_CN = timezone(timedelta(hours=8))

SOCIAL_SOURCES = ("x", "reddit", "hackernews", "binance", "okx")
FAST_NEWS_SOURCES = ("telegram", "wallstreetcn", "treenews")
BROAD_NEWS_SOURCES = ("rss", "newsnow", "polymarket")
NEWS_SOURCES = FAST_NEWS_SOURCES + BROAD_NEWS_SOURCES
ALL_ACTIVE_SOURCES = SOCIAL_SOURCES + NEWS_SOURCES

SOURCE_GROUPS: Dict[str, Tuple[str, ...]] = {
    "social": SOCIAL_SOURCES,
    "fast_news": FAST_NEWS_SOURCES,
    "broad_news": BROAD_NEWS_SOURCES,
    "news": NEWS_SOURCES,
    "all": ALL_ACTIVE_SOURCES,
}

# 全 11 个活跃源的限流认知档案、安全最低间隔（防封号/防IP拉黑底线）与推荐采集频率
SOURCE_PROFILES: Dict[str, Dict[str, Any]] = {
    "wallstreetcn": {
        "label": "华尔街见闻 7x24",
        "group": "fast_news",
        "default_interval": 180,
        "min_interval": 60,
        "rate_limit_risk": "低",
        "auth_mode": "免登官方CDN JSON",
        "concurrency_safe": True,
        "note": "官方公共CDN抗压极强，50条快讯通常<3秒完成（含长文<18s），适合2~3分钟高频快讯。",
    },
    "treenews": {
        "label": "TreeNews 快讯",
        "group": "fast_news",
        "default_interval": 120,
        "min_interval": 30,
        "rate_limit_risk": "低",
        "auth_mode": "免登官方JSON API",
        "concurrency_safe": True,
        "note": "加密与金融秒级快讯接口，支持英/中/韩多语种实时消息，抗高频，适合 2 分钟级轮询。",
    },
    "telegram": {
        "label": "Telegram 公开频道",
        "group": "fast_news",
        "default_interval": 180,
        "min_interval": 120,
        "rate_limit_risk": "中",
        "auth_mode": "免登t.me/s/预览+外链",
        "concurrency_safe": True,
        "note": "多频道高频连续爬取易触发t.me临时限流或延迟飙升，建议3分钟（180s）左右一轮。",
    },
    "newsnow": {
        "label": "NewsNow 中文热榜",
        "group": "broad_news",
        "default_interval": 600,
        "min_interval": 300,
        "rate_limit_risk": "中",
        "auth_mode": "免登公益聚合JSON",
        "concurrency_safe": True,
        "note": "第三方公益站点（带服务端缓存），高频狂刷无增益且易封IP，硬限最低300秒。",
    },
    "rss": {
        "label": "全球垂直 RSS",
        "group": "broad_news",
        "default_interval": 900,
        "min_interval": 300,
        "rate_limit_risk": "中",
        "auth_mode": "免登XML/Atom+外链正文",
        "concurrency_safe": True,
        "note": "单轮涵盖 40+ 多语种(en/zh/ja)订阅源及外链正文提取（耗时约 40~90s），建议 15 分钟（900s）一轮。",
    },
    "polymarket": {
        "label": "Polymarket 赔率",
        "group": "broad_news",
        "default_interval": 900,
        "min_interval": 300,
        "rate_limit_risk": "低",
        "auth_mode": "免登Gamma API",
        "concurrency_safe": True,
        "note": "预测盘口赔率与24h成交额变化较缓，15~30分钟拉取一轮即可。",
    },
    "hackernews": {
        "label": "HackerNews",
        "group": "social",
        "default_interval": 1800,
        "min_interval": 600,
        "rate_limit_risk": "低",
        "auth_mode": "免登Algolia API+外链",
        "concurrency_safe": True,
        "note": "Algolia API宽松，但需并发抓取外链全文与评论树，建议30~60分钟一轮。",
    },
    "binance": {
        "label": "币安广场",
        "group": "social",
        "default_interval": 1800,
        "min_interval": 600,
        "rate_limit_risk": "中",
        "auth_mode": "免登Web公共API",
        "concurrency_safe": True,
        "note": "包含话题榜/热搜币多路遍历与评论并发拉取，过密易触WAF限流，建议30~60分钟。",
    },
    "okx": {
        "label": "OKX Orbit",
        "group": "social",
        "default_interval": 1800,
        "min_interval": 600,
        "rate_limit_risk": "中",
        "auth_mode": "免登Web公共API",
        "concurrency_safe": True,
        "note": "需携带Web特定请求头拉取推荐与热榜币讨论流，建议30~60分钟。",
    },
    "reddit": {
        "label": "Reddit",
        "group": "social",
        "default_interval": 2400,
        "min_interval": 900,
        "rate_limit_risk": "高",
        "auth_mode": "x_xiaohao Cookie+ArcticShift",
        "concurrency_safe": False,
        "note": "极易触发Reddit 429/403风控且共用爬虫小号会话，严禁低于15分钟（900s）高频拉取。",
    },
    "x": {
        "label": "X (Twitter)",
        "group": "social",
        "default_interval": 3600,
        "min_interval": 1800,
        "rate_limit_risk": "极高",
        "auth_mode": "免登主干+x_xiaohao小号最小特权",
        "concurrency_safe": False,
        "note": "x_xiaohao主页流与TweetDetail补评风控极严（遇326强制熔断6h），建议60分钟，硬限30分钟。",
    },
    "xiaohongshu": {
        "label": "小红书 (探索推荐/搜索)",
        "group": "social",
        "default_interval": 3600,
        "min_interval": 1800,
        "rate_limit_risk": "高",
        "auth_mode": "xhs_pull 专用拉取小号 (实测无免登热榜)",
        "concurrency_safe": False,
        "note": "网页端无官方免登热榜且强登录墙，默认广谱关闭；支持关键词检索与按需开启探索流轮询（建议>=60m，硬限30m）。",
    },
}


def _configure_clean_harvester_logging() -> logging.Logger:
    """
    统一日志出口至 `logs/harvester_runner.log` 与控制台，
    抑制第三方 HTTP/数据库与底层子模块冗余 INFO 流水，仅保留高信噪比摘要与 WARNING/ERROR 告警。
    """
    runner_logger = setup_logger(app_name="harvester_runner")
    root_logger = logging.getLogger()
    root_logger.handlers = list(runner_logger.handlers)
    root_logger.setLevel(logging.WARNING)

    for sub_mod in (
        "platforms.binance_api",
        "platforms.okx_api",
        "platforms.x_api",
        "platforms.external_link_extractor",
        "common.mongo_db.mongo_manager",
        "common.mongo_db.mongo_base",
        "curl_cffi",
        "requests",
        "urllib3",
        "pymongo",
    ):
        logging.getLogger(sub_mod).setLevel(logging.WARNING)

    return runner_logger


logger = _configure_clean_harvester_logging()

INCIDENTS_LOG_FILENAME = "harvester_incidents.jsonl"
MAX_INCIDENT_RECORDS = 500


# ==============================================================================
# 一、【最上层总控开关】True = 参与采集，False = 停用（改动后直接运行本文件即生效）
# ==============================================================================
PLATFORM_SWITCHES: Dict[str, bool] = {
    "x": True,              # 英文/全球 X (Twitter)：大V时间线 + 全球/美国热搜 + 主页推荐流与神评（不限语种）
    "reddit": True,         # 英文/全球 Reddit：全站热榜 + 15大垂直板块 RSS/JSON + 外链正文与评论
    "hackernews": True,     # 英文 HackerNews：首页 front_page + 24h 热榜 + 关键词故事 + 外链正文与评论
    "binance": True,        # 中英 币安广场：首页推荐流 + 热门标签 + 热门币种讨论流与评论
    "okx": True,            # 中英 欧易 Orbit：广场推荐流 + 热门币种讨论流与评论
    "rss": True,            # 全领域 RSS：含中/英/日/韩（en/zh/ja/ko）49路媒体与飙升榜订阅源（明细见 config/news_sources.json）
    "telegram": True,       # Telegram 公开频道：35路中/英/双语实时快讯频道（明细见 config/news_sources.json）
    "wallstreetcn": True,   # 华尔街见闻 7x24 JSON：中文实时财经快讯（2路通道：全球+A股）与关联长文富化
    "newsnow": True,        # NewsNow 热榜聚合：25路中/英热点榜单（明细见 config/news_sources.json）
    "polymarket": True,     # Polymarket 预测市场：按 24h 成交量排序的赔率异动事件
    "treenews": True,       # TreeNews 极速电报 API：含英/中/韩（en/zh/ko）交易所公告与突发财经加密快讯
    "zhihu": False,         # 预留扩展槽位：知乎（尚未接入，保持 False）
    # 2026-12-03 实测确认小红书网页端没有官方免登“热榜”，仅存在依赖小号登录态的发现页算法推荐流；
    # 因此广谱新闻常驻定时任务默认保持 False 不空耗账号；定向推广搜索通过 harvest_by_keywords(platforms=["xiaohongshu"]) 随时按需拉取，
    # 若希望把小红书发现页推荐流也纳入定时任务轮询，将此处改为 True 即可。
    "xiaohongshu": False,
}


# ==============================================================================
# 二、【常用运行模式与全局入库配置（直接在代码中修改）】
# ==============================================================================
GLOBAL_SCHEDULE_CONFIG: Dict[str, Any] = {
    "continuous_loop": True,                                   # True=常驻分频自动轮询；False=只跑 1 轮后退出（调试用）
    "daemon_default_group": "all",                             # 默认全量("all")；可选 "news" / "fast_news" / "broad_news" / "social"
    "interval_seconds": 3600,                                  # 未单独配置 interval_seconds 时的兜底周期（秒）
    "mongo_collection_name": NEW_HARVESTED_COLLECTION_NAME,    # 目标 MongoDB 集合名（"harvested_social_posts"）
    "enable_mongo_upsert": True,                               # True=幂等入库并追踪热度历史；False=空跑演练不写库
    "download_media": True,                                    # True=并发下载配图到本地 media_downloads/；False=仅存图链不下载
    "re_poll_refresh_seconds": 1800,                           # 同一老帖 N 秒内（默认30分钟）已更新过则跳过重复爬外链/入库，超期才刷新流量快照（0=不跳过）
    "failed_link_retry_seconds": 86400,                        # 已确认遇反爬/付费墙/无正文外链 N 秒内（默认24小时）不再重复撞墙
    "snapshot_filename": "latest_harvested_posts_snapshot.json",  # 最新一轮样例快照（logs/runtime/ 下；设为 None 不落盘）
}


# ==============================================================================
# 三、【分源频率与单轮拉取范围配置（不设主观流量/字数门槛）】
# ==============================================================================
PLATFORM_HARVEST_CONFIGS: Dict[str, Dict[str, Any]] = {
    "x": {
        "interval_seconds": 3600,         # 轮询周期（秒），底线 >=1800s 防小号风控
        "burner_user_data_dir": resolve_session_dir("x_xiaohao_browser_session_dir", "x_xiaohao"),
        "burner_cookies": "",
        "include_home_feed": True,        # 小号可用时拉 1 次主页推荐流（冷却期自动跳过）
        "home_feed_count": 40,
        "include_trending": False,        # 雅虎 site:x.com 接口持续 HTTP 500 失效，默认关闭防白耗 60s；核心走推荐流+大V池
        "trending_topic_count": 25,       # 保留兼容参数：手动开启 include_trending 时生效
        "tweets_per_trend": 3,
        "kol_handles": [                  # 免登实时追踪的垂直大V账号池（25位：财经/加密/AI/全球突发/娱乐/体育/游戏/航天）
            "Polymarket",
            "Kalshi",
            "KobeissiLetter",
            "WatcherGuru",
            "Dexerto",
            "wallstreetbets",
            "MorningBrew",
            "Barchart",
            "OpenAI",
            "CoinGlass_com",
            "WuBlockchain",
            "arkham",
            "BBCBreaking",
            "AP",
            "TMZ",
            "CultureCrave",
            "AnthropicAI",
            "GoogleDeepMind",
            "testingcatalog",
            "espn",
            "BleacherReport",
            "F1",
            "IGN",
            "NASA",
            "SpaceX",
        ],
        "tweets_per_handle": 5,           # 每个大V每轮取最新 5 条非置顶推文
        "fetch_comments_for_top_n": 8,    # 小号可用时仅给 Top 8 高互动帖慢速补评（代码硬上限 10）
        "fetch_external_links": True,
    },
    "reddit": {
        "interval_seconds": 2400,         # 轮询周期（秒），底线 >=900s 防 429/403
        "burner_user_data_dir": resolve_session_dir("x_xiaohao_browser_session_dir", "x_xiaohao"),
        "burner_cookies": "",
        "include_popular": True,          # 拉取 /r/popular 全站实时热榜
        "popular_limit": 50,
        "subreddits_limit": 50,
        "preserve_all_hot": True,         # True=全量保留全站+板块热榜；False=按下方 limit 截断
        "subreddits": [
            "wallstreetbets",
            "stocks",
            "investing",
            "technology",
            "news",
            "worldnews",
            "nvidia",
            "openai",
            "singularity",
            "CryptoCurrency",
            "Bitcoin",
            "FluentInFinance",
            "Fauxmoi",
            "OutOfTheLoop",
            "business",
        ],
        "sort": "top",
        "time_filter": "day",
        "limit": 80,                      # 仅当 preserve_all_hot=False 时生效
        "fetch_comments_for_top_n": 40,
        "fetch_external_links": True,
    },
    "hackernews": {
        "interval_seconds": 1800,         # 轮询周期（秒），底线 >=600s
        "front_page_count": 30,           # 首页全部 30 条
        "include_24h_top": True,          # 并入 24h 全站高分榜
        "preserve_all_hot": True,
        "keywords": ["AI", "OpenAI", "Nvidia", "crypto", "billion"],
        "per_keyword_count": 3,
        "fetch_comments_for_top_n": 60,
        "fetch_external_links": True,
    },
    "binance": {
        "interval_seconds": 1800,         # 轮询周期（秒），底线 >=600s
        "recommend_count": 20,
        "include_hot_hashtags": True,
        "hot_hashtag_count": 0,           # 0=遍历官方热门话题榜全部话题
        "per_hashtag_count": 4,
        "include_hot_coins": True,        # 并入合约热搜榜异动币
        "hot_coin_count": 10,
        "keywords": [],
        "coins": ["BTC", "ETH", "SOL"],
        "per_coin_count": 5,
        "fetch_comments_for_top_n": 12,   # 自动为评论数最高的 Top 12 帖子补齐前排评论（含评论译文与配图）
    },
    "okx": {
        "interval_seconds": 1800,         # 轮询周期（秒），底线 >=600s
        "recommend_count": 20,
        "include_hot_coins": True,        # 并入官方 hot-rank 热门币榜
        "hot_coin_count": 10,
        "coins": ["BTC", "ETH", "SOL"],
        "per_coin_count": 5,
        "author_ids": [],                 # 可选补充重点交易员 author_id
        "fetch_comments_for_top_n": 12,   # 自动为评论数最高的 Top 12 帖子补齐前排评论
    },
    "rss": {
        "interval_seconds": 900,         # 建议 15 分钟轮询一次（min=300s，RSS/Atom 无强风控）
        "per_feed_limit": 20,            # 每次每个订阅源最多取最新 20 条
        "fetch_external_links": True,    # 摘要过短时自动抓取原文正文
    },
    "telegram": {
        "interval_seconds": 180,         # 建议 3 分钟轮询一次（min=120s，公开网页端轻量抓最新 1 页）
        "per_channel_limit": 20,         # 每个频道单次最多拉最新 20 条（对应 t.me/s 首屏分页上限）
        "fetch_external_links": True,
    },
    "wallstreetcn": {
        "interval_seconds": 180,         # 建议 3 分钟轮询一次（min=60s，官方开放 JSON 快讯）
        "limit": 50,                     # 单次拉取最新 50 条 7x24 快讯
        "enrich_linked_articles": True,
    },
    "newsnow": {
        "interval_seconds": 600,         # 建议 10 分钟轮询一次（min=300s，上游热榜约 5~15 分钟缓存刷新）
        "enrich_wallstreetcn_articles": True,
        "enrich_article_links": True,
    },
    "polymarket": {
        "interval_seconds": 900,         # 建议 15 分钟轮询一次（min=300s，按 24h 成交量 Top 活跃事件截断）
        "limit": 20,
    },
    "treenews": {
        "interval_seconds": 120,         # 建议 2 分钟轮询一次（min=30s，极速电报级 REST API）
        "limit": 30,
        "fetch_external_links": True,
    },
    "zhihu": {},
    "xiaohongshu": {
        "interval_seconds": 3600,         # 轮询周期（秒），底线 >=1800s 防风控
        "burner_user_data_dir": resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull"),
        "include_explore_feed": True,     # 发现页推荐流（实测无官方热榜；开启定时开关后按此项拉取）
        "explore_limit": 15,
        "keywords": [],                   # 如需定时固定跟踪关键词，可直接填在列表内
        "per_keyword_limit": 5,
        "fetch_comments": True,
        "max_comments": 20,
        "headless": True,
    },
}


# ==============================================================================
# 四、运维拉取状态诊断与精简报告生成（全链路平台异常感知 + 数据质量体检）
# ==============================================================================
def create_harvester_instance(platform_name: str, platform_cfg: Dict[str, Any]):
    """按平台标识实例化对应的平台适配器（X/Reddit 共用 `x_xiaohao`，小红书独立使用 `xhs_pull`）"""
    cls = HARVESTER_REGISTRY.get(platform_name)
    if not cls:
        raise ValueError(f"未注册的平台适配器: {platform_name}")
    if platform_name in ("x", "reddit"):
        return cls(
            burner_cookies=platform_cfg.get("burner_cookies", ""),
            burner_user_data_dir=platform_cfg.get("burner_user_data_dir"),
        )
    if platform_name == "xiaohongshu":
        return cls(
            burner_user_data_dir=platform_cfg.get("burner_user_data_dir"),
        )
    return cls()


def _resolve_auth_mode_desc(plat_name: str, harvester: Any) -> str:
    """提取各平台当前账号与通道状态"""
    if plat_name in ("x", "reddit", "xiaohongshu"):
        return str(getattr(harvester, "burner_account_summary", "免登录模式"))
    if plat_name == "hackernews":
        return "免登录 (Algolia首页+24h高分榜+外链全文)"
    if plat_name == "binance":
        return "免登录 (广场推荐+热门话题榜+热搜币种榜)"
    if plat_name == "okx":
        return "免登录 (Orbit推荐+热门币种榜+自营过滤)"
    if plat_name == "rss":
        return "免登录 (多垂直RSS+GoogleNews+外链全文)"
    if plat_name == "telegram":
        return "免登录 (TG公开预览t.me/s/+外链全文)"
    if plat_name == "wallstreetcn":
        return "免登录 (华尔街见闻7x24全量JSON+长文)"
    if plat_name == "newsnow":
        return "免登录 (NewsNow统一热榜JSON+文章富化)"
    if plat_name == "polymarket":
        return "免登录 (Polymarket Gamma预测市场赔率)"
    if plat_name == "treenews":
        return "免登录 (TreeNews秒级快讯JSON)"
    return "免登录模式"


def _has_external_article(post: Dict[str, Any]) -> bool:
    txt = str(((post.get("content") or {}).get("text_content")) or "")
    if "【原帖关联外链全文" in txt:
        return True
    meta = post.get("metadata") or {}
    pextra = meta.get("platform_extra") or {}
    if meta.get("external_link_enriched") or pextra.get("external_link_enriched"):
        return True
    ext = meta.get("external_article") or pextra.get("external_article")
    return isinstance(ext, dict) and bool(str(ext.get("text") or "").strip())


def _summarize_platform_execution(
    plat_name: str,
    p_cfg: Dict[str, Any],
    harvester: Any,
    posts: List[Dict[str, Any]],
    upsert_stats: Dict[str, Any],
    cost_s: float,
) -> Dict[str, Any]:
    """统计单平台拉取执行效果与异常感知报告：杜绝接口失效、登录掉线或残缺空帖伪装成正常"""
    auth_mode = _resolve_auth_mode_desc(plat_name, harvester)
    total_posts = len(posts)
    new_count = safe_int(upsert_stats.get("new_count"), 0)
    updated_count = safe_int(upsert_stats.get("updated_count"), 0)

    posts_with_images = 0
    remote_image_count = 0
    local_image_count = 0
    posts_with_comments = 0
    total_comments = 0
    comment_images_count = 0
    external_articles_count = 0

    for p in posts:
        media = p.get("media") or {}
        imgs = media.get("images") or []
        lmap = media.get("local_mapping") or {}
        if imgs:
            posts_with_images += 1
            remote_image_count += len(imgs)
            local_image_count += sum(1 for u in imgs if u in lmap)

        cmts = p.get("comments") or []
        if cmts:
            posts_with_comments += 1
            total_comments += len(cmts)
            for c in cmts:
                comment_images_count += len((c.get("local_mapping") or {}))

        if _has_external_article(p):
            external_articles_count += 1

    channel_stats: Dict[str, int] = getattr(harvester, "last_channel_stats", {}) or {}
    health_summary: Dict[str, Any] = (
        harvester.get_health_summary() if hasattr(harvester, "get_health_summary") else {}
    )
    health_status = str(health_summary.get("health_status") or "healthy")
    health_issues: List[Dict[str, Any]] = list(health_summary.get("issues") or [])
    quality_report: Dict[str, Any] = dict(health_summary.get("quality_report") or {})

    alerts: List[str] = []
    seen_alert_msgs = set()

    def _push_alert(msg: str) -> None:
        if msg and msg not in seen_alert_msgs:
            seen_alert_msgs.add(msg)
            alerts.append(msg)

    for issue in health_issues:
        lvl = str(issue.get("level") or "warning")
        if lvl not in ("critical", "warning"):
            continue
        prefix = "🚨" if lvl == "critical" else "⚠️"
        code = str(issue.get("code") or "HEALTH")
        ch = str(issue.get("channel") or plat_name)
        _push_alert(f"{prefix} [{plat_name}/{code}] ({ch}) {issue.get('message')}")

    skipped_fresh = safe_int(getattr(harvester, "last_skipped_fresh_count", 0), 0)
    if total_posts == 0 and skipped_fresh == 0:
        _push_alert(
            f"❌ [{plat_name}] 本轮拉取有效条数为 0！请检查代理网络、登录态或 `platforms/harvesters/{plat_name}_harvester.py` 接口连通性。"
        )

    if remote_image_count > 0 and local_image_count == 0 and p_cfg.get("download_media", True):
        _push_alert(
            f"⚠️ [{plat_name}] 发现 {remote_image_count} 张配图但本地下载成功 0 张！请检查图片 CDN 网络连通性。"
        )

    # 构造子通道拉取明细与关键主干子通道 0 条告警
    if plat_name == "x":
        total_ch = len(channel_stats)
        zero_ch = [k for k, v in channel_stats.items() if v == 0]
        zero_core_ch = [k for k in zero_ch if not k.startswith("@")]
        zero_kol_ch = [k for k in zero_ch if k.startswith("@")]
        ok_ch = total_ch - len(zero_ch)
        detail_str = ", ".join(f"{k}:{v}" for k, v in channel_stats.items())
        channel_summary = f"子通道({ok_ch}/{total_ch}命中): {detail_str}"
        if zero_core_ch:
            _push_alert(f"⚠️ [x] 核心主干流返回 0 条: {', '.join(zero_core_ch)} (请检查代理网络或推荐流/热榜源状态)")
        elif len(zero_kol_ch) >= 4:
            _push_alert(f"⚠️ [x] 多个监控博主本轮返回 0 条: {', '.join(zero_kol_ch)}")
    elif plat_name == "reddit":
        sub_cnt = len(p_cfg.get("subreddits") or [])
        detail_str = ", ".join(f"{k}:{v}" for k, v in channel_stats.items())
        channel_summary = f"热榜聚合(popular+{sub_cnt}板块 -> 抓回{total_posts}条) | 分布: {detail_str}"
    else:
        total_ch = len(channel_stats)
        zero_ch = [k for k, v in channel_stats.items() if v == 0]
        ok_ch = total_ch - len(zero_ch)
        raw_sum = sum(channel_stats.values())
        detail_str = ", ".join(f"{k}:{v}" for k, v in channel_stats.items())
        channel_summary = f"子通道({ok_ch}/{total_ch}命中, 原始{raw_sum}条->去重后{total_posts}条): {detail_str}"

    if total_posts == 0 and skipped_fresh > 0:
        status_label = "✅正常"
        norm_status = "ok"
    elif total_posts == 0:
        status_label = "❌空数据"
        norm_status = "empty"
    elif health_status == "critical":
        status_label = "🚨严重降级"
        norm_status = "critical"
    elif health_status == "degraded" or alerts:
        status_label = "⚠️降级预警"
        norm_status = "degraded"
    else:
        status_label = "✅正常"
        norm_status = "ok"

    return {
        "status": norm_status,
        "status_label": status_label,
        "health_status": health_status,
        "health_issues": health_issues,
        "quality_report": quality_report,
        "auth_mode": auth_mode,
        "harvested_count": total_posts,
        "skipped_fresh_count": skipped_fresh,
        "new_count": new_count,
        "updated_count": updated_count,
        "posts_with_images": posts_with_images,
        "remote_images_count": remote_image_count,
        "local_images_mapped": local_image_count,
        "posts_with_comments": posts_with_comments,
        "total_comments_attached": total_comments,
        "comment_images_mapped": comment_images_count,
        "external_articles_count": external_articles_count,
        "channel_stats": channel_stats,
        "channel_summary": channel_summary,
        "alerts": alerts,
        "elapsed_seconds": cost_s,
    }


def format_ops_harvest_report(report: Dict[str, Any]) -> str:
    """渲染高信息密度运维拉取报告（清晰呈现采集健康度、降级告警、子通道明细与数据完整度）"""
    lines = [
        "",
        "=" * 120,
        f"📋 【多平台拉取与健康体检报告】 轮次: #{report.get('round_no', 1)} | 时间: {report['run_time']} "
        f"| 总耗时: {report['elapsed_seconds']}s | 库内累计: {report.get('collection_total_docs', 0)}条 ({report['target_collection']})",
        f"📊 本轮汇总: 入库 {report['total_harvested']} 条 (新增: {report['total_new_inserted']} / 复抓更新: {report['total_repolled_updated']}) "
        f"| 配图下载: {report['total_local_images']}/{report['total_remote_images']} 张 "
        f"| 评论拉取: {report['total_comments']} 条 (含评论配图 {report['total_comment_images']} 张) "
        f"| 外链正文: {report.get('total_external_articles', 0)} 篇",
        "-" * 120,
        f"{'平台':<10} | {'健康状态':<8} | {'耗时':<6} | {'入库数':<6} | {'新增/复抓':<10} | {'配图(已下/发现)':<14} | {'评论(带评帖/总条数)':<16} | {'外链文':<6} | 账号与采集通道状态",
        "-" * 120,
    ]

    for plat in report["enabled_platforms"]:
        st = report["platform_stats"].get(plat) or {}
        status_lbl = st.get("status_label", "❌报错")
        cost_str = f"{st.get('elapsed_seconds', 0):.1f}s"
        tot_str = f"{st.get('harvested_count', 0)}条"
        new_upd_str = f"+{st.get('new_count', 0)} / ~{st.get('updated_count', 0)}"
        img_str = f"{st.get('local_images_mapped', 0)}/{st.get('remote_images_count', 0)}张 ({st.get('posts_with_images', 0)}帖)"
        cmt_str = f"{st.get('posts_with_comments', 0)}帖 / {st.get('total_comments_attached', 0)}条"
        ext_str = f"{st.get('external_articles_count', 0)}篇"
        auth_str = st.get("auth_mode", "-")
        lines.append(
            f"{plat:<10} | {status_lbl:<8} | {cost_str:<6} | {tot_str:<6} | {new_upd_str:<10} | {img_str:<14} | {cmt_str:<16} | {ext_str:<6} | {auth_str}"
        )

    lines.append("-" * 120)
    lines.append("🔎 【各平台子通道拉取命中明细】")
    for plat in report["enabled_platforms"]:
        st = report["platform_stats"].get(plat) or {}
        if st.get("status") == "error":
            lines.append(f"  • [{plat:<10}] ❌ 采集报错中断: {st.get('error_message')}")
        else:
            lines.append(f"  • [{plat:<10}] {st.get('channel_summary', '-')}")

    lines.append("-" * 120)
    ops_alerts = report.get("ops_alerts") or []
    if ops_alerts:
        lines.append(f"🚨 【平台异常感知与数据质量告警 ({len(ops_alerts)} 项)】")
        for idx, alert_msg in enumerate(ops_alerts, 1):
            lines.append(f"  {idx}. {alert_msg}")
    else:
        lines.append("🟢 【巡检结论】全部开启平台登录态、热榜通道、评论富化、外链提取与图片下载均健康正常，0 降级、0 残缺帖。")
    lines.append("=" * 120)
    return "\n".join(lines)


# ==============================================================================
# 五、两大标准模块化编程入口（广谱巡检采集 & 按关键词跨平台指哪打哪深挖）
# ==============================================================================
def resolve_target_sources(
    sources: Optional[Sequence[str]] = None,
    group: Optional[str] = None,
    switches: Optional[Dict[str, bool]] = None,
    config_path: Optional[str] = None,
) -> List[str]:
    """
    统一解析本轮要拉取的适配器列表（SSOT）：
    - `sources` 显式指定时直接按指定顺序去重过滤；
    - 直接运行（`config_path=None`）时，`group` 与默认模式均以代码顶部 `PLATFORM_SWITCHES` 为总开关真源；
    - 仅当调用方显式传入自定义 `config_path` 且未传 `switches` 时，才按该 JSON 内的 `enabled` 控制新闻源。
    """
    effective_switches = switches if switches is not None else PLATFORM_SWITCHES
    if sources:
        resolved: List[str] = []
        seen = set()
        for raw_s in sources:
            s = str(raw_s or "").strip().lower()
            if s and s not in seen and s in HARVESTER_REGISTRY:
                seen.add(s)
                resolved.append(s)
        return resolved

    if group is not None:
        g_key = str(group).strip().lower()
        if g_key not in SOURCE_GROUPS:
            raise ValueError(f"未知的采集分组 `{group}`，可选: {tuple(SOURCE_GROUPS.keys())}")
        pool = SOURCE_GROUPS[g_key]
        if config_path is not None and switches is None:
            news_cfg = load_news_sources_config(config_path)
            out: List[str] = []
            for s in pool:
                if s not in HARVESTER_REGISTRY:
                    continue
                if s in NEWS_SOURCES:
                    if bool((news_cfg.get(s) or {}).get("enabled", True)):
                        out.append(s)
                else:
                    if bool(effective_switches.get(s, True)):
                        out.append(s)
            return out
        return [s for s in pool if s in HARVESTER_REGISTRY and bool(effective_switches.get(s, True))]

    return [p for p, on in effective_switches.items() if on and p in HARVESTER_REGISTRY]


def _build_effective_platform_config(
    plat_name: str,
    effective_p_cfgs: Dict[str, Dict[str, Any]],
    news_cfg: Dict[str, Any],
    download_media: bool,
    config_path: Optional[str],
    force_enabled: bool,
    *,
    existing_lookup: Optional[Any] = None,
    re_poll_refresh_seconds: int = 1800,
    failed_link_retry_seconds: int = 86400,
) -> Dict[str, Any]:
    if plat_name in NEWS_SOURCES:
        p_cfg = dict(news_cfg.get(plat_name) or {})
        override_src_cfg = effective_p_cfgs.get(plat_name) or {}
        p_cfg.update(override_src_cfg)
        if force_enabled or (
            config_path is None
            and "enabled" not in override_src_cfg
            and bool(PLATFORM_SWITCHES.get(plat_name, False))
        ):
            p_cfg["enabled"] = True
        p_cfg["download_media"] = download_media
        if config_path:
            p_cfg["config_path"] = str(config_path)
    else:
        p_cfg = dict(effective_p_cfgs.get(plat_name) or {})
        p_cfg.setdefault("download_media", download_media)

    if existing_lookup is not None:
        p_cfg.setdefault("_existing_lookup", existing_lookup)
    p_cfg.setdefault("re_poll_refresh_seconds", re_poll_refresh_seconds)
    p_cfg.setdefault("failed_link_retry_seconds", failed_link_retry_seconds)
    return p_cfg


def split_execution_lanes(sources: Sequence[str]) -> Tuple[List[str], List[str]]:
    """按是否安全并发划分双跑道：免登源全部并发，仅共用小号目录源（X/Reddit）串行互锁。"""
    concurrent_lane = [p for p in sources if SOURCE_PROFILES.get(p, {}).get("concurrency_safe", True)]
    serial_lane = [p for p in sources if not SOURCE_PROFILES.get(p, {}).get("concurrency_safe", True)]
    return concurrent_lane, serial_lane


def _execute_one_platform(
    plat_name: str,
    p_cfg: Dict[str, Any],
) -> Tuple[str, Dict[str, Any], Any, List[Dict[str, Any]], float, Optional[Exception]]:
    plat_start = time.monotonic()
    try:
        harvester = create_harvester_instance(plat_name, p_cfg)
        posts = harvester.harvest(p_cfg) or []
        return plat_name, p_cfg, harvester, posts, round(time.monotonic() - plat_start, 2), None
    except Exception as e:
        return plat_name, p_cfg, None, [], round(time.monotonic() - plat_start, 2), e


def _record_platform_result(
    report: Dict[str, Any],
    all_harvested_posts: List[Dict[str, Any]],
    post_manager: Optional[HarvestedPostManager],
    plat_name: str,
    p_cfg: Dict[str, Any],
    harvester: Any,
    posts: List[Dict[str, Any]],
    cost_s: float,
    error_exc: Optional[Exception],
) -> None:
    if error_exc is not None:
        err_alert = (
            f"❌ [{plat_name}] 平台采集抛出异常: {error_exc} "
            f"(排查文件: `platforms/harvesters/{plat_name}_harvester.py`)"
        )
        report["platform_stats"][plat_name] = {
            "status": "error",
            "status_label": "❌报错",
            "auth_mode": "异常中断",
            "error_message": str(error_exc),
            "harvested_count": 0,
            "new_count": 0,
            "updated_count": 0,
            "posts_with_images": 0,
            "remote_images_count": 0,
            "local_images_mapped": 0,
            "posts_with_comments": 0,
            "total_comments_attached": 0,
            "comment_images_mapped": 0,
            "external_articles_count": 0,
            "channel_stats": {},
            "channel_summary": f"异常中断: {error_exc}",
            "alerts": [err_alert],
            "elapsed_seconds": cost_s,
        }
        report["ops_alerts"].append(err_alert)
        logger.error(f"❌ [{plat_name}] 采集异常（已隔离，不影响其他平台）: {error_exc}", exc_info=True)
        return

    upsert_stats = {"total": 0, "new_count": 0, "updated_count": 0, "cost_ms": 0.0}
    if post_manager and posts:
        upsert_stats = post_manager.upsert_posts(posts) or upsert_stats
        for p in posts:
            if isinstance(p.get("first_seen_at"), datetime):
                p["first_seen_at"] = p["first_seen_at"].isoformat()
            if isinstance(p.get("db_update_time"), datetime):
                p["db_update_time"] = p["db_update_time"].isoformat()

    plat_summary = _summarize_platform_execution(
        plat_name=plat_name,
        p_cfg=p_cfg,
        harvester=harvester,
        posts=posts,
        upsert_stats=upsert_stats,
        cost_s=cost_s,
    )
    report["platform_stats"][plat_name] = plat_summary
    report["total_harvested"] += plat_summary["harvested_count"]
    report["total_upserted_to_mongo"] += upsert_stats["total"]
    report["total_new_inserted"] += plat_summary["new_count"]
    report["total_repolled_updated"] += plat_summary["updated_count"]
    report["total_remote_images"] += plat_summary["remote_images_count"]
    report["total_local_images"] += plat_summary["local_images_mapped"]
    report["total_comments"] += plat_summary["total_comments_attached"]
    report["total_comment_images"] += plat_summary["comment_images_mapped"]
    report["total_external_articles"] += plat_summary["external_articles_count"]
    report["ops_alerts"].extend(plat_summary["alerts"])
    all_harvested_posts.extend(posts)

    logger.debug(
        f"{plat_summary['status_label']} [{plat_name}] 完成 ({cost_s}s) "
        f"| 入库: {plat_summary['harvested_count']}条 (+{plat_summary['new_count']}/~{plat_summary['updated_count']}) "
        f"| 配图: {plat_summary['local_images_mapped']}/{plat_summary['remote_images_count']}张"
    )
    if plat_summary["status"] != "ok" or plat_summary["alerts"]:
        logger.warning(
            f"{plat_summary['status_label']} [{plat_name}] ({cost_s}s, {plat_summary['harvested_count']}条): "
            + (" | ".join(plat_summary["alerts"]) if plat_summary["alerts"] else plat_summary["channel_summary"])
        )


def _format_compact_round_log(report: Dict[str, Any]) -> str:
    """将单轮各源结果压缩为单行高密度摘要，避免健康轮次刷屏导致难定位真实异常。"""
    parts: List[str] = []
    icon_map = {"ok": "✅", "degraded": "⚠️", "critical": "🚨", "empty": "❌", "error": "❌"}
    for plat in report.get("enabled_platforms") or []:
        st = (report.get("platform_stats") or {}).get(plat) or {}
        stat = str(st.get("status") or "error")
        skip_cnt = safe_int(st.get("skipped_fresh_count"), 0)
        skip_tag = f",跳过{skip_cnt}" if skip_cnt > 0 else ""
        parts.append(
            f"{plat}:{st.get('harvested_count', 0)}(+{st.get('new_count', 0)}/~{st.get('updated_count', 0)}{skip_tag}){icon_map.get(stat, '')}"
        )
    alerts = report.get("ops_alerts") or []
    return (
        f"📊 [轮次 #{report.get('round_no', 1)} | {report.get('elapsed_seconds', 0)}s] "
        f"{', '.join(parts)} | 库总计={report.get('collection_total_docs', 0)} | 告警={len(alerts)}"
    )


def _append_incident_records(
    records: Sequence[Dict[str, Any]],
    incident_path: Optional[Union[str, Path]] = None,
    max_records: int = MAX_INCIDENT_RECORDS,
) -> None:
    """仅向 `harvester_incidents.jsonl` 追加异常/退避/恢复事件，并截断保留最近 N 条，确保长期运行磁盘有界且零噪音。"""
    if not records:
        return
    target = Path(incident_path) if incident_path is not None else Path(get_runtime_file_path(INCIDENTS_LOG_FILENAME))
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        existing: List[str] = []
        if target.exists():
            existing = [ln for ln in target.read_text(encoding="utf-8", errors="ignore").splitlines() if ln.strip()]
        for rec in records:
            existing.append(json.dumps(rec, ensure_ascii=False))
        if len(existing) > max_records:
            existing = existing[-max_records:]
        target.write_text("\n".join(existing) + "\n", encoding="utf-8")
    except Exception as e:
        logger.warning(f"⚠️ [异常账本写入失败] {target}: {e}")


def run_harvest_once(
    switches: Optional[Dict[str, bool]] = None,
    platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
    global_config: Optional[Dict[str, Any]] = None,
    round_no: int = 1,
    *,
    sources: Optional[Sequence[str]] = None,
    group: Optional[str] = None,
    config_path: Optional[str] = None,
    parallel_news: bool = True,
    print_report: bool = False,
) -> Dict[str, Any]:
    """执行单轮多平台（社区 + 突发新闻源）统一广谱拉取、结构化清洗、入库与运维巡检报告输出"""
    started = time.monotonic()
    effective_switches = switches if switches is not None else PLATFORM_SWITCHES
    effective_p_cfgs = platform_configs if platform_configs is not None else PLATFORM_HARVEST_CONFIGS
    effective_g_cfg = dict(GLOBAL_SCHEDULE_CONFIG)
    if global_config:
        effective_g_cfg.update(global_config)

    collection_name = effective_g_cfg.get("mongo_collection_name", NEW_HARVESTED_COLLECTION_NAME)
    enable_mongo = bool(effective_g_cfg.get("enable_mongo_upsert", True))
    download_media = bool(effective_g_cfg.get("download_media", True))
    re_poll_refresh_seconds = safe_int(effective_g_cfg.get("re_poll_refresh_seconds"), 1800)
    failed_link_retry_seconds = safe_int(effective_g_cfg.get("failed_link_retry_seconds"), 86400)

    news_cfg = load_news_sources_config(config_path)
    enabled_platforms = resolve_target_sources(
        sources=sources,
        group=group,
        switches=effective_switches,
        config_path=config_path,
    )
    disabled_platforms = [p for p in ALL_ACTIVE_SOURCES if p not in enabled_platforms]

    logger.debug(
        f"🚀 [拉取总控] 开始第 #{round_no} 轮采集 | group={group or 'switches'} "
        f"| 开启源: {enabled_platforms} | 目标集合: [{collection_name}]"
    )

    post_manager: Optional[HarvestedPostManager] = None
    if enable_mongo:
        post_manager = HarvestedPostManager(gen_db_object(), collection_name=collection_name)

    report: Dict[str, Any] = {
        "round_no": round_no,
        "group": group,
        "run_time": datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S"),
        "target_collection": collection_name,
        "collection_total_docs": 0,
        "enabled_platforms": enabled_platforms,
        "disabled_platforms": disabled_platforms,
        "platform_stats": {},
        "total_harvested": 0,
        "total_upserted_to_mongo": 0,
        "total_new_inserted": 0,
        "total_repolled_updated": 0,
        "total_remote_images": 0,
        "total_local_images": 0,
        "total_comments": 0,
        "total_comment_images": 0,
        "total_external_articles": 0,
        "post_keys": [],
        "ops_alerts": [],
        "elapsed_seconds": 0.0,
    }

    all_harvested_posts: List[Dict[str, Any]] = []
    force_news_enabled = bool(sources or group)
    existing_lookup = post_manager.get_existing_posts_state if post_manager else None
    concurrent_batch, serial_batch = split_execution_lanes(enabled_platforms)

    if parallel_news and len(concurrent_batch) > 1:
        with ThreadPoolExecutor(max_workers=min(6, len(concurrent_batch))) as pool:
            fut_map = {
                pool.submit(
                    _execute_one_platform,
                    plat_name,
                    _build_effective_platform_config(
                        plat_name,
                        effective_p_cfgs,
                        news_cfg,
                        download_media,
                        config_path,
                        force_news_enabled,
                        existing_lookup=existing_lookup,
                        re_poll_refresh_seconds=re_poll_refresh_seconds,
                        failed_link_retry_seconds=failed_link_retry_seconds,
                    ),
                ): plat_name
                for plat_name in concurrent_batch
            }
            for fut in as_completed(fut_map):
                plat_name, p_cfg, harvester, posts, cost_s, err_exc = fut.result()
                _record_platform_result(
                    report, all_harvested_posts, post_manager,
                    plat_name, p_cfg, harvester, posts, cost_s, err_exc,
                )
    else:
        for plat_name in concurrent_batch:
            p_cfg = _build_effective_platform_config(
                plat_name,
                effective_p_cfgs,
                news_cfg,
                download_media,
                config_path,
                force_news_enabled,
                existing_lookup=existing_lookup,
                re_poll_refresh_seconds=re_poll_refresh_seconds,
                failed_link_retry_seconds=failed_link_retry_seconds,
            )
            res = _execute_one_platform(plat_name, p_cfg)
            _record_platform_result(report, all_harvested_posts, post_manager, *res)

    # 共用 x_xiaohao 小号会话目录的高风控源（仅 X / Reddit）保持串行互斥执行
    for plat_name in serial_batch:
        p_cfg = _build_effective_platform_config(
            plat_name,
            effective_p_cfgs,
            news_cfg,
            download_media,
            config_path,
            force_news_enabled,
            existing_lookup=existing_lookup,
            re_poll_refresh_seconds=re_poll_refresh_seconds,
            failed_link_retry_seconds=failed_link_retry_seconds,
        )
        res = _execute_one_platform(plat_name, p_cfg)
        _record_platform_result(report, all_harvested_posts, post_manager, *res)

    if post_manager:
        try:
            report["collection_total_docs"] = post_manager.collection.count_documents({})
        except Exception:
            pass

    report["post_keys"] = [
        f"{p.get('source')}:{p.get('post_id')}"
        for p in all_harvested_posts
        if p.get("source") and p.get("post_id")
    ]
    report["elapsed_seconds"] = round(time.monotonic() - started, 2)

    snapshot_file = effective_g_cfg.get("snapshot_filename")
    if snapshot_file:
        snap_path = get_runtime_file_path(snapshot_file)
        save_json(
            snap_path,
            {
                "report": report,
                "sample_posts_by_platform": {
                    plat: [p for p in all_harvested_posts if p.get("source") == plat][:5]
                    for plat in enabled_platforms
                },
            },
        )

    logger.info(_format_compact_round_log(report))
    if print_report:
        print(format_ops_harvest_report(report), flush=True)
    return report


def harvest_broad_feeds(
    switches: Optional[Dict[str, bool]] = None,
    platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
    global_config: Optional[Dict[str, Any]] = None,
    round_no: int = 1,
) -> Dict[str, Any]:
    """模块 1A 编程接口：执行全平台广谱巡检采集并幂等写入 `harvested_social_posts`。"""
    return run_harvest_once(
        switches=switches,
        platform_configs=platform_configs,
        global_config=global_config,
        round_no=round_no,
    )


def harvest_by_keywords(
    keywords: Sequence[str],
    platforms: Optional[Sequence[str]] = None,
    per_platform_limit: int = 25,
    hours_back: int = 0,
    fetch_comments: bool = True,
    fetch_external_links: bool = True,
    download_media: bool = True,
    save_to_mongo: bool = True,
    collection_name: str = NEW_HARVESTED_COLLECTION_NAME,
    platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    模块 1B 编程接口：按指定关键词组跨平台并发深挖采集（「指哪打哪」检索），
    - 默认 `hours_back=0` 不在拉取层做时间丢弃（时间窗口筛选统一交由下游流水线处理），也不限制传入关键词个数；
    - 自动拉取外链正文、前排高赞评论、下载主帖与评论区配图，幂等写入 `harvested_social_posts`；
    - 输出分清「垂直社区客观少数据」与「综合大平台爬虫故障/漏搜」的异常感知诊断报告。

    可完全独立于下游或上游任何模块单独调用。
    """
    started = time.monotonic()
    clean_keywords: List[str] = []
    seen_kw = set()
    for kw in keywords or []:
        s = str(kw or "").strip()
        if s and s.lower() not in seen_kw:
            seen_kw.add(s.lower())
            clean_keywords.append(s)

    if not clean_keywords:
        return {
            "keywords": [],
            "platforms": [],
            "by_platform_counts": {},
            "platform_diagnosis": {},
            "platform_health": {},
            "platform_errors": {},
            "ops_alerts": [],
            "total_posts": 0,
            "new_count": 0,
            "updated_count": 0,
            "post_keys": [],
            "posts": [],
            "elapsed_seconds": 0.0,
        }

    effective_p_cfgs = platform_configs if platform_configs is not None else PLATFORM_HARVEST_CONFIGS
    if platforms is not None:
        target_platforms = [p for p in platforms if p in HARVESTER_REGISTRY]
    else:
        target_platforms = [p for p, on in PLATFORM_SWITCHES.items() if on and p in HARVESTER_REGISTRY]

    query_str = "|".join(clean_keywords)
    by_platform_counts: Dict[str, int] = {p: 0 for p in target_platforms}
    platform_health: Dict[str, Dict[str, Any]] = {}
    platform_errors: Dict[str, str] = {}
    ops_alerts: List[str] = []
    by_key: Dict[str, Dict[str, Any]] = {}

    def _search_one_platform(plat_name: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        p_cfg = dict(effective_p_cfgs.get(plat_name) or {})
        harvester = create_harvester_instance(plat_name, p_cfg)
        extra_kwargs: Dict[str, Any] = {}
        for key in ("max_comments", "headless", "sort", "note_type", "card_selector"):
            if key in p_cfg and p_cfg[key] is not None:
                extra_kwargs[key] = p_cfg[key]
        raw_hits = harvester.search_or_topic_posts(
            query=query_str,
            count=per_platform_limit,
            hours_back=hours_back,
            fetch_comments=fetch_comments,
            fetch_external_links=fetch_external_links,
            download_media=download_media,
            **extra_kwargs,
        ) or []
        valid_hits = [p for p in raw_hits if harvester.is_valuable_post(p, p_cfg)]
        h_summary = harvester.get_health_summary() if hasattr(harvester, "get_health_summary") else {}
        return valid_hits, h_summary

    if target_platforms:
        with ThreadPoolExecutor(max_workers=min(5, len(target_platforms))) as pool:
            fut_map = {pool.submit(_search_one_platform, plat): plat for plat in target_platforms}
            for fut in as_completed(fut_map):
                plat = fut_map[fut]
                try:
                    plat_posts, h_sum = fut.result()
                    plat_posts = plat_posts or []
                    by_platform_counts[plat] = len(plat_posts)
                    platform_health[plat] = h_sum or {}
                    for issue in (h_sum or {}).get("issues") or []:
                        lvl = str(issue.get("level") or "")
                        if lvl in ("critical", "warning"):
                            pfx = "🚨" if lvl == "critical" else "⚠️"
                            ops_alerts.append(
                                f"{pfx} [{plat}/{issue.get('code', 'SEARCH')}] {issue.get('message')}"
                            )
                    for p in plat_posts:
                        pk = f"{p.get('source')}:{p.get('post_id')}"
                        if p.get("source") and p.get("post_id"):
                            by_key[pk] = p
                except Exception as e:
                    platform_errors[plat] = str(e)
                    ops_alerts.append(f"❌ [{plat}/EXCEPTION] 关键词检索抛出未捕获异常: {e}")
                    logger.warning(f"⚠️ [定向关键词深挖] 平台 [{plat}] 检索异常 ({query_str}): {e}")

    # 区分「垂直社区属性客观少数据」vs「全球综合大平台应当有数据却漏搜/通道降级」
    mega_platforms = {"x", "reddit", "binance"}
    max_mega_hits = max((by_platform_counts.get(mp, 0) for mp in mega_platforms), default=0)
    platform_diagnosis: Dict[str, str] = {}
    for plat in target_platforms:
        cnt = by_platform_counts.get(plat, 0)
        h_stat = str((platform_health.get(plat) or {}).get("health_status") or "healthy")
        note = str((platform_health.get(plat) or {}).get("search_note") or "").strip()
        if plat in platform_errors:
            platform_diagnosis[plat] = f"❌报错中断 ({platform_errors[plat][:80]})"
        elif h_stat == "critical":
            platform_diagnosis[plat] = f"🚨通道严重异常 (命中{cnt}条{', ' + note if note else ''})"
        elif h_stat == "degraded":
            platform_diagnosis[plat] = f"⚠️通道降级预警 (命中{cnt}条{', ' + note if note else ''})"
        elif cnt > 0:
            platform_diagnosis[plat] = f"✅正常命中 ({cnt}条{', ' + note if note else ''})"
        elif plat in ("okx", "hackernews"):
            reason = "加密垂直社区非本领域话题" if plat == "okx" else "英文极客社区无匹配讨论"
            platform_diagnosis[plat] = f"ℹ️平台属性正常0条 ({reason})"
        elif plat in mega_platforms and max_mega_hits >= 5:
            msg = (
                f"⚠️ [{plat}/SUSPECTED_SEARCH_MISS] 同批其他大平台已搜出 {max_mega_hits} 条热帖，"
                f"但综合平台 [{plat}] 返回 0 条！请排查关键词中英文覆盖或 [{plat}] 搜索接口状态。"
            )
            ops_alerts.append(msg)
            platform_diagnosis[plat] = "⚠️疑似漏搜0条 (同批大平台已有热帖)"
        else:
            platform_diagnosis[plat] = "ℹ️未命中近期帖 (0条)"

    all_posts = list(by_key.values())
    upsert_stats = {"total": 0, "new_count": 0, "updated_count": 0}
    if save_to_mongo and all_posts:
        post_manager = HarvestedPostManager(gen_db_object(), collection_name=collection_name)
        upsert_stats = post_manager.upsert_posts(all_posts) or upsert_stats
        for p in all_posts:
            if isinstance(p.get("first_seen_at"), datetime):
                p["first_seen_at"] = p["first_seen_at"].isoformat()
            if isinstance(p.get("db_update_time"), datetime):
                p["db_update_time"] = p["db_update_time"].isoformat()

    elapsed = round(time.monotonic() - started, 2)
    post_keys = list(by_key.keys())
    logger.info(
        f"🔎 [定向关键词深挖] 关键词={clean_keywords} | 平台命中={by_platform_counts} "
        f"| 诊断={platform_diagnosis} "
        f"| 合计={len(all_posts)}条 (+{safe_int(upsert_stats.get('new_count'), 0)}/~{safe_int(upsert_stats.get('updated_count'), 0)}) "
        f"| 告警={len(ops_alerts)}项 | 耗时={elapsed}s"
    )
    return {
        "keywords": clean_keywords,
        "platforms": target_platforms,
        "by_platform_counts": by_platform_counts,
        "platform_diagnosis": platform_diagnosis,
        "platform_health": platform_health,
        "platform_errors": platform_errors,
        "ops_alerts": ops_alerts,
        "total_posts": len(all_posts),
        "new_count": safe_int(upsert_stats.get("new_count"), 0),
        "updated_count": safe_int(upsert_stats.get("updated_count"), 0),
        "post_keys": post_keys,
        "posts": all_posts,
        "elapsed_seconds": elapsed,
    }


# ==============================================================================
# 六、分源灵活调度与限流自愈守护器（支持任意源自由组合 + 分源独立频率 + 防封底线夹紧）
# ==============================================================================
def parse_schedule_overrides(raw: Optional[str]) -> Dict[str, int]:
    """解析 `--schedule wallstreetcn=120,rss=900,x=7200` 格式的分源周期覆盖字符串。"""
    overrides: Dict[str, int] = {}
    if not raw or not str(raw).strip():
        return overrides
    for part in str(raw).split(","):
        tok = part.strip()
        if not tok:
            continue
        if "=" not in tok:
            raise ValueError(f"无效的 --schedule 项 `{tok}`，应为 `<source>=<seconds>` 格式")
        src_k, sec_v = tok.split("=", 1)
        src_name = src_k.strip().lower()
        if src_name not in HARVESTER_REGISTRY:
            raise ValueError(f"未知的调度源 `{src_name}`")
        sec = int(sec_v.strip())
        if sec <= 0:
            raise ValueError(f"数据源 `{src_name}` 的间隔秒数必须为正整数: {sec}")
        overrides[src_name] = sec
    return overrides


def build_schedule_plan(
    *,
    sources: Optional[Sequence[str]] = None,
    group: Optional[str] = None,
    switches: Optional[Dict[str, bool]] = None,
    platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
    config_path: Optional[str] = None,
    schedule_overrides: Optional[Dict[str, int]] = None,
    uniform_interval: Optional[int] = None,
    enforce_min_interval: bool = True,
) -> Dict[str, Dict[str, Any]]:
    """
    生成分源定时调度计划：
    - 优先级：`schedule_overrides[src]` > `uniform_interval` > 配置中 `interval_seconds` > `SOURCE_PROFILES[src]["default_interval"]`；
    - 启用 `enforce_min_interval=True` 时，自动依据各源抗限流能力将低于安全底线 `min_interval` 的间隔安全上调并告警。
    """
    targets = resolve_target_sources(
        sources=sources,
        group=group,
        switches=switches,
        config_path=config_path,
    )
    news_cfg = load_news_sources_config(config_path)
    eff_p_cfgs = platform_configs if platform_configs is not None else PLATFORM_HARVEST_CONFIGS
    overrides = {str(k).strip().lower(): int(v) for k, v in (schedule_overrides or {}).items()}
    plan: Dict[str, Dict[str, Any]] = {}

    for src in targets:
        prof = SOURCE_PROFILES.get(src) or {}
        min_sec = safe_int(prof.get("min_interval"), 60)
        default_sec = safe_int(prof.get("default_interval"), GLOBAL_SCHEDULE_CONFIG.get("interval_seconds", 3600))

        if config_path is not None and platform_configs is None and src in NEWS_SOURCES:
            src_cfg = dict(news_cfg.get(src) or {})
        elif src in NEWS_SOURCES:
            src_cfg = {**dict(news_cfg.get(src) or {}), **dict(eff_p_cfgs.get(src) or {})}
        else:
            src_cfg = dict(eff_p_cfgs.get(src) or {})
        cfg_sec = safe_int(src_cfg.get("interval_seconds"), 0)

        if src in overrides:
            requested = overrides[src]
        elif uniform_interval is not None and safe_int(uniform_interval, 0) > 0:
            requested = safe_int(uniform_interval, default_sec)
        elif cfg_sec > 0:
            requested = cfg_sec
        else:
            requested = default_sec

        clamped = False
        effective = requested
        if enforce_min_interval and requested < min_sec:
            effective = min_sec
            clamped = True
            logger.warning(
                f"🛡️ [限流安全保护] 数据源 [{src}] 配置间隔 {requested}s 低于安全底线 {min_sec}s"
                f"（风控级别={prof.get('rate_limit_risk', '中')}），已自动上调至 {effective}s"
            )

        plan[src] = {
            "source": src,
            "label": prof.get("label", src),
            "group": prof.get("group", "social"),
            "auth_mode": prof.get("auth_mode", "免登录模式"),
            "rate_limit_risk": prof.get("rate_limit_risk", "中"),
            "min_interval": min_sec,
            "default_interval": default_sec,
            "requested_interval": requested,
            "interval_seconds": effective,
            "clamped": clamped,
            "note": prof.get("note", ""),
        }
    return plan


def format_schedule_plan_table(plan: Dict[str, Dict[str, Any]]) -> str:
    """渲染高可读性的分源调度与限流安全底线清单。"""
    lines = [
        "",
        "=" * 116,
        f"📅 【多源统一分频调度方案】 启用源数: {len(plan)} 个 | 按各自实测抗限流特性独立计时、互不阻塞",
        "-" * 116,
        f"{'数据源':<13} | {'分组':<10} | {'生效周期':<10} | {'安全底线':<8} | {'限流风控':<6} | 认证与抗压说明",
        "-" * 116,
    ]
    for src, item in plan.items():
        iv = item["interval_seconds"]
        iv_lbl = f"{iv // 60}m({iv}s)" if iv >= 60 and iv % 60 == 0 else f"{iv}s"
        if item.get("clamped"):
            iv_lbl += "*"
        min_s = item["min_interval"]
        min_lbl = f"{min_s // 60}m" if min_s >= 60 and min_s % 60 == 0 else f"{min_s}s"
        lines.append(
            f"{src:<13} | {item['group']:<10} | {iv_lbl:<10} | >={min_lbl:<6} | {item['rate_limit_risk']:<6} | {item['note']}"
        )
    lines.append("=" * 116)
    return "\n".join(lines)


def _has_rate_limit_issue(plat_summary: Dict[str, Any]) -> bool:
    for issue in plat_summary.get("health_issues") or []:
        if str(issue.get("level") or "").lower() == "info":
            continue
        code = str(issue.get("code") or "").upper()
        if code == "SUBSOURCE_PERSISTENT_FAILURE":
            # 单个子源持续失败仅上报警告与账本，不触发整组健康平台退避
            continue
        msg = str(issue.get("message") or "").upper()
        if "429" in code or "RATE" in code or "LIMIT" in code or "429" in msg:
            return True
    return False


def compute_next_due_state(
    prev_state: Optional[Dict[str, Any]],
    plat_summary: Dict[str, Any],
    base_interval: int,
    now_ts: float,
    max_backoff_seconds: int = 21600,
) -> Dict[str, Any]:
    """
    计算单源下次调度时间戳（故障域严格隔离 + 累计健康指标追踪）：
    - 正常完成 -> 退避清零，按 `base_interval` 自动恢复；若此前曾连续失败则标记 `recovered=True`；
    - 遭遇异常/严重降级/空数据/429 限流 -> 仅对该异常源做有界指数退避（最高 6h），健康源不受任何影响。
    """
    prev = prev_state or {}
    prev_failures = safe_int(prev.get("consecutive_failures"), 0)
    status = str((plat_summary or {}).get("status") or "ok")
    harvested = safe_int((plat_summary or {}).get("harvested_count"), 0)
    new_cnt = safe_int((plat_summary or {}).get("new_count"), 0)
    alerts = list((plat_summary or {}).get("alerts") or [])
    elapsed_s = float((plat_summary or {}).get("elapsed_seconds") or 0.0)
    now_cn_str = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S")

    should_backoff = status in ("error", "critical", "empty") or (
        status == "degraded" and _has_rate_limit_issue(plat_summary)
    )

    recovered = False
    if should_backoff:
        failures = prev_failures + 1
        delay = min(max(base_interval, 60) * (2 ** min(failures - 1, 4)), max_backoff_seconds)
        logger.warning(
            f"🛡️ [故障域退避] 状态={status}，本源连续异常 #{failures} 次，"
            f"独立冷却退避 {delay}s（不影响其余健康源正常调度）"
        )
    else:
        failures = 0
        delay = base_interval
        if prev_failures > 0 and status == "ok":
            recovered = True

    total_runs = safe_int(prev.get("total_runs"), 0) + 1
    ok_runs = safe_int(prev.get("ok_runs"), 0) + (1 if status == "ok" else 0)
    degraded_runs = safe_int(prev.get("degraded_runs"), 0) + (1 if status in ("degraded", "critical") else 0)
    empty_runs = safe_int(prev.get("empty_runs"), 0) + (1 if status == "empty" else 0)
    error_runs = safe_int(prev.get("error_runs"), 0) + (1 if status == "error" else 0)
    recovered_count = safe_int(prev.get("recovered_count"), 0) + (1 if recovered else 0)

    is_issue = status != "ok" or bool(alerts)
    return {
        "last_run_ts": now_ts,
        "last_run_at": now_cn_str,
        "last_status": status,
        "last_harvested": harvested,
        "last_new_count": new_cnt,
        "last_elapsed_seconds": round(elapsed_s, 2),
        "consecutive_failures": failures,
        "prev_consecutive_failures": prev_failures,
        "recovered_this_round": recovered,
        "last_delay_seconds": delay,
        "next_due_ts": now_ts + delay,
        "total_runs": total_runs,
        "ok_runs": ok_runs,
        "degraded_runs": degraded_runs,
        "empty_runs": empty_runs,
        "error_runs": error_runs,
        "recovered_count": recovered_count,
        "total_harvested": safe_int(prev.get("total_harvested"), 0) + harvested,
        "total_new_inserted": safe_int(prev.get("total_new_inserted"), 0) + new_cnt,
        "last_ok_at": now_cn_str if status == "ok" else prev.get("last_ok_at"),
        "last_issue_at": now_cn_str if is_issue else prev.get("last_issue_at"),
        "last_alerts": alerts[:3] if is_issue else prev.get("last_alerts", []),
    }


class FlexibleHarvestScheduler:
    """支持全源自由组合、分源独立频率、防限流安全夹紧、单源退避自愈与复盘账本的统一调度器。"""

    def __init__(
        self,
        plan: Dict[str, Dict[str, Any]],
        *,
        platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
        config_path: Optional[str] = None,
        collection_name: str = NEW_HARVESTED_COLLECTION_NAME,
        start_now_ts: Optional[float] = None,
        incident_path: Optional[Union[str, Path]] = None,
    ) -> None:
        self.plan = plan
        self.platform_configs = platform_configs
        self.config_path = config_path
        self.collection_name = collection_name
        self.incident_path = incident_path
        init_ts = time.monotonic() if start_now_ts is None else float(start_now_ts)
        self.state: Dict[str, Dict[str, Any]] = {
            src: {
                "last_run_ts": None,
                "last_run_at": None,
                "last_status": "pending",
                "last_harvested": 0,
                "last_new_count": 0,
                "last_elapsed_seconds": 0.0,
                "consecutive_failures": 0,
                "prev_consecutive_failures": 0,
                "recovered_this_round": False,
                "last_delay_seconds": cfg["interval_seconds"],
                "next_due_ts": init_ts,
                "total_runs": 0,
                "ok_runs": 0,
                "degraded_runs": 0,
                "empty_runs": 0,
                "error_runs": 0,
                "recovered_count": 0,
                "total_harvested": 0,
                "total_new_inserted": 0,
                "last_ok_at": None,
                "last_issue_at": None,
                "last_alerts": [],
            }
            for src, cfg in plan.items()
        }

    def get_due_sources(self, now_ts: Optional[float] = None) -> List[str]:
        cur = time.monotonic() if now_ts is None else float(now_ts)
        return [src for src, st in self.state.items() if cur >= float(st.get("next_due_ts", 0.0))]

    def seconds_until_next_due(self, now_ts: Optional[float] = None) -> float:
        if not self.state:
            return 60.0
        cur = time.monotonic() if now_ts is None else float(now_ts)
        earliest = min(float(st.get("next_due_ts", cur + 60.0)) for st in self.state.values())
        return max(1.0, earliest - cur)

    def run_pending_cycle(
        self,
        *,
        now_ts: Optional[float] = None,
        round_no: int = 1,
        enable_mongo: bool = True,
        download_media: bool = True,
        snapshot_filename: Optional[str] = "latest_harvested_posts_snapshot.json",
        print_report: bool = True,
    ) -> Optional[Dict[str, Any]]:
        cur = time.monotonic() if now_ts is None else float(now_ts)
        due = self.get_due_sources(now_ts=cur)
        if not due:
            return None

        report = run_harvest_once(
            sources=due,
            platform_configs=self.platform_configs,
            config_path=self.config_path,
            global_config={
                "mongo_collection_name": self.collection_name,
                "enable_mongo_upsert": enable_mongo,
                "download_media": download_media,
                "snapshot_filename": snapshot_filename,
            },
            round_no=round_no,
            print_report=print_report,
        )

        done_ts = cur if now_ts is not None else time.monotonic()
        incident_events: List[Dict[str, Any]] = []
        now_str = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S")
        for src in due:
            plat_sum = (report.get("platform_stats") or {}).get(src) or {"status": "error"}
            base_iv = self.plan[src]["interval_seconds"]
            next_st = compute_next_due_state(
                prev_state=self.state.get(src),
                plat_summary=plat_sum,
                base_interval=base_iv,
                now_ts=done_ts,
            )
            self.state[src] = next_st

            status = next_st["last_status"]
            alerts = list(plat_sum.get("alerts") or [])
            if status != "ok" or alerts:
                incident_events.append({
                    "ts": now_str,
                    "round_no": round_no,
                    "event_type": "anomaly" if status != "ok" else "warning",
                    "source": src,
                    "status": status,
                    "consecutive_failures": next_st["consecutive_failures"],
                    "delay_seconds": next_st["last_delay_seconds"],
                    "harvested_count": next_st["last_harvested"],
                    "new_count": next_st["last_new_count"],
                    "alerts": alerts[:5],
                    "channel_summary": str(plat_sum.get("channel_summary") or "")[:300],
                })
            elif next_st.get("recovered_this_round"):
                logger.info(
                    f"🟢 [自愈恢复] [{src}] 连续异常 {next_st['prev_consecutive_failures']} 次后恢复正常"
                    f"（本次入库 {next_st['last_harvested']} 条，已恢复基础周期 {base_iv}s）"
                )
                incident_events.append({
                    "ts": now_str,
                    "round_no": round_no,
                    "event_type": "recovered",
                    "source": src,
                    "status": "ok",
                    "recovered_after_failures": next_st["prev_consecutive_failures"],
                    "delay_seconds": next_st["last_delay_seconds"],
                    "harvested_count": next_st["last_harvested"],
                    "new_count": next_st["last_new_count"],
                })

        if incident_events:
            _append_incident_records(incident_events, incident_path=self.incident_path)
        return report

    def export_runtime_status(self, now_ts: Optional[float] = None) -> Dict[str, Any]:
        cur = time.monotonic() if now_ts is None else float(now_ts)
        sources_status = {}
        for src, cfg in self.plan.items():
            st = self.state.get(src) or {}
            rem = max(0, int(round(float(st.get("next_due_ts", cur)) - cur)))
            sources_status[src] = {
                "label": cfg["label"],
                "group": cfg["group"],
                "interval_seconds": cfg["interval_seconds"],
                "min_interval": cfg["min_interval"],
                "rate_limit_risk": cfg["rate_limit_risk"],
                "last_status": st.get("last_status"),
                "last_run_at": st.get("last_run_at"),
                "last_harvested": st.get("last_harvested", 0),
                "last_new_count": st.get("last_new_count", 0),
                "last_elapsed_seconds": st.get("last_elapsed_seconds", 0.0),
                "consecutive_failures": st.get("consecutive_failures", 0),
                "next_due_in_seconds": rem,
                "total_runs": st.get("total_runs", 0),
                "ok_runs": st.get("ok_runs", 0),
                "degraded_runs": st.get("degraded_runs", 0),
                "empty_runs": st.get("empty_runs", 0),
                "error_runs": st.get("error_runs", 0),
                "recovered_count": st.get("recovered_count", 0),
                "total_harvested": st.get("total_harvested", 0),
                "total_new_inserted": st.get("total_new_inserted", 0),
                "last_ok_at": st.get("last_ok_at"),
                "last_issue_at": st.get("last_issue_at"),
                "last_alerts": st.get("last_alerts", []),
            }
        return {
            "updated_at": datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S"),
            "incident_log": f"logs/runtime/{INCIDENTS_LOG_FILENAME}",
            "cooling_subsources": read_active_subsource_cooldowns(),
            "active_sources": list(self.plan.keys()),
            "sources": sources_status,
        }


def run_flexible_daemon(
    *,
    group: Optional[str] = None,
    sources: Optional[Sequence[str]] = None,
    config_path: Optional[str] = None,
    schedule_overrides: Optional[Dict[str, int]] = None,
    uniform_interval: Optional[int] = None,
    download_media: bool = True,
    enable_mongo: bool = True,
    collection_name: str = NEW_HARVESTED_COLLECTION_NAME,
    snapshot_filename: Optional[str] = "latest_harvested_posts_snapshot.json",
    max_rounds: int = 0,
    stop_event: Optional[threading.Event] = None,
    enforce_min_interval: bool = True,
) -> None:
    """统一多源分频自适应守护循环：支持任意来源搭配、每源独立间隔、防限流夹紧、异常账本与故障退避自愈。"""
    plan = build_schedule_plan(
        sources=sources,
        group=group,
        config_path=config_path,
        schedule_overrides=schedule_overrides,
        uniform_interval=uniform_interval,
        enforce_min_interval=enforce_min_interval,
    )
    if not plan:
        logger.warning("⚠️ [统一调度器] 未解析到任何可采集数据源，退出守护。")
        return

    table_str = format_schedule_plan_table(plan)
    logger.info(f"🚀 [统一调度器启动] 启用 {len(plan)} 源 ({list(plan.keys())}) | 入库={enable_mongo} | 下载配图={download_media}")
    print(table_str, flush=True)

    scheduler = FlexibleHarvestScheduler(
        plan,
        config_path=config_path,
        collection_name=collection_name,
    )
    status_path = get_runtime_file_path("harvester_schedule_status.json")
    round_no = 1

    while True:
        if stop_event and stop_event.is_set():
            break
        try:
            rep = scheduler.run_pending_cycle(
                round_no=round_no,
                enable_mongo=enable_mongo,
                download_media=download_media,
                snapshot_filename=snapshot_filename,
                print_report=(round_no == 1),
            )
            if rep is not None:
                if round_no > 1:
                    if rep.get("ops_alerts"):
                        print(format_ops_harvest_report(rep), flush=True)
                    else:
                        print(_format_compact_round_log(rep), flush=True)
                save_json(status_path, scheduler.export_runtime_status())
                round_no += 1
        except Exception as e:
            logger.error(f"❌ [统一调度器] 第 #{round_no} 轮外层异常: {e}", exc_info=True)
            _append_incident_records([{
                "ts": datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S"),
                "round_no": round_no,
                "event_type": "daemon_exception",
                "source": "scheduler",
                "status": "error",
                "alerts": [str(e)],
            }])
            round_no += 1

        if max_rounds > 0 and (round_no - 1) >= max_rounds:
            break

        wait_s = scheduler.seconds_until_next_due()
        next_at = (datetime.now(TZ_CN) + timedelta(seconds=wait_s)).strftime("%H:%M:%S")
        due_preview = ", ".join(
            f"{s}:{scheduler.export_runtime_status()['sources'][s]['next_due_in_seconds']}s"
            for s in list(plan.keys())[:6]
        )
        logger.debug(f"💤 [统一调度器] 下次到期倒计时 {int(wait_s)}s (约 {next_at}) | {due_preview}")
        if stop_event:
            if stop_event.wait(timeout=wait_s):
                break
        else:
            time.sleep(wait_s)


def main(argv: Optional[Sequence[str]] = None) -> None:
    """统一命令行与 IDE 入口：不传参直接读取顶部代码变量运行，也兼容命令行参数覆盖。"""
    if argv is None and len(sys.argv) <= 1:
        default_group = GLOBAL_SCHEDULE_CONFIG.get("daemon_default_group", "all")
        dl_media = bool(GLOBAL_SCHEDULE_CONFIG.get("download_media", True))
        en_mongo = bool(GLOBAL_SCHEDULE_CONFIG.get("enable_mongo_upsert", True))
        col_name = str(GLOBAL_SCHEDULE_CONFIG.get("mongo_collection_name") or NEW_HARVESTED_COLLECTION_NAME)
        snap_name = GLOBAL_SCHEDULE_CONFIG.get("snapshot_filename")
        if GLOBAL_SCHEDULE_CONFIG.get("continuous_loop", True):
            run_flexible_daemon(
                group=default_group,
                download_media=dl_media,
                enable_mongo=en_mongo,
                collection_name=col_name,
                snapshot_filename=snap_name,
            )
        else:
            run_harvest_once(
                group=default_group,
                global_config={
                    "download_media": dl_media,
                    "enable_mongo_upsert": en_mongo,
                    "mongo_collection_name": col_name,
                    "snapshot_filename": snap_name,
                },
                round_no=1,
                print_report=True,
            )
        return

    parser = argparse.ArgumentParser(description="全平台内容（11 大社交 + 突发新闻源）统一分频采集总控")
    parser.add_argument("--once", action="store_true", help="单轮采集并退出")
    parser.add_argument("--daemon", action="store_true", help="进入分源自适应常驻定时轮询模式")
    parser.add_argument("--group", choices=tuple(SOURCE_GROUPS.keys()), default=None, help="采集分组 (all/news/fast_news/broad_news/social)")
    parser.add_argument("--sources", type=str, default="", help="自由搭配数据源，如 wallstreetcn,telegram,rss,hackernews,x")
    parser.add_argument("--schedule", type=str, default="", help="分源自定义频率，如 wallstreetcn=120,rss=900,x=7200")
    parser.add_argument("--show-schedule", action="store_true", help="仅预览各源限流档案与生效调度频率并退出")
    parser.add_argument("--config", type=str, default="", help="自定义 news_sources.json 路径")
    parser.add_argument("--no-media", action="store_true", help="跳过本地图片下载")
    parser.add_argument("--dry-run", action="store_true", help="仅拉取并校验，不写入 MongoDB")
    parser.add_argument("--interval", type=int, default=None, help="可选：覆盖所选源为统一周期秒数（仍受各源最低防封底线约束）")
    parser.add_argument("--fast-interval", type=int, default=None, help="可选：覆盖 fast_news 组间隔秒数")
    parser.add_argument("--broad-interval", type=int, default=None, help="可选：覆盖 broad_news 组间隔秒数")
    parser.add_argument("--max-rounds", type=int, default=0, help="daemon 模式最多执行几轮后退出（0=无限常驻）")
    args = parser.parse_args(argv)

    src_list = [s.strip() for s in args.sources.split(",") if s.strip()] if args.sources else None
    cfg_path = args.config or None
    download_media = not args.no_media

    overrides = parse_schedule_overrides(args.schedule)
    if args.fast_interval is not None:
        for s in FAST_NEWS_SOURCES:
            overrides.setdefault(s, args.fast_interval)
    if args.broad_interval is not None:
        for s in BROAD_NEWS_SOURCES:
            overrides.setdefault(s, args.broad_interval)

    if args.show_schedule:
        plan = build_schedule_plan(
            sources=src_list,
            group=args.group or ("all" if not src_list else None),
            config_path=cfg_path,
            schedule_overrides=overrides,
            uniform_interval=args.interval,
        )
        print(format_schedule_plan_table(plan))
        return

    if args.daemon:
        effective_group = args.group if (args.group or src_list) else GLOBAL_SCHEDULE_CONFIG.get("daemon_default_group", "all")
        run_flexible_daemon(
            group=effective_group,
            sources=src_list,
            config_path=cfg_path,
            schedule_overrides=overrides,
            uniform_interval=args.interval,
            download_media=download_media,
            enable_mongo=not args.dry_run,
            max_rounds=args.max_rounds,
        )
    else:
        g_cfg: Dict[str, Any] = {
            "download_media": download_media,
            "enable_mongo_upsert": not args.dry_run,
        }
        run_harvest_once(
            sources=src_list,
            group=args.group,
            config_path=cfg_path,
            global_config=g_cfg,
            print_report=True,
        )


if __name__ == "__main__":
    main()
