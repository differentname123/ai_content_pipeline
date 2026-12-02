# -*- coding: utf-8 -*-
"""
多平台内容拉取总控与每小时常驻入库任务 (`harvester_runner.py`)

================================================================================
【使用说明（直接在 IDE 中点击运行即可）】
1. 开关平台：修改下方 `PLATFORM_SWITCHES` 字典（`True` 开启 / `False` 关闭）。
2. 循环模式：默认直接在 IDE 运行本文件即进入「每 1 小时（3600 秒）自动拉取一轮」的常驻循环；
   若某次调试只想单次跑一轮就退出，将 `GLOBAL_SCHEDULE_CONFIG["continuous_loop"]` 改为 `False` 即可。
3. 职责边界（详见根目录 `CORE_MODULE_RULES.md`）：
   - 免登优先、小号最小特权（严禁触碰主号 `x_myself`）；热门榜单 0 过滤全量拉取，不设时间硬删（默认 `hours_back=0`）与关键词个数截断；
   - 仅允许确定性的损坏死帖剔除与防封号/防限流保护，任何保留或新增的过滤/截断必须在代码处写明 `【保留过滤原因说明】`。
4. 运维日志：统一输出至控制台与 `logs/harvester_runner.log`，仅打印高信息密度的拉取执行状态、
   子通道命中明细、图片/评论拉取完成度与异常告警。
================================================================================
"""
import argparse
import logging
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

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
}


def _configure_clean_harvester_logging() -> logging.Logger:
    """
    统一日志出口至 `logs/harvester_runner.log` 与控制台，
    并抑制底层子模块冗余的过程 INFO 流水日志（仅保留 WARNING/ERROR 异常告警），确保运维日志高密度无噪音。
    """
    runner_logger = setup_logger(app_name="harvester_runner")
    root_logger = logging.getLogger()
    root_logger.handlers = list(runner_logger.handlers)
    root_logger.setLevel(logging.WARNING)

    for sub_mod in (
        "platforms.binance_api",
        "platforms.okx_api",
        "common.mongo_db.mongo_manager",
        "common.mongo_db.mongo_base",
    ):
        logging.getLogger(sub_mod).setLevel(logging.WARNING)

    return runner_logger


logger = _configure_clean_harvester_logging()


# ==============================================================================
# 一、【最上层总控开关】开启 (True) 或 关闭 (False) 对应平台的拉取
# ==============================================================================
PLATFORM_SWITCHES: Dict[str, bool] = {
    "x": True,              # 英文/全球 X (Twitter)：大V时间线 + 全球/美国热搜 + 主页推荐流与神评（不限语种）
    "reddit": True,         # 英文/全球 Reddit：全站热榜 + 15大垂直板块 RSS/JSON + 外链正文与评论
    "hackernews": True,     # 英文 HackerNews：首页 front_page + 24h 热榜 + 关键词故事 + 外链正文与评论
    "binance": True,        # 中英 币安广场：首页推荐流 + 热门标签 + 热门币种讨论流与评论
    "okx": True,            # 中英 欧易 Orbit：广场推荐流 + 热门币种讨论流与评论
    "rss": True,            # 全领域 RSS：含中/英/日（en/zh/ja）42路媒体订阅源（详情见 config/news_sources.json）
    "telegram": True,       # Telegram 公开频道：25路中/英/双语实时快讯频道（详情见 config/news_sources.json）
    "wallstreetcn": True,   # 华尔街见闻 7x24 JSON：中文实时财经快讯与关联长文富化
    "newsnow": True,        # NewsNow 热榜聚合：22路中/英热点榜单（详情见 config/news_sources.json）
    "polymarket": True,     # Polymarket 预测市场：按 24h 成交量排序的赔率异动事件
    "treenews": True,       # TreeNews 极速电报 API：含英/中/韩（en/zh/ko）交易所公告与突发财经加密快讯
    "zhihu": False,         # 预留扩展：知乎
    "xiaohongshu": False,   # 预留扩展：小红书
}


# ==============================================================================
# 二、【全局入库与常驻定时调度配置（直接在代码中修改，无需命令行参数）】
# ==============================================================================
GLOBAL_SCHEDULE_CONFIG: Dict[str, Any] = {
    # 是否开启常驻循环拉取（True = 直接运行本文件即按各源分级频率常驻轮询；False = 仅拉取 1 轮后退出）
    "continuous_loop": True,
    # 直接无参运行 daemon 时默认监控的来源分组（"all" = 全量已启用的社交 + 突发新闻 10+ 源分频联合调度）
    "daemon_default_group": "all",
    # 未命中分源配置时的兜底轮询间隔（秒）
    "interval_seconds": 3600,
    # 独立的 MongoDB 集合名称
    "mongo_collection_name": NEW_HARVESTED_COLLECTION_NAME,  # "harvested_social_posts"
    # 是否启用 MongoDB 自动入库
    "enable_mongo_upsert": True,
    # 是否并发下载帖子与评论配图到本地 `media_downloads/`
    "download_media": True,
    # 每次运行后在 logs/runtime/ 下保存最新拉取报告与样本快照
    "snapshot_filename": "latest_harvested_posts_snapshot.json",
}


# ==============================================================================
# 三、【各平台拉取范围配置（纯粹拉取与结构归一化，不设任何流量/字数过滤门槛）】
# ==============================================================================
PLATFORM_HARVEST_CONFIGS: Dict[str, Dict[str, Any]] = {
    "x": {
        "interval_seconds": 3600,
        "burner_user_data_dir": resolve_session_dir("x_xiaohao_browser_session_dir", "x_xiaohao"),
        "burner_cookies": "",
        "include_home_feed": True,        # 小号健康可用时每轮仅拉 1 次 HomeTimeline；冷却中自动静默跳过
        "home_feed_count": 40,
        "include_trending": True,         # 100% 免登全球/美国实时热搜榜 (getdaytrends) -> 一次性并发免登穿透全部热搜词（无词数截断、无时间过滤）
        "trending_topic_count": 25,       # 覆盖前 25 大实时热搜词，避免第 6~25 名的重大科技/商业/政经热搜被截断漏抓
        "tweets_per_trend": 3,
        "kol_handles": [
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
        ],
        "tweets_per_handle": 5,
        "fetch_comments_for_top_n": 8,    # 最小特权：仅在小号健康时为互动最高的 Top 8 重点帖单线程慢速补评论
        "fetch_external_links": True,
    },
    "reddit": {
        "interval_seconds": 2400,
        "burner_user_data_dir": resolve_session_dir("x_xiaohao_browser_session_dir", "x_xiaohao"),
        "burner_cookies": "",
        "include_popular": True,          # 全量拉取 Reddit 全站实时热门榜 /r/popular（不再与垂直板块混排截断）
        "popular_limit": 50,
        "subreddits_limit": 50,
        "preserve_all_hot": True,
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
        "limit": 80,
        "fetch_comments_for_top_n": 40,
        "fetch_external_links": True,
    },
    "hackernews": {
        "interval_seconds": 1800,
        "front_page_count": 30,           # 完整拉满 HackerNews 首页全部 30 条热榜帖，不做腰斩截断
        "include_24h_top": True,          # 同时并入过去 24h 全站高分热榜（无 points>=50 人为分数门槛）
        "preserve_all_hot": True,
        "keywords": ["AI", "OpenAI", "Nvidia", "crypto", "billion"],
        "per_keyword_count": 3,
        "fetch_comments_for_top_n": 60,
        "fetch_external_links": True,
    },
    "binance": {
        "interval_seconds": 1800,
        "recommend_count": 20,
        "include_hot_hashtags": True,     # 币安广场官方热门话题榜 (hashtag/hot-list)
        "hot_hashtag_count": 0,           # 0 = 全量遍历整张官方热门话题榜全部话题，不做前几名截断
        "per_hashtag_count": 4,
        "include_hot_coins": True,        # 币安合约热搜币种榜 (topSearchList)
        "hot_coin_count": 10,             # 覆盖前 10 大合约实时热搜异动币种
        "keywords": [],
        "coins": ["BTC", "ETH", "SOL"],
        "per_coin_count": 5,
    },
    "okx": {
        "interval_seconds": 1800,
        "recommend_count": 20,
        "include_hot_coins": True,        # 欧易官方热门币种排行 (rubik/web/public/hot-rank)
        "hot_coin_count": 10,             # 覆盖前 10 大实时热榜币种
        "coins": ["BTC", "ETH", "SOL"],
        "per_coin_count": 5,
        "author_ids": [],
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
    "xiaohongshu": {},
}


# ==============================================================================
# 四、运维拉取状态诊断与精简报告生成（全链路平台异常感知 + 数据质量体检）
# ==============================================================================
def create_harvester_instance(platform_name: str, platform_cfg: Dict[str, Any]):
    """按平台标识实例化对应的平台适配器（X 与 Reddit 共用专用爬虫小号目录 `x_xiaohao`）"""
    cls = HARVESTER_REGISTRY.get(platform_name)
    if not cls:
        raise ValueError(f"未注册的平台适配器: {platform_name}")
    if platform_name in ("x", "reddit"):
        return cls(
            burner_cookies=platform_cfg.get("burner_cookies", ""),
            burner_user_data_dir=platform_cfg.get("burner_user_data_dir"),
        )
    return cls()


def _resolve_auth_mode_desc(plat_name: str, harvester: Any) -> str:
    """提取各平台当前账号与通道状态"""
    if plat_name in ("x", "reddit"):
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

    if total_posts == 0:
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

    if total_posts == 0:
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
        return p_cfg

    p_cfg = dict(effective_p_cfgs.get(plat_name) or {})
    p_cfg.setdefault("download_media", download_media)
    return p_cfg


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

    logger.info(
        f"{plat_summary['status_label']} [{plat_name}] 完成 ({cost_s}s) "
        f"| 入库: {plat_summary['harvested_count']}条 (+{plat_summary['new_count']}/~{plat_summary['updated_count']}) "
        f"| 配图: {plat_summary['local_images_mapped']}/{plat_summary['remote_images_count']}张 "
        f"| 评论: {plat_summary['posts_with_comments']}帖/{plat_summary['total_comments_attached']}条 "
        f"| 外链文: {plat_summary['external_articles_count']}篇"
    )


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

    news_cfg = load_news_sources_config(config_path)
    enabled_platforms = resolve_target_sources(
        sources=sources,
        group=group,
        switches=effective_switches,
        config_path=config_path,
    )
    disabled_platforms = [p for p in ALL_ACTIVE_SOURCES if p not in enabled_platforms]

    logger.info(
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
    news_batch = [p for p in enabled_platforms if p in NEWS_SOURCES]
    social_batch = [p for p in enabled_platforms if p not in NEWS_SOURCES]

    if parallel_news and len(news_batch) > 1:
        with ThreadPoolExecutor(max_workers=min(6, len(news_batch))) as pool:
            fut_map = {
                pool.submit(
                    _execute_one_platform,
                    plat_name,
                    _build_effective_platform_config(
                        plat_name, effective_p_cfgs, news_cfg, download_media, config_path, force_news_enabled
                    ),
                ): plat_name
                for plat_name in news_batch
            }
            for fut in as_completed(fut_map):
                plat_name, p_cfg, harvester, posts, cost_s, err_exc = fut.result()
                _record_platform_result(
                    report, all_harvested_posts, post_manager,
                    plat_name, p_cfg, harvester, posts, cost_s, err_exc,
                )
    else:
        for plat_name in news_batch:
            p_cfg = _build_effective_platform_config(
                plat_name, effective_p_cfgs, news_cfg, download_media, config_path, force_news_enabled
            )
            res = _execute_one_platform(plat_name, p_cfg)
            _record_platform_result(report, all_harvested_posts, post_manager, *res)

    # 社交平台串行执行（保护 x 与 reddit 共用 x_xiaohao 浏览器会话目录隔离）
    for plat_name in social_batch:
        p_cfg = _build_effective_platform_config(
            plat_name, effective_p_cfgs, news_cfg, download_media, config_path, force_news_enabled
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

    rendered = format_ops_harvest_report(report)
    logger.info(rendered)
    if print_report:
        print(rendered)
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
        raw_hits = harvester.search_or_topic_posts(
            query=query_str,
            count=per_platform_limit,
            hours_back=hours_back,
            fetch_comments=fetch_comments,
            fetch_external_links=fetch_external_links,
            download_media=download_media,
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
        code = str(issue.get("code") or "").upper()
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
    计算单源下次调度时间戳（故障域严格隔离）：
    - 正常完成 -> 退避清零，按 `base_interval` 自动恢复；
    - 遭遇异常/严重降级/空数据/429 限流 -> 仅对该异常源做有界指数退避（最高 6h），健康源不受任何影响。
    """
    prev_failures = safe_int((prev_state or {}).get("consecutive_failures"), 0)
    status = str((plat_summary or {}).get("status") or "ok")
    should_backoff = status in ("error", "critical", "empty") or (
        status == "degraded" and _has_rate_limit_issue(plat_summary)
    )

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

    return {
        "last_run_ts": now_ts,
        "last_status": status,
        "last_harvested": safe_int((plat_summary or {}).get("harvested_count"), 0),
        "consecutive_failures": failures,
        "last_delay_seconds": delay,
        "next_due_ts": now_ts + delay,
    }


class FlexibleHarvestScheduler:
    """支持全源自由组合、分源独立频率、防限流安全夹紧与单源故障自动退避自愈的统一调度器。"""

    def __init__(
        self,
        plan: Dict[str, Dict[str, Any]],
        *,
        platform_configs: Optional[Dict[str, Dict[str, Any]]] = None,
        config_path: Optional[str] = None,
        collection_name: str = NEW_HARVESTED_COLLECTION_NAME,
        start_now_ts: Optional[float] = None,
    ) -> None:
        self.plan = plan
        self.platform_configs = platform_configs
        self.config_path = config_path
        self.collection_name = collection_name
        init_ts = time.monotonic() if start_now_ts is None else float(start_now_ts)
        self.state: Dict[str, Dict[str, Any]] = {
            src: {
                "last_run_ts": None,
                "last_status": "pending",
                "last_harvested": 0,
                "consecutive_failures": 0,
                "last_delay_seconds": cfg["interval_seconds"],
                "next_due_ts": init_ts,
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
        for src in due:
            plat_sum = (report.get("platform_stats") or {}).get(src) or {"status": "error"}
            base_iv = self.plan[src]["interval_seconds"]
            self.state[src] = compute_next_due_state(
                prev_state=self.state.get(src),
                plat_summary=plat_sum,
                base_interval=base_iv,
                now_ts=done_ts,
            )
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
                "last_harvested": st.get("last_harvested", 0),
                "consecutive_failures": st.get("consecutive_failures", 0),
                "next_due_in_seconds": rem,
            }
        return {
            "updated_at": datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S"),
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
    max_rounds: int = 0,
    stop_event: Optional[threading.Event] = None,
    enforce_min_interval: bool = True,
) -> None:
    """统一多源分频自适应守护循环：支持任意来源搭配、每源独立间隔与故障隔离退避自愈。"""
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
    logger.info(table_str)
    print(table_str)

    scheduler = FlexibleHarvestScheduler(plan, config_path=config_path)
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
                print_report=True,
            )
            if rep is not None:
                save_json(status_path, scheduler.export_runtime_status())
                round_no += 1
        except Exception as e:
            logger.error(f"❌ [统一调度器] 第 #{round_no} 轮外层异常: {e}", exc_info=True)
            round_no += 1

        if max_rounds > 0 and (round_no - 1) >= max_rounds:
            break

        wait_s = scheduler.seconds_until_next_due()
        next_at = (datetime.now(TZ_CN) + timedelta(seconds=wait_s)).strftime("%H:%M:%S")
        due_preview = ", ".join(
            f"{s}:{scheduler.export_runtime_status()['sources'][s]['next_due_in_seconds']}s"
            for s in list(plan.keys())[:6]
        )
        logger.info(f"💤 [统一调度器] 下次到期倒计时 {int(wait_s)}s (约 {next_at}) | {due_preview}")
        if stop_event:
            if stop_event.wait(timeout=wait_s):
                break
        else:
            time.sleep(wait_s)


def run_harvest_daemon(
    interval_seconds: Optional[int] = None,
    *,
    group: Optional[str] = None,
    sources: Optional[Sequence[str]] = None,
    config_path: Optional[str] = None,
    download_media: bool = True,
) -> None:
    """兼容入口：委托统一分频调度器运行（传 `interval_seconds` 时按统一周期，否则按各源最佳周期）。"""
    run_flexible_daemon(
        group=group,
        sources=sources,
        config_path=config_path,
        uniform_interval=interval_seconds,
        download_media=download_media,
    )


def run_news_dual_cadence_daemon(
    fast_interval: int = 180,
    broad_interval: int = 900,
    config_path: Optional[str] = None,
    download_media: bool = True,
) -> None:
    """兼容入口：将快讯层与广谱层频率映射至统一分频调度器执行。"""
    overrides = {s: fast_interval for s in FAST_NEWS_SOURCES}
    overrides.update({s: broad_interval for s in BROAD_NEWS_SOURCES})
    run_flexible_daemon(
        group="news",
        config_path=config_path,
        schedule_overrides=overrides,
        download_media=download_media,
    )


def main(argv: Optional[Sequence[str]] = None) -> None:
    """统一命令行与 IDE 入口：支持全源分频监控、自由搭配组合与限流参数预览。"""
    if argv is None and len(sys.argv) <= 1:
        default_group = GLOBAL_SCHEDULE_CONFIG.get("daemon_default_group", "all")
        if GLOBAL_SCHEDULE_CONFIG.get("continuous_loop", True):
            run_flexible_daemon(group=default_group)
        else:
            run_harvest_once(group=default_group, round_no=1, print_report=True)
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
        if args.group in ("news", "fast_news", "broad_news"):
            g_cfg["snapshot_filename"] = "latest_news_harvest_snapshot.json"
        run_harvest_once(
            sources=src_list,
            group=args.group,
            config_path=cfg_path,
            global_config=g_cfg,
            print_report=True,
        )


if __name__ == "__main__":
    main()
