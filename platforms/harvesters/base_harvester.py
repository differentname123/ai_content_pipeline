# -*- coding: utf-8 -*-
"""
多平台高价值内容拉取架构 —— 抽象基类与统一契约 (BasePlatformHarvester)

设计哲学：
1. 极简可靠：不引入复杂脆弱的框架，所有平台适配器只继承一个基类 `BasePlatformHarvester`。
2. 职责内聚：每个平台适配器内部负责「拉取本平台数据 + 抹平本平台字段差异」，对外统一输出标准帖子结构。
3. 四大通用原语：任何社区/内容平台（X、Reddit、HackerNews、币安、OKX、知乎、小红书）在业务上最常用的无非是 4 个动作：
   - `fetch_hot_or_recommended`: 拉取平台首页推荐流 / 热榜爆款流
   - `fetch_user_posts`:         拉取指定大 V / 博主的最新发帖
   - `search_or_topic_posts`:    按关键词、话题标签、垂直板块或币种搜索帖子
   - `fetch_post_comments`:      拉取单条爆款帖底下的前排高赞神评（用于借梗与反转提炼）
4. 质量优先：内置通用价值门槛过滤 (`filter_high_value_posts`)，剔除无意义水帖，绝不为了拉取而拉取垃圾数据。
"""
import logging
import re
import time
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from common.common_utils import (
    clean_post_text,
    create_standard_post_schema,
    get_requests_proxies,
    normalize_and_enrich_post_schema,
    normalize_and_enrich_posts_batch,
    normalize_comment_item,
    safe_int,
)

logger = logging.getLogger(__name__)

# 全新独立的 MongoDB 集合名称，与历史 `social_media_posts` 完全物理隔离，互不产生交集
NEW_HARVESTED_COLLECTION_NAME = "harvested_social_posts"

_RE_INLINE_MEDIA_MARK = re.compile(r"\[(?:插图|长文封面|视频封面|视频)\s*:[^\]]*\]")

DEFAULT_SOURCE_CATEGORIES: Dict[str, str] = {
    "telegram": "breaking",
    "wallstreetcn": "finance",
    "treenews": "crypto",
    "rss": "global",
    "newsnow": "social",
    "polymarket": "prediction",
    "x": "social",
    "reddit": "social",
    "hackernews": "tech",
    "binance": "crypto",
    "okx": "crypto",
    "xiaohongshu": "social",
}

DEFAULT_SUB_SOURCE_NAMES: Dict[str, str] = {
    "hackernews": "HackerNews",
    "binance": "币安广场",
    "okx": "OKX Orbit",
    "polymarket": "Polymarket 预测盘口",
    "x": "X (Twitter)",
    "xiaohongshu": "小红书",
}


def _first_non_empty(*vals: Any) -> str:
    for v in vals:
        s = str(v or "").strip()
        if s:
            return s
    return ""


def resolve_post_sub_source(post: Dict[str, Any]) -> Tuple[str, str, str]:
    """
    统一从新旧 Schema 帖子中解析 `(sub_source_id, sub_source_name, category)`（SSOT）。
    同时供全量 11 个采集适配器入库归一化与数据浏览台筛选聚合复用。
    """
    source = str((post or {}).get("source") or "").strip().lower()
    meta = (post or {}).get("metadata") or {}
    pextra = meta.get("platform_extra") or {}

    wscn_fallback = ""
    if source == "wallstreetcn":
        gname = str(pextra.get("global_channel_name") or "").strip()
        channels = pextra.get("channels") or []
        if gname and gname != "7x24快讯":
            wscn_fallback = gname
        elif isinstance(channels, list) and channels:
            wscn_fallback = str(channels[0]).strip()
        elif gname:
            wscn_fallback = "global-channel"

    sub_id = _first_non_empty(
        pextra.get("sub_source_id"),
        pextra.get("feed_id"),
        pextra.get("channel_handle"),
        pextra.get("subreddit"),
        meta.get("subreddit"),
        wscn_fallback,
        pextra.get("treenews_source"),
        pextra.get("category") if source == "x" else "",
        source,
    )
    sub_name = _first_non_empty(
        pextra.get("sub_source_name"),
        pextra.get("feed_name"),
        pextra.get("channel_name"),
        pextra.get("subreddit"),
        meta.get("subreddit"),
        pextra.get("global_channel_name"),
        pextra.get("treenews_source"),
        DEFAULT_SUB_SOURCE_NAMES.get(sub_id, ""),
        sub_id,
    )
    default_cat = DEFAULT_SOURCE_CATEGORIES.get(source, "general")
    category = _first_non_empty(pextra.get("category"), default_cat)
    return sub_id, sub_name, category


def ensure_sub_source_extra(post: Dict[str, Any]) -> Dict[str, Any]:
    """在 `metadata.platform_extra` 中补全标准化的 `sub_source_id` / `sub_source_name` / `category`。"""
    if not isinstance(post, dict):
        return post
    sub_id, sub_name, category = resolve_post_sub_source(post)
    meta = post.setdefault("metadata", {})
    if isinstance(meta, dict):
        pextra = meta.setdefault("platform_extra", {})
        if isinstance(pextra, dict):
            pextra.setdefault("sub_source_id", sub_id)
            pextra.setdefault("sub_source_name", sub_name)
            pextra.setdefault("category", category)
    return post


class BasePlatformHarvester(ABC):
    """
    所有平台拉取适配器的统一基类。
    内置「采集通道健康度追踪 + 返回数据完整性与新鲜度体检」，杜绝平台接口失效或登录掉线时静默伪装正常。
    """

    SOURCE_NAME: str = "unknown"

    def __init__(self, proxies: Optional[Dict[str, str]] = None):
        self.proxies = proxies if proxies is not None else (get_requests_proxies() or {})
        self.health_issues: List[Dict[str, Any]] = []
        self.last_channel_stats: Dict[str, int] = {}
        self.last_search_note: str = ""
        self.last_quality_report: Dict[str, Any] = {}
        self.last_skipped_fresh_count: int = 0

    # ==========================================================================
    # 平台异常感知与健康度追踪（严禁子通道失败静默吞没）
    # ==========================================================================
    def reset_health_state(self) -> None:
        """每次执行新一轮 `harvest` 或 `search_or_topic_posts` 前清空单轮异常记录（保留初始化期鉴权告警）。"""
        self.health_issues = [x for x in self.health_issues if x.get("persistent")]
        self.last_quality_report = {}
        self.last_skipped_fresh_count = 0

    def record_health_issue(
        self,
        code: str,
        message: str,
        level: str = "warning",
        channel: str = "",
        persistent: bool = False,
    ) -> None:
        """
        记录平台采集过程中的真实异常（登录失效、HTTP 401/403/429、接口改版解析 0 条、主通道降级等）。
        level: "critical"（严重故障/不可用） | "warning"（部分子通道异常或触发降级） | "info"（平台属性客观说明）
        """
        key = f"{level}:{code}:{channel}:{message}"
        for existing in self.health_issues:
            if existing.get("_dedup_key") == key:
                return
        issue = {
            "platform": self.SOURCE_NAME,
            "level": level,
            "code": code,
            "channel": channel or self.SOURCE_NAME,
            "message": message,
            "persistent": persistent,
            "ts": int(time.time()),
            "_dedup_key": key,
        }
        self.health_issues.append(issue)
        if level == "critical":
            logger.error(f"🚨 [{self.SOURCE_NAME}健康告警/{code}] ({channel or '主通道'}) {message}")
        elif level == "warning":
            logger.warning(f"⚠️ [{self.SOURCE_NAME}健康预警/{code}] ({channel or '子通道'}) {message}")

    def audit_posts_quality(
        self,
        posts: List[Dict[str, Any]],
        scene: str = "harvest",
        expect_comments: bool = True,
        expect_media_download: bool = False,
        max_fresh_age_hours: int = 168,
    ) -> Dict[str, Any]:
        """
        对拉取并归一化后的帖子批次做确定性数据质量自检，防止残缺帖、陈旧缓存帖、评论接口失灵或图片下载全挂悄悄流入下游。
        """
        now_ts = int(time.time())
        total = len(posts)
        valid_posts: List[Dict[str, Any]] = []
        corrupt_dropped = 0
        empty_text_no_media = 0
        very_short_text_no_media = 0
        stale_posts = 0
        invalid_ts_posts = 0
        expected_cmt_posts = 0
        actual_cmt_posts = 0
        remote_img_total = 0
        local_img_total = 0

        stale_cutoff = now_ts - max(24, max_fresh_age_hours) * 3600

        for p in posts or []:
            if not isinstance(p, dict) or not str(p.get("post_id") or "").strip():
                corrupt_dropped += 1
                continue

            cnt = p.get("content") or {}
            media = p.get("media") or {}
            eng = p.get("engagement") or {}

            raw_txt = str(cnt.get("text_content") or "").strip()
            pure_txt = _RE_INLINE_MEDIA_MARK.sub("", raw_txt).strip()
            title_txt = str(cnt.get("title") or "").strip()
            imgs = [u for u in (media.get("images") or []) if u]
            lmap = media.get("local_mapping") or {}
            has_any_media = bool(imgs or media.get("cover_image") or media.get("video_url"))

            # 【保留过滤原因说明】残缺空壳帖剔除：
            # 若单条帖子既无任何正文/标题，又无任何图片或视频链接，属于平台接口字段残缺或已被作者/管理员清空的死帖；
            # 继续保留会白白浪费后续评论拉取、外链解析与下游大模型 Token，故在此直接剔除。
            if not pure_txt and not title_txt and not has_any_media:
                empty_text_no_media += 1
                corrupt_dropped += 1
                continue

            if len(pure_txt) + len(title_txt) < 6 and not has_any_media:
                very_short_text_no_media += 1

            pub_ts = safe_int(p.get("publish_time"), 0)
            if pub_ts <= 946684800 or pub_ts > now_ts + 86400:
                invalid_ts_posts += 1
            elif pub_ts < stale_cutoff:
                stale_posts += 1

            if safe_int(eng.get("comment_count"), 0) >= 5:
                expected_cmt_posts += 1
                if p.get("comments"):
                    actual_cmt_posts += 1

            remote_img_total += len(imgs)
            local_img_total += sum(1 for u in imgs if u in lmap)
            valid_posts.append(p)

        if corrupt_dropped > 0:
            self.record_health_issue(
                code="CORRUPT_POSTS_DROPPED",
                message=f"[{scene}] 拦截剔除了 {corrupt_dropped}/{total} 条无正文且无媒体的残缺空壳帖（疑似平台字段解析退化）",
                level="critical" if corrupt_dropped >= max(2, total // 2) else "warning",
                channel=scene,
            )

        kept = len(valid_posts)
        if kept >= 4 and invalid_ts_posts > 0:
            self.record_health_issue(
                code="INVALID_PUBLISH_TIME",
                message=f"[{scene}] 有 {invalid_ts_posts}/{kept} 条帖子时间戳异常，请检查时间字段解析",
                level="warning",
                channel=scene,
            )

        if kept >= 5 and stale_posts >= max(4, int(kept * 0.6)):
            self.record_health_issue(
                code="STALE_FEED_DETECTED",
                message=(
                    f"[{scene}] 高达 {stale_posts}/{kept} 条帖子早于 {max_fresh_age_hours}h 前！"
                    f"疑似退化到免登历史缓存流或置顶旧帖，请检查登录态或排序参数"
                ),
                level="warning",
                channel=scene,
            )

        if expect_comments and expected_cmt_posts >= 3 and actual_cmt_posts == 0:
            self.record_health_issue(
                code="COMMENTS_FETCH_BROKEN",
                message=(
                    f"[{scene}] 发现 {expected_cmt_posts} 条热帖显示有 5+ 评论，但实际拉回评论数为 0！"
                    f"疑似本平台评论接口失效或鉴权受限"
                ),
                level="warning",
                channel=f"{scene}:comments",
            )

        if expect_media_download and remote_img_total >= 3:
            if local_img_total == 0:
                self.record_health_issue(
                    code="MEDIA_DOWNLOAD_ALL_FAILED",
                    message=f"[{scene}] 发现 {remote_img_total} 张远程图片但本地下载成功 0 张！图片 CDN 或代理异常",
                    level="critical",
                    channel=f"{scene}:media",
                )
            elif local_img_total < remote_img_total * 0.5:
                self.record_health_issue(
                    code="MEDIA_DOWNLOAD_PARTIAL_FAIL",
                    message=f"[{scene}] 图片下载成功率偏低 ({local_img_total}/{remote_img_total} 张)，部分配图无法供下游多模态使用",
                    level="warning",
                    channel=f"{scene}:media",
                )

        critical_cnt = sum(1 for x in self.health_issues if x.get("level") == "critical")
        warning_cnt = sum(1 for x in self.health_issues if x.get("level") == "warning")
        health_status = "critical" if critical_cnt > 0 else ("degraded" if warning_cnt > 0 else "healthy")

        report = {
            "platform": self.SOURCE_NAME,
            "scene": scene,
            "health_status": health_status,
            "raw_count": total,
            "valid_count": kept,
            "corrupt_dropped": corrupt_dropped,
            "stale_posts": stale_posts,
            "invalid_ts_posts": invalid_ts_posts,
            "expected_cmt_posts": expected_cmt_posts,
            "actual_cmt_posts": actual_cmt_posts,
            "remote_images": remote_img_total,
            "local_images": local_img_total,
            "issues": [
                {k: v for k, v in item.items() if k != "_dedup_key"}
                for item in self.health_issues
            ],
        }
        self.last_quality_report = report
        return report

    def get_health_summary(self) -> Dict[str, Any]:
        """获取当前采集器实例最新的健康状态与告警列表。"""
        critical_cnt = sum(1 for x in self.health_issues if x.get("level") == "critical")
        warning_cnt = sum(1 for x in self.health_issues if x.get("level") == "warning")
        status = "critical" if critical_cnt > 0 else ("degraded" if warning_cnt > 0 else "healthy")
        return {
            "platform": self.SOURCE_NAME,
            "health_status": status,
            "critical_count": critical_cnt,
            "warning_count": warning_cnt,
            "search_note": self.last_search_note,
            "issues": [
                {k: v for k, v in item.items() if k != "_dedup_key"}
                for item in self.health_issues
            ],
            "quality_report": self.last_quality_report,
        }

    # ==========================================================================
    # 四大通用采集原语（各平台按自身能力实现，不支持的原语可安全返回空列表）
    # ==========================================================================
    @abstractmethod
    def fetch_hot_or_recommended(self, count: int = 20, **kwargs) -> List[Dict[str, Any]]:
        """原语 1：拉取平台热榜 / 首页算法推荐流"""
        raise NotImplementedError

    def fetch_user_posts(self, user_id: str, count: int = 15, **kwargs) -> List[Dict[str, Any]]:
        """原语 2：拉取指定博主 / 大 V 主页的最新帖子"""
        logger.debug(f"[{self.SOURCE_NAME}] 当前适配器未启用 fetch_user_posts (user_id={user_id})")
        return []

    def search_or_topic_posts(self, query: str, count: int = 20, **kwargs) -> List[Dict[str, Any]]:
        """原语 3：按关键词、话题标签、垂直板块或标的搜索高价值帖子"""
        logger.debug(f"[{self.SOURCE_NAME}] 当前适配器未启用 search_or_topic_posts (query={query})")
        return []

    def fetch_post_comments(self, post_id: str, max_comments: int = 10, **kwargs) -> List[Dict[str, Any]]:
        """原语 4：拉取指定帖子底下的前排高赞评论（神评树）"""
        logger.debug(f"[{self.SOURCE_NAME}] 当前适配器未启用 fetch_post_comments (post_id={post_id})")
        return []

    def attach_comments_concurrent(
        self,
        posts: List[Dict[str, Any]],
        top_n_comments: int = 12,
        max_comments_per_post: int = 10,
        max_workers: int = 4,
    ) -> int:
        """为高互动热帖并发补齐前排评论（跳过 0 评论帖，失败静默容错不影响主流程）。"""
        if top_n_comments <= 0 or not posts:
            return 0
        # 【保留过滤原因说明】已知 0 评论或已有评论帖短路跳过，避免对无评论帖发起无效评论请求拖慢周期。
        candidates = [
            p for p in posts
            if isinstance(p, dict)
            and p.get("post_id")
            and not (p.get("comments") or [])
            and safe_int((p.get("engagement") or {}).get("comment_count"), 0) > 0
        ]
        if not candidates:
            return 0
        candidates.sort(
            key=lambda p: (
                safe_int((p.get("engagement") or {}).get("comment_count"), 0) * 3
                + safe_int((p.get("engagement") or {}).get("like_count"), 0)
            ),
            reverse=True,
        )
        targets = candidates[:top_n_comments]
        attached_posts = 0
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(targets)))) as pool:
            fut_map = {
                pool.submit(self.fetch_post_comments, str(p["post_id"]), max_comments=max_comments_per_post): p
                for p in targets
            }
            for fut in as_completed(fut_map):
                post = fut_map[fut]
                try:
                    cmts = fut.result() or []
                except Exception as e:
                    logger.debug(f"[{self.SOURCE_NAME}] 并发补评异常 ({post.get('post_id')}): {e}")
                    cmts = []
                if cmts:
                    post["comments"] = cmts
                    attached_posts += 1
        if len(targets) >= 3 and attached_posts == 0:
            self.record_health_issue(
                code="COMMENTS_FETCH_BROKEN",
                message=f"并发补评尝试 {len(targets)} 条有评热帖但实际拉回 0 帖有效评论，疑似评论接口或清洗链路异常",
                level="warning",
                channel="comments",
            )
        return attached_posts

    @staticmethod
    def _datetime_to_unix_ts(val: Any) -> int:
        if val is None:
            return 0
        if isinstance(val, (int, float)):
            return int(val)
        if isinstance(val, datetime):
            dt = val if val.tzinfo is not None else val.replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        return 0

    def apply_existing_post_cache(
        self,
        posts: List[Dict[str, Any]],
        config: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        在二次深挖（抓外链、抓评论、下图片）前批量比对 MongoDB 库内现状，避免重复做无用功：
        - 距上次入库刷新未满 `re_poll_refresh_seconds`（默认 1800s）的老帖：本轮直接短路跳过，不重抓外链/评论也不写冗余快照；
        - 已超刷新窗口的老帖：保留入队列以刷新最新流量指标与增速，同时直接复用库内已有外链全文/死链冷却标记/本地图片映射（0 网络重爬）。
        """
        self.last_skipped_fresh_count = 0
        lookup_fn = (config or {}).get("_existing_lookup")
        if not callable(lookup_fn) or not posts:
            return posts

        post_ids = [str(p.get("post_id") or "").strip() for p in posts if isinstance(p, dict) and p.get("post_id")]
        if not post_ids:
            return posts

        try:
            existing_map = lookup_fn(self.SOURCE_NAME, post_ids) or {}
        except Exception as e:
            logger.debug(f"[{self.SOURCE_NAME}] 预检库内缓存异常，回退全量流程: {e}")
            return posts

        if not existing_map:
            return posts

        re_poll_sec = safe_int((config or {}).get("re_poll_refresh_seconds"), 1800)
        failed_retry_sec = safe_int((config or {}).get("failed_link_retry_seconds"), 86400)
        now_ts = int(time.time())

        active: List[Dict[str, Any]] = []
        skipped_fresh = 0
        for p in posts:
            if not isinstance(p, dict):
                continue
            pid = str(p.get("post_id") or "").strip()
            old_doc = existing_map.get(pid) if pid else None
            if not isinstance(old_doc, dict):
                active.append(p)
                continue

            last_upd_ts = self._datetime_to_unix_ts(old_doc.get("db_update_time"))
            age_s = (now_ts - last_upd_ts) if last_upd_ts > 0 else 10**9

            # 【保留过滤原因说明】老帖流量快照冷却短路：
            # 同一帖子距上次入库更新不足 re_poll_refresh_seconds（默认30分钟）时，免去重复抓外链、重复拉评论与冗余数据库写入；
            # 超过该时间窗口后会自动重新放行以刷新 likes_per_hour / views_per_hour 热度走势。
            if re_poll_sec > 0 and age_s < re_poll_sec:
                skipped_fresh += 1
                continue

            old_text = str((old_doc.get("content") or {}).get("text_content") or "")
            old_extra = ((old_doc.get("metadata") or {}).get("platform_extra")) or {}
            already_enriched = ("【原帖关联外链全文" in old_text) or bool(old_extra.get("external_link_enriched"))
            checked_at = safe_int(old_extra.get("external_link_checked_at"), 0)
            dead_link_cooling = (
                (not already_enriched)
                and (old_extra.get("external_link_status") == "failed_or_empty")
                and (failed_retry_sec > 0)
                and (checked_at > 0)
                and ((now_ts - checked_at) < failed_retry_sec)
            )

            meta = p.setdefault("metadata", {})
            extra = meta.setdefault("platform_extra", {})
            if already_enriched:
                cnt = p.setdefault("content", {})
                cur_txt = str(cnt.get("text_content") or "")
                if "【原帖关联外链全文" not in cur_txt and old_text:
                    cnt["text_content"] = old_text
                meta["external_link_enriched"] = True
                if isinstance(extra, dict):
                    extra["external_link_enriched"] = True
                old_media = old_doc.get("media") or {}
                cur_media = p.setdefault("media", {})
                cur_imgs = list(cur_media.get("images") or [])
                for u in (old_media.get("images") or []):
                    if u and u not in cur_imgs:
                        cur_imgs.append(u)
                if cur_imgs:
                    cur_media["images"] = cur_imgs
                if not cur_media.get("cover_image") and old_media.get("cover_image"):
                    cur_media["cover_image"] = old_media.get("cover_image")
            elif dead_link_cooling and isinstance(extra, dict):
                extra["external_link_skip_retry"] = True
                extra["external_link_checked_at"] = checked_at
                extra["external_link_status"] = "failed_or_empty"

            old_mapping = (old_doc.get("media") or {}).get("local_mapping") or {}
            if old_mapping:
                cur_media = p.setdefault("media", {})
                cur_map = cur_media.setdefault("local_mapping", {})
                for k_u, v_p in old_mapping.items():
                    cur_map.setdefault(k_u, v_p)

            # 【保留过滤原因说明】复用库内已抓齐的热评缓存，把本轮有限的补评配额留给库内 comments 仍为空的新/高评论帖；
            # 若原缓存不足 5 条且评论数显著飙升（+5 以上），允许重新放行补刷一次。
            old_comments = old_doc.get("comments") or []
            if not (p.get("comments") or []) and old_comments:
                cur_cc = safe_int((p.get("engagement") or {}).get("comment_count"), 0)
                if len(old_comments) >= 5 or cur_cc < len(old_comments) + 5:
                    p["comments"] = list(old_comments)

            active.append(p)

        self.last_skipped_fresh_count = skipped_fresh
        if skipped_fresh > 0:
            self.last_channel_stats["库内鲜活跳过"] = skipped_fresh
        return active

    # ==========================================================================
    # 本平台差异抹平与价值过滤通用工具
    # ==========================================================================
    def create_empty_post(self, card_type: str = "BUZZ_SHORT") -> Dict[str, Any]:
        """创建带有当前平台 `source` 标识的标准空白帖子骨架"""
        return create_standard_post_schema(source=self.SOURCE_NAME, card_type=card_type)

    def normalize_post(self, post: Dict[str, Any], download_media: bool = False) -> Dict[str, Any]:
        """将单条帖子抹平平台差异（统一时间戳、内嵌 `[插图: url]`、统一 `comments`、对齐互动量纲与子源标记）"""
        post["source"] = self.SOURCE_NAME
        normalized = normalize_and_enrich_post_schema(
            post,
            download_media=download_media,
            proxies=self.proxies,
        )
        return ensure_sub_source_extra(normalized)

    def normalize_batch(self, posts: List[Dict[str, Any]], download_media: bool = True) -> List[Dict[str, Any]]:
        """批量并发抹平差异、统一子源标记并下载配图至本地 `media_downloads/`"""
        for p in posts:
            if isinstance(p, dict):
                p["source"] = self.SOURCE_NAME
        normalized_list = normalize_and_enrich_posts_batch(
            posts,
            download_media=download_media,
            proxies=self.proxies,
        )
        for item in normalized_list:
            ensure_sub_source_extra(item)
        return normalized_list

    def normalize_comments(self, raw_comments: List[Any], parent_post_id: str = "", default_ts: int = 0) -> List[Dict[str, Any]]:
        """将本平台原始评论列表统一转化为标准评论结构（含 `content`, `likes`, `author_name`）"""
        out = []
        seen = set()
        for c in raw_comments or []:
            nc = normalize_comment_item(c, parent_post_id=parent_post_id, default_ts=default_ts)
            if not nc:
                continue
            key = nc["reply_id"] or nc["content"][:80]
            if key in seen:
                continue
            seen.add(key)
            out.append(nc)
        return out

    def is_valuable_post(self, post: Dict[str, Any], config: Optional[Dict[str, Any]] = None) -> bool:
        """
        基础数据有效性校验（仅剔除无内容残缺空壳帖）：
        【保留过滤原因说明】
        - 本函数不做任何发布时间、点赞量或字数长短的主观过滤（时间与选题筛选统一交由下游流水线处理）；
        - 仅剔除缺少 `post_id` 或「既无标题/正文、又无任何图片/视频」的损坏空壳死帖，避免空数据浪费采集富化耗时与下游算力。
        """
        if not isinstance(post, dict) or not str(post.get("post_id") or "").strip():
            return False

        content_obj = post.get("content") or {}
        media_obj = post.get("media") or {}
        raw_txt = _RE_INLINE_MEDIA_MARK.sub("", str(content_obj.get("text_content") or "")).strip()
        title_txt = str(content_obj.get("title") or "").strip()
        has_text = bool(raw_txt or title_txt)
        has_media = bool(media_obj.get("images") or media_obj.get("inline_images") or media_obj.get("cover_image") or media_obj.get("video_url"))
        return has_text or has_media

    # ==========================================================================
    # 标准调度入口：供上层定时任务统一调用
    # ==========================================================================
    @abstractmethod
    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        按平台配置执行完整的一轮高价值采集（拉取 -> 质量过滤 -> 补充神评 -> 差异抹平与配图下载），
        返回可直接入库的标准格式帖子列表。
        """
        raise NotImplementedError
