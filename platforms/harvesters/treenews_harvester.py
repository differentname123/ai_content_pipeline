# -*- coding: utf-8 -*-
"""
TreeNews (Tree of Alpha) 加密与金融秒级快讯 API 适配器 (TreeNewsHarvester)

设计说明：
- 100% 免登录调用公开 JSON API (`https://news.treeofalpha.com/api/news`)；
- 完整提取新闻标题、正文、原始来源 (`Twitter` / `Blogs` / `Binance` 等)、关联币种建议 (`suggestions`)、
  重要度标记与附带图片，并支持按需抓取外链正文。
"""
import logging
import re
import time
from typing import Any, Dict, List, Optional

import requests

from common.common_utils import (
    PLATFORM_TREENEWS,
    clean_post_text,
    safe_int,
)
from platforms.external_link_extractor import (
    enrich_posts_with_external_articles,
    is_enrichable_link_url,
)
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.news_source_config import get_adapter_source_config

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 15
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)
TREENEWS_API_URL = "https://news.treeofalpha.com/api/news"


class TreeNewsHarvester(BasePlatformHarvester):
    """TreeNews 公开快讯 API 适配器（100% 免登录、秒级加密/金融快讯）。"""

    SOURCE_NAME = PLATFORM_TREENEWS

    def __init__(self, proxies: Optional[Dict[str, str]] = None):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})

    def _convert_item(self, raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        nid = str(raw.get("_id") or "").strip()
        title = clean_post_text(str(raw.get("title") or ""))
        body = clean_post_text(str(raw.get("body") or ""))
        if not nid or (not title and not body):
            return None

        raw_ts = safe_int(raw.get("time"), int(time.time() * 1000))
        pub_ts = raw_ts // 1000 if raw_ts > 1_000_000_000_000 else raw_ts

        src_name = str(raw.get("source") or "TreeNews").strip()
        url = str(raw.get("url") or "").strip()
        full_text = f"{title}\n{body}".strip() if (title and body and title not in body) else (body or title)

        imgs: List[str] = []
        img = str(raw.get("image") or "").strip()
        if img.startswith(("http://", "https://")) and img not in imgs:
            imgs.append(img)

        coins: List[str] = []
        for s in raw.get("suggestions") or []:
            if isinstance(s, dict):
                c = str(s.get("coin") or "").strip().upper()
                if c and c not in coins:
                    coins.append(c)

        item = self.create_empty_post(card_type="BUZZ_LONG" if len(full_text) > 400 else "BUZZ_SHORT")
        item["post_id"] = f"tn_{nid}"
        item["publish_time"] = pub_ts
        item["author_id"] = src_name.lower()
        item["author"].update({
            "username": src_name,
            "author_name": src_name,
            "is_verified": True,
        })
        item["content"].update({
            "title": title or (full_text[:100] if full_text else None),
            "text_content": full_text,
            "hashtags": ["Crypto", "TreeNews", src_name],
            "mentioned_coins": coins,
        })
        item["media"].update({
            "images": imgs,
            "cover_image": imgs[0] if imgs else None,
        })
        item["metadata"].update({
            "url": url or "https://news.treeofalpha.com/",
            "lang": "en",
        })
        x_status_url = url if re.search(r"https?://(?:www\.)?(?:x\.com|twitter\.com)/[A-Za-z0-9_]+/status/\d{15,22}", url, re.I) else None
        item["metadata"]["platform_extra"].update({
            "sub_source_id": src_name.lower(),
            "sub_source_name": src_name,
            "category": "crypto",
            "external_url": url if is_enrichable_link_url(url) else None,
            "x_status_url": x_status_url,
            "treenews_source": src_name,
            "importance": raw.get("importance"),
            "kind": raw.get("kind"),
        })
        return item

    def fetch_hot_or_recommended(
        self,
        count: int = 30,
        use_proxy: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        req_proxies = self.proxies if use_proxy else {}
        try:
            resp = self.session.get(
                TREENEWS_API_URL,
                params={"limit": min(max(1, count), 200)},
                proxies=req_proxies,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code != 200:
                self.record_health_issue(
                    code=f"HTTP_{resp.status_code}",
                    message=f"TreeNews API 返回 HTTP {resp.status_code}",
                    level="warning",
                    channel="treenews_api",
                )
                return []
            rows = resp.json()
        except Exception as e:
            self.record_health_issue(
                code="REQUEST_ERROR",
                message=f"TreeNews API 请求异常: {e}",
                level="warning",
                channel="treenews_api",
            )
            return []

        posts: List[Dict[str, Any]] = []
        for raw in rows or []:
            if isinstance(raw, dict):
                item = self._convert_item(raw)
                if item and self.is_valuable_post(item):
                    posts.append(item)
        return posts[:count]

    def search_or_topic_posts(
        self,
        query: str,
        count: int = 20,
        fetch_external_links: bool = True,
        download_media: bool = True,
        reset_health: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        if reset_health:
            self.reset_health_state()
        terms = [t.strip().lower() for t in str(query or "").replace("|", ",").split(",") if t.strip()]
        if not terms:
            return []
        cfg = get_adapter_source_config("treenews")
        posts = self.fetch_hot_or_recommended(count=150, use_proxy=bool(cfg.get("use_proxy", True)))
        matched = [
            p for p in posts
            if any(term in str((p.get("content") or {}).get("text_content") or "").lower() for term in terms)
        ][:count]
        if fetch_external_links and matched:
            enrich_posts_with_external_articles(matched, proxies=self.proxies)
        return self.normalize_batch(matched, download_media=download_media)

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("treenews", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        limit = safe_int(cfg.get("limit"), 30)
        use_proxy = bool(cfg.get("use_proxy", True))
        fetch_ext = bool(cfg.get("fetch_external_links", True))
        download_media = bool(cfg.get("download_media", True))

        posts = self.fetch_hot_or_recommended(count=limit, use_proxy=use_proxy)
        self.last_channel_stats = {"treenews_api": len(posts)}
        posts = self.apply_existing_post_cache(posts, cfg)
        if fetch_ext and posts:
            short_targets = [
                p for p in posts
                if len(str((p.get("content") or {}).get("text_content") or "")) < 400
                or ((p.get("metadata") or {}).get("platform_extra") or {}).get("x_status_url")
                or "coindesk.com" in str(((p.get("metadata") or {}).get("platform_extra") or {}).get("external_url") or "").lower()
            ]
            if short_targets:
                ext_cnt = enrich_posts_with_external_articles(short_targets, proxies=self.proxies)
                if ext_cnt > 0:
                    self.last_channel_stats["外链正文富化"] = ext_cnt

        final_posts = self.normalize_batch(posts, download_media=download_media)
        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=download_media,
            max_fresh_age_hours=168,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
