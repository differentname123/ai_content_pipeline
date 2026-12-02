# -*- coding: utf-8 -*-
"""
华尔街见闻 7×24 快讯与全文 JSON 适配器 (WallstreetCNHarvester)

设计说明：
- 100% 免登录直连官方公开接口 (`api-one-wscn.awtmt.com`)；
- 全量拉取 `score=1/2/3` 全部快讯（绝不在拉取层丢弃 `score=1`，实证其首报速度更快且包含独家人物细节），
  并将 `score` / `channels` / `symbols` / `tags` 如实记录在 `metadata.platform_extra`；
- 对关联长文 (`article.id`) 自动调用官方文章 JSON 接口补全完整正文与高清封面图；
- 提供共享函数 `fetch_wallstreetcn_article_json()` 供 `NewsNowHarvester` 复用，避免重复实现。
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
import html
from html.parser import HTMLParser
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import requests

from common.common_utils import (
    PLATFORM_WALLSTREETCN,
    clean_post_text,
    normalize_and_enrich_posts_batch,
    safe_int,
)
from platforms.external_link_extractor import EXTERNAL_TEXT_MARKER
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.news_source_config import get_adapter_source_config

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 15
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)

WSCN_LIVES_URL = "https://api-one-wscn.awtmt.com/apiv1/content/lives"
WSCN_SEARCH_URL = "https://api-one-wscn.awtmt.com/apiv1/search/live"
WSCN_ARTICLE_URL = "https://api-one-wscn.awtmt.com/apiv1/content/articles/{article_id}?extract=0"


class _WscnHtmlStripper(HTMLParser):
    """将华尔街见闻 HTML 正文还原为带自然段换行的干净纯文本。"""

    def __init__(self) -> None:
        super().__init__()
        self.parts: List[str] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        if tag.lower() in ("p", "br", "div", "li", "h1", "h2", "h3", "h4", "blockquote"):
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if data:
            self.parts.append(data)


def strip_wscn_html(raw_html: str) -> str:
    if not raw_html:
        return ""
    stripper = _WscnHtmlStripper()
    try:
        stripper.feed(html.unescape(str(raw_html)))
        stripper.close()
    except Exception:
        return clean_post_text(re.sub(r"<[^>]+>", " ", str(raw_html)))
    return clean_post_text("".join(stripper.parts))


def _extract_wscn_image_urls(raw_obj: Any) -> List[str]:
    """兼容华尔街见闻 `images` / `cover_images` / `image` 多形态字段提取 HTTPS 图片链接。"""
    urls: List[str] = []
    if not raw_obj:
        return urls
    candidates = raw_obj if isinstance(raw_obj, list) else [raw_obj]
    for item in candidates:
        u = ""
        if isinstance(item, str):
            u = item.strip()
        elif isinstance(item, dict):
            u = str(item.get("uri") or item.get("url") or "").strip()
        if u.startswith(("http://", "https://")) and u not in urls:
            urls.append(u)
    return urls


def fetch_wallstreetcn_article_json(
    article_id: str,
    proxies: Optional[Dict[str, str]] = None,
    timeout: int = REQUEST_TIMEOUT,
) -> Optional[Dict[str, Any]]:
    """
    通过华尔街见闻官方公开 JSON 接口拉取长文完整正文与高清封面图。
    供 `WallstreetCNHarvester` 与 `NewsNowHarvester` (`wallstreetcn-hot`) 共同复用。
    """
    aid = str(article_id or "").strip()
    if not aid.isdigit():
        return None
    url = WSCN_ARTICLE_URL.format(article_id=aid)
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": DEFAULT_UA},
            proxies=proxies if proxies is not None else {},
            timeout=timeout,
        )
        if resp.status_code != 200:
            return None
        data = (resp.json() or {}).get("data") or {}
        if not isinstance(data, dict):
            return None
        body_text = strip_wscn_html(str(data.get("content") or ""))
        if not body_text:
            body_text = clean_post_text(str(data.get("content_short") or ""))
        imgs = _extract_wscn_image_urls(data.get("image")) + _extract_wscn_image_urls(data.get("images"))
        # 去重保持顺序
        uniq_imgs: List[str] = []
        for u in imgs:
            if u not in uniq_imgs:
                uniq_imgs.append(u)
        return {
            "article_id": aid,
            "title": clean_post_text(str(data.get("title") or "")),
            "text": body_text[:10000],
            "images": uniq_imgs,
            "url": str(data.get("uri") or f"https://wallstreetcn.com/articles/{aid}"),
        }
    except Exception as e:
        logger.debug(f"[华尔街见闻文章] 拉取 article={aid} 异常: {e}")
        return None


def apply_wallstreetcn_article_to_post(post: Dict[str, Any], article: Optional[Dict[str, Any]]) -> bool:
    """
    将 `fetch_wallstreetcn_article_json` 返回的文章正文与封面图无损合入标准化帖子结构。
    供 `WallstreetCNHarvester` 与 `NewsNowHarvester` 共用（单一真源）。
    """
    if not article or not article.get("text"):
        return False

    cnt = post.setdefault("content", {})
    cur_txt = str(cnt.get("text_content") or "").strip()
    if EXTERNAL_TEXT_MARKER not in cur_txt:
        hdr = (
            f"{EXTERNAL_TEXT_MARKER} | 标题: {article['title']} | 来源: wallstreetcn.com】"
            if article.get("title")
            else f"{EXTERNAL_TEXT_MARKER} | 来源: wallstreetcn.com】"
        )
        cnt["text_content"] = (
            f"{cur_txt}\n\n{hdr}\n{article['text']}".strip()
            if cur_txt
            else f"{hdr}\n{article['text']}"
        )

    media = post.setdefault("media", {})
    cur_imgs = list(media.get("images") or [])
    for u in article.get("images") or []:
        if u not in cur_imgs:
            cur_imgs.append(u)
    media["images"] = cur_imgs
    if not media.get("cover_image") and cur_imgs:
        media["cover_image"] = cur_imgs[0]

    extra = post.setdefault("metadata", {}).setdefault("platform_extra", {})
    if isinstance(extra, dict):
        extra["external_link_enriched"] = True
    return True


class WallstreetCNHarvester(BasePlatformHarvester):
    """华尔街见闻 7×24 全量快讯适配器（100% 免登录、官方 JSON API）。"""

    SOURCE_NAME = PLATFORM_WALLSTREETCN

    def __init__(self, proxies: Optional[Dict[str, str]] = None):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})

    def _request_json(self, url: str, params: Optional[Dict[str, Any]] = None, use_proxy: bool = False) -> Optional[Dict[str, Any]]:
        req_proxies = self.proxies if use_proxy else {}
        try:
            resp = self.session.get(url, params=params, proxies=req_proxies, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 200:
                return resp.json()
            if not use_proxy and self.proxies:
                resp2 = self.session.get(url, params=params, proxies=self.proxies, timeout=REQUEST_TIMEOUT)
                if resp2.status_code == 200:
                    return resp2.json()
            self.record_health_issue(
                code=f"HTTP_{resp.status_code}",
                message=f"华尔街见闻接口返回 HTTP {resp.status_code}: {url}",
                level="warning",
                channel="api",
            )
            return None
        except Exception as e:
            if not use_proxy and self.proxies:
                try:
                    resp2 = self.session.get(url, params=params, proxies=self.proxies, timeout=REQUEST_TIMEOUT)
                    if resp2.status_code == 200:
                        return resp2.json()
                except Exception:
                    pass
            self.record_health_issue(
                code="REQUEST_ERROR",
                message=f"华尔街见闻接口请求异常 ({url}): {e}",
                level="warning",
                channel="api",
            )
            return None

    def _convert_live_item(self, raw: Dict[str, Any], channel_name: str) -> Optional[Dict[str, Any]]:
        lid = str(raw.get("id") or "").strip()
        if not lid:
            return None

        title = clean_post_text(str(raw.get("title") or raw.get("highlight_title") or ""))
        body = clean_post_text(str(raw.get("content_text") or ""))
        if not body:
            body = strip_wscn_html(str(raw.get("content") or ""))
        more_txt = strip_wscn_html(str(raw.get("content_more") or ""))
        if more_txt and more_txt not in body:
            body = f"{body}\n{more_txt}".strip() if body else more_txt

        imgs = _extract_wscn_image_urls(raw.get("images")) + _extract_wscn_image_urls(raw.get("cover_images"))
        uniq_imgs: List[str] = []
        for u in imgs:
            if u not in uniq_imgs:
                uniq_imgs.append(u)

        pub_ts = safe_int(raw.get("display_time"), int(time.time()))
        score = safe_int(raw.get("score"), 1)
        comment_count = safe_int(raw.get("comment_count"), 0)

        author_obj = raw.get("author") if isinstance(raw.get("author"), dict) else {}
        author_name = str(author_obj.get("display_name") or "华尔街见闻").strip()
        author_id = str(author_obj.get("id") or "wallstreetcn")

        article_obj = raw.get("article") if isinstance(raw.get("article"), dict) else {}
        article_id = str(article_obj.get("id") or "").strip()
        if not article_id:
            ref_obj = raw.get("reference") if isinstance(raw.get("reference"), dict) else {}
            ref_uri = str(ref_obj.get("uri") or raw.get("global_more_uri") or "")
            m = re.search(r"/articles/(\d+)", ref_uri)
            if m:
                article_id = m.group(1)

        symbols = [
            str(s.get("name") or s.get("key") or "").strip()
            for s in (raw.get("symbols") or [])
            if isinstance(s, dict) and (s.get("name") or s.get("key"))
        ]
        tags = [
            str(t.get("name") or "").strip()
            for t in (raw.get("tags") or [])
            if isinstance(t, dict) and t.get("name")
        ]
        if not tags:
            tags = ["宏观财经", "华尔街见闻"]

        uri = str(raw.get("uri") or f"https://wallstreetcn.com/live/{channel_name}").strip()

        item = self.create_empty_post(card_type="BUZZ_LONG" if len(body) > 400 else "BUZZ_SHORT")
        item["post_id"] = f"wscn_live_{lid}"
        item["publish_time"] = pub_ts
        item["author_id"] = author_id
        item["author"].update({
            "username": author_id,
            "author_name": author_name,
            "is_verified": True,
        })
        item["content"].update({
            "title": title or (body[:80] if body else None),
            "text_content": body,
            "hashtags": tags,
            "mentioned_coins": [],
        })
        item["media"].update({
            "images": uniq_imgs,
            "cover_image": uniq_imgs[0] if uniq_imgs else None,
        })
        item["engagement"].update({
            "comment_count": comment_count,
        })
        item["metadata"].update({
            "url": uri,
            "lang": "zh",
        })
        item["metadata"]["platform_extra"].update({
            "sub_source_id": channel_name,
            "sub_source_name": raw.get("global_channel_name") or channel_name,
            "category": "finance",
            "score": score,
            "channels": list(raw.get("channels") or [channel_name]),
            "global_channel_name": raw.get("global_channel_name") or channel_name,
            "symbols": symbols,
            "article_id": article_id or None,
        })
        return item

    def _enrich_linked_articles(self, posts: List[Dict[str, Any]], use_proxy: bool = False) -> int:
        targets: List[Tuple[Dict[str, Any], str]] = []
        for p in posts:
            extra = (p.get("metadata") or {}).get("platform_extra") or {}
            aid = str(extra.get("article_id") or "").strip()
            if aid.isdigit() and EXTERNAL_TEXT_MARKER not in str((p.get("content") or {}).get("text_content") or ""):
                targets.append((p, aid))
        if not targets:
            return 0

        enriched = 0
        req_proxies = self.proxies if use_proxy else {}
        with ThreadPoolExecutor(max_workers=min(6, len(targets))) as pool:
            fut_map = {
                pool.submit(fetch_wallstreetcn_article_json, aid, proxies=req_proxies): p
                for p, aid in targets
            }
            for fut in as_completed(fut_map):
                post = fut_map[fut]
                art = fut.result()
                if apply_wallstreetcn_article_to_post(post, art):
                    enriched += 1
                meta = post.setdefault("metadata", {})
                extra = meta.setdefault("platform_extra", {})
                extra["external_link_enriched"] = True
        return enriched

    def fetch_hot_or_recommended(
        self,
        count: int = 50,
        channel: str = "global-channel",
        use_proxy: bool = False,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        payload = self._request_json(
            WSCN_LIVES_URL,
            params={"channel": channel, "client": "pc", "limit": min(max(1, count), 100)},
            use_proxy=use_proxy,
        )
        items = ((payload or {}).get("data") or {}).get("items") or []
        posts: List[Dict[str, Any]] = []
        for raw in items[:count]:
            if isinstance(raw, dict):
                converted = self._convert_live_item(raw, channel_name=channel)
                if converted and self.is_valuable_post(converted):
                    posts.append(converted)
        return posts

    def search_or_topic_posts(
        self,
        query: str,
        count: int = 20,
        hours_back: int = 0,
        download_media: bool = True,
        reset_health: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        if reset_health:
            self.reset_health_state()
        cfg = get_adapter_source_config("wallstreetcn")
        use_proxy = bool(cfg.get("use_proxy", False))
        terms = [t.strip() for t in re.split(r"[|｜,，]+", str(query or "")) if t.strip()]
        if not terms:
            return []

        by_id: Dict[str, Dict[str, Any]] = {}
        for term in terms:
            payload = self._request_json(
                WSCN_SEARCH_URL,
                params={"query": term, "limit": min(max(5, count), 50)},
                use_proxy=use_proxy,
            )
            items = ((payload or {}).get("data") or {}).get("items") or []
            for raw in items:
                if isinstance(raw, dict):
                    p = self._convert_live_item(raw, channel_name="search")
                    if p and self.is_valuable_post(p):
                        by_id[p["post_id"]] = p

        results = sorted(by_id.values(), key=lambda p: safe_int(p.get("publish_time"), 0), reverse=True)[:count]
        if cfg.get("enrich_linked_articles", True) and results:
            self._enrich_linked_articles(results, use_proxy=use_proxy)
        req_proxies = self.proxies if use_proxy else {}
        results = normalize_and_enrich_posts_batch(results, download_media=download_media, proxies=req_proxies)
        return [p for p in results if self.is_valuable_post(p)]

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("wallstreetcn", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        channels = list(cfg.get("channels") or ["global-channel"])
        limit = safe_int(cfg.get("limit"), 50)
        use_proxy = bool(cfg.get("use_proxy", False))
        enrich_articles = bool(cfg.get("enrich_linked_articles", True))
        download_media = bool(cfg.get("download_media", True))

        self.last_channel_stats = {}
        by_id: Dict[str, Dict[str, Any]] = {}
        for ch in channels:
            ch_posts = self.fetch_hot_or_recommended(count=limit, channel=ch, use_proxy=use_proxy)
            self.last_channel_stats[ch] = len(ch_posts)
            for p in ch_posts:
                by_id[p["post_id"]] = p

        all_posts = self.apply_existing_post_cache(list(by_id.values()), cfg)
        if enrich_articles and all_posts:
            enriched_cnt = self._enrich_linked_articles(all_posts, use_proxy=use_proxy)
            self.last_channel_stats["关联长文富化"] = enriched_cnt

        req_proxies = self.proxies if use_proxy else {}
        final_posts = normalize_and_enrich_posts_batch(all_posts, download_media=download_media, proxies=req_proxies)
        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=download_media,
            max_fresh_age_hours=72,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
