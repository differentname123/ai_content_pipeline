# -*- coding: utf-8 -*-
"""
NewsNow 开源统一热榜 JSON 适配器 (NewsNowHarvester)

设计说明：
- 100% 免登录调用 NewsNow 统一接口 (`https://newsnow.busiyi.world/api/s/entire` 批量 + `/api/s?id=` 单源兜底)；
- 订阅榜单完全由 `config/news_sources.json` 中的 `"newsnow.sources"` 驱动，增删榜单零改代码；
- 完整保留 `rank_in_feed`、`extra.hover` 摘要、`extra.info` 热度指标；
- 对携带真实正文页面的条目自动富化（`wallstreetcn.com/articles/<id>` 复用华尔街见闻官方 JSON 接口，
  澎湃/凤凰/IT之家等真实网页调用 `enrich_posts_with_external_articles`），同时跳过搜索跳转页避免无效请求。
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import requests

from common.common_utils import (
    PLATFORM_NEWSNOW,
    clean_post_text,
    normalize_and_enrich_posts_batch,
    normalize_publish_timestamp,
    safe_int,
)
from platforms.external_link_extractor import EXTERNAL_TEXT_MARKER, enrich_posts_with_external_articles
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.news_source_config import get_adapter_source_config
from platforms.harvesters.wallstreetcn_harvester import (
    apply_wallstreetcn_article_to_post,
    fetch_wallstreetcn_article_json,
)

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 15
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)

NEWSNOW_ENTIRE_URL = "https://newsnow.busiyi.world/api/s/entire"
NEWSNOW_SINGLE_URL = "https://newsnow.busiyi.world/api/s"

# 【保留过滤原因说明】跳过热搜跳转页与已知纯前端 SPA 链接的二次外链抓取：
# `s.weibo.com`、`baidu.com/s`、`douyin.com/hot` 等为搜索结果页，无固定新闻正文；`api3.cls.cn/share/article` 为纯前端渲染壳，
# 抓回来仅空壳 HTML，跳过可避免无效网络超时。
_SKIP_ENRICH_HOSTS = (
    "s.weibo.com",
    "weibo.com",
    "www.baidu.com",
    "baidu.com",
    "www.douyin.com",
    "douyin.com",
    "api3.cls.cn",
    "www.cls.cn",
    "search.bilibili.com",
    "www.zhihu.com",
    "v2ex.com",
    "github.com",
)


def _is_enrichable_newsnow_url(url: str) -> bool:
    if not url or not str(url).startswith(("http://", "https://")):
        return False
    host = urlparse(str(url)).netloc.lower()
    return not any(h == host or host.endswith("." + h) for h in _SKIP_ENRICH_HOSTS)


class NewsNowHarvester(BasePlatformHarvester):
    """NewsNow 多热榜与快讯聚合统一适配器（100% 免登录、批量 JSON 拉取）。"""

    SOURCE_NAME = PLATFORM_NEWSNOW

    def __init__(self, proxies: Optional[Dict[str, str]] = None):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})

    def _fetch_entire_batch(self, source_ids: List[str], use_proxy: bool = True) -> Dict[str, Dict[str, Any]]:
        if not source_ids:
            return {}
        req_proxies = self.proxies if use_proxy else {}
        out: Dict[str, Dict[str, Any]] = {}
        try:
            resp = self.session.post(
                NEWSNOW_ENTIRE_URL,
                json={"sources": source_ids},
                proxies=req_proxies,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code == 200:
                payload = resp.json()
                rows = payload if isinstance(payload, list) else (payload.get("data") or [])
                for row in rows or []:
                    if isinstance(row, dict) and row.get("id"):
                        out[str(row["id"])] = row
        except Exception as e:
            logger.debug(f"[NewsNow] /api/s/entire 批量请求异常: {e}")
        return out

    def _fetch_single_source(self, sid: str, use_proxy: bool = True) -> Optional[Dict[str, Any]]:
        req_proxies = self.proxies if use_proxy else {}
        try:
            resp = self.session.get(
                NEWSNOW_SINGLE_URL,
                params={"id": sid},
                proxies=req_proxies,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict):
                    return data
            self.record_health_issue(
                code=f"HTTP_{resp.status_code}",
                message=f"NewsNow 榜单 [{sid}] 返回 HTTP {resp.status_code}",
                level="warning",
                channel=sid,
            )
        except Exception as e:
            self.record_health_issue(
                code="REQUEST_ERROR",
                message=f"NewsNow 榜单 [{sid}] 请求异常: {e}",
                level="warning",
                channel=sid,
            )
        return None

    def _convert_board_items(
        self,
        board_cfg: Dict[str, Any],
        board_payload: Dict[str, Any],
        limit: int = 30,
    ) -> List[Dict[str, Any]]:
        sid = str(board_cfg.get("id") or "").strip()
        sname = str(board_cfg.get("name") or sid).strip()
        category = str(board_cfg.get("category") or "social").strip()
        lang = str(board_cfg.get("lang") or "zh").strip()

        now_ts = int(time.time())
        board_ts = normalize_publish_timestamp(board_payload.get("updatedTime")) or now_ts
        items = list(board_payload.get("items") or [])[:limit]

        posts: List[Dict[str, Any]] = []
        for rank, raw in enumerate(items, 1):
            if not isinstance(raw, dict):
                continue
            title = clean_post_text(str(raw.get("title") or ""))
            if not title:
                continue

            raw_id = str(raw.get("id") or title).strip()
            url = str(raw.get("url") or raw.get("mobileUrl") or "").strip()
            mobile_url = str(raw.get("mobileUrl") or "").strip()
            extra = raw.get("extra") if isinstance(raw.get("extra"), dict) else {}
            hover = clean_post_text(str(extra.get("hover") or ""))
            heat_info = clean_post_text(str(extra.get("info") or ""))
            icon_obj = extra.get("icon") if isinstance(extra.get("icon"), dict) else {}

            pub_ts = normalize_publish_timestamp(raw.get("pubDate")) or board_ts

            lines = [f"【{sname} #{rank}】{title}"]
            if heat_info:
                lines.append(f"热度信号: {heat_info}")
            if hover and hover != title:
                lines.append(hover)
            body_text = "\n".join(lines).strip()

            stable_hash = hashlib.sha1(f"{sid}:{raw_id}:{title}".encode("utf-8", errors="ignore")).hexdigest()[:16]
            item = self.create_empty_post(card_type="BUZZ_LONG" if len(body_text) > 400 else "BUZZ_SHORT")
            item["post_id"] = f"nn_{sid}_{stable_hash}"
            item["publish_time"] = pub_ts
            item["author_id"] = sid
            item["author"].update({
                "username": sid,
                "author_name": sname,
                "is_verified": True,
            })
            item["content"].update({
                "title": title,
                "text_content": body_text,
                "hashtags": [sname, category],
                "mentioned_coins": [],
            })

            icon_url = str(icon_obj.get("url") or "").strip() if icon_obj else ""
            # 【保留过滤原因说明】不把热榜平台小图标（如微博热/新小角标）当作新闻正文配图写入 media.images：
            # 这些角标为 20x20 状态小图，混入配图池会干扰下游多模态图文挑选。
            ext_url = url if _is_enrichable_newsnow_url(url) else None

            item["metadata"].update({
                "url": url or mobile_url or f"https://newsnow.busiyi.world/?id={sid}",
                "lang": lang,
            })
            item["metadata"]["platform_extra"].update({
                "mobile_url": mobile_url or None,
                "external_url": ext_url,
                "sub_source_id": sid,
                "sub_source_name": sname,
                "category": category,
                "rank_in_feed": rank,
                "heat_info": heat_info or None,
                "board_updated_time": board_ts,
                "badge_icon_url": icon_url or None,
            })
            if self.is_valuable_post(item):
                posts.append(item)

        return posts

    def _enrich_articles(self, posts: List[Dict[str, Any]], cfg: Dict[str, Any]) -> int:
        if not posts:
            return 0
        enrich_wscn = bool(cfg.get("enrich_wallstreetcn_articles", True))
        enrich_ext = bool(cfg.get("enrich_article_links", True))

        wscn_targets: List[Tuple[Dict[str, Any], str]] = []
        ext_targets: List[Dict[str, Any]] = []

        for p in posts:
            cur_txt = str((p.get("content") or {}).get("text_content") or "")
            if EXTERNAL_TEXT_MARKER in cur_txt:
                continue
            meta = p.get("metadata") or {}
            url = str(meta.get("url") or "")
            m = re.search(r"wallstreetcn\.com/articles/(\d+)", url)
            if m and enrich_wscn:
                wscn_targets.append((p, m.group(1)))
            elif enrich_ext and (meta.get("platform_extra") or {}).get("external_url"):
                ext_targets.append(p)

        enriched = 0
        if wscn_targets:
            with ThreadPoolExecutor(max_workers=min(6, len(wscn_targets))) as pool:
                fut_map = {
                    pool.submit(fetch_wallstreetcn_article_json, aid, proxies={}): p
                    for p, aid in wscn_targets
                }
                for fut in as_completed(fut_map):
                    post = fut_map[fut]
                    art = fut.result()
                    if apply_wallstreetcn_article_to_post(post, art):
                        enriched += 1

        if ext_targets:
            # 区分国内直连新闻页与海外链接
            direct_ext = [
                p for p in ext_targets
                if any(d in str((p.get("metadata") or {}).get("url") or "").lower() for d in ("ithome.com", "thepaper.cn", "ifeng.com", "sspai.com", "solidot.org"))
            ]
            proxy_ext = [p for p in ext_targets if p not in direct_ext]
            if direct_ext:
                enriched += enrich_posts_with_external_articles(direct_ext, proxies={})
            if proxy_ext:
                enriched += enrich_posts_with_external_articles(proxy_ext, proxies=self.proxies)

        return enriched

    def fetch_hot_or_recommended(
        self,
        count: int = 30,
        sources: Optional[List[Dict[str, Any]]] = None,
        use_proxy: Optional[bool] = None,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        cfg = get_adapter_source_config("newsnow")
        active_sources = sources if sources is not None else [s for s in (cfg.get("sources") or []) if s.get("enabled", True)]
        effective_proxy = bool(cfg.get("use_proxy", True)) if use_proxy is None else bool(use_proxy)
        if not active_sources:
            return []

        sids = [str(s["id"]).strip() for s in active_sources if s.get("id")]
        batch_map = self._fetch_entire_batch(sids, use_proxy=effective_proxy)

        missing = [s for s in active_sources if not (batch_map.get(str(s.get("id"))) or {}).get("items")]
        if missing:
            with ThreadPoolExecutor(max_workers=min(6, len(missing))) as pool:
                fut_map = {
                    pool.submit(self._fetch_single_source, str(s["id"]), effective_proxy): str(s["id"])
                    for s in missing
                }
                for fut in as_completed(fut_map):
                    sid = fut_map[fut]
                    data = fut.result()
                    if data:
                        batch_map[sid] = data

        all_posts: List[Dict[str, Any]] = []
        self._last_board_counts: Dict[str, int] = {}
        for s_cfg in active_sources:
            sid = str(s_cfg.get("id") or "").strip()
            payload = batch_map.get(sid) or {}
            posts = self._convert_board_items(s_cfg, payload, limit=count)
            self._last_board_counts[sid] = len(posts)
            if not posts:
                self.record_health_issue(
                    code="BOARD_EMPTY",
                    message=f"NewsNow 榜单 [{sid}] 返回 0 条内容",
                    level="warning",
                    channel=sid,
                )
            all_posts.extend(posts)
        return all_posts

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
        terms = [t.strip().lower() for t in re.split(r"[|｜,，]+", str(query or "")) if t.strip()]
        if not terms:
            return []

        cfg = get_adapter_source_config("newsnow")
        raw_posts = self.fetch_hot_or_recommended(count=30)
        matched = [
            p for p in raw_posts
            if any(term in str((p.get("content") or {}).get("text_content") or "").lower() for term in terms)
        ]
        matched.sort(
            key=lambda p: (
                safe_int((((p.get("metadata") or {}).get("platform_extra") or {}).get("rank_in_feed")), 9999),
                -safe_int(p.get("publish_time"), 0),
            )
        )
        matched = matched[:count]
        self._enrich_articles(matched, cfg)
        out = normalize_and_enrich_posts_batch(matched, download_media=download_media, proxies={})
        return [p for p in out if self.is_valuable_post(p)]

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("newsnow", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        active_sources = [s for s in (cfg.get("sources") or []) if isinstance(s, dict) and s.get("enabled", True)]
        use_proxy = bool(cfg.get("use_proxy", True))
        download_media = bool(cfg.get("download_media", True))
        per_board_limit = safe_int(cfg.get("per_board_limit"), 30)

        self._last_board_counts = {}
        all_posts = self.fetch_hot_or_recommended(count=per_board_limit, sources=active_sources, use_proxy=use_proxy)
        self.last_channel_stats = dict(self._last_board_counts)

        enriched_cnt = self._enrich_articles(all_posts, cfg)
        self.last_channel_stats["外链正文富化"] = enriched_cnt

        final_posts = normalize_and_enrich_posts_batch(all_posts, download_media=download_media, proxies=self.proxies)
        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=False,
            max_fresh_age_hours=72,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
