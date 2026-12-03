# -*- coding: utf-8 -*-
"""
通用标准 XML/Atom RSS 突发新闻与垂直媒体适配器 (RssHarvester)

设计说明：
- 100% 免登录，读取 `config/news_sources.json` 中 `"rss"` 下所有 `enabled: true` 的订阅源；
- 同一解析器同时兼容 RSS 2.0 (`<item>`) 与 Atom (`<entry>`)，自动解析精确 UTC 发布时间；
- 自动提取媒体附件图 (`<media:content>`, `<media:thumbnail>`, `<enclosure>`) 与正文内嵌 `<img src>`；
- 对 Google News 聚类的 `<ol><li>` 多媒体标题列表做专用还原，完整保留全部聚合新闻源与标题；
- 对正文较短的直连媒体条目（如 BBC/Variety/TechCrunch/ScienceDaily/IT之家），按各源 `use_proxy` 分桶
  并发调用 `enrich_posts_with_external_articles` 拉回 `2,000~15,000` 字全文与高清 `og:image` 头图。
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import html
from html.parser import HTMLParser
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse
import xml.etree.ElementTree as ET

import requests

from common.common_utils import (
    PLATFORM_RSS,
    clean_post_text,
    normalize_and_enrich_posts_batch,
    safe_int,
)
from platforms.external_link_extractor import (
    enrich_posts_with_external_articles,
    is_enrichable_link_url,
)
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.news_source_config import get_adapter_source_config
from platforms.harvesters.runtime_guards import SubSourceCooldownGuard

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 15
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)

_ATOM_NS = "http://www.w3.org/2005/Atom"
_CONTENT_NS = "http://purl.org/rss/1.0/modules/content/"
_MEDIA_NS = "http://search.yahoo.com/mrss/"
_DC_NS = "http://purl.org/dc/elements/1.1/"
_HT_NS = "https://trends.google.com/trending/rss"

# 【保留过滤原因说明】为 Google Trends 飙升词挑选外链全文抓取目标时跳过纯视频/直播站点：
# youtube.com / tiktok.com 等页面无新闻长文正文，跳过后可把抓正文机会顺延给同热词下的第 2/3 条新闻报道链接。
_VIDEO_ONLY_HOSTS = ("youtube.com", "youtu.be", "m.youtube.com", "tiktok.com", "vimeo.com")


class _RssHtmlExtractor(HTMLParser):
    """提取 RSS description / content:encoded 中的干净段落文本、有效内嵌图片 URL 与外链。"""

    def __init__(self) -> None:
        super().__init__()
        self.text_parts: List[str] = []
        self.images: List[str] = []
        self.links: List[str] = []
        self.li_items: List[str] = []
        self._in_li = False
        self._li_buf: List[str] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        t = tag.lower()
        ad = {str(k or "").lower(): str(v or "").strip() for k, v in attrs}
        if t in ("p", "br", "div", "h1", "h2", "h3", "h4"):
            self.text_parts.append("\n")
        elif t == "li":
            self.text_parts.append("\n- ")
            self._in_li = True
            self._li_buf = []
        elif t == "a":
            href = ad.get("href") or ""
            if href.startswith(("http://", "https://")) and href not in self.links:
                self.links.append(href)
        elif t == "img":
            src = ad.get("src") or ad.get("data-src") or ""
            w = safe_int(ad.get("width"), 0)
            h = safe_int(ad.get("height"), 0)
            # 【保留过滤原因说明】剔除追踪像素与微小 UI 徽标（.svg / .ico / 1x1 pixel / <=24px 小图标 / pml.png）：
            # RSS 正文常混入统计埋点像素图或如 Techmeme 11x12 永久链接小箭头图标，过滤后可避免污染正图池。
            if src.startswith(("http://", "https://")) and not src.lower().endswith((".svg", ".ico")):
                low = src.lower()
                too_small = (0 < w <= 24) or (0 < h <= 24)
                if not too_small and "1x1" not in low and "pixel" not in low and "/img/pml.png" not in low and src not in self.images:
                    self.images.append(src)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "li" and self._in_li:
            line = re.sub(r"\s+", " ", "".join(self._li_buf)).strip()
            if line:
                self.li_items.append(line)
            self._in_li = False
            self._li_buf = []

    def handle_data(self, data: str) -> None:
        if data:
            self.text_parts.append(data)
            if self._in_li:
                self._li_buf.append(data)


def _parse_rss_datetime(raw: str) -> int:
    s = str(raw or "").strip()
    if not s:
        return 0
    try:
        dt = parsedate_to_datetime(s)
        dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return 0


def _first_text(el: ET.Element, tags: List[str]) -> str:
    for tag in tags:
        found = el.find(tag)
        if found is not None and found.text and found.text.strip():
            return found.text.strip()
    return ""


def _parse_rss_html(raw_html: str) -> Tuple[str, List[str], List[str], List[str]]:
    if not raw_html:
        return "", [], [], []
    parser = _RssHtmlExtractor()
    try:
        parser.feed(html.unescape(raw_html))
        parser.close()
    except Exception:
        txt = clean_post_text(re.sub(r"<[^>]+>", " ", html.unescape(raw_html)))
        return txt, [], [], []
    return clean_post_text("".join(parser.text_parts)), parser.images, parser.li_items, parser.links


def _resolve_rss_external_url(link: str, html_links: List[str], is_google_news: bool, is_techmeme: bool, allow_ext: bool) -> Optional[str]:
    if not allow_ext or is_google_news:
        return None
    if is_techmeme:
        # Techmeme RSS 的 <link> 是站内主页锚点，真正的原始报道链接在正文首条外链中
        ext_candidates = [u for u in html_links if "techmeme.com" not in urlparse(u).netloc.lower()]
        for u in ext_candidates:
            if urlparse(u).path.strip("/"):
                return u
        return ext_candidates[0] if ext_candidates else None
    return link or None


def _is_valid_rss_image_url(url: str) -> bool:
    u = str(url or "").strip()
    return u.startswith(("http://", "https://")) and not u.lower().endswith((".svg", ".ico", ".mp3", ".mp4", ".webm"))


def _parse_google_trends_item(
    el: ET.Element,
    title: str,
) -> Tuple[str, Optional[str], List[str], Optional[str], Dict[str, Any]]:
    """解析 Google Trends RSS 条目中的 `<ht:approx_traffic>` / `<ht:picture>` / `<ht:news_item>` 多路关联报道。"""
    approx_traffic = clean_post_text(html.unescape(_first_text(el, [f"{{{_HT_NS}}}approx_traffic"])))
    ht_pic = _first_text(el, [f"{{{_HT_NS}}}picture"])

    imgs: List[str] = []
    if _is_valid_rss_image_url(ht_pic):
        imgs.append(ht_pic)

    news_items = el.findall(f"{{{_HT_NS}}}news_item")
    related_lines: List[str] = []
    resolved_ext_url: Optional[str] = None
    first_news_url: Optional[str] = None
    first_news_title = ""

    for ni in news_items:
        ntitle = clean_post_text(html.unescape(_first_text(ni, [f"{{{_HT_NS}}}news_item_title"])))
        nsnippet = clean_post_text(html.unescape(_first_text(ni, [f"{{{_HT_NS}}}news_item_snippet"])))
        nurl = _first_text(ni, [f"{{{_HT_NS}}}news_item_url"])
        npic = _first_text(ni, [f"{{{_HT_NS}}}news_item_picture"])
        nsrc = clean_post_text(html.unescape(_first_text(ni, [f"{{{_HT_NS}}}news_item_source"])))

        if _is_valid_rss_image_url(npic) and npic not in imgs:
            imgs.append(npic)

        if ntitle:
            if not first_news_title:
                first_news_title = ntitle
            line = f"- [{nsrc}] {ntitle}" if nsrc else f"- {ntitle}"
            if nsnippet and nsnippet not in ntitle:
                line = f"{line} — {nsnippet}"
            related_lines.append(line)

        if nurl.startswith(("http://", "https://")):
            if not first_news_url:
                first_news_url = nurl
            if not resolved_ext_url and is_enrichable_link_url(nurl):
                host = urlparse(nurl).netloc.lower()
                if not any(host == vh or host.endswith("." + vh) for vh in _VIDEO_ONLY_HOSTS):
                    resolved_ext_url = nurl

    header = (
        f"【Google Trends 飙升热词 | 热度 {approx_traffic}】{title}"
        if approx_traffic
        else f"【Google Trends 飙升热词】{title}"
    )
    if related_lines:
        body_text = f"{header}\n\n【关联实时报道】\n" + "\n".join(related_lines)
    else:
        body_text = header

    display_title = f"{title} — {first_news_title}" if first_news_title else (title or None)
    meta = {
        "approx_traffic": approx_traffic,
        "related_news_count": len(news_items),
        "first_news_url": first_news_url,
    }
    return body_text.strip(), display_title, imgs, resolved_ext_url, meta


def _extract_entry_images(el: ET.Element, html_imgs: List[str]) -> List[str]:
    imgs: List[str] = []

    def _add(url: str) -> None:
        u = str(url or "").strip()
        # 【保留过滤原因说明】仅收录合法 HTTP/HTTPS 静态图片 URL，跳过矢量图标与非图片附件：
        # 部分播客/视频 RSS 的 <enclosure> 或 <media:content> 为音频/视频或 .svg 图标，不可作为图片下载。
        if _is_valid_rss_image_url(u) and u not in imgs:
            imgs.append(u)

    for tag in (f"{{{_MEDIA_NS}}}content", f"{{{_MEDIA_NS}}}thumbnail"):
        for node in el.findall(f".//{tag}"):
            mtype = str(node.attrib.get("type") or "").lower()
            medium = str(node.attrib.get("medium") or "").lower()
            if (not mtype or mtype.startswith("image/")) and (not medium or medium == "image"):
                _add(node.attrib.get("url") or "")

    for enc in el.findall("enclosure"):
        etype = str(enc.attrib.get("type") or "").lower()
        if not etype or etype.startswith("image/"):
            _add(enc.attrib.get("url") or "")

    for u in html_imgs:
        _add(u)
    return imgs


class RssHarvester(BasePlatformHarvester):
    """通用 XML/Atom RSS 适配器（支持多垂直配置驱动、Google News 聚类保留与外链全文富化）。"""

    SOURCE_NAME = PLATFORM_RSS

    def __init__(
        self,
        proxies: Optional[Dict[str, str]] = None,
        subsource_guard: Optional[SubSourceCooldownGuard] = None,
    ):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})
        self._subsource_guard = subsource_guard or SubSourceCooldownGuard("rss")

    def _fetch_single_feed(
        self,
        feed_cfg: Dict[str, Any],
        limit: int = 20,
    ) -> Tuple[str, List[Dict[str, Any]], Optional[str]]:
        fid = str(feed_cfg.get("id") or "rss").strip()
        fname = str(feed_cfg.get("name") or fid).strip()
        url = str(feed_cfg.get("url") or "").strip()
        category = str(feed_cfg.get("category") or "general").strip()
        lang = str(feed_cfg.get("lang") or "en").strip()
        use_proxy = bool(feed_cfg.get("use_proxy", True))
        allow_ext = bool(feed_cfg.get("fetch_external_links", True))

        if not url:
            return fid, [], f"订阅源 {fid} 缺少 url"

        req_proxies = self.proxies if use_proxy else {}
        custom_ua = str(feed_cfg.get("user_agent") or "").strip()
        try:
            if custom_ua:
                resp = self.session.get(
                    url,
                    proxies=req_proxies,
                    timeout=REQUEST_TIMEOUT,
                    headers={"User-Agent": custom_ua},
                )
            else:
                resp = self.session.get(url, proxies=req_proxies, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                return fid, [], f"HTTP {resp.status_code}"
            root = ET.fromstring(resp.content)
        except Exception as e:
            return fid, [], f"{type(e).__name__}: {str(e)[:80]}"

        entries = root.findall(".//item")
        is_atom = False
        if not entries:
            entries = root.findall(f".//{{{_ATOM_NS}}}entry")
            is_atom = True

        now_ts = int(time.time())
        posts: List[Dict[str, Any]] = []
        url_lower = url.lower()
        is_google_news = "news.google.com" in url_lower
        is_google_trends = "trends.google.com" in url_lower

        for e in entries[:limit]:
            if is_atom:
                title = html.unescape(_first_text(e, [f"{{{_ATOM_NS}}}title", "title"]))
                link = ""
                for lnode in e.findall(f"{{{_ATOM_NS}}}link"):
                    rel = str(lnode.attrib.get("rel") or "alternate").lower()
                    if rel == "alternate" and lnode.attrib.get("href"):
                        link = str(lnode.attrib.get("href")).strip()
                        break
                    if not link and lnode.attrib.get("href"):
                        link = str(lnode.attrib.get("href")).strip()
                guid = _first_text(e, [f"{{{_ATOM_NS}}}id"]) or link or title
                raw_date = _first_text(e, [f"{{{_ATOM_NS}}}published", f"{{{_ATOM_NS}}}updated", f"{{{_DC_NS}}}date"])
                raw_body = _first_text(e, [f"{{{_ATOM_NS}}}content", f"{{{_ATOM_NS}}}summary"])
                author_name = _first_text(e, [f"{{{_ATOM_NS}}}author/{{{_ATOM_NS}}}name", f"{{{_DC_NS}}}creator"]) or fname
                publisher = fname
            else:
                title = html.unescape(_first_text(e, ["title"]))
                link = _first_text(e, ["link"])
                guid = _first_text(e, ["guid"]) or link or title
                raw_date = _first_text(e, ["pubDate", f"{{{_DC_NS}}}date", f"{{{_ATOM_NS}}}updated"])
                raw_body = _first_text(e, [f"{{{_CONTENT_NS}}}encoded", "description"])
                author_name = _first_text(e, [f"{{{_DC_NS}}}creator", "author"]) or fname
                src_el = e.find("source")
                publisher = (src_el.text or "").strip() if (src_el is not None and src_el.text) else fname

            pub_ts = _parse_rss_datetime(raw_date) or now_ts
            plain_body, html_imgs, li_items, html_links = _parse_rss_html(raw_body)
            imgs = _extract_entry_images(e, html_imgs)
            is_techmeme = ("techmeme.com" in url_lower) or ("techmeme.com" in str(link or "").lower())

            gt_meta: Dict[str, Any] = {}
            if is_google_trends:
                # Google Trends 所有条目共用同一个 feed <link>，必须用「热词 + 发布日期前缀」构造唯一 guid 防哈希碰撞覆盖
                guid = f"{title}:{raw_date[:16]}"
                body_text, display_title, gt_imgs, gt_ext_url, gt_meta = _parse_google_trends_item(e, title)
                for gi in gt_imgs:
                    if gi not in imgs:
                        imgs.append(gi)
                title = display_title or title
                resolved_ext_url = gt_ext_url if allow_ext else None
                item_url = resolved_ext_url or gt_meta.get("first_news_url") or link or url
            else:
                resolved_ext_url = _resolve_rss_external_url(link, html_links, is_google_news, is_techmeme, allow_ext)
                item_url = resolved_ext_url or link or url
                if is_google_news and li_items:
                    cluster_block = "\n".join(f"- {line}" for line in li_items)
                    body_text = f"{title}\n\n【Google News 同事件聚合报道】\n{cluster_block}".strip()
                else:
                    body_text = plain_body or title
                    if title and title not in body_text:
                        body_text = f"{title}\n{body_text}".strip()

            stable_hash = hashlib.sha1(f"{fid}:{guid}".encode("utf-8", errors="ignore")).hexdigest()[:16]
            item = self.create_empty_post(card_type="BUZZ_LONG" if len(body_text) > 400 else "BUZZ_SHORT")
            item["post_id"] = f"rss_{fid}_{stable_hash}"
            item["publish_time"] = pub_ts
            item["author_id"] = fid
            item["author"].update({
                "username": fid,
                "author_name": publisher or author_name or fname,
                "is_verified": True,
            })
            item["content"].update({
                "title": clean_post_text(title) or None,
                "text_content": body_text,
                "hashtags": [category, fid],
                "mentioned_coins": [],
            })
            item["media"].update({
                "images": imgs,
                "cover_image": imgs[0] if imgs else None,
            })
            item["metadata"].update({
                "url": item_url,
                "lang": lang,
            })
            platform_extra_upd: Dict[str, Any] = {
                "external_url": resolved_ext_url,
                "feed_link": link or url,
                "sub_source_id": fid,
                "sub_source_name": fname,
                "feed_id": fid,
                "feed_name": fname,
                "category": category,
                "publisher": publisher,
                "use_proxy": use_proxy,
                "allow_external_enrich": bool(resolved_ext_url) and allow_ext and (not is_google_news),
                "cluster_count": len(li_items) if is_google_news else gt_meta.get("related_news_count", 0),
            }
            if gt_meta.get("approx_traffic"):
                platform_extra_upd["approx_traffic"] = gt_meta["approx_traffic"]
            item["metadata"]["platform_extra"].update(platform_extra_upd)
            if self.is_valuable_post(item):
                posts.append(item)

        return fid, posts, None

    def _enrich_and_normalize(
        self,
        posts: List[Dict[str, Any]],
        fetch_external_links: bool = True,
        external_link_min_chars: int = 800,
        download_media: bool = True,
        config: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], int]:
        if not posts:
            return [], 0

        posts = self.apply_existing_post_cache(posts, config)
        if not posts:
            return [], 0

        ext_targets: List[Dict[str, Any]] = []
        if fetch_external_links:
            for p in posts:
                extra = (p.get("metadata") or {}).get("platform_extra") or {}
                if not extra.get("allow_external_enrich", True):
                    continue
                cur_len = len(str((p.get("content") or {}).get("text_content") or ""))
                # 【保留过滤原因说明】已包含完整长文的 RSS 条目无需重复抓外链：
                # 部分 RSS（如 IT之家/Full-feed）自身已带 >800 字完整正文，跳过二次抓取可减少一半以上无效网络请求。
                if cur_len >= external_link_min_chars and (p.get("media") or {}).get("images"):
                    continue
                ext_targets.append(p)

        enriched_cnt = enrich_posts_with_external_articles(ext_targets, proxies=self.proxies) if ext_targets else 0

        direct_posts = [p for p in posts if not (((p.get("metadata") or {}).get("platform_extra") or {}).get("use_proxy", True))]
        proxy_posts = [p for p in posts if ((p.get("metadata") or {}).get("platform_extra") or {}).get("use_proxy", True)]

        out: List[Dict[str, Any]] = []
        if proxy_posts:
            out.extend(normalize_and_enrich_posts_batch(proxy_posts, download_media=download_media, proxies=self.proxies))
        if direct_posts:
            out.extend(normalize_and_enrich_posts_batch(direct_posts, download_media=download_media, proxies={}))
        return out, enriched_cnt

    def fetch_hot_or_recommended(
        self,
        count: int = 20,
        feeds: Optional[List[Dict[str, Any]]] = None,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        cfg = get_adapter_source_config("rss")
        target_feeds = feeds if feeds is not None else [f for f in (cfg.get("feeds") or []) if f.get("enabled", True)]
        all_posts: List[Dict[str, Any]] = []
        for fcfg in target_feeds:
            _, posts, _ = self._fetch_single_feed(fcfg, limit=count)
            all_posts.extend(posts)
        return all_posts

    def search_or_topic_posts(
        self,
        query: str,
        count: int = 20,
        hours_back: int = 0,
        fetch_external_links: bool = True,
        download_media: bool = True,
        reset_health: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        if reset_health:
            self.reset_health_state()
        terms = [t.strip().lower() for t in re.split(r"[|｜,，]+", str(query or "")) if t.strip()]
        if not terms:
            return []

        cfg = get_adapter_source_config("rss")
        active_feeds = [f for f in (cfg.get("feeds") or []) if f.get("enabled", True)]
        raw_posts = self.fetch_hot_or_recommended(count=safe_int(cfg.get("per_feed_limit"), 20), feeds=active_feeds)
        matched = [
            p for p in raw_posts
            if any(term in str((p.get("content") or {}).get("text_content") or "").lower() for term in terms)
        ]

        # 同时补充 Google News 实时关键词 RSS 检索结果
        for term in terms[:3]:
            gn_search_feed = {
                "id": "google_search",
                "name": "Google News Search",
                "url": f"https://news.google.com/rss/search?q={quote(term)}&hl=en-US&gl=US&ceid=US:en",
                "category": "search",
                "lang": "en",
                "use_proxy": True,
                "fetch_external_links": False,
            }
            _, gn_posts, _ = self._fetch_single_feed(gn_search_feed, limit=10)
            matched.extend(gn_posts)

        by_id = {p["post_id"]: p for p in matched}
        sorted_hits = sorted(by_id.values(), key=lambda p: safe_int(p.get("publish_time"), 0), reverse=True)[:count]
        final_posts, _ = self._enrich_and_normalize(
            sorted_hits,
            fetch_external_links=fetch_external_links,
            external_link_min_chars=safe_int(cfg.get("external_link_min_chars"), 800),
            download_media=download_media,
        )
        return [p for p in final_posts if self.is_valuable_post(p)]

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("rss", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        per_feed_limit = safe_int(cfg.get("per_feed_limit"), 20)
        fetch_ext = bool(cfg.get("fetch_external_links", True))
        ext_min_chars = safe_int(cfg.get("external_link_min_chars"), 800)
        download_media = bool(cfg.get("download_media", True))
        active_feeds = [f for f in (cfg.get("feeds") or []) if isinstance(f, dict) and f.get("enabled", True)]

        self.last_channel_stats = {}
        by_id: Dict[str, Dict[str, Any]] = {}
        guard = cfg.get("_subsource_guard") or self._subsource_guard
        run_feeds: List[Dict[str, Any]] = []
        for fcfg in active_feeds:
            fid = str(fcfg.get("id") or "rss").strip()
            cooling, _, _ = guard.is_cooling_down(fid)
            if cooling:
                self.last_channel_stats[f"{fid}(冷却)"] = 0
                continue
            run_feeds.append(fcfg)

        failed_feeds: List[Tuple[str, str]] = []
        if run_feeds:
            with ThreadPoolExecutor(max_workers=min(5, len(run_feeds))) as pool:
                fut_map = {
                    pool.submit(self._fetch_single_feed, fcfg, per_feed_limit): fcfg
                    for fcfg in run_feeds
                }
                for fut in as_completed(fut_map):
                    fid, posts, err = fut.result()
                    self.last_channel_stats[fid] = len(posts)
                    if err:
                        failed_feeds.append((fid, err))
                        if any(tok in err for tok in ("429", "403", "Timeout")):
                            guard.record_failure(fid, err)
                    elif not posts:
                        self.record_health_issue(
                            code="FEED_EMPTY",
                            message=f"RSS 订阅源 [{fid}] 返回 0 条有效内容",
                            level="info",
                            channel=fid,
                        )
                    else:
                        guard.record_success(fid)
                    for p in posts:
                        by_id[p["post_id"]] = p

        if failed_feeds:
            severe = (not by_id) or (len(failed_feeds) >= max(3, int(len(active_feeds) * 0.2)))
            for fid, err in failed_feeds:
                fail_cnt = guard.get_failure_count(fid)
                if severe:
                    code, lvl = "FEED_FETCH_ERROR", "warning"
                elif fail_cnt >= 3:
                    code, lvl = "SUBSOURCE_PERSISTENT_FAILURE", "warning"
                else:
                    code, lvl = "SUBSOURCE_COOLDOWN", "info"
                self.record_health_issue(
                    code=code,
                    message=f"RSS 订阅源 [{fid}] 拉取失败: {err}（累计 {max(1, fail_cnt)} 次，已按单子源独立冷却，不影响其余健康源）",
                    level=lvl,
                    channel=fid,
                )

        raw_posts = list(by_id.values())
        final_posts, enriched_cnt = self._enrich_and_normalize(
            raw_posts,
            fetch_external_links=fetch_ext,
            external_link_min_chars=ext_min_chars,
            download_media=download_media,
            config=cfg,
        )
        self.last_channel_stats["外链正文富化"] = enriched_cnt

        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=download_media,
            max_fresh_age_hours=168,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
