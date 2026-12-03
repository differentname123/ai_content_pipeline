# -*- coding: utf-8 -*-
"""
Telegram 公开频道实时抓取适配器 (TelegramHarvester)

设计说明：
- 100% 免登录直拉 Telegram 官方网页预览接口 `https://t.me/s/<handle>`（无需 Bot Token 或手机号登录）；
- 订阅列表完全由 `config/news_sources.json` 中的 `"telegram.channels"` 驱动，增删零改代码；
- 完整提取每条消息的：精确到秒的 UTC 发布时间、频道订阅数、单条真实浏览量 (`views`)、转发来源、
  链接预览、全部高清图片/相册、视频标记、外链 URL、`#标签` 与 `$币种代码`；
- 对过短且附带非 Telegram 外部链接的消息，可选触发 `enrich_posts_with_external_articles` 补全正文与头图。
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import html
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlsplit

import requests

from common.common_utils import (
    PLATFORM_TELEGRAM,
    clean_post_text,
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

_RE_TITLE = re.compile(r'<div class="tgme_channel_info_header_title"><span dir="auto">(.*?)</span>', re.S)
_RE_SUBS = re.compile(r'<div class="tgme_header_counter">([^<]+)</div>|<span class="counter_value">([^<]+)</span>', re.S)
_RE_POST_ID = re.compile(r'data-post="([^"]+)"')
_RE_TIME = re.compile(r'<time datetime="([^"]+)"')
_RE_REPLY_BLOCK = re.compile(r'<a class="tgme_widget_message_reply[^>]*>.*?</a>\s*(?:</div>)?', re.S)
_RE_REPLY_TEXT = re.compile(r'<div class="tgme_widget_message_text js-message_reply_text"[^>]*>(.*?)</div>', re.S)
_RE_MAIN_TEXT = re.compile(r'<div class="tgme_widget_message_text js-message_text"[^>]*>(.*?)</div>', re.S)
_RE_TEXT = re.compile(r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', re.S)
_RE_VIEWS = re.compile(r'<span class="tgme_widget_message_views">([^<]+)</span>')
_RE_PHOTOS = re.compile(r"tgme_widget_message_photo_wrap[^>]*background-image:url\('([^']+)'\)")
_RE_LINK_PREVIEW_IMG = re.compile(r"link_preview_image[^>]*background-image:url\('([^']+)'\)")
_RE_LINK_PREVIEW_TITLE = re.compile(r'<div class="link_preview_title"[^>]*>(.*?)</div>', re.S)
_RE_LINK_PREVIEW_DESC = re.compile(r'<div class="link_preview_description"[^>]*>(.*?)</div>', re.S)
_RE_FWD = re.compile(r'<a class="tgme_widget_message_forwarded_from_name"[^>]*>(.*?)</a>', re.S)
_RE_HREF = re.compile(r'href="(https?://[^"]+)"')
_RE_PLAIN_URL = re.compile(r"https?://[^\s<>\"'\]\)]+")


def parse_compact_number(raw: str) -> int:
    """将 Telegram 的 `1.27K` / `73.5K` / `3.11M` 转换为精确整数。"""
    s = str(raw or "").strip().upper().replace(",", "").replace("SUBSCRIBERS", "").strip()
    if not s:
        return 0
    mult = 1.0
    if s.endswith("K"):
        mult = 1000.0
        s = s[:-1].strip()
    elif s.endswith("M"):
        mult = 1_000_000.0
        s = s[:-1].strip()
    elif s.endswith("B"):
        mult = 1_000_000_000.0
        s = s[:-1].strip()
    try:
        return int(float(s) * mult)
    except ValueError:
        return 0


def _strip_tg_html(raw_html: str) -> str:
    if not raw_html:
        return ""
    s = re.sub(r"<br\s*/?>", "\n", raw_html, flags=re.I)
    s = re.sub(r"</(?:p|div|li)>", "\n", s, flags=re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    return clean_post_text(s)


def _extract_tags(text: str) -> Tuple[List[str], List[str]]:
    hashtags: List[str] = []
    for m in re.findall(r"(?:^|\s)#([A-Za-z0-9_\u4e00-\u9fff]{2,32})", text):
        if m not in hashtags:
            hashtags.append(m)
    coins: List[str] = []
    for m in re.findall(r"(?:^|\s)\$([A-Z]{2,10})\b", text):
        if m not in coins:
            coins.append(m)
    return hashtags, coins


class TelegramHarvester(BasePlatformHarvester):
    """Telegram 公开频道秒级突发采集适配器（免登录 `t.me/s/` 直抓）。"""

    SOURCE_NAME = PLATFORM_TELEGRAM

    def __init__(
        self,
        proxies: Optional[Dict[str, str]] = None,
        subsource_guard: Optional[SubSourceCooldownGuard] = None,
    ):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})
        self._subsource_guard = subsource_guard or SubSourceCooldownGuard("telegram")

    def _fetch_channel_page(
        self,
        channel_cfg: Dict[str, Any],
        limit: int = 20,
        query: Optional[str] = None,
    ) -> Tuple[str, List[Dict[str, Any]], Optional[str]]:
        handle = str(channel_cfg.get("handle") or "").strip().lstrip("@")
        if not handle:
            return "", [], "频道配置缺少 handle"
        ch_name = str(channel_cfg.get("name") or handle).strip()
        category = str(channel_cfg.get("category") or "general").strip()
        lang = str(channel_cfg.get("lang") or "en").strip()

        url = f"https://t.me/s/{handle}"
        if query:
            url += f"?q={quote(query)}"

        try:
            resp = self.session.get(url, proxies=self.proxies, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                return handle, [], f"HTTP {resp.status_code}"
            page_html = resp.text or ""
        except Exception as e:
            return handle, [], f"{type(e).__name__}: {str(e)[:80]}"

        title_m = _RE_TITLE.search(page_html)
        parsed_title = _strip_tg_html(title_m.group(1)) if title_m else ch_name
        sub_m = _RE_SUBS.search(page_html)
        sub_raw = (sub_m.group(1) or sub_m.group(2) or "") if sub_m else ""
        followers = parse_compact_number(sub_raw)

        blocks = page_html.split('class="tgme_widget_message_wrap')
        if len(blocks) <= 1:
            if not title_m:
                return handle, [], "频道不存在或未开启公开预览"
            return handle, [], None

        posts: List[Dict[str, Any]] = []
        now_ts = int(time.time())
        for b in blocks[1:]:
            # 【保留过滤原因说明】跳过 Telegram 频道系统通知（如 pinned a photo/message 等 service_message 占位节点），防止非新闻操作日志入库。
            if re.search(r'<div[^>]+class="[^"]*\bservice_message\b', b[:500]):
                continue
            pid_m = _RE_POST_ID.search(b)
            tm_m = _RE_TIME.search(b)
            if not pid_m or not tm_m:
                continue

            data_post = pid_m.group(1).strip()  # e.g. EQNtradfi/7935
            msg_num = data_post.split("/")[-1]
            try:
                pub_ts = int(datetime.fromisoformat(tm_m.group(1).replace("Z", "+00:00")).timestamp())
            except Exception:
                pub_ts = now_ts

            # 【保留过滤原因说明】Telegram 带「引用回复」的消息在 DOM 中先出现 js-message_reply_text，再出现本条正文 js-message_text；
            # 必须优先匹配 js-message_text 并剔除引用块后再抽外链，防止被回复的旧消息正文与旧链接劫持当前新消息。
            reply_m = _RE_REPLY_TEXT.search(b)
            reply_to_text = _strip_tg_html(reply_m.group(1)) if reply_m else ""
            b_no_reply = _RE_REPLY_BLOCK.sub("", b)
            tx_m = _RE_MAIN_TEXT.search(b) or _RE_TEXT.search(b_no_reply)
            body = _strip_tg_html(tx_m.group(1)) if tx_m else ""

            fwd_m = _RE_FWD.search(b)
            fwd_from = _strip_tg_html(fwd_m.group(1)) if fwd_m else ""

            lp_title_m = _RE_LINK_PREVIEW_TITLE.search(b)
            lp_desc_m = _RE_LINK_PREVIEW_DESC.search(b)
            lp_title = _strip_tg_html(lp_title_m.group(1)) if lp_title_m else ""
            lp_desc = _strip_tg_html(lp_desc_m.group(1)) if lp_desc_m else ""
            if lp_title and lp_title not in body:
                body = f"{body}\n{lp_title}".strip() if body else lp_title
            if lp_desc and lp_desc not in body:
                body = f"{body}\n{lp_desc}".strip()
            if fwd_from:
                body = f"[转发自 {fwd_from}]\n{body}".strip()

            photos: List[str] = []
            for pu in _RE_PHOTOS.findall(b) + _RE_LINK_PREVIEW_IMG.findall(b):
                if pu.startswith(("http://", "https://")) and pu not in photos:
                    photos.append(pu)

            has_video = ("tgme_widget_message_video" in b) or ("<video" in b)
            post_url = f"https://t.me/{data_post}"

            ext_url = None
            url_candidates = _RE_HREF.findall(b_no_reply) + _RE_PLAIN_URL.findall(body)
            for href in url_candidates:
                href = href.rstrip(".,;:!?")
                hlow = href.lower()
                # 【保留过滤原因说明】跳过 Telegram 内部跳转、静态图片及纯域名根首页链接（如 watcherguru.com/、自动误识为链接的股票代码 02015.HK/），
                # 仅对带真实文章路径或查询参数的具体外部新闻/推文页触发外链富化。
                if "t.me/" in hlow or "telegram.org/" in hlow or ("cdn" in hlow and "telesco.pe" in hlow):
                    continue
                sp = urlsplit(href)
                if sp.path in ("", "/") and not sp.query:
                    continue
                if is_enrichable_link_url(href):
                    ext_url = href
                    break

            views_m = _RE_VIEWS.search(b)
            view_count = parse_compact_number(views_m.group(1)) if views_m else 0

            first_line = next((ln.strip() for ln in body.splitlines() if ln.strip()), "")
            hashtags, coins = _extract_tags(body)
            if category and category not in hashtags:
                hashtags.append(category)

            item = self.create_empty_post(
                card_type="BUZZ_VIDEO" if has_video else ("BUZZ_LONG" if len(body) > 400 else "BUZZ_SHORT")
            )
            item["post_id"] = f"tg_{handle.lower()}_{msg_num}"
            item["publish_time"] = pub_ts
            item["author_id"] = handle
            item["author"].update({
                "username": handle,
                "author_name": parsed_title or ch_name,
                "is_verified": True,
                "followers_count": followers,
            })
            item["content"].update({
                "title": first_line[:120] if first_line else None,
                "text_content": body,
                "hashtags": hashtags,
                "mentioned_coins": coins,
            })
            item["media"].update({
                "images": photos,
                "cover_image": photos[0] if photos else None,
                "video_url": post_url if has_video else None,
            })
            item["engagement"].update({
                "view_count": view_count,
            })
            item["metadata"].update({
                "url": post_url,
                "lang": lang,
            })
            item["metadata"]["platform_extra"].update({
                "external_url": ext_url,
                "sub_source_id": handle,
                "sub_source_name": parsed_title or ch_name,
                "channel_handle": handle,
                "channel_name": parsed_title or ch_name,
                "category": category,
                "forwarded_from": fwd_from or None,
                "reply_to_text": reply_to_text[:400] if reply_to_text else None,
            })
            if self.is_valuable_post(item):
                posts.append(item)

        posts.sort(key=lambda p: safe_int(p.get("publish_time"), 0), reverse=True)
        return handle, posts[:limit], None

    def fetch_hot_or_recommended(
        self,
        count: int = 20,
        channels: Optional[List[Dict[str, Any]]] = None,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        cfg = get_adapter_source_config("telegram")
        target_channels = channels if channels is not None else [c for c in (cfg.get("channels") or []) if c.get("enabled", True)]
        all_posts: List[Dict[str, Any]] = []
        for ch in target_channels:
            _, posts, _ = self._fetch_channel_page(ch, limit=count)
            all_posts.extend(posts)
        return all_posts

    def fetch_user_posts(self, user_id: str, count: int = 20, **kwargs) -> List[Dict[str, Any]]:
        """原语 2：按频道 handle 拉取指定公开频道最新消息流。"""
        handle = str(user_id or "").strip().lstrip("@")
        if not handle:
            return []
        _, posts, _ = self._fetch_channel_page({"handle": handle, "name": handle}, limit=count)
        return self.normalize_batch(posts, download_media=bool(kwargs.get("download_media", False)))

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
        terms = [t.strip() for t in re.split(r"[|｜,，]+", str(query or "")) if t.strip()]
        if not terms:
            return []

        cfg = get_adapter_source_config("telegram")
        active_channels = [c for c in (cfg.get("channels") or []) if isinstance(c, dict) and c.get("enabled", True)]
        by_id: Dict[str, Dict[str, Any]] = {}
        with ThreadPoolExecutor(max_workers=min(8, max(1, len(active_channels)))) as pool:
            futs = [
                pool.submit(self._fetch_channel_page, ch, 15, term)
                for ch in active_channels
                for term in terms[:3]
            ]
            for fut in as_completed(futs):
                _, posts, _ = fut.result()
                for p in posts:
                    by_id[p["post_id"]] = p

        results = sorted(by_id.values(), key=lambda p: safe_int(p.get("publish_time"), 0), reverse=True)[:count]
        if fetch_external_links and results:
            min_chars = safe_int(cfg.get("external_link_min_chars"), 500)
            short_targets = [
                p for p in results
                if len(str((p.get("content") or {}).get("text_content") or "")) < min_chars
            ]
            if short_targets:
                enrich_posts_with_external_articles(short_targets, proxies=self.proxies)
        results = self.normalize_batch(results, download_media=download_media)
        return [p for p in results if self.is_valuable_post(p)]

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("telegram", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        per_limit = safe_int(cfg.get("per_channel_limit"), 20)
        fetch_ext = bool(cfg.get("fetch_external_links", True))
        ext_min_chars = safe_int(cfg.get("external_link_min_chars"), 500)
        download_media = bool(cfg.get("download_media", True))
        active_channels = [c for c in (cfg.get("channels") or []) if isinstance(c, dict) and c.get("enabled", True)]

        self.last_channel_stats = {}
        by_id: Dict[str, Dict[str, Any]] = {}
        guard = cfg.get("_subsource_guard") or self._subsource_guard
        run_channels: List[Dict[str, Any]] = []
        for ch in active_channels:
            h = str(ch.get("handle") or "").strip().lstrip("@")
            cooling, _, _ = guard.is_cooling_down(h) if h else (False, 0, "")
            if cooling:
                self.last_channel_stats[f"@{h}(冷却)"] = 0
                continue
            run_channels.append(ch)

        failed_channels: List[Tuple[str, str]] = []
        if run_channels:
            with ThreadPoolExecutor(max_workers=min(8, len(run_channels))) as pool:
                fut_map = {
                    pool.submit(self._fetch_channel_page, ch, per_limit): ch
                    for ch in run_channels
                }
                for fut in as_completed(fut_map):
                    handle, posts, err = fut.result()
                    self.last_channel_stats[f"@{handle}"] = len(posts)
                    if err:
                        failed_channels.append((handle, err))
                        if any(tok in err for tok in ("429", "403", "Timeout")):
                            guard.record_failure(handle, err)
                    elif not posts:
                        self.record_health_issue(
                            code="CHANNEL_EMPTY",
                            message=f"Telegram 频道 @{handle} 返回 0 条消息",
                            level="info",
                            channel=f"@{handle}",
                        )
                    else:
                        guard.record_success(handle)
                    for p in posts:
                        by_id[p["post_id"]] = p

        if failed_channels:
            severe = (not by_id) or (len(failed_channels) >= max(3, int(len(active_channels) * 0.2)))
            for handle, err in failed_channels:
                fail_cnt = guard.get_failure_count(handle)
                if severe:
                    code, lvl = "CHANNEL_FETCH_ERROR", "warning"
                elif fail_cnt >= 3:
                    code, lvl = "SUBSOURCE_PERSISTENT_FAILURE", "warning"
                else:
                    code, lvl = "SUBSOURCE_COOLDOWN", "info"
                self.record_health_issue(
                    code=code,
                    message=f"Telegram 频道 @{handle} 拉取异常: {err}（累计 {max(1, fail_cnt)} 次）",
                    level=lvl,
                    channel=f"@{handle}",
                )

        all_posts = self.apply_existing_post_cache(list(by_id.values()), cfg)
        if fetch_ext and all_posts:
            # 【保留过滤原因说明】正文已充分完整（>=500字）的频道消息无需再抓外链：
            # 如 @EQNtradfi 自带双语全文+AI背景总览（均长 ~700 字），跳过冗余外链抓取避免无效耗时。
            short_targets = [
                p for p in all_posts
                if len(str((p.get("content") or {}).get("text_content") or "")) < ext_min_chars
            ]
            if short_targets:
                ext_cnt = enrich_posts_with_external_articles(short_targets, proxies=self.proxies)
                self.last_channel_stats["外链正文富化"] = ext_cnt

        final_posts = self.normalize_batch(all_posts, download_media=download_media)
        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=download_media,
            max_fresh_age_hours=168,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
