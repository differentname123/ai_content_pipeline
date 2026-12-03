# -*- coding: utf-8 -*-
"""
外链正文与头图安全提取模块 (`platforms/external_link_extractor.py`)

核心职责：
针对 HackerNews、Reddit 等「标题 + 外部新闻/博客链接」形态的帖子，自动并发抓取外链网页的干净正文与 `og:image` 头图，
使外链帖在第一阶段即成为信息完整的标准帖子，而非孤立的一句话标题。

严苛防污染准则（实测验证）：
1. 仅处理真正的外部网页链接（自动跳过平台自身域名、纯图片/视频/PDF 二进制链接）。
2. 严格要求 `HTTP 200` 且 `Content-Type` 为 HTML，提取出的有效正文不少于 `200` 字符。
3. 严密拦截 Cloudflare / WAF / IP 限制 / 强制登录 / 404 报错页文本（一旦触发拦截特征，宁可不附外链，绝不把报错垃圾混入帖子）。
4. 仅使用 `curl_cffi` / `requests` + Python 标准库 `html.parser`，并对 HTTP 200 开放无拦截的 JS/SPA/Shadow-DOM 页面提供可选单实例 Chromium 无图模式渲染兜底（严守不破解、不绕过验证码与付费墙红线）。
"""
import html
from concurrent.futures import ThreadPoolExecutor, as_completed
from html.parser import HTMLParser
import json
import logging
import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse, urlsplit
import xml.etree.ElementTree as ET

import requests

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None

from common.common_utils import clean_post_text, get_requests_proxies

logger = logging.getLogger(__name__)

SKIP_DOMAINS = (
    "news.ycombinator.com",
    "reddit.com",
    "redd.it",
    "imgur.com",
    "x.com",
    "twitter.com",
    "t.co",
    "youtube.com",
    "youtu.be",
    "tiktok.com",
    "instagram.com",
    "facebook.com",
    "binance.com",
    "okx.com",
)

SKIP_SUFFIXES = (
    ".pdf",
    ".zip",
    ".tar",
    ".gz",
    ".mp4",
    ".webm",
    ".mov",
    ".mp3",
    ".wav",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
    ".svg",
    ".ico",
)

IGNORED_TAGS = {
    "script",
    "style",
    "noscript",
    "svg",
    "nav",
    "footer",
    "header",
    "aside",
    "form",
    "button",
    "iframe",
    "select",
    "option",
}

BLOCK_SIGNATURES = (
    "your ip (internet address) has been temporarily restricted",
    "enable javascript and cookies to continue",
    "attention required! | cloudflare",
    "just a moment...",
    "verify you are human",
    "please enable js and disable any ad blocker",
    "access to this page has been denied",
    "403 forbidden",
    "error 403",
    "cf-browser-verification",
    "vercel security checkpoint",
)

# 【保留过滤原因说明】无头浏览器仅用于开放免登录、无反爬验证的 JS/SPA/Shadow-DOM 页面；
# 以下站点经实测属短视频标题页、搜索引擎结果列表、登录门户或安全验证跳转页，绝不使用无头浏览器绕过或抓取：
HEADLESS_SKIP_HOSTS = (
    "baidu.com",
    "weibo.com",
    "douyin.com",
    "search.bilibili.com",
    "sec.douban.com",
    "discord.com",
    "zhihu.com",
    "v2ex.com",
)

HEADLESS_URL_GATE_PREFIXES = (
    "/login",
    "/signin",
    "/sso",
    "/auth/",
    "/challenge",
    "/captcha",
)

HEADLESS_GATE_SIGNATURES = (
    '"isaccessibleforfree":false',
    '"isaccessibleforfree": false',
    "__cf_chl_",
    "cf-turnstile",
    "g-recaptcha",
    "h-captcha",
    "geetest",
    "datadome",
    "百度安全验证",
    "安全验证",
    "请完成安全验证",
    "人机验证",
    "拖动下方滑块",
    "请先登录",
    "登录后查看更多",
    "立即登录",
    "sign in to continue",
    "log in to continue",
)

COINDESK_RSS_URL = "https://www.coindesk.com/arc/outboundfeeds/rss/"
_COINDESK_RSS_LOCK = threading.Lock()
_COINDESK_RSS_CACHE: Dict[str, Any] = {"fetched_at": 0.0, "by_path": {}}
_X_STATUS_URL_RE = re.compile(r"https?://(?:www\.)?(?:x\.com|twitter\.com)/([A-Za-z0-9_]{1,20})/status/(\d{15,22})", re.I)
_WSCN_ARTICLE_URL_RE = re.compile(r"https?://(?:www\.|m\.)?wallstreetcn\.com/articles/(\d+)", re.I)
_WATCHERGURU_SOURCE_RE = re.compile(r'l\.url\s*=\s*"(https?://[^"]+)"')

MAX_LINK_HOPS = 2
_RE_CJK = re.compile(r"[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]")


def _effective_text_len(text: str) -> int:
    """估算信息等价长度：中文/日文/韩文单字信息密度按 2 计（100 汉字等价 200 英文字符）。"""
    s = str(text or "")
    return len(s) + len(_RE_CJK.findall(s))

DOMESTIC_DIRECT_HOSTS = (
    "ithome.com",
    "thepaper.cn",
    "ifeng.com",
    "sspai.com",
    "solidot.org",
    "cls.cn",
    "gelonghui.com",
    "wallstreetcn.com",
    "awtmt.com",
    "toutiao.com",
    "hupu.com",
    "douban.com",
)

# 【保留过滤原因说明】统一硬禁抓外链主机名单：
# 百度安全验证、微博登录墙、抖音短视频无正文、B站搜索列表、豆瓣验证码、Discord/知乎/V2EX 403/登录壳，
# 统一在路由入口以 0 次网络请求拦截跳过，避免任何下游采集器重复碰撞。
HARD_SKIP_HOSTS = HEADLESS_SKIP_HOSTS


def is_fetchable_external_article_url(url: str) -> bool:
    """判断 URL 是否为值得尝试抓取正文的通用外部文章网页链接（不含 X/Reddit/Binance 等社交站）。"""
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return False
    sp = urlsplit(u)
    host = sp.netloc.lower().removeprefix("www.")
    if not host:
        return False
    if any(host == d or host.endswith("." + d) for d in SKIP_DOMAINS):
        return False
    path_low = sp.path.lower()
    if any(path_low.endswith(ext) for ext in SKIP_SUFFIXES):
        return False
    return True


def is_enrichable_link_url(url: str) -> bool:
    """统一链接分诊准入判定：放行具体 X 单帖、华尔街见闻长文及开放外部文章，拦截已知禁抓站点、注册页与畸形链接。"""
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return False
    # 【保留过滤原因说明】拦截含省略号截断、域名含非 ASCII/百分号编码乱码，以及明确为注册/登录推广页的非新闻链接。
    if "…" in u:
        return False
    if _X_STATUS_URL_RE.search(u):
        return True
    if _WSCN_ARTICLE_URL_RE.search(u):
        return True
    if not is_fetchable_external_article_url(u):
        return False
    sp = urlsplit(u)
    if (not sp.netloc.isascii()) or re.search(r"%[89A-Fa-f][0-9A-Fa-f]", sp.netloc):
        return False
    host = sp.netloc.lower().removeprefix("www.")
    if any(host == d or host.endswith("." + d) for d in HARD_SKIP_HOSTS):
        return False
    path_low = sp.path.lower()
    path_segs = [seg for seg in path_low.strip("/").split("/") if seg]
    if any(seg in ("register", "signup", "sign-up", "login", "signin") for seg in path_segs):
        return False
    if "wallstreetcn.com" in host and "/livenews/" in path_low:
        return False
    return True


def _resolve_proxies_for_url(
    url: str,
    proxies: Optional[Dict[str, str]],
    fallback_proxies: Optional[Dict[str, str]],
) -> Tuple[Dict[str, str], Optional[Dict[str, str]]]:
    """根据目标链接域名自动决定优先直连（国内站点）或优先代理（海外站点），失败自动互为兜底。"""
    eff = proxies if proxies is not None else (get_requests_proxies() or {})
    host = urlsplit(str(url or "")).netloc.lower().removeprefix("www.")
    if any(host == d or host.endswith("." + d) for d in DOMESTIC_DIRECT_HOSTS):
        fb = fallback_proxies if fallback_proxies is not None else (eff or None)
        return {}, fb
    return eff, fallback_proxies


class _CleanArticleExtractor(HTMLParser):
    """基于标准库 HTMLParser 提取网页标题、og:image 与正文自然段。"""

    def __init__(self, base_url: str) -> None:
        super().__init__()
        self.base_url = base_url
        self._ignore_depth = 0
        self._in_title = False
        self._current_block_tag: Optional[str] = None
        self._current_buf: List[str] = []

        self.page_title_parts: List[str] = []
        self.og_title: str = ""
        self.og_description: str = ""
        self.og_image: str = ""
        self.blocks: List[str] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        t = tag.lower()
        if t in IGNORED_TAGS:
            self._ignore_depth += 1
            return

        if t == "meta":
            ad = {str(k or "").lower(): str(v or "").strip() for k, v in attrs}
            prop = ad.get("property", "").lower() or ad.get("name", "").lower()
            content = html.unescape(ad.get("content", ""))
            if not content:
                return
            if prop == "og:title" and not self.og_title:
                self.og_title = content
            elif prop in ("og:description", "description") and not self.og_description:
                self.og_description = content
            elif prop in ("og:image", "twitter:image", "twitter:image:src") and not self.og_image:
                resolved = urljoin(self.base_url, content)
                if resolved.startswith(("http://", "https://")) and not resolved.lower().endswith((".svg", ".ico")):
                    self.og_image = resolved
            return

        if self._ignore_depth > 0:
            return

        if t == "title":
            self._in_title = True
            return

        if t in ("p", "h1", "h2", "h3", "h4", "li", "blockquote", "pre"):
            self._flush_block()
            self._current_block_tag = t
        elif t == "br" and self._current_block_tag:
            self._current_buf.append("\n")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in IGNORED_TAGS:
            if self._ignore_depth > 0:
                self._ignore_depth -= 1
            return
        if t == "title":
            self._in_title = False
            return
        if self._ignore_depth == 0 and t == self._current_block_tag:
            self._flush_block()

    def handle_data(self, data: str) -> None:
        if self._ignore_depth > 0 or not data:
            return
        if self._in_title:
            self.page_title_parts.append(data)
            return
        if self._current_block_tag:
            self._current_buf.append(data)

    def _flush_block(self) -> None:
        if not self._current_buf:
            self._current_block_tag = None
            return
        raw = html.unescape("".join(self._current_buf)).strip()
        self._current_buf = []
        tag = self._current_block_tag
        self._current_block_tag = None
        if not raw:
            return
        cleaned = " ".join(raw.split()) if tag != "pre" else raw.strip()
        # 过滤导航短碎片（标题除外）
        if tag in ("h1", "h2", "h3", "h4"):
            if len(cleaned) >= 4:
                self.blocks.append(f"### {cleaned}")
        elif len(cleaned) >= 25:
            self.blocks.append(cleaned)


def _looks_like_blocked_or_error_page(title: str, body: str) -> bool:
    combined_low = f"{title}\n{body[:1500]}".lower()
    if any(sig in combined_low for sig in BLOCK_SIGNATURES):
        return True
    title_low = title.lower()
    if any(tok in title_low for tok in ("404", "page not found", "access denied", "just a moment", "forbidden")) and len(body) < 1200:
        return True
    return False


def _http_get_with_fallback(
    url: str,
    headers: Dict[str, str],
    proxies: Dict[str, str],
    timeout: int,
    fallback_proxies: Optional[Dict[str, str]] = None,
):
    """优先 `curl_cffi` Chrome TLS 指纹；若直连 DNS/TLS 异常则自动回退 `requests` 与备用代理。"""
    proxy_candidates: List[Dict[str, str]] = [proxies]
    if fallback_proxies is not None and fallback_proxies != proxies:
        proxy_candidates.append(fallback_proxies)

    last_exc: Optional[Exception] = None
    last_resp = None
    for px in proxy_candidates:
        if cffi_requests is not None:
            try:
                resp = cffi_requests.get(
                    url,
                    headers=headers,
                    impersonate="chrome",
                    proxies=px,
                    timeout=timeout,
                    allow_redirects=True,
                )
                last_resp = resp
                if resp.status_code == 200:
                    return resp
            except Exception as e:
                last_exc = e
        try:
            resp = requests.get(
                url,
                headers=headers,
                proxies=px,
                timeout=timeout,
                allow_redirects=True,
            )
            last_resp = resp
            if resp.status_code == 200:
                return resp
        except Exception as e:
            last_exc = e

    if last_resp is not None:
        return last_resp
    if last_exc is not None:
        raise last_exc
    return None


def _extract_structured_article_text(raw_html: str) -> Tuple[str, str, str]:
    """当常规 `<p>` 解析过短时，安全提取开放页 JSON-LD `articleBody` 或 `__NEXT_DATA__` 正文（严格遵守 `isAccessibleForFree=false` 付费墙边界）。"""
    title = ""
    img = ""
    texts: List[str] = []

    for ld_raw in re.findall(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', raw_html, re.S | re.I):
        try:
            obj = json.loads(html.unescape(ld_raw.strip()))
        except Exception:
            continue
        nodes = obj if isinstance(obj, list) else [obj]
        for node in nodes:
            if not isinstance(node, dict):
                continue
            if node.get("isAccessibleForFree") is False:
                return "", "", ""
            hp = node.get("hasPart")
            if isinstance(hp, dict) and hp.get("isAccessibleForFree") is False:
                return "", "", ""
            body = clean_post_text(str(node.get("articleBody") or ""))
            if _effective_text_len(body) >= 120:
                texts.append(body)
            if not title and node.get("headline"):
                title = clean_post_text(str(node.get("headline")))
            if not img:
                im = node.get("image")
                if isinstance(im, str) and im.startswith(("http://", "https://")):
                    img = im
                elif isinstance(im, dict) and str(im.get("url") or "").startswith(("http://", "https://")):
                    img = str(im["url"])
                elif isinstance(im, list) and im and isinstance(im[0], str) and im[0].startswith(("http://", "https://")):
                    img = im[0]

    if not texts:
        m_nd = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', raw_html, re.S | re.I)
        if m_nd:
            try:
                nd = json.loads(html.unescape(m_nd.group(1)))
                pp = (nd.get("props") or {}).get("pageProps") or {}
                candidates = [
                    pp.get("articleDetail"),
                    (pp.get("detailData") or {}).get("contentDetail") if isinstance(pp.get("detailData"), dict) else None,
                    pp.get("article"),
                ]
                for cand in candidates:
                    if not isinstance(cand, dict):
                        continue
                    best_c = ""
                    for field in ("content", "brief", "summary"):
                        raw_val = cand.get(field)
                        if not raw_val:
                            continue
                        cleaned_val = clean_post_text(re.sub(r"<[^>]+>", " ", str(raw_val)))
                        if len(cleaned_val) > len(best_c):
                            best_c = cleaned_val
                    if _effective_text_len(best_c) >= 120:
                        texts.append(best_c)
                    if not title and (cand.get("title") or cand.get("name")):
                        title = clean_post_text(str(cand.get("title") or cand.get("name")))
            except Exception:
                pass

    return clean_post_text("\n\n".join(texts)), title, img


def _lookup_coindesk_official_rss(
    article_url: str,
    timeout: int = 10,
    proxies: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, Any]]:
    """CoinDesk 文章页遇 Vercel JS 检查返回 429 时，从其官方公开 HTTP 200 RSS 匹配对应条目的官方摘要与封面图。"""
    target_path = urlsplit(str(article_url or "")).path.rstrip("/").lower()
    if not target_path:
        return None
    now_ts = time.monotonic()
    with _COINDESK_RSS_LOCK:
        by_path: Dict[str, Dict[str, Any]] = dict(_COINDESK_RSS_CACHE.get("by_path") or {})
        fetched_at = float(_COINDESK_RSS_CACHE.get("fetched_at") or 0.0)
        if (now_ts - fetched_at) > 180.0 or target_path not in by_path:
            try:
                resp = requests.get(
                    COINDESK_RSS_URL,
                    headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/136.0.0.0"},
                    proxies=proxies if proxies is not None else {},
                    timeout=timeout,
                )
                if resp.status_code == 200 and resp.text:
                    root = ET.fromstring(resp.text)
                    new_map: Dict[str, Dict[str, Any]] = {}
                    for it in root.findall(".//item"):
                        link = str(it.findtext("link") or "").strip()
                        lpath = urlsplit(link).path.rstrip("/").lower()
                        if not lpath:
                            continue
                        t = clean_post_text(str(it.findtext("title") or ""))
                        d = clean_post_text(re.sub(r"<[^>]+>", " ", str(it.findtext("description") or "")))
                        mc = it.find("{http://search.yahoo.com/mrss/}content")
                        img_u = str(mc.attrib.get("url") or "").strip() if mc is not None else ""
                        new_map[lpath] = {
                            "url": link or article_url,
                            "title": t,
                            "description": d,
                            "text": d,
                            "og_image": img_u if img_u.startswith(("http://", "https://")) else None,
                            "char_count": len(d),
                        }
                    if new_map:
                        _COINDESK_RSS_CACHE["by_path"] = new_map
                        _COINDESK_RSS_CACHE["fetched_at"] = now_ts
                        by_path = new_map
            except Exception as e:
                logger.debug(f"[外链提取] CoinDesk 官方 RSS 匹配异常: {e}")

    hit = by_path.get(target_path)
    # 【保留过滤原因说明】CoinDesk 网页有 Vercel JS 验证返回 429，此处仅当官方公开 RSS 精确命中同路径条目且摘要>=80字时补全官方导语与封面图，绝不绕过反爬。
    if hit and len(str(hit.get("text") or "")) >= 80:
        return dict(hit)
    return None


def fetch_x_status_zero_auth(
    url_or_id: str,
    screen_name: str = "",
    timeout: int = 8,
    proxies: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, Any]]:
    """100% 免登解析单条 `x.com/.../status/<tid>` 完整推文、引用转发原文及原图（`fxtwitter` + `syndication` 双通道）。"""
    raw = str(url_or_id or "").strip()
    m = _X_STATUS_URL_RE.search(raw)
    if m:
        handle_seg = m.group(1)
        tid = m.group(2)
    elif raw.isdigit():
        handle_seg = str(screen_name or "i").strip() or "i"
        tid = raw
    else:
        return None

    eff_proxies = proxies if proxies is not None else (get_requests_proxies() or {})
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/136.0.0.0"}

    def _parse_fx_tweet(tw: Dict[str, Any]) -> Dict[str, Any]:
        txt = clean_post_text(str(tw.get("text") or ""))
        imgs: List[str] = []
        media_obj = tw.get("media") or {}
        for ph in media_obj.get("photos") or []:
            u = str((ph or {}).get("url") or "").strip()
            if u and u not in imgs:
                imgs.append(u)
        qt = tw.get("quote") or {}
        if isinstance(qt, dict) and qt.get("text"):
            q_author = str(((qt.get("author") or {}).get("screen_name")) or "").strip()
            q_txt = clean_post_text(str(qt.get("text") or ""))
            if q_txt and q_txt not in txt:
                txt = f"{txt}\n[引用 @{q_author}]: {q_txt}".strip() if q_author else f"{txt}\n[引用推文]: {q_txt}".strip()
            for ph in ((qt.get("media") or {}).get("photos") or []):
                u = str((ph or {}).get("url") or "").strip()
                if u and u not in imgs:
                    imgs.append(u)
        ext_urls: List[str] = []
        raw_text_urls = re.findall(r"https?://[^\s<>\"']+", str(tw.get("text") or ""))
        for cand_u in raw_text_urls:
            low_c = cand_u.lower()
            if "x.com/" in low_c or "twitter.com/" in low_c:
                continue
            if is_enrichable_link_url(cand_u) and cand_u not in ext_urls:
                ext_urls.append(cand_u)
        return {
            "text": txt,
            "images": imgs,
            "external_url": ext_urls[0] if ext_urls else None,
        }

    try:
        r = _http_get_with_fallback(
            f"https://api.fxtwitter.com/{handle_seg}/status/{tid}",
            headers=headers,
            proxies=eff_proxies,
            timeout=timeout,
        )
        if r is not None and r.status_code == 200:
            tw_obj = (r.json() or {}).get("tweet")
            if isinstance(tw_obj, dict) and tw_obj.get("text"):
                return _parse_fx_tweet(tw_obj)
    except Exception:
        pass

    try:
        rs = _http_get_with_fallback(
            f"https://cdn.syndication.twimg.com/tweet-result?id={tid}&lang=en&token=42",
            headers=headers,
            proxies=eff_proxies,
            timeout=timeout,
        )
        if rs is not None and rs.status_code == 200:
            syn = rs.json() or {}
            if isinstance(syn, dict) and syn.get("text"):
                txt = clean_post_text(str(syn.get("text") or ""))
                imgs = [
                    str(p.get("url") or "").strip()
                    for p in (syn.get("photos") or [])
                    if isinstance(p, dict) and p.get("url")
                ]
                qt = syn.get("quoted_tweet") or {}
                if isinstance(qt, dict) and qt.get("text"):
                    q_user = str(((qt.get("user") or {}).get("screen_name")) or "").strip()
                    q_txt = clean_post_text(str(qt.get("text") or ""))
                    if q_txt and q_txt not in txt:
                        txt = f"{txt}\n[引用 @{q_user}]: {q_txt}".strip() if q_user else f"{txt}\n[引用推文]: {q_txt}".strip()
                return {"text": txt, "images": imgs, "external_url": None}
    except Exception:
        pass

    return None


_HEADLESS_DOM_EXTRACT_JS = """
() => {
    const ignored = new Set([
        "SCRIPT", "STYLE", "NOSCRIPT", "SVG", "NAV", "FOOTER",
        "HEADER", "ASIDE", "FORM", "BUTTON", "IFRAME", "SELECT", "OPTION"
    ]);
    const blockTags = new Set(["P", "H1", "H2", "H3", "H4", "LI", "BLOCKQUOTE", "PRE"]);
    const blocks = [];

    function walk(root) {
        if (!root) return;
        const children = root.children || root.childNodes || [];
        for (const el of children) {
            if (!el || el.nodeType !== 1) continue;
            const tag = (el.tagName || "").toUpperCase();
            if (ignored.has(tag)) continue;
            if (el.getAttribute && (el.getAttribute("aria-hidden") === "true" || el.getAttribute("role") === "navigation")) {
                continue;
            }
            if (blockTags.has(tag)) {
                const nested = el.querySelector && el.querySelector("p, h1, h2, h3, h4, blockquote, pre");
                if (!nested) {
                    const raw = (el.textContent || "").trim();
                    const txt = tag === "PRE" ? raw : raw.replace(/\\s+/g, " ");
                    if (tag === "H1" || tag === "H2" || tag === "H3" || tag === "H4") {
                        if (txt.length >= 4) blocks.push("### " + txt);
                    } else if (txt.length >= 25) {
                        blocks.push(txt);
                    }
                    continue;
                }
            }
            if (el.shadowRoot) walk(el.shadowRoot);
            walk(el);
        }
    }

    if (document.body) walk(document.body);

    const pickMeta = (selectors) => {
        for (const sel of selectors) {
            const node = document.querySelector(sel);
            const val = node && (node.getAttribute("content") || "").trim();
            if (val) return val;
        }
        return "";
    };

    return {
        url: location.href,
        title: document.title || "",
        ogTitle: pickMeta(['meta[property="og:title"]', 'meta[name="og:title"]']),
        ogDescription: pickMeta(['meta[property="og:description"]', 'meta[name="description"]']),
        ogImage: pickMeta(['meta[property="og:image"]', 'meta[name="twitter:image"]', 'meta[name="twitter:image:src"]']),
        bodyText: ((document.body && document.body.innerText) || "").slice(0, 3000),
        blocks,
    };
}
"""


def _build_article_result(
    final_url: str,
    title: str,
    description: str,
    article_text: str,
    og_image: Optional[str],
    max_chars: int = 15000,
) -> Optional[Dict[str, Any]]:
    """统一构造并校验外链文章结果（长度 >= 200 且非拦截/报错页）。"""
    clean_body = clean_post_text(article_text)
    clean_title = clean_post_text(title)
    # 【保留过滤原因说明】外链无效页剔除与超长正文截断：
    # 1) 等价信息量少于 200 字符（英文 <200 字符或中文 <100 字）的网页通常为登录弹窗、Cookie 同意页、跳转短链或 403/404 拦截壳，非有效新闻正文，直接跳过避免污染原帖；
    # 2) 单篇外链最多保留 15000 字符（约合数千词深度长文），防止偶发抓取到巨型 API 文档/日志页面撑爆单帖存储与下游上下文。
    if _effective_text_len(clean_body) < 200:
        return None
    if _looks_like_blocked_or_error_page(clean_title, clean_body):
        return None
    if max_chars > 0 and len(clean_body) > max_chars:
        clean_body = clean_body[:max_chars].rstrip()

    resolved_img = str(og_image or "").strip() or None
    if resolved_img and not resolved_img.startswith(("http://", "https://")):
        resolved_img = urljoin(final_url, resolved_img)
    if resolved_img and resolved_img.lower().endswith((".svg", ".ico")):
        resolved_img = None

    return {
        "url": final_url,
        "title": clean_title,
        "description": clean_post_text(description),
        "text": clean_body,
        "og_image": resolved_img,
        "char_count": len(clean_body),
    }


def _looks_like_login_or_challenge_page(
    final_url: str,
    title: str = "",
    body: str = "",
    html_snippet: str = "",
) -> bool:
    """判定页面是否为登录墙、安全验证/CAPTCHA 或付费拦截页；命中后严禁无头渲染或写入。"""
    if _looks_like_blocked_or_error_page(title, body):
        return True
    sp = urlsplit(str(final_url or "").strip())
    host_low = sp.netloc.lower()
    bare_host = host_low.removeprefix("www.")
    path_low = sp.path.lower()

    if host_low.startswith(("passport.", "login.", "signin.", "auth.", "sec.")) or "bioc-static" in host_low:
        return True
    if any(path_low.startswith(p) for p in HEADLESS_URL_GATE_PREFIXES) or path_low.endswith(("/login", "/signin", "/ds_svcp.html")):
        return True
    if any(bare_host == d or bare_host.endswith("." + d) for d in HEADLESS_SKIP_HOSTS):
        return True

    sample_low = f"{title}\n{body[:2500]}\n{html_snippet[:10000]}".lower()
    return any(sig in sample_low for sig in HEADLESS_GATE_SIGNATURES)


def _looks_like_open_js_spa(
    raw_html: str,
    final_url: str,
    title: str = "",
    static_article_len: int = 0,
) -> bool:
    """仅在 HTTP 200、无任何反爬/登录/付费门禁、且静态解析偏薄的开放式 JS/SPA 页面返回 True。"""
    if len(raw_html) < 1200 or static_article_len >= 120:
        return False
    low = raw_html.lower()
    if "<script" not in low:
        return False
    if '"isaccessibleforfree":false' in low or '"isaccessibleforfree": false' in low:
        return False
    if _looks_like_login_or_challenge_page(final_url, title=title, html_snippet=raw_html[:10000]):
        return False
    if static_article_len < 60:
        return True
    head_slice = low[:40000]
    return any(
        tok in head_slice
        for tok in ('id="root"', "id='root'", 'id="app"', "id='app'", 'id="__next"', 'id="__nuxt"', "shadowroot", "<fluent-", "<entry-point", "window.__")
    )


def _to_playwright_proxy(proxies: Optional[Dict[str, str]]) -> Optional[Dict[str, str]]:
    if not proxies:
        return None
    raw = str(proxies.get("https") or proxies.get("http") or "").strip()
    if not raw:
        return None
    if raw.startswith("socks5h://"):
        raw = "socks5://" + raw[len("socks5h://"):]
    return {"server": raw}


def _launch_headless_chromium(p: Any, pw_proxy: Optional[Dict[str, str]] = None) -> Any:
    """优先使用系统 Chrome 无头模式（避免环境缺失 bundled headless shell 报错），逐级平滑回退。"""
    launch_kwargs: Dict[str, Any] = {
        "headless": True,
        "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"],
    }
    if pw_proxy:
        launch_kwargs["proxy"] = pw_proxy
    for channel in ("chrome", "msedge", None):
        try:
            kw = dict(launch_kwargs)
            if channel:
                kw["channel"] = channel
            return p.chromium.launch(**kw)
        except Exception:
            continue
    return None


def _fetch_articles_via_headless_browser(
    candidates: List[Dict[str, Any]],
    timeout_ms: int = 10000,
    max_chars: int = 15000,
    max_pages: int = 20,
) -> Dict[str, Dict[str, Any]]:
    """
    复用单实例无图模式 Chromium 批量提取开放式 JS/SPA/Shadow-DOM 外链正文。
    按代理配置分桶复用浏览器实例，屏蔽 image/media/font/stylesheet 资源，严禁尝试绕过任何验证码或登录页。
    """
    if sync_playwright is None or not candidates:
        return {}

    unique_cands: List[Dict[str, Any]] = []
    seen_orig = set()
    for c in candidates:
        orig = str(c.get("orig_url") or c.get("url") or "").strip()
        if not orig or orig in seen_orig:
            continue
        seen_orig.add(orig)
        unique_cands.append(c)
        if max_pages > 0 and len(unique_cands) >= max_pages:
            break

    if not unique_cands:
        return {}

    buckets: Dict[str, List[Dict[str, Any]]] = {}
    for c in unique_cands:
        pw_px = _to_playwright_proxy(c.get("proxies"))
        key = pw_px["server"] if pw_px else ""
        buckets.setdefault(key, []).append(c)

    results: Dict[str, Dict[str, Any]] = {}
    try:
        with sync_playwright() as p:
            for proxy_server, items in buckets.items():
                pw_px = {"server": proxy_server} if proxy_server else None
                browser = _launch_headless_chromium(p, pw_proxy=pw_px)
                if browser is None:
                    logger.debug("[外链提取] 无可用 Chromium 浏览器实例，跳过无头 SPA 回退")
                    continue
                try:
                    ctx = browser.new_context(viewport={"width": 1280, "height": 800}, locale="en-US")

                    def _block_heavy_assets(route):
                        if route.request.resource_type in ("image", "media", "font", "stylesheet"):
                            return route.abort()
                        return route.continue_()

                    ctx.route("**/*", _block_heavy_assets)
                    page = ctx.new_page()
                    page.set_default_timeout(timeout_ms)

                    for cand in items:
                        target_url = str(cand.get("url") or "").strip()
                        orig_url = str(cand.get("orig_url") or target_url).strip()
                        try:
                            resp = page.goto(target_url, wait_until="domcontentloaded", timeout=timeout_ms)
                            if resp is not None and resp.status >= 400:
                                continue
                            try:
                                page.wait_for_function(
                                    "() => Boolean(document.body && (document.body.innerText || '').trim().length >= 250)",
                                    timeout=3500,
                                )
                            except Exception:
                                pass
                            page.wait_for_timeout(300)
                            data = page.evaluate(_HEADLESS_DOM_EXTRACT_JS) or {}
                        except Exception as e:
                            logger.debug(f"[外链提取] 无头 SPA 渲染跳过 {target_url}: {e}")
                            continue

                        rendered_url = str(data.get("url") or target_url)
                        raw_title = str(data.get("title") or cand.get("title") or "")
                        body_sample = str(data.get("bodyText") or "")
                        if _looks_like_login_or_challenge_page(rendered_url, title=raw_title, body=body_sample):
                            continue

                        dedup_blocks: List[str] = []
                        seen_b = set()
                        for b in (data.get("blocks") or []):
                            sb = str(b or "").strip()
                            if sb and sb not in seen_b:
                                seen_b.add(sb)
                                dedup_blocks.append(sb)
                        if not dedup_blocks:
                            continue

                        title = str(data.get("ogTitle") or raw_title).strip()
                        desc = str(data.get("ogDescription") or cand.get("og_description") or "").strip()
                        og_img = str(data.get("ogImage") or cand.get("og_image") or "").strip()
                        art = _build_article_result(
                            final_url=rendered_url,
                            title=title,
                            description=desc,
                            article_text="\n\n".join(dedup_blocks),
                            og_image=og_img,
                            max_chars=max_chars,
                        )
                        if art:
                            results[orig_url] = art
                finally:
                    try:
                        browser.close()
                    except Exception:
                        pass
    except Exception as e:
        logger.debug(f"[外链提取] Playwright 运行异常，回退纯 HTTP 模式: {e}")

    return results


def _fetch_external_article_or_spa_candidate(
    url: str,
    timeout: int = 10,
    max_chars: int = 15000,
    proxies: Optional[Dict[str, str]] = None,
    fallback_proxies: Optional[Dict[str, str]] = None,
    _depth: int = 0,
    _visited: Optional[set] = None,
    _classify_transient: bool = False,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """
    统一链接分诊一步到位执行器（严格 <= MAX_LINK_HOPS 跳且防环路、100% 免登）：
    1) CoinDesk -> 直取官方 RSS 导语与封面（0 次 429 网页碰撞）；
    2) 华尔街见闻文章 -> 直取官方文章 JSON 接口；
    3) X 单条推文 -> 直取免登双镜像并在跳数允许时顺带解析推文附带外媒链接；
    4) WatcherGuru 警报页 -> 解包真实源链接继续路由；
    5) 开放普通网页 -> 自动判直连/代理 HTTP 提取，仅开放无门禁 JS/SPA 进批尾无头队列。
    """
    norm_u = str(url or "").strip()
    visited = set(_visited or ())
    if _depth > MAX_LINK_HOPS or not norm_u or norm_u in visited or not is_enrichable_link_url(norm_u):
        return None, None
    visited.add(norm_u)

    effective_proxies, effective_fallback = _resolve_proxies_for_url(norm_u, proxies, fallback_proxies)
    host_low = urlsplit(norm_u).netloc.lower()

    # 1. CoinDesk 网页已知 429 Vercel 验证，直接一步到位走官方公开 RSS
    if "coindesk.com" in host_low:
        rss_px = effective_proxies or effective_fallback or get_requests_proxies() or {}
        return _lookup_coindesk_official_rss(norm_u, timeout=timeout, proxies=rss_px), None

    # 2. 华尔街见闻具体文章链接直接走官方 JSON 接口
    m_wscn = _WSCN_ARTICLE_URL_RE.search(norm_u)
    if m_wscn:
        try:
            from platforms.harvesters.wallstreetcn_harvester import fetch_wallstreetcn_article_json
            w_art = fetch_wallstreetcn_article_json(m_wscn.group(1), proxies={}, timeout=timeout)
        except Exception as e:
            logger.debug(f"[外链提取] 华尔街见闻 JSON 直取异常 {norm_u}: {e}")
            w_art = None
        if w_art and str(w_art.get("text") or "").strip():
            body_w = clean_post_text(str(w_art["text"]))[:max_chars].rstrip()
            imgs_w = [u for u in (w_art.get("images") or []) if u]
            return {
                "url": str(w_art.get("url") or norm_u),
                "title": clean_post_text(str(w_art.get("title") or "")),
                "description": "",
                "text": body_w,
                "og_image": imgs_w[0] if imgs_w else None,
                "images": imgs_w,
                "char_count": len(body_w),
            }, None
        return None, None

    # 3. X/Twitter 具体推文状态链接直接走零账号双镜像（严格不碰小号），并在跳数内追一层外链
    if _X_STATUS_URL_RE.search(norm_u):
        x_px = effective_proxies or effective_fallback or get_requests_proxies() or {}
        tw = fetch_x_status_zero_auth(norm_u, timeout=min(int(timeout), 8), proxies=x_px)
        if not tw or not str(tw.get("text") or "").strip():
            return None, None
        imgs_x = [u for u in (tw.get("images") or []) if u]
        tw_res: Dict[str, Any] = {
            "url": norm_u,
            "title": "",
            "description": "",
            "text": str(tw["text"]).strip(),
            "og_image": imgs_x[0] if imgs_x else None,
            "images": imgs_x,
            "char_count": len(str(tw["text"]).strip()),
            "_merge_mode": "x_status",
            "embedded_external_url": tw.get("external_url"),
        }
        emb_u = str(tw.get("external_url") or "").strip()
        if emb_u and _depth < MAX_LINK_HOPS and emb_u not in visited and is_enrichable_link_url(emb_u):
            sub_art, _ = _fetch_external_article_or_spa_candidate(
                emb_u,
                timeout=timeout,
                max_chars=max_chars,
                proxies=proxies,
                fallback_proxies=fallback_proxies,
                _depth=_depth + 1,
                _visited=visited,
            )
            if sub_art and str(sub_art.get("text") or "").strip():
                tw_res["downstream_article"] = sub_art
        return tw_res, None

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7",
    }

    try:
        resp = _http_get_with_fallback(
            norm_u,
            headers=headers,
            proxies=effective_proxies,
            timeout=timeout,
            fallback_proxies=effective_fallback,
        )
    except Exception as e:
        logger.debug(f"[外链提取] 请求失败 {norm_u}: {e}")
        return (None, {"_transient_error": True}) if _classify_transient else (None, None)

    if resp is None:
        return (None, {"_transient_error": True}) if _classify_transient else (None, None)
    if resp.status_code != 200:
        if _classify_transient and resp.status_code >= 500:
            return None, {"_transient_error": True}
        return None, None

    ctype = str(resp.headers.get("content-type") or "").lower()
    if ctype and not any(t in ctype for t in ("text/html", "application/xhtml")):
        return None, None

    raw_content = getattr(resp, "content", None)
    resp_enc = str(getattr(resp, "encoding", None) or "").lower()
    if isinstance(raw_content, (bytes, bytearray)) and (not resp_enc or resp_enc in ("iso-8859-1", "latin-1", "latin1")):
        apparent = getattr(resp, "apparent_encoding", None) or "utf-8"
        try:
            raw_html = raw_content.decode(apparent, errors="replace")
        except Exception:
            raw_html = raw_content.decode("utf-8", errors="replace")
    else:
        raw_html = resp.text or ""
    if len(raw_html) < 250:
        return None, None

    final_url = str(getattr(resp, "url", None) or norm_u)
    extractor = _CleanArticleExtractor(base_url=final_url)
    try:
        extractor.feed(raw_html)
        extractor.close()
        extractor._flush_block()
    except Exception as e:
        logger.debug(f"[外链提取] HTML解析异常 {norm_u}: {e}")
        return None, None

    # 4. WatcherGuru 警报页内嵌原始报道链接 (`l.url="..."`) 时顺着原始信源继续路由（<= MAX_LINK_HOPS）
    if _depth < MAX_LINK_HOPS and "watcherguru.com/alert/" in final_url.lower():
        m_wg = _WATCHERGURU_SOURCE_RE.search(raw_html)
        if m_wg:
            src_u = html.unescape(m_wg.group(1)).strip()
            if src_u and "watcherguru.com" not in src_u.lower() and src_u not in visited and is_enrichable_link_url(src_u):
                downstream_art, downstream_cand = _fetch_external_article_or_spa_candidate(
                    src_u,
                    timeout=timeout,
                    max_chars=max_chars,
                    proxies=proxies,
                    fallback_proxies=fallback_proxies,
                    _depth=_depth + 1,
                    _visited=visited,
                    _classify_transient=_classify_transient,
                )
                if downstream_art:
                    if not downstream_art.get("og_image") and extractor.og_image:
                        downstream_art["og_image"] = extractor.og_image
                    return downstream_art, None
                if downstream_cand:
                    if downstream_cand.get("_transient_error"):
                        return None, downstream_cand
                    if not downstream_cand.get("og_image") and extractor.og_image:
                        downstream_cand["og_image"] = extractor.og_image
                    downstream_cand["orig_url"] = norm_u
                    return None, downstream_cand

    dedup_blocks: List[str] = []
    seen_b = set()
    for b in extractor.blocks:
        if b not in seen_b:
            seen_b.add(b)
            dedup_blocks.append(b)

    article_text = clean_post_text("\n\n".join(dedup_blocks))
    struct_title = ""
    struct_img = ""
    if _effective_text_len(article_text) < 200:
        struct_txt, struct_title, struct_img = _extract_structured_article_text(raw_html)
        if len(struct_txt) > len(article_text):
            article_text = struct_txt
    if not article_text and extractor.og_description and _effective_text_len(extractor.og_description) >= 200:
        article_text = clean_post_text(extractor.og_description)

    title = clean_post_text(extractor.og_title or struct_title or "".join(extractor.page_title_parts))
    art = _build_article_result(
        final_url=final_url,
        title=title,
        description=extractor.og_description,
        article_text=article_text,
        og_image=extractor.og_image or struct_img or None,
        max_chars=max_chars,
    )
    if art:
        return art, None

    if _looks_like_open_js_spa(raw_html, final_url, title=title, static_article_len=len(article_text)):
        return None, {
            "url": final_url,
            "orig_url": norm_u,
            "proxies": effective_proxies,
            "og_image": extractor.og_image or struct_img or "",
            "og_description": extractor.og_description,
            "title": title,
        }
    return None, None


def fetch_external_article(
    url: str,
    timeout: int = 10,
    max_chars: int = 15000,
    proxies: Optional[Dict[str, str]] = None,
    fallback_proxies: Optional[Dict[str, str]] = None,
    _depth: int = 0,
    allow_headless: bool = False,
) -> Optional[Dict[str, Any]]:
    """
    抓取单条外部网页链接或受支持跨平台详情链接，校验通过后返回结构化文章字典：
    `{"url": str, "title": str, "description": str, "text": str, "og_image": Optional[str], "char_count": int}`
    若非 200、非 HTML、疑似拦截页或有效正文不足 200 字符，安全返回 `None`。
    当 `allow_headless=True` 且遇到开放式 JS/SPA 页面时，自动使用无图模式 Chromium 渲染补全。
    """
    art, spa_cand = _fetch_external_article_or_spa_candidate(
        url,
        timeout=timeout,
        max_chars=max_chars,
        proxies=proxies,
        fallback_proxies=fallback_proxies,
        _depth=_depth,
    )
    if art:
        return art
    if allow_headless and spa_cand:
        rendered = _fetch_articles_via_headless_browser(
            [spa_cand],
            timeout_ms=max(int(timeout) * 1000, 8000),
            max_chars=max_chars,
            max_pages=1,
        )
        return rendered.get(url) or rendered.get(str(spa_cand.get("orig_url") or ""))
    return None


def _get_post_external_url(post: Dict[str, Any]) -> str:
    meta = post.get("metadata") or {}
    extra = meta.get("platform_extra") or {}
    candidates = [
        meta.get("external_url"),
        extra.get("external_url"),
        extra.get("x_status_url"),
    ]
    if str(post.get("source") or "").lower() != "x":
        page_url = str(meta.get("url") or "").strip()
        if _WSCN_ARTICLE_URL_RE.search(page_url) or _X_STATUS_URL_RE.search(page_url):
            candidates.append(page_url)

    for raw_cand in candidates:
        ext = str(raw_cand or "").strip()
        if ext and is_enrichable_link_url(ext):
            return ext
    return ""


EXTERNAL_TEXT_MARKER = "【原帖关联外链全文"


def _stamp_external_link_status(post: Dict[str, Any], status: str) -> None:
    now_ts = int(time.time())
    meta = post.setdefault("metadata", {})
    extra = meta.setdefault("platform_extra", {})
    if isinstance(extra, dict):
        extra["external_link_checked_at"] = now_ts
        extra["external_link_status"] = status
        if status == "ok":
            extra["external_link_enriched"] = True
            extra.pop("external_link_skip_retry", None)
    if status == "ok":
        meta["external_link_enriched"] = True


def _apply_article_to_post(
    post: Dict[str, Any],
    art: Dict[str, Any],
    attach_og_image_when_empty: bool = True,
) -> bool:
    """将结构化外链正文、X 推文补全或华尔街见闻长文幂等写入帖子标准结构。"""
    if not isinstance(art, dict):
        return False
    ext_text = str(art.get("text") or "").strip()[:10000]
    if not ext_text:
        return False

    content_obj = post.setdefault("content", {})
    cur_text = str(content_obj.get("text_content") or "").strip()
    media = post.setdefault("media", {})
    meta = post.setdefault("metadata", {})
    extra = meta.setdefault("platform_extra", {})
    has_video = bool(media.get("video_url") or int(media.get("video_duration") or 0) > 0)

    if art.get("_merge_mode") == "x_status":
        # 保留 TreeNews 原始作者前缀（如 `Solana (@solana): ...`），并合并完整正文与 `[引用 @...]`
        if ":" in cur_text and cur_text.split(":", 1)[0].endswith(")"):
            prefix = cur_text.split(":", 1)[0].strip()
            merged = f"{prefix}: {ext_text}"
        elif cur_text and cur_text not in ext_text and ext_text not in cur_text:
            merged = f"{cur_text}\n\n【关联 X 推文】\n{ext_text}".strip()
        else:
            merged = ext_text
        if len(merged) > len(cur_text) or "[引用 @" in merged:
            content_obj["text_content"] = merged

        if attach_og_image_when_empty and not has_video:
            cur_imgs = list(media.get("images") or [])
            for im in art.get("images") or []:
                if im and im not in cur_imgs:
                    cur_imgs.append(im)
            if cur_imgs:
                media["images"] = cur_imgs
                media["cover_image"] = media.get("cover_image") or cur_imgs[0]

        emb_u = str(art.get("embedded_external_url") or "").strip()
        if emb_u and isinstance(extra, dict) and not extra.get("external_url"):
            extra["external_url"] = emb_u

        _stamp_external_link_status(post, "ok")
        sub_art = art.get("downstream_article")
        if isinstance(sub_art, dict):
            _apply_article_to_post(post, sub_art, attach_og_image_when_empty=attach_og_image_when_empty)
        return True

    ext_title = str(art.get("title") or "").strip()
    domain = urlparse(str(art.get("url") or "")).netloc.lower().removeprefix("www.")
    header = (
        f"{EXTERNAL_TEXT_MARKER} | 标题: {ext_title} | 来源: {domain}】"
        if ext_title
        else f"{EXTERNAL_TEXT_MARKER} | 来源: {domain}】"
    )
    if EXTERNAL_TEXT_MARKER not in cur_text:
        content_obj["text_content"] = f"{cur_text}\n\n{header}\n{ext_text}".strip() if cur_text else f"{header}\n{ext_text}"

    _stamp_external_link_status(post, "ok")

    # 若原帖无主帖图片且非视频帖，将真实外链附图 / og:image 纳入 media.images 以便统一按 dHash 下载落地
    extra_imgs = [u for u in (art.get("images") or []) if u]
    og_img = art.get("og_image")
    if attach_og_image_when_empty and not has_video and not (media.get("images") or []):
        chosen_imgs = extra_imgs if extra_imgs else ([og_img] if og_img else [])
        if chosen_imgs:
            media["images"] = chosen_imgs
            media["cover_image"] = chosen_imgs[0]
            meta["og_image_url"] = chosen_imgs[0]
            if isinstance(extra, dict):
                extra["og_image_url"] = chosen_imgs[0]
    return True


def enrich_posts_with_external_articles(
    posts: List[Dict[str, Any]],
    max_workers: int = 8,
    timeout: int = 10,
    attach_og_image_when_empty: bool = True,
    proxies: Optional[Dict[str, str]] = None,
    fallback_proxies: Optional[Dict[str, str]] = None,
    enable_headless_fallback: bool = True,
    max_headless_per_batch: int = 20,
) -> int:
    """
    统一外链分诊与批量并发富化唯一入口：
    - 支持通用新闻/博客网页、X 单条推文零认证补全、华尔街见闻官方 JSON、CoinDesk 官方 RSS 一步直达、WatcherGuru 追踪（<=2跳）；
    - 对静态 HTTP 返回 200 但仅含 JS/SPA/Shadow-DOM 壳子的开放页面，在批次末尾复用单实例 Chromium 无图模式补全渲染；
    - 为未能补全的死链打上 `external_link_status="failed_or_empty"` 时间戳，供下游 24h 冷却跳过。
    返回成功补全外链正文的帖子篇数。
    """
    if not posts:
        return 0

    targets: List[Tuple[Dict[str, Any], str]] = []
    for p in posts:
        if not isinstance(p, dict):
            continue
        meta = p.setdefault("metadata", {})
        extra = meta.get("platform_extra") or {}
        cur_txt = str((p.get("content") or {}).get("text_content") or "")
        if EXTERNAL_TEXT_MARKER in cur_txt or meta.get("external_link_enriched") or extra.get("external_link_enriched"):
            continue
        if extra.get("external_link_skip_retry"):
            continue
        ext_url = _get_post_external_url(p)
        if ext_url:
            targets.append((p, ext_url))

    if not targets:
        return 0

    enriched_count = 0
    enriched_posts = set()
    skip_stamp_posts = set()
    headless_queue: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(targets)))) as pool:
        fut_map = {
            pool.submit(
                _fetch_external_article_or_spa_candidate,
                ext_url,
                timeout=timeout,
                proxies=proxies,
                fallback_proxies=fallback_proxies,
                _classify_transient=True,
            ): p
            for p, ext_url in targets
        }
        for fut in as_completed(fut_map):
            post = fut_map[fut]
            try:
                art, spa_cand = fut.result()
            except Exception:
                art, spa_cand = None, {"_transient_error": True}
            if art:
                if _apply_article_to_post(post, art, attach_og_image_when_empty=attach_og_image_when_empty):
                    enriched_count += 1
                    enriched_posts.add(id(post))
            elif isinstance(spa_cand, dict) and spa_cand.get("_transient_error"):
                # 【保留过滤原因说明】瞬时网络/超时或 5xx 故障不打 24h failed_or_empty 冷却，保留下轮重试机会。
                skip_stamp_posts.add(id(post))
            elif enable_headless_fallback and spa_cand:
                headless_queue.append((post, spa_cand))

    if enable_headless_fallback and headless_queue and max_headless_per_batch != 0:
        if max_headless_per_batch > 0 and len(headless_queue) > max_headless_per_batch:
            run_headless_queue = headless_queue[:max_headless_per_batch]
            # 【保留过滤原因说明】超出单批无头渲染配额的候选尚未实际尝试，不打 24h failed_or_empty 冷却，留待后续轮次补全。
            for overflow_post, _ in headless_queue[max_headless_per_batch:]:
                skip_stamp_posts.add(id(overflow_post))
        else:
            run_headless_queue = headless_queue

        rendered_map = _fetch_articles_via_headless_browser(
            [cand for _, cand in run_headless_queue],
            timeout_ms=max(int(timeout) * 1000, 12000),
            max_pages=max_headless_per_batch,
        )
        for post, cand in run_headless_queue:
            orig_u = str(cand.get("orig_url") or cand.get("url") or "")
            art = rendered_map.get(orig_u)
            if art and _apply_article_to_post(post, art, attach_og_image_when_empty=attach_og_image_when_empty):
                enriched_count += 1
                enriched_posts.add(id(post))

    for post, _ in targets:
        if id(post) not in enriched_posts and id(post) not in skip_stamp_posts:
            _stamp_external_link_status(post, "failed_or_empty")

    return enriched_count
