# -*- coding: utf-8 -*-
"""
小红书（Web 端）纯动作引擎与统一契约解析器 (`platforms/xhs_actions.py`)
=======================================================================
职责单一、完全去耦：
1. 纯解析工具（无浏览器副作用）：URL/`xsec_token` 解析、中文相对/绝对时间文本换算、
   搜索卡片/SSR 详情/评论树扁平化（顶层 `parent_id=note_id`、楼中楼 `parent_id=主评ID`）、
   风控/掉线检测、`to_standard_post` 转为全平台统一 Schema。
2. 7 大浏览器原子动作（`XhsClient`）：
   - `open_for_login`        : 弹出有头 Chrome 等待扫码并持久化目录
   - `check_account_status`  : 检查在线态（含 SSR 页 Cookie 兜底）与风控拦截
   - `fetch_explore_feed`    : 拉取发现页（`/explore`）算法推荐卡片列表
   - `search_notes`          : 关键词搜索（尾斜杠 URL、v1/v2 接口监听、xsec_token DOM 兜底）
   - `get_note_detail` / `get_note_details_batch` : 单会话复用读取完整正文、发布时间、IP属地与评论区
   - `post_comment`          : 发主评论或指定评论楼中楼回复（支持 dry_run；图评不支持时 Fail-Closed）
   - `verify_comment_visible`: 无痕或独立观察号验证评论公开存活及点赞/追问信号
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import logging
import os
from pathlib import Path
import random
import re
import sys
import time
from typing import Any, Callable, Dict, Generator, List, Optional, Sequence, Tuple, Union
from urllib.parse import parse_qs, quote, urlencode, urlparse

if os.name == "nt":
    import winreg
else:
    winreg = None  # type: ignore[assignment]

try:
    from patchright.sync_api import sync_playwright  # type: ignore[import-not-found]
except ImportError:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        sync_playwright = None  # type: ignore[assignment]

from common.common_utils import (
    PLATFORM_XIAOHONGSHU,
    create_standard_post_schema,
    safe_int,
)

logger = logging.getLogger(__name__)
from common.post_utils import assert_not_x_myself_dir
from platforms.playwright_base import UserDataDirLockTimeoutError, _user_data_dir_lock

BJ_TZ = timezone(timedelta(hours=8))

XHS_EXPLORE_URL = "https://www.xiaohongshu.com/explore"
XHS_SEARCH_URL = "https://www.xiaohongshu.com/search_result/"

_HEX_ID_RE = re.compile(r"^[0-9a-fA-F]{24}$")
_EXPLORE_PATH_RE = re.compile(r"/(?:explore|discovery/item|search_result)/([0-9a-fA-F]{24})")
_COUNT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*([万wW千kK]?)")

_RISK_API_CODES = frozenset({300011, 300012, 300013})
_COMMERCIAL_HINT_KEYWORDS = ("#广告", "#商业合作", "#好物推荐官", "品牌合作", "商单")

_DEFAULT_DESKTOP_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/134.0.0.0 Safari/537.36"
)
_DEFAULT_HEADLESS_VIEWPORT = {"width": 1440, "height": 900}
_RESOLVED_DESKTOP_UA: Optional[str] = None


# ==============================================================================
# 一、共享浏览器会话工具（复用 playwright_base 目录锁，默认关闭系统代理防跳国际版）
# ==============================================================================


class XhsLockTimeoutError(TimeoutError):
    """等待小红书浏览器目录锁超时。"""


def normalize_xhs_user_data_dir(user_data_dir: Union[str, Path]) -> Path:
    raw = str(user_data_dir or "").strip()
    if not raw:
        raise ValueError("user_data_dir 不能为空，请传入小红书浏览器凭证目录路径")
    assert_not_x_myself_dir(raw, context="xhs_actions")
    return Path(raw).expanduser().resolve()


def resolve_desktop_user_agent() -> str:
    global _RESOLVED_DESKTOP_UA
    if _RESOLVED_DESKTOP_UA:
        return _RESOLVED_DESKTOP_UA
    major = ""
    if os.name == "nt" and winreg is not None:
        for hive in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
            for subkey in (
                r"Software\Google\Chrome\BLBeacon",
                r"SOFTWARE\Wow6432Node\Google\Chrome\BLBeacon",
            ):
                try:
                    with winreg.OpenKey(hive, subkey) as key:
                        ver, _ = winreg.QueryValueEx(key, "version")
                        m = re.match(r"(\d+)\.", str(ver or ""))
                        if m:
                            major = m.group(1)
                            break
                except OSError:
                    continue
            if major:
                break
    _RESOLVED_DESKTOP_UA = (
        f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        f"AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{major}.0.0.0 Safari/537.36"
        if major
        else _DEFAULT_DESKTOP_UA
    )
    return _RESOLVED_DESKTOP_UA


def _build_launch_args(headless: bool, no_proxy: bool = True) -> List[str]:
    args = ["--disable-blink-features=AutomationControlled"]
    if no_proxy:
        args.append("--no-proxy-server")
    if headless:
        args.extend(
            [
                "--headless=new",
                "--disable-dev-shm-usage",
                "--js-flags=--max-old-space-size=512",
            ]
        )
    else:
        args.extend(["--start-maximized", "--window-position=0,0"])
    return args


def _require_sync_playwright():
    if sync_playwright is None:
        raise RuntimeError("未检测到 patchright 或 playwright，请先安装浏览器自动化依赖")
    return sync_playwright


@contextmanager
def open_xhs_persistent_page(
    user_data_dir: Union[str, Path],
    headless: bool = False,
    lock_timeout_sec: float = 90.0,
    no_proxy: bool = True,
) -> Generator[Tuple[Any, Any], None, None]:
    """打开挂载指定持久化浏览器目录的页面（复用跨进程目录锁，退出确定性释放）。"""
    sp = _require_sync_playwright()
    resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
    resolved_dir.mkdir(parents=True, exist_ok=True)

    try:
        with _user_data_dir_lock(str(resolved_dir), timeout=max(1.0, float(lock_timeout_sec))):
            pw = sp().start()
            context = None
            try:
                kwargs: Dict[str, Any] = {
                    "channel": "chrome",
                    "user_data_dir": str(resolved_dir),
                    "headless": headless,
                    "args": _build_launch_args(headless=headless, no_proxy=no_proxy),
                    "ignore_default_args": ["--enable-automation"],
                }
                if headless:
                    kwargs["viewport"] = dict(_DEFAULT_HEADLESS_VIEWPORT)
                    kwargs["user_agent"] = resolve_desktop_user_agent()
                else:
                    kwargs["no_viewport"] = True

                context = pw.chromium.launch_persistent_context(**kwargs)
                page = context.pages[0] if context.pages else context.new_page()
                yield context, page
            finally:
                if context is not None:
                    try:
                        context.close()
                    except Exception:
                        pass
                try:
                    pw.stop()
                except Exception:
                    pass
    except UserDataDirLockTimeoutError as exc:
        raise XhsLockTimeoutError(str(exc)) from exc


@contextmanager
def open_xhs_ephemeral_page(
    headless: bool = True,
    no_proxy: bool = True,
) -> Generator[Tuple[Any, Any], None, None]:
    """打开纯内存无痕临时浏览器页面（不读写任何账号凭证，供第三方公开验存）。"""
    sp = _require_sync_playwright()
    pw = sp().start()
    browser = None
    context = None
    try:
        browser = pw.chromium.launch(
            channel="chrome",
            headless=headless,
            args=_build_launch_args(headless=headless, no_proxy=no_proxy),
            ignore_default_args=["--enable-automation"],
        )
        context = browser.new_context(
            user_agent=resolve_desktop_user_agent(),
            viewport=dict(_DEFAULT_HEADLESS_VIEWPORT),
        )
        page = context.new_page()
        yield context, page
    finally:
        if context is not None:
            try:
                context.close()
            except Exception:
                pass
        if browser is not None:
            try:
                browser.close()
            except Exception:
                pass
        try:
            pw.stop()
        except Exception:
            pass


def human_pause(min_sec: float = 0.4, max_sec: float = 1.2) -> None:
    low = max(0.05, float(min_sec))
    high = max(low, float(max_sec))
    time.sleep(random.uniform(low, high))


def human_type(page: Any, locator: Any, text: str) -> None:
    locator.click()
    human_pause(0.15, 0.35)
    for ch in text:
        page.keyboard.type(ch, delay=random.randint(35, 110))
        if ch in ("，", "。", "！", "？", ",", ".", "\n"):
            time.sleep(random.uniform(0.08, 0.22))


def human_type_text(page: Any, text: str) -> None:
    """向当前已聚焦元素逐字自然输入文本（无额外点击）。"""
    for ch in str(text or ""):
        page.keyboard.type(ch, delay=random.randint(45, 120))
        if ch in ("，", "。", "！", "？", ",", ".", "\n"):
            time.sleep(random.uniform(0.12, 0.28))


def human_click_locator(page: Any, locator: Any, timeout_ms: int = 5000) -> None:
    """模拟真实桌面鼠标移动并点击元素内部安全可见坐标（居中避让顶部吸顶栏，被遮挡时自动兜底）。"""
    if hasattr(locator, "wait_for"):
        locator.wait_for(state="visible", timeout=timeout_ms)
    try:
        if hasattr(locator, "evaluate"):
            locator.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
        elif hasattr(locator, "scroll_into_view_if_needed"):
            locator.scroll_into_view_if_needed(timeout=min(timeout_ms, 3000))
    except Exception:
        try:
            if hasattr(locator, "scroll_into_view_if_needed"):
                locator.scroll_into_view_if_needed(timeout=min(timeout_ms, 3000))
        except Exception:
            pass
    human_pause(0.12, 0.25)
    box = None
    try:
        if hasattr(locator, "bounding_box"):
            box = locator.bounding_box()
    except Exception:
        box = None
    mouse = getattr(page, "mouse", None)
    if (
        isinstance(box, dict)
        and mouse is not None
        and float(box.get("width", 0) or 0) > 2
        and float(box.get("height", 0) or 0) > 2
    ):
        vp_h = 900.0
        try:
            if hasattr(page, "evaluate"):
                raw_vh = page.evaluate("() => window.innerHeight || 900")
                if isinstance(raw_vh, (int, float)) and float(raw_vh) > 100:
                    vp_h = float(raw_vh)
        except Exception:
            vp_h = 900.0
        top_y = float(box["y"])
        bot_y = top_y + float(box["height"])
        if top_y < 120.0 and bot_y > 140.0:
            top_y = 120.0
        bot_y = min(bot_y, vp_h - 10.0)
        tx = float(box["x"]) + float(box["width"]) * random.uniform(0.25, 0.75)
        ty = top_y + max(2.0, bot_y - top_y) * random.uniform(0.25, 0.75)
        hit_ok = True
        try:
            if hasattr(locator, "evaluate"):
                raw_hit = locator.evaluate(
                    """(el, pt) => {
                        const hit = document.elementFromPoint(pt.x, pt.y);
                        if (!hit) return true;
                        const card = el.closest('section.note-item') || el;
                        return hit === el || el.contains(hit) || hit.contains(el) || card.contains(hit);
                    }""",
                    {"x": tx, "y": ty},
                )
                if isinstance(raw_hit, bool):
                    hit_ok = raw_hit
        except Exception:
            hit_ok = True
        if hit_ok and 0.0 < ty < vp_h:
            mouse.move(tx, ty, steps=random.randint(6, 14))
            time.sleep(random.uniform(0.06, 0.15))
            mouse.down()
            time.sleep(random.uniform(0.04, 0.11))
            mouse.up()
            return
    try:
        locator.click(timeout=timeout_ms)
    except TypeError:
        locator.click()


def human_wheel_in_box(
    page: Any,
    box: Optional[Dict[str, Any]],
    *,
    rounds: int = 1,
    dy_range: Tuple[int, int] = (320, 520),
    pause_range: Tuple[float, float] = (0.5, 1.1),
) -> bool:
    """将鼠标移入目标容器区域后执行分段滚轮滚动，触发原生滚动与分页加载。"""
    mouse = getattr(page, "mouse", None)
    if mouse is None:
        return False
    if (
        isinstance(box, dict)
        and float(box.get("width", 0) or 0) > 10
        and float(box.get("height", 0) or 0) > 10
    ):
        tx = float(box["x"]) + float(box["width"]) * random.uniform(0.3, 0.7)
        ty = float(box["y"]) + float(box["height"]) * random.uniform(0.3, 0.7)
        mouse.move(tx, ty, steps=random.randint(5, 10))
        time.sleep(random.uniform(0.08, 0.2))
    lo, hi = int(dy_range[0]), int(dy_range[1])
    if lo > hi:
        lo, hi = hi, lo
    for _ in range(max(1, int(rounds))):
        mouse.wheel(0, random.randint(lo, hi))
        human_pause(*pause_range)
    return True


def _build_session_launch_args(headless: bool, no_proxy: bool = True) -> List[str]:
    args = [
        "--disable-blink-features=AutomationControlled",
        "--disable-restore-session-state",
        "--no-default-browser-check",
        "--mute-audio",
    ]
    if no_proxy:
        args.append("--no-proxy-server")
    if headless:
        args.append("--headless=new")
    else:
        args.append("--window-size=1440,900")
    return args


def _session_ignore_default_args() -> List[str]:
    if os.name == "nt" or sys.platform == "darwin":
        return ["--enable-automation", "--no-sandbox", "--disable-infobars"]
    return ["--enable-automation"]


# ==============================================================================
# 二、纯函数解析器（无浏览器副作用）
# ==============================================================================


def parse_xhs_note_url(url_or_id: str) -> Tuple[str, str, str]:
    """从笔记 URL 或纯 24 位 hex ID 提取 `(note_id, xsec_token, xsec_source)`。"""
    raw = str(url_or_id or "").strip()
    if not raw:
        return "", "", ""
    if _HEX_ID_RE.fullmatch(raw):
        return raw, "", ""

    parsed = urlparse(raw)
    match = _EXPLORE_PATH_RE.search(parsed.path or "")
    note_id = match.group(1) if match else ""
    qs = parse_qs(parsed.query or "", keep_blank_values=False)
    xsec_token = str((qs.get("xsec_token") or [""])[0]).strip()
    xsec_source = str((qs.get("xsec_source") or [""])[0]).strip()
    return note_id, xsec_token, xsec_source


def build_xhs_note_url(
    note_id: str,
    xsec_token: str = "",
    xsec_source: str = "pc_search",
) -> str:
    clean_id = str(note_id or "").strip()
    if not clean_id:
        return ""
    base = f"{XHS_EXPLORE_URL}/{clean_id}"
    params: Dict[str, str] = {}
    if xsec_token:
        params["xsec_token"] = str(xsec_token)
    if xsec_source:
        params["xsec_source"] = str(xsec_source)
    return f"{base}?{urlencode(params)}" if params else base


def parse_xhs_count(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))
    text = str(value).strip().replace(",", "")
    if not text:
        return 0
    m = _COUNT_RE.search(text)
    if not m:
        return 0
    num = float(m.group(1))
    unit = m.group(2).lower()
    if unit in ("万", "w"):
        num *= 10000
    elif unit in ("千", "k"):
        num *= 1000
    return max(0, int(num))


def parse_xhs_date_text(text: str, now_ts: Optional[int] = None) -> Tuple[int, str]:
    """
    将小红书详情页底部的中文时间+归属地文本解析为 `(UTC 秒级时间戳, IP属地)`。
    示例：`"编辑于 昨天 13:04 河南"` / `"3天前 广东"` / `"2026-11-28 北京"` / `"03-12"`。
    若完全无法解析出日期时间，返回 `(0, ip_location)`，绝不捏造当前时间。
    """
    raw = str(text or "").strip()
    if not raw:
        return 0, ""

    cleaned = re.sub(r"^编辑于\s*", "", raw).strip()
    ref_ts = int(now_ts if now_ts is not None else time.time())
    now_dt = datetime.fromtimestamp(ref_ts, tz=BJ_TZ)

    def _split_ip(tail: str) -> str:
        t = re.sub(r"\s+", " ", str(tail or "")).strip(" ·|")
        return t[:24] if t else ""

    if cleaned.startswith("刚刚"):
        return ref_ts, _split_ip(cleaned[2:])

    m = re.match(r"^(\d+)\s*分钟前(?:\s+(.*))?$", cleaned)
    if m:
        return max(0, ref_ts - int(m.group(1)) * 60), _split_ip(m.group(2) or "")

    m = re.match(r"^(\d+)\s*小时前(?:\s+(.*))?$", cleaned)
    if m:
        return max(0, ref_ts - int(m.group(1)) * 3600), _split_ip(m.group(2) or "")

    m = re.match(r"^(\d+)\s*天前(?:\s+(.*))?$", cleaned)
    if m:
        return max(0, ref_ts - int(m.group(1)) * 86400), _split_ip(m.group(2) or "")

    m = re.match(r"^(今天|昨天|前天)\s*(\d{1,2}):(\d{2})(?:\s+(.*))?$", cleaned)
    if m:
        day_offset = {"今天": 0, "昨天": 1, "前天": 2}[m.group(1)]
        hh, mm = int(m.group(2)), int(m.group(3))
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            target_day = (now_dt - timedelta(days=day_offset)).replace(
                hour=hh, minute=mm, second=0, microsecond=0
            )
            return int(target_day.timestamp()), _split_ip(m.group(4) or "")

    m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})(?:\s+(\d{1,2}):(\d{2}))?(?:\s+(.*))?$", cleaned)
    if m:
        yyyy, mo, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh = int(m.group(4)) if m.group(4) is not None else 0
        mm = int(m.group(5)) if m.group(5) is not None else 0
        try:
            dt = datetime(yyyy, mo, dd, hh, mm, 0, tzinfo=BJ_TZ)
            return int(dt.timestamp()), _split_ip(m.group(6) or "")
        except ValueError:
            return 0, ""

    m = re.match(r"^(\d{1,2})-(\d{1,2})(?:\s+(\d{1,2}):(\d{2}))?(?:\s+(.*))?$", cleaned)
    if m:
        mo, dd = int(m.group(1)), int(m.group(2))
        hh = int(m.group(3)) if m.group(3) is not None else 0
        mm = int(m.group(4)) if m.group(4) is not None else 0
        try:
            dt = datetime(now_dt.year, mo, dd, hh, mm, 0, tzinfo=BJ_TZ)
            if dt > now_dt + timedelta(days=1):
                dt = datetime(now_dt.year - 1, mo, dd, hh, mm, 0, tzinfo=BJ_TZ)
            return int(dt.timestamp()), _split_ip(m.group(5) or "")
        except ValueError:
            return 0, ""

    return 0, ""


def _map_note_type(raw_type: Any) -> str:
    val = str(raw_type or "").strip().lower()
    if val in ("normal", "image", "图文"):
        return "image"
    if val in ("video", "视频"):
        return "video"
    return "unknown"


def _extract_publish_time_text(card: Dict[str, Any]) -> str:
    for tag in card.get("corner_tag_info") or []:
        if isinstance(tag, dict) and tag.get("type") == "publish_time" and tag.get("text"):
            return str(tag["text"]).strip()
    return ""


def _extract_image_urls(image_list: Any) -> List[str]:
    urls: List[str] = []
    if not isinstance(image_list, list):
        return urls
    for img in image_list:
        if not isinstance(img, dict):
            continue
        url = str(img.get("url_default") or img.get("url_pre") or img.get("url") or "").strip()
        if not url:
            info_list = img.get("info_list")
            if isinstance(info_list, list):
                for entry in info_list:
                    if isinstance(entry, dict) and entry.get("url"):
                        url = str(entry["url"]).strip()
                        if str(entry.get("image_scene") or "").upper() == "WB_DFT":
                            break
        if url and url not in urls:
            urls.append(url)
    return urls


def _extract_tags(tag_list: Any) -> List[str]:
    tags: List[str] = []
    if not isinstance(tag_list, list):
        return tags
    for tag in tag_list:
        if isinstance(tag, dict) and tag.get("name"):
            name = str(tag["name"]).strip()
            if name and name not in tags:
                tags.append(name)
        elif isinstance(tag, str) and tag.strip():
            name = tag.strip()
            if name not in tags:
                tags.append(name)
    return tags


def _detect_commercial_hint(card: Dict[str, Any], desc: str, tags: List[str]) -> bool:
    if any(card.get(k) for k in ("goods_info", "goods_list", "shop_info", "interact_tag", "commercial_info")):
        return True
    combined = f"{desc} {' '.join(tags)}"
    return any(kw in combined for kw in _COMMERCIAL_HINT_KEYWORDS)


def parse_xhs_search_items(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """解析 `/api/sns/web/v1|v2/search/notes` JSON 为原始笔记摘要字典列表。"""
    data = payload.get("data") if isinstance(payload, dict) else None
    raw_items = (data or {}).get("items") if isinstance(data, dict) else None
    if not isinstance(raw_items, list):
        return []

    results: List[Dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        model_type = str(item.get("model_type") or "note").strip().lower()
        # 【保留过滤原因说明】search/notes 会混入推荐词卡（rec_query）或热搜专题卡，并非可阅读回复的笔记，跳过。
        if model_type and model_type != "note":
            continue
        note_id = str(item.get("id") or "").strip()
        card = item.get("note_card")
        if not note_id or not isinstance(card, dict):
            continue

        xsec_token = str(item.get("xsec_token") or card.get("xsec_token") or "").strip()
        xsec_source = "pc_search"
        user = card.get("user") if isinstance(card.get("user"), dict) else {}
        interact = card.get("interact_info") if isinstance(card.get("interact_info"), dict) else {}
        cover = card.get("cover") if isinstance(card.get("cover"), dict) else {}

        cover_url = str(cover.get("url_default") or cover.get("url_pre") or cover.get("url") or "").strip()
        if not cover_url:
            info_list = cover.get("info_list")
            if isinstance(info_list, list) and info_list and isinstance(info_list[0], dict):
                cover_url = str(info_list[0].get("url") or "").strip()

        pub_text = _extract_publish_time_text(card)
        pub_ts, _ = parse_xhs_date_text(pub_text)
        results.append(
            {
                "note_id": note_id,
                "note_url": build_xhs_note_url(note_id, xsec_token=xsec_token, xsec_source=xsec_source),
                "xsec_token": xsec_token,
                "xsec_source": xsec_source,
                "title": str(card.get("display_title") or card.get("title") or "").strip(),
                "desc": "",
                "note_type": _map_note_type(card.get("type")),
                "author_id": str(user.get("user_id") or user.get("id") or "").strip(),
                "author_name": str(user.get("nickname") or user.get("nick_name") or "").strip(),
                "images": [cover_url] if cover_url else [],
                "tags": [],
                "liked_count": parse_xhs_count(interact.get("liked_count")),
                "collected_count": parse_xhs_count(interact.get("collected_count")),
                "comment_count": parse_xhs_count(interact.get("comment_count")),
                "share_count": 0,
                "publish_time": pub_ts,
                "publish_time_text": pub_text,
                "ip_location": "",
                "is_commercial": False,
                "comments": [],
            }
        )
    return results


def parse_xhs_note_detail(payload: Dict[str, Any], note_url: str = "") -> Optional[Dict[str, Any]]:
    """兼容解析 `/api/sns/web/v1/feed` JSON 或 `window.__INITIAL_STATE__` 中的笔记详情。"""
    if not isinstance(payload, dict):
        return None

    card: Optional[Dict[str, Any]] = None
    item_id = ""
    item_xsec_token = ""

    data = payload.get("data")
    if isinstance(data, dict) and isinstance(data.get("items"), list) and data["items"]:
        first = data["items"][0]
        if isinstance(first, dict) and isinstance(first.get("note_card"), dict):
            card = first["note_card"]
            item_id = str(first.get("id") or card.get("note_id") or "").strip()
            item_xsec_token = str(first.get("xsec_token") or card.get("xsec_token") or "").strip()

    if card is None:
        note_section = payload.get("note") if isinstance(payload.get("note"), dict) else payload
        detail_map = note_section.get("noteDetailMap") if isinstance(note_section, dict) else None
        if isinstance(detail_map, dict):
            target_id, url_token, _ = parse_xhs_note_url(note_url)
            entry = detail_map.get(target_id) if target_id else None
            if not isinstance(entry, dict):
                for key, val in detail_map.items():
                    if isinstance(val, dict) and isinstance(val.get("note"), dict) and val["note"].get("noteId"):
                        entry = val
                        item_id = str(key)
                        break
            if isinstance(entry, dict) and isinstance(entry.get("note"), dict):
                raw_note = entry["note"]
                item_id = str(raw_note.get("noteId") or item_id or target_id).strip()
                item_xsec_token = str(raw_note.get("xsecToken") or url_token).strip()
                card = {
                    "note_id": item_id,
                    "title": raw_note.get("title") or "",
                    "desc": raw_note.get("desc") or "",
                    "type": raw_note.get("type") or "",
                    "user": raw_note.get("user") or {},
                    "image_list": raw_note.get("imageList") or [],
                    "tag_list": raw_note.get("tagList") or [],
                    "interact_info": raw_note.get("interactInfo") or {},
                    "time": raw_note.get("time") or 0,
                    "ip_location": raw_note.get("ipLocation") or "",
                }

    if not isinstance(card, dict):
        return None

    url_id, url_token, url_source = parse_xhs_note_url(note_url)
    note_id = str(item_id or card.get("note_id") or url_id).strip()
    xsec_token = str(item_xsec_token or url_token).strip()
    if not note_id:
        return None

    user = card.get("user") if isinstance(card.get("user"), dict) else {}
    interact = card.get("interact_info") if isinstance(card.get("interact_info"), dict) else {}
    desc = str(card.get("desc") or "").strip()
    tags = _extract_tags(card.get("tag_list"))

    resolved_url = (
        note_url.strip()
        if note_url.strip()
        else build_xhs_note_url(note_id, xsec_token=xsec_token, xsec_source=url_source or "pc_search")
    )
    if xsec_token and "xsec_token=" not in resolved_url:
        resolved_url = build_xhs_note_url(note_id, xsec_token=xsec_token, xsec_source=url_source or "pc_search")

    pub_ms = safe_int(card.get("time"), 0)
    pub_sec = int(pub_ms // 1000) if pub_ms > 10_000_000_000 else int(pub_ms)
    return {
        "note_id": note_id,
        "note_url": resolved_url,
        "xsec_token": xsec_token,
        "xsec_source": url_source or "pc_search",
        "title": str(card.get("title") or card.get("display_title") or "").strip(),
        "desc": desc,
        "note_type": _map_note_type(card.get("type")),
        "author_id": str(user.get("user_id") or user.get("userId") or "").strip(),
        "author_name": str(user.get("nickname") or user.get("nickName") or "").strip(),
        "images": _extract_image_urls(card.get("image_list")),
        "tags": tags,
        "liked_count": parse_xhs_count(interact.get("liked_count") or interact.get("likedCount")),
        "collected_count": parse_xhs_count(interact.get("collected_count") or interact.get("collectedCount")),
        "comment_count": parse_xhs_count(interact.get("comment_count") or interact.get("commentCount")),
        "share_count": parse_xhs_count(interact.get("share_count") or interact.get("shareCount")),
        "publish_time": pub_sec,
        "publish_time_text": "",
        "ip_location": str(card.get("ip_location") or "").strip(),
        "is_commercial": _detect_commercial_hint(card, desc, tags),
        "comments": [],
    }


def _flatten_xhs_comment(
    raw: Dict[str, Any],
    *,
    note_id: str,
    root_parent_id: str = "",
) -> List[Dict[str, Any]]:
    """
    展开小红书主评 + 楼中楼子评论为与 `ai_content_pipeline` 100% 对齐的标准评论字典：
    - 主评 `parent_id = note_id`（与全站所有平台保持一致）
    - 楼中楼子评 `parent_id = 主评 reply_id`
    """
    if not isinstance(raw, dict):
        return []
    cid = str(raw.get("id") or raw.get("comment_id") or "").strip()
    if not cid:
        return []

    resolved_note_id = str(raw.get("note_id") or note_id or "").strip()
    user_info = raw.get("user_info") if isinstance(raw.get("user_info"), dict) else {}
    target_comment = raw.get("target_comment") if isinstance(raw.get("target_comment"), dict) else {}
    reply_to_id = str(target_comment.get("id") or "").strip()
    create_ms = safe_int(raw.get("create_time"), 0)
    create_sec = int(create_ms // 1000) if create_ms > 10_000_000_000 else int(create_ms)
    sub_count = parse_xhs_count(raw.get("sub_comment_count") or len(raw.get("sub_comments") or []))

    item = {
        "reply_id": cid,
        "parent_id": str(root_parent_id or resolved_note_id or ""),
        "create_time": create_sec,
        "author_uid": str(user_info.get("user_id") or "").strip(),
        "author_name": str(user_info.get("nickname") or "").strip(),
        "content": str(raw.get("content") or "").strip(),
        "likes": parse_xhs_count(raw.get("like_count")),
        "replies": sub_count,
        "views": 0,
        "images": [],
        "local_mapping": {},
        "ip_location": str(raw.get("ip_location") or "").strip(),
        "reply_to_id": reply_to_id,
        "status": str(raw.get("status") or ""),
    }

    out = [item]
    for sub in raw.get("sub_comments") or []:
        out.extend(_flatten_xhs_comment(sub, note_id=resolved_note_id, root_parent_id=cid))
    return out


def parse_xhs_comments(payload: Dict[str, Any], note_id: str = "") -> List[Dict[str, Any]]:
    data = payload.get("data") if isinstance(payload, dict) else None
    raw_list = (data or {}).get("comments") if isinstance(data, dict) else None
    if not isinstance(raw_list, list):
        return []
    comments: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw in raw_list:
        for c in _flatten_xhs_comment(raw, note_id=note_id):
            if c["reply_id"] not in seen:
                seen.add(c["reply_id"])
                comments.append(c)
    return comments


def parse_xhs_mentions(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """解析 `/api/sns/web/v1/you/mentions` 通知消息列表为结构化字典列表。"""
    data = payload.get("data") if isinstance(payload, dict) else None
    raw_list = (data or {}).get("message_list") if isinstance(data, dict) else None
    if not isinstance(raw_list, list):
        return []

    out: List[Dict[str, Any]] = []
    for idx, msg in enumerate(raw_list):
        if not isinstance(msg, dict):
            continue
        item_info = msg.get("item_info") if isinstance(msg.get("item_info"), dict) else {}
        user_info = msg.get("user_info") if isinstance(msg.get("user_info"), dict) else {}
        cmt_info = msg.get("comment_info") if isinstance(msg.get("comment_info"), dict) else {}
        target_cmt = cmt_info.get("target_comment") if isinstance(cmt_info.get("target_comment"), dict) else {}
        out.append(
            {
                "row_index": idx,
                "notification_id": str(msg.get("id") or "").strip(),
                "type": str(msg.get("type") or "").strip(),
                "time": safe_int(msg.get("time"), 0),
                "title": str(msg.get("title") or "").strip(),
                "note_id": str(item_info.get("id") or "").strip(),
                "note_title": str(item_info.get("content") or "").strip(),
                "xsec_token": str(item_info.get("xsec_token") or "").strip(),
                "from_user_id": str(user_info.get("userid") or user_info.get("user_id") or "").strip(),
                "from_nickname": str(user_info.get("nickname") or "").strip(),
                "comment_id": str(cmt_info.get("id") or "").strip(),
                "comment_content": str(cmt_info.get("content") or "").strip(),
                "target_comment_id": str(target_cmt.get("id") or "").strip(),
                "target_comment_content": str(target_cmt.get("content") or "").strip(),
            }
        )
    return out


def _merge_xhs_comments(existing: List[Dict[str, Any]], incoming: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_id: Dict[str, Dict[str, Any]] = {c["reply_id"]: c for c in existing if c.get("reply_id")}
    ordered = list(existing)
    for c in incoming:
        rid = str(c.get("reply_id") or "")
        if not rid:
            continue
        if rid in by_id:
            prev = by_id[rid]
            prev["likes"] = max(int(prev.get("likes") or 0), int(c.get("likes") or 0))
            if c.get("content") and not prev.get("content"):
                prev["content"] = c["content"]
        else:
            by_id[rid] = c
            ordered.append(c)
    return ordered


def detect_xhs_risk_or_offline(
    api_events: List[Dict[str, Any]],
    page_url: str,
    has_login_modal: bool = False,
    has_captcha_dom: bool = False,
) -> Tuple[str, str]:
    url_lower = str(page_url or "").lower()
    if "rednote.com" in url_lower:
        return "ACCOUNT_OFFLINE", "页面跳转至国际版 rednote.com（请检查是否开启本地代理或账号未登录）"
    if "/website-login/captcha" in url_lower or has_captcha_dom:
        return "RISK_CONTROL_BLOCKED", "页面触发小红书安全验证码拦截"

    for ev in api_events:
        status = safe_int(ev.get("status"), 200)
        code = ev.get("code")
        endpoint = str(ev.get("endpoint") or "")
        msg = str(ev.get("msg") or "")
        if status in (461, 471):
            return "RISK_CONTROL_BLOCKED", f"接口返回 HTTP {status} 风控拦截 ({endpoint})"
        if "/api/redcaptcha/v2/qr/" in endpoint:
            return "RISK_CONTROL_BLOCKED", f"页面触发小红书扫码安全验证 ({endpoint})"
        if code in _RISK_API_CODES or "安全验证" in msg or "验证码" in msg:
            return "RISK_CONTROL_BLOCKED", f"接口返回风控码 code={code} ({endpoint}: {msg})"

    for ev in api_events:
        code = ev.get("code")
        endpoint = str(ev.get("endpoint") or "")
        body = ev.get("body") if isinstance(ev.get("body"), dict) else {}
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        if "user/me" in endpoint and data.get("guest") is True:
            return "ACCOUNT_OFFLINE", "user/me 返回 guest=True（未登录或会话失效）"
        if code in (-100, -101):
            return "ACCOUNT_OFFLINE", f"接口返回未登录状态 code={code} ({endpoint})"

    if has_login_modal:
        return "ACCOUNT_OFFLINE", "页面弹出小红书登录弹窗"

    return "", ""


def match_verified_comment(
    comments: Sequence[Dict[str, Any]],
    comment_id: str = "",
    expected_text: str = "",
) -> Optional[Dict[str, Any]]:
    target_id = str(comment_id or "").strip()
    norm_expected = re.sub(r"\s+", "", str(expected_text or ""))

    if target_id:
        for c in comments:
            if str(c.get("reply_id") or "") == target_id:
                return dict(c)
    if norm_expected:
        for c in comments:
            norm_content = re.sub(r"\s+", "", str(c.get("content") or ""))
            if norm_expected in norm_content or (len(norm_content) >= 6 and norm_content in norm_expected):
                return dict(c)
    return None


def to_standard_post(
    raw_note: Dict[str, Any],
    *,
    search_keywords: Optional[Sequence[str]] = None,
    sub_source_id: str = "xiaohongshu",
    sub_source_name: str = "小红书",
) -> Dict[str, Any]:
    """将小红书原生帖子字典转化为 `ai_content_pipeline` 100% 统一的标准帖子结构。"""
    note_id = str(raw_note.get("note_id") or "").strip()
    note_type = str(raw_note.get("note_type") or "unknown").strip().lower()
    card_type = "BUZZ_VIDEO" if note_type == "video" else "BUZZ_SHORT"

    post = create_standard_post_schema(source=PLATFORM_XIAOHONGSHU, card_type=card_type)
    post["post_id"] = note_id
    pub_ts = safe_int(raw_note.get("publish_time"), 0)
    post["publish_time"] = pub_ts
    post["author_id"] = str(raw_note.get("author_id") or "").strip() or None

    post["author"] = {
        "username": str(raw_note.get("author_id") or "").strip() or None,
        "author_name": str(raw_note.get("author_name") or "").strip() or None,
        "is_verified": False,
        "followers_count": 0,
    }

    clean_kws: List[str] = []
    for k in search_keywords or []:
        s = str(k or "").strip()
        if s and s not in clean_kws:
            clean_kws.append(s)

    images = [str(u).strip() for u in (raw_note.get("images") or []) if str(u).strip()]
    post["media"] = {
        "cover_image": images[0] if images else None,
        "images": images,
        "inline_images": [],
        "video_url": str(raw_note.get("video_url") or "").strip() or None,
        "video_duration": 0,
        "local_mapping": {},
    }

    post["content"] = {
        "title": str(raw_note.get("title") or "").strip() or None,
        "text_content": str(raw_note.get("desc") or "").strip(),
        "hashtags": [str(t).strip() for t in (raw_note.get("tags") or []) if str(t).strip()],
        "mentioned_coins": [],
    }

    post["engagement"] = {
        "view_count": 0,
        "like_count": safe_int(raw_note.get("liked_count"), 0),
        "comment_count": safe_int(raw_note.get("comment_count"), 0),
        "share_count": safe_int(raw_note.get("share_count"), 0),
        "quote_count": 0,
        "bookmark_count": safe_int(raw_note.get("collected_count"), 0),
    }

    post["comments"] = list(raw_note.get("comments") or [])

    post["metadata"] = {
        "url": str(raw_note.get("note_url") or "").strip() or build_xhs_note_url(
            note_id,
            xsec_token=str(raw_note.get("xsec_token") or ""),
            xsec_source=str(raw_note.get("xsec_source") or "pc_search"),
        ),
        "lang": "zh",
        "is_ai_generated": False,
        "platform_extra": {
            "sub_source_id": sub_source_id,
            "sub_source_name": sub_source_name,
            "category": "social",
            "note_type": note_type,
            "xsec_token": str(raw_note.get("xsec_token") or "").strip(),
            "xsec_source": str(raw_note.get("xsec_source") or "").strip(),
            "ip_location": str(raw_note.get("ip_location") or "").strip(),
            "is_commercial": bool(raw_note.get("is_commercial")),
            "publish_time_text": str(raw_note.get("publish_time_text") or "").strip(),
            "publish_time_unknown": pub_ts <= 0,
            "search_keywords": clean_kws,
            "detail_fetched": bool(raw_note.get("detail_fetched", True)),
        },
    }
    return post


# ==============================================================================
# 三、小红书 Web 端浏览器动作客户端（XhsClient）
# ==============================================================================


class XhsClient:
    """小红书 Web 端全套实证原子动作执行器。"""

    platform_code = PLATFORM_XIAOHONGSHU

    def _attach_network_tracker(self, page: Any) -> Dict[str, Any]:
        tracker: Dict[str, Any] = {
            "user_me": None,
            "search_payloads": [],
            "search_filter_ready": False,
            "feed_payloads": [],
            "comment_payloads": [],
            "top_comment_payloads": [],
            "post_comment_payloads": [],
            "post_comment_events": [],
            "mentions_payloads": [],
            "api_events": [],
        }

        def _on_response(resp: Any) -> None:
            try:
                req = getattr(resp, "request", None)
                if req is not None and str(getattr(req, "method", "") or "").upper() == "OPTIONS":
                    return
            except Exception:
                pass
            url = str(getattr(resp, "url", "") or "")
            status = safe_int(getattr(resp, "status", 200), 200)
            is_api = "/api/sns/web/" in url or "/api/redcaptcha/v2/qr/" in url
            if not is_api and status not in (461, 471):
                return

            endpoint = urlparse(url).path or url.split("?")[0]
            body: Optional[Dict[str, Any]] = None
            if is_api:
                try:
                    raw = resp.json()
                    if isinstance(raw, dict):
                        body = raw
                except Exception:
                    body = None

            tracker["api_events"].append(
                {
                    "endpoint": endpoint,
                    "status": status,
                    "code": body.get("code") if isinstance(body, dict) else None,
                    "msg": body.get("msg") if isinstance(body, dict) else "",
                    "body": body or {},
                }
            )

            if "/comment/post" in endpoint:
                try:
                    raw_hdrs = getattr(resp, "headers", None) or {}
                    resp_headers = {str(k).lower(): str(v) for k, v in raw_hdrs.items()}
                except Exception:
                    resp_headers = {}
                tracker["post_comment_events"].append(
                    {
                        "status": status,
                        "verify_type": resp_headers.get("verifytype", ""),
                        "body": body or {},
                    }
                )

            if status in (461, 471):
                return

            if not isinstance(body, dict):
                return
            if "/user/me" in endpoint:
                tracker["user_me"] = body
            elif "/search/notes" in endpoint:
                tracker["search_payloads"].append(body)
            elif "/search/filter" in endpoint and status == 200:
                tracker["search_filter_ready"] = True
            elif "/feed" in endpoint:
                tracker["feed_payloads"].append(body)
            elif "/comment/page" in endpoint:
                tracker["comment_payloads"].append(body)
                tracker["top_comment_payloads"].append(body)
            elif "/comment/sub/page" in endpoint:
                tracker["comment_payloads"].append(body)
            elif "/comment/post" in endpoint:
                tracker["post_comment_payloads"].append(body)
            elif "/you/mentions" in endpoint:
                tracker["mentions_payloads"].append(body)

        page.on("response", _on_response)
        tracker["_cb"] = _on_response
        return tracker

    @staticmethod
    def _detach_network_tracker(page: Any, tracker: Dict[str, Any]) -> None:
        cb = tracker.get("_cb")
        if cb is not None and hasattr(page, "remove_listener"):
            try:
                page.remove_listener("response", cb)
            except Exception:
                pass

    @staticmethod
    def _goto_resilient(page: Any, url: str, timeout: int = 15000) -> None:
        for attempt in range(2):
            try:
                page.goto(url, wait_until="commit", timeout=timeout)
                return
            except Exception as exc:
                msg = str(exc)
                cur_url = str(getattr(page, "url", "") or "")
                is_timeout = "Timeout" in type(exc).__name__ or "Timeout" in msg
                is_transient = is_timeout or any(
                    k in msg for k in ("ERR_TIMED_OUT", "ERR_CONNECTION_RESET", "ERR_NETWORK_CHANGED")
                )
                if is_timeout and ("xiaohongshu.com" in cur_url or "rednote.com" in cur_url):
                    return
                if attempt == 0 and is_transient:
                    page.wait_for_timeout(1500)
                    continue
                raise

    @staticmethod
    def _has_session_cookies(ctx: Any) -> bool:
        try:
            cookies = {
                str(c.get("name") or ""): str(c.get("value") or "")
                for c in ctx.cookies()
                if "xiaohongshu.com" in str(c.get("domain") or "") or "rednote.com" in str(c.get("domain") or "")
            }
            return bool(cookies.get("web_session") and cookies.get("id_token"))
        except Exception:
            return False

    @staticmethod
    def _inspect_dom_flags(page: Any) -> Tuple[bool, bool]:
        try:
            flags = page.evaluate(
                """() => {
                    const isVis = (el) => {
                        if (!el) return false;
                        const s = window.getComputedStyle(el);
                        if (!s || s.display === 'none' || s.visibility === 'hidden' || parseFloat(s.opacity || '1') <= 0) return false;
                        const r = el.getBoundingClientRect();
                        return r.width > 10 && r.height > 10;
                    };
                    const loginSelectors = ['.login-container', '.login-modal', '[class*="login-box"]'];
                    const captchaSelectors = ['.captcha-container', '[class*="captcha"]', '#red-captcha'];
                    const hasLogin = loginSelectors.some(sel => Array.from(document.querySelectorAll(sel)).some(isVis));
                    const hasCaptcha = captchaSelectors.some(sel => Array.from(document.querySelectorAll(sel)).some(isVis));
                    return { hasLogin, hasCaptcha };
                }"""
            )
            return bool(flags.get("hasLogin")), bool(flags.get("hasCaptcha"))
        except Exception:
            return False, False

    def _parse_user_me(self, tracker: Dict[str, Any]) -> Tuple[bool, str, str]:
        payload = tracker.get("user_me")
        if not isinstance(payload, dict):
            return False, "", ""
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        if data.get("guest") is True:
            return False, "", ""
        uid = str(data.get("user_id") or "").strip()
        nickname = str(data.get("nickname") or "").strip()
        if uid and payload.get("success") is not False and payload.get("code") in (0, None):
            return True, uid, nickname
        return False, "", ""

    def _wait_user_me_online(self, page: Any, tracker: Dict[str, Any], wait_sec: float = 18.0) -> Tuple[bool, str, str]:
        deadline = time.monotonic() + wait_sec
        while time.monotonic() < deadline:
            online, uid, nickname = self._parse_user_me(tracker)
            if online:
                return True, uid, nickname
            for cp in tracker.get("comment_payloads") or []:
                cdata = cp.get("data") if isinstance(cp, dict) and isinstance(cp.get("data"), dict) else {}
                cuid = str(cdata.get("user_id") or "").strip()
                if cuid and cp.get("code") in (0, None):
                    has_login, _ = self._inspect_dom_flags(page)
                    if not has_login:
                        return True, cuid, ""
            payload = tracker.get("user_me")
            if isinstance(payload, dict):
                data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
                if data.get("guest") is True or payload.get("code") in (-100, -101):
                    return False, "", ""
            page.wait_for_timeout(250)
        return self._parse_user_me(tracker)

    @staticmethod
    def _collect_page_toasts(page: Any) -> str:
        try:
            texts = page.evaluate(
                """() => {
                    const sels = ['.reds-toast', '[class*="toast"]', '[class*="Toast"]', '.error-msg', '[class*="risk"]'];
                    const out = [];
                    for (const sel of sels) {
                        for (const el of document.querySelectorAll(sel)) {
                            const s = window.getComputedStyle(el);
                            if (!s || s.display === 'none' || s.visibility === 'hidden') continue;
                            const r = el.getBoundingClientRect();
                            if (r.width <= 0 || r.height <= 0) continue;
                            const t = (el.innerText || '').trim().replace(/\\s+/g, ' ');
                            if (t && t.length <= 120 && !out.includes(t)) out.push(t);
                        }
                    }
                    return out.slice(0, 4);
                }"""
            )
            return " | ".join(str(x) for x in (texts or []) if x)
        except Exception:
            return ""

    def _check_risk_or_offline(self, page: Any, tracker: Dict[str, Any]) -> Tuple[str, str]:
        has_login, has_captcha = self._inspect_dom_flags(page)
        return detect_xhs_risk_or_offline(
            tracker.get("api_events") or [],
            page_url=str(getattr(page, "url", "") or ""),
            has_login_modal=has_login,
            has_captcha_dom=has_captcha,
        )

    def _read_initial_state(self, page: Any) -> Dict[str, Any]:
        try:
            raw = page.evaluate(
                """() => {
                    if (!window.__INITIAL_STATE__) return null;
                    try {
                        return JSON.parse(JSON.stringify(window.__INITIAL_STATE__));
                    } catch (e) {
                        return null;
                    }
                }"""
            )
            return raw if isinstance(raw, dict) else {}
        except Exception:
            return {}

    def open_for_login(
        self,
        user_data_dir: Union[str, Path],
        timeout_sec: float = 0.0,
        wait_until_closed: bool = True,
    ) -> Dict[str, Any]:
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(user_data_dir or ""), "online": False, "error_code": "INVALID_ARGUMENT", "message": str(exc)}

        try:
            with open_xhs_persistent_page(resolved_dir, headless=False) as (ctx, page):
                trackers: List[Dict[str, Any]] = [self._attach_network_tracker(page)]
                ctx_closed = [False]
                if hasattr(ctx, "on"):
                    try:
                        ctx.on("close", lambda *_a: ctx_closed.__setitem__(0, True))
                    except Exception:
                        pass
                    try:
                        ctx.on("page", lambda new_p: trackers.append(self._attach_network_tracker(new_p)))
                    except Exception:
                        pass

                logger.info(
                    f"[小红书登录] 已打开浏览器窗口（目录: {resolved_dir}）。"
                    "请扫码登录、查看账号信息或处理验证码；完成后请直接手动关闭浏览器窗口，凭证会自动保存。"
                )
                self._goto_resilient(page, XHS_EXPLORE_URL, timeout=15000)

                if wait_until_closed:
                    deadline = time.monotonic() + float(timeout_sec) if float(timeout_sec or 0.0) > 0.0 else None
                else:
                    deadline = time.monotonic() + max(10.0, float(timeout_sec or 180.0))

                ever_online = False
                best_uid = ""
                best_nickname = ""
                announced_online = False
                timed_out = False
                last_err_code = ""
                last_err_reason = ""

                while not ctx_closed[0]:
                    try:
                        alive_pages = [p for p in list(ctx.pages) if not p.is_closed()]
                    except Exception:
                        ctx_closed[0] = True
                        break
                    if not alive_pages:
                        break

                    for trk in list(trackers):
                        online, uid, nickname = self._parse_user_me(trk)
                        if online:
                            ever_online = True
                            if uid:
                                best_uid = uid
                            if nickname:
                                best_nickname = nickname

                    if not ever_online:
                        try:
                            err_c, err_r = self._check_risk_or_offline(alive_pages[0], trackers[0])
                            if err_c:
                                last_err_code, last_err_reason = err_c, err_r
                        except Exception:
                            pass
                        if not last_err_code and self._has_session_cookies(ctx):
                            ever_online = True

                    if ever_online:
                        if not wait_until_closed:
                            try:
                                alive_pages[0].wait_for_timeout(1500)
                            except Exception:
                                pass
                            return {
                                "ok": True,
                                "platform": self.platform_code,
                                "user_data_dir": str(resolved_dir),
                                "online": True,
                                "user_id": best_uid,
                                "nickname": best_nickname,
                                "message": "账号已登录并持久化浏览器凭证",
                            }
                        if not announced_online:
                            announced_online = True
                            logger.info(
                                f"[小红书登录] ✅ 检测到账号已登录（昵称: {best_nickname or '已登会话'} | ID: {best_uid or '-'}）。"
                                "窗口不会自动关闭，您可自由查看账号信息或处理验证码；操作完成后请手动关闭浏览器窗口。"
                            )
                    else:
                        if deadline is not None and time.monotonic() >= deadline:
                            timed_out = True
                            break

                    try:
                        alive_pages[0].wait_for_timeout(500)
                    except KeyboardInterrupt:
                        logger.info("[小红书登录] 收到手动中断信号，正在关闭并保存浏览器凭证...")
                        break
                    except Exception:
                        continue

                if ever_online:
                    logger.info("[小红书登录] 浏览器窗口已关闭，账号登录凭证已持久化保存。")
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "user_data_dir": str(resolved_dir),
                        "online": True,
                        "user_id": best_uid,
                        "nickname": best_nickname,
                        "message": "账号已登录，手动关闭窗口后已保存浏览器凭证",
                    }
                if timed_out:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "user_data_dir": str(resolved_dir),
                        "online": False,
                        "error_code": last_err_code or "LOGIN_TIMEOUT",
                        "is_risk_blocked": (last_err_code == "RISK_CONTROL_BLOCKED"),
                        "message": last_err_reason or f"等待扫码登录超时（{float(timeout_sec or 0.0):.0f}s）",
                    }
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "user_data_dir": str(resolved_dir),
                    "online": False,
                    "error_code": last_err_code or "WINDOW_CLOSED",
                    "is_risk_blocked": (last_err_code == "RISK_CONTROL_BLOCKED"),
                    "message": last_err_reason or "浏览器窗口已关闭，尚未检测到登录态",
                }
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": "BROWSER_ERROR", "message": str(exc)}

    def check_account_status(
        self,
        user_data_dir: Union[str, Path],
        headless: bool = True,
    ) -> Dict[str, Any]:
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(user_data_dir or ""), "online": False, "error_code": "INVALID_ARGUMENT", "message": str(exc)}

        try:
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (ctx, page):
                tracker = self._attach_network_tracker(page)
                self._goto_resilient(page, XHS_EXPLORE_URL, timeout=15000)
                online, uid, nickname = self._wait_user_me_online(page, tracker, wait_sec=18.0)
                err_code, reason = self._check_risk_or_offline(page, tracker)
                if not online and not err_code and self._has_session_cookies(ctx):
                    online = True

                if err_code == "RISK_CONTROL_BLOCKED":
                    return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": "RISK_CONTROL_BLOCKED", "is_risk_blocked": True, "message": reason}
                if online:
                    return {"ok": True, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": True, "user_id": uid, "nickname": nickname, "message": "账号在线状态正常"}
                return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": err_code or "ACCOUNT_OFFLINE", "message": reason or "未检测到有效登录凭证，请先扫码登录"}
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "user_data_dir": str(resolved_dir), "online": False, "error_code": "BROWSER_ERROR", "message": str(exc)}

    def _dom_extract_note_cards(self, page: Any, xsec_source: str = "pc_search") -> List[Dict[str, Any]]:
        try:
            raw_cards = page.evaluate(
                """() => {
                    const out = [];
                    for (const card of document.querySelectorAll('section.note-item')) {
                        const tokLink = card.querySelector('a[href*="xsec_token"]');
                        const anyLink = tokLink || card.querySelector('a.cover, a.title, a[href*="/explore/"], a[href*="/discovery/item/"], a[href*="/search_result/"]');
                        const href = anyLink ? (anyLink.getAttribute('href') || '') : '';
                        const titleEl = card.querySelector('.title, .footer .title span');
                        const authorEl = card.querySelector('.author .name');
                        const likeEl = card.querySelector('.like-wrapper .count');
                        const imgEl = card.querySelector('img');
                        out.push({
                            href,
                            title: titleEl ? titleEl.innerText.trim() : '',
                            author: authorEl ? authorEl.innerText.trim() : '',
                            likes: likeEl ? likeEl.innerText.trim() : '',
                            cover: imgEl ? (imgEl.getAttribute('src') || '') : ''
                        });
                    }
                    return out;
                }"""
            )
        except Exception:
            return []

        items: List[Dict[str, Any]] = []
        seen: set[str] = set()
        for row in raw_cards or []:
            href = str(row.get("href") or "")
            nid, token, src = parse_xhs_note_url(href)
            if not nid or nid in seen:
                continue
            seen.add(nid)
            eff_source = src or xsec_source
            cover = str(row.get("cover") or "").strip()
            items.append(
                {
                    "note_id": nid,
                    "note_url": build_xhs_note_url(nid, xsec_token=token, xsec_source=eff_source),
                    "xsec_token": token,
                    "xsec_source": eff_source,
                    "title": str(row.get("title") or "").strip(),
                    "desc": "",
                    "note_type": "unknown",
                    "author_id": "",
                    "author_name": str(row.get("author") or "").strip(),
                    "images": [cover] if cover else [],
                    "tags": [],
                    "liked_count": parse_xhs_count(row.get("likes")),
                    "collected_count": 0,
                    "comment_count": 0,
                    "share_count": 0,
                    "publish_time": 0,
                    "publish_time_text": "",
                    "ip_location": "",
                    "is_commercial": False,
                    "comments": [],
                }
            )
        return items

    def fetch_explore_feed(
        self,
        user_data_dir: Union[str, Path],
        *,
        limit: int = 20,
        headless: bool = True,
    ) -> Dict[str, Any]:
        """拉取小红书 `/explore` 发现页算法推荐流（实测网页端无官方排行榜，以此作为发现页采样式）。"""
        # 【保留过滤原因说明】单轮发现页推荐流只取首屏及轻微滚动条数，避免过度翻页触发高频风控。
        max_limit = max(1, min(60, int(limit or 20)))
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {"ok": False, "platform": self.platform_code, "items": [], "error_code": "INVALID_ARGUMENT", "message": str(exc)}

        try:
            logger.info(f"[小红书动作] 打开浏览器拉取发现页推荐流 (limit={max_limit}, headless={headless})...")
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (_ctx, page):
                tracker = self._attach_network_tracker(page)
                self._goto_resilient(page, XHS_EXPLORE_URL, timeout=20000)

                cards: List[Dict[str, Any]] = []
                deadline = time.monotonic() + 14.0
                while time.monotonic() < deadline:
                    err_code, reason = self._check_risk_or_offline(page, tracker)
                    if err_code:
                        return {
                            "ok": False,
                            "platform": self.platform_code,
                            "items": [],
                            "error_code": err_code,
                            "message": reason,
                            "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                            "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
                        }
                    cards = self._dom_extract_note_cards(page, xsec_source="pc_feed")
                    if cards:
                        break
                    page.wait_for_timeout(300)

                if len(cards) < max_limit:
                    page.mouse.wheel(0, 1200)
                    human_pause(0.8, 1.3)
                    extra = self._dom_extract_note_cards(page, xsec_source="pc_feed")
                    seen = {c["note_id"] for c in cards}
                    for c in extra:
                        if c["note_id"] not in seen:
                            seen.add(c["note_id"])
                            cards.append(c)

                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "items": cards[:max_limit],
                    "message": f"发现页共获取 {min(len(cards), max_limit)} 条推荐卡片",
                }
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "items": [], "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "items": [], "error_code": "BROWSER_ERROR", "message": str(exc)}

    def _apply_search_filters(self, page: Any, tracker: Dict[str, Any], sort: str, note_type: str) -> bool:
        sort_map = {
            "latest": "最新",
            "time_descending": "最新",
            "hot": "最多点赞",
            "popularity_descending": "最多点赞",
        }
        type_map = {"image": "图文", "normal": "图文", "video": "视频"}
        target_labels: List[str] = []
        if sort in sort_map:
            target_labels.append(sort_map[sort])
        if note_type in type_map:
            target_labels.append(type_map[note_type])
        if not target_labels:
            return False

        def _ensure_filter_panel_open() -> bool:
            panel = page.locator("div.filter-panel").first
            try:
                if panel.count() > 0 and panel.is_visible():
                    return True
            except Exception:
                pass

            try:
                if hasattr(page, "wait_for_load_state"):
                    page.wait_for_load_state("domcontentloaded", timeout=3000)
            except Exception:
                pass

            filter_btn = page.locator("div.filter, button:has-text('筛选'), span:has-text('筛选')").first
            try:
                if hasattr(filter_btn, "wait_for"):
                    filter_btn.wait_for(state="visible", timeout=3000)
                if filter_btn.count() == 0:
                    return False
                page.wait_for_timeout(250)
            except Exception:
                pass

            for attempt in range(3):
                try:
                    if hasattr(page, "mouse"):
                        page.mouse.move(10, 10)
                        page.wait_for_timeout(150)
                    filter_btn.hover()
                    if hasattr(panel, "wait_for"):
                        panel.wait_for(state="visible", timeout=1500)
                    else:
                        page.wait_for_timeout(300)
                    if panel.count() > 0 and panel.is_visible():
                        return True
                except Exception:
                    pass
                if attempt < 2:
                    try:
                        page.wait_for_timeout(350)
                    except Exception:
                        pass

            for fallback_kind in ("mouseenter", "click"):
                try:
                    if fallback_kind == "mouseenter":
                        if not hasattr(filter_btn, "dispatch_event"):
                            continue
                        filter_btn.dispatch_event("mouseenter")
                    else:
                        filter_btn.click()
                    if hasattr(panel, "wait_for"):
                        panel.wait_for(state="visible", timeout=1000)
                    else:
                        page.wait_for_timeout(300)
                    if panel.count() > 0 and panel.is_visible():
                        return True
                except Exception:
                    continue
            try:
                return bool(panel.count() > 0 and panel.is_visible())
            except Exception:
                return False

        def _is_not_honeypot(opt: Any) -> bool:
            try:
                if hasattr(opt, "evaluate"):
                    blocked = opt.evaluate(
                        """el => {
                            let cur = el;
                            while (cur && cur.nodeType === 1) {
                                if (
                                    cur.getAttribute('aria-hidden') === 'true'
                                    || cur.hasAttribute('button-hp-installed')
                                    || cur.hasAttribute('data-hp-kind')
                                ) {
                                    return true;
                                }
                                cur = cur.parentElement;
                            }
                            return false;
                        }"""
                    )
                    return not bool(blocked)
            except Exception:
                pass
            return True

        def _find_real_filter_option(cand: str) -> Any:
            panel_tags = page.locator(
                "div.filter-panel div.tags:not([aria-hidden='true']):not([button-hp-installed]):not([data-hp-kind])"
            )
            locators = [
                panel_tags.filter(has=page.locator(f"span:text-is('{cand}')")),
                page.locator(
                    f"div.filter-panel :not([aria-hidden='true']):not([button-hp-installed]):not([data-hp-kind]):text-is('{cand}')"
                ),
            ]
            has_filter_dropdown = False
            try:
                has_filter_dropdown = page.locator("div.filter").count() > 0
            except Exception:
                has_filter_dropdown = False
            if not has_filter_dropdown:
                locators.append(
                    page.locator(
                        f":not([aria-hidden='true']):not([button-hp-installed]):not([data-hp-kind]):text-is('{cand}')"
                    )
                )
            for loc in locators:
                try:
                    cnt = loc.count()
                    for idx in range(cnt):
                        opt = loc.nth(idx)
                        if opt.is_visible() and _is_not_honeypot(opt):
                            return opt
                except Exception:
                    continue
            return None

        def _click_option_safe(opt: Any) -> None:
            try:
                opt.click(timeout=5000)
            except TypeError:
                opt.click()

        applied_any = False
        for label in target_labels:
            _ensure_filter_panel_open()
            candidates = [label, "最热", "热度"] if label == "最多点赞" else [label]
            switched = False
            for cand in candidates:
                for click_try in range(2):
                    if click_try > 0:
                        _ensure_filter_panel_open()
                    opt = _find_real_filter_option(cand)
                    if opt is None:
                        continue
                    try:
                        before_count = len(tracker["search_payloads"])
                        _click_option_safe(opt)
                        deadline = time.monotonic() + 6.0
                        while time.monotonic() < deadline and len(tracker["search_payloads"]) == before_count:
                            page.wait_for_timeout(200)
                        if len(tracker["search_payloads"]) > before_count:
                            tracker["search_payloads"] = tracker["search_payloads"][before_count:]
                            switched = True
                            applied_any = True
                            logger.info(f"[小红书动作] 已切换搜索筛选「{cand}」(收到新搜索响应)")
                            human_pause(0.4, 0.8)
                            break
                    except Exception:
                        continue
                if switched:
                    break
            if not switched:
                logger.warning(f"[小红书动作] 搜索筛选「{label}」未触发新搜索请求，可能仍停留在默认排序")
        return applied_any

    def _search_notes_on_page(
        self,
        page: Any,
        keyword: str,
        *,
        limit: int = 10,
        sort: str = "general",
        note_type: str = "all",
    ) -> Dict[str, Any]:
        kw = str(keyword or "").strip()
        if not kw:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "INVALID_ARGUMENT", "message": "搜索关键字不能为空"}
        # 【保留过滤原因说明】单关键词翻页上限钳位 100 条，防止深挖单词无限滚动触发风控。
        max_limit = max(1, min(100, int(limit or 10)))

        tracker = self._attach_network_tracker(page)
        try:
            target_url = f"{XHS_SEARCH_URL}?keyword={quote(kw)}&source=web_search_result_notes"
            self._goto_resilient(page, target_url, timeout=30000)

            deadline = time.monotonic() + 18.0
            while time.monotonic() < deadline:
                if any(parse_xhs_search_items(pl) for pl in tracker["search_payloads"]):
                    break
                err_code, _ = self._check_risk_or_offline(page, tracker)
                if err_code:
                    break
                page.wait_for_timeout(250)

            err_code, reason = self._check_risk_or_offline(page, tracker)
            if err_code:
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "keyword": kw,
                    "items": [],
                    "error_code": err_code,
                    "message": reason,
                    "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                    "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
                }

            if sort not in ("", "general") or note_type not in ("", "all"):
                filter_dl = time.monotonic() + 3.0
                while time.monotonic() < filter_dl and not tracker.get("search_filter_ready"):
                    page.wait_for_timeout(200)
                applied = self._apply_search_filters(page, tracker, sort=sort, note_type=note_type)
                if not applied:
                    logger.info(f"[小红书动作] 搜索筛选菜单未就绪（疑似筛选接口偶发超时），刷新搜索页重试一次「{kw}」...")
                    reload_mark = len(tracker["search_payloads"])
                    tracker["search_filter_ready"] = False
                    try:
                        self._goto_resilient(page, target_url, timeout=30000)
                        dl_reload = time.monotonic() + 12.0
                        while time.monotonic() < dl_reload:
                            if len(tracker["search_payloads"]) > reload_mark:
                                break
                            r_err, _ = self._check_risk_or_offline(page, tracker)
                            if r_err:
                                break
                            page.wait_for_timeout(250)
                        filter_dl2 = time.monotonic() + 3.0
                        while time.monotonic() < filter_dl2 and not tracker.get("search_filter_ready"):
                            page.wait_for_timeout(200)
                        r_err2, _ = self._check_risk_or_offline(page, tracker)
                        if not r_err2:
                            self._apply_search_filters(page, tracker, sort=sort, note_type=note_type)
                    except Exception as exc:
                        logger.warning(f"[小红书动作] 刷新搜索页重试筛选失败「{kw}」: {exc}")

            collected: List[Dict[str, Any]] = []
            seen_ids: set[str] = set()

            def _drain_payloads() -> bool:
                has_more = True
                for pl in tracker["search_payloads"]:
                    data = pl.get("data") if isinstance(pl.get("data"), dict) else {}
                    if data.get("has_more") is False:
                        has_more = False
                    for item in parse_xhs_search_items(pl):
                        if item["note_id"] not in seen_ids:
                            seen_ids.add(item["note_id"])
                            collected.append(item)
                return has_more

            has_more = _drain_payloads()
            no_new_rounds = 0
            for _ in range(8):
                if len(collected) >= max_limit or not has_more:
                    break
                before = len(collected)
                before_payloads = len(tracker["search_payloads"])
                page.mouse.wheel(0, 1400)
                human_pause(0.9, 1.6)
                wait_end = time.monotonic() + 4.0
                while time.monotonic() < wait_end and len(tracker["search_payloads"]) == before_payloads:
                    page.wait_for_timeout(200)
                err_code, _ = self._check_risk_or_offline(page, tracker)
                if err_code:
                    break
                has_more = _drain_payloads()
                if len(collected) == before:
                    no_new_rounds += 1
                    if no_new_rounds >= 2:
                        break
                else:
                    no_new_rounds = 0

            if not collected:
                collected = self._dom_extract_note_cards(page, xsec_source="pc_search")

            if not collected:
                err_code, reason = self._check_risk_or_offline(page, tracker)
                if err_code:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "keyword": kw,
                        "items": [],
                        "error_code": err_code,
                        "message": reason,
                        "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                        "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
                    }

            return {
                "ok": True,
                "platform": self.platform_code,
                "keyword": kw,
                "items": collected[:max_limit],
                "message": f"共获取 {min(len(collected), max_limit)} 条结果",
            }
        finally:
            self._detach_network_tracker(page, tracker)

    def search_notes(
        self,
        keyword: str,
        user_data_dir: Union[str, Path],
        *,
        limit: int = 10,
        sort: str = "general",
        note_type: str = "all",
        headless: bool = True,
    ) -> Dict[str, Any]:
        kw = str(keyword or "").strip()
        if not kw:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "INVALID_ARGUMENT", "message": "搜索关键字不能为空"}
        max_limit = max(1, min(100, int(limit or 10)))
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "INVALID_ARGUMENT", "message": str(exc)}

        try:
            logger.info(f"[小红书动作] 打开浏览器搜索关键词「{kw}」(目标={max_limit}条, 排序={sort}, 无头={headless})...")
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (_ctx, page):
                return self._search_notes_on_page(page, kw, limit=max_limit, sort=sort, note_type=note_type)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "BROWSER_ERROR", "message": str(exc)}

    def search_notes_batch(
        self,
        keywords: Sequence[str],
        user_data_dir: Union[str, Path],
        *,
        limit: int = 10,
        sort: str = "general",
        note_type: str = "all",
        fetch_details: bool = False,
        fetch_comments: bool = True,
        max_comments: int = 20,
        headless: bool = True,
        keyword_pause_range: Tuple[float, float] = (3.0, 6.0),
        detail_pause_range: Tuple[float, float] = (2.5, 5.0),
        card_selector: Optional[Callable[[List[Dict[str, Any]], Dict[str, List[str]]], List[Dict[str, Any]]]] = None,
    ) -> Dict[str, Any]:
        """复用单个浏览器会话按序搜索多个关键词，并可选在同一会话内经回调筛选排序后慢速点开笔记详情。"""
        clean_kws: List[str] = []
        seen_kws: set[str] = set()
        for raw_kw in keywords or []:
            kw = str(raw_kw or "").strip()
            if kw and kw not in seen_kws:
                seen_kws.add(kw)
                clean_kws.append(kw)
        if not clean_kws:
            return {
                "ok": False,
                "platform": self.platform_code,
                "keyword_results": [],
                "merged_cards": [],
                "selected_cards": [],
                "kw_by_note_id": {},
                "detail_results": [],
                "error_code": "INVALID_ARGUMENT",
                "message": "搜索关键字列表不能为空",
            }
        max_limit = max(1, min(100, int(limit or 10)))
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {
                "ok": False,
                "platform": self.platform_code,
                "keyword_results": [],
                "merged_cards": [],
                "selected_cards": [],
                "kw_by_note_id": {},
                "detail_results": [],
                "error_code": "INVALID_ARGUMENT",
                "message": str(exc),
            }

        keyword_results: List[Dict[str, Any]] = []
        by_note_id: Dict[str, Dict[str, Any]] = {}
        kw_by_note_id: Dict[str, List[str]] = {}
        merged_cards: List[Dict[str, Any]] = []
        selected_cards: List[Dict[str, Any]] = []
        detail_results: List[Dict[str, Any]] = []
        aborted_result: Optional[Dict[str, Any]] = None

        try:
            logger.info(
                f"[小红书动作] 打开单个浏览器会话批量搜索 {len(clean_kws)} 个关键词"
                f"（每词目标={max_limit}条, 排序={sort}, 同会话抓详情={fetch_details}, "
                f"词间停顿={keyword_pause_range[0]:.1f}~{keyword_pause_range[1]:.1f}s, 无头={headless}）..."
            )
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (_ctx, page):
                for kw_idx, kw in enumerate(clean_kws, start=1):
                    if kw_idx > 1:
                        human_pause(*keyword_pause_range)
                    logger.info(f"[小红书动作] [关键词 {kw_idx}/{len(clean_kws)}] 正在搜索「{kw}」...")
                    try:
                        res = self._search_notes_on_page(page, kw, limit=max_limit, sort=sort, note_type=note_type)
                    except Exception as exc:
                        res = {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "BROWSER_ERROR", "message": str(exc)}
                    keyword_results.append(res)

                    if res.get("ok"):
                        hits = res.get("items") or []
                        for item in hits:
                            nid = str(item.get("note_id") or "")
                            if not nid:
                                continue
                            if nid not in by_note_id:
                                by_note_id[nid] = item
                                merged_cards.append(item)
                            kw_by_note_id.setdefault(nid, [])
                            if kw not in kw_by_note_id[nid]:
                                kw_by_note_id[nid].append(kw)
                        logger.info(
                            f"[小红书动作] [关键词 {kw_idx}/{len(clean_kws)}] 「{kw}」命中 {len(hits)} 条卡片"
                            f"（累计去重 {len(merged_cards)} 篇）"
                        )
                    else:
                        logger.warning(
                            f"[小红书动作] [关键词 {kw_idx}/{len(clean_kws)}] 「{kw}」失败 [{res.get('error_code', '')}]: {res.get('message', '')}"
                        )
                        if res.get("is_risk_blocked") or res.get("is_offline"):
                            aborted_result = res
                            break

                if aborted_result is None and merged_cards:
                    selected_cards = (
                        list(card_selector(list(merged_cards), {k: list(v) for k, v in kw_by_note_id.items()}) or [])
                        if card_selector is not None
                        else list(merged_cards)
                    )
                    if fetch_details and selected_cards:
                        logger.info(
                            f"[小红书动作] 全部关键词搜索完毕，共去重 {len(merged_cards)} 篇、入选待详抓 {len(selected_cards)} 篇；"
                            f"在同一个浏览器窗口内稍作停顿后逐篇抓取详情与评论"
                            f"（篇间停顿={detail_pause_range[0]:.1f}~{detail_pause_range[1]:.1f}s, 评论停滚目标={max_comments}）..."
                        )
                        human_pause(*keyword_pause_range)
                        detail_results = self._fetch_details_on_page_batch(
                            page,
                            selected_cards,
                            fetch_comments=fetch_comments,
                            max_comments=max_comments,
                            pause_range=detail_pause_range,
                        )

            err_code = str(aborted_result.get("error_code") or "") if aborted_result else ""
            err_msg = str(aborted_result.get("message") or "") if aborted_result else ""
            return {
                "ok": aborted_result is None,
                "platform": self.platform_code,
                "keyword_results": keyword_results,
                "merged_cards": merged_cards,
                "selected_cards": selected_cards,
                "kw_by_note_id": kw_by_note_id,
                "detail_results": detail_results,
                "error_code": err_code,
                "message": err_msg,
                "is_offline": bool(aborted_result and aborted_result.get("is_offline")),
                "is_risk_blocked": bool(aborted_result and aborted_result.get("is_risk_blocked")),
            }
        except XhsLockTimeoutError as exc:
            return {
                "ok": False,
                "platform": self.platform_code,
                "keyword_results": keyword_results,
                "merged_cards": merged_cards,
                "selected_cards": selected_cards,
                "kw_by_note_id": kw_by_note_id,
                "detail_results": detail_results,
                "error_code": "LOCK_TIMEOUT",
                "message": str(exc),
                "is_offline": False,
                "is_risk_blocked": False,
            }
        except Exception as exc:
            return {
                "ok": False,
                "platform": self.platform_code,
                "keyword_results": keyword_results,
                "merged_cards": merged_cards,
                "selected_cards": selected_cards,
                "kw_by_note_id": kw_by_note_id,
                "detail_results": detail_results,
                "error_code": "BROWSER_ERROR",
                "message": str(exc),
                "is_offline": False,
                "is_risk_blocked": False,
            }

    def _dom_extract_note_detail(self, page: Any, target_url: str) -> Optional[Dict[str, Any]]:
        url_id, url_token, url_source = parse_xhs_note_url(target_url)
        if not url_id:
            return None
        try:
            raw = page.evaluate(
                """() => {
                    const pick = (sel) => {
                        const el = document.querySelector(sel);
                        return el ? (el.innerText || '').trim() : '';
                    };
                    const title = pick('#detail-title, .note-content .title');
                    const desc = pick('#detail-desc, .note-content .desc');
                    const author = pick('.author-wrapper .username, .info .username');
                    const authorHref = (() => {
                        const a = document.querySelector('.author-wrapper a[href*="/user/profile/"]');
                        return a ? (a.getAttribute('href') || '') : '';
                    })();
                    const dateText = pick('.bottom-container .date, .note-content .date, .date');
                    const likes = pick('.engage-bar-style .like-wrapper .count, .like-wrapper .count');
                    const collects = pick('.engage-bar-style .collect-wrapper .count, .collect-wrapper .count');
                    const commentsText = pick('.engage-bar-style .chat-wrapper .count, .comments-container .total, .total');
                    const imgs = [];
                    for (const img of document.querySelectorAll('.swiper-slide img, .note-slider-img, .media-container img')) {
                        const src = img.getAttribute('src') || '';
                        if (src && !imgs.includes(src)) imgs.push(src);
                    }
                    const tags = [];
                    for (const a of document.querySelectorAll('a#hash-tag, a.tag')) {
                        const t = (a.innerText || '').trim().replace(/^#/, '');
                        if (t && !tags.includes(t)) tags.push(t);
                    }
                    const hasVideo = Boolean(document.querySelector('video, .player-container, [class*="xgplayer"]'));
                    const hasGoods = Boolean(document.querySelector('.goods-card, [class*="goods-card"], [class*="commodity"]'));
                    return { title, desc, author, authorHref, dateText, likes, collects, commentsText, imgs, tags, hasVideo, hasGoods };
                }"""
            )
        except Exception:
            return None

        if not isinstance(raw, dict):
            return None
        title = str(raw.get("title") or "").strip()
        desc = str(raw.get("desc") or "").strip()
        imgs = [str(u) for u in (raw.get("imgs") or []) if str(u).strip()]
        if not title and not desc and not imgs:
            return None

        author_id = ""
        m_uid = re.search(r"/user/profile/([0-9a-zA-Z]+)", str(raw.get("authorHref") or ""))
        if m_uid:
            author_id = m_uid.group(1)

        date_text = str(raw.get("dateText") or "").strip()
        pub_sec, ip_loc = parse_xhs_date_text(date_text)
        tags = [str(t).strip() for t in (raw.get("tags") or []) if str(t).strip()]
        has_commercial = bool(raw.get("hasGoods")) or any(kw in f"{title} {desc}" for kw in _COMMERCIAL_HINT_KEYWORDS)

        return {
            "note_id": url_id,
            "note_url": target_url,
            "xsec_token": url_token,
            "xsec_source": url_source or "pc_search",
            "title": title,
            "desc": desc,
            "note_type": "video" if raw.get("hasVideo") else ("image" if imgs else "unknown"),
            "author_id": author_id,
            "author_name": str(raw.get("author") or "").strip(),
            "images": imgs,
            "tags": tags,
            "liked_count": parse_xhs_count(raw.get("likes")),
            "collected_count": parse_xhs_count(raw.get("collects")),
            "comment_count": parse_xhs_count(raw.get("commentsText")),
            "share_count": 0,
            "publish_time": pub_sec,
            "publish_time_text": date_text,
            "ip_location": ip_loc,
            "is_commercial": has_commercial,
            "comments": [],
        }

    @staticmethod
    def _scroll_comment_container(page: Any) -> bool:
        """优先滚动真正可滚动的评论区容器（跳过外层不可滚动的 .interaction-container 包装）。"""
        try:
            if hasattr(page, "evaluate"):
                scrolled = page.evaluate(
                    """() => {
                        const selectors = ['.note-scroller', '.comments-container', '.interaction-container'];
                        for (const sel of selectors) {
                            const el = document.querySelector(sel);
                            if (el && el.scrollHeight > el.clientHeight + 5) {
                                el.scrollTop = el.scrollHeight;
                                return true;
                            }
                        }
                        const docEl = document.scrollingElement || document.documentElement;
                        if (docEl && docEl.scrollHeight > docEl.clientHeight + 5) {
                            window.scrollBy(0, 1200);
                            return true;
                        }
                        return false;
                    }"""
                )
                if scrolled:
                    return True
        except Exception:
            pass
        try:
            mouse = getattr(page, "mouse", None)
            if mouse is not None and hasattr(mouse, "wheel"):
                mouse.wheel(0, 1200)
                return True
        except Exception:
            pass
        return False

    @staticmethod
    def _is_reply_banner_active(page: Any) -> Optional[bool]:
        """校验底部输入区是否处于『回复 某人』状态；非真实 DOM 返回 None。"""
        if not hasattr(page, "evaluate"):
            return None
        try:
            res = page.evaluate(
                """() => {
                    if (!document || !document.querySelector) return null;
                    const rc = document.querySelector('.engage-bar .reply-content, .reply-content');
                    if (!rc) return false;
                    const r = rc.getBoundingClientRect();
                    const txt = (rc.innerText || '').trim();
                    return (r.width > 0 && r.height > 0 && txt.length > 0);
                }"""
            )
            return res if isinstance(res, bool) else None
        except Exception:
            return None

    def _try_expand_sub_comments(self, page: Any, comment_id: str) -> bool:
        cid = str(comment_id or "").strip()
        if not cid:
            return False
        target = page.locator(f"#comment-{cid}, [data-id='{cid}']").first
        try:
            if target.count() == 0:
                return False
            containers = [target]
            try:
                containers.append(target.locator("xpath=ancestor::*[contains(@class,'parent-comment')][1]"))
                containers.append(target.locator("xpath=.."))
            except Exception:
                pass
            expand_selectors = (
                ".show-more",
                "[class*='show-more']",
                "span:has-text('展开')",
                "div:has-text('展开')",
                "button:has-text('展开')",
            )
            for container in containers:
                try:
                    if container.count() == 0:
                        continue
                except Exception:
                    continue
                for sel in expand_selectors:
                    btn = container.locator(sel).first
                    try:
                        if btn.count() > 0 and btn.is_visible():
                            try:
                                btn.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
                            except Exception:
                                btn.scroll_into_view_if_needed()
                            btn.click(timeout=2000)
                            page.wait_for_timeout(450)
                            return True
                    except Exception:
                        continue
        except Exception:
            return False
        return False

    def _collect_comments_with_meta(
        self,
        page: Any,
        tracker: Dict[str, Any],
        note_id: str,
        max_comments: int,
        *,
        stop_comment_id: str = "",
        stop_expected_text: str = "",
        expand_parent_comment_id: str = "",
    ) -> Tuple[List[Dict[str, Any]], bool]:
        comments: List[Dict[str, Any]] = []
        deadline = time.monotonic() + 15.0
        ticks = 0
        while time.monotonic() < deadline and not tracker["comment_payloads"]:
            if ticks % 2 == 0:
                err_c, _ = self._check_risk_or_offline(page, tracker)
                if err_c:
                    break
            ticks += 1
            page.wait_for_timeout(250)

        expanded_parent = False

        def _drain() -> bool:
            nonlocal comments
            top_pls = tracker.get("top_comment_payloads")
            pls_for_has_more = top_pls if top_pls else tracker.get("comment_payloads") or []
            has_more = True if pls_for_has_more else False
            for pl in pls_for_has_more:
                data = pl.get("data") if isinstance(pl.get("data"), dict) else {}
                if data.get("has_more") is False:
                    has_more = False
            for pl in tracker.get("comment_payloads") or []:
                comments = _merge_xhs_comments(comments, parse_xhs_comments(pl, note_id=note_id))
            return has_more

        def _maybe_expand_parent() -> None:
            nonlocal expanded_parent
            if expanded_parent or not expand_parent_comment_id:
                return
            before_pl = len(tracker.get("comment_payloads") or [])
            if self._try_expand_sub_comments(page, expand_parent_comment_id):
                expanded_parent = True
                wait_end = time.monotonic() + 2.5
                while time.monotonic() < wait_end and len(tracker.get("comment_payloads") or []) == before_pl:
                    page.wait_for_timeout(200)
                _drain()

        def _hit_target() -> bool:
            if not stop_comment_id and not stop_expected_text:
                return False
            return (
                match_verified_comment(
                    comments,
                    comment_id=stop_comment_id,
                    expected_text=stop_expected_text,
                )
                is not None
            )

        has_more = _drain()
        _maybe_expand_parent()
        no_new_rounds = 0
        # 【保留过滤原因说明】单帖评论滚动至多 10 轮且达到 max_comments 后停止继续下翻，防止爆窗与高频接口触发风控；
        # 已经从接口拉回来的评论全量保留返回，不做二次截断丢弃。
        for _ in range(10):
            if _hit_target() or len(comments) >= max_comments or not has_more:
                break
            before = len(comments)
            before_pl = len(tracker["comment_payloads"])
            self._scroll_comment_container(page)
            human_pause(0.8, 1.4)
            wait_end = time.monotonic() + 3.5
            while time.monotonic() < wait_end and len(tracker["comment_payloads"]) == before_pl:
                page.wait_for_timeout(200)
            has_more = _drain()
            _maybe_expand_parent()
            if len(comments) == before:
                no_new_rounds += 1
                if no_new_rounds >= 2:
                    break
            else:
                no_new_rounds = 0

        return comments, has_more

    def _collect_comments_on_page(
        self,
        page: Any,
        tracker: Dict[str, Any],
        note_id: str,
        max_comments: int,
    ) -> List[Dict[str, Any]]:
        comments, _has_more = self._collect_comments_with_meta(
            page,
            tracker,
            note_id=note_id,
            max_comments=max_comments,
        )
        return comments

    def _fetch_detail_on_page(
        self,
        page: Any,
        target_url: str,
        *,
        summary_hint: Optional[Dict[str, Any]] = None,
        fetch_comments: bool = True,
        max_comments: int = 20,
    ) -> Dict[str, Any]:
        tracker = self._attach_network_tracker(page)
        try:
            self._goto_resilient(page, target_url, timeout=12000)

            detail: Optional[Dict[str, Any]] = None
            deadline = time.monotonic() + 14.0
            while time.monotonic() < deadline:
                if tracker["feed_payloads"]:
                    detail = parse_xhs_note_detail(tracker["feed_payloads"][-1], note_url=target_url)
                    if detail is not None:
                        break
                state = self._read_initial_state(page)
                if state:
                    detail = parse_xhs_note_detail(state, note_url=target_url)
                    if detail is not None:
                        break
                err_code, _ = self._check_risk_or_offline(page, tracker)
                if err_code:
                    break
                dom_detail = self._dom_extract_note_detail(page, target_url=target_url)
                if dom_detail is not None:
                    detail = dom_detail
                    break
                page.wait_for_timeout(250)

            err_code, reason = self._check_risk_or_offline(page, tracker)
            if detail is None and err_code:
                toast = self._collect_page_toasts(page)
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "note_url": target_url,
                    "detail": None,
                    "error_code": err_code,
                    "message": f"{reason} | Toast: {toast}" if toast else reason,
                    "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                    "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
                }

            if detail is None:
                toast = self._collect_page_toasts(page)
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "note_url": target_url,
                    "detail": None,
                    "error_code": "NOTE_NOT_FOUND",
                    "message": f"未能解析到笔记详情（可能已删除、无 xsec_token 或被限流）{f' | Toast: {toast}' if toast else ''}",
                }

            if summary_hint:
                for k in (
                    "xsec_token",
                    "xsec_source",
                    "title",
                    "author_id",
                    "author_name",
                    "publish_time",
                    "publish_time_text",
                    "liked_count",
                    "collected_count",
                    "comment_count",
                ):
                    if not detail.get(k) and summary_hint.get(k):
                        detail[k] = summary_hint[k]
                if not detail.get("images") and summary_hint.get("images"):
                    detail["images"] = list(summary_hint["images"])

            if fetch_comments and max_comments > 0:
                detail["comments"] = self._collect_comments_on_page(
                    page, tracker, note_id=detail["note_id"], max_comments=max(1, int(max_comments))
                )

            return {
                "ok": True,
                "platform": self.platform_code,
                "note_url": detail["note_url"],
                "detail": detail,
                "message": "获取笔记详情成功",
            }
        finally:
            self._detach_network_tracker(page, tracker)

    def get_note_detail(
        self,
        note_url_or_item: Union[str, Dict[str, Any]],
        user_data_dir: Union[str, Path],
        *,
        fetch_comments: bool = True,
        max_comments: int = 20,
        headless: bool = True,
    ) -> Dict[str, Any]:
        items = self.get_note_details_batch(
            [note_url_or_item],
            user_data_dir,
            fetch_comments=fetch_comments,
            max_comments=max_comments,
            headless=headless,
        )
        return items[0] if items else {"ok": False, "platform": self.platform_code, "error_code": "EMPTY", "detail": None}

    def _fetch_details_on_page_batch(
        self,
        page: Any,
        note_urls_or_items: Sequence[Union[str, Dict[str, Any]]],
        *,
        fetch_comments: bool = True,
        max_comments: int = 20,
        pause_range: Tuple[float, float] = (2.5, 5.0),
    ) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        total = len(note_urls_or_items)
        for idx, entry in enumerate(note_urls_or_items):
            summary_hint = entry if isinstance(entry, dict) else None
            raw_url = str((entry.get("note_url") or entry.get("note_id") or "") if isinstance(entry, dict) else entry).strip()
            note_id, xsec_token, _ = parse_xhs_note_url(raw_url)
            if not note_id and isinstance(entry, dict):
                note_id = str(entry.get("note_id") or "").strip()
                xsec_token = str(entry.get("xsec_token") or "").strip()
            if not note_id:
                results.append({"ok": False, "platform": self.platform_code, "note_url": raw_url, "detail": None, "error_code": "INVALID_URL", "message": "无法解析有效小红书 24 位 note_id"})
                continue
            target_url = raw_url if raw_url.startswith("http") else build_xhs_note_url(note_id, xsec_token=xsec_token)
            if idx > 0:
                human_pause(*pause_range)
            t_item = time.monotonic()
            try:
                res = self._fetch_detail_on_page(
                    page,
                    target_url,
                    summary_hint=summary_hint,
                    fetch_comments=fetch_comments,
                    max_comments=max_comments,
                )
            except Exception as exc:
                res = {"ok": False, "platform": self.platform_code, "note_url": target_url, "detail": None, "error_code": "BROWSER_ERROR", "message": str(exc)}
            results.append(res)
            cost_s = round(time.monotonic() - t_item, 1)
            if res.get("ok") and isinstance(res.get("detail"), dict):
                det = res["detail"]
                logger.info(
                    f"[小红书动作] [详情 {idx + 1}/{total}] 成功《{det.get('title') or note_id}》"
                    f"| 拉回评论: {len(det.get('comments') or [])} 条 | 耗时: {cost_s}s"
                )
            else:
                logger.warning(
                    f"[小红书动作] [详情 {idx + 1}/{total}] 失败 [{res.get('error_code', '')}] "
                    f"note={note_id} | 耗时: {cost_s}s | {res.get('message', '')}"
                )
            if res.get("is_risk_blocked") or res.get("is_offline"):
                break
        return results

    def get_note_details_batch(
        self,
        note_urls_or_items: Sequence[Union[str, Dict[str, Any]]],
        user_data_dir: Union[str, Path],
        *,
        fetch_comments: bool = True,
        max_comments: int = 20,
        headless: bool = True,
        pause_range: Tuple[float, float] = (2.5, 5.0),
    ) -> List[Dict[str, Any]]:
        """复用单个浏览器会话批量抓取笔记详情、发布时间与评论区，大幅减少冷启耗时与风控概率。"""
        if not note_urls_or_items:
            return []
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return [
                {"ok": False, "platform": self.platform_code, "note_url": str(u.get("note_url") if isinstance(u, dict) else u), "detail": None, "error_code": "INVALID_ARGUMENT", "message": str(exc)}
                for u in note_urls_or_items
            ]

        results: List[Dict[str, Any]] = []
        total = len(note_urls_or_items)
        logger.info(
            f"[小红书动作] 打开浏览器开始批量抓取 {total} 篇笔记详情与评论"
            f"（篇间停顿={pause_range[0]:.1f}~{pause_range[1]:.1f}s, headless={headless}）..."
        )
        try:
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (_ctx, page):
                results = self._fetch_details_on_page_batch(
                    page,
                    note_urls_or_items,
                    fetch_comments=fetch_comments,
                    max_comments=max_comments,
                    pause_range=pause_range,
                )
            return results
        except XhsLockTimeoutError as exc:
            return [
                {"ok": False, "platform": self.platform_code, "note_url": str(u.get("note_url") if isinstance(u, dict) else u), "detail": None, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
                for u in note_urls_or_items
            ]
        except Exception as exc:
            if results:
                return results
            return [
                {"ok": False, "platform": self.platform_code, "note_url": str(u.get("note_url") if isinstance(u, dict) else u), "detail": None, "error_code": "BROWSER_ERROR", "message": str(exc)}
                for u in note_urls_or_items
            ]

    def _activate_comment_input(self, page: Any, wait_sec: float = 12.0) -> Any:
        triggers = (
            ".inner-when-not-active",
            "span:has-text('说点什么')",
            ".not-active",
            ".engage-bar-style .content-edit",
            ".input-box .content-edit",
            ".content-edit",
        )
        editors = (
            "#content-textarea",
            "p#content-textarea",
            ".comment-input [contenteditable='true']",
            "[contenteditable='true']",
        )

        def _find_active_editor() -> Any:
            try:
                inactive = page.locator(".inner-when-not-active").first
                if inactive.count() > 0 and inactive.is_visible():
                    return None
            except Exception:
                pass
            for sel in editors:
                loc = page.locator(sel).first
                try:
                    if loc.count() > 0 and loc.is_visible():
                        try:
                            unblocked = loc.evaluate(
                                """(el) => {
                                    const r = el.getBoundingClientRect();
                                    if (r.width <= 0 || r.height <= 0) return false;
                                    const hit = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
                                    return !hit || el === hit || el.contains(hit);
                                }"""
                            )
                            if not unblocked:
                                continue
                        except Exception:
                            pass
                        return loc
                except Exception:
                    continue
            return None

        deadline = time.monotonic() + max(0.5, float(wait_sec))
        while time.monotonic() < deadline:
            active = _find_active_editor()
            if active is not None:
                return active
            for sel in triggers:
                loc = page.locator(sel).first
                try:
                    if loc.count() > 0 and loc.is_visible():
                        loc.click(timeout=2500)
                        page.wait_for_timeout(250)
                        break
                except Exception:
                    continue
            active = _find_active_editor()
            if active is not None:
                return active
            page.wait_for_timeout(300)
        return None

    def _click_reply_button(
        self,
        page: Any,
        reply_to_comment_id: str,
        *,
        tracker: Optional[Dict[str, Any]] = None,
        expand_parent_comment_id: str = "",
        max_scroll_rounds: int = 22,
    ) -> bool:
        target_sel = f"#comment-{reply_to_comment_id}, [data-id='{reply_to_comment_id}']"
        expanded_parent = False

        def _try_click_visible_target() -> bool:
            target = page.locator(target_sel).first
            try:
                if target.count() == 0:
                    return False
                try:
                    target.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
                except Exception:
                    target.scroll_into_view_if_needed()
                page.wait_for_timeout(300)
                # 严禁将各候选合并为单一逗号选择器：子评论与含“回复”字样正文的 span 出现在 .interactions 之前，
                # 合并选择器按 DOM 顺序 .first 会误点正文里的纯文本 span。必须按结构优先级逐一匹配。
                reply_btn = None
                for btn_sel in (
                    ".interactions .reply.icon-container",
                    ".reply.icon-container",
                    ".interactions .reply",
                    ".reply",
                    "button:has-text('回复')",
                    "span:has-text('回复')",
                ):
                    cand_btn = target.locator(btn_sel).first
                    try:
                        if cand_btn.count() > 0 and cand_btn.is_visible():
                            reply_btn = cand_btn
                            break
                    except Exception:
                        continue
                if reply_btn is None:
                    return False

                for attempt in range(2):
                    try:
                        reply_btn.click(timeout=3000)
                    except TypeError:
                        reply_btn.click()
                    page.wait_for_timeout(400)
                    banner_ok = self._is_reply_banner_active(page)
                    if banner_ok is None or banner_ok is True:
                        return True
                    if attempt == 0 and hasattr(page, "evaluate"):
                        try:
                            page.evaluate(
                                """() => {
                                    const s = document.querySelector('.note-scroller');
                                    if (s) s.scrollTop = Math.max(0, s.scrollTop - 160);
                                }"""
                            )
                            target.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
                            page.wait_for_timeout(250)
                        except Exception:
                            pass
            except Exception:
                return False
            return False

        def _maybe_expand_hinted_parent() -> None:
            nonlocal expanded_parent
            if expanded_parent or not expand_parent_comment_id:
                return
            before_pl = len((tracker or {}).get("comment_payloads") or [])
            if self._try_expand_sub_comments(page, expand_parent_comment_id):
                expanded_parent = True
                wait_end = time.monotonic() + 2.5
                while time.monotonic() < wait_end:
                    if page.locator(target_sel).count() > 0:
                        break
                    if tracker is not None and len(tracker.get("comment_payloads") or []) > before_pl:
                        page.wait_for_timeout(200)
                        break
                    page.wait_for_timeout(200)

        no_more_rounds = 0
        empty_rounds = 0
        for _ in range(max(1, int(max_scroll_rounds))):
            _maybe_expand_hinted_parent()
            if _try_click_visible_target():
                return True

            before_pl = len((tracker or {}).get("comment_payloads") or [])
            self._scroll_comment_container(page)

            if tracker is not None:
                err_c, _ = self._check_risk_or_offline(page, tracker)
                if err_c:
                    return False
                wait_end = time.monotonic() + 2.5
                while time.monotonic() < wait_end and len(tracker.get("comment_payloads") or []) == before_pl:
                    err_c, _ = self._check_risk_or_offline(page, tracker)
                    if err_c:
                        return False
                    page.wait_for_timeout(200)
                if len(tracker.get("comment_payloads") or []) == before_pl:
                    top_pls = tracker.get("top_comment_payloads") or []
                    last_data = (top_pls[-1].get("data") if top_pls and isinstance(top_pls[-1], dict) else {}) or {}
                    if isinstance(last_data, dict) and last_data.get("has_more") is False:
                        no_more_rounds += 1
                        if no_more_rounds >= 2:
                            break
                    elif not tracker.get("comment_payloads"):
                        try:
                            dom_cmt_cnt = page.locator("[id^='comment-']").count()
                        except Exception:
                            dom_cmt_cnt = 0
                        if dom_cmt_cnt == 0:
                            empty_rounds += 1
                            if empty_rounds >= 3:
                                break
                else:
                    no_more_rounds = 0
                    empty_rounds = 0
            else:
                page.wait_for_timeout(800)

        # 未传父评提示时，目标可能是某条主评下折叠在「展开 N 条回复」里的楼中楼子评论；有界展开兜底排查
        if not expand_parent_comment_id and hasattr(page, "locator"):
            show_more_sel = (
                ".comments-container .show-more:not([data-acp-expanded]), "
                ".note-scroller .show-more:not([data-acp-expanded])"
            )
            for _ in range(12):
                btn = page.locator(show_more_sel).first
                try:
                    if btn.count() == 0 or not btn.is_visible():
                        break
                    txt = str(btn.inner_text() or "").strip()
                    if "展开" not in txt:
                        try:
                            btn.evaluate("el => el.setAttribute('data-acp-expanded', '1')")
                        except Exception:
                            pass
                        continue
                    try:
                        btn.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
                    except Exception:
                        btn.scroll_into_view_if_needed()
                    before_pl = len((tracker or {}).get("comment_payloads") or [])
                    btn.click(timeout=2000)
                    wait_end = time.monotonic() + 2.0
                    while time.monotonic() < wait_end:
                        if page.locator(target_sel).count() > 0:
                            break
                        if tracker is not None and len(tracker.get("comment_payloads") or []) > before_pl:
                            page.wait_for_timeout(200)
                            break
                        page.wait_for_timeout(150)
                    if _try_click_visible_target():
                        return True
                    try:
                        if btn.count() > 0:
                            btn.evaluate("el => el.setAttribute('data-acp-expanded', '1')")
                    except Exception:
                        pass
                except Exception:
                    break
        return False

    def post_comment(
        self,
        note_url: str,
        text: str,
        user_data_dir: Union[str, Path],
        *,
        reply_to_comment_id: str = "",
        reply_parent_comment_id: str = "",
        image_paths: Optional[List[str]] = None,
        dry_run: bool = False,
        headless: bool = False,
    ) -> Dict[str, Any]:
        raw_url = str(note_url or "").strip()
        note_id, xsec_token, _ = parse_xhs_note_url(raw_url)
        clean_text = str(text or "").strip()
        if not note_id:
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "error_code": "INVALID_URL", "message": "无法解析有效的小红书 note_id"}
        if not clean_text:
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "post_id": note_id, "error_code": "EMPTY_CONTENT", "message": "评论正文不能为空"}

        normalized_images: List[str] = []
        for p in image_paths or []:
            path_obj = Path(str(p))
            if not path_obj.is_file():
                return {"ok": False, "platform": self.platform_code, "url": raw_url, "post_id": note_id, "error_code": "IMAGE_FILE_NOT_FOUND", "message": f"待上传评论图片不存在: {p}"}
            normalized_images.append(str(path_obj.resolve()))

        target_url = raw_url if raw_url.startswith("http") else build_xhs_note_url(note_id, xsec_token=xsec_token)
        try:
            resolved_dir = normalize_xhs_user_data_dir(user_data_dir)
        except ValueError as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "error_code": "INVALID_ARGUMENT", "message": str(exc)}

        try:
            with open_xhs_persistent_page(resolved_dir, headless=headless) as (ctx, page):
                tracker = self._attach_network_tracker(page)
                self._goto_resilient(page, target_url, timeout=25000)
                try:
                    page.wait_for_load_state("domcontentloaded", timeout=8000)
                except Exception:
                    pass

                online, _uid, _nick = self._wait_user_me_online(page, tracker, wait_sec=5.0)
                err_code, reason = self._check_risk_or_offline(page, tracker)
                if not online and not err_code and self._has_session_cookies(ctx):
                    online = True
                if err_code == "RISK_CONTROL_BLOCKED":
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "dry_run": dry_run, "error_code": err_code, "message": reason, "is_risk_blocked": True}
                if not online or err_code == "ACCOUNT_OFFLINE":
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "dry_run": dry_run, "error_code": "ACCOUNT_OFFLINE", "message": reason or f"发评账号 ({resolved_dir}) 未登录或已掉线", "is_offline": True}

                if reply_to_comment_id:
                    cmt_dl = time.monotonic() + 8.0
                    while time.monotonic() < cmt_dl:
                        err_code, reason = self._check_risk_or_offline(page, tracker)
                        if err_code:
                            toast = self._collect_page_toasts(page)
                            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": err_code, "message": f"{reason} | Toast: {toast}" if toast else reason, "is_offline": (err_code == "ACCOUNT_OFFLINE"), "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED")}
                        if tracker.get("comment_payloads") or page.locator("[id^='comment-']").count() > 0:
                            break
                        page.wait_for_timeout(200)
                    page.wait_for_timeout(400)
                    found_reply = self._click_reply_button(
                        page,
                        reply_to_comment_id,
                        tracker=tracker,
                        expand_parent_comment_id=reply_parent_comment_id,
                    )
                    if not found_reply:
                        err_code, reason = self._check_risk_or_offline(page, tracker)
                        toast = self._collect_page_toasts(page)
                        if err_code:
                            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": err_code, "message": f"{reason} | Toast: {toast}" if toast else reason, "is_offline": (err_code == "ACCOUNT_OFFLINE"), "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED")}
                        if toast and any(k in toast for k in ("频繁", "验证", "风控", "异常")):
                            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "RISK_CONTROL_BLOCKED", "message": f"页面触发风控提示 | Toast: {toast}", "is_risk_blocked": True}
                        try:
                            dom_cmt_cnt = page.locator("[id^='comment-']").count()
                        except Exception:
                            dom_cmt_cnt = 0
                        if not tracker.get("comment_payloads") and dom_cmt_cnt == 0:
                            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "COMMENT_LIST_NOT_LOADED", "message": f"笔记评论区未完成加载（未收到评论列表数据），已中止回复目标评论 {reply_to_comment_id}"}
                        return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "REPLY_TARGET_NOT_FOUND", "message": f"未在评论区找到目标评论 {reply_to_comment_id}，为防止错发主评已中止"}

                editor = self._activate_comment_input(page, wait_sec=12.0)
                if editor is None:
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "COMMENT_INPUT_NOT_FOUND", "message": "未能定位小红书评论输入框（可能该笔记已关闭评论或页面结构变更）"}

                if reply_to_comment_id and self._is_reply_banner_active(page) is False:
                    reclicked = self._click_reply_button(
                        page,
                        reply_to_comment_id,
                        tracker=tracker,
                        expand_parent_comment_id=reply_parent_comment_id,
                        max_scroll_rounds=2,
                    )
                    if not reclicked or self._is_reply_banner_active(page) is False:
                        return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "REPLY_TARGET_NOT_FOUND", "message": f"未能维持回复目标评论 {reply_to_comment_id} 的激活状态，为防止错发主评已中止"}

                sent_with_images = False
                if normalized_images:
                    file_input = page.locator(".comment-input input[type='file'], .input-box input[type='file']").first
                    if file_input.count() == 0:
                        return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run, "error_code": "IMAGE_COMMENT_NOT_SUPPORTED", "message": "当前小红书 Web 端评论输入框未提供图片上传入口，已严格拒绝发送（不会静默丢弃图片）"}
                    file_input.set_input_files(normalized_images)
                    sent_with_images = True
                    human_pause(0.8, 1.5)

                if dry_run:
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "url": target_url,
                        "post_id": note_id,
                        "text": clean_text,
                        "reply_to_comment_id": reply_to_comment_id,
                        "sent_with_images": sent_with_images,
                        "dry_run": True,
                        "message": "dry_run 预检通过：账号在线、未触发风控且评论输入框已就绪（未真实发送）",
                    }

                human_pause(0.5, 1.0)
                human_type(page, editor, clean_text)
                human_pause(0.4, 0.9)

                submit_btn = page.locator("button.btn.submit, button.submit, button:has-text('发送')").first
                if submit_btn.count() == 0 or not submit_btn.is_visible():
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "text": clean_text, "reply_to_comment_id": reply_to_comment_id, "error_code": "SUBMIT_BUTTON_NOT_FOUND", "message": "未能找到评论发送按钮"}

                before_posts = len(tracker["post_comment_payloads"])
                before_events = len(tracker.get("post_comment_events") or [])
                submit_btn.click()
                return self._await_and_validate_comment_post(
                    page,
                    tracker,
                    before_posts=before_posts,
                    before_events=before_events,
                    target_url=target_url,
                    note_id=note_id,
                    clean_text=clean_text,
                    reply_to_comment_id=reply_to_comment_id,
                    sent_with_images=sent_with_images,
                )
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "post_id": note_id, "error_code": "BROWSER_ERROR", "message": str(exc)}

    def _await_and_validate_comment_post(
        self,
        page: Any,
        tracker: Dict[str, Any],
        *,
        before_posts: int,
        before_events: int,
        target_url: str,
        note_id: str,
        clean_text: str,
        reply_to_comment_id: str = "",
        sent_with_images: bool = False,
    ) -> Dict[str, Any]:
        deadline = time.monotonic() + 12.0
        while (
            time.monotonic() < deadline
            and len(tracker["post_comment_payloads"]) == before_posts
            and len(tracker.get("post_comment_events") or []) == before_events
        ):
            err_code, reason = self._check_risk_or_offline(page, tracker)
            if err_code:
                toast = self._collect_page_toasts(page)
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "url": target_url,
                    "post_id": note_id,
                    "text": clean_text,
                    "reply_to_comment_id": reply_to_comment_id,
                    "error_code": err_code,
                    "message": f"{reason} | Toast: {toast}" if toast else reason,
                    "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                    "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
                }
            page.wait_for_timeout(250)

        post_events = tracker.get("post_comment_events") or []
        latest_ev = post_events[-1] if len(post_events) > before_events else None
        if latest_ev is not None:
            ev_status = safe_int(latest_ev.get("status"), 200)
            ev_verify = str(latest_ev.get("verify_type") or "").strip()
            if ev_status in (461, 471) or ev_verify:
                toast = self._collect_page_toasts(page)
                vtag = f" (VerifyType={ev_verify})" if ev_verify else ""
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "url": target_url,
                    "post_id": note_id,
                    "text": clean_text,
                    "reply_to_comment_id": reply_to_comment_id,
                    "error_code": "RISK_CONTROL_BLOCKED",
                    "message": f"发评接口返回 HTTP {ev_status} 风控拦截{vtag}{f' | Toast: {toast}' if toast else ''}",
                    "is_risk_blocked": True,
                }

        err_code, reason = self._check_risk_or_offline(page, tracker)
        if err_code:
            toast = self._collect_page_toasts(page)
            return {
                "ok": False,
                "platform": self.platform_code,
                "url": target_url,
                "post_id": note_id,
                "text": clean_text,
                "reply_to_comment_id": reply_to_comment_id,
                "error_code": err_code,
                "message": f"{reason} | Toast: {toast}" if toast else reason,
                "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
            }

        if len(tracker["post_comment_payloads"]) == before_posts:
            toast = self._collect_page_toasts(page)
            return {
                "ok": False,
                "platform": self.platform_code,
                "url": target_url,
                "post_id": note_id,
                "text": clean_text,
                "reply_to_comment_id": reply_to_comment_id,
                "error_code": "COMMENT_RESPONSE_TIMEOUT",
                "message": f"已点击发送，但 12s 内未捕获到 /comment/post 响应{f' | Toast: {toast}' if toast else ''}",
            }

        resp_body = tracker["post_comment_payloads"][-1]
        code = resp_body.get("code")
        success = resp_body.get("success")
        if success is False or code not in (0, None):
            msg = str(resp_body.get("msg") or "发送评论失败")
            toast = self._collect_page_toasts(page)
            full_msg = f"服务端拒绝评论 (code={code}): {msg}{f' | Toast: {toast}' if toast else ''}"
            is_risk = code in _RISK_API_CODES or any(w in full_msg for w in ("验证", "禁言", "违规", "异常"))
            return {
                "ok": False,
                "platform": self.platform_code,
                "url": target_url,
                "post_id": note_id,
                "text": clean_text,
                "reply_to_comment_id": reply_to_comment_id,
                "error_code": "RISK_CONTROL_BLOCKED" if is_risk else f"API_ERROR_{code}",
                "message": full_msg,
                "is_risk_blocked": is_risk,
            }

        page.wait_for_timeout(600)
        err_code, reason = self._check_risk_or_offline(page, tracker)
        if err_code:
            toast = self._collect_page_toasts(page)
            return {
                "ok": False,
                "platform": self.platform_code,
                "url": target_url,
                "post_id": note_id,
                "text": clean_text,
                "reply_to_comment_id": reply_to_comment_id,
                "error_code": err_code,
                "message": f"{reason} | Toast: {toast}" if toast else reason,
                "is_offline": (err_code == "ACCOUNT_OFFLINE"),
                "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
            }

        data_obj = resp_body.get("data") if isinstance(resp_body.get("data"), dict) else {}
        comment_obj = data_obj.get("comment") if isinstance(data_obj.get("comment"), dict) else {}
        new_comment_id = str(
            comment_obj.get("id")
            or comment_obj.get("comment_id")
            or data_obj.get("comment_id")
            or data_obj.get("id")
            or ""
        ).strip()
        if not new_comment_id:
            toast = self._collect_page_toasts(page)
            data_keys = sorted(data_obj.keys())
            return {
                "ok": False,
                "platform": self.platform_code,
                "url": target_url,
                "post_id": note_id,
                "text": clean_text,
                "reply_to_comment_id": reply_to_comment_id,
                "error_code": "COMMENT_ID_MISSING",
                "message": f"发评接口未返回有效评论 ID (data_keys={data_keys})，按安全准则拒绝判定成功{f' | Toast: {toast}' if toast else ''}",
                "is_risk_blocked": False,
            }

        return {
            "ok": True,
            "platform": self.platform_code,
            "url": target_url,
            "post_id": note_id,
            "comment_id": new_comment_id,
            "text": clean_text,
            "reply_to_comment_id": reply_to_comment_id,
            "sent_with_images": sent_with_images,
            "dry_run": False,
            "message": "评论已发送并收到服务端确认，等待他号公开可见性抽检",
        }

    def verify_comment_visible(
        self,
        note_url: str,
        *,
        comment_id: str = "",
        expected_text: str = "",
        reply_to_comment_id: str = "",
        viewer_user_data_dir: Union[str, Path] = "",
        max_comments: int = 80,
        headless: bool = True,
    ) -> Dict[str, Any]:
        raw_url = str(note_url or "").strip()
        note_id, xsec_token, _ = parse_xhs_note_url(raw_url)
        if not note_id:
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "verdict": "inconclusive", "error_code": "INVALID_URL", "message": "无法解析有效的小红书 note_id"}
        if not str(comment_id or "").strip() and not str(expected_text or "").strip():
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "verdict": "inconclusive", "error_code": "INVALID_ARGUMENT", "message": "comment_id 与 expected_text 至少需提供一个"}

        target_url = raw_url if raw_url.startswith("http") else build_xhs_note_url(note_id, xsec_token=xsec_token)
        viewer_dir_raw = str(viewer_user_data_dir or "").strip()
        ctx_mgr = (
            open_xhs_persistent_page(normalize_xhs_user_data_dir(viewer_dir_raw), headless=headless)
            if viewer_dir_raw
            else open_xhs_ephemeral_page(headless=headless)
        )

        try:
            with ctx_mgr as (_ctx, page):
                tracker = self._attach_network_tracker(page)
                self._goto_resilient(page, target_url, timeout=25000)
                if hasattr(page, "wait_for_load_state"):
                    try:
                        page.wait_for_load_state("domcontentloaded", timeout=10000)
                    except Exception:
                        pass

                comments, has_more = self._collect_comments_with_meta(
                    page,
                    tracker,
                    note_id=note_id,
                    max_comments=max(1, int(max_comments)),
                    stop_comment_id=comment_id,
                    stop_expected_text=expected_text,
                    expand_parent_comment_id=reply_to_comment_id,
                )
                err_code, reason = self._check_risk_or_offline(page, tracker)

                if not comments and err_code:
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "scanned_comments": 0, "error_code": err_code, "message": f"验存受阻（无法确定是否被折叠）: {reason}", "is_offline": (err_code == "ACCOUNT_OFFLINE"), "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED")}

                if not tracker["comment_payloads"] and not comments:
                    return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "scanned_comments": 0, "error_code": "COMMENTS_NOT_LOADED", "message": "未能拉取到评论接口数据（可能访客态被登录墙拦截），建议配置独立观察号 viewer_user_data_dir"}

                note_detail: Optional[Dict[str, Any]] = None
                feed_payloads = tracker.get("feed_payloads") or []
                if feed_payloads:
                    note_detail = parse_xhs_note_detail(feed_payloads[-1], note_url=target_url)

                matched = match_verified_comment(comments, comment_id=comment_id, expected_text=expected_text)
                if matched is not None:
                    mid = str(matched.get("reply_id") or "")
                    sub_replies = [
                        c for c in comments
                        if str(c.get("reply_id") or "") != mid
                        and (str(c.get("parent_id") or "") == mid or str(c.get("reply_to_id") or "") == mid)
                    ]
                    if safe_int(matched.get("replies"), 0) > len(sub_replies) and mid:
                        before_pl = len(tracker.get("comment_payloads") or [])
                        if self._try_expand_sub_comments(page, mid):
                            wait_end = time.monotonic() + 2.5
                            while time.monotonic() < wait_end and len(tracker.get("comment_payloads") or []) == before_pl:
                                page.wait_for_timeout(200)
                            for pl in (tracker.get("comment_payloads") or [])[before_pl:]:
                                comments = _merge_xhs_comments(comments, parse_xhs_comments(pl, note_id=note_id))
                            sub_replies = [
                                c for c in comments
                                if str(c.get("reply_id") or "") != mid
                                and (str(c.get("parent_id") or "") == mid or str(c.get("reply_to_id") or "") == mid)
                            ]
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "url": target_url,
                        "verdict": "visible",
                        "matched_comment": matched,
                        "likes": safe_int(matched.get("likes"), 0),
                        "sub_replies": sub_replies,
                        "all_comments": comments,
                        "note_detail": note_detail,
                        "scanned_comments": len(comments),
                        "message": "公开视角验存成功：目标评论真实可见",
                    }

                if has_more:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": target_url,
                        "verdict": "inconclusive",
                        "scan_truncated": True,
                        "scanned_comments": len(comments),
                        "likes": 0,
                        "sub_replies": [],
                        "all_comments": comments,
                        "note_detail": note_detail,
                        "error_code": "SCAN_TRUNCATED",
                        "message": f"大热帖评论未扫完（已扫 {len(comments)} 条且仍有更多），暂不判定折叠",
                    }

                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "url": target_url,
                    "verdict": "not_visible",
                    "scanned_comments": len(comments),
                    "likes": 0,
                    "sub_replies": [],
                    "all_comments": comments,
                    "note_detail": note_detail,
                    "message": f"已扫完 {len(comments)} 条公开评论，未找到目标评论（可能已被系统折叠或删除）",
                }
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "error_code": "BROWSER_ERROR", "message": str(exc)}


# ==============================================================================
# 四、常驻单实例浏览器会话与 6 大解耦原子动作（XhsBrowserSession）
# ==============================================================================

XHS_NOTIFICATION_URL = "https://www.xiaohongshu.com/notification"


class XhsBrowserSession:
    """
    小红书 Web 端常驻单实例持久化浏览器会话与 6 大独立原子动作：
    - 启动一次长期复用，零冷启销毁，绝不调用 `bring_to_front()` 抢焦点；
    - 全程使用真实点击、真实鼠标滚轮与正常键盘输入，不含 JS 假事件或 DOM 污染；
    - 完全不碰 MongoDB、LLM 或推广业务规则。
    """

    platform_code = PLATFORM_XIAOHONGSHU

    def __init__(
        self,
        user_data_dir: Union[str, Path],
        *,
        headless: bool = False,
        no_proxy: bool = True,
        lock_timeout_sec: float = 90.0,
        playwright: Optional[Any] = None,
    ) -> None:
        self.user_data_dir = normalize_xhs_user_data_dir(user_data_dir)
        self.headless = bool(headless)
        self.no_proxy = bool(no_proxy)
        self.lock_timeout_sec = max(1.0, float(lock_timeout_sec))
        self._external_pw = playwright
        self._own_pw: Any = None
        self._lock_cm: Any = None
        self.context: Any = None
        self.page: Any = None
        self._xhs = XhsClient()

    def __enter__(self) -> "XhsBrowserSession":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    def is_alive(self) -> bool:
        if self.context is None or self.page is None:
            return False
        try:
            if self.page.is_closed():
                return False
            try:
                self.page.get_by_role("button", name="重新加载").first.wait_for(state="visible", timeout=200)
                return False
            except Exception:
                return True
        except Exception:
            return False

    def start(self) -> "XhsBrowserSession":
        if self.is_alive():
            return self
        self.close()
        self.user_data_dir.mkdir(parents=True, exist_ok=True)
        try:
            self._lock_cm = _user_data_dir_lock(str(self.user_data_dir), timeout=self.lock_timeout_sec)
            self._lock_cm.__enter__()
        except UserDataDirLockTimeoutError as exc:
            self._lock_cm = None
            raise XhsLockTimeoutError(str(exc)) from exc

        try:
            if self._external_pw is not None:
                pw = self._external_pw
            else:
                self._own_pw = _require_sync_playwright()().start()
                pw = self._own_pw

            kwargs: Dict[str, Any] = {
                "channel": "chrome",
                "user_data_dir": str(self.user_data_dir),
                "headless": self.headless,
                "args": _build_session_launch_args(headless=self.headless, no_proxy=self.no_proxy),
                "ignore_default_args": _session_ignore_default_args(),
            }
            if self.headless:
                kwargs["viewport"] = dict(_DEFAULT_HEADLESS_VIEWPORT)
            else:
                kwargs["no_viewport"] = True

            mode_label = "无头静默" if self.headless else "有界面桌面"
            logger.info(f"🌐 [常驻浏览器|{self.user_data_dir.name}] 正在启动独立 Chrome 会话（{mode_label}）...")
            self.context = pw.chromium.launch_persistent_context(**kwargs)
            self.page = self.context.pages[0] if self.context.pages else self.context.new_page()
            self._trim_extra_tabs()
            return self
        except BaseException:
            self.close()
            raise

    def ensure_alive(self) -> Any:
        if not self.is_alive():
            self.start()
        self._trim_extra_tabs()
        return self.page

    def close(self) -> None:
        try:
            if self.context is not None:
                try:
                    self.context.close()
                except Exception:
                    pass
                self.context = None
                self.page = None
        finally:
            if self._own_pw is not None:
                try:
                    self._own_pw.stop()
                except Exception:
                    pass
                self._own_pw = None
            if self._lock_cm is not None:
                try:
                    self._lock_cm.__exit__(None, None, None)
                except Exception:
                    pass
                self._lock_cm = None

    def _trim_extra_tabs(self) -> None:
        if self.context is None or self.page is None:
            return
        try:
            for p in list(self.context.pages):
                if p != self.page:
                    try:
                        p.close()
                    except Exception:
                        pass
        except Exception:
            pass

    def release_idle_memory(self) -> bool:
        """空闲等待前将闲置标签页切至 about:blank 释放重型 SPA 内存（不关窗口、不抢焦点）。"""
        if not self.is_alive():
            return False
        try:
            cur_url = str(getattr(self.page, "url", "") or "").lower()
            if cur_url != "about:blank":
                self.page.goto("about:blank", wait_until="commit", timeout=5000)
            self._trim_extra_tabs()
            logger.info(f"🧹 [常驻浏览器|{self.user_data_dir.name}] 空闲已切换空白页释放内存")
            return True
        except Exception:
            return False

    def _risk_result(self, err_code: str, reason: str, page: Any, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        toast = self._xhs._collect_page_toasts(page)
        out: Dict[str, Any] = {
            "ok": False,
            "platform": self.platform_code,
            "error_code": err_code,
            "message": f"{reason} | Toast: {toast}" if toast else reason,
            "is_offline": (err_code == "ACCOUNT_OFFLINE"),
            "is_risk_blocked": (err_code == "RISK_CONTROL_BLOCKED"),
        }
        if extra:
            out.update(extra)
        return out

    # ------------------------------------------------------------------
    # 原子动作 1：确保页面在线且无风控拦截
    # ------------------------------------------------------------------
    def ensure_online(self) -> Dict[str, Any]:
        try:
            page = self.ensure_alive()
            tracker = self._xhs._attach_network_tracker(page)
            try:
                cur_url = str(getattr(page, "url", "") or "").lower()
                if "xiaohongshu.com" not in cur_url or "rednote.com" in cur_url:
                    self._xhs._goto_resilient(page, XHS_EXPLORE_URL, timeout=20000)

                online, uid, nickname = self._xhs._wait_user_me_online(page, tracker, wait_sec=6.0)
                err_code, reason = self._xhs._check_risk_or_offline(page, tracker)
                if not online and not err_code and self._xhs._has_session_cookies(self.context):
                    online = True
                if err_code:
                    return self._risk_result(err_code, reason, page)
                if online:
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "online": True,
                        "user_id": uid,
                        "nickname": nickname,
                        "message": "常驻会话在线正常",
                    }
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "online": False,
                    "error_code": "ACCOUNT_OFFLINE",
                    "is_offline": True,
                    "is_risk_blocked": False,
                    "message": "未检测到有效登录态，请先扫码登录",
                }
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "BROWSER_ERROR", "message": str(exc)}

    # ------------------------------------------------------------------
    # 原子动作 2：通过真实搜索框输入关键词搜索（避开蜜罐、无假事件）
    # ------------------------------------------------------------------
    @staticmethod
    def _find_real_search_box(page: Any) -> Any:
        for sel in ("textarea#search-input-in-feeds", "textarea#search-input-ai", "input#search-input"):
            loc = page.locator(sel).first
            try:
                if loc.count() == 0:
                    continue
                valid = loc.evaluate(
                    """el => {
                        if (!el) return false;
                        if (el.hasAttribute('data-hp-kind') || el.hasAttribute('button-hp-installed') || el.getAttribute('aria-hidden') === 'true') return false;
                        const cs = window.getComputedStyle(el);
                        if (!cs || cs.display === 'none' || cs.visibility === 'hidden' || parseFloat(cs.opacity || '1') < 0.5) return false;
                        const r = el.getBoundingClientRect();
                        return r.width > 50 && r.height > 10;
                    }"""
                )
                if valid:
                    return loc
            except Exception:
                continue
        return None

    def _apply_search_sort_once(self, page: Any, tracker: Dict[str, Any], sort: str) -> bool:
        sort_map = {
            "latest": "最新",
            "time_descending": "最新",
            "hot": "最多点赞",
            "popularity_descending": "最多点赞",
        }
        target_label = sort_map.get(str(sort or "").strip().lower(), "")
        if not target_label:
            return False

        filter_dl = time.monotonic() + 2.5
        while time.monotonic() < filter_dl and not tracker.get("search_filter_ready"):
            page.wait_for_timeout(150)

        panel = page.locator("div.filter-panel").first
        try:
            panel_open = panel.count() > 0 and panel.is_visible()
        except Exception:
            panel_open = False

        if not panel_open:
            filter_btn = page.locator("div.filter:visible, button:has-text('筛选'):visible, span:has-text('筛选'):visible").first
            try:
                if filter_btn.count() == 0:
                    return False
                fbox = filter_btn.bounding_box()
                mouse = getattr(page, "mouse", None)
                if fbox and mouse is not None:
                    mouse.move(
                        fbox["x"] + fbox["width"] * 0.5,
                        fbox["y"] + fbox["height"] * 0.5,
                        steps=random.randint(6, 12),
                    )
                else:
                    filter_btn.hover()
                if hasattr(panel, "wait_for"):
                    panel.wait_for(state="visible", timeout=1500)
                else:
                    page.wait_for_timeout(300)
            except Exception:
                return False

        candidates = [target_label, "最热", "热度"] if target_label == "最多点赞" else [target_label]
        for cand in candidates:
            opt_loc = page.locator(
                f"div.filter-panel :not([aria-hidden='true']):not([button-hp-installed]):not([data-hp-kind]):text-is('{cand}')"
            )
            try:
                cnt = opt_loc.count()
            except Exception:
                cnt = 0
            for idx in range(cnt):
                opt = opt_loc.nth(idx)
                try:
                    if not opt.is_visible():
                        continue
                    is_hp = opt.evaluate(
                        """el => {
                            let cur = el;
                            while (cur && cur.nodeType === 1) {
                                if (cur.getAttribute('aria-hidden') === 'true'
                                    || cur.hasAttribute('button-hp-installed')
                                    || cur.hasAttribute('data-hp-kind')) return true;
                                cur = cur.parentElement;
                            }
                            return false;
                        }"""
                    )
                    if is_hp:
                        continue
                    before_cnt = len(tracker["search_payloads"])
                    human_click_locator(page, opt, timeout_ms=4000)
                    wait_dl = time.monotonic() + 10.0
                    while time.monotonic() < wait_dl and len(tracker["search_payloads"]) == before_cnt:
                        page.wait_for_timeout(200)
                    if len(tracker["search_payloads"]) > before_cnt:
                        tracker["search_payloads"] = tracker["search_payloads"][before_cnt:]
                        human_pause(0.6, 1.0)
                        return True
                except Exception:
                    continue
        return False

    def search_keyword(
        self,
        keyword: str,
        *,
        sort: str = "latest",
        limit: int = 20,
    ) -> Dict[str, Any]:
        kw = str(keyword or "").strip()
        if not kw:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "INVALID_ARGUMENT", "message": "搜索关键字不能为空"}
        max_limit = max(1, min(60, int(limit or 20)))

        try:
            page = self.ensure_alive()
            tracker = self._xhs._attach_network_tracker(page)
            try:
                cur_url = str(getattr(page, "url", "") or "").lower()
                if "xiaohongshu.com" not in cur_url or "rednote.com" in cur_url:
                    self._xhs._goto_resilient(page, XHS_EXPLORE_URL, timeout=20000)

                search_box = self._find_real_search_box(page)
                if search_box is None:
                    self._xhs._goto_resilient(page, XHS_EXPLORE_URL, timeout=20000)
                    wait_box = time.monotonic() + 8.0
                    while time.monotonic() < wait_box and search_box is None:
                        err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                        if err_c:
                            return self._risk_result(err_c, reason, page, {"keyword": kw, "items": []})
                        search_box = self._find_real_search_box(page)
                        if search_box is not None:
                            break
                        page.wait_for_timeout(250)

                if search_box is None:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"keyword": kw, "items": []})
                    return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "SEARCH_BOX_NOT_FOUND", "message": "未能定位小红书搜索框"}

                human_click_locator(page, search_box, timeout_ms=5000)
                human_pause(0.2, 0.4)
                page.keyboard.press("Control+A")
                page.keyboard.press("Backspace")
                human_pause(0.15, 0.3)
                human_type_text(page, kw)
                human_pause(0.2, 0.4)

                before_pl = len(tracker["search_payloads"])
                tracker["search_filter_ready"] = False
                page.keyboard.press("Enter")

                dl = time.monotonic() + 14.0
                while time.monotonic() < dl:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"keyword": kw, "items": []})
                    new_pls = tracker["search_payloads"][before_pl:]
                    if any(parse_xhs_search_items(pl) for pl in new_pls):
                        break
                    page.wait_for_timeout(250)

                tracker["search_payloads"] = tracker["search_payloads"][before_pl:]
                err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                if err_c:
                    return self._risk_result(err_c, reason, page, {"keyword": kw, "items": []})

                if sort not in ("", "general"):
                    pre_sort_cnt = len(tracker["search_payloads"])
                    sort_ok = self._apply_search_sort_once(page, tracker, sort=sort)
                    if not sort_ok:
                        human_pause(1.2, 1.8)
                        if len(tracker["search_payloads"]) > pre_sort_cnt:
                            tracker["search_payloads"] = tracker["search_payloads"][pre_sort_cnt:]

                collected: List[Dict[str, Any]] = []
                seen_ids: set[str] = set()

                def _drain_search() -> bool:
                    has_more = True
                    for pl in tracker["search_payloads"]:
                        data = pl.get("data") if isinstance(pl.get("data"), dict) else {}
                        if data.get("has_more") is False:
                            has_more = False
                        for item in parse_xhs_search_items(pl):
                            if item["note_id"] not in seen_ids:
                                seen_ids.add(item["note_id"])
                                collected.append(item)
                    return has_more

                has_more = _drain_search()
                no_new = 0
                for _ in range(3):
                    if len(collected) >= max_limit or not has_more:
                        break
                    before_cnt = len(collected)
                    before_pls = len(tracker["search_payloads"])
                    page.mouse.wheel(0, random.randint(450, 720))
                    human_pause(0.8, 1.5)
                    wait_end = time.monotonic() + 3.5
                    while time.monotonic() < wait_end and len(tracker["search_payloads"]) == before_pls:
                        page.wait_for_timeout(200)
                    err_c, _ = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        break
                    has_more = _drain_search()
                    if len(collected) == before_cnt:
                        no_new += 1
                        if no_new >= 2:
                            break
                    else:
                        no_new = 0

                if not collected:
                    collected = self._xhs._dom_extract_note_cards(page, xsec_source="pc_search")
                if not collected:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"keyword": kw, "items": []})

                try:
                    if hasattr(page, "evaluate"):
                        page.evaluate("() => window.scrollTo(0, 0)")
                    human_pause(0.25, 0.45)
                except Exception:
                    pass

                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "keyword": kw,
                    "items": collected[:max_limit],
                    "message": f"搜索「{kw}」获得 {min(len(collected), max_limit)} 张卡片",
                }
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "keyword": kw, "items": [], "error_code": "BROWSER_ERROR", "message": str(exc)}

    # ------------------------------------------------------------------
    # 原子动作 3：在搜索结果页点击卡片打开原装弹窗并读取正文与前排评论
    # ------------------------------------------------------------------
    def _find_visible_card_link(self, page: Any, note_id: str) -> Any:
        sel = f"section.note-item a.cover[href*='{note_id}']:visible, section.note-item a[href*='{note_id}']:visible"
        loc = page.locator(sel).first
        try:
            if loc.count() > 0:
                return loc
        except Exception:
            pass
        return None

    def _get_scroller_box(self, page: Any) -> Optional[Dict[str, Any]]:
        try:
            sc = page.locator(".note-scroller").first
            if sc.count() > 0:
                return sc.bounding_box()
        except Exception:
            pass
        return None

    @staticmethod
    def _get_scroller_metrics(page: Any) -> Optional[Dict[str, float]]:
        try:
            if not hasattr(page, "evaluate"):
                return None
            raw = page.evaluate(
                """() => {
                    for (const sel of ['.note-scroller', '.comments-container']) {
                        const el = document.querySelector(sel);
                        if (el && el.scrollHeight > el.clientHeight + 10) {
                            return { top: el.scrollTop, client: el.clientHeight, height: el.scrollHeight };
                        }
                    }
                    const doc = document.scrollingElement || document.documentElement;
                    if (doc && doc.scrollHeight > doc.clientHeight + 10) {
                        return { top: doc.scrollTop, client: doc.clientHeight, height: doc.scrollHeight };
                    }
                    const fb = document.querySelector('.note-scroller');
                    return fb ? { top: fb.scrollTop, client: fb.clientHeight, height: fb.scrollHeight } : null;
                }"""
            )
            if isinstance(raw, dict) and "top" in raw and "client" in raw and "height" in raw:
                return {
                    "top": float(raw["top"]),
                    "client": float(raw["client"]),
                    "height": float(raw["height"]),
                }
        except Exception:
            pass
        return None

    def _scroll_comments_step(
        self,
        page: Any,
        scroller_box: Optional[Dict[str, Any]],
        *,
        wheel_rounds: int = 2,
    ) -> Tuple[bool, bool]:
        before = self._get_scroller_metrics(page)
        if scroller_box is not None:
            human_wheel_in_box(page, scroller_box, rounds=wheel_rounds, dy_range=(440, 660), pause_range=(0.25, 0.45))
        after = self._get_scroller_metrics(page)

        need_fallback = scroller_box is None or (
            before is not None
            and after is not None
            and after["top"] <= before["top"] + 2.0
            and after["top"] + after["client"] < after["height"] - 60.0
        )
        if need_fallback:
            mouse = getattr(page, "mouse", None)
            if mouse is not None and hasattr(mouse, "wheel"):
                for _ in range(max(1, int(wheel_rounds))):
                    mouse.wheel(0, random.randint(520, 720))
                    human_pause(0.25, 0.4)
                after = self._get_scroller_metrics(page)

        moved = (
            True
            if (before is None or after is None)
            else (after["top"] > before["top"] + 2.0 or after["height"] > before["height"] + 2.0)
        )
        at_bottom = (
            True
            if after is None
            else (after["top"] + after["client"] >= after["height"] - 80.0)
        )
        return moved, at_bottom

    def _collect_visible_modal_comment_ids(self, page: Any) -> List[str]:
        try:
            ids = page.evaluate(
                """() => {
                    const out = [];
                    for (const el of document.querySelectorAll('[id^="comment-"]')) {
                        const cid = (el.id || '').replace(/^comment-/, '').trim();
                        if (cid && !out.includes(cid)) out.push(cid);
                    }
                    return out;
                }"""
            )
            return [str(x) for x in (ids or []) if x]
        except Exception:
            return []

    def open_card_and_read(
        self,
        note_id: str,
        *,
        summary_hint: Optional[Dict[str, Any]] = None,
        max_comments: int = 25,
    ) -> Dict[str, Any]:
        nid = str(note_id or "").strip()
        if not nid:
            return {"ok": False, "platform": self.platform_code, "error_code": "INVALID_ARGUMENT", "message": "note_id 不能为空"}

        try:
            page = self.ensure_alive()
            card_loc = self._find_visible_card_link(page, nid)
            if card_loc is None:
                try:
                    if hasattr(page, "evaluate"):
                        page.evaluate("() => window.scrollTo(0, 0)")
                    human_pause(0.3, 0.5)
                except Exception:
                    pass
                card_loc = self._find_visible_card_link(page, nid)
            for _ in range(5):
                if card_loc is not None:
                    break
                page.mouse.wheel(0, random.randint(450, 700))
                human_pause(0.5, 0.9)
                card_loc = self._find_visible_card_link(page, nid)

            if card_loc is None:
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "post_id": nid,
                    "error_code": "CARD_NOT_IN_DOM",
                    "message": f"当前搜索页 DOM 未找到卡片 {nid}",
                }

            tracker = self._xhs._attach_network_tracker(page)
            try:
                human_click_locator(page, card_loc, timeout_ms=5000)

                def _pick_feed_detail(cur_u: str) -> Optional[Dict[str, Any]]:
                    fallback_d: Optional[Dict[str, Any]] = None
                    for pl in reversed(tracker.get("feed_payloads") or []):
                        parsed = parse_xhs_note_detail(pl, note_url=cur_u)
                        if parsed is not None:
                            if parsed.get("note_id") == nid:
                                return parsed
                            if fallback_d is None:
                                fallback_d = parsed
                    return fallback_d

                detail: Optional[Dict[str, Any]] = None
                dom_fallback: Optional[Dict[str, Any]] = None
                modal_seen_at: Optional[float] = None
                dl = time.monotonic() + 12.0
                while time.monotonic() < dl:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"post_id": nid})
                    cur_url = str(getattr(page, "url", "") or "")
                    if tracker["feed_payloads"]:
                        detail = _pick_feed_detail(cur_url)
                        if detail is not None:
                            break
                    try:
                        has_modal = page.locator("#noteContainer").count() > 0
                    except Exception:
                        has_modal = False
                    if has_modal:
                        if modal_seen_at is None:
                            modal_seen_at = time.monotonic()
                        dom_det = self._xhs._dom_extract_note_detail(page, target_url=cur_url)
                        if dom_det is not None:
                            dom_fallback = dom_det
                            if str(dom_det.get("desc") or "").strip() or (time.monotonic() - modal_seen_at >= 3.0):
                                detail = dom_det
                                break
                    page.wait_for_timeout(250)

                if detail is None and dom_fallback is not None:
                    detail = dom_fallback

                if detail is None:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"post_id": nid})
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "post_id": nid,
                        "error_code": "NOTE_DETAIL_TIMEOUT",
                        "message": f"点击卡片 {nid} 后未解析到详情弹窗",
                    }

                cmt_dl = time.monotonic() + 5.0
                while time.monotonic() < cmt_dl and not tracker["comment_payloads"]:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"post_id": nid})
                    if safe_int(detail.get("comment_count"), 0) == 0 and (cmt_dl - time.monotonic()) < 3.0:
                        break
                    page.wait_for_timeout(200)

                if not str(detail.get("desc") or "").strip() and tracker["feed_payloads"]:
                    late_det = _pick_feed_detail(str(getattr(page, "url", "") or ""))
                    if late_det:
                        for fk in ("desc", "title", "tags"):
                            if not detail.get(fk) and late_det.get(fk):
                                detail[fk] = late_det[fk]

                comments: List[Dict[str, Any]] = []

                def _drain_modal_cmts() -> bool:
                    nonlocal comments
                    top_pls = tracker.get("top_comment_payloads") or tracker.get("comment_payloads") or []
                    has_more = bool(top_pls)
                    for pl in top_pls:
                        data = pl.get("data") if isinstance(pl.get("data"), dict) else {}
                        if data.get("has_more") is False:
                            has_more = False
                    for pl in tracker.get("comment_payloads") or []:
                        comments = _merge_xhs_comments(comments, parse_xhs_comments(pl, note_id=detail["note_id"]))
                    return has_more

                has_more = _drain_modal_cmts()
                scroller_box = self._get_scroller_box(page)
                no_new = 0
                for _ in range(5):
                    if len(comments) >= max_comments or not has_more:
                        break
                    before_cnt = len(comments)
                    before_pl = len(tracker["comment_payloads"])
                    moved, at_bottom = self._scroll_comments_step(page, scroller_box, wheel_rounds=2)
                    wait_sec = 2.0 if (at_bottom or not moved) else 0.4
                    wait_end = time.monotonic() + wait_sec
                    while time.monotonic() < wait_end and len(tracker["comment_payloads"]) == before_pl:
                        page.wait_for_timeout(200)
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"post_id": nid})
                    has_more = _drain_modal_cmts()
                    if len(comments) == before_cnt:
                        if at_bottom or not moved:
                            no_new += 1
                            if no_new >= 2:
                                break
                    else:
                        no_new = 0

                if summary_hint:
                    for k in (
                        "xsec_token",
                        "xsec_source",
                        "title",
                        "author_id",
                        "author_name",
                        "publish_time",
                        "publish_time_text",
                        "liked_count",
                        "collected_count",
                        "comment_count",
                    ):
                        if not detail.get(k) and summary_hint.get(k):
                            detail[k] = summary_hint[k]
                    if not detail.get("images") and summary_hint.get("images"):
                        detail["images"] = list(summary_hint["images"])

                detail["comments"] = comments
                visible_cids = self._collect_visible_modal_comment_ids(page)
                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "post_id": detail["note_id"],
                    "detail": detail,
                    "visible_comment_ids": visible_cids,
                    "message": f"弹窗读取成功（评论 {len(comments)} 条）",
                }
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "post_id": nid, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "post_id": nid, "error_code": "BROWSER_ERROR", "message": str(exc)}

    def close_note_modal(self) -> None:
        if not self.is_alive():
            return
        page = self.page
        try:
            page.keyboard.press("Escape")
            page.wait_for_timeout(450)
            modal = page.locator("#noteContainer").first
            if modal.count() > 0 and modal.is_visible():
                close_btn = page.locator(".close-circle, .close-box, .note-detail-mask .close").first
                if close_btn.count() > 0 and close_btn.is_visible():
                    human_click_locator(page, close_btn, timeout_ms=2500)
                    page.wait_for_timeout(350)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # 原子动作 4：在当前打开的详情弹窗发主评或回复眼前指定 comment_id
    # ------------------------------------------------------------------
    def _focus_comment_reply_in_modal(self, page: Any, reply_to_comment_id: str) -> Tuple[bool, str]:
        cid = str(reply_to_comment_id or "").strip()
        target = page.locator(f"#comment-{cid}, [data-id='{cid}']").first
        try:
            if target.count() == 0:
                return False, "REPLY_TARGET_NOT_FOUND"
            scroller_box = self._get_scroller_box(page)
            for _ in range(3):
                tbox = target.bounding_box()
                if tbox and scroller_box:
                    if tbox["y"] >= scroller_box["y"] and (tbox["y"] + tbox["height"]) <= (scroller_box["y"] + scroller_box["height"]):
                        break
                    dy = -260 if tbox["y"] < scroller_box["y"] else 260
                    human_wheel_in_box(page, scroller_box, rounds=1, dy_range=(dy, dy), pause_range=(0.25, 0.45))
                else:
                    target.scroll_into_view_if_needed()
                    break

            reply_btn = None
            for btn_sel in (
                ".interactions .reply.icon-container",
                ".reply.icon-container",
                ".interactions .reply",
                ".reply",
            ):
                cand = target.locator(btn_sel).first
                if cand.count() > 0 and cand.is_visible():
                    reply_btn = cand
                    break
            if reply_btn is None:
                return False, "REPLY_TARGET_NOT_FOUND"

            human_click_locator(page, reply_btn, timeout_ms=3000)
            page.wait_for_timeout(350)
            if self._xhs._is_reply_banner_active(page) is False:
                return False, "REPLY_BANNER_NOT_ACTIVE"
            return True, ""
        except Exception:
            return False, "REPLY_TARGET_NOT_FOUND"

    def comment_on_current_note(
        self,
        text: str,
        *,
        note_id: str = "",
        reply_to_comment_id: str = "",
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        clean_text = str(text or "").strip()
        if not clean_text:
            return {"ok": False, "platform": self.platform_code, "error_code": "EMPTY_CONTENT", "message": "评论正文不能为空"}

        try:
            page = self.ensure_alive()
            cur_url = str(getattr(page, "url", "") or "")
            eff_nid = str(note_id or parse_xhs_note_url(cur_url)[0] or "").strip()
            tracker = self._xhs._attach_network_tracker(page)
            try:
                err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                if err_c:
                    return self._risk_result(err_c, reason, page, {"post_id": eff_nid})

                if reply_to_comment_id:
                    ok_reply, r_err = self._focus_comment_reply_in_modal(page, reply_to_comment_id)
                    if not ok_reply:
                        return {
                            "ok": False,
                            "platform": self.platform_code,
                            "url": cur_url,
                            "post_id": eff_nid,
                            "reply_to_comment_id": reply_to_comment_id,
                            "dry_run": dry_run,
                            "error_code": r_err,
                            "message": f"未能选中或激活回复目标评论 {reply_to_comment_id}，为防错发主评已中止",
                        }

                editor = self._xhs._activate_comment_input(page, wait_sec=8.0)
                if editor is None:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": cur_url,
                        "post_id": eff_nid,
                        "reply_to_comment_id": reply_to_comment_id,
                        "dry_run": dry_run,
                        "error_code": "COMMENT_INPUT_NOT_FOUND",
                        "message": "未能定位评论输入框",
                    }

                if reply_to_comment_id and self._xhs._is_reply_banner_active(page) is False:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": cur_url,
                        "post_id": eff_nid,
                        "reply_to_comment_id": reply_to_comment_id,
                        "dry_run": dry_run,
                        "error_code": "REPLY_BANNER_NOT_ACTIVE",
                        "message": f"回复目标横幅未激活 ({reply_to_comment_id})，为防错发主评已中止",
                    }

                if dry_run:
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "url": cur_url,
                        "post_id": eff_nid,
                        "text": clean_text,
                        "reply_to_comment_id": reply_to_comment_id,
                        "dry_run": True,
                        "message": "dry_run 预演通过：评论框已就绪（未真实发送）",
                    }

                human_click_locator(page, editor, timeout_ms=3000)
                human_pause(0.15, 0.35)
                human_type_text(page, clean_text)
                human_pause(0.4, 0.9)

                submit_btn = page.locator("button.btn.submit, button.submit, button:has-text('发送')").first
                if submit_btn.count() == 0 or not submit_btn.is_visible():
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": cur_url,
                        "post_id": eff_nid,
                        "text": clean_text,
                        "reply_to_comment_id": reply_to_comment_id,
                        "error_code": "SUBMIT_BUTTON_NOT_FOUND",
                        "message": "未能找到评论发送按钮",
                    }

                before_posts = len(tracker["post_comment_payloads"])
                before_events = len(tracker.get("post_comment_events") or [])
                human_click_locator(page, submit_btn, timeout_ms=3000)

                res = self._xhs._await_and_validate_comment_post(
                    page,
                    tracker,
                    before_posts=before_posts,
                    before_events=before_events,
                    target_url=cur_url,
                    note_id=eff_nid,
                    clean_text=clean_text,
                    reply_to_comment_id=reply_to_comment_id,
                )
                if res.get("ok"):
                    human_pause(1.2, 2.2)
                return res
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "BROWSER_ERROR", "message": str(exc)}

    # ------------------------------------------------------------------
    # 原子动作 5：读取「通知 -> 评论和@」及行内直接回复追问
    # ------------------------------------------------------------------
    def list_comment_notifications(self) -> Dict[str, Any]:
        try:
            page = self.ensure_alive()
            tracker = self._xhs._attach_network_tracker(page)
            try:
                before_m = len(tracker["mentions_payloads"])
                cur_url = str(getattr(page, "url", "") or "").lower()
                if "/notification" in cur_url:
                    self._xhs._goto_resilient(page, XHS_NOTIFICATION_URL, timeout=20000)
                else:
                    nav = page.locator("a[href='/notification']:visible, a[href*='/notification']:visible").first
                    if nav.count() > 0:
                        human_click_locator(page, nav, timeout_ms=4000)
                    else:
                        self._xhs._goto_resilient(page, XHS_NOTIFICATION_URL, timeout=20000)

                dl = time.monotonic() + 10.0
                while time.monotonic() < dl and len(tracker["mentions_payloads"]) == before_m:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return self._risk_result(err_c, reason, page, {"items": []})
                    page.wait_for_timeout(250)

                err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                if err_c:
                    return self._risk_result(err_c, reason, page, {"items": []})

                new_pls = tracker["mentions_payloads"][before_m:]
                if not new_pls:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "items": [],
                        "error_code": "MENTIONS_NOT_LOADED",
                        "message": "未能捕获 /you/mentions 通知列表响应",
                    }

                items = parse_xhs_mentions(new_pls[-1])
                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "items": items,
                    "message": f"获取通知评论与@共 {len(items)} 条",
                }
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "items": [], "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "items": [], "error_code": "BROWSER_ERROR", "message": str(exc)}

    def reply_notification_row(
        self,
        row_index: int,
        expected_nickname: str,
        text: str,
        *,
        note_id: str = "",
        reply_to_comment_id: str = "",
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        clean_text = str(text or "").strip()
        if not clean_text:
            return {"ok": False, "platform": self.platform_code, "error_code": "EMPTY_CONTENT", "message": "回复正文不能为空"}

        try:
            page = self.ensure_alive()
            row = page.locator(".tabs-content-container .container").nth(int(row_index))
            if row.count() == 0:
                return {"ok": False, "platform": self.platform_code, "error_code": "NOTIFICATION_ROW_MISMATCH", "message": f"通知列表第 {row_index} 行不存在"}

            row_text = str(row.inner_text() or "")
            nick = str(expected_nickname or "").strip()
            if nick and nick not in row_text:
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "error_code": "NOTIFICATION_ROW_MISMATCH",
                    "message": f"通知第 {row_index} 行未匹配预期昵称 `{nick}`",
                }

            reply_btn = None
            main_area = row.locator(".main").first if row.locator(".main").count() > 0 else row
            for btn_sel in (
                ".action-reply",
                "button:has-text('回复')",
                "div:text-is('回复')",
                "span:text-is('回复')",
            ):
                cand = main_area.locator(btn_sel).first
                if cand.count() > 0 and cand.is_visible():
                    reply_btn = cand
                    break
            if reply_btn is None:
                return {"ok": False, "platform": self.platform_code, "error_code": "REPLY_BUTTON_NOT_FOUND", "message": "未找到通知行内回复按钮"}

            human_click_locator(page, reply_btn, timeout_ms=4000)

            textarea = None
            wait_dl = time.monotonic() + 4.0
            while time.monotonic() < wait_dl:
                for cand_loc in (row.locator("textarea.comment-input").first, page.locator("textarea.comment-input:visible").first):
                    try:
                        if cand_loc.count() > 0 and cand_loc.is_visible():
                            textarea = cand_loc
                            break
                    except Exception:
                        continue
                if textarea is not None:
                    break
                page.wait_for_timeout(200)

            if textarea is None:
                return {"ok": False, "platform": self.platform_code, "error_code": "COMMENT_INPUT_NOT_FOUND", "message": "点击通知回复后未出现行内输入框"}

            placeholder = str(textarea.get_attribute("placeholder") or "")
            if nick and nick not in placeholder:
                return {
                    "ok": False,
                    "platform": self.platform_code,
                    "error_code": "REPLY_INPUT_MISMATCH",
                    "message": f"行内输入框 placeholder=`{placeholder}` 与预期对象 `{nick}` 不匹配，已中止",
                }

            if dry_run:
                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "post_id": note_id,
                    "reply_to_comment_id": reply_to_comment_id,
                    "text": clean_text,
                    "dry_run": True,
                    "message": "dry_run 预演通过：通知行内回复框已激活校验（未真实发送）",
                }

            tracker = self._xhs._attach_network_tracker(page)
            try:
                human_click_locator(page, textarea, timeout_ms=3000)
                human_pause(0.15, 0.35)
                human_type_text(page, clean_text)
                human_pause(0.4, 0.9)

                submit_btn = None
                for sb_loc in (
                    row.locator("button.submit, button:has-text('发送')").first,
                    page.locator("button.submit:visible").first,
                ):
                    try:
                        if sb_loc.count() > 0 and sb_loc.is_visible():
                            submit_btn = sb_loc
                            break
                    except Exception:
                        continue
                if submit_btn is None:
                    return {"ok": False, "platform": self.platform_code, "error_code": "SUBMIT_BUTTON_NOT_FOUND", "message": "未找到通知行内发送按钮"}

                before_posts = len(tracker["post_comment_payloads"])
                before_events = len(tracker.get("post_comment_events") or [])
                human_click_locator(page, submit_btn, timeout_ms=3000)

                res = self._xhs._await_and_validate_comment_post(
                    page,
                    tracker,
                    before_posts=before_posts,
                    before_events=before_events,
                    target_url=str(getattr(page, "url", "") or XHS_NOTIFICATION_URL),
                    note_id=note_id,
                    clean_text=clean_text,
                    reply_to_comment_id=reply_to_comment_id,
                )
                if res.get("ok"):
                    human_pause(1.2, 2.2)
                return res
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "error_code": "BROWSER_ERROR", "message": str(exc)}

    # ------------------------------------------------------------------
    # 原子动作 6：他号一次性打开目标笔记 URL 抽检评论公开可见性
    # ------------------------------------------------------------------
    def verify_comment_by_url(
        self,
        note_url: str,
        *,
        comment_id: str = "",
        expected_text: str = "",
        parent_comment_id: str = "",
        max_comments: int = 60,
    ) -> Dict[str, Any]:
        raw_url = str(note_url or "").strip()
        clean_parent_id = str(parent_comment_id or "").strip()
        note_id, xsec_token, _ = parse_xhs_note_url(raw_url)
        if not note_id:
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "verdict": "inconclusive", "error_code": "INVALID_URL", "message": "无法解析有效 note_id"}
        if not str(comment_id or "").strip() and not str(expected_text or "").strip():
            return {"ok": False, "platform": self.platform_code, "url": raw_url, "verdict": "inconclusive", "error_code": "INVALID_ARGUMENT", "message": "comment_id 与 expected_text 至少需提供一个"}

        target_url = raw_url if raw_url.startswith("http") else build_xhs_note_url(note_id, xsec_token=xsec_token)
        try:
            page = self.ensure_alive()
            tracker = self._xhs._attach_network_tracker(page)
            try:
                self._xhs._goto_resilient(page, target_url, timeout=25000)
                if hasattr(page, "wait_for_load_state"):
                    try:
                        page.wait_for_load_state("domcontentloaded", timeout=8000)
                    except Exception:
                        pass

                cmt_dl = time.monotonic() + 12.0
                while time.monotonic() < cmt_dl and not tracker["comment_payloads"]:
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return {
                            **self._risk_result(err_c, reason, page, {"url": target_url}),
                            "verdict": "inconclusive",
                            "scanned_comments": 0,
                        }
                    page.wait_for_timeout(250)

                err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                if not tracker["comment_payloads"] and err_c:
                    return {
                        **self._risk_result(err_c, reason, page, {"url": target_url}),
                        "verdict": "inconclusive",
                        "scanned_comments": 0,
                    }
                if not tracker["comment_payloads"]:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": target_url,
                        "verdict": "inconclusive",
                        "scanned_comments": 0,
                        "error_code": "COMMENTS_NOT_LOADED",
                        "message": "未能拉取到评论接口数据",
                    }

                comments: List[Dict[str, Any]] = []
                expanded_parent = False

                def _drain_cmts() -> bool:
                    nonlocal comments
                    top_pls = tracker.get("top_comment_payloads") or tracker.get("comment_payloads") or []
                    has_more = bool(top_pls)
                    for pl in top_pls:
                        data = pl.get("data") if isinstance(pl.get("data"), dict) else {}
                        if data.get("has_more") is False:
                            has_more = False
                    for pl in tracker.get("comment_payloads") or []:
                        comments = _merge_xhs_comments(comments, parse_xhs_comments(pl, note_id=note_id))
                    return has_more

                def _match_and_maybe_expand() -> Tuple[bool, Optional[Dict[str, Any]]]:
                    nonlocal expanded_parent
                    more = _drain_cmts()
                    hit = match_verified_comment(comments, comment_id=comment_id, expected_text=expected_text)
                    if hit is None and clean_parent_id and not expanded_parent:
                        parent_obj = next((c for c in comments if str(c.get("reply_id") or "") == clean_parent_id), None)
                        if parent_obj is not None and safe_int(parent_obj.get("replies"), 0) > 0:
                            expanded_parent = True
                            before_exp = len(tracker["comment_payloads"])
                            if self._xhs._try_expand_sub_comments(page, clean_parent_id):
                                exp_end = time.monotonic() + 2.0
                                while time.monotonic() < exp_end and len(tracker["comment_payloads"]) == before_exp:
                                    page.wait_for_timeout(200)
                                more = _drain_cmts()
                                hit = match_verified_comment(comments, comment_id=comment_id, expected_text=expected_text)
                    return more, hit

                has_more, matched = _match_and_maybe_expand()
                scroller_box = self._get_scroller_box(page)
                no_new = 0
                for _ in range(20):
                    if matched is not None or len(comments) >= max_comments or not has_more:
                        break
                    before_cnt = len(comments)
                    before_pl = len(tracker["comment_payloads"])
                    moved, at_bottom = self._scroll_comments_step(page, scroller_box, wheel_rounds=2)
                    wait_sec = 2.5 if (at_bottom or not moved) else 0.5
                    wait_end = time.monotonic() + wait_sec
                    while time.monotonic() < wait_end and len(tracker["comment_payloads"]) == before_pl:
                        page.wait_for_timeout(200)
                    err_c, reason = self._xhs._check_risk_or_offline(page, tracker)
                    if err_c:
                        return {
                            **self._risk_result(err_c, reason, page, {"url": target_url}),
                            "verdict": "inconclusive",
                            "scanned_comments": len(comments),
                        }
                    has_more, matched = _match_and_maybe_expand()
                    if len(comments) == before_cnt:
                        if at_bottom or not moved:
                            no_new += 1
                            if no_new >= 3:
                                break
                    else:
                        no_new = 0

                if matched is not None:
                    return {
                        "ok": True,
                        "platform": self.platform_code,
                        "url": target_url,
                        "verdict": "visible",
                        "likes": safe_int(matched.get("likes"), 0),
                        "scanned_comments": len(comments),
                        "message": "抽检可见：目标评论真实公开存在",
                    }
                if has_more:
                    return {
                        "ok": False,
                        "platform": self.platform_code,
                        "url": target_url,
                        "verdict": "inconclusive",
                        "scanned_comments": len(comments),
                        "likes": 0,
                        "error_code": "SCAN_TRUNCATED",
                        "message": f"评论未扫完（已扫 {len(comments)} 条且仍有更多），暂不判定折叠",
                    }
                return {
                    "ok": True,
                    "platform": self.platform_code,
                    "url": target_url,
                    "verdict": "not_visible",
                    "scanned_comments": len(comments),
                    "likes": 0,
                    "message": f"已扫完 {len(comments)} 条公开评论，未找到目标评论（已折叠或删除）",
                }
            finally:
                self._xhs._detach_network_tracker(page, tracker)
        except XhsLockTimeoutError as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "error_code": "LOCK_TIMEOUT", "message": str(exc)}
        except Exception as exc:
            return {"ok": False, "platform": self.platform_code, "url": target_url, "verdict": "inconclusive", "error_code": "BROWSER_ERROR", "message": str(exc)}
