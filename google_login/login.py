# -*- coding: utf-8 -*-
"""
精简可靠的 Google 账号安全登录与分账号持久化目录模块 (`google_login/login.py`)。

特性：
- 使用 Patchright + 本机正版 Chrome（默认后台 `--headless=new` 零窗口静默核验，零桌面焦点抢占；无脚本注入，拟真物理键鼠操作）
- 每个账号使用独立目录持久化保存登录态（默认 `W:\\temp\\google_accounts\\<账号目录>`）
- 遇到验证码、密码错误、风控拦截或异常时，仅保存 PNG 截图并返回清晰中文原因
- 支持通过 `LoginInteractionController` 对接前端白名单交互（人机画面点击 / 绑定手机号 / 短信验证码）
"""
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
import os
from pathlib import Path
import queue
import random
import re
import sys
import threading
import time
from typing import Any, Callable, Dict, Iterator, Optional, Sequence, Tuple
from urllib.parse import urlparse

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from patchright.sync_api import sync_playwright

from common.common_utils import (
    DEFAULT_LOG_DIR,
    DEFAULT_SESSION_ROOT,
    get_proxy_url,
    resolve_cross_platform_path,
    setup_logger,
)
from platforms.playwright_base import USER_DATA_LOCK_TIMEOUT_SEC, _user_data_dir_lock

from google_login.totp import get_totp_code

logger = setup_logger(app_name="google_login")

GOOGLE_VERIFY_URL = "https://myaccount.google.com/personal-info"
GOOGLE_LOGIN_URL = (
    "https://accounts.google.com/ServiceLogin"
    "?continue=https%3A%2F%2Fmyaccount.google.com%2Fpersonal-info"
)
DEFAULT_PROFILE_BASE_DIR = r"W:\temp\google_accounts"
SCREENSHOT_DIR = DEFAULT_LOG_DIR / "google_login_screenshots"

_AUTH_COOKIE_NAMES = frozenset(
    {"SID", "HSID", "SSID", "SAPISID", "__Secure-1PSID", "__Secure-3PSID"}
)
_CORE_SID_COOKIES = frozenset({"SID", "__Secure-1PSID", "__Secure-3PSID"})
_EMAIL_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.IGNORECASE)
_TRY_ANOTHER_WAY_RE = re.compile(r"(尝试其他方式|试试其他方式|try another way)", re.IGNORECASE)
_DISMISS_RE = re.compile(
    r"^\s*(以后再说|暂不|跳过|取消|不了|not now|skip|cancel|no thanks)\s*$",
    re.IGNORECASE,
)
_SPEEDBUMP_RE = re.compile(
    r"^\s*(我了解|我明白了|接受|同意|继续|i understand|accept|agree|continue)\s*$",
    re.IGNORECASE,
)
_PHONE_SUBMIT_RE = re.compile(
    r"^\s*(下一步|获取验证码|发送|继续|验证|next|send|get code|verify|continue)\s*$",
    re.IGNORECASE,
)
_SMS_SUBMIT_RE = re.compile(
    r"^\s*(下一步|验证|确认|继续|next|verify|confirm|continue)\s*$",
    re.IGNORECASE,
)
_PHONE_SELECTORS = ("input#phoneNumberId", 'input[name="phoneNumber"]', 'input[autocomplete="tel"]')
_SMS_CODE_SELECTORS = ("input#idvPin", 'input[name="idvPin"]', 'input[name="Pin"]', "input#code")
_INTERSTITIAL_HINTS = ("passkeyenrollment", "/interstitials", "gds.google.com/web/chip", "speedbump")
_CN_OPTION_RE = re.compile(r"(\+86|中国|China)", re.IGNORECASE)
_PHONE_RETRYABLE_HINTS = (
    "次数过多",
    "换个电话号码",
    "换一个",
    "无法用于",
    "已被使用",
    "不可用",
    "格式",
    "无效",
    "too many",
    "different phone",
    "different number",
    "cannot be used",
    "can't be used",
    "already in use",
    "invalid",
)
_GENERIC_NOTICE_PREFIXES = ("验证身份", "verify it's you", "verify it’s you")
_MAX_PHONE_ATTEMPTS = 5


@dataclass
class GoogleLoginResult:
    """单次 Google 登录调用结果。"""

    success: bool
    message: str
    profile_dir: str
    screenshot_path: str = ""
    error_tag: str = ""


class LoginInteractionController:
    """线程安全的前后端交互控制器：严格按白名单暴露页面帧或输入请求，并支持心跳与事件留痕。"""

    def __init__(
        self,
        email: str,
        profile_dir: str = "",
        *,
        heartbeat_timeout_sec: float = 0.0,
        on_event: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self.email = email
        self.state = "queued"
        self.message = "核验请求已受理，正在排队中..."
        self.profile_dir = profile_dir
        self.screenshot_path = ""
        self.live_frame_bytes = b""
        self.cancelled = False
        self.heartbeat_timeout_sec = max(0.0, float(heartbeat_timeout_sec))
        self.last_poll_mono = time.monotonic()
        self.action_deadline_mono: Optional[float] = None
        self._on_event = on_event
        self.click_queue: "queue.Queue[Tuple[float, float]]" = queue.Queue()
        self.input_queue: "queue.Queue[Tuple[str, str]]" = queue.Queue()

    def touch_poll(self) -> None:
        with self._lock:
            self.last_poll_mono = time.monotonic()

    def set_action_deadline(self, timeout_sec: Optional[float]) -> None:
        with self._lock:
            if timeout_sec is not None and float(timeout_sec) > 0:
                self.action_deadline_mono = time.monotonic() + float(timeout_sec)
            else:
                self.action_deadline_mono = None

    def is_heartbeat_stale(self) -> bool:
        with self._lock:
            if self.heartbeat_timeout_sec <= 0:
                return False
            return (time.monotonic() - self.last_poll_mono) > self.heartbeat_timeout_sec

    def record_audit(self, state: str, note: str) -> None:
        cb = self._on_event
        if callable(cb):
            try:
                cb(state, note)
            except Exception:
                pass

    def set_state(
        self,
        state: str,
        message: str,
        *,
        profile_dir: Optional[str] = None,
        screenshot_path: Optional[str] = None,
        clear_frame: bool = True,
    ) -> None:
        with self._lock:
            self.state = state
            self.message = message
            if profile_dir is not None:
                self.profile_dir = profile_dir
            if screenshot_path is not None:
                self.screenshot_path = screenshot_path
            if clear_frame and state != "need_captcha":
                self.live_frame_bytes = b""
            if state not in ("need_captcha", "need_phone", "need_sms_code"):
                self.action_deadline_mono = None
        self.record_audit(state, message)

    def update_frame(self, frame_bytes: bytes) -> None:
        with self._lock:
            if self.state == "need_captcha":
                self.live_frame_bytes = bytes(frame_bytes or b"")

    def get_live_frame(self) -> bytes:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != "need_captcha":
                return b""
            return self.live_frame_bytes

    def push_click(self, nx: float, ny: float) -> bool:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != "need_captcha" or self.cancelled:
                return False
        cx = max(0.0, min(1.0, float(nx)))
        cy = max(0.0, min(1.0, float(ny)))
        self.click_queue.put((cx, cy))
        return True

    def push_input(self, expected_state: str, kind: str, value: str) -> bool:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != expected_state or self.cancelled:
                return False
        self.input_queue.put((kind, str(value or "").strip()))
        return True

    def cancel(self) -> None:
        with self._lock:
            self.cancelled = True
            self.live_frame_bytes = b""

    def is_cancelled(self) -> bool:
        with self._lock:
            if self.cancelled:
                return True
            if self.heartbeat_timeout_sec > 0 and (time.monotonic() - self.last_poll_mono) > self.heartbeat_timeout_sec:
                self.cancelled = True
                self.live_frame_bytes = b""
                return True
            return False

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            remaining_sec: Optional[int] = None
            if (
                self.state in ("need_captcha", "need_phone", "need_sms_code")
                and self.action_deadline_mono is not None
            ):
                remaining_sec = max(0, int(round(self.action_deadline_mono - time.monotonic())))
            return {
                "state": self.state,
                "message": self.message,
                "has_live_frame": bool(self.state == "need_captcha" and self.live_frame_bytes),
                "has_screenshot": bool(self.state == "failed" and self.screenshot_path),
                "remaining_sec": remaining_sec,
            }


def _notify_controller(
    controller: Optional[LoginInteractionController],
    state: str,
    message: str,
) -> None:
    if controller is not None:
        controller.set_state(state, message)


def get_account_profile_dir(
    email: str,
    profile_base_dir: str = DEFAULT_PROFILE_BASE_DIR,
) -> str:
    """为每个 Google 账号生成独立的持久化浏览器目录路径。"""
    clean_email = str(email or "").strip().lower()
    if not clean_email or "@" not in clean_email:
        raise ValueError(f"无效的 Google 邮箱: {email!r}")
    folder_name = re.sub(r"[^a-z0-9_-]+", "_", clean_email).strip("_-")
    base_root = resolve_cross_platform_path(
        profile_base_dir,
        DEFAULT_SESSION_ROOT / "google_accounts",
    )
    return str(Path(base_root) / folder_name)


def _save_screenshot(page: Any, email: str, tag: str) -> str:
    """仅保存 PNG 问题现场截图并返回绝对路径。"""
    if page is None:
        return ""
    try:
        if page.is_closed():
            return ""
        SCREENSHOT_DIR.mkdir(parents=True, exist_ok=True)
        safe_email = re.sub(r"[^a-z0-9_-]+", "_", str(email or "account").lower()).strip("_-")
        safe_tag = re.sub(r"[^a-z0-9_-]+", "_", str(tag or "error").lower()).strip("_-")
        out_path = SCREENSHOT_DIR / f"{safe_email}_{safe_tag}_{int(time.time() * 1000)}.png"
        page.screenshot(path=str(out_path), full_page=False)
        return str(out_path.resolve())
    except Exception as exc:
        logger.warning(f"[GoogleLogin] 保存截图失败: {exc}")
        return ""


@lru_cache(maxsize=1)
def _detect_desktop_chrome_ua() -> Optional[str]:
    """读取本机已安装 Chrome 主版本号并构造一致的桌面 User-Agent（消除 --headless=new 下的 HeadlessChrome 标识）。"""
    if os.name != "nt":
        return None
    major: Optional[str] = None
    try:
        import winreg

        for root in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
            for sub in (r"SOFTWARE\Google\Chrome\BLBeacon", r"SOFTWARE\WOW6432Node\Google\Chrome\BLBeacon"):
                try:
                    with winreg.OpenKey(root, sub) as key:
                        ver, _ = winreg.QueryValueEx(key, "version")
                        m = re.match(r"^(\d+)\.", str(ver or ""))
                        if m:
                            major = m.group(1)
                            break
                except OSError:
                    continue
            if major:
                break
    except Exception:
        pass

    if not major:
        for env_key in ("PROGRAMFILES", "PROGRAMFILES(X86)", "LOCALAPPDATA"):
            base = os.environ.get(env_key, "")
            app_dir = os.path.join(base, "Google", "Chrome", "Application") if base else ""
            if app_dir and os.path.isdir(app_dir):
                vers = [n for n in os.listdir(app_dir) if re.match(r"^\d+\.\d+\.\d+\.\d+$", n)]
                if vers:
                    latest = max(vers, key=lambda v: tuple(int(p) for p in v.split(".")))
                    major = latest.split(".", 1)[0]
                    break

    if not major:
        return None
    return (
        f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
    )


def _build_chrome_launch_options(
    profile_dir: str,
    proxy: Optional[str],
    *,
    headless: bool = True,
) -> Dict[str, Any]:
    """构建 Patchright Chrome 启动参数；后台静默模式使用 --headless=new 零桌面窗口且不抢占前台焦点。"""
    effective_proxy = get_proxy_url() if proxy is None else (proxy.strip() or None)
    args = [
        "--disable-restore-session-state",
        "--no-default-browser-check",
        "--mute-audio",
    ]
    if headless:
        args.extend(
            [
                "--headless=new",
                "--window-size=1280,820",
                "--disable-renderer-backgrounding",
                "--disable-background-timer-throttling",
                "--disable-backgrounding-occluded-windows",
            ]
        )
        desktop_ua = _detect_desktop_chrome_ua()
        if desktop_ua:
            args.append(f"--user-agent={desktop_ua}")

    launch_kwargs: Dict[str, Any] = {
        "user_data_dir": profile_dir,
        "channel": "chrome",
        "headless": False,
        "no_viewport": True,
        "args": args,
    }
    if effective_proxy:
        launch_kwargs["proxy"] = {"server": effective_proxy}
    return launch_kwargs


@contextmanager
def _open_safe_chrome(
    profile_dir: str,
    proxy: Optional[str],
    *,
    headless: bool = True,
) -> Iterator[Tuple[Any, Any]]:
    """使用 Patchright + 本机正版 Chrome 打开指定账号目录，退出时自动释放资源与锁。"""
    os.makedirs(profile_dir, exist_ok=True)
    launch_kwargs = _build_chrome_launch_options(profile_dir, proxy, headless=headless)

    with _user_data_dir_lock(profile_dir, timeout=USER_DATA_LOCK_TIMEOUT_SEC):
        with sync_playwright() as pw:
            context = pw.chromium.launch_persistent_context(**launch_kwargs)
            try:
                context.set_default_timeout(45000)
                context.set_default_navigation_timeout(60000)
                page = context.pages[0] if context.pages else context.new_page()
                for extra_page in list(context.pages):
                    if extra_page != page:
                        try:
                            extra_page.close()
                        except Exception:
                            pass
                yield context, page
            finally:
                try:
                    context.close()
                except Exception:
                    pass


def _human_pause(min_ms: int, max_ms: int, page: Any = None) -> None:
    ms = random.randint(min_ms, max_ms) if max_ms > min_ms else max(0, min_ms)
    if ms <= 0:
        return
    wait_fn = getattr(page, "wait_for_timeout", None)
    if callable(wait_fn):
        try:
            wait_fn(ms)
            return
        except Exception:
            pass
    time.sleep(ms / 1000.0)


def _human_click(page: Any, locator: Any) -> None:
    locator.wait_for(state="visible", timeout=10000)
    try:
        locator.scroll_into_view_if_needed(timeout=4000)
    except Exception:
        pass
    _human_pause(120, 260, page=page)

    box = None
    try:
        box = locator.bounding_box()
    except Exception:
        box = None

    mouse = getattr(page, "mouse", None)
    if isinstance(box, dict) and float(box.get("width", 0)) > 2 and float(box.get("height", 0)) > 2 and mouse is not None:
        tx = float(box["x"]) + float(box["width"]) * random.uniform(0.25, 0.75)
        ty = float(box["y"]) + float(box["height"]) * random.uniform(0.25, 0.75)
        mouse.move(tx, ty, steps=random.randint(8, 15))
        _human_pause(60, 150, page=page)
        mouse.down()
        _human_pause(40, 100, page=page)
        mouse.up()
        return

    locator.click(timeout=10000)


def _human_type(page: Any, locator: Any, text: str) -> None:
    _human_click(page, locator)
    _human_pause(100, 220, page=page)
    try:
        if locator.input_value(timeout=1500):
            locator.press("Control+A", timeout=2000)
            locator.press("Backspace", timeout=2000)
            _human_pause(60, 140, page=page)
    except Exception:
        pass

    pos = 0
    val = str(text or "")
    while pos < len(val):
        chunk = val[pos : pos + random.randint(1, 2)]
        pos += len(chunk)
        delay_ms = random.randint(45, 115)
        try:
            locator.press_sequentially(chunk, delay=delay_ms, timeout=30000)
        except AttributeError:
            locator.type(chunk, delay=delay_ms, timeout=30000)


def _first_visible(page: Any, selectors: Sequence[str], timeout_ms: int = 200) -> Optional[Any]:
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0 and loc.is_visible(timeout=timeout_ms):
                return loc
        except Exception:
            continue
    return None


def _visible_button(page: Any, pattern: re.Pattern) -> Optional[Any]:
    for maker in (
        lambda: page.get_by_role("button", name=pattern),
        lambda: page.get_by_role("link", name=pattern),
        lambda: page.locator("button, [role='button'], a").filter(has_text=pattern),
    ):
        try:
            group = maker()
            for idx in range(min(group.count(), 5)):
                cand = group.nth(idx)
                if cand.is_visible(timeout=200):
                    return cand
        except Exception:
            continue
    return None


def _body_text(page: Any) -> str:
    try:
        body = page.locator("body").first
        if body.count() > 0:
            return str(body.inner_text(timeout=1500) or "")
    except Exception:
        pass
    try:
        return str(page.inner_text("body", timeout=1500) or "")
    except Exception:
        return ""


def _extract_google_error_text(page: Any) -> str:
    """读取页面字段级内联错误提示（避开左侧“验证身份”说明文案）。"""
    for sel in (".Ekjuhf", ".o6cuMc", '[jsname="B34EJ"]', '[id$="-error"]', '[role="alert"]', '[aria-live="assertive"]'):
        try:
            nodes = page.locator(sel)
            for idx in range(min(nodes.count(), 4)):
                item = nodes.nth(idx)
                if item.is_visible(timeout=150):
                    txt = re.sub(r"\s+", " ", str(item.inner_text(timeout=500) or "")).strip()
                    if not txt:
                        continue
                    low_txt = txt.lower()
                    if low_txt.startswith(_GENERIC_NOTICE_PREFIXES) and not any(h in low_txt for h in _PHONE_RETRYABLE_HINTS):
                        continue
                    return txt[:150]
        except Exception:
            continue

    low_body = _body_text(page).lower()
    for phrase in (
        "此号码用于验证的次数过多。请换个电话号码",
        "此电话号码无法用于进行验证",
        "this phone number has already been used too many times",
        "this phone number cannot be used for verification",
    ):
        if phrase in low_body:
            return phrase
    return ""


def _detect_sms_code_input(page: Any) -> Optional[Any]:
    return _first_visible(page, _SMS_CODE_SELECTORS)


def _is_logged_in(page: Any, context: Any, email: str) -> bool:
    url = str(getattr(page, "url", "") or "")
    parsed = urlparse(url)
    if parsed.netloc.lower() != "myaccount.google.com":
        return False
    if parsed.path.lower().startswith("/intro"):
        return False

    try:
        cookies = list(context.cookies(["https://accounts.google.com", "https://myaccount.google.com"]) or [])
    except TypeError:
        cookies = list(context.cookies() or [])
    except Exception:
        cookies = []

    names = {str(c.get("name") or "") for c in cookies if isinstance(c, dict) and str(c.get("value") or "").strip()}
    auth_names = names & _AUTH_COOKIE_NAMES
    if len(auth_names) < 2 or not (auth_names & _CORE_SID_COOKIES):
        return False

    target = email.strip().lower()
    body_low = _body_text(page).lower()
    if target in body_low:
        return True

    try:
        nodes = page.locator('a[aria-label*="@"], button[aria-label*="@"]')
        for idx in range(min(nodes.count(), 5)):
            label = str(nodes.nth(idx).get_attribute("aria-label") or "").lower()
            if target in label:
                return True
            if _EMAIL_RE.search(label):
                return False
    except Exception:
        pass

    return False


def _detect_blocker(page: Any) -> Optional[Tuple[str, str]]:
    """检测 Google 明确的拦截或错误状态，返回 `(标签, 中文说明)`。"""
    low_url = str(getattr(page, "url", "") or "").lower()
    low_body = _body_text(page).lower()

    if (
        "/challenge/captcha" in low_url
        or "/challenge/recaptcha" in low_url
        or _first_visible(page, ('iframe[src*="recaptcha"]', 'iframe[title*="reCAPTCHA"]', "#captchaimg", 'input[name="ca"]'))
        or any(h in low_body for h in ("type the text you hear or see", "confirm you're not a robot", "请输入您看到或听到的文字", "人机身份验证", "证明您不是自动程序"))
    ):
        return "captcha", "触发 Google 人机验证（reCAPTCHA），需要人工处理"

    if "/signin/rejected" in low_url or any(
        h in low_body for h in ("this browser or app may not be secure", "couldn't sign you in", "此浏览器或应用可能不安全", "无法让您登录")
    ):
        return "browser_rejected", "当前通道触发风控拦截，请更换环境或稍后重试"

    if "/disabled" in low_url or any(h in low_body for h in ("your account has been disabled", "account disabled", "账号已停用", "您的账号已被停用")):
        return "account_disabled", "该 Google 账号已被停用（账号本身异常，按规则不予退款）"

    if any(h in low_body for h in ("couldn't find your google account", "找不到您的 google 账号", "找不到您的google账号")):
        return "account_not_found", "未找到该 Google 账号，请核对邮箱"

    if any(h in low_body for h in ("wrong password", "密码错误", "密码有误")):
        return "wrong_password", "账号密码错误，核验无法继续"

    totp_loc = _first_visible(page, ("input#totpPin", 'input[name="totpPin"]'))
    if "/challenge/totp" in low_url or totp_loc is not None:
        if any(h in low_body for h in ("wrong code", "invalid code", "验证码有误", "代码有误")):
            return "invalid_totp", "2FA 验证码被 Google 拒绝，请检查 2FA 密钥或本机系统时间"

    if totp_loc is None and "/challenge/totp" not in low_url:
        if (
            any(h in low_url for h in ("/challenge/iap", "/challenge/ipp", "/challenge/idv"))
            or _first_visible(page, _PHONE_SELECTORS)
            or _detect_sms_code_input(page) is not None
        ):
            return "phone_verify", "触发 Google 手机或身份验证，需要人工处理"

    return None


def _wait_until(page: Any, context: Any, email: str, selectors: Sequence[str], timeout_sec: float = 12.0) -> Tuple[str, Any]:
    """轮询等待目标元素出现、已登录、或触发拦截。"""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if _is_logged_in(page, context, email):
            return "logged_in", None
        blocker = _detect_blocker(page)
        if blocker:
            return "blocked", blocker
        loc = _first_visible(page, selectors)
        if loc is not None:
            return "ready", loc
        _human_pause(350, 500, page=page)
    return "timeout", None


def _wait_until_browser_closed(context: Any, page: Any, email: str) -> bool:
    """保持浏览器打开直到用户手动关闭窗口，期间检测用户是否顺手完成了登录。"""
    logged_in = False
    while True:
        try:
            pages = list(context.pages or [])
        except Exception:
            break
        if not pages:
            break

        if not logged_in:
            try:
                if _is_logged_in(page, context, email):
                    logged_in = True
                    logger.info(f"[GoogleLogin] 检测到已在窗口内完成人工登录，关闭浏览器即可保存退出 | email={email}")
            except Exception:
                pass

        try:
            pages[-1].wait_for_event("close", timeout=1000)
        except Exception:
            continue
    return logged_in


def _submit_with_next(page: Any, next_selectors: Sequence[str], input_loc: Any) -> None:
    btn = _first_visible(page, next_selectors, timeout_ms=800)
    if btn is not None:
        _human_click(page, btn)
        return
    try:
        input_loc.press("Enter", timeout=3000)
    except Exception:
        page.keyboard.press("Enter")


def _click_normalized_viewport(page: Any, nx: float, ny: float) -> None:
    """将前端归一化坐标 (0~1) 映射到浏览器 CSS 视口坐标并执行物理点击。"""
    vw, vh = 1280.0, 720.0
    eval_fn = getattr(page, "evaluate", None)
    if callable(eval_fn):
        try:
            dims = eval_fn("() => ({w: window.innerWidth || 1280, h: window.innerHeight || 720})")
            if isinstance(dims, dict):
                vw = max(100.0, float(dims.get("w") or 1280.0))
                vh = max(100.0, float(dims.get("h") or 720.0))
        except Exception:
            pass

    tx = max(1.0, min(vw - 1.0, float(nx) * vw))
    ty = max(1.0, min(vh - 1.0, float(ny) * vh))
    mouse = page.mouse
    mouse.move(tx, ty, steps=random.randint(5, 10))
    _human_pause(50, 110, page=page)
    mouse.down()
    _human_pause(35, 85, page=page)
    mouse.up()


def _interact_captcha(
    page: Any,
    context: Any,
    email: str,
    controller: LoginInteractionController,
    timeout_sec: float = 300.0,
) -> Optional[Tuple[str, str]]:
    """白名单 1：向前端推送人机验证画面并中继用户点击，直到脱离人机验证页。"""
    controller.set_action_deadline(timeout_sec)
    controller.set_state(
        "need_captcha",
        "请直接在下方实时画面上点击验证框或按提示选图，系统会立即同步操作",
    )
    deadline = time.monotonic() + timeout_sec

    while time.monotonic() < deadline:
        if controller.is_cancelled():
            controller.set_state("running", "任务已取消")
            return "cancelled", "核验任务已取消"

        while True:
            try:
                nx, ny = controller.click_queue.get_nowait()
            except queue.Empty:
                break
            try:
                _click_normalized_viewport(page, nx, ny)
                _human_pause(150, 300, page=page)
            except Exception as exc:
                logger.warning(f"[GoogleLogin] 转发前端点击失败: {exc}")

        try:
            jpg = page.screenshot(type="jpeg", quality=78, full_page=False)
            controller.update_frame(jpg)
        except Exception:
            pass

        if _is_logged_in(page, context, email):
            controller.set_state("running", "安全确认已通过，正在确认最终结果...")
            return None

        if _first_visible(
            page,
            ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]'),
        ):
            controller.set_state("running", "安全确认已通过，正在继续后续核验...")
            return None

        blocker = _detect_blocker(page)
        if blocker is not None:
            b_tag, _ = blocker
            if b_tag == "phone_verify":
                controller.set_state("running", "安全确认已通过，正在转入手机核验...")
                return blocker
            if b_tag != "captcha":
                controller.set_state("running", "正在处理核验响应...")
                return blocker

        _human_pause(280, 380, page=page)

    return "captcha_timeout", "等待人工完成人机验证超时"


def _wait_user_input(controller: LoginInteractionController, expected_kind: str, timeout_sec: float) -> Optional[str]:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if controller.is_cancelled():
            return None
        try:
            kind, val = controller.input_queue.get(timeout=0.4)
            if kind == expected_kind and val:
                return val
        except queue.Empty:
            continue
    return None


def normalize_phone_number(raw_phone: str) -> Tuple[str, bool]:
    """
    规范化手机号并默认补全中国区号 `+86`。
    返回 `(规范化国际格式手机号, 是否为中国号码)`。
    """
    cleaned = re.sub(r"[\s\-()]+", "", str(raw_phone or "").strip())
    if not cleaned:
        raise ValueError("手机号不能为空")

    if cleaned.startswith("+"):
        digits = re.sub(r"\D+", "", cleaned[1:])
        if not digits:
            raise ValueError("手机号格式无效")
        return f"+{digits}", digits.startswith("86")

    if cleaned.startswith("00") and len(cleaned) > 2:
        digits = re.sub(r"\D+", "", cleaned[2:])
        if not digits:
            raise ValueError("手机号格式无效")
        return f"+{digits}", digits.startswith("86")

    digits = re.sub(r"\D+", "", cleaned)
    if not digits:
        raise ValueError("手机号格式无效")
    if len(digits) == 13 and digits.startswith("861"):
        return f"+{digits}", True
    return f"+86{digits}", True


def _select_china_country(page: Any) -> None:
    """若页面存在国家/地区选择框且当前非中国(+86)，优先切换为中国(+86)。"""
    # 1. 原生 <select> 下拉框（经典 Google 验证页）
    for sel in ("select#countryList", 'select[name="country"]', 'select[aria-label*="国家"]', 'select[aria-label*="Country"]', "select"):
        try:
            loc = page.locator(sel).first
            if loc.count() == 0 or not loc.is_visible(timeout=200):
                continue
            eval_fn = getattr(loc, "evaluate", None)
            if callable(eval_fn):
                cn_val = eval_fn(
                    """(s) => {
                        const opts = Array.from(s.options || []);
                        const match = opts.find(o => o.value === 'CN' || /\\+86|中国|China/i.test(o.text || ''));
                        return match ? match.value : '';
                    }"""
                )
                if cn_val:
                    loc.select_option(value=str(cn_val))
                    _human_pause(250, 450, page=page)
                    return
        except Exception:
            continue

    # 2. Material 自定义下拉框（新版 Google 手机验证页）
    trigger = _first_visible(
        page,
        (
            '[aria-label*="国家"]',
            '[aria-label*="Country"]',
            '[aria-label*="country"]',
            'div#countryList[role="listbox"]',
            'div[role="listbox"]',
            '[role="combobox"]',
        ),
        timeout_ms=200,
    )
    if trigger is None:
        return
    try:
        cur_txt = f"{trigger.get_attribute('aria-label') or ''} {trigger.inner_text(timeout=300) or ''}"
        if _CN_OPTION_RE.search(cur_txt):
            return
        _human_click(page, trigger)
        _human_pause(300, 500, page=page)

        for opt_sel in ('[role="option"][data-value="CN"]', '[data-country-code="CN"]', 'li[data-value="CN"]'):
            opt = _first_visible(page, (opt_sel,), timeout_ms=400)
            if opt is not None:
                _human_click(page, opt)
                _human_pause(250, 450, page=page)
                return

        opts = page.locator('[role="option"], li[role="menuitem"], [data-value]').filter(has_text=_CN_OPTION_RE)
        for idx in range(min(opts.count(), 5)):
            cand = opts.nth(idx)
            if cand.is_visible(timeout=300):
                _human_click(page, cand)
                _human_pause(250, 450, page=page)
                return

        try:
            page.keyboard.press("Escape")
        except Exception:
            pass
    except Exception:
        pass


def _format_phone_retry_prompt(err_txt: str) -> str:
    low = str(err_txt or "").lower()
    if any(k in low for k in ("次数过多", "too many", "already been used")):
        return "该手机号用于验证次数过多，请换一个新手机号重试（默认 +86，直接填 11 位即可）"
    if err_txt:
        return f"{err_txt} — 请换一个新手机号重试（默认 +86，直接填 11 位即可）"
    return "该手机号无法通过验证，请换一个新手机号重试（默认 +86，直接填 11 位即可）"


def _mask_phone_tail(phone: str) -> str:
    digits = re.sub(r"\D+", "", str(phone or ""))
    return f"尾号{digits[-4:]}" if len(digits) >= 4 else "未知号码"


def _interact_phone_binding(
    page: Any,
    context: Any,
    email: str,
    controller: LoginInteractionController,
    timeout_sec: float = 300.0,
) -> Optional[Tuple[str, str]]:
    """白名单 2 & 3：不暴露浏览器画面，支持被拒手机号直接换号重试，通过后输入短信验证码。"""
    if _detect_sms_code_input(page) is None:
        prompt_msg = "当前风控节点需要核验或绑定手机号，默认使用中国区号 +86（直接填 11 位手机号即可；其他国家请以 +区号 开头）"
        entered_sms = False

        for attempt in range(1, _MAX_PHONE_ATTEMPTS + 1):
            phone_loc = _first_visible(page, _PHONE_SELECTORS, timeout_ms=3000)
            if phone_loc is None:
                return "phone_input_missing", "当前节点触发手机或身份验证，请查看现场截图"

            controller.set_action_deadline(timeout_sec)
            controller.set_state("need_phone", prompt_msg)
            raw_phone = _wait_user_input(controller, "phone", timeout_sec)
            if not raw_phone:
                if controller.is_cancelled():
                    return "cancelled", "前端页面已关闭或用户取消了核验"
                return "phone_timeout", "等待输入手机号超时"

            try:
                phone_number, is_china = normalize_phone_number(raw_phone)
            except ValueError as exc:
                prompt_msg = f"{exc}，请重新输入手机号（默认 +86，直接填 11 位数字即可）"
                continue

            tail = _mask_phone_tail(phone_number)
            controller.record_audit("phone_submit", f"第{attempt}次提交手机号({tail})")
            controller.set_state("running", "正在提交手机号并触发验证短信，请稍候...")
            if is_china:
                _select_china_country(page)
                phone_loc = _first_visible(page, _PHONE_SELECTORS, timeout_ms=2000) or phone_loc
            _human_type(page, phone_loc, phone_number)
            _human_pause(350, 650, page=page)

            next_btn = _first_visible(page, ("#idvanyphonecollectNext button", "#idvanyphonecollectNext"))
            if next_btn is not None:
                _human_click(page, next_btn)
            else:
                btn = _visible_button(page, _PHONE_SUBMIT_RE)
                if btn is not None:
                    _human_click(page, btn)
                else:
                    try:
                        phone_loc.press("Enter", timeout=3000)
                    except Exception:
                        page.keyboard.press("Enter")

            wait_sms_deadline = time.monotonic() + 12.0
            err_txt = ""
            while time.monotonic() < wait_sms_deadline:
                if _is_logged_in(page, context, email):
                    return None
                if _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]')):
                    return None
                if _detect_sms_code_input(page) is not None:
                    entered_sms = True
                    break
                blocker = _detect_blocker(page)
                if blocker is not None and blocker[0] == "captcha":
                    return blocker
                if time.monotonic() > wait_sms_deadline - 10.2:
                    err_txt = _extract_google_error_text(page)
                    if err_txt:
                        break
                _human_pause(350, 500, page=page)

            if entered_sms:
                break

            if not err_txt:
                err_txt = _extract_google_error_text(page)

            can_retry_phone = (
                attempt < _MAX_PHONE_ATTEMPTS
                and _first_visible(page, _PHONE_SELECTORS, timeout_ms=400) is not None
                and (not err_txt or any(h in err_txt.lower() for h in _PHONE_RETRYABLE_HINTS))
            )
            if can_retry_phone:
                prompt_msg = _format_phone_retry_prompt(err_txt)
                controller.record_audit("phone_rejected", f"第{attempt}次手机号({tail})被拒: {err_txt or '未进入短信页'}")
                logger.warning(
                    f"[GoogleLogin] 手机号不可用，回退等待换号 ({attempt}/{_MAX_PHONE_ATTEMPTS}) | email={email} | 提示={err_txt}"
                )
                continue

            return "phone_submit_failed", f"手机号提交失败：{err_txt or 'Google 拒绝了该手机号或未进入验证码页面，请查看截图'}"

        if not entered_sms:
            return "phone_submit_failed", "多次更换手机号仍未通过验证，请查看现场截图"

    # 白名单 3：手机号正常通过后，仅让用户输入短信验证码
    sms_loc = _detect_sms_code_input(page)
    if sms_loc is None:
        return "sms_input_missing", "未检测到短信验证码输入框，请查看截图"

    controller.set_action_deadline(timeout_sec)
    controller.set_state("need_sms_code", "验证短信已触发，请输入收到的短信验证码")
    sms_code = _wait_user_input(controller, "sms_code", timeout_sec)
    if not sms_code:
        return "sms_timeout", "等待输入短信验证码超时或已取消"

    controller.set_state("running", "正在提交短信验证码并完成核验...")
    _human_type(page, sms_loc, sms_code)
    _human_pause(350, 650, page=page)

    sms_next = _first_visible(page, ("#idvPreregisteredPhoneNext button", "#idvanyphoneverifyNext button"))
    if sms_next is not None:
        _human_click(page, sms_next)
    else:
        btn = _visible_button(page, _SMS_SUBMIT_RE)
        if btn is not None:
            _human_click(page, btn)
        else:
            try:
                sms_loc.press("Enter", timeout=3000)
            except Exception:
                page.keyboard.press("Enter")

    verify_deadline = time.monotonic() + 12.0
    while time.monotonic() < verify_deadline:
        if _is_logged_in(page, context, email):
            return None
        if _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]')):
            return None
        low_url = str(getattr(page, "url", "") or "").lower()
        if any(h in low_url for h in _INTERSTITIAL_HINTS):
            return None
        blocker = _detect_blocker(page)
        if blocker is not None and blocker[0] == "captcha":
            return blocker
        if _detect_sms_code_input(page) is None and "myaccount.google.com" in low_url:
            return None
        if time.monotonic() > verify_deadline - 10.2:
            err_txt = _extract_google_error_text(page)
            if err_txt:
                return "sms_code_failed", f"短信验证码校验失败：{err_txt}"
        _human_pause(350, 500, page=page)

    err_txt = _extract_google_error_text(page)
    return "sms_code_failed", f"短信验证码校验失败：{err_txt or '验证码错误或已失效，请查看截图'}"


def _step_enter_email(page: Any, context: Any, email: str) -> Optional[Tuple[str, str]]:
    """步骤 1：处理账号选择器并输入邮箱。"""
    low_url = str(getattr(page, "url", "") or "").lower()
    if _is_logged_in(page, context, email) or any(h in low_url for h in _INTERSTITIAL_HINTS):
        return None
    if _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]')):
        return None
    blocker = _detect_blocker(page)
    if blocker is not None:
        return blocker

    if "/accountchooser" in low_url or _first_visible(page, ("[data-identifier]",)):
        items = page.locator("[data-identifier]")
        clicked = False
        for idx in range(min(items.count(), 10)):
            item = items.nth(idx)
            ident = str(item.get_attribute("data-identifier") or "").strip()
            if ident.lower() == email.strip().lower() and item.is_visible(timeout=300):
                _human_click(page, item)
                clicked = True
                break
        if not clicked:
            other = _visible_button(page, re.compile(r"(使用其他账号|使用另一个账号|use another account)", re.IGNORECASE))
            if other is not None:
                _human_click(page, other)
        _human_pause(800, 1300, page=page)

    status, payload = _wait_until(
        page, context, email, ("input#identifierId", 'input[type="email"]', 'input[name="Passwd"]', 'input[type="password"]'), timeout_sec=15.0
    )
    if status == "logged_in":
        return None
    if status == "blocked":
        return payload
    if status != "ready":
        logger.warning(f"[GoogleLogin] email_timeout | url={page.url}")
        return "email_timeout", "核验初始化超时，未检测到有效响应，请查看现场截图"

    if _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]')):
        return None

    logger.info(f"[GoogleLogin] 正在输入邮箱: {email}")
    _human_type(page, payload, email)
    _human_pause(350, 700, page=page)
    _submit_with_next(page, ("#identifierNext button", "#identifierNext"), payload)

    next_status, next_payload = _wait_until(
        page,
        context,
        email,
        ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]'),
        timeout_sec=15.0,
    )
    if next_status == "blocked":
        return next_payload
    if next_status == "timeout":
        logger.warning(f"[GoogleLogin] after_email_timeout | url={page.url}")
        return "after_email_timeout", "账号信息核验超时，请查看现场截图"
    return None


def _step_enter_password(page: Any, context: Any, email: str, password: str) -> Optional[Tuple[str, str]]:
    """步骤 2：输入密码并提交。"""
    low_url = str(getattr(page, "url", "") or "").lower()
    if _is_logged_in(page, context, email) or any(h in low_url for h in _INTERSTITIAL_HINTS):
        return None
    if _first_visible(page, ("input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]')):
        return None
    blocker = _detect_blocker(page)
    if blocker is not None:
        return blocker

    status, payload = _wait_until(page, context, email, ('input[name="Passwd"]', 'input[type="password"]'), timeout_sec=10.0)
    if status == "logged_in":
        return None
    if status == "blocked":
        return payload
    if status != "ready":
        logger.warning(f"[GoogleLogin] password_timeout | url={page.url}")
        return "password_timeout", "密码校验节点超时，请查看现场截图"

    logger.info(f"[GoogleLogin] 正在输入密码: {email}")
    _human_type(page, payload, password)
    _human_pause(350, 700, page=page)
    _submit_with_next(page, ("#passwordNext button", "#passwordNext"), payload)

    _human_pause(1000, 1600, page=page)
    blocker = _detect_blocker(page)
    if blocker:
        return blocker
    return None


def _step_enter_totp(page: Any, context: Any, email: str, totp_secret: str) -> Optional[Tuple[str, str]]:
    """步骤 3：处理 2FA 验证（必要时切换为 Authenticator，再填入 6 位 TOTP 验证码）。"""
    deadline = time.monotonic() + 25.0
    totp_submitted = False

    while time.monotonic() < deadline:
        if _is_logged_in(page, context, email):
            return None
        blocker = _detect_blocker(page)
        if blocker:
            return blocker

        totp_loc = _first_visible(page, ("input#totpPin", 'input[name="totpPin"]'))
        if totp_loc is not None:
            if totp_submitted:
                _human_pause(600, 1000, page=page)
                continue
            if not str(totp_secret or "").strip():
                return "missing_totp", "账号需要 2FA 验证码，但未提供 2FA 密钥"
            try:
                code = get_totp_code(totp_secret)
            except ValueError as exc:
                return "invalid_totp_secret", str(exc)

            logger.info(f"[GoogleLogin] 正在输入 2FA 6位验证码: {email}")
            _human_type(page, totp_loc, code)
            _human_pause(350, 650, page=page)
            _submit_with_next(page, ("#totpNext button", "#totpNext"), totp_loc)
            totp_submitted = True
            _human_pause(1200, 2000, page=page)
            return None

        low_url = str(getattr(page, "url", "") or "").lower()
        auth_tile = _first_visible(page, ('[data-challengetype="6"]',))
        if "/challenge/selection" in low_url or auth_tile is not None:
            if auth_tile is not None:
                _human_click(page, auth_tile)
                _human_pause(1000, 1600, page=page)
                continue

        if "/challenge/" in low_url:
            try_btn = _visible_button(page, _TRY_ANOTHER_WAY_RE)
            if try_btn is not None:
                _human_click(page, try_btn)
                _human_pause(1000, 1600, page=page)
                continue

        if any(h in low_url for h in _INTERSTITIAL_HINTS):
            return None

        _human_pause(500, 800, page=page)

    return None


def _step_confirm_logged_in(page: Any, context: Any, email: str, timeout_sec: float = 18.0) -> Optional[Tuple[str, str]]:
    """步骤 4：跳过可选弹窗并确认最终处于已登录态。"""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if _is_logged_in(page, context, email):
            _human_pause(1400, 2000, page=page)
            return None

        blocker = _detect_blocker(page)
        if blocker:
            return blocker

        low_url = str(getattr(page, "url", "") or "").lower()
        if "speedbump" in low_url:
            btn = _visible_button(page, _SPEEDBUMP_RE)
            if btn is not None:
                _human_click(page, btn)
                _human_pause(1000, 1600, page=page)
                continue

        if any(h in low_url for h in ("passkeyenrollment", "/interstitials", "gds.google.com/web/chip")) or "passkey" in _body_text(page).lower():
            btn = _visible_button(page, _DISMISS_RE)
            if btn is not None:
                _human_click(page, btn)
                _human_pause(1000, 1600, page=page)
                continue

        if "myaccount.google.com/intro" in low_url:
            page.goto(GOOGLE_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
            _human_pause(800, 1300, page=page)
            continue

        _human_pause(500, 900, page=page)

    logger.warning(f"[GoogleLogin] confirm_timeout | url={page.url}")
    return "confirm_timeout", "核验结果确认超时，请查看现场截图"


def login_google_account(
    email: str,
    password: str,
    totp_secret: str = "",
    *,
    profile_base_dir: str = DEFAULT_PROFILE_BASE_DIR,
    proxy: Optional[str] = None,
    keep_open_on_captcha: bool = False,
    interaction_timeout_sec: float = 300.0,
    headless: Optional[bool] = None,
    controller: Optional[LoginInteractionController] = None,
) -> GoogleLoginResult:
    """
    使用安全真实浏览器完成指定 Google 账号安全核验并留存到该账号的独立目录。

    :param email: Google 邮箱
    :param password: 登录密码
    :param totp_secret: 2FA Base32 密钥（可含空格）
    :param profile_base_dir: 账号留存根目录（每个账号自动落盘在独立子目录）
    :param proxy: 代理地址；`None` 使用 `config/config.json` 默认代理，`""` 表示直连
    :param keep_open_on_captcha: 遇人机/手机验证时是否保持窗口开启等待人工查看或关闭
    :param interaction_timeout_sec: 单次人机/手机交互最大等待秒数
    :param headless: 是否后台无窗静默运行；`None` 时 Web 交互模式或无需本地弹窗时自动静默
    :param controller: 可选交互控制器（供 Web 前端白名单交互使用）
    """
    clean_email = str(email or "").strip()
    clean_password = str(password or "").strip()
    if not clean_email or "@" not in clean_email:
        msg = f"邮箱格式无效：{email!r}"
        _notify_controller(controller, "failed", msg)
        return GoogleLoginResult(False, msg, "", error_tag="invalid_email")
    if not clean_password:
        msg = "账号密码不能为空"
        _notify_controller(controller, "failed", msg)
        return GoogleLoginResult(False, msg, "", error_tag="invalid_password")

    effective_headless = (
        bool(headless)
        if headless is not None
        else (True if controller is not None else not bool(keep_open_on_captcha))
    )
    profile_dir = get_account_profile_dir(clean_email, profile_base_dir)
    if controller is not None:
        controller.set_state("running", "正在初始化高信誉安全环境...", profile_dir=profile_dir)
    logger.info(f"[GoogleLogin] 开始核验/登录 | email={clean_email} | silent={effective_headless} | dir={profile_dir}")

    current_page: Any = None
    try:
        with _open_safe_chrome(profile_dir, proxy, headless=effective_headless) as (context, page):
            current_page = page
            _notify_controller(controller, "running", "正在建立安全核验连接...")
            page.goto(GOOGLE_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
            _human_pause(1000, 1600, page=page)

            if _is_logged_in(page, context, clean_email):
                local_msg = "已处于登录状态，无需重复登录"
                _notify_controller(controller, "success", "安全核验已通过，当前账号状态正常")
                logger.info(f"[GoogleLogin] {local_msg} | email={clean_email}")
                return GoogleLoginResult(True, local_msg, profile_dir)

            if "myaccount.google.com/intro" in str(page.url or "").lower():
                signin_link = _first_visible(page, ('a[href*="accounts.google.com/ServiceLogin"]',), timeout_ms=800)
                if signin_link is not None:
                    _human_click(page, signin_link)
                else:
                    page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=60000)
                _human_pause(1000, 1600, page=page)

            for _ in range(5):
                if controller is not None and controller.is_cancelled():
                    _notify_controller(controller, "failed", "核验任务已取消或连接已断开")
                    return GoogleLoginResult(False, "核验任务已取消或连接已断开", profile_dir, error_tag="cancelled")

                err = None
                for step_desc, step_fn in (
                    ("正在校验账号基础信息...", lambda: _step_enter_email(page, context, clean_email)),
                    ("正在执行安全环境核验...", lambda: _step_enter_password(page, context, clean_email, clean_password)),
                    ("正在核验双重安全凭证...", lambda: _step_enter_totp(page, context, clean_email, totp_secret)),
                    ("正在确认最终核验结果...", lambda: _step_confirm_logged_in(page, context, clean_email)),
                ):
                    if controller is not None and controller.is_cancelled():
                        _notify_controller(controller, "failed", "核验任务已取消或连接已断开")
                        return GoogleLoginResult(False, "核验任务已取消或连接已断开", profile_dir, error_tag="cancelled")
                    _notify_controller(controller, "running", step_desc)
                    err = step_fn()
                    if err is not None:
                        break

                if err is None:
                    local_msg = "登录成功，会话已保存到指定目录"
                    _notify_controller(controller, "success", "安全核验已通过，已成功解除当前环境风险验证")
                    logger.info(f"[GoogleLogin] {local_msg} | email={clean_email} | dir={profile_dir}")
                    return GoogleLoginResult(True, local_msg, profile_dir)

                tag, cn_msg = err
                if controller is not None:
                    if tag == "captcha":
                        resolved = _interact_captcha(
                            page, context, clean_email, controller, timeout_sec=interaction_timeout_sec
                        )
                        if resolved is None:
                            continue
                        tag, cn_msg = resolved
                    if tag == "phone_verify":
                        resolved = _interact_phone_binding(
                            page, context, clean_email, controller, timeout_sec=interaction_timeout_sec
                        )
                        if resolved is None:
                            continue
                        tag, cn_msg = resolved
                        if tag == "captcha":
                            resolved2 = _interact_captcha(
                                page, context, clean_email, controller, timeout_sec=interaction_timeout_sec
                            )
                            if resolved2 is None:
                                continue
                            tag, cn_msg = resolved2

                _human_pause(900, 1200, page=page)
                shot = _save_screenshot(page, clean_email, tag)
                logger.error(f"[GoogleLogin] 核验受阻 | email={clean_email} | 原因={cn_msg} | 截图={shot}")
                if controller is not None:
                    controller.set_state("failed", cn_msg, screenshot_path=shot)
                elif keep_open_on_captcha and tag in ("captcha", "phone_verify"):
                    notice = "已保留截图，浏览器窗口保持打开供你查看/处理；关闭浏览器窗口后程序自动结束。"
                    logger.info(f"[GoogleLogin] {notice}")
                    print(notice)
                    if _wait_until_browser_closed(context, page, clean_email):
                        return GoogleLoginResult(True, "人工处理后已登录成功，会话已保存到指定目录", profile_dir)
                return GoogleLoginResult(False, cn_msg, profile_dir, shot, error_tag=tag)

            shot = _save_screenshot(page, clean_email, "max_rounds")
            msg = "多次核验后仍未完成，请查看现场截图"
            if controller is not None:
                controller.set_state("failed", msg, screenshot_path=shot)
            return GoogleLoginResult(False, msg, profile_dir, shot, error_tag="max_rounds")
    except Exception as exc:
        shot = _save_screenshot(current_page, clean_email, "exception")
        logger.exception(f"[GoogleLogin] 核验过程发生异常: {exc} | 截图={shot}")
        ui_msg = "核验通道出现临时异常，请稍后重试并查看现场截图"
        if controller is not None:
            controller.set_state("failed", ui_msg, screenshot_path=shot)
        return GoogleLoginResult(
            False,
            ui_msg if controller is not None else f"登录过程发生异常：{exc}",
            profile_dir,
            shot,
            error_tag="exception",
        )


if __name__ == "__main__":
    # 直接在此填写账号信息并运行，无需任何命令行参数
    EMAIL = "LousteauWeitzel@gmail.com"
    PASSWORD = "ersn5o0kedm"
    TOTP_SECRET = "37gs lnaz p53x rtyx wxit nvct xehi hodz"
    PROFILE_BASE_DIR = r"W:\temp\google_accounts"
    PROXY = None                  # None=使用 config/config.json 默认代理；""=直连不用代理
    KEEP_OPEN_ON_CAPTCHA = True   # 遇人机/手机验证时不自动关闭窗口，方便自己先查看处理

    result = login_google_account(
        email=EMAIL,
        password=PASSWORD,
        totp_secret=TOTP_SECRET,
        profile_base_dir=PROFILE_BASE_DIR,
        proxy=PROXY,
        keep_open_on_captcha=KEEP_OPEN_ON_CAPTCHA,
    )
    print(f"是否成功: {result.success}")
    print(f"结果说明: {result.message}")
    print(f"留存目录: {result.profile_dir}")
    if result.screenshot_path:
        print(f"问题截图: {result.screenshot_path}")
