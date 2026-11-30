# -*- coding: utf-8 -*-
"""
精简可靠的 Google 账号安全登录与分账号持久化目录模块 (`google_login/login.py`)。

特性：
- 使用 Patchright + 本机正版有头 Chrome（无 UA 伪装、无脚本注入、拟真物理键鼠操作）
- 每个账号使用独立目录持久化保存登录态（默认 `W:\\temp\\google_accounts\\<账号目录>`）
- 遇到验证码、密码错误、风控拦截或异常时，仅保存 PNG 截图并返回清晰中文原因
- 支持遇到人机/手机验证时保持浏览器窗口开启，方便人工查看或处理
"""
from contextlib import contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import random
import re
import sys
import time
from typing import Any, Iterator, Optional, Sequence, Tuple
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


@dataclass
class GoogleLoginResult:
    """单次 Google 登录调用结果。"""

    success: bool
    message: str
    profile_dir: str
    screenshot_path: str = ""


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


@contextmanager
def _open_safe_chrome(profile_dir: str, proxy: Optional[str]) -> Iterator[Tuple[Any, Any]]:
    """使用 Patchright + 本机正版有头 Chrome 打开指定账号目录，退出时自动释放资源与锁。"""
    os.makedirs(profile_dir, exist_ok=True)
    effective_proxy = get_proxy_url() if proxy is None else (proxy.strip() or None)

    with _user_data_dir_lock(profile_dir, timeout=USER_DATA_LOCK_TIMEOUT_SEC):
        with sync_playwright() as pw:
            launch_kwargs = {
                "user_data_dir": profile_dir,
                "channel": "chrome",
                "headless": False,
                "no_viewport": True,
                "args": [
                    "--disable-restore-session-state",
                    "--no-default-browser-check",
                    "--mute-audio",
                ],
            }
            if effective_proxy:
                launch_kwargs["proxy"] = {"server": effective_proxy}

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
                try:
                    page.bring_to_front()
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
        return "browser_rejected", "浏览器被 Google 安全拦截（提示此浏览器或应用可能不安全）"

    if "/disabled" in low_url or any(h in low_body for h in ("your account has been disabled", "account disabled", "账号已停用", "您的账号已被停用")):
        return "account_disabled", "该 Google 账号已被停用"

    if any(h in low_body for h in ("couldn't find your google account", "找不到您的 google 账号", "找不到您的google账号")):
        return "account_not_found", "找不到该 Google 账号"

    if any(h in low_body for h in ("wrong password", "密码错误", "密码有误")):
        return "wrong_password", "密码错误，Google 拒绝登录"

    totp_loc = _first_visible(page, ("input#totpPin", 'input[name="totpPin"]'))
    if "/challenge/totp" in low_url or totp_loc is not None:
        if any(h in low_body for h in ("wrong code", "invalid code", "验证码有误", "代码有误")):
            return "invalid_totp", "2FA 验证码被 Google 拒绝，请检查 2FA 密钥或本机系统时间"

    if totp_loc is None and "/challenge/totp" not in low_url:
        if any(h in low_url for h in ("/challenge/iap", "/challenge/ipp", "/challenge/idv")) or _first_visible(
            page, ("input#phoneNumberId", 'input[name="phoneNumber"]', 'input[autocomplete="tel"]')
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


def _step_enter_email(page: Any, context: Any, email: str) -> Optional[Tuple[str, str]]:
    """步骤 1：处理账号选择器并输入邮箱。"""
    if _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]', "input#totpPin", 'input[name="totpPin"]')):
        return None

    if "/accountchooser" in str(page.url or "").lower() or _first_visible(page, ("[data-identifier]",)):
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
        return "email_timeout", f"未出现邮箱输入框，当前页面：{page.url}"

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
        return "after_email_timeout", f"提交邮箱后页面未跳转到下一步，当前页面：{page.url}"
    return None


def _step_enter_password(page: Any, context: Any, email: str, password: str) -> Optional[Tuple[str, str]]:
    """步骤 2：输入密码并提交。"""
    if _is_logged_in(page, context, email):
        return None
    if _first_visible(page, ("input#totpPin", 'input[name="totpPin"]', '[data-challengetype="6"]')):
        return None

    status, payload = _wait_until(page, context, email, ('input[name="Passwd"]', 'input[type="password"]'), timeout_sec=10.0)
    if status == "logged_in":
        return None
    if status == "blocked":
        return payload
    if status != "ready":
        return "password_timeout", f"未出现密码输入框，当前页面：{page.url}"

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

        low_url = str(page.url or "").lower()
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

        if any(h in low_url for h in ("passkeyenrollment", "/interstitials", "gds.google.com/web/chip", "speedbump")):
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

        low_url = str(page.url or "").lower()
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

    return "confirm_timeout", f"未能在 {int(timeout_sec)} 秒内确认登录成功，当前页面：{page.url}"


def login_google_account(
    email: str,
    password: str,
    totp_secret: str = "",
    *,
    profile_base_dir: str = DEFAULT_PROFILE_BASE_DIR,
    proxy: Optional[str] = None,
    keep_open_on_captcha: bool = False,
) -> GoogleLoginResult:
    """
    使用安全真实浏览器登录指定 Google 账号并留存到该账号的独立目录。

    :param email: Google 邮箱
    :param password: 登录密码
    :param totp_secret: 2FA Base32 密钥（可含空格）
    :param profile_base_dir: 账号留存根目录（每个账号自动落盘在独立子目录）
    :param proxy: 代理地址；`None` 使用 `config/config.json` 默认代理，`""` 表示直连
    :param keep_open_on_captcha: 遇人机/手机验证时是否保持窗口开启等待人工查看或关闭
    """
    clean_email = str(email or "").strip()
    clean_password = str(password or "").strip()
    if not clean_email or "@" not in clean_email:
        return GoogleLoginResult(False, f"邮箱格式无效：{email!r}", "")
    if not clean_password:
        return GoogleLoginResult(False, "登录密码不能为空", "")

    profile_dir = get_account_profile_dir(clean_email, profile_base_dir)
    logger.info(f"[GoogleLogin] 开始检查/登录 | email={clean_email} | dir={profile_dir}")

    current_page: Any = None
    try:
        with _open_safe_chrome(profile_dir, proxy) as (context, page):
            current_page = page
            page.goto(GOOGLE_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
            _human_pause(1000, 1600, page=page)

            if _is_logged_in(page, context, clean_email):
                logger.info(f"[GoogleLogin] 已处于登录状态 | email={clean_email}")
                return GoogleLoginResult(True, "已处于登录状态，无需重复登录", profile_dir)

            if "myaccount.google.com/intro" in str(page.url or "").lower():
                signin_link = _first_visible(page, ('a[href*="accounts.google.com/ServiceLogin"]',), timeout_ms=800)
                if signin_link is not None:
                    _human_click(page, signin_link)
                else:
                    page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=60000)
                _human_pause(1000, 1600, page=page)

            for step_fn in (
                lambda: _step_enter_email(page, context, clean_email),
                lambda: _step_enter_password(page, context, clean_email, clean_password),
                lambda: _step_enter_totp(page, context, clean_email, totp_secret),
                lambda: _step_confirm_logged_in(page, context, clean_email),
            ):
                err = step_fn()
                if err is not None:
                    tag, cn_msg = err
                    _human_pause(900, 1200, page=page)
                    shot = _save_screenshot(page, clean_email, tag)
                    logger.error(f"[GoogleLogin] 登录受阻 | email={clean_email} | 原因={cn_msg} | 截图={shot}")
                    if keep_open_on_captcha and tag in ("captcha", "phone_verify"):
                        notice = "已保留截图，浏览器窗口保持打开供你查看/处理；关闭浏览器窗口后程序自动结束。"
                        logger.info(f"[GoogleLogin] {notice}")
                        print(notice)
                        if _wait_until_browser_closed(context, page, clean_email):
                            return GoogleLoginResult(True, "人工处理后已登录成功，会话已保存到指定目录", profile_dir)
                    return GoogleLoginResult(False, cn_msg, profile_dir, shot)

            logger.info(f"[GoogleLogin] 登录成功并已保存会话 | email={clean_email} | dir={profile_dir}")
            return GoogleLoginResult(True, "登录成功，会话已保存到指定目录", profile_dir)
    except Exception as exc:
        shot = _save_screenshot(current_page, clean_email, "exception")
        msg = f"登录过程发生异常：{exc}"
        logger.error(f"[GoogleLogin] {msg} | 截图={shot}")
        return GoogleLoginResult(False, msg, profile_dir, shot)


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
