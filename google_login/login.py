# -*- coding: utf-8 -*-
"""
Google Account automated login state machine (`google_login/login.py`).

Uses Patchright + real headed Google Chrome (`GoogleBrowserSession`) with physical
mouse/keyboard interaction, RFC 6238 TOTP generation, fail-closed safety gates
(zero CAPTCHA solving/bypassing), and per-account persistent profile directories.
"""
import re
import time
from typing import Any, Iterable, List, Optional, Sequence, Tuple, Union
from urllib.parse import urlparse

from common.common_utils import setup_logger
from platforms.playwright_base import _forensics

from google_login.account import (
    GoogleAccount,
    LoginResult,
    parse_account_entries,
    resolve_google_profile_dir,
)
from google_login.browser import (
    GoogleBrowserSession,
    human_click,
    human_fill_input,
    human_pause,
)
from google_login.totp import generate_totp_with_fresh_window

logger = setup_logger(app_name="google_login")

GOOGLE_ACCOUNT_VERIFY_URL = "https://myaccount.google.com/personal-info"
GOOGLE_LOGIN_URL = (
    "https://accounts.google.com/ServiceLogin"
    "?continue=https%3A%2F%2Fmyaccount.google.com%2Fpersonal-info"
)

GOOGLE_AUTH_COOKIE_NAMES = frozenset(
    {
        "SID",
        "HSID",
        "SSID",
        "SAPISID",
        "__Secure-1PSID",
        "__Secure-3PSID",
    }
)
_CORE_SID_COOKIES = frozenset({"SID", "__Secure-1PSID", "__Secure-3PSID"})

_CAPTCHA_TEXT_HINTS = (
    "type the text you hear or see",
    "enter the characters you see",
    "confirm you're not a robot",
    "confirm you are not a robot",
    "请输入您看到或听到的文字",
    "人机身份验证",
)
_BROWSER_REJECTED_HINTS = (
    "this browser or app may not be secure",
    "couldn't sign you in",
    "could not sign you in",
    "此浏览器或应用可能不安全",
    "无法让您登录",
)
_ACCOUNT_DISABLED_HINTS = (
    "your account has been disabled",
    "account disabled",
    "您的账号已被停用",
    "账号已停用",
)
_ACCOUNT_NOT_FOUND_HINTS = (
    "couldn't find your google account",
    "could not find your google account",
    "找不到您的 google 账号",
    "找不到您的google账号",
)
_WRONG_PASSWORD_HINTS = (
    "wrong password",
    "密码错误",
    "密码有误",
)
_INVALID_TOTP_HINTS = (
    "wrong code",
    "invalid code",
    "验证码有误",
    "代码有误",
)
_PHONE_CHALLENGE_URL_HINTS = (
    "/challenge/iap",
    "/challenge/ipp",
    "/challenge/idv",
)
_OTHER_2FA_URL_HINTS = (
    "/challenge/dp",
    "/challenge/pwd",
    "/challenge/sk",
    "/challenge/webauthn",
    "/challenge/ootp",
    "/challenge/bc",
    "/challenge/az",
)
_INTERSTITIAL_URL_HINTS = (
    "/signin/v2/passkeyenrollment",
    "passkeyenrollment",
    "gds.google.com/web/chip",
    "/interstitials",
)

_TRY_ANOTHER_WAY_RE = re.compile(
    r"(try another way|尝试其他方式|试试其他方式)",
    re.IGNORECASE,
)
_INTERSTITIAL_DISMISS_RE = re.compile(
    r"^\s*(not now|skip|cancel|no thanks|以后再说|暂不|跳过|取消|不了)\s*$",
    re.IGNORECASE,
)
_SPEEDBUMP_ACCEPT_RE = re.compile(
    r"^\s*(i understand|accept|agree|continue|我了解|我明白了|接受|同意|继续)\s*$",
    re.IGNORECASE,
)
_USE_ANOTHER_ACCOUNT_RE = re.compile(
    r"(use another account|使用其他账号|使用另一个账号)",
    re.IGNORECASE,
)
_TOTP_SELECTION_RE = re.compile(
    r"(google authenticator|authenticator app|身份验证器|验证码应用|6-digit code)",
    re.IGNORECASE,
)
_EMAIL_IN_TEXT_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.IGNORECASE)


def _safe_url(page: Any) -> str:
    try:
        return str(getattr(page, "url", "") or "")
    except Exception:
        return ""


def _safe_body_text(page: Any) -> str:
    try:
        body = page.locator("body").first
        if body.count() > 0:
            return str(body.inner_text(timeout=2000) or "")
    except Exception:
        pass
    try:
        return str(page.inner_text("body", timeout=2000) or "")
    except Exception:
        return ""


def _find_first_visible(page: Any, selectors: Sequence[str], timeout_ms: int = 300) -> Optional[Any]:
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0 and loc.is_visible(timeout=timeout_ms):
                return loc
        except Exception:
            continue
    return None


def _find_visible_button_by_regex(
    page: Any,
    pattern: re.Pattern,
    *,
    timeout_ms: int = 250,
) -> Optional[Any]:
    makers = (
        lambda: page.get_by_role("button", name=pattern),
        lambda: page.get_by_role("link", name=pattern),
        lambda: page.locator("button, [role='button'], a").filter(has_text=pattern),
    )
    for maker in makers:
        try:
            group = maker()
            cnt = min(group.count(), 5)
            for idx in range(cnt):
                cand = group.nth(idx)
                try:
                    if cand.is_visible(timeout=timeout_ms):
                        return cand
                except Exception:
                    continue
        except Exception:
            continue
    return None


def has_google_auth_cookies(context: Any) -> bool:
    """Check whether core Google authentication cookies are present in the browser context."""
    cookies: List[dict] = []
    try:
        cookies = list(
            context.cookies(
                ["https://accounts.google.com", "https://myaccount.google.com"]
            )
            or []
        )
    except TypeError:
        try:
            cookies = list(context.cookies() or [])
        except Exception:
            cookies = []
    except Exception:
        try:
            cookies = list(context.cookies() or [])
        except Exception:
            cookies = []

    present = {
        str(c.get("name") or "")
        for c in cookies
        if isinstance(c, dict) and str(c.get("value") or "").strip()
    }
    auth_present = present & GOOGLE_AUTH_COOKIE_NAMES
    return len(auth_present) >= 2 and bool(auth_present & _CORE_SID_COOKIES)


def _extract_visible_account_emails(page: Any) -> List[str]:
    emails: List[str] = []
    try:
        nodes = page.locator('a[aria-label*="@"], button[aria-label*="@"]')
        cnt = min(nodes.count(), 5)
        for idx in range(cnt):
            try:
                label = str(nodes.nth(idx).get_attribute("aria-label") or "")
                for match in _EMAIL_IN_TEXT_RE.findall(label):
                    low = match.lower()
                    if low not in emails:
                        emails.append(low)
            except Exception:
                continue
    except Exception:
        pass
    return emails


def verify_google_logged_in(
    page: Any,
    context: Any,
    expected_email: str = "",
) -> Tuple[bool, str]:
    """
    Verify that `page` is authenticated on `myaccount.google.com` (excluding `/intro`),
    core Google auth cookies exist, and the signed-in account does not conflict with `expected_email`.
    """
    raw_url = _safe_url(page)
    parsed = urlparse(raw_url)
    host = (parsed.netloc or "").lower()
    path = (parsed.path or "").lower()

    if host != "myaccount.google.com":
        return False, f"Not on myaccount.google.com ({raw_url})"
    if path.startswith("/intro"):
        return False, f"On logged-out intro page ({raw_url})"
    if not has_google_auth_cookies(context):
        return False, "Missing core Google auth cookies"

    target = str(expected_email or "").strip().lower()
    if not target:
        return True, f"Authenticated at {raw_url}"

    body_low = _safe_body_text(page).lower()
    aria_emails = _extract_visible_account_emails(page)

    if target in aria_emails or target in body_low:
        return True, f"Verified signed in as {expected_email}"

    if aria_emails and target not in aria_emails:
        return False, f"Signed in as different account {aria_emails[0]} (expected {expected_email})"

    if not body_low.strip():
        return False, "Account page DOM still loading"

    return False, f"Account email {expected_email} not yet visible on {raw_url}"


def detect_google_login_state(
    page: Any,
    context: Any,
    expected_email: str = "",
) -> Tuple[str, str]:
    """
    Determine the current Google login flow state in strict priority order.
    Returns `(state, detail)`.
    """
    logged_ok, logged_msg = verify_google_logged_in(page, context, expected_email=expected_email)
    if logged_ok:
        return "logged_in", logged_msg

    raw_url = _safe_url(page)
    low_url = raw_url.lower()
    body_text = _safe_body_text(page)
    low_body = body_text.lower()

    if (
        "/challenge/captcha" in low_url
        or "/challenge/recaptcha" in low_url
        or _find_first_visible(
            page,
            (
                'iframe[src*="recaptcha"]',
                'iframe[title*="reCAPTCHA"]',
                "#captchaimg",
                'input[name="ca"]',
            ),
            timeout_ms=200,
        )
    ):
        return "captcha_required", f"CAPTCHA challenge detected ({raw_url})"
    for hint in _CAPTCHA_TEXT_HINTS:
        if hint in low_body:
            return "captcha_required", f"CAPTCHA prompt detected: {hint}"

    if "/signin/rejected" in low_url:
        return "browser_rejected", f"Google rejected browser session ({raw_url})"
    for hint in _BROWSER_REJECTED_HINTS:
        if hint in low_body:
            return "browser_rejected", f"Google browser security warning: {hint}"

    if "/disabled" in low_url:
        return "account_disabled", f"Google account disabled ({raw_url})"
    for hint in _ACCOUNT_DISABLED_HINTS:
        if hint in low_body:
            return "account_disabled", f"Google account disabled: {hint}"

    for hint in _ACCOUNT_NOT_FOUND_HINTS:
        if hint in low_body:
            return "account_not_found", f"Google account not found: {hint}"

    for hint in _WRONG_PASSWORD_HINTS:
        if hint in low_body:
            return "wrong_password", f"Wrong password reported by Google: {hint}"

    totp_loc = _find_first_visible(
        page,
        (
            "input#totpPin",
            'input[name="totpPin"]',
            'input[autocomplete="one-time-code"]',
        ),
        timeout_ms=200,
    )
    if "/challenge/totp" in low_url or totp_loc is not None:
        for hint in _INVALID_TOTP_HINTS:
            if hint in low_body:
                return "invalid_totp", f"Google rejected TOTP code: {hint}"

    if totp_loc is None and "/challenge/totp" not in low_url:
        for hint in _PHONE_CHALLENGE_URL_HINTS:
            if hint in low_url:
                return "phone_verification_required", f"Phone/identity verification required ({raw_url})"
        if _find_first_visible(
            page,
            ("input#phoneNumberId", 'input[name="phoneNumber"]', 'input[autocomplete="tel"]'),
            timeout_ms=200,
        ):
            return "phone_verification_required", f"Phone number verification input detected ({raw_url})"

    if any(hint in low_url for hint in _INTERSTITIAL_URL_HINTS) or (
        "passkey" in low_body and _find_visible_button_by_regex(page, _INTERSTITIAL_DISMISS_RE) is not None
    ):
        if _find_visible_button_by_regex(page, _INTERSTITIAL_DISMISS_RE) is not None:
            return "interstitial", f"Post-login interstitial detected ({raw_url})"

    if "speedbump" in low_url and _find_visible_button_by_regex(page, _SPEEDBUMP_ACCEPT_RE) is not None:
        return "interstitial", f"Speedbump notice detected ({raw_url})"

    if totp_loc is not None and (
        "/challenge/totp" in low_url
        or _find_first_visible(page, ("input#totpPin", 'input[name="totpPin"]'), timeout_ms=150) is not None
    ):
        return "totp_input", f"TOTP 2FA input visible ({raw_url})"

    if "/challenge/selection" in low_url or _find_first_visible(
        page, ('[data-challengetype="6"]',), timeout_ms=200
    ):
        return "challenge_selection", f"2FA challenge selection page ({raw_url})"

    if "/challenge/" in low_url or any(hint in low_url for hint in _OTHER_2FA_URL_HINTS):
        if _find_visible_button_by_regex(page, _TRY_ANOTHER_WAY_RE) is not None:
            return "other_2fa_challenge", f"Alternative 2FA challenge active ({raw_url})"

    # Check password BEFORE email because Google keeps #identifierId in DOM during slide transitions.
    if _find_first_visible(page, ('input[name="Passwd"]', 'input[type="password"]'), timeout_ms=200):
        return "password_input", f"Password input visible ({raw_url})"

    if _find_first_visible(page, ("input#identifierId", 'input[type="email"]'), timeout_ms=200):
        return "email_input", f"Email input visible ({raw_url})"

    if "/accountchooser" in low_url or _find_first_visible(page, ("[data-identifier]",), timeout_ms=200):
        return "account_chooser", f"Account chooser visible ({raw_url})"

    if not raw_url or raw_url == "about:blank" or not low_body.strip():
        return "loading", f"Page loading ({raw_url or 'about:blank'})"

    return "unknown", f"Unrecognized login page state ({raw_url})"


def _click_next_or_submit(page: Any, next_selectors: Sequence[str], input_locator: Any) -> None:
    btn = _find_first_visible(page, next_selectors, timeout_ms=1000)
    if btn is not None:
        human_click(page, btn, timeout_ms=8000)
        return
    try:
        input_locator.press("Enter", timeout=3000)
    except Exception:
        page.keyboard.press("Enter")


def _handle_account_chooser(page: Any, account: GoogleAccount) -> bool:
    target_email = account.email.strip()
    try:
        items = page.locator("[data-identifier]")
        cnt = min(items.count(), 10)
        for idx in range(cnt):
            item = items.nth(idx)
            try:
                ident = str(item.get_attribute("data-identifier") or "").strip()
                if ident.lower() == target_email.lower() and item.is_visible(timeout=400):
                    human_click(page, item, timeout_ms=8000)
                    return True
            except Exception:
                continue
    except Exception:
        pass

    another_btn = _find_visible_button_by_regex(page, _USE_ANOTHER_ACCOUNT_RE, timeout_ms=500)
    if another_btn is not None:
        human_click(page, another_btn, timeout_ms=8000)
        return True
    return False


def _handle_challenge_selection(page: Any) -> bool:
    auth_tile = _find_first_visible(page, ('[data-challengetype="6"]',), timeout_ms=1000)
    if auth_tile is not None:
        human_click(page, auth_tile, timeout_ms=8000)
        return True

    fallback_btn = _find_visible_button_by_regex(page, _TOTP_SELECTION_RE, timeout_ms=500)
    if fallback_btn is not None:
        human_click(page, fallback_btn, timeout_ms=8000)
        return True
    return False


def _handle_interstitial(page: Any) -> bool:
    low_url = _safe_url(page).lower()
    if "speedbump" in low_url:
        btn = _find_visible_button_by_regex(page, _SPEEDBUMP_ACCEPT_RE, timeout_ms=500)
        if btn is not None:
            human_click(page, btn, timeout_ms=8000)
            return True

    btn = _find_visible_button_by_regex(page, _INTERSTITIAL_DISMISS_RE, timeout_ms=500)
    if btn is not None:
        human_click(page, btn, timeout_ms=8000)
        return True
    return False


def _capture_safe_forensics(page: Any, state: str, account: GoogleAccount, detail: str) -> str:
    """Capture diagnostics for failures without ever including password or TOTP secret."""
    try:
        return _forensics(
            page,
            f"google_login_{state}",
            extra={
                "email": account.email,
                "state": state,
                "detail": detail,
            },
        )
    except Exception as exc:
        logger.warning(f"[GoogleLogin] Failed to save forensics for {account.email}: {exc}")
        return ""


def _wait_until_challenge_cleared(
    page: Any,
    context: Any,
    account: GoogleAccount,
    challenge_state: str,
    detail: str,
) -> bool:
    """
    Pause while the user resolves a manual challenge in the visible Chrome window.
    Returns True as soon as the page leaves `challenge_state` so automated login resumes,
    or False if the browser window is closed.
    """
    logger.warning(
        f"[GoogleLogin] Manual action required for {account.email} ({challenge_state}): {detail}. "
        "Please complete the challenge in the open Chrome window; password and 2FA TOTP will resume automatically once cleared."
    )
    while True:
        try:
            if page.is_closed():
                return False
        except Exception:
            return False

        cur_state, _ = detect_google_login_state(page, context, expected_email=account.email)
        if cur_state not in (challenge_state, "loading"):
            logger.info(
                f"[GoogleLogin] Challenge cleared ({challenge_state} -> {cur_state}); resuming automated login | email={account.email}"
            )
            return True
        human_pause(900, 1200, page=page)


def login_google_account(
    account: Union[GoogleAccount, str, dict],
    *,
    base_dir: Optional[str] = None,
    use_proxy: bool = True,
    proxy: Optional[str] = None,
    keep_browser_open: bool = False,
    wait_for_manual_on_challenge: bool = False,
    timeout_sec: int = 120,
) -> LoginResult:
    """
    Log into a single Google account inside a dedicated, persistent Chrome profile directory.
    If the profile is already authenticated, returns `already_logged_in=True` without re-entering credentials.
    """
    acc = account if isinstance(account, GoogleAccount) else parse_account_entries([account])[0]
    profile_dir = resolve_google_profile_dir(
        acc.email,
        base_dir=base_dir,
        custom_dir=acc.profile_dir,
    )
    effective_proxy = acc.proxy if acc.proxy is not None else proxy

    logger.info(
        f"[GoogleLogin] Starting login check | email={acc.email} | profile_dir={profile_dir}"
    )

    with GoogleBrowserSession(
        profile_dir,
        use_proxy=use_proxy,
        proxy=effective_proxy,
    ) as session:
        page = session.page
        context = session.context

        page.goto(GOOGLE_ACCOUNT_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
        human_pause(1200, 2000, page=page)

        init_state, init_detail = detect_google_login_state(page, context, expected_email=acc.email)
        if init_state == "logged_in":
            logger.info(
                f"[GoogleLogin] Already logged in | email={acc.email} | profile_dir={profile_dir}"
            )
            human_pause(800, 1200, page=page)
            if keep_browser_open:
                logger.info(
                    f"[GoogleLogin] Keeping browser open for manual inspection | email={acc.email}"
                )
                session.wait_until_closed()
            return LoginResult(
                email=acc.email,
                success=True,
                status="already_logged_in",
                message=init_detail,
                profile_dir=profile_dir,
                final_url=_safe_url(page),
                already_logged_in=True,
            )

        counts = {
            "email": 0,
            "password": 0,
            "totp": 0,
            "try_another_way": 0,
            "challenge_select": 0,
            "interstitial": 0,
            "account_chooser": 0,
        }
        deadline = time.monotonic() + max(15, int(timeout_sec))

        while time.monotonic() < deadline:
            state, detail = detect_google_login_state(page, context, expected_email=acc.email)

            if state == "logged_in":
                if urlparse(_safe_url(page)).netloc.lower() != "myaccount.google.com":
                    page.goto(GOOGLE_ACCOUNT_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
                    human_pause(1000, 1600, page=page)
                # Pause briefly so Chromium flushes session cookies/IndexedDB before closing.
                human_pause(1500, 2200, page=page)
                final_url = _safe_url(page)
                logger.info(
                    f"[GoogleLogin] Login succeeded | email={acc.email} | profile_dir={profile_dir} | url={final_url}"
                )
                if keep_browser_open:
                    logger.info(
                        f"[GoogleLogin] Keeping browser open as requested | email={acc.email}"
                    )
                    session.wait_until_closed()
                return LoginResult(
                    email=acc.email,
                    success=True,
                    status="logged_in",
                    message=detail,
                    profile_dir=profile_dir,
                    final_url=final_url,
                    already_logged_in=False,
                )

            if state in (
                "captcha_required",
                "phone_verification_required",
                "browser_rejected",
                "wrong_password",
                "account_not_found",
                "account_disabled",
            ):
                forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                if wait_for_manual_on_challenge and state in (
                    "captcha_required",
                    "phone_verification_required",
                ):
                    if _wait_until_challenge_cleared(page, context, acc, state, detail):
                        deadline = time.monotonic() + max(30, int(timeout_sec))
                        continue
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status=state,
                        message=f"Browser closed before manual verification completed ({detail})",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                logger.error(f"[GoogleLogin] Login blocked | email={acc.email} | state={state} | {detail}")
                return LoginResult(
                    email=acc.email,
                    success=False,
                    status=state,
                    message=detail,
                    profile_dir=profile_dir,
                    final_url=_safe_url(page),
                    forensics_prefix=forensics_prefix,
                )

            if state == "invalid_totp":
                if counts["totp"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                    logger.error(f"[GoogleLogin] TOTP rejected twice | email={acc.email} | {detail}")
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="invalid_totp",
                        message=detail,
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                state = "totp_input"

            if state == "account_chooser":
                if counts["account_chooser"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="account_chooser_stuck",
                        message="Exceeded max account chooser clicks.",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                counts["account_chooser"] += 1
                _handle_account_chooser(page, acc)
                human_pause(900, 1500, page=page)
                continue

            if state == "email_input":
                if counts["email"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="email_submit_stuck",
                        message="Exceeded max email submit attempts.",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                email_loc = _find_first_visible(
                    page, ("input#identifierId", 'input[type="email"]'), timeout_ms=2000
                )
                if email_loc is not None:
                    counts["email"] += 1
                    logger.info(f"[GoogleLogin] Entering email | email={acc.email}")
                    human_fill_input(page, email_loc, acc.email)
                    human_pause(450, 900, page=page)
                    _click_next_or_submit(
                        page, ("#identifierNext button", "#identifierNext"), email_loc
                    )
                    human_pause(1400, 2200, page=page)
                    continue

            if state == "password_input":
                if counts["password"] >= 1:
                    human_pause(700, 1200, page=page)
                    continue
                pwd_loc = _find_first_visible(
                    page, ('input[name="Passwd"]', 'input[type="password"]'), timeout_ms=2000
                )
                if pwd_loc is not None:
                    counts["password"] += 1
                    logger.info(f"[GoogleLogin] Entering password | email={acc.email}")
                    human_fill_input(page, pwd_loc, acc.password)
                    human_pause(450, 900, page=page)
                    _click_next_or_submit(
                        page, ("#passwordNext button", "#passwordNext"), pwd_loc
                    )
                    human_pause(1600, 2500, page=page)
                    continue

            if state == "other_2fa_challenge":
                if counts["try_another_way"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                    if wait_for_manual_on_challenge:
                        if _wait_until_challenge_cleared(page, context, acc, state, detail):
                            deadline = time.monotonic() + max(30, int(timeout_sec))
                            continue
                        return LoginResult(
                            email=acc.email,
                            success=False,
                            status=state,
                            message=f"Browser closed before manual verification completed ({detail})",
                            profile_dir=profile_dir,
                            final_url=_safe_url(page),
                            forensics_prefix=forensics_prefix,
                        )
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="unsupported_2fa_challenge",
                        message=detail,
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                try_btn = _find_visible_button_by_regex(page, _TRY_ANOTHER_WAY_RE, timeout_ms=1000)
                if try_btn is not None:
                    counts["try_another_way"] += 1
                    logger.info(f"[GoogleLogin] Switching 2FA method via 'Try another way' | email={acc.email}")
                    human_click(page, try_btn, timeout_ms=8000)
                    human_pause(1200, 2000, page=page)
                    continue

            if state == "challenge_selection":
                if counts["challenge_select"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, state, acc, detail)
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="totp_option_unavailable",
                        message="Could not select Authenticator TOTP option on challenge selection page.",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                counts["challenge_select"] += 1
                if _handle_challenge_selection(page):
                    logger.info(f"[GoogleLogin] Selected Authenticator app 2FA option | email={acc.email}")
                    human_pause(1200, 2000, page=page)
                    continue

            if state == "totp_input":
                if not acc.totp_secret.strip():
                    forensics_prefix = _capture_safe_forensics(
                        page, "missing_totp_secret", acc, "2FA TOTP requested but no totp_secret configured."
                    )
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="missing_totp_secret",
                        message="2FA TOTP required by Google but no TOTP secret was provided.",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )
                if counts["totp"] >= 2:
                    forensics_prefix = _capture_safe_forensics(page, "totp_submit_stuck", acc, detail)
                    return LoginResult(
                        email=acc.email,
                        success=False,
                        status="totp_submit_stuck",
                        message="Exceeded max TOTP submission attempts.",
                        profile_dir=profile_dir,
                        final_url=_safe_url(page),
                        forensics_prefix=forensics_prefix,
                    )

                totp_loc = _find_first_visible(
                    page,
                    ("input#totpPin", 'input[name="totpPin"]', 'input[autocomplete="one-time-code"]'),
                    timeout_ms=2000,
                )
                if totp_loc is not None:
                    try:
                        code, rem = generate_totp_with_fresh_window(
                            acc.totp_secret,
                            min_remaining_seconds=6.0,
                        )
                    except ValueError as exc:
                        forensics_prefix = _capture_safe_forensics(
                            page, "invalid_totp_secret", acc, str(exc)
                        )
                        return LoginResult(
                            email=acc.email,
                            success=False,
                            status="invalid_totp_secret",
                            message=str(exc),
                            profile_dir=profile_dir,
                            final_url=_safe_url(page),
                            forensics_prefix=forensics_prefix,
                        )
                    counts["totp"] += 1
                    logger.info(
                        f"[GoogleLogin] Entering 2FA TOTP code (window remaining ~{rem:.1f}s) | email={acc.email}"
                    )
                    human_fill_input(page, totp_loc, code)
                    human_pause(400, 800, page=page)
                    _click_next_or_submit(
                        page, ("#totpNext button", "#totpNext"), totp_loc
                    )
                    human_pause(1800, 2600, page=page)
                    continue

            if state == "interstitial":
                if counts["interstitial"] < 4 and _handle_interstitial(page):
                    counts["interstitial"] += 1
                    logger.info(f"[GoogleLogin] Dismissed post-login interstitial | email={acc.email}")
                    human_pause(1400, 2200, page=page)
                    continue

            # If we landed on myaccount.google.com/intro:
            # - With auth cookies -> go directly to /personal-info to verify session.
            # - Without auth cookies -> click Sign in link or go to ServiceLogin.
            cur_url = _safe_url(page).lower()
            if "myaccount.google.com/intro" in cur_url:
                if has_google_auth_cookies(context):
                    page.goto(GOOGLE_ACCOUNT_VERIFY_URL, wait_until="domcontentloaded", timeout=60000)
                else:
                    signin_link = _find_first_visible(
                        page,
                        ('a[href*="accounts.google.com/ServiceLogin"]',),
                        timeout_ms=500,
                    )
                    if signin_link is not None:
                        logger.info(f"[GoogleLogin] Clicking Sign-In on intro page | email={acc.email}")
                        human_click(page, signin_link, timeout_ms=8000)
                    else:
                        logger.info(f"[GoogleLogin] Navigating from intro page to ServiceLogin | email={acc.email}")
                        page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=60000)
                human_pause(1000, 1800, page=page)
                continue

            human_pause(700, 1100, page=page)

        forensics_prefix = _capture_safe_forensics(page, "timeout", acc, f"Login timed out after {timeout_sec}s")
        return LoginResult(
            email=acc.email,
            success=False,
            status="timeout",
            message=f"Login flow did not finish within {timeout_sec}s",
            profile_dir=profile_dir,
            final_url=_safe_url(page),
            forensics_prefix=forensics_prefix,
        )


def login_google_accounts(
    accounts: Iterable[Union[GoogleAccount, str, dict]],
    *,
    base_dir: Optional[str] = None,
    use_proxy: bool = True,
    proxy: Optional[str] = None,
    keep_browser_open: bool = False,
    wait_for_manual_on_challenge: bool = False,
    timeout_sec: int = 120,
    delay_between_accounts_sec: Tuple[float, float] = (2.0, 4.0),
) -> List[LoginResult]:
    """Sequentially log into multiple Google accounts, each in its own isolated profile directory."""
    parsed = parse_account_entries(accounts)
    results: List[LoginResult] = []
    lo, hi = delay_between_accounts_sec
    for idx, acc in enumerate(parsed):
        if idx > 0 and hi > 0:
            human_pause(int(max(0.0, lo) * 1000), int(max(lo, hi) * 1000))
        res = login_google_account(
            acc,
            base_dir=base_dir,
            use_proxy=use_proxy,
            proxy=proxy,
            keep_browser_open=keep_browser_open,
            wait_for_manual_on_challenge=wait_for_manual_on_challenge,
            timeout_sec=timeout_sec,
        )
        results.append(res)
    return results


def open_google_profile(
    email: str,
    *,
    base_dir: Optional[str] = None,
    custom_dir: Optional[str] = None,
    url: str = GOOGLE_ACCOUNT_VERIFY_URL,
    use_proxy: bool = True,
    proxy: Optional[str] = None,
) -> str:
    """Open an account's persisted Chrome profile directory in Patchright Chrome until closed."""
    profile_dir = resolve_google_profile_dir(email, base_dir=base_dir, custom_dir=custom_dir)
    logger.info(f"[GoogleLogin] Opening profile | email={email} | profile_dir={profile_dir}")
    with GoogleBrowserSession(profile_dir, use_proxy=use_proxy, proxy=proxy) as session:
        session.page.goto(url, wait_until="domcontentloaded", timeout=60000)
        session.wait_until_closed()
    return profile_dir
