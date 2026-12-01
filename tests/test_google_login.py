# -*- coding: utf-8 -*-
"""精简 `google_login` 模块离线单元测试（零网络、零真实浏览器、零数据库）。"""
from contextlib import contextmanager
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from google_login.key_store import KeyRejectedError, KeyStore
import google_login.key_store as _key_store_mod
from google_login.login import (
    GOOGLE_LOGIN_URL,
    GOOGLE_VERIFY_URL,
    GoogleLoginResult,
    LoginInteractionController,
    _build_chrome_launch_options,
    _classify_page,
    _detect_blocker,
    _detect_sms_code_input,
    _select_china_country,
    get_account_profile_dir,
    login_google_account,
    normalize_phone_number,
)
import google_login.login as _login_mod
from google_login.totp import get_totp_code, normalize_totp_secret
from google_login.web_server import LoginTaskManager, TunnelSupervisor, _resolve_client_ip, create_app, get_lan_ipv4_addresses

_ORIG_LOGGER_STATES = []


def setUpModule():
    """单元测试期间静默生产日志文件句柄，避免测试噪音写入线上 google_login.log / google_login_audit.log。"""
    import logging

    _ORIG_LOGGER_STATES.clear()
    for lg in (_login_mod.logger, _key_store_mod.audit_logger):
        _ORIG_LOGGER_STATES.append((lg, list(lg.handlers), lg.propagate))
        lg.handlers = [logging.NullHandler()]
        lg.propagate = False


def tearDownModule():
    for lg, handlers, propagate in _ORIG_LOGGER_STATES:
        lg.handlers = handlers
        lg.propagate = propagate
    _ORIG_LOGGER_STATES.clear()


class _FakeLocator:
    def __init__(self, page: "_FakePage", selector: str, index: int = 0) -> None:
        self._page = page
        self._selector = selector
        self._index = index

    @property
    def first(self) -> "_FakeLocator":
        return _FakeLocator(self._page, self._selector, 0)

    def nth(self, idx: int) -> "_FakeLocator":
        return _FakeLocator(self._page, self._selector, idx)

    def filter(self, has_text=None) -> "_FakeLocator":
        return _FakeLocator(self._page, f"{self._selector}::filter({getattr(has_text, 'pattern', has_text)})", 0)

    def count(self) -> int:
        return self._page._count_for(self._selector)

    def is_visible(self, timeout: int = 0) -> bool:
        return self._page._is_visible(self._selector, self._index)

    def wait_for(self, state: str = "visible", timeout: int = 0) -> None:
        if not self._page._is_visible(self._selector, self._index):
            raise TimeoutError(f"Element {self._selector} not visible")

    def scroll_into_view_if_needed(self, timeout: int = 0) -> None:
        return None

    def bounding_box(self):
        return None

    def input_value(self, timeout: int = 0) -> str:
        return self._page._input_values.get(self._selector, "")

    def get_attribute(self, name: str):
        attrs = self._page._attributes.get(self._selector, [])
        if self._index < len(attrs):
            return attrs[self._index].get(name)
        return None

    def inner_text(self, timeout: int = 0) -> str:
        if self._selector == "body":
            return self._page.inner_text("body", timeout=timeout)
        return self._page._texts.get(self._selector, "")

    def click(self, timeout: int = 0) -> None:
        self._page._on_click(self._selector)

    def press(self, key: str, timeout: int = 0) -> None:
        if key == "Backspace" and self._selector in self._page._input_values:
            self._page._input_values[self._selector] = ""
        elif key == "Enter":
            self._page._on_click(self._selector)

    def press_sequentially(self, chunk: str, delay: int = 0, timeout: int = 0) -> None:
        self._page._input_values[self._selector] = self._page._input_values.get(self._selector, "") + chunk
        self._page.typed.append((self._selector, chunk))


class _FakeContext:
    def __init__(self) -> None:
        self.cookie_list = []

    def cookies(self, urls=None):
        return list(self.cookie_list)


class _FakeMouse:
    def __init__(self, page: "_FakePage") -> None:
        self._page = page
        self.pos = (0.0, 0.0)

    def move(self, x: float, y: float, steps: int = 1) -> None:
        self.pos = (float(x), float(y))

    def down(self) -> None:
        return None

    def up(self) -> None:
        self._page.mouse_clicks.append(self.pos)
        if self._page._step_handler:
            self._page._step_handler(self._page, "mouse_click", self.pos)


class _FakePage:
    def __init__(self, context: _FakeContext, step_handler=None) -> None:
        self.context = context
        self.url = "about:blank"
        self.body_text = ""
        self.visible_selectors = set()
        self.visible_buttons = {}
        self._input_values = {}
        self._attributes = {}
        self._texts = {}
        self.typed = []
        self._step_handler = step_handler
        self.screenshots = []
        self.mouse = _FakeMouse(self)
        self.mouse_clicks = []
        self.viewport = {"w": 1000, "h": 700}

    def is_closed(self) -> bool:
        return False

    def wait_for_timeout(self, ms: int) -> None:
        return None

    def evaluate(self, _expr: str):
        return dict(self.viewport)

    def goto(self, url: str, wait_until: str = "domcontentloaded", timeout: int = 60000) -> None:
        if self._step_handler:
            self._step_handler(self, "goto", url)
        else:
            self.url = url

    def locator(self, selector: str) -> _FakeLocator:
        return _FakeLocator(self, selector)

    def get_by_role(self, role: str, name=None) -> _FakeLocator:
        return _FakeLocator(self, f"role:{role}:{getattr(name, 'pattern', name)}")

    def inner_text(self, selector: str, timeout: int = 0) -> str:
        return self.body_text if selector == "body" else ""

    def screenshot(self, path: str = None, full_page: bool = False, **kwargs):
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_bytes(b"\x89PNG\r\n\x1a\n")
            self.screenshots.append(path)
            return b"\x89PNG\r\n\x1a\n"
        return b"\xff\xd8\xff\xe0FAKEJPEG"

    def _count_for(self, selector: str) -> int:
        if selector == "body":
            return 1
        if selector in self._attributes:
            return len(self._attributes[selector])
        low_sel = selector.lower()
        for pat in self.visible_buttons:
            if pat.lower() in low_sel:
                return 1
        return 1 if selector in self.visible_selectors else 0

    def _is_visible(self, selector: str, index: int) -> bool:
        if selector in self.visible_selectors:
            return True
        if selector in self._attributes and index < len(self._attributes[selector]):
            return True
        low_sel = selector.lower()
        return any(pat.lower() in low_sel for pat in self.visible_buttons)

    def _on_click(self, selector: str) -> None:
        if self._step_handler:
            self._step_handler(self, "click", selector)


class TestTotp(unittest.TestCase):
    def test_rfc6238_vectors_and_spaced_secret(self):
        secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
        self.assertEqual(get_totp_code(secret, now_ts=59), "287082")
        self.assertEqual(get_totp_code(secret, now_ts=1111111109), "081804")
        self.assertEqual(get_totp_code(secret, now_ts=1234567890), "005924")

        user_secret = "37gs lnaz p53x rtyx wxit nvct xehi hodz"
        self.assertEqual(normalize_totp_secret(user_secret), "37GSLNAZP53XRTYXWXITNVCTXEHIHODZ")
        code = get_totp_code(user_secret, now_ts=1796041324)
        self.assertEqual(len(code), 6)
        self.assertTrue(code.isdigit())

    def test_fresh_window_waits_when_near_expiry(self):
        times = [28.0, 30.5]
        slept = []
        code = get_totp_code(
            "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ",
            min_remaining_sec=6.0,
            sleep_fn=slept.append,
            time_fn=lambda: times.pop(0) if len(times) > 1 else times[0],
        )
        self.assertEqual(len(slept), 1)
        self.assertAlmostEqual(slept[0], 2.35, places=2)
        self.assertEqual(code, get_totp_code("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", now_ts=30.5))

    def test_invalid_secret_raises(self):
        with self.assertRaises(ValueError):
            normalize_totp_secret("")
        with self.assertRaises(ValueError):
            normalize_totp_secret("bad!secret")

    def test_direct_6_digit_code_used_directly_without_wait(self):
        from google_login.totp import extract_direct_totp_code, resolve_totp_code

        self.assertEqual(extract_direct_totp_code("089123"), "089123")
        self.assertEqual(extract_direct_totp_code(" 123 456 "), "123456")
        self.assertEqual(extract_direct_totp_code("123-456"), "123456")
        self.assertEqual(extract_direct_totp_code("37gs lnaz p53x rtyx wxit nvct xehi hodz"), "")

        slept = []
        code, is_direct = resolve_totp_code(
            " 089 123 ",
            min_remaining_sec=30.0,
            sleep_fn=slept.append,
        )
        self.assertEqual(code, "089123")
        self.assertTrue(is_direct)
        self.assertEqual(slept, [])

        gen_code, gen_direct = resolve_totp_code("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", now_ts=59)
        self.assertEqual(gen_code, "287082")
        self.assertFalse(gen_direct)


class TestGoogleLogin(unittest.TestCase):
    def _auth_cookies(self):
        return [
            {"name": "SID", "value": "sid"},
            {"name": "SAPISID", "value": "sapisid"},
            {"name": "__Secure-1PSID", "value": "1psid"},
        ]

    def _fake_chrome_cm(self, ctx, page, record_headless=None):
        @contextmanager
        def _cm(_profile_dir, _proxy, *, headless=True, **_kwargs):
            if record_headless is not None:
                record_headless.append(headless)
            yield ctx, page
        return _cm

    def test_launch_options_use_silent_headless_new_without_headless_ua_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch("google_login.login._detect_desktop_chrome_ua", return_value="Mozilla/5.0 Chrome/158.0.0.0"):
                opts = _build_chrome_launch_options(tmp, "", headless=True)
            self.assertEqual(opts["channel"], "chrome")
            self.assertIn("--headless=new", opts["args"])
            self.assertIn("--window-size=1280,820", opts["args"])
            self.assertIn("--disable-renderer-backgrounding", opts["args"])
            self.assertIn("--user-agent=Mozilla/5.0 Chrome/158.0.0.0", opts["args"])

            visible_opts = _build_chrome_launch_options(tmp, "", headless=False)
            self.assertNotIn("--headless=new", visible_opts["args"])

    def test_profile_dir_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            p1 = get_account_profile_dir("LousteauWeitzel@gmail.com", tmp)
            p2 = get_account_profile_dir("Other.User@gmail.com", tmp)
            self.assertNotEqual(p1, p2)
            self.assertEqual(Path(p1).name, "lousteauweitzel_gmail_com")
            self.assertEqual(Path(p1).parent.resolve(), Path(tmp).resolve())

    def test_detect_blocker_and_totp_tel_not_misclassified(self):
        ctx = _FakeContext()
        page = _FakePage(ctx)

        page.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
        self.assertEqual(_detect_blocker(page)[0], "captcha")

        page.url = "https://accounts.google.com/v3/signin/challenge/pwd"
        page.body_text = "密码错误，请重试"
        self.assertEqual(_detect_blocker(page)[0], "wrong_password")

        page.url = "https://accounts.google.com/v3/signin/rejected"
        page.body_text = "此浏览器或应用可能不安全"
        self.assertEqual(_detect_blocker(page)[0], "browser_rejected")
        self.assertNotIn("浏览器", _detect_blocker(page)[1])

        page.url = "https://accounts.google.com/v3/signin/challenge/totp"
        page.body_text = "请输入 Authenticator 应用中的 6 位数验证码"
        page.visible_selectors = {"input#totpPin", 'input[type="tel"]'}
        self.assertIsNone(_detect_blocker(page))

    def test_already_logged_in_returns_success_without_typing(self):
        ctx = _FakeContext()
        ctx.cookie_list = self._auth_cookies()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = GOOGLE_VERIFY_URL
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                "37gs lnaz p53x rtyx wxit nvct xehi hodz",
                profile_base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertIn("已处于登录状态", res.message)
        self.assertEqual(res.screenshot_path, "")
        self.assertEqual(page.typed, [])

    def test_happy_path_intro_email_password_totp_interstitial(self):
        ctx = _FakeContext()
        # 存在旧鉴权 Cookie 时先探活 GOOGLE_VERIFY_URL，若已失效退回 /intro 再点 ServiceLogin
        ctx.cookie_list = self._auth_cookies()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto" and target == GOOGLE_VERIFY_URL:
                ctx.cookie_list = []
                p.url = "https://myaccount.google.com/intro/personal-info"
                p.visible_selectors = {'a[href*="accounts.google.com/ServiceLogin"]'}
            elif event == "click" and "ServiceLogin" in target:
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = "https://accounts.google.com/signin/v2/passkeyenrollment"
                p.visible_selectors = set()
                p.visible_buttons = {"以后再说": True}
                p.body_text = "创建通行密钥"
            elif event == "click" and "以后再说" in target:
                p.url = GOOGLE_VERIFY_URL
                p.visible_buttons = {}
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                "37gs lnaz p53x rtyx wxit nvct xehi hodz",
                profile_base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertEqual(res.screenshot_path, "")
        self.assertEqual(page._input_values.get("input#identifierId"), "LousteauWeitzel@gmail.com")
        self.assertEqual(page._input_values.get('input[name="Passwd"]'), "ersn5o0kedm")
        self.assertEqual(len(page._input_values.get("input#totpPin", "")), 6)

    def test_fresh_profile_without_cookies_navigates_directly_to_login_url(self):
        ctx = _FakeContext()
        visited_urls = []

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                visited_urls.append(target)
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click" and "#passwordNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertEqual(visited_urls, [GOOGLE_LOGIN_URL])

    def test_detect_blocker_no_captcha_bounce_when_password_visible(self):
        ctx = _FakeContext()
        page = _FakePage(ctx)
        page.url = "https://accounts.google.com/v3/signin/challenge/pwd"
        page.visible_selectors = {'input[name="Passwd"]', 'iframe[src*="recaptcha"]'}
        page.body_text = "请输入您的密码"
        self.assertIsNone(_detect_blocker(page))

    def test_other_2fa_switches_via_try_another_way(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/dp"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/dp"
                p.visible_selectors = set()
                p.visible_buttons = {"尝试其他方式": True}
            elif event == "click" and "尝试其他方式" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/selection"
                p.visible_buttons = {}
                p.visible_selectors = {'[data-challengetype="6"]'}
            elif event == "click" and "challengetype" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                "37gs lnaz p53x rtyx wxit nvct xehi hodz",
                profile_base_dir=tmp,
            )

        self.assertTrue(res.success)

    def test_direct_6_digit_totp_code_succeeds_and_rejects_cleanly_without_base32(self):
        # 1. 含 0/1/8/9 等非 Base32 字符的 6 位数字验证码应直接填入并登录成功
        ctx_ok = _FakeContext()

        def ok_handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
            elif event == "click" and "#totpNext" in target:
                ctx_ok.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "direct@gmail.com"

        page_ok = _FakePage(ctx_ok, step_handler=ok_handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx_ok, page_ok)
        ), patch("google_login.login._human_pause", return_value=None):
            res_ok = login_google_account(
                "direct@gmail.com",
                "pw",
                "089 123",
                profile_base_dir=tmp,
            )

        self.assertTrue(res_ok.success)
        self.assertEqual(page_ok._input_values.get("input#totpPin"), "089123")

        # 2. 若提供的 6 位静态数字已过期或错误，应直接失败提示重新获取，不得用同一旧码重复撞第 2 次
        ctx_bad = _FakeContext()
        submit_calls = {"cnt": 0}

        def bad_handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
            elif event == "click" and "#totpNext" in target:
                submit_calls["cnt"] += 1
                p.body_text = "验证码有误。请重试。"

        page_bad = _FakePage(ctx_bad, step_handler=bad_handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx_bad, page_bad)
        ), patch("google_login.login._human_pause", return_value=None), patch(
            "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
        ):
            res_bad = login_google_account(
                "direct@gmail.com",
                "pw",
                "999000",
                profile_base_dir=tmp,
            )

        self.assertFalse(res_bad.success)
        self.assertEqual(submit_calls["cnt"], 1)
        self.assertEqual(res_bad.error_tag, "invalid_totp")
        self.assertIn("过期", res_bad.message)

    def test_blocker_returns_chinese_reason_and_png_screenshot(self):
        for url, body, expected_kw in (
            ("https://accounts.google.com/v3/signin/challenge/recaptcha", "证明您不是自动程序", "人机验证"),
            ("https://accounts.google.com/v3/signin/challenge/pwd", "密码错误", "密码错误"),
        ):
            ctx = _FakeContext()

            def make_h(u, b):
                def _h(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = u
                        p.body_text = b
                return _h

            page = _FakePage(ctx, step_handler=make_h(url, body))
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", return_value=None), patch(
                "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
            ):
                res = login_google_account("LousteauWeitzel@gmail.com", "ersn5o0kedm", profile_base_dir=tmp)

                self.assertFalse(res.success)
                self.assertIn(expected_kw, res.message)
                self.assertTrue(res.screenshot_path.endswith(".png"))
                self.assertTrue(Path(res.screenshot_path).is_file())

    def test_keep_open_on_captcha_waits_for_user_close(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
                p.body_text = "证明您不是自动程序"

        page = _FakePage(ctx, step_handler=handler)
        for became_logged_in, expected_success in ((False, False), (True, True)):
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", return_value=None), patch(
                "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
            ), patch(
                "google_login.login._wait_until_browser_closed", return_value=became_logged_in
            ) as mock_wait:
                res = login_google_account(
                    "LousteauWeitzel@gmail.com",
                    "ersn5o0kedm",
                    profile_base_dir=tmp,
                    keep_open_on_captcha=True,
                )

                mock_wait.assert_called_once()
                self.assertEqual(res.success, expected_success)
                if not expected_success:
                    self.assertIn("人机验证", res.message)
                    self.assertTrue(Path(res.screenshot_path).is_file())


class TestInteractiveController(unittest.TestCase):
    def _auth_cookies(self):
        return [
            {"name": "SID", "value": "sid"},
            {"name": "SAPISID", "value": "sapisid"},
            {"name": "__Secure-1PSID", "value": "1psid"},
        ]

    def _fake_chrome_cm(self, ctx, page, record_headless=None):
        @contextmanager
        def _cm(_profile_dir, _proxy, *, headless=True, **_kwargs):
            if record_headless is not None:
                record_headless.append(headless)
            yield ctx, page
        return _cm

    def test_interactive_captcha_relays_click_then_finishes_password_and_totp(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
                p.visible_selectors = {'iframe[src*="recaptcha"]'}
                p.body_text = "证明您不是自动程序"
            elif event == "mouse_click":
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
                p.body_text = "输入密码"
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")
        observed = {"clicked": False, "saw_frame": False}

        def user_sim():
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                snap = ctrl.snapshot()
                if snap["state"] == "need_captcha" and ctrl.get_live_frame():
                    observed["saw_frame"] = True
                    observed["remaining_sec"] = snap.get("remaining_sec")
                    observed["clicked"] = ctrl.push_click(0.5, 0.5)
                    return
                time.sleep(0.02)

        seen_headless = []
        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page, seen_headless)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                "37gs lnaz p53x rtyx wxit nvct xehi hodz",
                profile_base_dir=tmp,
                controller=ctrl,
            )
        t.join(timeout=2.0)

        self.assertEqual(seen_headless, [True])
        self.assertTrue(observed["saw_frame"])
        self.assertIsInstance(observed.get("remaining_sec"), int)
        self.assertGreater(observed["remaining_sec"], 0)
        self.assertTrue(observed["clicked"])
        self.assertEqual(page.mouse_clicks, [(500.0, 350.0)])
        self.assertTrue(res.success)
        self.assertEqual(ctrl.snapshot()["state"], "success")
        self.assertIn("自行登录", ctrl.snapshot()["message"])
        self.assertEqual(ctrl.get_live_frame(), b"")

    def test_normalize_phone_number_defaults_to_china_86(self):
        self.assertEqual(normalize_phone_number("13800138000"), ("+8613800138000", True))
        self.assertEqual(normalize_phone_number("138-0013-8000"), ("+8613800138000", True))
        self.assertEqual(normalize_phone_number("8613800138000"), ("+8613800138000", True))
        self.assertEqual(normalize_phone_number("+86 13800138000"), ("+8613800138000", True))
        self.assertEqual(normalize_phone_number("008613800138000"), ("+8613800138000", True))
        self.assertEqual(normalize_phone_number("+1 415 555 0100"), ("+14155550100", False))

    def test_select_china_country_switches_native_select(self):
        ctx = _FakeContext()
        selected = []

        class _SelectLoc(_FakeLocator):
            @property
            def first(self):
                return self

            def evaluate(self, _expr):
                return "CN"

            def select_option(self, value=None):
                selected.append(value)

        class _SelectPage(_FakePage):
            def locator(self, selector: str):
                if selector == "select#countryList":
                    return _SelectLoc(self, selector)
                return super().locator(selector)

        page = _SelectPage(ctx)
        page.visible_selectors = {"select#countryList"}
        with patch("google_login.login._human_pause", return_value=None):
            _select_china_country(page)

        self.assertEqual(selected, ["CN"])

    def test_interactive_phone_then_sms_code_whitelist_without_frames(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}
            elif event == "click" and "#idvanyphonecollectNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
            elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")
        states_seen = []

        def user_sim():
            sent_phone = False
            sent_sms = False
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline and not (sent_phone and sent_sms):
                st = ctrl.snapshot()["state"]
                states_seen.append(st)
                self.assertEqual(ctrl.get_live_frame(), b"")
                if st == "need_phone" and not sent_phone:
                    # 模拟仅输入 11 位中国大陆手机号（不写 +86）
                    sent_phone = ctrl.push_input("need_phone", "phone", "13800138000")
                elif st == "need_sms_code" and not sent_sms:
                    sent_sms = ctrl.push_input("need_sms_code", "sms_code", "654321")
                time.sleep(0.02)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                controller=ctrl,
            )
        t.join(timeout=2.0)

        self.assertTrue(res.success)
        self.assertIn("need_phone", states_seen)
        self.assertIn("need_sms_code", states_seen)
        self.assertEqual(page._input_values.get("input#phoneNumberId"), "+8613800138000")
        self.assertEqual(page._input_values.get("input#idvPin"), "654321")

    def test_interactive_phone_used_too_many_times_prompts_switch_phone_and_succeeds(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}
            elif event == "click" and "#idvanyphonecollectNext" in target:
                entered = p._input_values.get("input#phoneNumberId", "")
                if "15310625037" in entered:
                    # 模拟左侧 [role="alert"] 有通用标题，同时 .Ekjuhf 显示真实红字提示
                    p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button", '[role="alert"]', ".Ekjuhf"}
                    p._texts['[role="alert"]'] = "验证身份 您的活动情况与平常略有不同。"
                    p._texts[".Ekjuhf"] = "此号码用于验证的次数过多。请换个电话号码"
                else:
                    p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
                    p._texts.clear()
            elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")
        seen_prompts = []

        def user_sim():
            sent_first = False
            sent_second = False
            sent_sms = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not sent_sms:
                snap = ctrl.snapshot()
                st = snap["state"]
                if st == "need_phone":
                    msg = snap["message"]
                    if not seen_prompts or seen_prompts[-1] != msg:
                        seen_prompts.append(msg)
                    if not sent_first:
                        sent_first = ctrl.push_input("need_phone", "phone", "15310625037")
                    elif not sent_second and "次数过多" in msg:
                        sent_second = ctrl.push_input("need_phone", "phone", "13900139000")
                elif st == "need_sms_code" and not sent_sms:
                    sent_sms = ctrl.push_input("need_sms_code", "sms_code", "888666")
                time.sleep(0.02)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                controller=ctrl,
            )
            t.join(timeout=2.0)

        self.assertTrue(res.success)
        self.assertTrue(any("次数过多" in m and "换一个" in m for m in seen_prompts))
        self.assertEqual(page._input_values.get("input#phoneNumberId"), "+8613900139000")

    def test_english_variants_material_sms_box_and_non_resetting_phone_deadline(self):
        ctx = _FakeContext()
        # 1. 英文弯引号与现代 Material G- 短信输入框识别，同时确保 TOTP 页不被误判为短信页
        p_probe = _FakePage(ctx)
        p_probe.url = "https://accounts.google.com/v3/signin/identifier"
        p_probe.body_text = "Couldn’t find your Google Account"
        self.assertEqual(_detect_blocker(p_probe)[0], "account_not_found")

        p_probe.url = "https://accounts.google.com/v3/signin/challenge/iap"
        p_probe.body_text = "系统刚刚通过短信将一个 6 位数的验证码发送到了 133 4882 3174。 G-"
        p_probe.visible_selectors = {'input[type="tel"]'}
        self.assertIsNotNone(_detect_sms_code_input(p_probe))

        p_probe.url = "https://accounts.google.com/v3/signin/challenge/totp"
        p_probe.visible_selectors = {"input#totpPin", 'input[type="tel"]'}
        self.assertIsNone(_detect_sms_code_input(p_probe))

        # 2. 验证换号不会重置倒计时上限，且支持 G- 前缀清理后填入真实短信框
        seen_deadlines = []

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}
            elif event == "click" and "#idvanyphonecollectNext" in target:
                entered = p._input_values.get("input#phoneNumberId", "")
                if "15310625037" in entered:
                    p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button", ".Ekjuhf"}
                    p._texts[".Ekjuhf"] = "This phone number can’t be used for verification"
                else:
                    p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                    p.body_text = "Enter verification code G-"
                    p.visible_selectors = {'input[type="tel"]', "#idvanyphoneverifyNext button"}
                    p._texts.clear()
            elif event == "click" and "#idvanyphoneverifyNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")

        def user_sim():
            sent_first = False
            sent_second = False
            sent_sms = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not sent_sms:
                snap = ctrl.snapshot()
                st = snap["state"]
                if st == "need_phone":
                    seen_deadlines.append(ctrl.action_deadline_mono)
                    if not sent_first:
                        sent_first = ctrl.push_input("need_phone", "phone", "15310625037")
                        self.assertTrue(sent_first)
                        # 提交后立刻转入 running，禁止二次并发注入
                        self.assertEqual(ctrl.snapshot()["state"], "running")
                        self.assertFalse(ctrl.push_input("need_phone", "phone", "15310625037"))
                    elif not sent_second and len({round(d, 2) for d in seen_deadlines}) == 1 and "can’t be used" in snap["message"]:
                        sent_second = ctrl.push_input("need_phone", "phone", "13900139000")
                elif st == "need_sms_code" and not sent_sms:
                    sent_sms = ctrl.push_input("need_sms_code", "sms_code", "G-888666")
                time.sleep(0.02)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                interaction_timeout_sec=120.0,
                controller=ctrl,
            )
            t.join(timeout=2.0)

        self.assertTrue(res.success)
        # 换号重输期间总截止时间戳完全一致，不会被恶意延长
        self.assertEqual(len({round(d, 3) for d in seen_deadlines if d is not None}), 1)
        self.assertEqual(page._input_values.get('input[type="tel"]'), "888666")

    def test_interactive_phone_rejection_returns_screenshot_and_reason(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}
            elif event == "click" and "#idvanyphonecollectNext" in target:
                # 模拟不可恢复错误（非“换号可重试”提示）时立即失败截图
                p.visible_selectors = {".Ekjuhf"}
                p._texts[".Ekjuhf"] = "当前操作暂不可用"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")

        def user_sim():
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if ctrl.snapshot()["state"] == "need_phone":
                    ctrl.push_input("need_phone", "phone", "13800138000")
                    return
                time.sleep(0.02)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)), patch(
            "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
        ):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                controller=ctrl,
            )
            t.join(timeout=2.0)

            self.assertFalse(res.success)
            self.assertIn("手机号提交失败", res.message)
            self.assertIn("当前操作暂不可用", res.message)
            self.assertTrue(Path(res.screenshot_path).is_file())

    def test_timed_out_controller_blocks_late_transitions_and_inputs(self):
        ctrl = LoginInteractionController("a@gmail.com")
        ctrl.set_state("need_captcha", "请操作")
        ctrl.update_frame(b"\xff\xd8\xff\xe0FRAME")
        self.assertTrue(ctrl.mark_timed_out("本次核验会话已超过 5 分钟总时限，已自动停止"))
        self.assertFalse(ctrl.mark_timed_out("重复调用"))
        self.assertTrue(ctrl.is_timed_out())
        self.assertTrue(ctrl.is_cancelled())

        ctrl.set_state("success", "不应覆盖超时态")
        ctrl.update_frame(b"\xff\xd8\xff\xe0LATE")
        self.assertEqual(ctrl.snapshot()["state"], "failed")
        self.assertTrue(ctrl.snapshot()["timed_out"])
        self.assertEqual(ctrl.get_live_frame(), b"")
        self.assertFalse(ctrl.push_click(0.5, 0.5))
        self.assertFalse(ctrl.push_input("need_phone", "phone", "13800138000"))

    def test_interact_captcha_uses_cdp_screencast_and_cached_viewport(self):
        import base64

        cdp_calls = []
        eval_calls = []

        class _FakeCdp:
            def __init__(self):
                self._cb = None

            def on(self, event, cb):
                if event == "Page.screencastFrame":
                    self._cb = cb

            def send(self, method, params=None):
                cdp_calls.append((method, dict(params or {})))
                if method == "Page.startScreencast" and self._cb is not None:
                    self._cb(
                        {
                            "sessionId": 101,
                            "data": base64.b64encode(b"\xff\xd8\xff\xe0FIRST").decode("ascii"),
                            "metadata": {"deviceWidth": 860, "deviceHeight": 560},
                        }
                    )

            def detach(self):
                cdp_calls.append(("detach", {}))

        fake_cdp = _FakeCdp()
        ctx = _FakeContext()
        ctx.new_cdp_session = lambda _page: fake_cdp

        def handler(p: _FakePage, event: str, _target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
                p.visible_selectors = {'iframe[src*="recaptcha"]'}
            elif event == "mouse_click":
                if len(p.mouse_clicks) == 1 and fake_cdp._cb is not None:
                    fake_cdp._cb(
                        {
                            "sessionId": 102,
                            "data": base64.b64encode(b"\xff\xd8\xff\xe0SECOND").decode("ascii"),
                            "metadata": {"deviceWidth": 860, "deviceHeight": 560},
                        }
                    )
                elif len(p.mouse_clicks) >= 2:
                    p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                    p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click":
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        orig_eval = page.evaluate
        page.evaluate = lambda expr: (eval_calls.append(expr), orig_eval(expr))[1]

        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")
        seen_frames = []

        def user_sim():
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                snap = ctrl.snapshot()
                if snap["state"] == "need_captcha" and snap["frame_seq"] == 1 and len(seen_frames) == 0:
                    seen_frames.append(ctrl.get_live_frame())
                    ctrl.push_click(0.5, 0.5)
                elif snap["state"] == "need_captcha" and snap["frame_seq"] == 2 and len(seen_frames) == 1:
                    seen_frames.append(ctrl.get_live_frame())
                    ctrl.push_click(0.25, 0.25)
                    return
                time.sleep(0.01)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                controller=ctrl,
            )
        t.join(timeout=2.0)

        self.assertTrue(res.success)
        self.assertEqual(seen_frames, [b"\xff\xd8\xff\xe0FIRST", b"\xff\xd8\xff\xe0SECOND"])
        # 仅在进入 need_captcha 时读取一次视口，点击期间直接复用 metadata 更新的 860x560，无逐次 evaluate IPC
        self.assertEqual(len(eval_calls), 1)
        self.assertEqual(page.mouse_clicks, [(430.0, 280.0), (215.0, 140.0)])
        methods = [m for m, _ in cdp_calls]
        self.assertIn("Page.startScreencast", methods)
        self.assertIn("Page.screencastFrameAck", methods)
        self.assertIn("Page.stopScreencast", methods)
        self.assertIn("detach", methods)
        start_params = dict(cdp_calls)["Page.startScreencast"]
        self.assertEqual(start_params["format"], "jpeg")

    def test_total_task_timeout_stops_across_stages_without_resetting(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
                p.visible_selectors = {'iframe[src*="recaptcha"]'}
            elif event == "mouse_click":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")

        def user_sim():
            deadline = time.monotonic() + 3.0
            clicked = False
            while time.monotonic() < deadline:
                snap = ctrl.snapshot()
                if snap["state"] == "need_captcha" and not clicked:
                    clicked = ctrl.push_click(0.5, 0.5)
                elif snap["state"] == "failed":
                    return
                time.sleep(0.01)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.01)), patch(
            "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
        ):
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                interaction_timeout_sec=300.0,
                max_task_duration_sec=0.35,
                controller=ctrl,
                _hard_kill_grace_sec=0.1,
            )
        t.join(timeout=2.0)

        self.assertFalse(res.success)
        self.assertEqual(res.error_tag, "task_timeout")
        self.assertIn("总时限", res.message)
        self.assertEqual(ctrl.snapshot()["state"], "failed")
        self.assertTrue(ctrl.snapshot()["timed_out"])

    def test_watchdog_force_terminates_blocked_browser_on_timeout(self):
        ctx = _FakeContext()
        release_stuck = threading.Event()
        killed_dirs = []

        @contextmanager
        def stuck_chrome_cm(profile_dir, _proxy, *, headless=True, lock_timeout_sec=300.0):
            page = _FakePage(ctx)
            orig_goto = page.goto

            def blocking_goto(*args, **kwargs):
                release_stuck.wait(timeout=3.0)
                return orig_goto(*args, **kwargs)

            page.goto = blocking_goto
            yield ctx, page

        def fake_kill(profile_dir: str) -> int:
            killed_dirs.append(profile_dir)
            release_stuck.set()
            return 1

        ctrl = LoginInteractionController("LousteauWeitzel@gmail.com")
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=stuck_chrome_cm
        ), patch("google_login.login._force_terminate_profile_browsers", side_effect=fake_kill), patch(
            "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
        ):
            t0 = time.monotonic()
            res = login_google_account(
                "LousteauWeitzel@gmail.com",
                "ersn5o0kedm",
                profile_base_dir=tmp,
                max_task_duration_sec=0.15,
                _hard_kill_grace_sec=0.1,
                controller=ctrl,
            )
            elapsed = time.monotonic() - t0

        self.assertFalse(res.success)
        self.assertEqual(res.error_tag, "task_timeout")
        self.assertLess(elapsed, 1.5)
        self.assertEqual(len(killed_dirs), 1)
        self.assertTrue(ctrl.is_timed_out())
        self.assertEqual(ctrl.snapshot()["state"], "failed")


class TestKeyStore(unittest.TestCase):
    def test_single_account_binding_max_attempts_and_audit_trail(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "audit.db"
            store = KeyStore(db_path)
            keys = store.create_keys(count=0, max_attempts=2, custom_keys=["GV-TEST-001"])
            self.assertEqual(keys, ["GV-TEST-001"])
            self.assertEqual(store.count_usable_keys(), 1)

            # 第 1 次认领绑定到 alice@gmail.com
            attempt1 = store.acquire_for_task("GV-TEST-001", "Alice@gmail.com", "t-1", client_ip="127.0.0.1")
            self.assertEqual(attempt1, 1)

            # 进行中时不可并发复用
            with self.assertRaises(KeyRejectedError) as cm_busy:
                store.acquire_for_task("GV-TEST-001", "alice@gmail.com", "t-busy")
            self.assertEqual(cm_busy.exception.status_code, 409)

            store.append_event("t-1", "need_phone", "请补充手机号")
            status1 = store.finish_task(
                "GV-TEST-001",
                "t-1",
                success=False,
                message="网络超时",
                screenshot_path=str(Path(tmp) / "t1.png"),
            )
            self.assertEqual(status1, "retryable")

            # 尝试换绑到 bob@gmail.com -> 拒绝
            with self.assertRaises(KeyRejectedError) as cm_mismatch:
                store.acquire_for_task("GV-TEST-001", "bob@gmail.com", "t-2")
            self.assertEqual(cm_mismatch.exception.status_code, 403)

            # 同账号第 2 次重试失败 -> 耗尽
            attempt2 = store.acquire_for_task("GV-TEST-001", "alice@gmail.com", "t-2", client_ip="127.0.0.2")
            self.assertEqual(attempt2, 2)
            status2 = store.finish_task("GV-TEST-001", "t-2", success=False, message="超时关闭")
            self.assertEqual(status2, "exhausted")
            self.assertEqual(store.count_usable_keys(), 0)

            with self.assertRaises(KeyRejectedError):
                store.acquire_for_task("GV-TEST-001", "alice@gmail.com", "t-3")

            # 人工补次后恢复可用，并在成功后彻底作废
            granted = store.grant_attempts("GV-TEST-001", add_attempts=1, note="售后补 1 次")
            self.assertIsNotNone(granted)
            attempt3 = store.acquire_for_task("GV-TEST-001", "alice@gmail.com", "t-3")
            self.assertEqual(attempt3, 3)
            status3 = store.finish_task("GV-TEST-001", "t-3", success=True, message="核验通过")
            self.assertEqual(status3, "succeeded")

            with self.assertRaises(KeyRejectedError):
                store.acquire_for_task("GV-TEST-001", "alice@gmail.com", "t-4")

            detail = store.inspect_key("GV-TEST-001")
            self.assertIsNotNone(detail)
            logs = store.list_recent_logs(limit=10)
            self.assertEqual(len(logs), 3)

    def test_disabled_account_exhausts_immediately_and_crash_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=3, custom_keys=["GV-BAN-1", "GV-CRASH-1", "GV-REV-1"])

            # 账号被封停直接耗尽，不留重试次数
            store.acquire_for_task("GV-BAN-1", "ban@gmail.com", "t-ban")
            final_ban = store.finish_task(
                "GV-BAN-1",
                "t-ban",
                success=False,
                message="账号已被谷歌停用",
                error_tag="account_disabled",
            )
            self.assertEqual(final_ban, "exhausted")

            # 模拟进程崩盘残留 in_progress，重启自愈回退为可重试且不扣该次异常中断计数
            store.acquire_for_task("GV-CRASH-1", "crash@gmail.com", "t-crash")
            recovered = store.recover_stale_tasks()
            self.assertEqual(recovered, 1)
            attempt_after = store.acquire_for_task("GV-CRASH-1", "crash@gmail.com", "t-crash-2")
            self.assertEqual(attempt_after, 1)
            store.finish_task("GV-CRASH-1", "t-crash-2", success=True, message="ok")

            # 吊销密钥拒绝提交
            self.assertTrue(store.revoke_key("GV-REV-1", reason="测试吊销"))
            with self.assertRaises(KeyRejectedError):
                store.acquire_for_task("GV-REV-1", "x@gmail.com", "t-rev")

    def test_credential_persistence_legacy_migration_and_ops_stats_isolation(self):
        import json as _json
        import sqlite3
        from google_login.ops_stats import collect_ops_stats, format_ops_report

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "legacy_audit.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute(
                """
                CREATE TABLE access_keys (
                    access_key TEXT PRIMARY KEY,
                    bound_email TEXT NOT NULL DEFAULT '',
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    used_attempts INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'unused',
                    active_task_id TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '',
                    last_screenshot_path TEXT NOT NULL DEFAULT '',
                    note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE verify_logs (
                    task_id TEXT PRIMARY KEY,
                    access_key TEXT NOT NULL,
                    email TEXT NOT NULL,
                    client_ip TEXT NOT NULL DEFAULT '',
                    attempt_no INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'queued',
                    result_message TEXT NOT NULL DEFAULT '',
                    screenshot_path TEXT NOT NULL DEFAULT '',
                    profile_dir TEXT NOT NULL DEFAULT '',
                    events_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL DEFAULT ''
                )
                """
            )
            conn.execute(
                """
                INSERT INTO access_keys VALUES (
                    'GV-OLD-01', 'old@gmail.com', 3, 1, 'retryable', '', '旧记录', '', '',
                    '2026-12-01T10:00:00+08:00', '2026-12-01T10:01:00+08:00'
                )
                """
            )
            conn.execute(
                """
                INSERT INTO verify_logs VALUES (
                    't-legacy-1', 'GV-OLD-01', 'old@gmail.com', '1.1.1.1', 1, 'failed', '旧记录',
                    '', '', '[]', '2026-12-01T10:00:00+08:00', '2026-12-01T10:01:00+08:00'
                )
                """
            )
            conn.commit()
            conn.close()

            # 1. 打开旧库自动无损迁移并保留历史记录
            store = KeyStore(db_path)
            legacy_rows = store.inspect_email("old@gmail.com")
            self.assertEqual(len(legacy_rows), 1)
            self.assertEqual(legacy_rows[0]["password"], "")
            self.assertEqual(legacy_rows[0]["totp_secret"], "")
            self.assertEqual(legacy_rows[0]["phones"], [])

            # 2. 新写入完整凭据与多次提交手机号
            store.create_keys(count=0, max_attempts=3, custom_keys=["GV-MIG-01"])
            store.acquire_for_task(
                "GV-MIG-01",
                "Mig@gmail.com",
                "t-mig-new",
                client_ip="8.8.8.8",
                password="MigPassword!123",
                totp_secret="JBSWY3DPEHPK3PXP",
            )
            store.record_submitted_phone("t-mig-new", "13800138001")
            store.record_submitted_phone("t-mig-new", "13900139002")
            store.finish_task("GV-MIG-01", "t-mig-new", success=False, message="验证失败测试")

            by_key = store.inspect_key("GV-MIG-01")
            self.assertIsNotNone(by_key)
            self.assertEqual(by_key["logs"][0]["password"], "MigPassword!123")
            self.assertEqual(by_key["logs"][0]["totp_secret"], "JBSWY3DPEHPK3PXP")
            self.assertEqual(by_key["logs"][0]["phones"], ["13800138001", "13900139002"])

            by_email = store.inspect_email("mig@gmail.com")
            self.assertEqual(len(by_email), 1)
            self.assertEqual(by_email[0]["access_key"], "GV-MIG-01")
            self.assertEqual(by_email[0]["password"], "MigPassword!123")
            self.assertEqual(by_email[0]["totp_secret"], "JBSWY3DPEHPK3PXP")
            self.assertEqual(by_email[0]["phones"], ["13800138001", "13900139002"])

            recent = store.list_recent_logs(limit=5)
            mig_recent = [r for r in recent if r["task_id"] == "t-mig-new"]
            self.assertEqual(len(mig_recent), 1)
            self.assertEqual(mig_recent[0]["password"], "MigPassword!123")

            # 3. 统计汇总与文本报表绝不泄露任何密码、2FA 密钥或手机号
            report = collect_ops_stats(
                db_path=db_path,
                audit_log_path=Path(tmp) / "missing_audit.log",
                screenshot_dir=Path(tmp) / "shots",
            )
            report_text = format_ops_report(report)
            report_json = _json.dumps(report, ensure_ascii=False)
            for secret in ("MigPassword!123", "JBSWY3DPEHPK3PXP", "13800138001", "13900139002"):
                self.assertNotIn(secret, report_text)
                self.assertNotIn(secret, report_json)


class TestWebServer(unittest.TestCase):
    def test_index_key_validation_and_whitelist_endpoints(self):
        events = {"gate": threading.Event(), "shot_path": ""}

        with tempfile.TemporaryDirectory() as tmp:
            shot_file = Path(tmp) / "fail.png"
            shot_file.write_bytes(b"\x89PNG\r\n\x1a\n")
            events["shot_path"] = str(shot_file)

            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=2, custom_keys=["GV-WEB-OK"])

            def fake_runner(
                *, email, password, totp_secret, profile_base_dir, proxy, controller, headless=False, interaction_timeout_sec=300.0
            ):
                self.assertTrue(headless)
                controller.set_state("running", "正在核验...")
                events["gate"].wait(timeout=3.0)
                controller.set_state("need_captcha", "请点击人机验证")
                controller.update_frame(b"\xff\xd8\xff\xe0TEST")
                nx, ny = controller.click_queue.get(timeout=3.0)
                controller.set_state("need_phone", "请输入手机号")
                kind_p, phone = controller.input_queue.get(timeout=3.0)
                controller.set_state("need_sms_code", "请输入短信验证码")
                kind_s, code = controller.input_queue.get(timeout=3.0)
                if code == "000000":
                    controller.set_state("failed", "短信验证码校验失败", screenshot_path=events["shot_path"])
                    return GoogleLoginResult(
                        success=False,
                        profile_dir=str(profile_base_dir),
                        message="短信验证码校验失败",
                        screenshot_path=events["shot_path"],
                    )
                msg = f"成功:{nx},{ny},{kind_p},{phone},{kind_s},{code}"
                controller.set_state("success", msg)
                return GoogleLoginResult(
                    success=True,
                    profile_dir=str(profile_base_dir),
                    message=msg,
                )

            manager = LoginTaskManager(key_store=store, profile_base_dir=tmp, task_runner=fake_runner)
            client = TestClient(create_app(manager))

            # 1. 首页只体现用户必要信息（密钥输入、不退款声明、5 分钟时限、成功提示），绝不泄露内部节点/技术/风控细节
            home = client.get("/")
            self.assertEqual(home.status_code, 200)
            self.assertIn("访问密钥", home.text)
            self.assertIn("恕不退款", home.text)
            self.assertIn("Google 账号验证", home.text)
            self.assertIn("2912883162", home.text)
            self.assertIn("开始验证", home.text)
            self.assertIn("留在本页勿关闭", home.text)
            self.assertIn("自行登录", home.text)
            self.assertNotIn('id="password" type="password"', home.text)
            self.assertNotIn('id="access-key" type="password"', home.text)
            for forbidden in (
                "如需排查或售后协助",
                "会话留存目录",
                "高信誉",
                "独立隔离",
                "节点在线",
                "风险降级",
                "过扫码",
                "交互画布",
                "Base32",
                "实时推送",
                "兼容轮询",
                "明文显示",
            ):
                self.assertNotIn(forbidden, home.text)

            # 2. 错误密钥拒绝提交
            bad_key = client.post(
                "/api/tasks",
                json={"access_key": "WRONG-999", "email": "a@gmail.com", "password": "pw"},
            )
            self.assertEqual(bad_key.status_code, 403)
            self.assertIn("访问密钥不存在", bad_key.json()["detail"])

            # 3. 正确密钥创建任务且默认 running 状态下禁止读取画面/提交点击或手机号，也不返回账号/目录路径
            ok_task = client.post(
                "/api/tasks",
                json={"access_key": "GV-WEB-OK", "email": "a@gmail.com", "password": "secret-pw", "totp_secret": "SECRET2FA"},
            )
            self.assertEqual(ok_task.status_code, 200)
            tid = ok_task.json()["task_id"]

            status_resp = client.get(f"/api/tasks/{tid}")
            self.assertEqual(status_resp.status_code, 200)
            self.assertNotIn("secret-pw", status_resp.text)
            self.assertNotIn("SECRET2FA", status_resp.text)
            self.assertNotIn("profile_dir", status_resp.json())
            self.assertNotIn("email", status_resp.json())
            self.assertEqual(client.get(f"/api/tasks/{tid}/frame").status_code, 404)
            self.assertEqual(client.post(f"/api/tasks/{tid}/click", json={"nx": 0.5, "ny": 0.5}).status_code, 409)
            self.assertEqual(client.post(f"/api/tasks/{tid}/phone", json={"phone": "123456"}).status_code, 409)
            self.assertEqual(client.post(f"/api/tasks/{tid}/sms_code", json={"code": "111111"}).status_code, 409)

            # 4. 放行到白名单 1 (need_captcha)：允许拉帧与点击，完成后切到 need_phone 并立刻关闭 /frame
            events["gate"].set()
            for _ in range(40):
                snap_cap = client.get(f"/api/tasks/{tid}").json()
                if snap_cap["state"] == "need_captcha" and snap_cap["has_live_frame"]:
                    break
                time.sleep(0.02)
            self.assertEqual(snap_cap["frame_seq"], 1)
            frame_resp = client.get(f"/api/tasks/{tid}/frame")
            self.assertEqual(frame_resp.status_code, 200)
            self.assertEqual(frame_resp.headers.get("etag"), '"1"')
            # 静止帧复用 ETag 返回 304 零图像字节传输
            self.assertEqual(
                client.get(f"/api/tasks/{tid}/frame", headers={"If-None-Match": '"1"'}).status_code,
                304,
            )
            # 相同字节重复刷帧不递增 frame_seq，新画面才递增
            ctrl = manager.get_controller(tid)
            ctrl.update_frame(b"\xff\xd8\xff\xe0TEST")
            self.assertEqual(client.get(f"/api/tasks/{tid}").json()["frame_seq"], 1)
            ctrl.update_frame(b"\xff\xd8\xff\xe0CHANGED")
            self.assertEqual(client.get(f"/api/tasks/{tid}").json()["frame_seq"], 2)
            self.assertEqual(client.post(f"/api/tasks/{tid}/click", json={"nx": 0.4, "ny": 0.6}).status_code, 200)

            for _ in range(40):
                if client.get(f"/api/tasks/{tid}").json()["state"] == "need_phone":
                    break
                time.sleep(0.02)
            self.assertEqual(client.get(f"/api/tasks/{tid}/frame").status_code, 404)
            self.assertEqual(client.post(f"/api/tasks/{tid}/phone", json={"phone": "+8613800138000"}).status_code, 200)

            # 5. 白名单 3 (need_sms_code)：不开放 /frame，提交错误码进入 failed 并可拉取失败 PNG 截图
            for _ in range(40):
                if client.get(f"/api/tasks/{tid}").json()["state"] == "need_sms_code":
                    break
                time.sleep(0.02)
            self.assertEqual(client.get(f"/api/tasks/{tid}/frame").status_code, 404)
            self.assertEqual(client.post(f"/api/tasks/{tid}/sms_code", json={"code": "000000"}).status_code, 200)

            for _ in range(40):
                if client.get(f"/api/tasks/{tid}").json()["state"] == "failed":
                    break
                time.sleep(0.02)
            shot_resp = client.get(f"/api/tasks/{tid}/screenshot")
            self.assertEqual(shot_resp.status_code, 200)
            self.assertEqual(shot_resp.headers["content-type"], "image/png")

            # 等待后台结算完成后再查审计落盘与跨账号拦截
            manager._executor.shutdown(wait=True)
            info = store.inspect_key("GV-WEB-OK")
            self.assertEqual(info["status"], "retryable")

            # 6. 本地台账库完整留存密钥/账号/密码/2FA/手机号供售后复盘（外部 API/WS 已验证绝不泄露）
            self.assertEqual(len(info["logs"]), 1)
            self.assertEqual(info["logs"][0]["password"], "secret-pw")
            self.assertEqual(info["logs"][0]["totp_secret"], "SECRET2FA")
            self.assertEqual(info["logs"][0]["phones"], ["+8613800138000"])
            email_logs = store.inspect_email("A@gmail.com")
            self.assertEqual(len(email_logs), 1)
            self.assertEqual(email_logs[0]["access_key"], "GV-WEB-OK")
            self.assertEqual(email_logs[0]["password"], "secret-pw")
            self.assertEqual(email_logs[0]["totp_secret"], "SECRET2FA")
            self.assertEqual(email_logs[0]["phones"], ["+8613800138000"])

            # 7. 同密钥第 2 次绑定新账号被拒；绑定原账号仍可再次重试
            mismatch = client.post(
                "/api/tasks",
                json={"access_key": "GV-WEB-OK", "email": "other@gmail.com", "password": "pw"},
            )
            self.assertEqual(mismatch.status_code, 403)

    def test_queue_limit_duplicate_email_rate_limit_and_heartbeat_refund(self):
        gate = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=3, custom_keys=["K-1", "K-2", "K-3", "K-HB"])

            def blocking_runner(
                *, email, password, totp_secret, profile_base_dir, proxy, controller, headless=False, interaction_timeout_sec=300.0
            ):
                self.assertTrue(headless)
                controller.set_state("running", "处理中")
                if not controller.is_cancelled():
                    gate.wait(timeout=3.0)
                if controller.is_cancelled():
                    return GoogleLoginResult(
                        success=False,
                        profile_dir=str(profile_base_dir),
                        message="取消",
                    )
                return GoogleLoginResult(
                    success=True,
                    profile_dir=str(profile_base_dir),
                    message="完成",
                )

            manager = LoginTaskManager(
                key_store=store,
                profile_base_dir=tmp,
                max_concurrent=1,
                max_queued=1,
                heartbeat_timeout_sec=0.08,
                task_runner=blocking_runner,
            )
            client = TestClient(create_app(manager))

            try:
                # 占用 1 并发
                r1 = client.post("/api/tasks", json={"access_key": "K-1", "email": "u1@gmail.com", "password": "p"})
                self.assertEqual(r1.status_code, 200)
                t1 = r1.json()["task_id"]

                # 同邮箱换错密钥/密码不可重复并发提交 -> 409
                dup = client.post("/api/tasks", json={"access_key": "K-2", "email": "U1@gmail.com", "password": "p"})
                self.assertEqual(dup.status_code, 409)
                wrong_pw_dup = client.post("/api/tasks", json={"access_key": "K-1", "email": "U1@gmail.com", "password": "wrong"})
                self.assertEqual(wrong_pw_dup.status_code, 409)

                # 页面刷新/新开标签用同一凭证(密钥+邮箱+密码)重提 -> 直接接管回正在进行的原任务，不重复扣次
                reattach = client.post("/api/tasks", json={"access_key": "K-1", "email": "U1@gmail.com", "password": "p"})
                self.assertEqual(reattach.status_code, 200)
                self.assertEqual(reattach.json()["task_id"], t1)

                # 占用 1 排队位（心跳超时后该排队任务开跑前取消并退还次数）
                r2 = client.post("/api/tasks", json={"access_key": "K-2", "email": "u2@gmail.com", "password": "p"})
                self.assertEqual(r2.status_code, 200)
                t2 = r2.json()["task_id"]
                snap2 = client.get(f"/api/tasks/{t2}").json()
                self.assertEqual(snap2["state"], "queued")
                self.assertIn("开始验证", snap2["message"])
                self.assertNotIn("节点", snap2["message"])

                # 超出 max_concurrent + max_queued -> 429
                r3 = client.post("/api/tasks", json={"access_key": "K-3", "email": "u3@gmail.com", "password": "p"})
                self.assertEqual(r3.status_code, 429)

                # 等待排队中的 t2 心跳超时后，即使 t1 仍在阻塞运行，t2 也会立刻被踢出排队释放槽位给 K-3
                time.sleep(0.15)
                r3_after_prune = client.post(
                    "/api/tasks",
                    json={"access_key": "K-3", "email": "u3@gmail.com", "password": "p"},
                )
                self.assertEqual(r3_after_prune.status_code, 200)

                gate.set()
                for _ in range(50):
                    info_k2 = store.inspect_key("K-2")
                    if info_k2 and info_k2["status"] != "in_progress":
                        break
                    time.sleep(0.02)
                self.assertEqual(client.get(f"/api/tasks/{t2}").json()["state"], "failed")

                # K-2 因排队未开跑即掉线已退回次数，仍可再次以 unused 认领
                attempt_refunded = store.acquire_for_task("K-2", "u2@gmail.com", "t-after-refund")
                self.assertEqual(attempt_refunded, 1)
                store.finish_task("K-2", "t-after-refund", success=True, message="ok")

                # 测试连续输错密钥触发 IP 防爆破 429
                for i in range(12):
                    resp = client.post(
                        "/api/tasks",
                        json={"access_key": f"NOPE-{i}", "email": "x@gmail.com", "password": "p"},
                    )
                    if i >= 10:
                        self.assertEqual(resp.status_code, 429)
                    else:
                        self.assertEqual(resp.status_code, 403)
            finally:
                gate.set()
                manager._executor.shutdown(wait=True)

    def test_get_lan_ipv4_addresses_filters_loopback_and_clash_tun(self):
        fake_addrinfo = [
            (None, None, None, None, ("127.0.0.1", 0)),
            (None, None, None, None, ("198.18.0.1", 0)),
            (None, None, None, None, ("172.24.32.1", 0)),
            (None, None, None, None, ("192.168.0.102", 0)),
        ]
        with patch("google_login.web_server.socket.socket", side_effect=OSError("offline")), patch(
            "google_login.web_server.socket.getaddrinfo", return_value=fake_addrinfo
        ):
            ips = get_lan_ipv4_addresses()

        self.assertEqual(ips, ["192.168.0.102", "172.24.32.1"])
        self.assertNotIn("127.0.0.1", ips)
        self.assertNotIn("198.18.0.1", ips)

    def test_websocket_push_click_ack_backpressure_and_whitelist(self):
        import json
        import struct

        gate_captcha = threading.Event()
        gate_finish = threading.Event()
        observed = {"clicks": []}

        with tempfile.TemporaryDirectory() as tmp:
            shot_file = Path(tmp) / "fail.png"
            shot_file.write_bytes(b"\x89PNG\r\n\x1a\n")

            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=2, custom_keys=["GV-WS-OK"])

            def ws_runner(
                *,
                email,
                password,
                totp_secret,
                profile_base_dir,
                proxy,
                controller,
                headless=False,
                interaction_timeout_sec=300.0,
                max_task_duration_sec=300.0,
            ):
                controller.set_state("running", "正在初始化...")
                gate_captcha.wait(timeout=3.0)
                controller.set_state("need_captcha", "请点击人机验证")
                controller.update_frame(b"\xff\xd8\xff\xe0FRAME_1", fmt="jpeg")
                observed["clicks"].append(controller.click_queue.get(timeout=3.0))
                # 连续刷入多帧，验证在未 ACK 前不会无界堆积，ACK 后合并推最新帧
                controller.update_frame(b"\xff\xd8\xff\xe0FRAME_2", fmt="jpeg")
                controller.update_frame(b"\xff\xd8\xff\xe0FRAME_3", fmt="jpeg")
                gate_finish.wait(timeout=3.0)
                controller.set_state("success", "WS核验通过")
                return GoogleLoginResult(True, "WS核验通过", str(profile_base_dir))

            manager = LoginTaskManager(
                key_store=store,
                profile_base_dir=tmp,
                max_task_duration_sec=30.0,
                task_runner=ws_runner,
            )
            client = TestClient(create_app(manager))

            try:
                # 1. 不存在的任务 WS 应返回 4404 并关闭
                with self.assertRaises(Exception):
                    with client.websocket_connect("/ws/tasks/nonexistent") as bad_ws:
                        bad_ws.receive_text()

                # 2. 创建任务并连接 WebSocket
                resp = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-WS-OK", "email": "wsuser@gmail.com", "password": "ws-secret-password"},
                )
                self.assertEqual(resp.status_code, 200)
                tid = resp.json()["task_id"]

                with client.websocket_connect(f"/ws/tasks/{tid}") as ws:
                    # 初始 state 推送不得泄露密码/邮箱/目录
                    init_msg = json.loads(ws.receive_text())
                    self.assertEqual(init_msg["type"], "state")
                    self.assertNotIn("ws-secret-password", json.dumps(init_msg))
                    self.assertNotIn("wsuser@gmail.com", json.dumps(init_msg))
                    self.assertNotIn("profile_dir", init_msg)

                    # ping/pong 延迟测速
                    ws.send_text(json.dumps({"type": "ping", "ts": 123456}))
                    pong_msg = json.loads(ws.receive_text())
                    self.assertEqual(pong_msg, {"type": "pong", "ts": 123456})

                    # 放行进入 need_captcha，接收第 1 个二进制帧
                    gate_captcha.set()
                    got_frame_1 = None
                    for _ in range(10):
                        raw = ws.receive()
                        if raw.get("type") == "websocket.send" or "bytes" in raw or "text" in raw:
                            if raw.get("bytes"):
                                got_frame_1 = raw["bytes"]
                                break
                    self.assertIsNotNone(got_frame_1)
                    seq1, fmt1 = struct.unpack(">IB", got_frame_1[:5])
                    self.assertEqual(seq1, 1)
                    self.assertEqual(fmt1, 0)
                    self.assertEqual(got_frame_1[5:], b"\xff\xd8\xff\xe0FRAME_1")

                    # 验证 /frame 接口不被 GZip 压缩
                    http_frame = client.get(f"/api/tasks/{tid}/frame", headers={"Accept-Encoding": "gzip"})
                    self.assertEqual(http_frame.status_code, 200)
                    self.assertNotEqual(http_frame.headers.get("content-encoding"), "gzip")

                    # 通过 WebSocket 发送 ACK + 点击，触发第 2/3 帧合并后只推最新帧 FRAME_3
                    ws.send_text(json.dumps({"type": "ack", "seq": seq1}))
                    ws.send_text(json.dumps({"type": "click", "nx": 0.42, "ny": 0.73}))

                    got_latest = None
                    for _ in range(10):
                        raw = ws.receive()
                        if raw.get("bytes"):
                            got_latest = raw["bytes"]
                            break
                    self.assertIsNotNone(got_latest)
                    seq_last, _fmt_last = struct.unpack(">IB", got_latest[:5])
                    self.assertEqual(seq_last, 3)
                    self.assertEqual(got_latest[5:], b"\xff\xd8\xff\xe0FRAME_3")
                    ws.send_text(json.dumps({"type": "ack", "seq": seq_last}))

                    gate_finish.set()
                    final_state = None
                    for _ in range(10):
                        raw = ws.receive()
                        if raw.get("text"):
                            msg = json.loads(raw["text"])
                            if msg.get("state") == "success":
                                final_state = msg
                                break
                    self.assertIsNotNone(final_state)
                    self.assertEqual(final_state["message"], "WS核验通过")

                self.assertEqual(len(observed["clicks"]), 1)
                self.assertAlmostEqual(observed["clicks"][0][0], 0.42, places=2)
                self.assertAlmostEqual(observed["clicks"][0][1], 0.73, places=2)
            finally:
                gate_captcha.set()
                gate_finish.set()
                manager._executor.shutdown(wait=True)

    def test_web_server_enforces_max_task_duration_on_stuck_runner(self):
        release_runner = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=2, custom_keys=["GV-TO-01"])

            def slow_runner(**_kwargs):
                release_runner.wait(timeout=3.0)
                return GoogleLoginResult(True, "太晚了不应该算成功", str(tmp))

            manager = LoginTaskManager(
                key_store=store,
                profile_base_dir=tmp,
                max_task_duration_sec=0.2,
                task_runner=slow_runner,
            )
            client = TestClient(create_app(manager))
            try:
                resp = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-TO-01", "email": "to@gmail.com", "password": "pw"},
                )
                self.assertEqual(resp.status_code, 200)
                tid = resp.json()["task_id"]

                snap = {}
                for _ in range(40):
                    snap = client.get(f"/api/tasks/{tid}").json()
                    if snap.get("state") == "failed":
                        break
                    time.sleep(0.03)
                self.assertEqual(snap.get("state"), "failed")
                self.assertTrue(snap.get("timed_out"))
                self.assertIn("总时限", snap.get("message", ""))

                release_runner.set()
                manager._executor.shutdown(wait=True)

                info = store.inspect_key("GV-TO-01")
                self.assertEqual(info["status"], "retryable")
                self.assertEqual(info["logs"][0]["status"], "failed")
            finally:
                release_runner.set()
                manager._executor.shutdown(wait=True)

    def test_resolve_client_ip_trusts_forwarding_only_from_loopback_proxy(self):
        class _DummyClient:
            def __init__(self, host: str) -> None:
                self.host = host

        class _DummyReq:
            def __init__(self, host: str, headers: dict) -> None:
                self.client = _DummyClient(host)
                self.headers = headers

        # 1. 非本机回环直连不可伪造 X-Real-IP / X-Forwarded-For
        self.assertEqual(
            _resolve_client_ip(_DummyReq("203.0.113.5", {"x-real-ip": "1.2.3.4", "x-forwarded-for": "5.6.7.8"})),
            "203.0.113.5",
        )
        # 2. 本机 frpc/Nginx 回环转发优先采信 X-Real-IP
        self.assertEqual(
            _resolve_client_ip(_DummyReq("127.0.0.1", {"x-real-ip": "114.114.114.114", "x-forwarded-for": "9.9.9.9, 8.8.8.8"})),
            "114.114.114.114",
        )
        # 3. 仅有 X-Forwarded-For 时取最右侧非回环项（防止客户端左端伪造）
        self.assertEqual(
            _resolve_client_ip(_DummyReq("::1", {"x-forwarded-for": "6.6.6.6, 223.5.5.5, 127.0.0.1"})),
            "223.5.5.5",
        )
        # 4. 非法头格式安全回退至 peer IP
        self.assertEqual(
            _resolve_client_ip(_DummyReq("127.0.0.1", {"x-real-ip": "not-an-ip"})),
            "127.0.0.1",
        )

    def test_tunnel_supervisor_lifecycle_and_unconfigured_noop(self):
        import io

        with tempfile.TemporaryDirectory() as tmp:
            exe = Path(tmp) / "frpc.exe"
            cfg = Path(tmp) / "frpc.toml"
            sup_empty = TunnelSupervisor(exe_path=exe, config_path=cfg)
            self.assertFalse(sup_empty.is_configured())
            self.assertFalse(sup_empty.start())

            exe.write_text("dummy", encoding="utf-8")
            cfg.write_text("serverAddr = '127.0.0.1'", encoding="utf-8")

            spawned = []

            class _FakeProc:
                def __init__(self) -> None:
                    self.stdout = io.StringIO("2026-12-01 [I] [proxy] start proxy success\n")
                    self.terminated = False
                    self._rc = None

                def poll(self):
                    return self._rc

                def wait(self, timeout=None):
                    if self.terminated:
                        self._rc = 0
                        return 0
                    time.sleep(0.05)
                    self._rc = 0
                    return 0

                def terminate(self):
                    self.terminated = True
                    self._rc = 0

                def kill(self):
                    self.terminated = True
                    self._rc = -9

            def fake_popen(cmd, **_kwargs):
                p = _FakeProc()
                spawned.append((cmd, p))
                return p

            sup = TunnelSupervisor(
                exe_path=exe,
                config_path=cfg,
                public_url="https://ai.easyeverything.cn",
                restart_delay_sec=0.2,
                popen_fn=fake_popen,
            )
            self.assertTrue(sup.start())
            for _ in range(40):
                if len(spawned) >= 1 and sup._connected:
                    break
                time.sleep(0.02)
            self.assertGreaterEqual(len(spawned), 1)
            self.assertEqual(spawned[0][0], [str(exe), "-c", str(cfg)])
            sup.stop()
            self.assertIsNone(sup._proc)

    def test_security_hardening_frontend_zoom_and_hd_frame_defaults(self):
        from contextlib import ExitStack
        import json

        from google_login.login import (
            CAPTCHA_FRAME_JPEG_QUALITY,
            CAPTCHA_SCREENCAST_MAX_HEIGHT,
            CAPTCHA_SCREENCAST_MAX_WIDTH,
            CAPTCHA_SCREENCAST_QUALITY,
        )
        from google_login.web_server import WS_MAX_CONNS_PER_IP, WS_MAX_MSG_BYTES

        # 1. 验证人机交互画质恢复为清晰档
        self.assertEqual(CAPTCHA_FRAME_JPEG_QUALITY, 82)
        self.assertEqual(CAPTCHA_SCREENCAST_QUALITY, 82)
        self.assertEqual(CAPTCHA_SCREENCAST_MAX_WIDTH, 1280)
        self.assertEqual(CAPTCHA_SCREENCAST_MAX_HEIGHT, 820)

        gate = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=2, custom_keys=["GV-SEC-01"])

            def hold_runner(
                *, email, password, totp_secret, profile_base_dir, proxy, controller, headless=False, interaction_timeout_sec=300.0
            ):
                controller.set_state("running", "正在验证")
                gate.wait(timeout=4.0)
                controller.set_state("success", "验证完成")
                return GoogleLoginResult(True, "验证完成", str(profile_base_dir))

            manager = LoginTaskManager(key_store=store, profile_base_dir=tmp, task_runner=hold_runner)
            client = TestClient(create_app(manager))
            try:
                # 2. 关闭 Swagger / ReDoc / OpenAPI 文档暴露
                self.assertEqual(client.get("/docs").status_code, 404)
                self.assertEqual(client.get("/redoc").status_code, 404)
                self.assertEqual(client.get("/openapi.json").status_code, 404)

                # 3. 首页允许页面缩放且包含验证码放大控制与禁止用词检查
                home = client.get("/")
                self.assertEqual(home.status_code, 200)
                self.assertIn("user-scalable=yes", home.text)
                self.assertIn('data-zoom="1.6"', home.text)
                self.assertIn('data-zoom="2.2"', home.text)
                self.assertIn("双指放大/缩小网页", home.text)
                for forbidden in (
                    "隔离",
                    "节点",
                    "画布",
                    "解除当前环境",
                    "系统时间",
                    "核验通道",
                ):
                    self.assertNotIn(forbidden, home.text)

                # 4. 单 IP WebSocket 并发限制（超过上限返回 4429 关闭）与超长消息安全丢弃
                created = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-SEC-01", "email": "sec@gmail.com", "password": "pw"},
                )
                self.assertEqual(created.status_code, 200)
                tid = created.json()["task_id"]

                with ExitStack() as stack:
                    conns = []
                    for _ in range(WS_MAX_CONNS_PER_IP):
                        ws_conn = stack.enter_context(client.websocket_connect(f"/ws/tasks/{tid}"))
                        _ = ws_conn.receive_text()
                        conns.append(ws_conn)

                    # 发送超长消息后仍正常响应 ping（不被异常断开）
                    conns[0].send_text("x" * (WS_MAX_MSG_BYTES + 128))
                    conns[0].send_text(json.dumps({"type": "ping", "ts": 7788}))
                    self.assertEqual(json.loads(conns[0].receive_text()), {"type": "pong", "ts": 7788})

                    # 超过 WS_MAX_CONNS_PER_IP 的连接应被拒绝（4429）
                    with self.assertRaises(Exception) as ctx:
                        with client.websocket_connect(f"/ws/tasks/{tid}") as extra_ws:
                            extra_ws.receive_text()
                    self.assertEqual(getattr(ctx.exception, "code", None), 4429)
            finally:
                gate.set()
                manager._executor.shutdown(wait=True)

    def test_ops_stats_collects_ledger_funnel_failures_and_filters_testclient(self):
        from datetime import datetime
        from google_login.key_store import TZ_CN
        from google_login.ops_stats import collect_ops_stats, format_ops_report

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            db_path = tmp_dir / "missing_audit.db"
            audit_log = tmp_dir / "audit.log"
            shot_dir = tmp_dir / "shots"
            shot_dir.mkdir(parents=True, exist_ok=True)

            # 1. 数据库尚不存在时应安全返回零值报表且不自动创建空库
            empty_report = collect_ops_stats(
                db_path=db_path,
                audit_log_path=audit_log,
                screenshot_dir=shot_dir,
            )
            self.assertFalse(empty_report["db_exists"])
            self.assertFalse(db_path.exists())
            self.assertIn("尚未检测到审计数据库", format_ops_report(empty_report))

            # 2. 构造真实台账数据（成功、人机后成功、密码错失败带截图、主动取消）与审计拒码日志
            store = KeyStore(db_path)
            store.create_keys(count=0, max_attempts=3, custom_keys=["GV-STAT-1", "GV-STAT-2", "GV-STAT-3"])

            store.acquire_for_task("GV-STAT-1", "ok1@gmail.com", "t-ok-1", client_ip="114.114.114.114")
            store.append_event("t-ok-1", "need_captcha", "请点击验证")
            store.finish_task("GV-STAT-1", "t-ok-1", success=True, message="验证通过")

            shot_file = shot_dir / "fail_pw.png"
            shot_file.write_bytes(b"\x89PNG\r\n\x1a\n" + b"0" * 64)
            store.acquire_for_task("GV-STAT-2", "bad@gmail.com", "t-fail-1", client_ip="223.5.5.5")
            store.append_event("t-fail-1", "need_phone", "请输入手机号")
            store.finish_task(
                "GV-STAT-2",
                "t-fail-1",
                success=False,
                message="账号密码错误，请核对后重试",
                screenshot_path=str(shot_file),
            )

            store.acquire_for_task("GV-STAT-3", "can@gmail.com", "t-cancel-1", client_ip="223.5.5.5")
            store.finish_task(
                "GV-STAT-3",
                "t-cancel-1",
                success=False,
                message="排队期间已取消，未消耗本次次数",
                error_tag="cancelled",
                refund_attempt=True,
            )

            today_str = datetime.now(tz=TZ_CN).date().isoformat()
            audit_log.write_text(
                "\n".join(
                    [
                        f"{today_str} 10:00:01,000 | WARNING | [Audit/拒绝] 无效密钥尝试 | ip=testclient | email=unit@gmail.com",
                        f"{today_str} 10:00:02,000 | WARNING | [Audit/拒绝] 无效密钥尝试 | ip=1.2.3.4 | email=bad@gmail.com",
                        f"{today_str} 10:00:03,000 | WARNING | [Audit/拒绝] 跨账号使用密钥 | key=GV-STAT-1 | 已绑=a | 尝试=b | ip=1.2.3.4",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            report = collect_ops_stats(
                db_path=db_path,
                audit_log_path=audit_log,
                screenshot_dir=shot_dir,
                days=7,
                recent_limit=5,
            )
            self.assertTrue(report["db_exists"])
            self.assertEqual(report["keys"]["total"], 3)
            self.assertEqual(report["keys"]["usable"], 2)  # GV-STAT-2 (retryable) + GV-STAT-3 (unused after refund)
            self.assertEqual(report["tasks"]["all"]["total"], 3)
            self.assertEqual(report["tasks"]["all"]["success"], 1)
            self.assertEqual(report["tasks"]["all"]["failed"], 1)
            self.assertEqual(report["tasks"]["all"]["cancelled"], 1)
            self.assertEqual(report["tasks"]["all"]["success_rate_pct"], 50.0)
            self.assertEqual(report["funnel"]["reached_captcha"], 1)
            self.assertEqual(report["funnel"]["captcha_success"], 1)
            self.assertEqual(report["funnel"]["reached_phone"], 1)
            self.assertEqual(report["funnel"]["phone_success"], 0)
            self.assertEqual(report["security"]["today_invalid_key_hits"], 1)  # 已排除 ip=testclient
            self.assertEqual(report["security"]["today_cross_account_hits"], 1)
            self.assertEqual(report["storage"]["screenshot_count"], 1)

            text = format_ops_report(report)
            self.assertIn("Google 账号验证运营统计总览", text)
            self.assertIn("账号密码错误", text)
            self.assertIn("1.2.3.4(1次)", text)


class TestProductionRegressions(unittest.TestCase):
    def _auth_cookies(self):
        return [
            {"name": "SID", "value": "sid"},
            {"name": "SAPISID", "value": "sapisid"},
            {"name": "__Secure-1PSID", "value": "1psid"},
        ]

    def _fake_chrome_cm(self, ctx, page):
        @contextmanager
        def _cm(_profile_dir, _proxy, *, headless=True, **_kwargs):
            yield ctx, page
        return _cm

    def test_passkey_speedbump_clicks_dismiss_not_continue_zh_and_en(self):
        for dismiss_label, continue_label, body in (
            ("以后再说", "继续", "更快登录 创建通行密钥"),
            ("Not now", "Continue", "Sign in faster with passkeys"),
        ):
            ctx = _FakeContext()
            clicked_targets = []

            def make_handler(d_lbl, c_lbl, b_txt):
                def handler(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = "https://accounts.google.com/v3/signin/identifier"
                        p.visible_selectors = {"input#identifierId", "#identifierNext button"}
                    elif event == "click" and "#identifierNext" in target:
                        p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                        p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
                    elif event == "click" and "#passwordNext" in target:
                        ctx.cookie_list = self._auth_cookies()
                        p.url = "https://accounts.google.com/v3/signin/speedbump/passkeyenrollment?flowName=GlifWebSignIn"
                        p.visible_selectors = set()
                        p.visible_buttons = {d_lbl: True, c_lbl: True}
                        p.body_text = b_txt
                    elif event == "click":
                        clicked_targets.append(target)
                        if d_lbl.lower() in target.lower():
                            p.url = GOOGLE_VERIFY_URL
                            p.visible_buttons = {}
                            p.body_text = "youmeiyou09@gmail.com"
                return handler

            page = _FakePage(ctx, step_handler=make_handler(dismiss_label, continue_label, body))
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", return_value=None):
                res = login_google_account("youmeiyou09@gmail.com", "pw", profile_base_dir=tmp)

            self.assertTrue(res.success)
            self.assertTrue(any(dismiss_label.lower() in t.lower() for t in clicked_targets))
            self.assertFalse(any(continue_label.lower() in t.lower() for t in clicked_targets))

    def test_gds_recoveryoptions_and_homeaddress_after_sms_dismissed_without_reentering_email(self):
        for gds_url, dismiss_btn, extra_selectors in (
            (
                "https://gds.google.com/web/recoveryoptions?cardIndex=0",
                "取消",
                {'input[type="email"]', 'input[type="tel"]'},
            ),
            (
                "https://gds.google.com/web/homeaddress?cardIndex=0",
                "跳过",
                {'input[type="text"]'},
            ),
            (
                "https://gds.google.com/web/recoveryoptions?hl=en",
                "Cancel",
                {'input[type="email"]'},
            ),
        ):
            ctx = _FakeContext()

            def make_handler(u, btn_lbl, extras):
                def handler(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                        p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
                    elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                        p.url = u
                        p.visible_selectors = set(extras)
                        p.visible_buttons = {btn_lbl: True, "保存": True}
                        p.body_text = "确保您始终都能登录"
                    elif event == "click" and btn_lbl.lower() in target.lower():
                        ctx.cookie_list = self._auth_cookies()
                        p.url = GOOGLE_VERIFY_URL
                        p.visible_selectors = set()
                        p.visible_buttons = {}
                        p.body_text = "hershkowitzaben@gmail.com"
                return handler

            page = _FakePage(ctx, step_handler=make_handler(gds_url, dismiss_btn, extra_selectors))
            ctrl = LoginInteractionController("hershkowitzaben@gmail.com")

            def user_sim():
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    if ctrl.snapshot()["state"] == "need_sms_code":
                        ctrl.push_input("need_sms_code", "sms_code", "123456")
                        return
                    time.sleep(0.01)

            t = threading.Thread(target=user_sim, daemon=True)
            t.start()
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
                res = login_google_account(
                    "hershkowitzaben@gmail.com",
                    "pw",
                    profile_base_dir=tmp,
                    controller=ctrl,
                )
            t.join(timeout=2.0)

            self.assertTrue(res.success)
            self.assertNotIn('input[type="email"]', page._input_values)

    def test_intro_after_sms_clicks_signin_instead_of_email_timeout(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
            elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                p.url = "https://myaccount.google.com/intro/personal-info"
                p.visible_selectors = {'a[href*="accounts.google.com/ServiceLogin"]'}
                p.body_text = "登录"
            elif event == "click" and "ServiceLogin" in target:
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                p.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
            elif event == "click" and "#passwordNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "one7ec@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("one7ec@gmail.com")

        def user_sim():
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if ctrl.snapshot()["state"] == "need_sms_code":
                    ctrl.push_input("need_sms_code", "sms_code", "654321")
                    return
                time.sleep(0.01)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
            res = login_google_account("one7ec@gmail.com", "pw", profile_base_dir=tmp, controller=ctrl)
        t.join(timeout=2.0)

        self.assertTrue(res.success)

    def test_account_recovery_phone_confirm_ignores_static_title_and_surfaces_tail(self):
        for title_text, body_hint in (
            ("账号恢复 为了保护您的账号安全，Google 希望确认是您本人在尝试登录", "手机号码：••• •••• ••70。"),
            ("Account recovery To help keep your account safe", "Confirm the phone number ••• •••• ••70"),
        ):
            ctx = _FakeContext()

            def make_handler(t_txt, b_txt):
                def handler(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                        p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button", '[role="alert"]'}
                        p._texts['[role="alert"]'] = t_txt
                        p.body_text = f"{t_txt} {b_txt}"
                    elif event == "click" and "#idvanyphonecollectNext" in target:
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                        p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
                        p._texts.clear()
                        p.body_text = "验证码已发送"
                    elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                        ctx.cookie_list = self._auth_cookies()
                        p.url = GOOGLE_VERIFY_URL
                        p.visible_selectors = set()
                        p.body_text = "y51145080@gmail.com"
                return handler

            page = _FakePage(ctx, step_handler=make_handler(title_text, body_hint))
            ctrl = LoginInteractionController("y51145080@gmail.com")
            seen_phone_msg = []

            def user_sim():
                sent_p = False
                sent_s = False
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline and not sent_s:
                    snap = ctrl.snapshot()
                    if snap["state"] == "need_phone" and not sent_p:
                        seen_phone_msg.append(snap["message"])
                        sent_p = ctrl.push_input("need_phone", "phone", "13176734670")
                    elif snap["state"] == "need_sms_code" and not sent_s:
                        sent_s = ctrl.push_input("need_sms_code", "sms_code", "112233")
                    time.sleep(0.01)

            t = threading.Thread(target=user_sim, daemon=True)
            t.start()
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
                res = login_google_account("y51145080@gmail.com", "pw", profile_base_dir=tmp, controller=ctrl)
            t.join(timeout=2.0)

            self.assertTrue(res.success)
            self.assertTrue(seen_phone_msg and "70" in seen_phone_msg[0])

    def test_preregistered_phone_sms_choice_button_auto_clicks_text_zh_and_en(self):
        for btn_label, body_txt in (
            ("短信", "Google 会将验证码发送到 ••• •••• ••70。"),
            ("Text", "Google will send a verification code to ••• •••• ••70"),
        ):
            ctx = _FakeContext()

            def make_handler(lbl, b_txt):
                def handler(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                        p.visible_selectors = set()
                        p.visible_buttons = {lbl: True, "致电": True}
                        p.body_text = b_txt
                    elif event == "click" and lbl.lower() in target.lower():
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap/verify"
                        p.visible_buttons = {}
                        p.visible_selectors = {"input#idvPin", "#idvPreregisteredPhoneNext button"}
                        p.body_text = b_txt
                    elif event == "click" and "#idvPreregisteredPhoneNext" in target:
                        ctx.cookie_list = self._auth_cookies()
                        p.url = GOOGLE_VERIFY_URL
                        p.visible_selectors = set()
                        p.body_text = "y51145080@gmail.com"
                return handler

            page = _FakePage(ctx, step_handler=make_handler(btn_label, body_txt))
            ctrl = LoginInteractionController("y51145080@gmail.com")
            sms_msgs = []

            def user_sim():
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    snap = ctrl.snapshot()
                    if snap["state"] == "need_sms_code":
                        sms_msgs.append(snap["message"])
                        ctrl.push_input("need_sms_code", "sms_code", "667788")
                        return
                    time.sleep(0.01)

            t = threading.Thread(target=user_sim, daemon=True)
            t.start()
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
                res = login_google_account("y51145080@gmail.com", "pw", profile_base_dir=tmp, controller=ctrl)
            t.join(timeout=2.0)

            self.assertTrue(res.success)
            self.assertTrue(sms_msgs and "70" in sms_msgs[0])

    def test_totp_pin_never_misclassified_as_sms_input_even_with_transient_url(self):
        ctx = _FakeContext()
        page = _FakePage(ctx)
        page.url = "https://accounts.google.com/v3/signin/challenge/pwd"
        page.body_text = "从 Google 身份验证器应用获取验证码 输入验证码"
        page.visible_selectors = {'input[type="tel"]'}
        page._attributes['input[type="tel"]'] = [{"id": "totpPin", "name": "totpPin", "type": "tel"}]

        self.assertIsNone(_detect_sms_code_input(page))
        self.assertIsNone(_detect_blocker(page))
        self.assertEqual(_classify_page(page)[0], "other_challenge")

    def test_qr_verify_fails_fast_for_after_sales_zh_and_en(self):
        for body_txt in (
            "使用您的手机扫描二维码 g.co/verify/DUy75Ftf",
            "Scan the QR code with your phone g.co/verify/AbCd123",
        ):
            ctx = _FakeContext()

            def make_handler(b_txt):
                def handler(p: _FakePage, event: str, _target: str):
                    if event == "goto":
                        p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                        p.body_text = b_txt
                return handler

            page = _FakePage(ctx, step_handler=make_handler(body_txt))
            ctrl = LoginInteractionController("yangqiaini98@gmail.com")
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
            ), patch("google_login.login._human_pause", return_value=None), patch(
                "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
            ):
                res = login_google_account("yangqiaini98@gmail.com", "pw", profile_base_dir=tmp, controller=ctrl)
                self.assertFalse(res.success)
                self.assertEqual(res.error_tag, "qr_verify")
                self.assertIn("扫码", res.message)
                self.assertTrue(Path(res.screenshot_path).is_file())

    def test_device_security_code_guides_user_and_allows_retry(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/ootp"
                p.visible_selectors = {'input[type="tel"]', "#idvanyphoneverifyNext button"}
                p.body_text = "打开您的 Xiaomi 15 Pro\n打开设置应用\n点按安全性与登录\n输入安全码"
            elif event == "click" and "#idvanyphoneverifyNext" in target:
                entered = p._input_values.get('input[type="tel"]', "")
                if entered == "220383":
                    p.visible_selectors = {'input[type="tel"]', "#idvanyphoneverifyNext button", ".Ekjuhf"}
                    p._texts[".Ekjuhf"] = "位数不正确，请重试。"
                else:
                    ctx.cookie_list = self._auth_cookies()
                    p.url = GOOGLE_VERIFY_URL
                    p.visible_selectors = set()
                    p._texts.clear()
                    p.body_text = "linsichengzzz1@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        ctrl = LoginInteractionController("linsichengzzz1@gmail.com")
        prompts = []

        def user_sim():
            sent_bad = False
            sent_good = False
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline and not sent_good:
                snap = ctrl.snapshot()
                if snap["state"] == "need_sms_code":
                    msg = snap["message"]
                    if not prompts or prompts[-1] != msg:
                        prompts.append(msg)
                    if not sent_bad:
                        sent_bad = ctrl.push_input("need_sms_code", "sms_code", "220383")
                    elif not sent_good and "位数不正确" in msg:
                        sent_good = ctrl.push_input("need_sms_code", "sms_code", "1234 5678 90")
                time.sleep(0.01)

        t = threading.Thread(target=user_sim, daemon=True)
        t.start()
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", side_effect=lambda *a, **k: time.sleep(0.005)):
            res = login_google_account("linsichengzzz1@gmail.com", "pw", profile_base_dir=tmp, controller=ctrl)
        t.join(timeout=2.0)

        self.assertTrue(res.success)
        self.assertTrue(prompts and "安全码" in prompts[0] and "Xiaomi 15 Pro" in prompts[0])
        self.assertNotIn("短信已发送", prompts[0])
        self.assertEqual(page._input_values.get('input[type="tel"]'), "1234567890")

    def test_timeout_delivers_screenshot_over_websocket(self):
        import json

        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, _target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/iap"
                p.visible_selectors = {"input#phoneNumberId", "#idvanyphonecollectNext button"}

        page = _FakePage(ctx, step_handler=handler)

        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=2, custom_keys=["GV-TO-WS"])

            def real_timeout_runner(**kwargs):
                with patch("google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)), patch(
                    "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
                ):
                    return login_google_account(**kwargs, _hard_kill_grace_sec=0.5)

            manager = LoginTaskManager(
                key_store=store,
                profile_base_dir=tmp,
                max_task_duration_sec=0.25,
                task_runner=real_timeout_runner,
            )
            client = TestClient(create_app(manager))
            try:
                resp = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-TO-WS", "email": "ws_to@gmail.com", "password": "pw"},
                )
                self.assertEqual(resp.status_code, 200)
                tid = resp.json()["task_id"]

                final_state = None
                with client.websocket_connect(f"/ws/tasks/{tid}") as ws:
                    for _ in range(25):
                        raw = ws.receive()
                        if raw.get("type") == "websocket.close":
                            break
                        if raw.get("text"):
                            msg = json.loads(raw["text"])
                            if msg.get("state") == "failed":
                                final_state = msg
                                break

                self.assertIsNotNone(final_state)
                self.assertTrue(final_state.get("timed_out"))
                self.assertTrue(final_state.get("has_screenshot"))
                shot_resp = client.get(f"/api/tasks/{tid}/screenshot")
                self.assertEqual(shot_resp.status_code, 200)
                self.assertEqual(shot_resp.headers["content-type"], "image/png")
            finally:
                manager._executor.shutdown(wait=True)

    def test_tiered_heartbeat_extends_only_for_external_input_states(self):
        ctrl = LoginInteractionController("hb@gmail.com", heartbeat_timeout_sec=45.0)
        self.assertEqual(ctrl.heartbeat_timeout_sec, 45.0)
        self.assertEqual(ctrl.external_heartbeat_timeout_sec, 120.0)
        with ctrl._lock:
            ctrl.last_poll_mono = time.monotonic() - 60.0
        # 排队阶段超过 45s 应判定超时回收
        self.assertTrue(ctrl.is_heartbeat_stale())

        ctrl.state = "need_sms_code"
        # 等待手机短信/安全码阶段 60s < 120s 不应误杀
        self.assertFalse(ctrl.is_heartbeat_stale())
        with ctrl._lock:
            ctrl.last_poll_mono = time.monotonic() - 125.0
        self.assertTrue(ctrl.is_heartbeat_stale())

    def test_account_disabled_waits_for_body_render_before_screenshot(self):
        ctx = _FakeContext()
        renders = {"polls": 0}

        class _DelayedDisabledPage(_FakePage):
            def goto(self, url: str, wait_until: str = "domcontentloaded", timeout: int = 60000) -> None:
                self.url = "https://accounts.google.com/v3/signin/disabled/explanation"

            def inner_text(self, selector: str, timeout: int = 0) -> str:
                if selector == "body":
                    renders["polls"] += 1
                    if renders["polls"] >= 3:
                        self.body_text = "您的账号已被停用"
                return self.body_text

        page = _DelayedDisabledPage(ctx)
        page.url = "https://accounts.google.com/v3/signin/disabled/explanation"
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login._open_safe_chrome", side_effect=self._fake_chrome_cm(ctx, page)
        ), patch("google_login.login._human_pause", return_value=None), patch(
            "google_login.login.SCREENSHOT_DIR", Path(tmp) / "shots"
        ):
            res = login_google_account("lowgeorge802@gmail.com", "pw", profile_base_dir=tmp)

            self.assertFalse(res.success)
            self.assertEqual(res.error_tag, "account_disabled")
            self.assertEqual(page.body_text, "您的账号已被停用")
            self.assertTrue(Path(res.screenshot_path).is_file())


class TestProxyManager(unittest.TestCase):
    def test_load_and_select_profile_proxies_filters_info_and_dedups(self):
        import yaml
        from google_login.proxy_manager import load_profile_proxies, select_profile_proxies

        sample = {
            "proxies": [
                {"name": "剩余流量：202.79 GB", "type": "trojan", "server": "1.1.1.1", "port": 443},
                {"name": "套餐到期：长期有效", "type": "trojan", "server": "1.1.1.1", "port": 443},
                {"name": "🇭🇰【亚洲】香港03丨专线【3x】", "type": "trojan", "server": "hk3.example", "port": 55035},
                {"name": "🇭🇰【亚洲】香港04丨专线【3x】", "type": "trojan", "server": "hk4.example", "port": 55035},
                {"name": "🇹🇼【亚洲】台湾03丨专线【3x】", "type": "trojan", "server": "tw3.example", "port": 54212},
            ]
        }
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sub.yml"
            p.write_text(yaml.safe_dump(sample, allow_unicode=True), encoding="utf-8")

            loaded = load_profile_proxies(p)
            self.assertEqual(len(loaded), 3)
            self.assertFalse(any("剩余流量" in x["name"] or "套餐到期" in x["name"] for x in loaded))

            # 主用关键词 + 备用重复命中自动去重，保持首选顺序
            picked = select_profile_proxies(loaded, "香港04", ["香港04", "香港03", "不存在节点"])
            self.assertEqual(
                [x["name"] for x in picked],
                ["🇭🇰【亚洲】香港04丨专线【3x】", "🇭🇰【亚洲】香港03丨专线【3x】"],
            )

            # 无任何匹配时 Fail-Closed 抛出 ValueError
            with self.assertRaises(ValueError):
                select_profile_proxies(loaded, "不存在节点", [])

    def test_build_runtime_clash_config_isolates_loopback_dns_and_fallback(self):
        from google_login.proxy_manager import build_runtime_clash_config

        multi_cfg = build_runtime_clash_config(
            [
                {"name": "HK04", "type": "trojan", "server": "s1", "port": 443},
                {"name": "HK03", "type": "trojan", "server": "s2", "port": 443},
            ],
            listen_port=17890,
            interface_name="以太网",
        )
        self.assertEqual(multi_cfg["mixed-port"], 17890)
        self.assertEqual(multi_cfg["bind-address"], "127.0.0.1")
        self.assertIs(multi_cfg["allow-lan"], False)
        self.assertEqual(multi_cfg["interface-name"], "以太网")
        self.assertNotIn("external-controller", multi_cfg)
        self.assertTrue(multi_cfg["dns"]["enable"])
        self.assertNotIn("enhanced-mode", multi_cfg["dns"])
        self.assertEqual(multi_cfg["proxy-groups"][0]["type"], "fallback")
        self.assertEqual(multi_cfg["proxy-groups"][0]["interval"], 30)
        self.assertIs(multi_cfg["proxy-groups"][0]["lazy"], False)
        self.assertEqual(multi_cfg["proxy-groups"][0]["proxies"], ["HK04", "HK03"])

        single_cfg = build_runtime_clash_config(
            [{"name": "HK04", "type": "trojan", "server": "s1", "port": 443}],
            listen_port=17890,
        )
        self.assertEqual(single_cfg["proxy-groups"][0]["type"], "select")
        self.assertNotIn("interface-name", single_cfg)

    def test_virtual_nic_filter_and_supervisor_lifecycle(self):
        import socket
        import sys
        import types
        import yaml
        from google_login.proxy_manager import (
            DedicatedProxySupervisor,
            _is_virtual_nic,
            detect_physical_interface,
        )

        self.assertTrue(_is_virtual_nic("Clash", "Clash Tunnel"))
        self.assertTrue(_is_virtual_nic("vEthernet (WSL)", "Hyper-V Virtual Ethernet Adapter"))
        self.assertTrue(_is_virtual_nic("Loopback Pseudo-Interface 1", ""))
        self.assertFalse(_is_virtual_nic("以太网", "Intel(R) Ethernet Controller"))
        if sys.platform == "win32":
            self.assertNotIn("\ufffd", detect_physical_interface())

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            clash_exe = tmp_dir / "clash-win64.exe"
            clash_exe.write_text("dummy", encoding="utf-8")
            mmdb = tmp_dir / "Country.mmdb"
            mmdb.write_bytes(b"MMDB")
            profile = tmp_dir / "profile.yml"
            profile.write_text(
                yaml.safe_dump(
                    {
                        "proxies": [
                            {"name": "🇭🇰 香港04", "type": "trojan", "server": "a.com", "port": 443},
                            {"name": "🇭🇰 香港03", "type": "trojan", "server": "b.com", "port": 443},
                        ]
                    },
                    allow_unicode=True,
                ),
                encoding="utf-8",
            )
            work_dir = tmp_dir / "proxy_work"

            run_calls = []
            spawned = []

            def fake_run(cmd, **_kwargs):
                run_calls.append(cmd)
                return types.SimpleNamespace(returncode=0, stdout="ok", stderr="")

            class _FakeProc:
                def __init__(self):
                    self.rc = None

                def poll(self):
                    return self.rc

                def wait(self, timeout=None):
                    if self.rc is None:
                        time.sleep(0.05)
                        self.rc = 0
                    return self.rc

                def terminate(self):
                    self.rc = 0

                def kill(self):
                    self.rc = -9

            def fake_popen(cmd, **_kwargs):
                p = _FakeProc()
                spawned.append(cmd)
                return p

            # 占用一个本地端口触发就绪检测通过（无需真启动 clash）
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port = srv.getsockname()[1]
            try:
                sup = DedicatedProxySupervisor(
                    clash_exe=clash_exe,
                    profile_path=profile,
                    primary_node="香港04",
                    fallback_nodes=["香港03"],
                    listen_port=port,
                    interface_name="auto",
                    work_dir=work_dir,
                    mmdb_source=mmdb,
                    restart_delay_sec=0.2,
                    popen_fn=fake_popen,
                    run_fn=fake_run,
                    interface_detector=lambda: "以太网",
                )
                self.assertTrue(sup.start(wait_ready_sec=2.0))
                self.assertEqual(sup.proxy_url, f"http://127.0.0.1:{port}")
                self.assertEqual(sup.selected_node_names, ["🇭🇰 香港04", "🇭🇰 香港03"])
                self.assertEqual(sup.resolved_interface, "以太网")
                self.assertTrue((work_dir / "Country.mmdb").is_file())
                self.assertTrue((work_dir / "runtime_config.yaml").is_file())
                self.assertEqual(len(run_calls), 1)
                self.assertIn("-t", run_calls[0])
                self.assertGreaterEqual(len(spawned), 1)
                sup.stop()
                self.assertIsNone(sup._proc)
            finally:
                srv.close()

    def test_proxy_health_check_caching_cooldown_and_recovery(self):
        from google_login.proxy_manager import make_cached_proxy_checker

        outcomes = [
            (True, 180, ""),
            (False, -1, "WinError 10054"),
            (True, 220, ""),
        ]
        probe_calls = {"cnt": 0}

        def fake_probe(_proxy_url, *, timeout_sec=3.0):
            idx = min(probe_calls["cnt"], len(outcomes) - 1)
            probe_calls["cnt"] += 1
            return outcomes[idx]

        with patch("google_login.proxy_manager.probe_proxy_connectivity", side_effect=fake_probe):
            checker = make_cached_proxy_checker(
                "http://127.0.0.1:17890",
                timeout_sec=1.0,
                healthy_ttl_sec=0.06,
                unhealthy_ttl_sec=0.08,
            )
            # 1. 首次健康探测 + 短缓存命中（不重复触发探测）
            self.assertEqual(checker(), (True, ""))
            self.assertEqual(checker(), (True, ""))
            self.assertEqual(probe_calls["cnt"], 1)

            # 2. 健康缓存过期后探测到断网 -> 冷却期内直接拒绝且不高频撞击代理
            time.sleep(0.08)
            ok2, err2 = checker()
            self.assertFalse(ok2)
            self.assertIn("10054", err2)
            self.assertEqual(checker()[0], False)
            self.assertEqual(probe_calls["cnt"], 2)

            # 3. 冷却期过后自动复查并恢复可用
            time.sleep(0.10)
            self.assertEqual(checker(), (True, ""))
            self.assertEqual(probe_calls["cnt"], 3)

    def test_submit_blocked_with_support_contact_when_proxy_unavailable(self):
        health_state = {"ok": False, "err": "ERR_CONNECTION_RESET"}

        with tempfile.TemporaryDirectory() as tmp:
            store = KeyStore(Path(tmp) / "audit.db")
            store.create_keys(count=0, max_attempts=3, custom_keys=["GV-HEALTH-1"])

            def dummy_runner(
                *, email, password, totp_secret, profile_base_dir, proxy, controller, headless=False, interaction_timeout_sec=300.0
            ):
                controller.set_state("success", "ok")
                return GoogleLoginResult(True, "ok", str(profile_base_dir))

            manager = LoginTaskManager(
                key_store=store,
                profile_base_dir=tmp,
                proxy="http://127.0.0.1:17890",
                task_runner=dummy_runner,
                proxy_health_checker=lambda: (health_state["ok"], health_state["err"]),
            )
            client = TestClient(create_app(manager))
            try:
                # 1. 通道不可用时提交直接返回 503 并提示联系客服，且完全不消耗密钥次数/不绑号
                resp_down = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-HEALTH-1", "email": "user@gmail.com", "password": "pw"},
                )
                self.assertEqual(resp_down.status_code, 503)
                detail = resp_down.json()["detail"]
                self.assertIn("联系客服", detail)
                self.assertIn("2912883162", detail)
                self.assertIn("不扣次数", detail)

                info_after_reject = store.inspect_key("GV-HEALTH-1")
                self.assertEqual(info_after_reject["status"], "unused")
                self.assertEqual(info_after_reject["used_attempts"], 0)
                self.assertEqual(info_after_reject["bound_email"], "")

                # 2. 通道恢复后同一密钥正常受理并执行
                health_state["ok"] = True
                health_state["err"] = ""
                resp_up = client.post(
                    "/api/tasks",
                    json={"access_key": "GV-HEALTH-1", "email": "user@gmail.com", "password": "pw"},
                )
                self.assertEqual(resp_up.status_code, 200)
                self.assertIn("task_id", resp_up.json())
            finally:
                manager._executor.shutdown(wait=True)

    def test_windows_system_proxy_conflict_detection(self):
        from google_login.proxy_manager import get_windows_system_proxy_conflict

        # 1. 系统代理开启且同端口 7891 -> 发出省流告警
        msg = get_windows_system_proxy_conflict(
            "http://127.0.0.1:7891",
            read_registry_fn=lambda: (1, "127.0.0.1:7891"),
        )
        self.assertIn("7891", msg)
        self.assertIn("系统代理", msg)

        # 2. 系统代理已关闭或指向其他端口 (7890) -> 独占安全，无告警
        self.assertEqual(
            get_windows_system_proxy_conflict(
                "http://127.0.0.1:7891",
                read_registry_fn=lambda: (0, "127.0.0.1:7891"),
            ),
            "",
        )
        self.assertEqual(
            get_windows_system_proxy_conflict(
                "http://127.0.0.1:7891",
                read_registry_fn=lambda: (1, "127.0.0.1:7890"),
            ),
            "",
        )


if __name__ == "__main__":
    unittest.main()
