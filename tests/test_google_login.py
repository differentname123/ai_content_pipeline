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
from google_login.login import (
    GOOGLE_VERIFY_URL,
    GoogleLoginResult,
    LoginInteractionController,
    _build_chrome_launch_options,
    _detect_blocker,
    _select_china_country,
    get_account_profile_dir,
    login_google_account,
    normalize_phone_number,
)
from google_login.totp import get_totp_code, normalize_totp_secret
from google_login.web_server import LoginTaskManager, create_app, get_lan_ipv4_addresses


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
            return self._page.body_text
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
        for pat in self.visible_buttons:
            if pat in selector:
                return 1
        return 1 if selector in self.visible_selectors else 0

    def _is_visible(self, selector: str, index: int) -> bool:
        if selector in self.visible_selectors:
            return True
        if selector in self._attributes and index < len(self._attributes[selector]):
            return True
        return any(pat in selector for pat in self.visible_buttons)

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


class TestGoogleLogin(unittest.TestCase):
    def _auth_cookies(self):
        return [
            {"name": "SID", "value": "sid"},
            {"name": "SAPISID", "value": "sapisid"},
            {"name": "__Secure-1PSID", "value": "1psid"},
        ]

    def _fake_chrome_cm(self, ctx, page, record_headless=None):
        @contextmanager
        def _cm(_profile_dir, _proxy, *, headless=True):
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

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto" and target == GOOGLE_VERIFY_URL:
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
        def _cm(_profile_dir, _proxy, *, headless=True):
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

            # 1. 首页体现过验证服务定位、密钥输入与不退款声明，且不泄露底层浏览器/目录字样
            home = client.get("/")
            self.assertEqual(home.status_code, 200)
            self.assertIn("访问密钥", home.text)
            self.assertIn("恕不退款", home.text)
            self.assertIn("Google 安全核验通道", home.text)
            self.assertIn("2912883162", home.text)
            self.assertIn("实时远程交互画布", home.text)
            self.assertNotIn("如需排查或售后协助", home.text)
            self.assertNotIn("会话留存目录", home.text)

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
            self.assertEqual(client.get(f"/api/tasks/{tid}/frame").status_code, 200)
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

            # 6. 审计落盘不得出现明文密码或 2FA 密钥
            raw_db_text = (Path(tmp) / "audit.db").read_bytes()
            self.assertNotIn(b"secret-pw", raw_db_text)
            self.assertNotIn(b"SECRET2FA", raw_db_text)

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

                # 同邮箱不可重复并发提交 -> 409
                dup = client.post("/api/tasks", json={"access_key": "K-2", "email": "U1@gmail.com", "password": "p"})
                self.assertEqual(dup.status_code, 409)

                # 占用 1 排队位（心跳超时后该排队任务开跑前取消并退还次数）
                r2 = client.post("/api/tasks", json={"access_key": "K-2", "email": "u2@gmail.com", "password": "p"})
                self.assertEqual(r2.status_code, 200)
                t2 = r2.json()["task_id"]
                snap2 = client.get(f"/api/tasks/{t2}").json()
                self.assertEqual(snap2["state"], "queued")
                self.assertIn("安全节点", snap2["message"])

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


if __name__ == "__main__":
    unittest.main()
