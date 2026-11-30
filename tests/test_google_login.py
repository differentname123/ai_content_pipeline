# -*- coding: utf-8 -*-
"""Deterministic offline unit tests for `google_login` (zero network/browser/DB)."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from google_login.account import (
    GoogleAccount,
    parse_account_entries,
    parse_account_line,
    resolve_google_profile_dir,
    sanitize_account_dirname,
)
from google_login.login import (
    GOOGLE_ACCOUNT_VERIFY_URL,
    detect_google_login_state,
    has_google_auth_cookies,
    login_google_account,
    verify_google_logged_in,
)
from google_login.totp import (
    generate_totp,
    generate_totp_with_fresh_window,
    normalize_totp_secret,
    totp_seconds_remaining,
)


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
        self._page._on_click(self._selector, self._index)

    def press(self, key: str, timeout: int = 0) -> None:
        self._page._on_press(self._selector, key)

    def press_sequentially(self, chunk: str, delay: int = 0, timeout: int = 0) -> None:
        self._page._on_type(self._selector, chunk)


class _FakeKeyboard:
    def __init__(self, page: "_FakePage") -> None:
        self._page = page

    def press(self, key: str) -> None:
        self._page._on_press("keyboard", key)


class _FakeContext:
    def __init__(self) -> None:
        self.cookie_list = []

    def cookies(self, urls=None):
        return list(self.cookie_list)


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
        self.actions = []
        self._closed = False
        self._step_handler = step_handler
        self.keyboard = _FakeKeyboard(self)

    def is_closed(self) -> bool:
        return self._closed

    def wait_for_timeout(self, ms: int) -> None:
        return None

    def goto(self, url: str, wait_until: str = "domcontentloaded", timeout: int = 60000) -> None:
        self.actions.append(("goto", url))
        if self._step_handler is not None:
            self._step_handler(self, "goto", url)
        else:
            self.url = url

    def locator(self, selector: str) -> _FakeLocator:
        return _FakeLocator(self, selector)

    def get_by_role(self, role: str, name=None) -> _FakeLocator:
        key = f"role:{role}:{getattr(name, 'pattern', name)}"
        return _FakeLocator(self, key)

    def inner_text(self, selector: str, timeout: int = 0) -> str:
        if selector == "body":
            return self.body_text
        return self._texts.get(selector, "")

    def _count_for(self, selector: str) -> int:
        if selector == "body":
            return 1
        if selector in self._attributes:
            return len(self._attributes[selector])
        for pat_key in self.visible_buttons:
            if pat_key in selector:
                return 1
        return 1 if selector in self.visible_selectors else 0

    def _is_visible(self, selector: str, index: int) -> bool:
        if selector in self.visible_selectors:
            return True
        if selector in self._attributes and index < len(self._attributes[selector]):
            return True
        for pat_key in self.visible_buttons:
            if pat_key in selector:
                return True
        return False

    def _on_click(self, selector: str, index: int) -> None:
        self.actions.append(("click", selector, index))
        if self._step_handler is not None:
            self._step_handler(self, "click", selector)

    def _on_press(self, selector: str, key: str) -> None:
        self.actions.append(("press", selector, key))
        if key == "Backspace" and selector in self._input_values:
            self._input_values[selector] = ""
        if key == "Enter" and self._step_handler is not None:
            self._step_handler(self, "enter", selector)

    def _on_type(self, selector: str, chunk: str) -> None:
        self._input_values[selector] = self._input_values.get(selector, "") + chunk
        self.actions.append(("type", selector, chunk))


class _FakeSession:
    def __init__(self, page: _FakePage, context: _FakeContext) -> None:
        self.page = page
        self.context = context
        self.waited_closed = False

    def __enter__(self) -> "_FakeSession":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def wait_until_closed(self) -> None:
        self.waited_closed = True


class TestTotp(unittest.TestCase):
    def test_rfc6238_sha1_vectors(self):
        secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
        self.assertEqual(generate_totp(secret, now_ts=59), "287082")
        self.assertEqual(generate_totp(secret, now_ts=1111111109), "081804")
        self.assertEqual(generate_totp(secret, now_ts=1234567890), "005924")

    def test_normalize_handles_spaces_hyphens_padding_and_otpauth(self):
        raw = "37gs lnaz p53x rtyx wxit nvct xehi hodz"
        norm = normalize_totp_secret(raw)
        self.assertEqual(norm, "37GSLNAZP53XRTYXWXITNVCTXEHIHODZ")
        code = generate_totp(raw, now_ts=1796041324)
        self.assertEqual(len(code), 6)
        self.assertTrue(code.isdigit())

        uri = "otpauth://totp/Google:test@gmail.com?secret=jbsw-y3dp-ehpk-3pxp&issuer=Google"
        self.assertEqual(normalize_totp_secret(uri), "JBSWY3DPEHPK3PXP")

    def test_invalid_secret_raises(self):
        with self.assertRaises(ValueError):
            normalize_totp_secret("")
        with self.assertRaises(ValueError):
            normalize_totp_secret("not-valid-base32-!@#")

    def test_fresh_window_waits_across_boundary(self):
        calls = {"now": [28.0, 30.5], "slept": []}

        def fake_time():
            return calls["now"].pop(0) if len(calls["now"]) > 1 else calls["now"][0]

        def fake_sleep(sec: float):
            calls["slept"].append(sec)

        code, rem = generate_totp_with_fresh_window(
            "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ",
            min_remaining_seconds=6.0,
            sleep_fn=fake_sleep,
            time_fn=fake_time,
        )
        self.assertEqual(len(calls["slept"]), 1)
        self.assertAlmostEqual(calls["slept"][0], 2.35, places=2)
        self.assertGreater(rem, 20.0)
        self.assertEqual(code, generate_totp("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", now_ts=30.5))
        self.assertEqual(totp_seconds_remaining(period=30, now_ts=25.0), 5.0)


class TestAccountAndProfiles(unittest.TestCase):
    def test_parse_account_formats_and_redacted_repr(self):
        line3 = "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz"
        acc3 = parse_account_line(line3)
        self.assertEqual(acc3.email, "LousteauWeitzel@gmail.com")
        self.assertEqual(acc3.password, "ersn5o0kedm")
        self.assertEqual(acc3.totp_secret, "37gs lnaz p53x rtyx wxit nvct xehi hodz")
        rep = repr(acc3)
        self.assertNotIn("ersn5o0kedm", rep)
        self.assertNotIn("37gs", rep)
        self.assertIn("***", rep)

        acc2 = parse_account_line("user@gmail.com----pw123")
        self.assertEqual(acc2.totp_secret, "")

        acc4 = parse_account_line("user@gmail.com----pw123----JBSWY3DPEHPK3PXP----rec@gmail.com")
        self.assertEqual(acc4.recovery_email, "rec@gmail.com")

    def test_parse_entries_multiline_and_dict(self):
        block = """
        # comment line

        alpha@gmail.com----pass1----JBSWY3DPEHPK3PXP
        """
        parsed = parse_account_entries(
            [
                block,
                {"email": "beta@gmail.com", "password": "pass2", "2fa": "JBSWY3DPEHPK3PXP"},
            ]
        )
        self.assertEqual([a.email for a in parsed], ["alpha@gmail.com", "beta@gmail.com"])

    def test_invalid_account_rejected(self):
        with self.assertRaises(ValueError):
            parse_account_line("invalid_email----pass")
        with self.assertRaises(ValueError):
            parse_account_line("user@gmail.com----")

    def test_profile_dir_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            p1 = resolve_google_profile_dir("LousteauWeitzel@gmail.com", base_dir=tmp)
            p2 = resolve_google_profile_dir("Other.User+1@gmail.com", base_dir=tmp)
            self.assertEqual(sanitize_account_dirname("LousteauWeitzel@gmail.com"), "lousteauweitzel_gmail_com")
            self.assertNotEqual(p1, p2)
            self.assertEqual(Path(p1).parent.resolve(), Path(tmp).resolve())
            self.assertEqual(Path(p1).name, "lousteauweitzel_gmail_com")


class TestLoginStateAndFlow(unittest.TestCase):
    def _auth_cookies(self):
        return [
            {"name": "SID", "value": "sid-val"},
            {"name": "SAPISID", "value": "sapisid-val"},
            {"name": "__Secure-1PSID", "value": "1psid-val"},
        ]

    def test_intro_page_is_not_treated_as_logged_in(self):
        ctx = _FakeContext()
        ctx.cookie_list = self._auth_cookies()
        page = _FakePage(ctx)
        page.url = "https://myaccount.google.com/intro"
        page.body_text = "Sign in to manage your Google Account user@gmail.com"
        ok, _ = verify_google_logged_in(page, ctx, expected_email="user@gmail.com")
        self.assertFalse(ok)

    def test_already_logged_in_short_circuits_without_entering_password(self):
        ctx = _FakeContext()
        ctx.cookie_list = self._auth_cookies()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = GOOGLE_ACCOUNT_VERIFY_URL
                p.body_text = "Personal info LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login.GoogleBrowserSession",
            return_value=_FakeSession(page, ctx),
        ), patch("google_login.login.human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
                base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertTrue(res.already_logged_in)
        self.assertEqual(res.status, "already_logged_in")
        self.assertFalse(any(act[0] == "type" for act in page.actions))

    def test_full_happy_path_email_password_totp_interstitial(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto" and target == GOOGLE_ACCOUNT_VERIFY_URL and p.url == "about:blank":
                p.url = "https://myaccount.google.com/intro/personal-info"
                p.visible_selectors = {'a[href*="accounts.google.com/ServiceLogin"]'}
                p.body_text = "Sign in"
            elif event == "click" and "ServiceLogin" in target:
                p.url = "https://accounts.google.com/v3/signin/identifier"
                p.visible_selectors = {"input#identifierId", "#identifierNext button"}
                p.body_text = "Sign in"
            elif event == "click" and "#identifierNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                # Keep identifierId visible to verify password_input takes precedence!
                p.visible_selectors = {"input#identifierId", 'input[name="Passwd"]', "#passwordNext button"}
                p.body_text = "Enter your password"
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
                p.body_text = "2-Step Verification"
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = "https://accounts.google.com/signin/v2/passkeyenrollment"
                p.visible_selectors = set()
                p.visible_buttons = {"not now": True}
                p.body_text = "Create a passkey"
            elif event == "click" and "not now" in target:
                p.url = GOOGLE_ACCOUNT_VERIFY_URL
                p.visible_buttons = {}
                p.body_text = "Personal info LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login.GoogleBrowserSession",
            return_value=_FakeSession(page, ctx),
        ), patch("google_login.login.human_pause", return_value=None), patch(
            "google_login.browser.human_pause", return_value=None
        ):
            res = login_google_account(
                "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
                base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertFalse(res.already_logged_in)
        self.assertEqual(res.status, "logged_in")
        self.assertEqual(page._input_values.get("input#identifierId"), "LousteauWeitzel@gmail.com")
        self.assertEqual(page._input_values.get('input[name="Passwd"]'), "ersn5o0kedm")
        self.assertEqual(len(page._input_values.get("input#totpPin", "")), 6)

    def test_other_2fa_switches_via_try_another_way_and_challenge_selection(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/dp"
                p.visible_selectors = set()
                p.visible_buttons = {"try another way": True}
                p.body_text = "Tap Yes on your phone"
            elif event == "click" and "try another way" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/selection"
                p.visible_buttons = {}
                p.visible_selectors = {'[data-challengetype="6"]'}
                p.body_text = "Choose how you want to sign in"
            elif event == "click" and "challengetype" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
                p.body_text = "Enter code from Authenticator app"
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_ACCOUNT_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login.GoogleBrowserSession",
            return_value=_FakeSession(page, ctx),
        ), patch("google_login.login.human_pause", return_value=None), patch(
            "google_login.browser.human_pause", return_value=None
        ):
            res = login_google_account(
                "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
                base_dir=tmp,
            )

        self.assertTrue(res.success)
        self.assertEqual(res.status, "logged_in")

    def test_fail_closed_states_including_captcha_and_wrong_password(self):
        for expected_state, url, selector, body in (
            ("captcha_required", "https://accounts.google.com/v3/signin/challenge/captcha", 'iframe[src*="recaptcha"]', ""),
            ("wrong_password", "https://accounts.google.com/v3/signin/challenge/pwd", 'input[name="Passwd"]', "Wrong password. Try again."),
            ("browser_rejected", "https://accounts.google.com/v3/signin/rejected", None, "This browser or app may not be secure."),
        ):
            ctx = _FakeContext()

            def make_handler(u, sel, b):
                def _h(p: _FakePage, event: str, target: str):
                    if event == "goto":
                        p.url = u
                        p.body_text = b
                        p.visible_selectors = {sel} if sel else set()
                return _h

            page = _FakePage(ctx, step_handler=make_handler(url, selector, body))
            with tempfile.TemporaryDirectory() as tmp, patch(
                "google_login.login.GoogleBrowserSession",
                return_value=_FakeSession(page, ctx),
            ), patch("google_login.login._forensics", return_value="logs/forensics/mock") as mock_forensics, patch(
                "google_login.login.human_pause", return_value=None
            ):
                res = login_google_account(
                    "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
                    base_dir=tmp,
                )

            self.assertFalse(res.success)
            self.assertEqual(res.status, expected_state)
            self.assertEqual(res.forensics_prefix, "logs/forensics/mock")
            # Ensure password / totp_secret are never passed into _forensics extra payload.
            _, kwargs = mock_forensics.call_args
            extra_str = str(kwargs.get("extra"))
            self.assertNotIn("ersn5o0kedm", extra_str)
            self.assertNotIn("37gs", extra_str)

    def test_missing_totp_secret_fails_closed(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto":
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin"}
                p.body_text = "Enter 2-step code"

        page = _FakePage(ctx, step_handler=handler)
        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login.GoogleBrowserSession",
            return_value=_FakeSession(page, ctx),
        ), patch("google_login.login._forensics", return_value=""), patch(
            "google_login.login.human_pause", return_value=None
        ):
            res = login_google_account(
                GoogleAccount(email="user@gmail.com", password="pw", totp_secret=""),
                base_dir=tmp,
            )

        self.assertFalse(res.success)
        self.assertEqual(res.status, "missing_totp_secret")
        self.assertFalse(has_google_auth_cookies(ctx))
        state, _ = detect_google_login_state(page, ctx, expected_email="user@gmail.com")
        self.assertEqual(state, "totp_input")

    def test_totp_tel_input_not_misclassified_as_phone_verification(self):
        ctx = _FakeContext()
        page = _FakePage(ctx)
        page.url = "https://accounts.google.com/v3/signin/challenge/totp"
        page.visible_selectors = {"input#totpPin", 'input[type="tel"]'}
        page.body_text = "Enter the 6-digit code from your Google Authenticator"

        state, _ = detect_google_login_state(page, ctx, expected_email="user@gmail.com")
        self.assertEqual(state, "totp_input")

    def test_recaptcha_url_detected_as_captcha_required(self):
        ctx = _FakeContext()
        page = _FakePage(ctx)
        page.url = "https://accounts.google.com/v3/signin/challenge/recaptcha?flowEntry=ServiceLogin"
        page.visible_selectors = set()
        page.body_text = "Verify it's you"

        state, _ = detect_google_login_state(page, ctx, expected_email="user@gmail.com")
        self.assertEqual(state, "captcha_required")

    def test_wait_for_manual_on_challenge_resumes_password_and_totp(self):
        ctx = _FakeContext()

        def handler(p: _FakePage, event: str, target: str):
            if event == "goto" and target == GOOGLE_ACCOUNT_VERIFY_URL:
                p.url = "https://accounts.google.com/v3/signin/challenge/recaptcha"
                p.visible_selectors = {'iframe[src*="recaptcha"]'}
                p.body_text = "Verify you're not a robot"
            elif event == "click" and "#passwordNext" in target:
                p.url = "https://accounts.google.com/v3/signin/challenge/totp"
                p.visible_selectors = {"input#totpPin", "#totpNext button"}
                p.body_text = "2-Step Verification"
            elif event == "click" and "#totpNext" in target:
                ctx.cookie_list = self._auth_cookies()
                p.url = GOOGLE_ACCOUNT_VERIFY_URL
                p.visible_selectors = set()
                p.body_text = "Personal info LousteauWeitzel@gmail.com"

        page = _FakePage(ctx, step_handler=handler)
        pause_calls = {"n": 0}

        def fake_pause(_lo, _hi, page=None):
            pause_calls["n"] += 1
            if "challenge/recaptcha" in page.url and pause_calls["n"] >= 3:
                page.url = "https://accounts.google.com/v3/signin/challenge/pwd"
                page.visible_selectors = {'input[name="Passwd"]', "#passwordNext button"}
                page.body_text = "Enter your password"

        with tempfile.TemporaryDirectory() as tmp, patch(
            "google_login.login.GoogleBrowserSession",
            return_value=_FakeSession(page, ctx),
        ), patch("google_login.login._forensics", return_value="logs/forensics/mock"), patch(
            "google_login.login.human_pause", side_effect=fake_pause
        ), patch("google_login.browser.human_pause", return_value=None):
            res = login_google_account(
                "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
                base_dir=tmp,
                wait_for_manual_on_challenge=True,
            )

        self.assertTrue(res.success)
        self.assertEqual(res.status, "logged_in")
        self.assertEqual(page._input_values.get('input[name="Passwd"]'), "ersn5o0kedm")
        self.assertEqual(len(page._input_values.get("input#totpPin", "")), 6)


if __name__ == "__main__":
    unittest.main()
