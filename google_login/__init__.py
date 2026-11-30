# -*- coding: utf-8 -*-
"""Independent Google account safe login and persistent session module."""

from google_login.account import (
    GoogleAccount,
    LoginResult,
    default_google_session_root,
    parse_account_entries,
    parse_account_line,
    resolve_google_profile_dir,
    sanitize_account_dirname,
)
from google_login.browser import (
    GoogleBrowserSession,
    human_click,
    human_fill_input,
    human_pause,
)
from google_login.login import (
    GOOGLE_ACCOUNT_VERIFY_URL,
    GOOGLE_AUTH_COOKIE_NAMES,
    detect_google_login_state,
    has_google_auth_cookies,
    login_google_account,
    login_google_accounts,
    open_google_profile,
    verify_google_logged_in,
)
from google_login.totp import (
    generate_totp,
    generate_totp_with_fresh_window,
    normalize_totp_secret,
    totp_seconds_remaining,
)

__all__ = [
    "GOOGLE_ACCOUNT_VERIFY_URL",
    "GOOGLE_AUTH_COOKIE_NAMES",
    "GoogleAccount",
    "GoogleBrowserSession",
    "LoginResult",
    "default_google_session_root",
    "detect_google_login_state",
    "generate_totp",
    "generate_totp_with_fresh_window",
    "has_google_auth_cookies",
    "human_click",
    "human_fill_input",
    "human_pause",
    "login_google_account",
    "login_google_accounts",
    "normalize_totp_secret",
    "open_google_profile",
    "parse_account_entries",
    "parse_account_line",
    "resolve_google_profile_dir",
    "sanitize_account_dirname",
    "totp_seconds_remaining",
    "verify_google_logged_in",
]
