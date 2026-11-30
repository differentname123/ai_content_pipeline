# -*- coding: utf-8 -*-
"""独立 Google 账号安全登录与会话留存模块。"""

from google_login.key_store import KeyRejectedError, KeyStore
from google_login.login import (
    GoogleLoginResult,
    LoginInteractionController,
    get_account_profile_dir,
    login_google_account,
    normalize_phone_number,
)
from google_login.totp import get_totp_code, normalize_totp_secret

__all__ = [
    "GoogleLoginResult",
    "KeyRejectedError",
    "KeyStore",
    "LoginInteractionController",
    "get_account_profile_dir",
    "get_totp_code",
    "login_google_account",
    "normalize_phone_number",
    "normalize_totp_secret",
]
