# -*- coding: utf-8 -*-
"""Google account parsing, secret redaction, and per-account profile directory resolution."""
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, Dict, Iterable, List, Optional, Union

from common.common_utils import DEFAULT_SESSION_ROOT, get_config, resolve_cross_platform_path


@dataclass
class GoogleAccount:
    """Credentials and optional profile overrides for a single Google account."""

    email: str
    password: str
    totp_secret: str = ""
    recovery_email: str = ""
    profile_dir: Optional[str] = None
    proxy: Optional[str] = None

    def __repr__(self) -> str:
        pwd_state = "***" if self.password else ""
        totp_state = "***" if self.totp_secret else ""
        return (
            f"GoogleAccount(email={self.email!r}, password={pwd_state!r}, "
            f"totp_secret={totp_state!r}, recovery_email={self.recovery_email!r}, "
            f"profile_dir={self.profile_dir!r}, proxy={self.proxy!r})"
        )


@dataclass
class LoginResult:
    """Outcome of a single Google account login attempt."""

    email: str
    success: bool
    status: str
    message: str
    profile_dir: str
    final_url: str = ""
    already_logged_in: bool = False
    forensics_prefix: str = ""


def parse_account_line(line: str, delimiter: str = "----") -> GoogleAccount:
    """
    Parse a delimited Google account string into `GoogleAccount`.
    Supported formats:
    - `email----password`
    - `email----password----totp_secret`
    - `email----password----totp_secret----recovery_email`
    """
    raw = str(line or "").strip()
    if not raw:
        raise ValueError("Account line is empty.")
    if not delimiter:
        raise ValueError("Delimiter must be non-empty.")

    parts = [p.strip() for p in raw.split(delimiter)]
    if len(parts) < 2 or len(parts) > 4:
        raise ValueError(
            f"Expected 2 to 4 fields separated by {delimiter!r}, got {len(parts)}."
        )

    email = parts[0]
    password = parts[1]
    totp_secret = parts[2] if len(parts) >= 3 else ""
    recovery_email = parts[3] if len(parts) >= 4 else ""

    if not email or "@" not in email:
        raise ValueError(f"Invalid Google account email: {email!r}")
    if not password:
        raise ValueError(f"Empty password for Google account: {email!r}")

    return GoogleAccount(
        email=email,
        password=password,
        totp_secret=totp_secret,
        recovery_email=recovery_email,
    )


def _account_from_dict(data: Dict[str, Any]) -> GoogleAccount:
    email = str(data.get("email") or "").strip()
    password = str(data.get("password") or "").strip()
    totp_secret = str(data.get("totp_secret") or data.get("totp") or data.get("2fa") or "").strip()
    recovery_email = str(data.get("recovery_email") or "").strip()
    profile_dir = data.get("profile_dir")
    proxy = data.get("proxy")

    if not email or "@" not in email:
        raise ValueError(f"Invalid Google account email in dict: {email!r}")
    if not password:
        raise ValueError(f"Empty password in dict for Google account: {email!r}")

    return GoogleAccount(
        email=email,
        password=password,
        totp_secret=totp_secret,
        recovery_email=recovery_email,
        profile_dir=str(profile_dir).strip() if profile_dir else None,
        proxy=str(proxy).strip() if proxy else None,
    )


def parse_account_entries(
    entries: Union[str, Iterable[Union[str, Dict[str, Any], GoogleAccount]]],
    delimiter: str = "----",
) -> List[GoogleAccount]:
    """
    Normalize account inputs from `GoogleAccount`, `dict`, delimited strings, or multiline text blocks.
    Blank lines and `#` comment lines inside text blocks are skipped.
    """
    items = [entries] if isinstance(entries, str) else list(entries)
    parsed: List[GoogleAccount] = []

    for item in items:
        if isinstance(item, GoogleAccount):
            parsed.append(item)
        elif isinstance(item, dict):
            parsed.append(_account_from_dict(item))
        elif isinstance(item, str):
            for raw_line in item.splitlines():
                clean_line = raw_line.strip()
                if not clean_line or clean_line.startswith("#"):
                    continue
                parsed.append(parse_account_line(clean_line, delimiter=delimiter))
        else:
            raise TypeError(f"Unsupported account entry type: {type(item).__name__}")

    return parsed


def sanitize_account_dirname(email: str) -> str:
    """Convert an email address into a deterministic, filesystem-safe lowercase directory name."""
    raw = str(email or "").strip().lower()
    if not raw or "@" not in raw:
        raise ValueError(f"Invalid email for profile directory name: {email!r}")
    sanitized = re.sub(r"[^a-z0-9_-]+", "_", raw).strip("_-")
    if not sanitized:
        raise ValueError(f"Unable to derive directory name from email: {email!r}")
    return sanitized


def default_google_session_root() -> str:
    """
    Resolve the base directory where per-account Google Chrome profiles are stored.
    Honors `config/config.json` `google_session_root` if configured; otherwise defaults to
    `W:\\temp\\google_accounts` on Windows (when `W:\\` exists) and `./browser_sessions/google_accounts` cross-platform.
    """
    fallback = DEFAULT_SESSION_ROOT / "google_accounts"
    cfg_root = get_config("google_session_root", default=None)
    if cfg_root:
        return resolve_cross_platform_path(str(cfg_root), fallback)
    return resolve_cross_platform_path(r"W:\temp\google_accounts", fallback)


def resolve_google_profile_dir(
    email: str,
    *,
    base_dir: Optional[str] = None,
    custom_dir: Optional[str] = None,
) -> str:
    """Return the deterministic absolute Chrome user_data_dir path for `email`."""
    account_dir_name = sanitize_account_dirname(email)
    if custom_dir and str(custom_dir).strip():
        return resolve_cross_platform_path(
            str(custom_dir).strip(),
            Path(default_google_session_root()) / account_dir_name,
        )

    root = (
        resolve_cross_platform_path(str(base_dir).strip(), Path(default_google_session_root()))
        if base_dir and str(base_dir).strip()
        else default_google_session_root()
    )
    return str(Path(root) / account_dir_name)
