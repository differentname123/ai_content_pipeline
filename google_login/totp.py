# -*- coding: utf-8 -*-
"""Pure-Python RFC 6238 TOTP generator for Google 2FA."""
import base64
import hashlib
import hmac
import struct
import time
from typing import Callable, Optional, Tuple
from urllib.parse import parse_qs, urlparse


def normalize_totp_secret(raw_secret: str) -> str:
    """
    Normalize a Base32 TOTP secret or `otpauth://` URI into valid uppercase padded Base32.
    Raises `ValueError` when empty or invalid Base32.
    """
    text = str(raw_secret or "").strip()
    if not text:
        raise ValueError("TOTP secret is empty.")

    if text.lower().startswith("otpauth://"):
        parsed = urlparse(text)
        secret_vals = parse_qs(parsed.query).get("secret")
        if not secret_vals or not secret_vals[0].strip():
            raise ValueError("otpauth URI does not contain a `secret` parameter.")
        text = secret_vals[0].strip()

    cleaned = text.replace(" ", "").replace("-", "").upper()
    if not cleaned:
        raise ValueError("TOTP secret is empty after normalization.")

    pad_len = (-len(cleaned)) % 8
    padded = cleaned + ("=" * pad_len)

    try:
        decoded = base64.b32decode(padded, casefold=True)
    except Exception as exc:
        raise ValueError("Invalid Base32 TOTP secret.") from exc

    if not decoded:
        raise ValueError("Decoded TOTP secret is empty.")

    return padded


def totp_seconds_remaining(period: int = 30, now_ts: Optional[float] = None) -> float:
    """Return seconds remaining in the current TOTP time step."""
    step = int(period)
    if step <= 0:
        raise ValueError("TOTP period must be positive.")
    ts = time.time() if now_ts is None else float(now_ts)
    elapsed = ts % step
    rem = step - elapsed
    return float(step) if rem <= 0 else float(rem)


def generate_totp(
    secret: str,
    *,
    digits: int = 6,
    period: int = 30,
    now_ts: Optional[float] = None,
) -> str:
    """Generate an RFC 6238 HMAC-SHA1 TOTP code as a zero-padded string."""
    if digits <= 0 or digits > 10:
        raise ValueError("TOTP digits must be between 1 and 10.")
    step = int(period)
    if step <= 0:
        raise ValueError("TOTP period must be positive.")

    normalized = normalize_totp_secret(secret)
    key = base64.b32decode(normalized, casefold=True)
    ts = time.time() if now_ts is None else float(now_ts)
    counter = int(ts // step)

    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    binary_code = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    otp = binary_code % (10**digits)
    return str(otp).zfill(digits)


def generate_totp_with_fresh_window(
    secret: str,
    *,
    min_remaining_seconds: float = 6.0,
    digits: int = 6,
    period: int = 30,
    sleep_fn: Callable[[float], None] = time.sleep,
    time_fn: Callable[[], float] = time.time,
) -> Tuple[str, float]:
    """
    Generate a TOTP code that has at least `min_remaining_seconds` left before rotation.
    If the current window is near expiry, sleep across the boundary first.
    """
    step = int(period)
    min_rem = max(0.0, min(float(min_remaining_seconds), float(step) - 0.5))
    now = float(time_fn())
    remaining = totp_seconds_remaining(period=step, now_ts=now)

    if remaining < min_rem:
        sleep_fn(remaining + 0.35)
        now = float(time_fn())
        remaining = totp_seconds_remaining(period=step, now_ts=now)

    code = generate_totp(secret, digits=digits, period=step, now_ts=now)
    return code, remaining
