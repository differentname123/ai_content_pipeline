# -*- coding: utf-8 -*-
"""纯标准库 RFC 6238 TOTP 生成器（支持 Base32 密钥自动算码及直接透传 6 位动态数字）。"""
import base64
import hashlib
import hmac
import re
import struct
import time
from typing import Any, Callable, Optional, Tuple

_DIRECT_6_DIGIT_RE = re.compile(r"\d{6}")


def normalize_totp_secret(secret: str) -> str:
    """规范化 Base32 密钥（去空格/横杠、转大写、补齐长度并校验合法性）。"""
    cleaned = str(secret or "").strip().replace(" ", "").replace("-", "").upper()
    if not cleaned:
        raise ValueError("2FA 密钥不能为空")

    pad_len = (-len(cleaned)) % 8
    padded = cleaned + ("=" * pad_len)

    try:
        decoded = base64.b32decode(padded, casefold=True)
    except Exception as exc:
        raise ValueError("2FA 密钥不是有效的 Base32 格式") from exc

    if not decoded:
        raise ValueError("2FA 密钥解码结果为空")
    return padded


def get_totp_code(
    secret: str,
    *,
    min_remaining_sec: float = 6.0,
    period: int = 30,
    digits: int = 6,
    now_ts: Optional[float] = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    time_fn: Callable[[], float] = time.time,
) -> str:
    """
    根据 2FA Base32 密钥生成 6 位 RFC 6238 (HMAC-SHA1) 验证码。
    当未显式传入 `now_ts` 且当前周期剩余时间不足 `min_remaining_sec` 时，
    会自动等待进入下一个 30 秒窗口后再生成，避免输入途中过期。
    """
    if period <= 0:
        raise ValueError("TOTP 周期必须大于 0")
    if digits <= 0 or digits > 10:
        raise ValueError("TOTP 位数必须在 1~10 之间")

    key = base64.b32decode(normalize_totp_secret(secret), casefold=True)

    if now_ts is None:
        ts = float(time_fn())
        remaining = period - (ts % period)
        threshold = max(0.0, min(float(min_remaining_sec), float(period) - 0.5))
        if remaining < threshold:
            sleep_fn(remaining + 0.35)
            ts = float(time_fn())
    else:
        ts = float(now_ts)

    counter = int(ts // period)
    digest = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return str(code_int % (10**digits)).zfill(digits)


def extract_direct_totp_code(raw_input: str) -> str:
    """识别用户直接提供的 6 位 2FA 数字验证码（允许空格或横杠分隔），非纯 6 位则返回空串。"""
    cleaned = re.sub(r"[\s\-]+", "", str(raw_input or "").strip())
    if _DIRECT_6_DIGIT_RE.fullmatch(cleaned):
        return cleaned
    return ""


def resolve_totp_code(secret_or_code: str, **kwargs: Any) -> Tuple[str, bool]:
    """
    统一解析用户提供的 2FA 凭据：
    - 若输入为 6 位纯数字（无原始 Base32 密钥时直接填的动态码），直接返回 `(6位数字, True)`，不等待也不重新算码；
    - 否则按标准 Base32 密钥生成当前 6 位 TOTP，返回 `(6位数字, False)`。
    """
    direct = extract_direct_totp_code(secret_or_code)
    if direct:
        return direct, True
    return get_totp_code(secret_or_code, **kwargs), False
