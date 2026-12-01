# -*- coding: utf-8 -*-
"""
精简可靠的 Google 账号安全登录与分账号持久化目录模块 (`google_login/login.py`)。

特性：
- 使用 Patchright + 本机正版 Chrome（默认后台 `--headless=new` 零窗口静默核验，零桌面焦点抢占；无脚本注入，拟真物理键鼠操作）
- 每个账号使用独立目录持久化保存登录态（默认 `W:\\temp\\google_accounts\\<账号目录>`）
- 遇到验证码、密码错误、风控拦截或异常时，仅保存 PNG 截图并返回清晰中文原因
- 支持通过 `LoginInteractionController` 对接前端白名单交互（人机画面点击 / 绑定手机号 / 短信验证码）
"""
import base64
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
import os
from pathlib import Path
import queue
import random
import re
import sys
import threading
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple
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

from google_login.totp import extract_direct_totp_code, resolve_totp_code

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
    r"^\s*(以后再说|暂不|稍后再说|跳过|跳过此步|取消|不了|不需要|not now|skip|skip for now|cancel|no thanks|no, thanks|remind me later|later|don't save)\s*$",
    re.IGNORECASE,
)
_GDS_CONFIRM_FALLBACK_RE = re.compile(
    r"^\s*(确认|完成|confirm|done)\s*$",
    re.IGNORECASE,
)
_SPEEDBUMP_RE = re.compile(
    r"^\s*(我了解|我明白了|接受|同意|继续|确认|i understand|accept|agree|continue|confirm)\s*$",
    re.IGNORECASE,
)
_PHONE_SUBMIT_RE = re.compile(
    r"^\s*(下一步|获取验证码|发送|继续|验证|next|send|get code|verify|continue)\s*$",
    re.IGNORECASE,
)
_PHONE_SMS_CHOICE_BTN_RE = re.compile(
    r"^\s*(短信|发送短信|通过短信发送|text|text me|send text|发送|send)\s*$",
    re.IGNORECASE,
)
_SMS_SUBMIT_RE = re.compile(
    r"^\s*(下一步|验证|确认|继续|next|verify|confirm|continue)\s*$",
    re.IGNORECASE,
)
_PHONE_SELECTORS = ("input#phoneNumberId", 'input[name="phoneNumber"]', 'input[autocomplete="tel"]')
_SMS_CODE_SELECTORS = (
    "input#idvPin",
    'input[name="idvPin"]',
    'input[name="Pin"]',
    "input#code",
    'input[autocomplete="one-time-code"]',
    'input[name*="idvPin" i]',
    'input[id*="idvPin" i]',
)
_DISMISS_INTERSTITIAL_HINTS = ("passkeyenrollment", "/interstitials", "gds.google.com/web/")
_SPEEDBUMP_URL_HINT = "speedbump"
_INTERSTITIAL_HINTS = (*_DISMISS_INTERSTITIAL_HINTS, _SPEEDBUMP_URL_HINT)
_CN_OPTION_RE = re.compile(r"(\+86|中国|China)", re.IGNORECASE)
_MASKED_PHONE_RE = re.compile(r"(?:[•*·●]{2,}[\s\-]*)+(\d{2,4})")
_PHONE_RETRYABLE_HINTS = (
    "次数过多",
    "换个电话号码",
    "换一个",
    "无法用于",
    "已被使用",
    "不可用",
    "格式",
    "无效",
    "不正确",
    "不匹配",
    "有误",
    "错误",
    "too many",
    "already used",
    "different phone",
    "different number",
    "try another",
    "cannot be used",
    "can't be used",
    "already in use",
    "not valid",
    "enter a valid",
    "invalid",
    "does not match",
    "doesn't match",
    "wrong number",
    "incorrect",
)
_CODE_RETRYABLE_HINTS = (
    "错误",
    "有误",
    "不正确",
    "位数",
    "重试",
    "失效",
    "过期",
    "wrong",
    "invalid",
    "incorrect",
    "digits",
    "try again",
    "didn't work",
    "expired",
)
_KNOWN_ERROR_HINTS = (
    *_PHONE_RETRYABLE_HINTS,
    *_CODE_RETRYABLE_HINTS,
    "暂不可用",
    "无法完成",
    "出错",
    "失败",
    "unavailable",
    "something went wrong",
    "error",
    "couldn't",
)
_GENERIC_NOTICE_PREFIXES = (
    "验证身份",
    "账号恢复",
    "两步验证",
    "为了保护您的账号安全",
    "为了保障您的账号安全",
    "verify it's you",
    "verify your identity",
    "account recovery",
    "2-step verification",
    "to help keep your account safe",
    "google wants to make sure it's really you",
    "confirm it's you",
)
_MAX_PHONE_ATTEMPTS = 5
_MAX_CODE_ATTEMPTS = 3
DEFAULT_MAX_TASK_DURATION_SEC = 300.0
HARD_KILL_GRACE_SEC = 3.0
CAPTCHA_FRAME_JPEG_QUALITY = 82
CAPTCHA_SCREENCAST_QUALITY = 82
CAPTCHA_SCREENCAST_MAX_WIDTH = 1280
CAPTCHA_SCREENCAST_MAX_HEIGHT = 820
CAPTCHA_LOOP_PUMP_MS = 30
CAPTCHA_DOM_CHECK_INTERVAL_SEC = 0.40
CAPTCHA_IDLE_CAPTURE_SEC = 1.2
CAPTCHA_BURST_CAPTURE_SEC = 0.25
CAPTCHA_BURST_WINDOW_SEC = 2.5


def _format_task_timeout_message(max_task_duration_sec: float) -> str:
    sec = float(max_task_duration_sec)
    if abs(sec - 300.0) < 1.0:
        return "本次验证已超过 5 分钟总时限，已自动停止"
    rounded = max(1, int(round(sec)))
    if sec >= 60.0 and rounded % 60 == 0:
        return f"本次验证已超过 {rounded // 60} 分钟总时限，已自动停止"
    return f"本次验证已超过 {rounded} 秒总时限，已自动停止"


def _remaining_budget(deadline_mono: Optional[float], cap_sec: Optional[float] = None) -> float:
    if deadline_mono is None:
        return float(cap_sec) if cap_sec is not None else DEFAULT_MAX_TASK_DURATION_SEC
    rem = max(0.0, float(deadline_mono) - time.monotonic())
    if cap_sec is not None:
        return min(rem, float(cap_sec))
    return rem


def _is_deadline_exceeded(deadline_mono: Optional[float]) -> bool:
    return deadline_mono is not None and time.monotonic() >= float(deadline_mono)


def _extract_user_data_dir_arg(cmdline: Sequence[str]) -> Optional[str]:
    args = list(cmdline or [])
    for idx, raw in enumerate(args):
        arg = str(raw or "")
        if arg.startswith("--user-data-dir="):
            return arg.split("=", 1)[1].strip().strip('"')
        if arg == "--user-data-dir" and idx + 1 < len(args):
            return str(args[idx + 1] or "").strip().strip('"')
    return None


def _force_terminate_profile_browsers(profile_dir: str) -> int:
    """仅精准终止绑定当前 profile_dir 的 Chrome 进程，绝不误伤宿主机其他窗口。"""
    if not str(profile_dir or "").strip():
        return 0
    try:
        import psutil
    except ImportError:
        return 0

    target_dir = os.path.normcase(os.path.abspath(profile_dir))
    matched = []
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            name = str(proc.info.get("name") or "").lower()
            if "chrome" not in name and "chromium" not in name:
                continue
            arg_dir = _extract_user_data_dir_arg(proc.info.get("cmdline") or [])
            if not arg_dir:
                continue
            if os.path.normcase(os.path.abspath(arg_dir)) == target_dir:
                matched.append(proc)
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue
        except Exception:
            continue

    if not matched:
        return 0

    for proc in matched:
        try:
            proc.terminate()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

    _, alive = psutil.wait_procs(matched, timeout=1.0)
    for proc in alive:
        try:
            proc.kill()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

    logger.warning(f"[GoogleLogin] 会话超时强杀残留浏览器进程 | dir={profile_dir} | count={len(matched)}")
    return len(matched)


@dataclass
class GoogleLoginResult:
    """单次 Google 登录调用结果。"""

    success: bool
    message: str
    profile_dir: str
    screenshot_path: str = ""
    error_tag: str = ""


class LoginInteractionController:
    """线程安全的前后端交互控制器：严格按白名单暴露页面帧或输入请求，并支持心跳、全局时限与实时推送监听。"""

    def __init__(
        self,
        email: str,
        profile_dir: str = "",
        *,
        heartbeat_timeout_sec: float = 0.0,
        external_heartbeat_timeout_sec: Optional[float] = None,
        on_event: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self.email = email
        self.state = "queued"
        self.message = "已提交请求，正在排队等待..."
        self.profile_dir = profile_dir
        self.screenshot_path = ""
        self.live_frame_bytes = b""
        self.frame_seq = 0
        self.frame_format = "jpeg"
        self.cancelled = False
        self.timeout_requested = False
        self.timed_out = False
        self.heartbeat_timeout_sec = max(0.0, float(heartbeat_timeout_sec))
        if external_heartbeat_timeout_sec is not None:
            self.external_heartbeat_timeout_sec = max(0.0, float(external_heartbeat_timeout_sec))
        elif self.heartbeat_timeout_sec >= 10.0:
            self.external_heartbeat_timeout_sec = max(self.heartbeat_timeout_sec, 120.0)
        else:
            self.external_heartbeat_timeout_sec = self.heartbeat_timeout_sec
        self.last_poll_mono = time.monotonic()
        self.action_deadline_mono: Optional[float] = None
        self.task_deadline_mono: Optional[float] = None
        self._on_event = on_event
        self._listeners: List[Callable[[str], None]] = []
        self.click_queue: "queue.Queue[Tuple[float, float]]" = queue.Queue()
        self.input_queue: "queue.Queue[Tuple[str, str]]" = queue.Queue()

    def add_listener(self, callback: Callable[[str], None]) -> None:
        with self._lock:
            if callback not in self._listeners:
                self._listeners.append(callback)

    def remove_listener(self, callback: Callable[[str], None]) -> None:
        with self._lock:
            self._listeners = [cb for cb in self._listeners if cb is not callback]

    def _notify_listeners(self, kind: str) -> None:
        with self._lock:
            listeners = list(self._listeners)
        for cb in listeners:
            try:
                cb(kind)
            except Exception:
                pass

    def touch_poll(self) -> None:
        with self._lock:
            self.last_poll_mono = time.monotonic()

    def set_action_deadline_until(self, deadline_mono: Optional[float]) -> None:
        with self._lock:
            self.action_deadline_mono = float(deadline_mono) if deadline_mono is not None else None

    def set_action_deadline(self, timeout_sec: Optional[float]) -> None:
        if timeout_sec is not None and float(timeout_sec) > 0:
            self.set_action_deadline_until(time.monotonic() + float(timeout_sec))
        else:
            self.set_action_deadline_until(None)

    def set_task_deadline_until(self, deadline_mono: Optional[float]) -> None:
        with self._lock:
            if deadline_mono is None:
                self.task_deadline_mono = None
            else:
                val = float(deadline_mono)
                if self.task_deadline_mono is None or val < self.task_deadline_mono:
                    self.task_deadline_mono = val
        self._notify_listeners("state")

    def start_task_deadline(self, duration_sec: Optional[float]) -> Optional[float]:
        if duration_sec is not None and float(duration_sec) > 0:
            self.set_task_deadline_until(time.monotonic() + float(duration_sec))
        with self._lock:
            return self.task_deadline_mono

    def _active_heartbeat_limit_locked(self) -> float:
        if self.state in ("need_phone", "need_sms_code"):
            return self.external_heartbeat_timeout_sec
        return self.heartbeat_timeout_sec

    def is_timed_out(self) -> bool:
        with self._lock:
            if self.timed_out or self.timeout_requested:
                return True
            if self.task_deadline_mono is not None and time.monotonic() >= self.task_deadline_mono:
                return True
            return False

    def request_timeout(self, message: str = "") -> None:
        """发出内部超时中断信号但不立即推 failed 关 WS，留出宽限窗口供工作线程拍完现场截图。"""
        with self._lock:
            if self.state == "success" or self.timed_out:
                return
            self.timeout_requested = True
            self.cancelled = True
            if message and not self.message:
                self.message = message

    def mark_timed_out(self, message: str, *, screenshot_path: str = "") -> bool:
        with self._lock:
            if self.state == "success" or self.timed_out:
                return False
            self.timeout_requested = True
            self.timed_out = True
            self.cancelled = True
            self.state = "failed"
            self.message = message
            if screenshot_path:
                self.screenshot_path = screenshot_path
            self.live_frame_bytes = b""
            self.frame_seq = 0
            self.action_deadline_mono = None
        self.record_audit("failed", message)
        self._notify_listeners("state")
        return True

    def is_heartbeat_stale(self) -> bool:
        with self._lock:
            limit = self._active_heartbeat_limit_locked()
            if limit <= 0:
                return False
            return (time.monotonic() - self.last_poll_mono) > limit

    def record_audit(self, state: str, note: str) -> None:
        cb = self._on_event
        if callable(cb):
            try:
                cb(state, note)
            except Exception:
                pass

    def set_state(
        self,
        state: str,
        message: str,
        *,
        profile_dir: Optional[str] = None,
        screenshot_path: Optional[str] = None,
        clear_frame: bool = True,
    ) -> None:
        with self._lock:
            if self.timed_out:
                if state == "failed" and screenshot_path:
                    self.screenshot_path = screenshot_path
                    if profile_dir is not None:
                        self.profile_dir = profile_dir
                else:
                    return
            else:
                self.state = state
                self.message = message
                if profile_dir is not None:
                    self.profile_dir = profile_dir
                if screenshot_path is not None:
                    self.screenshot_path = screenshot_path
                if clear_frame and state != "need_captcha":
                    self.live_frame_bytes = b""
                    self.frame_seq = 0
                if state not in ("need_captcha", "need_phone", "need_sms_code"):
                    self.action_deadline_mono = None
        if not self.timed_out:
            self.record_audit(state, message)
        self._notify_listeners("state")

    def update_frame(self, frame_bytes: bytes, fmt: str = "jpeg") -> None:
        updated = False
        with self._lock:
            if self.state == "need_captcha" and not self.cancelled and not self.timed_out and not self.timeout_requested:
                new_bytes = bytes(frame_bytes or b"")
                # 仅当画面字节实际发生变化时递增帧号，静止画面不触发前端重复下载
                if new_bytes and new_bytes != self.live_frame_bytes:
                    self.live_frame_bytes = new_bytes
                    self.frame_format = str(fmt or "jpeg").lower()
                    self.frame_seq += 1
                    updated = True
        if updated:
            self._notify_listeners("frame")

    def get_live_frame_with_meta(self) -> Tuple[bytes, int, str]:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != "need_captcha":
                return b"", 0, self.frame_format
            return self.live_frame_bytes, self.frame_seq, self.frame_format

    def get_live_frame_with_seq(self) -> Tuple[bytes, int]:
        frame, seq, _fmt = self.get_live_frame_with_meta()
        return frame, seq

    def get_live_frame(self) -> bytes:
        frame, _ = self.get_live_frame_with_seq()
        return frame

    def push_click(self, nx: float, ny: float) -> bool:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != "need_captcha" or self.cancelled or self.timed_out or self.timeout_requested:
                return False
        cx = max(0.0, min(1.0, float(nx)))
        cy = max(0.0, min(1.0, float(ny)))
        self.click_queue.put((cx, cy))
        return True

    def push_input(self, expected_state: str, kind: str, value: str) -> bool:
        with self._lock:
            self.last_poll_mono = time.monotonic()
            if self.state != expected_state or self.cancelled or self.timed_out or self.timeout_requested:
                return False
            # 收到用户输入立即切回 running 并清空倒计时，防止前端回弹或重复提交
            self.state = "running"
            self.message = "已提交信息，请稍候..."
            self.action_deadline_mono = None
        self.input_queue.put((kind, str(value or "").strip()))
        self._notify_listeners("state")
        return True

    def cancel(self) -> None:
        with self._lock:
            self.cancelled = True
            self.live_frame_bytes = b""
            self.frame_seq = 0
        self._notify_listeners("state")

    def is_cancelled(self) -> bool:
        with self._lock:
            if self.cancelled or self.timed_out or self.timeout_requested:
                return True
            if self.task_deadline_mono is not None and time.monotonic() >= self.task_deadline_mono:
                return True
            limit = self._active_heartbeat_limit_locked()
            if limit > 0 and (time.monotonic() - self.last_poll_mono) > limit:
                self.cancelled = True
                self.live_frame_bytes = b""
                self.frame_seq = 0
                return True
            return False

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            now = time.monotonic()
            task_remaining_sec: Optional[int] = None
            if self.task_deadline_mono is not None and self.state not in ("success", "failed"):
                task_remaining_sec = max(0, int(round(self.task_deadline_mono - now)))

            effective_deadline: Optional[float] = None
            if self.state in ("need_captcha", "need_phone", "need_sms_code"):
                candidates = [d for d in (self.action_deadline_mono, self.task_deadline_mono) if d is not None]
                if candidates:
                    effective_deadline = min(candidates)
            elif self.state == "running" and self.task_deadline_mono is not None:
                effective_deadline = self.task_deadline_mono

            remaining_sec: Optional[int] = None
            if effective_deadline is not None and self.state in ("need_captcha", "need_phone", "need_sms_code", "running"):
                remaining_sec = max(0, int(round(effective_deadline - now)))

            return {
                "state": self.state,
                "message": self.message,
                "has_live_frame": bool(self.state == "need_captcha" and self.live_frame_bytes),
                "frame_seq": self.frame_seq if self.state == "need_captcha" else 0,
                "frame_format": self.frame_format,
                "has_screenshot": bool(self.state == "failed" and self.screenshot_path),
                "remaining_sec": remaining_sec,
                "task_remaining_sec": task_remaining_sec,
                "timed_out": self.timed_out,
            }


def _notify_controller(
    controller: Optional[LoginInteractionController],
    state: str,
    message: str,
) -> None:
    if controller is not None:
        controller.set_state(state, message)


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


def _save_screenshot(page: Any, email: str, tag: str, timeout_ms: int = 4000) -> str:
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
        try:
            page.screenshot(path=str(out_path), full_page=False, timeout=timeout_ms)
        except TypeError:
            page.screenshot(path=str(out_path), full_page=False)
        return str(out_path.resolve())
    except Exception as exc:
        logger.warning(f"[GoogleLogin] 保存截图失败: {exc}")
        return ""


@lru_cache(maxsize=1)
def _detect_desktop_chrome_ua() -> Optional[str]:
    """读取本机已安装 Chrome 主版本号并构造一致的桌面 User-Agent（消除 --headless=new 下的 HeadlessChrome 标识）。"""
    if os.name != "nt":
        return None
    major: Optional[str] = None
    try:
        import winreg

        for root in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
            for sub in (r"SOFTWARE\Google\Chrome\BLBeacon", r"SOFTWARE\WOW6432Node\Google\Chrome\BLBeacon"):
                try:
                    with winreg.OpenKey(root, sub) as key:
                        ver, _ = winreg.QueryValueEx(key, "version")
                        m = re.match(r"^(\d+)\.", str(ver or ""))
                        if m:
                            major = m.group(1)
                            break
                except OSError:
                    continue
            if major:
                break
    except Exception:
        pass

    if not major:
        for env_key in ("PROGRAMFILES", "PROGRAMFILES(X86)", "LOCALAPPDATA"):
            base = os.environ.get(env_key, "")
            app_dir = os.path.join(base, "Google", "Chrome", "Application") if base else ""
            if app_dir and os.path.isdir(app_dir):
                vers = [n for n in os.listdir(app_dir) if re.match(r"^\d+\.\d+\.\d+\.\d+$", n)]
                if vers:
                    latest = max(vers, key=lambda v: tuple(int(p) for p in v.split(".")))
                    major = latest.split(".", 1)[0]
                    break

    if not major:
        return None
    return (
        f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
    )


def _build_chrome_launch_options(
    profile_dir: str,
    proxy: Optional[str],
    *,
    headless: bool = True,
) -> Dict[str, Any]:
    """构建 Patchright Chrome 启动参数；后台静默模式使用 --headless=new 零桌面窗口且不抢占前台焦点。"""
    effective_proxy = get_proxy_url() if proxy is None else (proxy.strip() or None)
    args = [
        "--disable-restore-session-state",
        "--no-default-browser-check",
        "--mute-audio",
    ]
    if headless:
        args.extend(
            [
                "--headless=new",
                "--window-size=1280,820",
                "--disable-renderer-backgrounding",
                "--disable-background-timer-throttling",
                "--disable-backgrounding-occluded-windows",
            ]
        )
        desktop_ua = _detect_desktop_chrome_ua()
        if desktop_ua:
            args.append(f"--user-agent={desktop_ua}")

    launch_kwargs: Dict[str, Any] = {
        "user_data_dir": profile_dir,
        "channel": "chrome",
        "headless": False,
        "no_viewport": True,
        "args": args,
    }
    if effective_proxy:
        launch_kwargs["proxy"] = {"server": effective_proxy}
    return launch_kwargs


@contextmanager
def _open_safe_chrome(
    profile_dir: str,
    proxy: Optional[str],
    *,
    headless: bool = True,
    lock_timeout_sec: float = USER_DATA_LOCK_TIMEOUT_SEC,
) -> Iterator[Tuple[Any, Any]]:
    """使用 Patchright + 本机正版 Chrome 打开指定账号目录，退出时自动释放资源与锁。"""
    os.makedirs(profile_dir, exist_ok=True)
    launch_kwargs = _build_chrome_launch_options(profile_dir, proxy, headless=headless)

    with _user_data_dir_lock(profile_dir, timeout=max(0.1, float(lock_timeout_sec))):
        with sync_playwright() as pw:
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
        delay_ms = random.randint(35, 85)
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


def _normalize_text(text: str) -> str:
    """统一大小写与英文弯引号，避免 Google 不同语言/标点变体漏检。"""
    return str(text or "").replace("’", "'").replace("‘", "'").lower()


def _snapshot_alert_texts(page: Any) -> Set[str]:
    """提交前采集页面已有的提示容器文案，用于区分静态说明与提交后新产生的报错。"""
    seen: Set[str] = set()
    for sel in (".Ekjuhf", '[jsname="B34EJ"]', '[id$="-error"]', ".o6cuMc", '[role="alert"]', '[aria-live="assertive"]'):
        try:
            nodes = page.locator(sel)
            for idx in range(min(nodes.count(), 4)):
                item = nodes.nth(idx)
                if item.is_visible(timeout=100):
                    txt = re.sub(r"\s+", " ", str(item.inner_text(timeout=300) or "")).strip()
                    if txt:
                        seen.add(_normalize_text(txt))
        except Exception:
            continue
    return seen


def _extract_google_error_text(page: Any, *, ignore_texts: Optional[Set[str]] = None) -> str:
    """读取页面字段级内联错误提示（过滤左侧静态标题及提交前已存在的说明文案）。"""
    ignored = ignore_texts or set()
    strict_selectors = (".Ekjuhf", '[jsname="B34EJ"]', '[id$="-error"]', ".o6cuMc")
    fallback_selectors = ('[role="alert"]', '[aria-live="assertive"]')
    for sel in (*strict_selectors, *fallback_selectors):
        try:
            nodes = page.locator(sel)
            for idx in range(min(nodes.count(), 4)):
                item = nodes.nth(idx)
                if item.is_visible(timeout=150):
                    txt = re.sub(r"\s+", " ", str(item.inner_text(timeout=500) or "")).strip()
                    if not txt:
                        continue
                    low_txt = _normalize_text(txt)
                    has_known_err = any(h in low_txt for h in _KNOWN_ERROR_HINTS)
                    if low_txt.startswith(_GENERIC_NOTICE_PREFIXES) and not has_known_err:
                        continue
                    if low_txt in ignored and not has_known_err:
                        continue
                    return txt[:150]
        except Exception:
            continue

    low_body = _normalize_text(_body_text(page))
    for phrase in (
        "此号码用于验证的次数过多。请换个电话号码",
        "此电话号码无法用于进行验证",
        "此电话号码无法用于验证",
        "this phone number has already been used too many times",
        "this phone number cannot be used for verification",
        "this phone number can't be used",
        "位数不正确",
        "验证码错误",
        "验证码有误",
        "wrong number of digits",
        "wrong code",
        "incorrect code",
    ):
        if phrase in low_body:
            return phrase
    return ""


def _is_non_sms_input_element(loc: Any) -> bool:
    """排除邮箱/密码/2FA TOTP/手机号输入框，防止泛化输入选择器误撞。"""
    try:
        el_id = str(loc.get_attribute("id") or "").lower()
        el_name = str(loc.get_attribute("name") or "").lower()
        el_type = str(loc.get_attribute("type") or "").lower()
    except Exception:
        return False
    combined = f"{el_id} {el_name}"
    if any(tok in combined for tok in ("totp", "passwd", "password", "identifier", "phonenumber")):
        return True
    if el_type in ("password", "email"):
        return True
    return False


def _detect_sms_code_input(
    page: Any,
    *,
    low_body: Optional[str] = None,
    low_url: Optional[str] = None,
) -> Optional[Any]:
    if low_url is None:
        low_url = str(getattr(page, "url", "") or "").lower()
    if "/challenge/totp" in low_url or _first_visible(page, ("input#totpPin", 'input[name="totpPin"]')) is not None:
        return None
    if _first_visible(page, _PHONE_SELECTORS) is not None:
        return None
    if _first_visible(page, ("input#identifierId", 'input[name="Passwd"]', 'input[type="password"]')) is not None:
        return None
    parsed = urlparse(low_url)
    if parsed.netloc == "gds.google.com":
        return None

    if low_body is None:
        low_body = _normalize_text(_body_text(page))
    if "身份验证器" in low_body or "authenticator" in low_body:
        return None

    direct = _first_visible(page, _SMS_CODE_SELECTORS)
    if direct is not None and not _is_non_sms_input_element(direct):
        return direct

    if "/challenge/selection" in low_url or "/challenge/dp" in low_url:
        return None

    # 新版 Material 短信/安全码核验页可能不带固定 id/name，结合页面上下文兜底识别
    is_idv_page = any(h in low_url for h in ("/challenge/iap", "/challenge/ipp", "/challenge/idv", "/challenge/ootp"))
    has_code_hint = any(
        h in low_body
        for h in (
            "g-",
            "验证码",
            "安全码",
            "verification code",
            "security code",
            "enter the code",
            "enter code",
            "6-digit",
            "6 位数",
            "6位数",
            "text message",
        )
    )
    if is_idv_page or has_code_hint:
        cand = _first_visible(page, ('input[type="tel"]', 'input[type="number"]', 'input[type="text"]'))
        if cand is not None and not _is_non_sms_input_element(cand):
            return cand
    return None


def _is_qr_verify_page(low_url: str, low_body: str) -> bool:
    if "g.co/verify/" in low_body:
        return True
    return any(
        h in low_body
        for h in (
            "扫描二维码",
            "使用您的手机扫描二维码",
            "扫描上方二维码",
            "scan the qr",
            "scan qr code",
            "scan this qr",
        )
    )


def _is_device_security_code_page(low_url: str, low_body: str) -> bool:
    if "/challenge/ootp" in low_url:
        return True
    if "安全码" in low_body and any(
        h in low_body for h in ("设置应用", "安全性与登录", "管理您的 google 账号", "打开您的")
    ):
        return True
    if "security code" in low_body and any(
        h in low_body for h in ("settings app", "manage your google account", "signing in to google", "security")
    ):
        return True
    return False


def _extract_device_name(body_text: str) -> str:
    txt = str(body_text or "")
    for pat in (
        r"打开您的\s*([^\r\n•·]{2,36})",
        r"open the settings app on your\s+([^\r\n.,;]{2,36})",
        r"on your\s+([^\r\n.,;]{2,36}),?\s+open",
    ):
        m = re.search(pat, txt, re.IGNORECASE)
        if m:
            dev = re.sub(r"\s+", " ", m.group(1)).strip(" .,:;，。：")
            if dev and "google" not in dev.lower() and "设置" not in dev:
                return dev
    return ""


def _extract_masked_phone_tail(body_text: str) -> str:
    m = _MASKED_PHONE_RE.search(str(body_text or ""))
    return m.group(1) if m else ""


def _has_auth_cookies(context: Any) -> bool:
    try:
        cookies = list(context.cookies(["https://accounts.google.com", "https://myaccount.google.com"]) or [])
    except TypeError:
        cookies = list(context.cookies() or [])
    except Exception:
        cookies = []

    names = {str(c.get("name") or "") for c in cookies if isinstance(c, dict) and str(c.get("value") or "").strip()}
    auth_names = names & _AUTH_COOKIE_NAMES
    return len(auth_names) >= 2 and bool(auth_names & _CORE_SID_COOKIES)


def _is_logged_in(page: Any, context: Any, email: str) -> bool:
    url = str(getattr(page, "url", "") or "")
    parsed = urlparse(url)
    if parsed.netloc.lower() != "myaccount.google.com":
        return False
    if parsed.path.lower().startswith("/intro"):
        return False

    if not _has_auth_cookies(context):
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


def _classify_page(
    page: Any,
    context: Any = None,
    email: str = "",
) -> Tuple[str, Any]:
    """
    单一真源页面状态分类器：一次采样 URL 与页面正文，按互斥优先级判定当前页面所属状态，
    消除多步骤函数重复探测导致的竞态误判（如 TOTP/SMS 串台、GDS 引导页误跳重输邮箱）。
    """
    url = str(getattr(page, "url", "") or "")
    low_url = url.lower()
    parsed = urlparse(low_url)
    host = parsed.netloc
    body_text = _body_text(page)
    low_body = _normalize_text(body_text)

    if context is not None and email and _is_logged_in(page, context, email):
        return "logged_in", None

    # 1. 终局拦截（不可自动通过，需明确提示并截图交给售后）
    if "/disabled" in low_url or any(
        h in low_body for h in ("your account has been disabled", "account disabled", "账号已停用", "您的账号已被停用")
    ):
        return "account_disabled", "该 Google 账号已被停用（账号本身异常，按规则不予退款）"

    if "/signin/rejected" in low_url or any(
        h in low_body
        for h in (
            "this browser or app may not be secure",
            "try using a different browser",
            "couldn't sign you in",
            "此浏览器或应用可能不安全",
            "请尝试使用其他浏览器",
            "无法让您登录",
        )
    ):
        return "browser_rejected", "当前账号暂无法通过自动验证，请稍后重试或联系客服"

    if any(h in low_body for h in ("couldn't find your google account", "找不到您的 google 账号", "找不到您的google账号")):
        return "account_not_found", "未找到该 Google 账号，请核对邮箱"

    pwd_loc = _first_visible(page, ('input[name="Passwd"]', 'input[type="password"]'))
    if (
        ("/challenge/pwd" in low_url or pwd_loc is not None)
        and any(h in low_body for h in ("wrong password", "incorrect password", "密码错误", "密码有误"))
    ):
        return "wrong_password", "账号密码错误，请核对后重试"

    # 2. 扫码验证直接失败交售后（禁止把扫码转交给客户）
    if _is_qr_verify_page(low_url, low_body):
        return "qr_verify", "当前账号触发手机扫码验证，系统暂不支持自动处理，请联系售后协助"

    # 3. 登录后引导/资料补全页（必须在邮箱/密码/手机选择器之前判定，防止 GDS 辅助邮箱框撞登录框）
    if any(h in low_url for h in _DISMISS_INTERSTITIAL_HINTS) or (
        host == "accounts.google.com"
        and "/challenge/" not in low_url
        and ("passkey" in low_body or "通行密钥" in low_body)
    ):
        return "interstitial_dismiss", None

    if _SPEEDBUMP_URL_HINT in low_url and "/challenge/" not in low_url:
        return "interstitial_speedbump", None

    if host == "myaccount.google.com" and parsed.path.startswith("/intro"):
        return "intro_unauth", None

    # 4. 标准登录/2FA 步骤（TOTP 严格优先于 SMS 与 reCAPTCHA）
    totp_loc = _first_visible(page, ("input#totpPin", 'input[name="totpPin"]'))
    if "/challenge/totp" in low_url or totp_loc is not None:
        if any(h in low_body for h in ("wrong code", "invalid code", "验证码有误", "代码有误", "验证码错误")):
            return "invalid_totp", "两步验证码有误或已过期，请核对 2FA 密钥或重新获取 6 位验证码后重试"
        if totp_loc is not None:
            return "totp_input", totp_loc

    if pwd_loc is not None:
        return "password_input", pwd_loc

    if host != "gds.google.com" and "/challenge/captcha" not in low_url and "/challenge/recaptcha" not in low_url:
        email_loc = _first_visible(page, ("input#identifierId", 'input[type="email"]'))
        if email_loc is not None:
            return "email_input", email_loc

    if "/accountchooser" in low_url or _first_visible(page, ("[data-identifier]",)) is not None:
        return "account_chooser", None

    auth_tile = _first_visible(page, ('[data-challengetype="6"]',))
    if auth_tile is not None:
        return "totp_selection", auth_tile

    # 5. 白名单交互挑战（reCAPTCHA / 手机 / 短信 / 设备安全码）
    if (
        "/challenge/captcha" in low_url
        or "/challenge/recaptcha" in low_url
        or _first_visible(page, ('iframe[src*="recaptcha"]', 'iframe[title*="reCAPTCHA"]', "#captchaimg", 'input[name="ca"]'))
        is not None
        or any(
            h in low_body
            for h in ("type the text you hear or see", "confirm you're not a robot", "请输入您看到或听到的文字", "人机身份验证", "证明您不是自动程序")
        )
    ):
        return "captcha", "触发 Google 人机验证（reCAPTCHA），需要人工处理"

    phone_loc = _first_visible(page, _PHONE_SELECTORS)
    if phone_loc is not None:
        return "phone_input", phone_loc

    sms_loc = _detect_sms_code_input(page, low_body=low_body, low_url=low_url)
    if sms_loc is not None:
        if _is_device_security_code_page(low_url, low_body):
            return "device_security_code", sms_loc
        return "sms_code_input", sms_loc

    if "/challenge/" in low_url and "/challenge/selection" not in low_url:
        has_send_target = bool(_MASKED_PHONE_RE.search(body_text)) or (
            "将验证码发送到" in low_body or "send a verification code to" in low_body or "get a verification code" in low_body
        )
        if has_send_target:
            choice_btn = _visible_button(page, _PHONE_SMS_CHOICE_BTN_RE)
            if choice_btn is not None:
                return "phone_send_choice", choice_btn

    if any(h in low_url for h in ("/challenge/iap", "/challenge/ipp", "/challenge/idv", "/challenge/ootp")):
        return "phone_unknown", None

    if "/challenge/" in low_url:
        return "other_challenge", None

    return "loading", None


def _detect_blocker(page: Any) -> Optional[Tuple[str, str]]:
    """兼容旧调用方与单测：直接基于 `_classify_page` 单一真源投影为阻断标签。"""
    kind, payload = _classify_page(page)
    if kind in ("account_disabled", "browser_rejected", "account_not_found", "wrong_password", "invalid_totp", "captcha", "qr_verify"):
        return kind, str(payload)
    if kind in ("phone_input", "phone_send_choice", "sms_code_input", "device_security_code", "phone_unknown"):
        return "phone_verify", "需要完成手机验证"
    return None


def _wait_screenshot_ready(
    page: Any,
    kind: str,
    *,
    task_deadline: Optional[float] = None,
) -> None:
    """终局如 account_disabled / browser_rejected 刚跳转时正文可能尚未渲染，短暂等待正文出现后再截图留证。"""
    if kind not in ("account_disabled", "browser_rejected"):
        return
    for _ in range(10):
        if _is_deadline_exceeded(task_deadline):
            break
        if _body_text(page).strip():
            return
        _human_pause(200, 260, page=page)


def _wait_state_change(
    page: Any,
    context: Any,
    email: str,
    from_kind: str,
    *,
    timeout_sec: float = 15.0,
    controller: Optional[LoginInteractionController] = None,
    task_deadline: Optional[float] = None,
    ignore_alerts: Optional[Set[str]] = None,
) -> Tuple[str, Any, str]:
    """提交后等待页面离开当前状态或出现明确错误提示。返回 `(new_kind, payload, err_text)`。"""
    start = time.monotonic()
    deadline = start + timeout_sec
    if task_deadline is not None:
        deadline = min(deadline, float(task_deadline))
    while time.monotonic() < deadline:
        if _is_deadline_exceeded(task_deadline) or (controller is not None and controller.is_timed_out()):
            return "task_timeout", None, ""
        if controller is not None and controller.is_cancelled():
            return "cancelled", None, ""
        kind, payload = _classify_page(page, context, email)
        if kind != from_kind and kind not in ("loading", "phone_unknown"):
            return kind, payload, ""
        if (time.monotonic() - start) >= 0.8:
            err_txt = _extract_google_error_text(page, ignore_texts=ignore_alerts)
            if err_txt:
                return kind, payload, err_txt
        _human_pause(150, 240, page=page)
    if _is_deadline_exceeded(task_deadline) or (controller is not None and controller.is_timed_out()):
        return "task_timeout", None, ""
    kind, payload = _classify_page(page, context, email)
    err_txt = _extract_google_error_text(page, ignore_texts=ignore_alerts)
    return kind, payload, err_txt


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


def _read_viewport_size(page: Any) -> Tuple[float, float]:
    """查询一次浏览器 CSS 视口宽高，供高频率点击坐标映射复用。"""
    vw, vh = 1280.0, 720.0
    eval_fn = getattr(page, "evaluate", None)
    if callable(eval_fn):
        try:
            dims = eval_fn("() => ({w: window.innerWidth || 1280, h: window.innerHeight || 720})")
            if isinstance(dims, dict):
                vw = max(100.0, float(dims.get("w") or 1280.0))
                vh = max(100.0, float(dims.get("h") or 720.0))
        except Exception:
            pass
    return vw, vh


def _click_normalized_viewport(
    page: Any,
    nx: float,
    ny: float,
    *,
    viewport: Optional[Tuple[float, float]] = None,
) -> None:
    """将前端归一化坐标 (0~1) 映射到浏览器 CSS 视口坐标并执行拟真低延迟物理点击。"""
    vw, vh = viewport if viewport is not None else _read_viewport_size(page)
    tx = max(1.0, min(vw - 1.0, float(nx) * vw))
    ty = max(1.0, min(vh - 1.0, float(ny) * vh))
    mouse = page.mouse
    mouse.move(tx, ty, steps=random.randint(3, 5))
    _human_pause(15, 35, page=page)
    mouse.down()
    _human_pause(20, 45, page=page)
    mouse.up()


def _interact_captcha(
    page: Any,
    context: Any,
    email: str,
    controller: LoginInteractionController,
    timeout_sec: float = 300.0,
    *,
    task_deadline: Optional[float] = None,
    timeout_msg: str = "本次验证已超过 5 分钟总时限，已自动停止",
) -> Optional[Tuple[str, str]]:
    """白名单 1：通过 CDP Screencast 推流人机验证画面并中继用户点击，直到脱离人机验证页。"""
    now_start = time.monotonic()
    effective_deadline = now_start + timeout_sec
    if task_deadline is not None:
        effective_deadline = min(effective_deadline, float(task_deadline))

    controller.set_action_deadline_until(effective_deadline)
    controller.set_state(
        "need_captcha",
        "请直接在下方画面中点击验证框或按提示选图",
    )

    viewport = list(_read_viewport_size(page))
    cdp: Any = None
    pending_frames: List[Tuple[int, str, Dict[str, Any]]] = []
    got_screencast_frame = False

    new_cdp_fn = getattr(context, "new_cdp_session", None)
    if callable(new_cdp_fn):
        try:
            cdp = new_cdp_fn(page)

            def _on_screencast_frame(params: Dict[str, Any]) -> None:
                # 仅入队不重入 cdp.send，避免 Playwright 同步 greenlet 回调冲突
                sid = params.get("sessionId")
                data = params.get("data")
                if sid is not None and data:
                    pending_frames.append((int(sid), str(data), dict(params.get("metadata") or {})))

            cdp.on("Page.screencastFrame", _on_screencast_frame)
            cdp.send(
                "Page.startScreencast",
                {
                    "format": "jpeg",
                    "quality": CAPTCHA_SCREENCAST_QUALITY,
                    "maxWidth": CAPTCHA_SCREENCAST_MAX_WIDTH,
                    "maxHeight": CAPTCHA_SCREENCAST_MAX_HEIGHT,
                    "everyNthFrame": 1,
                },
            )
        except Exception as exc:
            logger.debug(f"[GoogleLogin] CDP Screencast 启动降级为截图轮询: {exc}")
            if cdp is not None:
                try:
                    cdp.detach()
                except Exception:
                    pass
                cdp = None

    next_capture_mono = 0.0
    burst_until_mono = 0.0
    next_dom_check_mono = 0.0
    last_url = str(getattr(page, "url", "") or "")
    entered_mono = time.monotonic()

    try:
        while time.monotonic() < effective_deadline:
            if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
                return "task_timeout", timeout_msg
            if controller.is_cancelled():
                controller.set_state("running", "任务已取消")
                return "cancelled", "核验任务已取消"

            now_mono = time.monotonic()
            had_click = False
            try:
                nx, ny = controller.click_queue.get_nowait()
                try:
                    _click_normalized_viewport(page, nx, ny, viewport=(viewport[0], viewport[1]))
                    had_click = True
                except Exception as exc:
                    logger.warning(f"[GoogleLogin] 转发前端点击失败: {exc}")
            except queue.Empty:
                pass

            if had_click:
                now_mono = time.monotonic()
                next_capture_mono = 0.0
                burst_until_mono = now_mono + CAPTCHA_BURST_WINDOW_SEC
                next_dom_check_mono = min(next_dom_check_mono, now_mono + 0.15)

            if cdp is not None and pending_frames:
                batch = list(pending_frames)
                pending_frames.clear()
                for sid, _data, _meta in batch:
                    try:
                        cdp.send("Page.screencastFrameAck", {"sessionId": sid})
                    except Exception:
                        pass
                _last_sid, last_b64, last_meta = batch[-1]
                try:
                    dw = float(last_meta.get("deviceWidth") or 0)
                    dh = float(last_meta.get("deviceHeight") or 0)
                    if dw > 100.0 and dh > 100.0:
                        viewport[0] = dw
                        viewport[1] = dh
                    jpg = base64.b64decode(last_b64)
                    controller.update_frame(jpg, fmt="jpeg")
                    got_screencast_frame = True
                except Exception:
                    pass

            need_fallback_capture = (cdp is None) or (
                not got_screencast_frame and (now_mono - entered_mono) >= 0.12
            )
            if need_fallback_capture and (had_click or now_mono >= next_capture_mono):
                try:
                    if cdp is not None:
                        res = cdp.send(
                            "Page.captureScreenshot",
                            {"format": "jpeg", "quality": CAPTCHA_FRAME_JPEG_QUALITY},
                        )
                        jpg = base64.b64decode(res["data"])
                    else:
                        jpg = page.screenshot(
                            type="jpeg",
                            quality=CAPTCHA_FRAME_JPEG_QUALITY,
                            full_page=False,
                        )
                    controller.update_frame(jpg, fmt="jpeg")
                except Exception:
                    pass
                interval = CAPTCHA_BURST_CAPTURE_SEC if now_mono < burst_until_mono else CAPTCHA_IDLE_CAPTURE_SEC
                next_capture_mono = time.monotonic() + interval

            cur_url = str(getattr(page, "url", "") or "")
            if cur_url != last_url or now_mono >= next_dom_check_mono:
                last_url = cur_url
                next_dom_check_mono = now_mono + CAPTCHA_DOM_CHECK_INTERVAL_SEC

                kind, _payload = _classify_page(page, context, email)
                if kind == "logged_in":
                    controller.set_state("running", "人机验证已通过，正在确认结果...")
                    return None
                if kind not in ("captcha", "loading"):
                    controller.set_state("running", "人机验证已通过，正在继续下一步...")
                    return None

            if controller.click_queue.empty():
                t_pump0 = time.monotonic()
                wait_fn = getattr(page, "wait_for_timeout", None)
                if callable(wait_fn):
                    try:
                        wait_fn(CAPTCHA_LOOP_PUMP_MS)
                    except Exception:
                        time.sleep(CAPTCHA_LOOP_PUMP_MS / 1000.0)
                else:
                    time.sleep(CAPTCHA_LOOP_PUMP_MS / 1000.0)
                if (time.monotonic() - t_pump0) < 0.005:
                    time.sleep(0.01)
    finally:
        if cdp is not None:
            try:
                cdp.send("Page.stopScreencast")
            except Exception:
                pass
            try:
                cdp.detach()
            except Exception:
                pass

    if _is_deadline_exceeded(task_deadline) or controller.is_timed_out():
        return "task_timeout", timeout_msg
    return "captcha_timeout", "人机验证等待超时，请重试"


def _wait_user_input(
    controller: LoginInteractionController,
    expected_kind: str,
    timeout_sec: float,
    *,
    deadline_mono: Optional[float] = None,
) -> Optional[str]:
    deadline = deadline_mono if deadline_mono is not None else (time.monotonic() + timeout_sec)
    while time.monotonic() < deadline:
        if controller.is_cancelled() or controller.is_timed_out():
            return None
        rem = max(0.02, min(0.25, deadline - time.monotonic()))
        try:
            kind, val = controller.input_queue.get(timeout=rem)
            if kind == expected_kind and val:
                return val
        except queue.Empty:
            continue
    return None


def normalize_phone_number(raw_phone: str) -> Tuple[str, bool]:
    """
    规范化手机号并默认补全中国区号 `+86`。
    返回 `(规范化国际格式手机号, 是否为中国号码)`。
    """
    cleaned = re.sub(r"[\s\-()]+", "", str(raw_phone or "").strip())
    if not cleaned:
        raise ValueError("手机号不能为空")

    if cleaned.startswith("+"):
        digits = re.sub(r"\D+", "", cleaned[1:])
        if not digits:
            raise ValueError("手机号格式无效")
        return f"+{digits}", digits.startswith("86")

    if cleaned.startswith("00") and len(cleaned) > 2:
        digits = re.sub(r"\D+", "", cleaned[2:])
        if not digits:
            raise ValueError("手机号格式无效")
        return f"+{digits}", digits.startswith("86")

    digits = re.sub(r"\D+", "", cleaned)
    if not digits:
        raise ValueError("手机号格式无效")
    if len(digits) == 13 and digits.startswith("861"):
        return f"+{digits}", True
    return f"+86{digits}", True


def _select_china_country(page: Any) -> None:
    """若页面存在国家/地区选择框且当前非中国(+86)，优先切换为中国(+86)。"""
    # 1. 原生 <select> 下拉框（经典 Google 验证页）
    for sel in ("select#countryList", 'select[name="country"]', 'select[aria-label*="国家"]', 'select[aria-label*="Country"]', "select"):
        try:
            loc = page.locator(sel).first
            if loc.count() == 0 or not loc.is_visible(timeout=200):
                continue
            eval_fn = getattr(loc, "evaluate", None)
            if callable(eval_fn):
                cn_val = eval_fn(
                    """(s) => {
                        const opts = Array.from(s.options || []);
                        const match = opts.find(o => o.value === 'CN' || /\\+86|中国|China/i.test(o.text || ''));
                        return match ? match.value : '';
                    }"""
                )
                if cn_val:
                    loc.select_option(value=str(cn_val))
                    _human_pause(250, 450, page=page)
                    return
        except Exception:
            continue

    # 2. Material 自定义下拉框（新版 Google 手机验证页）
    trigger = _first_visible(
        page,
        (
            '[aria-label*="国家"]',
            '[aria-label*="Country"]',
            '[aria-label*="country"]',
            'div#countryList[role="listbox"]',
            'div[role="listbox"]',
            '[role="combobox"]',
        ),
        timeout_ms=200,
    )
    if trigger is None:
        return
    try:
        cur_txt = f"{trigger.get_attribute('aria-label') or ''} {trigger.inner_text(timeout=300) or ''}"
        if _CN_OPTION_RE.search(cur_txt):
            return
        _human_click(page, trigger)
        _human_pause(300, 500, page=page)

        for opt_sel in ('[role="option"][data-value="CN"]', '[data-country-code="CN"]', 'li[data-value="CN"]'):
            opt = _first_visible(page, (opt_sel,), timeout_ms=400)
            if opt is not None:
                _human_click(page, opt)
                _human_pause(250, 450, page=page)
                return

        opts = page.locator('[role="option"], li[role="menuitem"], [data-value]').filter(has_text=_CN_OPTION_RE)
        for idx in range(min(opts.count(), 5)):
            cand = opts.nth(idx)
            if cand.is_visible(timeout=300):
                _human_click(page, cand)
                _human_pause(250, 450, page=page)
                return

        try:
            page.keyboard.press("Escape")
        except Exception:
            pass
    except Exception:
        pass


def _format_phone_retry_prompt(err_txt: str) -> str:
    low = _normalize_text(err_txt)
    if any(k in low for k in ("次数过多", "too many", "already used", "already been used")):
        return "该手机号用于验证次数过多，请换一个新手机号重试（默认 +86，直接填 11 位即可）"
    if err_txt:
        return f"{err_txt} — 请换一个新手机号重试（默认 +86，直接填 11 位即可）"
    return "该手机号无法通过验证，请换一个新手机号重试（默认 +86，直接填 11 位即可）"


def _mask_phone_tail(phone: str) -> str:
    digits = re.sub(r"\D+", "", str(phone or ""))
    return f"尾号{digits[-4:]}" if len(digits) >= 4 else "未知号码"


def _format_code_retry_prompt(err_txt: str, *, is_device_security_code: bool) -> str:
    if is_device_security_code:
        prefix = f"{err_txt} — " if err_txt else ""
        return f"{prefix}请核对手机上的 10 位安全码后重新输入（注意区分数字 0 与字母 O）"
    if err_txt:
        return f"{err_txt} — 请核对短信验证码后重新输入"
    return "验证码校验未通过，请核对后重新输入"


def _interact_phone_input(
    page: Any,
    context: Any,
    email: str,
    controller: LoginInteractionController,
    timeout_sec: float = 300.0,
    *,
    task_deadline: Optional[float] = None,
    timeout_msg: str = "本次验证已超过 5 分钟总时限，已自动停止",
) -> Optional[Tuple[str, str]]:
    """白名单 2：输入手机号（支持原绑定尾号提醒、基线去重报错及有限次原地换号）。"""
    masked_tail = _extract_masked_phone_tail(_body_text(page))
    if masked_tail:
        prompt_msg = (
            f"Google 需要确认您账号原绑定的手机号（尾号 {masked_tail}），"
            "请填写完整手机号（默认 +86，直接填 11 位即可）"
        )
    else:
        prompt_msg = "需要验证手机短信，默认 +86（直接填 11 位手机号即可；其他国家请以 +区号 开头）"

    stage_deadline = time.monotonic() + timeout_sec
    if task_deadline is not None:
        stage_deadline = min(stage_deadline, float(task_deadline))

    attempts_used = 0
    while attempts_used < _MAX_PHONE_ATTEMPTS:
        if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
            return "task_timeout", timeout_msg
        if time.monotonic() >= stage_deadline:
            return "phone_timeout", "等待输入手机号超时"

        phone_loc = _first_visible(page, _PHONE_SELECTORS, timeout_ms=3000)
        if phone_loc is None:
            cur_kind, _ = _classify_page(page, context, email)
            if cur_kind not in ("phone_input", "loading"):
                return None
            return "phone_input_missing", "当前页面需要手机或身份验证，请查看下方截图"

        controller.set_action_deadline_until(stage_deadline)
        controller.set_state("need_phone", prompt_msg)
        raw_phone = _wait_user_input(controller, "phone", timeout_sec, deadline_mono=stage_deadline)
        if not raw_phone:
            if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
                return "task_timeout", timeout_msg
            if controller.is_cancelled():
                return "cancelled", "页面已关闭或已取消验证"
            return "phone_timeout", "等待输入手机号超时"

        try:
            phone_number, is_china = normalize_phone_number(raw_phone)
        except ValueError as exc:
            prompt_msg = f"{exc}，请重新输入手机号（默认 +86，直接填 11 位数字即可）"
            continue

        attempts_used += 1
        tail = _mask_phone_tail(phone_number)
        controller.record_audit("phone_submit", f"第{attempts_used}次提交手机号({tail})")
        controller.set_state("running", "正在提交手机号并发送验证码，请稍候...")

        pre_alerts = _snapshot_alert_texts(page)
        if is_china:
            _select_china_country(page)
            phone_loc = _first_visible(page, _PHONE_SELECTORS, timeout_ms=2000) or phone_loc
        _human_type(page, phone_loc, phone_number)
        _human_pause(220, 420, page=page)

        next_btn = _first_visible(page, ("#idvanyphonecollectNext button", "#idvanyphonecollectNext"))
        if next_btn is not None:
            _human_click(page, next_btn)
        else:
            btn = _visible_button(page, _PHONE_SUBMIT_RE)
            if btn is not None:
                _human_click(page, btn)
            else:
                try:
                    phone_loc.press("Enter", timeout=3000)
                except Exception:
                    page.keyboard.press("Enter")

        new_kind, _payload, err_txt = _wait_state_change(
            page,
            context,
            email,
            "phone_input",
            timeout_sec=15.0,
            controller=controller,
            task_deadline=task_deadline,
            ignore_alerts=pre_alerts,
        )
        if new_kind == "task_timeout":
            return "task_timeout", timeout_msg
        if new_kind == "cancelled":
            return "cancelled", "验证已取消"
        if new_kind not in ("phone_input", "loading", "phone_unknown") and not err_txt:
            return None

        if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
            return "task_timeout", timeout_msg

        can_retry_phone = (
            attempts_used < _MAX_PHONE_ATTEMPTS
            and time.monotonic() < stage_deadline
            and _first_visible(page, _PHONE_SELECTORS, timeout_ms=400) is not None
            and (not err_txt or any(h in _normalize_text(err_txt) for h in _PHONE_RETRYABLE_HINTS))
        )
        if can_retry_phone:
            prompt_msg = _format_phone_retry_prompt(err_txt)
            controller.record_audit("phone_rejected", f"第{attempts_used}次手机号({tail})被拒: {err_txt or '未进入短信页'}")
            logger.warning(
                f"[GoogleLogin] 手机号不可用，回退等待换号 ({attempts_used}/{_MAX_PHONE_ATTEMPTS}) | email={email} | 提示={err_txt}"
            )
            continue

        return "phone_submit_failed", f"手机号提交失败：{err_txt or '该手机号暂无法接收验证码，请换号重试或查看截图'}"

    return "phone_submit_failed", "多次更换手机号均未通过验证，请查看下方截图"


def _interact_code_input(
    page: Any,
    context: Any,
    email: str,
    controller: LoginInteractionController,
    *,
    is_device_security_code: bool = False,
    timeout_sec: float = 300.0,
    task_deadline: Optional[float] = None,
    timeout_msg: str = "本次验证已超过 5 分钟总时限，已自动停止",
) -> Optional[Tuple[str, str]]:
    """白名单 3：输入短信验证码或设备 10 位安全码（支持准确引导、去空格清理及有限次原地重输）。"""
    body_text = _body_text(page)
    if is_device_security_code:
        dev = _extract_device_name(body_text)
        dev_hint = f"「{dev}」" if dev else "已绑定手机"
        prompt_msg = (
            f"当前需要设备安全码（非短信）：请打开您 {dev_hint} 的"
            "「设置 → Google → 管理您的 Google 账号 → 安全性与登录 → 安全码」，输入显示的 10 位安全码"
        )
        running_msg = "正在校验设备安全码，请稍候..."
        fail_prefix = "设备安全码校验失败"
        expected_kind = "device_security_code"
    else:
        tail = _extract_masked_phone_tail(body_text)
        tail_hint = f"（尾号 {tail}）" if tail else ""
        prompt_msg = f"验证码短信已发送{tail_hint}，请输入收到的短信验证码"
        running_msg = "正在校验短信验证码，请稍候..."
        fail_prefix = "短信验证码校验失败"
        expected_kind = "sms_code_input"

    stage_deadline = time.monotonic() + timeout_sec
    if task_deadline is not None:
        stage_deadline = min(stage_deadline, float(task_deadline))

    for attempt in range(1, _MAX_CODE_ATTEMPTS + 1):
        if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
            return "task_timeout", timeout_msg
        if time.monotonic() >= stage_deadline:
            return "sms_timeout", "等待输入验证码超时"

        sms_loc = _detect_sms_code_input(page)
        if sms_loc is None:
            cur_kind, _ = _classify_page(page, context, email)
            if cur_kind not in ("sms_code_input", "device_security_code", "loading"):
                return None
            return "sms_input_missing", "未能识别验证码输入框，请查看下方截图"

        controller.set_action_deadline_until(stage_deadline)
        controller.set_state("need_sms_code", prompt_msg)
        sms_code = _wait_user_input(controller, "sms_code", timeout_sec, deadline_mono=stage_deadline)
        if not sms_code:
            if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
                return "task_timeout", timeout_msg
            if controller.is_cancelled():
                return "cancelled", "页面已关闭或已取消验证"
            return "sms_timeout", "等待输入验证码超时"

        clean_code = re.sub(r"^\s*g-\s*", "", sms_code, flags=re.IGNORECASE).strip()
        clean_code = re.sub(r"[\s\-]+", "", clean_code) or sms_code.strip()
        controller.set_state("running", running_msg)

        pre_alerts = _snapshot_alert_texts(page)
        _human_type(page, sms_loc, clean_code)
        _human_pause(220, 420, page=page)

        sms_next = _first_visible(page, ("#idvPreregisteredPhoneNext button", "#idvanyphoneverifyNext button"))
        if sms_next is not None:
            _human_click(page, sms_next)
        else:
            btn = _visible_button(page, _SMS_SUBMIT_RE)
            if btn is not None:
                _human_click(page, btn)
            else:
                try:
                    sms_loc.press("Enter", timeout=3000)
                except Exception:
                    page.keyboard.press("Enter")

        new_kind, _payload, err_txt = _wait_state_change(
            page,
            context,
            email,
            expected_kind,
            timeout_sec=15.0,
            controller=controller,
            task_deadline=task_deadline,
            ignore_alerts=pre_alerts,
        )
        if new_kind == "task_timeout":
            return "task_timeout", timeout_msg
        if new_kind == "cancelled":
            return "cancelled", "验证已取消"
        if new_kind not in ("sms_code_input", "device_security_code", "loading", "phone_unknown") and not err_txt:
            return None

        if controller.is_timed_out() or _is_deadline_exceeded(task_deadline):
            return "task_timeout", timeout_msg

        can_retry_code = (
            attempt < _MAX_CODE_ATTEMPTS
            and time.monotonic() < stage_deadline
            and bool(err_txt)
            and any(h in _normalize_text(err_txt) for h in _CODE_RETRYABLE_HINTS)
            and _detect_sms_code_input(page) is not None
        )
        if can_retry_code:
            prompt_msg = _format_code_retry_prompt(err_txt, is_device_security_code=is_device_security_code)
            controller.record_audit("code_rejected", f"第{attempt}次验证码被拒: {err_txt}")
            continue

        return "sms_code_failed", f"{fail_prefix}：{err_txt or '验证码错误或已失效，请查看截图'}"

    return "sms_code_failed", f"{fail_prefix}：多次输入均未通过，请查看下方截图"


def login_google_account(
    email: str,
    password: str,
    totp_secret: str = "",
    *,
    profile_base_dir: str = DEFAULT_PROFILE_BASE_DIR,
    proxy: Optional[str] = None,
    keep_open_on_captcha: bool = False,
    interaction_timeout_sec: float = 300.0,
    max_task_duration_sec: float = DEFAULT_MAX_TASK_DURATION_SEC,
    headless: Optional[bool] = None,
    controller: Optional[LoginInteractionController] = None,
    _hard_kill_grace_sec: float = HARD_KILL_GRACE_SEC,
) -> GoogleLoginResult:
    """
    使用安全真实浏览器完成指定 Google 账号安全核验并留存到该账号的独立目录。

    :param email: Google 邮箱
    :param password: 登录密码
    :param totp_secret: 2FA Base32 密钥（可含空格）或直接提供的 6 位两步验证数字
    :param profile_base_dir: 账号留存根目录（每个账号自动落盘在独立子目录）
    :param proxy: 代理地址；`None` 使用 `config/config.json` 默认代理，`""` 表示直连
    :param keep_open_on_captcha: 遇人机/手机验证时是否保持窗口开启等待人工查看或关闭
    :param interaction_timeout_sec: 单次人机/手机交互最大等待秒数
    :param max_task_duration_sec: 整段核验会话最大总时长（默认 300 秒，超时无条件停止）
    :param headless: 是否后台无窗静默运行；`None` 时 Web 交互模式或无需本地弹窗时自动静默
    :param controller: 可选交互控制器（供 Web 前端白名单交互使用）
    """
    clean_email = str(email or "").strip()
    clean_password = str(password or "").strip()
    if not clean_email or "@" not in clean_email:
        msg = f"邮箱格式无效：{email!r}"
        _notify_controller(controller, "failed", msg)
        return GoogleLoginResult(False, msg, "", error_tag="invalid_email")
    if not clean_password:
        msg = "账号密码不能为空"
        _notify_controller(controller, "failed", msg)
        return GoogleLoginResult(False, msg, "", error_tag="invalid_password")

    effective_headless = (
        bool(headless)
        if headless is not None
        else (True if controller is not None else not bool(keep_open_on_captcha))
    )
    profile_dir = get_account_profile_dir(clean_email, profile_base_dir)

    max_dur = float(max_task_duration_sec) if max_task_duration_sec is not None else 0.0
    task_deadline: Optional[float] = (time.monotonic() + max_dur) if max_dur > 0 else None
    timeout_msg = _format_task_timeout_message(max_dur if max_dur > 0 else DEFAULT_MAX_TASK_DURATION_SEC)

    if controller is not None:
        if task_deadline is not None:
            controller.set_task_deadline_until(task_deadline)
            with controller._lock:
                if controller.task_deadline_mono is not None:
                    task_deadline = controller.task_deadline_mono
        controller.set_state("running", "正在准备验证，请稍候...", profile_dir=profile_dir)

    done_event = threading.Event()
    timeout_triggered = threading.Event()
    force_killed = threading.Event()

    def _session_watchdog() -> None:
        if task_deadline is None:
            return
        wait_sec = max(0.0, task_deadline - time.monotonic())
        if done_event.wait(timeout=wait_sec):
            return
        timeout_triggered.set()
        logger.warning(f"[GoogleLogin] 会话达到总时限上限，触发强制停止 | email={clean_email} | limit={max_dur:.1f}s")
        if controller is not None:
            controller.request_timeout(timeout_msg)
        grace = max(0.0, float(_hard_kill_grace_sec))
        if done_event.wait(timeout=grace):
            return
        force_killed.set()
        if controller is not None:
            controller.mark_timed_out(timeout_msg)
        _force_terminate_profile_browsers(profile_dir)

    watchdog_thread: Optional[threading.Thread] = None
    if task_deadline is not None:
        watchdog_thread = threading.Thread(target=_session_watchdog, name="glogin-watchdog", daemon=True)
        watchdog_thread.start()

    logger.info(
        f"[GoogleLogin] 开始核验/登录 | email={clean_email} | silent={effective_headless} "
        f"| max_sec={max_dur:.0f} | dir={profile_dir}"
    )

    current_page: Any = None

    def _finish_timeout() -> GoogleLoginResult:
        shot = ""
        if not force_killed.is_set() and current_page is not None:
            shot = _save_screenshot(current_page, clean_email, "task_timeout", timeout_ms=2500)
        if controller is not None:
            if not controller.mark_timed_out(timeout_msg, screenshot_path=shot) and shot:
                controller.set_state("failed", timeout_msg, screenshot_path=shot)
        return GoogleLoginResult(False, timeout_msg, profile_dir, shot, error_tag="task_timeout")

    def _fail_with_shot(tag: str, cn_msg: str, *, wait_render: bool = False) -> GoogleLoginResult:
        if tag != "cancelled":
            if wait_render:
                _wait_screenshot_ready(current_page, tag, task_deadline=task_deadline)
            _human_pause(350, 550, page=current_page)
        shot = _save_screenshot(current_page, clean_email, tag)
        logger.error(f"[GoogleLogin] 核验受阻 | email={clean_email} | 原因={cn_msg} | 截图={shot}")
        if controller is not None:
            controller.set_state("failed", cn_msg, screenshot_path=shot)
        return GoogleLoginResult(False, cn_msg, profile_dir, shot, error_tag=tag)

    try:
        lock_budget = _remaining_budget(task_deadline, float(USER_DATA_LOCK_TIMEOUT_SEC))
        if lock_budget <= 0:
            return _finish_timeout()

        open_kwargs: Dict[str, Any] = {"headless": effective_headless}
        if lock_budget < float(USER_DATA_LOCK_TIMEOUT_SEC):
            open_kwargs["lock_timeout_sec"] = lock_budget

        with _open_safe_chrome(profile_dir, proxy, **open_kwargs) as (context, page):
            current_page = page
            if timeout_triggered.is_set() or _is_deadline_exceeded(task_deadline):
                return _finish_timeout()

            _notify_controller(controller, "running", "正在打开验证页面...")
            nav_ms = int(max(1.0, _remaining_budget(task_deadline, 60.0)) * 1000)
            if _has_auth_cookies(context):
                page.goto(GOOGLE_VERIFY_URL, wait_until="domcontentloaded", timeout=nav_ms)
                _human_pause(300, 500, page=page)
                if _is_logged_in(page, context, clean_email):
                    local_msg = "已处于登录状态，无需重复登录"
                    _notify_controller(controller, "success", "验证已通过，现在您可以自行登录该账号了")
                    logger.info(f"[GoogleLogin] {local_msg} | email={clean_email}")
                    return GoogleLoginResult(True, local_msg, profile_dir)
                if "myaccount.google.com/intro" in str(page.url or "").lower():
                    signin_link = _first_visible(page, ('a[href*="accounts.google.com/ServiceLogin"]',), timeout_ms=800)
                    if signin_link is not None:
                        _human_click(page, signin_link)
                    else:
                        nav_ms = int(max(1.0, _remaining_budget(task_deadline, 60.0)) * 1000)
                        page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=nav_ms)
                    _human_pause(300, 500, page=page)
            else:
                # 首次无鉴权 Cookie 的账号直接进入登录页，跳过 myaccount -> intro 二次重定向节省 3~5 秒
                page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=nav_ms)
                _human_pause(300, 500, page=page)

            email_submits = 0
            pwd_submits = 0
            totp_submits = 0
            chooser_clicks = 0
            totp_selection_clicks = 0
            try_another_way_clicks = 0
            phone_choice_clicks = 0
            interstitial_clicks = 0
            interstitial_url_clicks: Dict[str, int] = {}
            intro_clicks = 0
            pending_since: Optional[float] = None
            pending_kind = ""

            for _step in range(50):
                if timeout_triggered.is_set() or _is_deadline_exceeded(task_deadline):
                    return _finish_timeout()
                if controller is not None and controller.is_cancelled():
                    return _fail_with_shot("cancelled", "页面已关闭或已取消验证")

                kind, payload = _classify_page(page, context, clean_email)

                if kind == "logged_in":
                    local_msg = "登录成功，会话已保存到指定目录"
                    _notify_controller(controller, "success", "验证已通过，现在您可以自行登录该账号了")
                    logger.info(f"[GoogleLogin] {local_msg} | email={clean_email} | dir={profile_dir}")
                    return GoogleLoginResult(True, local_msg, profile_dir)

                if kind in ("account_disabled", "browser_rejected", "account_not_found", "wrong_password", "invalid_totp", "qr_verify"):
                    return _fail_with_shot(kind, str(payload), wait_render=(kind in ("account_disabled", "browser_rejected")))

                if kind != pending_kind:
                    pending_kind = kind
                    pending_since = time.monotonic()

                if kind == "loading":
                    if pending_since is not None and (time.monotonic() - pending_since) >= 15.0:
                        logger.warning(f"[GoogleLogin] email_timeout | url={page.url}")
                        return _fail_with_shot("email_timeout", "验证页面加载超时，请重试")
                    _human_pause(180, 260, page=page)
                    continue

                if kind == "phone_unknown":
                    if pending_since is not None and (time.monotonic() - pending_since) >= 4.0:
                        return _fail_with_shot("phone_input_missing", "当前页面需要手机或身份验证，请查看下方截图")
                    _human_pause(180, 260, page=page)
                    continue

                if kind == "interstitial_dismiss":
                    cur_url = str(getattr(page, "url", "") or "").lower()
                    url_key = cur_url.split("?", 1)[0]
                    if interstitial_clicks >= 5 or interstitial_url_clicks.get(url_key, 0) >= 3:
                        logger.warning(f"[GoogleLogin] confirm_timeout | url={page.url}")
                        return _fail_with_shot("confirm_timeout", "验证结果确认超时，请重试")
                    _notify_controller(controller, "running", "正在确认验证结果...")
                    btn = _visible_button(page, _DISMISS_RE)
                    if btn is None and "gds.google.com/web/" in cur_url:
                        btn = _visible_button(page, _GDS_CONFIRM_FALLBACK_RE)
                    if btn is not None:
                        _human_click(page, btn)
                        interstitial_clicks += 1
                        interstitial_url_clicks[url_key] = interstitial_url_clicks.get(url_key, 0) + 1
                        _human_pause(650, 950, page=page)
                        continue
                    if pending_since is not None and (time.monotonic() - pending_since) >= 15.0:
                        logger.warning(f"[GoogleLogin] confirm_timeout | url={page.url}")
                        return _fail_with_shot("confirm_timeout", "验证结果确认超时，请重试")
                    _human_pause(220, 350, page=page)
                    continue

                if kind == "interstitial_speedbump":
                    cur_url = str(getattr(page, "url", "") or "").lower()
                    url_key = cur_url.split("?", 1)[0]
                    if interstitial_clicks >= 5 or interstitial_url_clicks.get(url_key, 0) >= 3:
                        logger.warning(f"[GoogleLogin] confirm_timeout | url={page.url}")
                        return _fail_with_shot("confirm_timeout", "验证结果确认超时，请重试")
                    _notify_controller(controller, "running", "正在确认验证结果...")
                    btn = _visible_button(page, _SPEEDBUMP_RE) or _visible_button(page, _DISMISS_RE)
                    if btn is not None:
                        _human_click(page, btn)
                        interstitial_clicks += 1
                        interstitial_url_clicks[url_key] = interstitial_url_clicks.get(url_key, 0) + 1
                        _human_pause(650, 950, page=page)
                        continue
                    if pending_since is not None and (time.monotonic() - pending_since) >= 15.0:
                        logger.warning(f"[GoogleLogin] confirm_timeout | url={page.url}")
                        return _fail_with_shot("confirm_timeout", "验证结果确认超时，请重试")
                    _human_pause(220, 350, page=page)
                    continue

                if kind == "intro_unauth":
                    if intro_clicks >= 2:
                        logger.warning(f"[GoogleLogin] email_timeout | url={page.url}")
                        return _fail_with_shot("email_timeout", "验证页面加载超时，请重试")
                    _notify_controller(controller, "running", "正在打开登录页面...")
                    signin_link = _first_visible(page, ('a[href*="accounts.google.com/ServiceLogin"]',), timeout_ms=800)
                    if signin_link is not None:
                        _human_click(page, signin_link)
                    else:
                        nav_ms = int(max(1.0, _remaining_budget(task_deadline, 60.0)) * 1000)
                        page.goto(GOOGLE_LOGIN_URL, wait_until="domcontentloaded", timeout=nav_ms)
                    intro_clicks += 1
                    _human_pause(350, 600, page=page)
                    continue

                if kind == "account_chooser":
                    if chooser_clicks >= 3:
                        logger.warning(f"[GoogleLogin] email_timeout | url={page.url}")
                        return _fail_with_shot("email_timeout", "验证页面加载超时，请重试")
                    _notify_controller(controller, "running", "正在提交账号...")
                    items = page.locator("[data-identifier]")
                    clicked = False
                    for idx in range(min(items.count(), 10)):
                        item = items.nth(idx)
                        ident = str(item.get_attribute("data-identifier") or "").strip()
                        if ident.lower() == clean_email.lower() and item.is_visible(timeout=300):
                            _human_click(page, item)
                            clicked = True
                            break
                    if not clicked:
                        other = _visible_button(
                            page, re.compile(r"(使用其他账号|使用另一个账号|use another account)", re.IGNORECASE)
                        )
                        if other is not None:
                            _human_click(page, other)
                    chooser_clicks += 1
                    _human_pause(450, 750, page=page)
                    continue

                if kind == "email_input":
                    if email_submits >= 2:
                        logger.warning(f"[GoogleLogin] after_email_timeout | url={page.url}")
                        return _fail_with_shot("after_email_timeout", "账号信息验证超时，请重试")
                    _notify_controller(controller, "running", "正在提交账号...")
                    logger.info(f"[GoogleLogin] 正在输入邮箱: {clean_email}")
                    pre_alerts = _snapshot_alert_texts(page)
                    _human_type(page, payload, clean_email)
                    _human_pause(200, 380, page=page)
                    _submit_with_next(page, ("#identifierNext button", "#identifierNext"), payload)
                    email_submits += 1
                    new_kind, new_payload, err_txt = _wait_state_change(
                        page,
                        context,
                        clean_email,
                        "email_input",
                        timeout_sec=15.0,
                        controller=controller,
                        task_deadline=task_deadline,
                        ignore_alerts=pre_alerts,
                    )
                    if new_kind == "task_timeout":
                        return _finish_timeout()
                    if new_kind == "cancelled":
                        return _fail_with_shot("cancelled", "页面已关闭或已取消验证")
                    if new_kind == "account_not_found":
                        return _fail_with_shot("account_not_found", str(new_payload))
                    if new_kind == "email_input" and err_txt:
                        if any(h in _normalize_text(err_txt) for h in ("couldn't find", "找不到")):
                            return _fail_with_shot("account_not_found", "未找到该 Google 账号，请核对邮箱")
                        return _fail_with_shot("after_email_timeout", err_txt)
                    if new_kind == "email_input":
                        logger.warning(f"[GoogleLogin] after_email_timeout | url={page.url}")
                        return _fail_with_shot("after_email_timeout", "账号信息验证超时，请重试")
                    pending_kind = ""
                    continue

                if kind == "password_input":
                    if pwd_submits >= 2:
                        logger.warning(f"[GoogleLogin] password_timeout | url={page.url}")
                        return _fail_with_shot("password_timeout", "密码验证页面超时，请重试")
                    _notify_controller(controller, "running", "正在校验密码...")
                    logger.info(f"[GoogleLogin] 正在输入密码: {clean_email}")
                    pre_alerts = _snapshot_alert_texts(page)
                    _human_type(page, payload, clean_password)
                    _human_pause(200, 380, page=page)
                    _submit_with_next(page, ("#passwordNext button", "#passwordNext"), payload)
                    pwd_submits += 1
                    new_kind, new_payload, err_txt = _wait_state_change(
                        page,
                        context,
                        clean_email,
                        "password_input",
                        timeout_sec=12.0,
                        controller=controller,
                        task_deadline=task_deadline,
                        ignore_alerts=pre_alerts,
                    )
                    if new_kind == "task_timeout":
                        return _finish_timeout()
                    if new_kind == "cancelled":
                        return _fail_with_shot("cancelled", "页面已关闭或已取消验证")
                    if new_kind == "wrong_password":
                        return _fail_with_shot("wrong_password", str(new_payload))
                    if new_kind == "password_input" and err_txt:
                        if any(h in _normalize_text(err_txt) for h in ("wrong password", "incorrect password", "密码错误", "密码有误")):
                            return _fail_with_shot("wrong_password", "账号密码错误，请核对后重试")
                        return _fail_with_shot("password_timeout", err_txt)
                    pending_kind = ""
                    continue

                if kind == "totp_selection":
                    if not str(totp_secret or "").strip():
                        return _fail_with_shot("missing_totp", "该账号需要两步验证，请填写 2FA 密钥或 6 位验证码后重试")
                    if totp_selection_clicks >= 3:
                        return _fail_with_shot("confirm_timeout", "验证结果确认超时，请重试")
                    _notify_controller(controller, "running", "正在校验两步验证码...")
                    _human_click(page, payload)
                    totp_selection_clicks += 1
                    _human_pause(450, 750, page=page)
                    pending_kind = ""
                    continue

                if kind == "totp_input":
                    if not str(totp_secret or "").strip():
                        return _fail_with_shot("missing_totp", "该账号需要两步验证，请填写 2FA 密钥或 6 位验证码后重试")
                    is_direct_totp = bool(extract_direct_totp_code(totp_secret))
                    if totp_submits >= (1 if is_direct_totp else 2):
                        err_hint = (
                            "6 位两步验证码有误或已过期，请获取最新 6 位验证码后重试"
                            if is_direct_totp
                            else "两步验证码有误或已过期，请核对 2FA 密钥是否正确"
                        )
                        return _fail_with_shot("invalid_totp", err_hint)
                    try:
                        code, is_direct_totp = resolve_totp_code(totp_secret)
                    except ValueError as exc:
                        return _fail_with_shot("invalid_totp_secret", str(exc))
                    _notify_controller(controller, "running", "正在校验两步验证码...")
                    if is_direct_totp:
                        logger.info(f"[GoogleLogin] 正在填入用户提供的 6 位 2FA 验证码: {clean_email}")
                    else:
                        logger.info(f"[GoogleLogin] 正在输入 2FA 6位验证码: {clean_email}")
                    pre_alerts = _snapshot_alert_texts(page)
                    _human_type(page, payload, code)
                    _human_pause(200, 380, page=page)
                    _submit_with_next(page, ("#totpNext button", "#totpNext"), payload)
                    totp_submits += 1
                    new_kind, new_payload, err_txt = _wait_state_change(
                        page,
                        context,
                        clean_email,
                        "totp_input",
                        timeout_sec=12.0,
                        controller=controller,
                        task_deadline=task_deadline,
                        ignore_alerts=pre_alerts,
                    )
                    if new_kind == "task_timeout":
                        return _finish_timeout()
                    if new_kind == "cancelled":
                        return _fail_with_shot("cancelled", "页面已关闭或已取消验证")
                    if new_kind == "invalid_totp":
                        return _fail_with_shot(
                            "invalid_totp",
                            "6 位两步验证码有误或已过期，请获取最新 6 位验证码后重试"
                            if is_direct_totp
                            else str(new_payload),
                        )
                    if new_kind == "totp_input" and err_txt:
                        return _fail_with_shot(
                            "invalid_totp",
                            "6 位两步验证码有误或已过期，请获取最新 6 位验证码后重试"
                            if is_direct_totp
                            else "两步验证码有误或已过期，请核对 2FA 密钥或重新获取 6 位验证码后重试",
                        )
                    pending_kind = ""
                    continue

                if kind == "captcha":
                    if controller is None:
                        if keep_open_on_captcha:
                            shot = _save_screenshot(page, clean_email, "captcha")
                            done_event.set()
                            notice = "已保留截图，浏览器窗口保持打开供你查看/处理；关闭浏览器窗口后程序自动结束。"
                            logger.info(f"[GoogleLogin] {notice}")
                            print(notice)
                            if _wait_until_browser_closed(context, page, clean_email):
                                return GoogleLoginResult(True, "人工处理后已登录成功，会话已保存到指定目录", profile_dir)
                            return GoogleLoginResult(False, str(payload), profile_dir, shot, error_tag="captcha")
                        return _fail_with_shot("captcha", str(payload))
                    resolved = _interact_captcha(
                        page,
                        context,
                        clean_email,
                        controller,
                        timeout_sec=interaction_timeout_sec,
                        task_deadline=task_deadline,
                        timeout_msg=timeout_msg,
                    )
                    if resolved is None:
                        pending_kind = ""
                        continue
                    r_tag, r_msg = resolved
                    if r_tag == "task_timeout":
                        return _finish_timeout()
                    return _fail_with_shot(r_tag, r_msg)

                if kind == "phone_send_choice":
                    if phone_choice_clicks < 1:
                        _notify_controller(controller, "running", "正在触发手机短信验证码...")
                        pre_alerts = _snapshot_alert_texts(page)
                        _human_click(page, payload)
                        phone_choice_clicks += 1
                        new_kind, _np, _err = _wait_state_change(
                            page,
                            context,
                            clean_email,
                            "phone_send_choice",
                            timeout_sec=12.0,
                            controller=controller,
                            task_deadline=task_deadline,
                            ignore_alerts=pre_alerts,
                        )
                        if new_kind == "task_timeout":
                            return _finish_timeout()
                        if new_kind == "cancelled":
                            return _fail_with_shot("cancelled", "页面已关闭或已取消验证")
                        pending_kind = ""
                        continue
                    return _fail_with_shot("phone_input_missing", "当前页面需要手机或身份验证，请查看下方截图")

                if kind == "phone_input":
                    if controller is None:
                        if keep_open_on_captcha:
                            shot = _save_screenshot(page, clean_email, "phone_verify")
                            done_event.set()
                            notice = "已保留截图，浏览器窗口保持打开供你查看/处理；关闭浏览器窗口后程序自动结束。"
                            logger.info(f"[GoogleLogin] {notice}")
                            print(notice)
                            if _wait_until_browser_closed(context, page, clean_email):
                                return GoogleLoginResult(True, "人工处理后已登录成功，会话已保存到指定目录", profile_dir)
                            return GoogleLoginResult(False, "需要完成手机验证", profile_dir, shot, error_tag="phone_verify")
                        return _fail_with_shot("phone_verify", "需要完成手机验证")
                    resolved = _interact_phone_input(
                        page,
                        context,
                        clean_email,
                        controller,
                        timeout_sec=interaction_timeout_sec,
                        task_deadline=task_deadline,
                        timeout_msg=timeout_msg,
                    )
                    if resolved is None:
                        pending_kind = ""
                        continue
                    r_tag, r_msg = resolved
                    if r_tag == "task_timeout":
                        return _finish_timeout()
                    return _fail_with_shot(r_tag, r_msg)

                if kind in ("sms_code_input", "device_security_code"):
                    if controller is None:
                        if keep_open_on_captcha:
                            shot = _save_screenshot(page, clean_email, "phone_verify")
                            done_event.set()
                            notice = "已保留截图，浏览器窗口保持打开供你查看/处理；关闭浏览器窗口后程序自动结束。"
                            logger.info(f"[GoogleLogin] {notice}")
                            print(notice)
                            if _wait_until_browser_closed(context, page, clean_email):
                                return GoogleLoginResult(True, "人工处理后已登录成功，会话已保存到指定目录", profile_dir)
                            return GoogleLoginResult(False, "需要完成手机验证", profile_dir, shot, error_tag="phone_verify")
                        return _fail_with_shot("phone_verify", "需要完成手机验证")
                    resolved = _interact_code_input(
                        page,
                        context,
                        clean_email,
                        controller,
                        is_device_security_code=(kind == "device_security_code"),
                        timeout_sec=interaction_timeout_sec,
                        task_deadline=task_deadline,
                        timeout_msg=timeout_msg,
                    )
                    if resolved is None:
                        pending_kind = ""
                        continue
                    r_tag, r_msg = resolved
                    if r_tag == "task_timeout":
                        return _finish_timeout()
                    return _fail_with_shot(r_tag, r_msg)

                if kind == "other_challenge":
                    if str(totp_secret or "").strip() and try_another_way_clicks < 1:
                        try_btn = _visible_button(page, _TRY_ANOTHER_WAY_RE)
                        if try_btn is not None:
                            _human_click(page, try_btn)
                            try_another_way_clicks += 1
                            _human_pause(450, 750, page=page)
                            pending_kind = ""
                            continue
                    if pending_since is not None and (time.monotonic() - pending_since) >= 4.0:
                        return _fail_with_shot("unsupported_challenge", "当前账号触发暂不支持的验证方式，请查看下方截图或联系售后协助")
                    _human_pause(220, 350, page=page)
                    continue

            return _fail_with_shot("max_rounds", "多次尝试后仍未完成验证，请查看下方截图")
    except Exception as exc:
        if timeout_triggered.is_set() or _is_deadline_exceeded(task_deadline):
            return _finish_timeout()
        shot = ""
        if not force_killed.is_set():
            shot = _save_screenshot(current_page, clean_email, "exception")
        logger.exception(f"[GoogleLogin] 核验过程发生异常: {exc} | 截图={shot}")
        ui_msg = "验证过程出现临时异常，请稍后重试"
        if controller is not None:
            controller.set_state("failed", ui_msg, screenshot_path=shot)
        return GoogleLoginResult(
            False,
            ui_msg if controller is not None else f"登录过程发生异常：{exc}",
            profile_dir,
            shot,
            error_tag="exception",
        )
    finally:
        done_event.set()
        if watchdog_thread is not None and watchdog_thread.is_alive():
            watchdog_thread.join(timeout=0.5)


if __name__ == "__main__":
    # 直接在此填写账号信息并运行，无需任何命令行参数
    EMAIL = "LousteauWeitzel@gmail.com"
    PASSWORD = "ersn5o0kedm"
    TOTP_SECRET = "37gs lnaz p53x rtyx wxit nvct xehi hodz"
    PROFILE_BASE_DIR = r"W:\temp\google_accounts"
    PROXY = "http://127.0.0.1:7891"                  # None=使用 config/config.json 默认代理；""=直连不用代理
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
