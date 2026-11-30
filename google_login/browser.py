# -*- coding: utf-8 -*-
"""
Clean Patchright + headed Google Chrome browser session and physical input helpers
for Google authentication (`google_login/browser.py`).
"""
import os
from pathlib import Path
import random
import time
from typing import Any, Dict, Optional, Sequence

from patchright.sync_api import (
    TimeoutError as PatchrightTimeoutError,
    sync_playwright,
)

from common.common_utils import (
    DEFAULT_SESSION_ROOT,
    get_proxy_url,
    resolve_cross_platform_path,
    setup_logger,
)
from platforms.playwright_base import (
    USER_DATA_LOCK_TIMEOUT_SEC,
    _user_data_dir_lock,
)

logger = setup_logger(app_name="google_login")

_PUNCTUATION_PAUSE_CHARS = frozenset("@._-!?,;:")


def human_pause(min_ms: int, max_ms: int, page: Any = None) -> None:
    """Randomized natural pause; pumps Playwright loop when `page` exposes `wait_for_timeout`."""
    lo = max(0, int(min_ms))
    hi = max(lo, int(max_ms))
    ms = random.randint(lo, hi) if hi > lo else lo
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


def _is_valid_box(box: Any) -> bool:
    if not isinstance(box, dict):
        return False
    try:
        return (
            isinstance(box.get("x"), (int, float))
            and isinstance(box.get("y"), (int, float))
            and float(box.get("width", 0)) > 2.0
            and float(box.get("height", 0)) > 2.0
        )
    except Exception:
        return False


def human_click(page: Any, locator: Any, timeout_ms: int = 10000) -> None:
    """
    Physical mouse click (`isTrusted === true`):
    wait visible -> scroll into view -> multi-step mouse move -> down/up.
    """
    locator.wait_for(state="visible", timeout=timeout_ms)
    try:
        locator.scroll_into_view_if_needed(timeout=min(timeout_ms, 5000))
    except Exception:
        pass
    human_pause(140, 320, page=page)

    box = None
    try:
        box = locator.bounding_box()
    except Exception:
        box = None

    mouse = getattr(page, "mouse", None)
    if _is_valid_box(box) and mouse is not None:
        tx = float(box["x"]) + float(box["width"]) * random.uniform(0.25, 0.75)
        ty = float(box["y"]) + float(box["height"]) * random.uniform(0.25, 0.75)
        mouse.move(tx, ty, steps=random.randint(8, 16))
        human_pause(65, 165, page=page)
        mouse.down()
        human_pause(45, 115, page=page)
        mouse.up()
        return

    locator.click(timeout=timeout_ms)


def human_fill_input(
    page: Any,
    locator: Any,
    text: str,
    *,
    clear_existing: bool = True,
    timeout_ms: int = 10000,
) -> None:
    """
    Physically click an input field, optionally clear non-empty existing text,
    and type `text` in small variable-speed chunks without clipboard hijacking.
    """
    human_click(page, locator, timeout_ms=timeout_ms)
    human_pause(120, 260, page=page)

    if clear_existing:
        existing = ""
        try:
            existing = str(locator.input_value(timeout=1500) or "")
        except Exception:
            existing = ""
        if existing:
            try:
                locator.press("Control+A", timeout=2000)
                human_pause(40, 90, page=page)
                locator.press("Backspace", timeout=2000)
                human_pause(80, 160, page=page)
            except Exception:
                keyboard = getattr(page, "keyboard", None)
                if keyboard is not None:
                    keyboard.press("Control+A")
                    keyboard.press("Backspace")

    val = str(text or "")
    pos = 0
    total = len(val)
    while pos < total:
        step = random.randint(1, 2)
        chunk = val[pos : pos + step]
        pos += len(chunk)
        delay_ms = random.randint(50, 125)
        try:
            locator.press_sequentially(chunk, delay=delay_ms, timeout=30000)
        except AttributeError:
            locator.type(chunk, delay=delay_ms, timeout=30000)

        if chunk and chunk[-1] in _PUNCTUATION_PAUSE_CHARS:
            human_pause(90, 210, page=page)
        elif pos < total and random.random() < 0.12:
            human_pause(70, 170, page=page)


class GoogleBrowserSession:
    """
    Persistent real headed Google Chrome session driven by Patchright.
    - `channel="chrome"`, `headless=False`, `no_viewport=True`
    - Zero UA overrides, zero init scripts, zero JS watchdog injection
    - Cross-process/thread exclusive lock on `user_data_dir`
    """

    def __init__(
        self,
        user_data_dir: str,
        *,
        use_proxy: bool = True,
        proxy: Optional[str] = None,
        args: Optional[Sequence[str]] = None,
        lock_timeout: int = USER_DATA_LOCK_TIMEOUT_SEC,
        default_timeout_ms: int = 45000,
        navigation_timeout_ms: int = 60000,
        reuse_existing_page: bool = True,
    ) -> None:
        fallback_name = Path(str(user_data_dir).replace("\\", "/")).name or "google_default"
        self.user_data_dir = resolve_cross_platform_path(
            user_data_dir,
            DEFAULT_SESSION_ROOT / "google_accounts" / fallback_name,
        )
        self.proxy = proxy if proxy is not None else (get_proxy_url() if use_proxy else None)
        self.extra_args = list(args or [])
        self.lock_timeout = int(lock_timeout)
        self.default_timeout_ms = int(default_timeout_ms)
        self.navigation_timeout_ms = int(navigation_timeout_ms)
        self.reuse_existing_page = bool(reuse_existing_page)

        self._lock_cm: Any = None
        self._pw_cm: Any = None
        self.context: Any = None
        self.page: Any = None

    def _build_launch_args(self) -> list:
        base = [
            "--disable-restore-session-state",
            "--no-default-browser-check",
            "--mute-audio",
        ]
        seen = set(base)
        for item in self.extra_args:
            arg = str(item or "").strip()
            if not arg or arg.startswith("--headless") or arg in seen:
                continue
            seen.add(arg)
            base.append(arg)
        return base

    def start(self) -> "GoogleBrowserSession":
        if self.is_alive():
            return self
        self.close()

        os.makedirs(self.user_data_dir, exist_ok=True)
        self._lock_cm = _user_data_dir_lock(self.user_data_dir, timeout=self.lock_timeout)
        self._lock_cm.__enter__()
        try:
            self._pw_cm = sync_playwright()
            pw = self._pw_cm.__enter__()
            launch_kwargs: Dict[str, Any] = {
                "user_data_dir": self.user_data_dir,
                "channel": "chrome",
                "headless": False,
                "no_viewport": True,
                "args": self._build_launch_args(),
            }
            if isinstance(self.proxy, str) and self.proxy.strip():
                launch_kwargs["proxy"] = {"server": self.proxy.strip()}
            elif isinstance(self.proxy, dict) and self.proxy.get("server"):
                launch_kwargs["proxy"] = self.proxy

            self.context = pw.chromium.launch_persistent_context(**launch_kwargs)
            if self.default_timeout_ms:
                self.context.set_default_timeout(self.default_timeout_ms)
            if self.navigation_timeout_ms:
                self.context.set_default_navigation_timeout(self.navigation_timeout_ms)

            if self.reuse_existing_page and self.context.pages:
                self.page = self.context.pages[0]
            else:
                self.page = self.context.new_page()

            for old_page in list(self.context.pages):
                if old_page != self.page:
                    try:
                        old_page.close()
                    except Exception:
                        pass

            try:
                self.page.bring_to_front()
            except Exception:
                pass

            return self
        except BaseException:
            self.close()
            raise

    def is_alive(self) -> bool:
        if self.context is None or self.page is None:
            return False
        try:
            return not self.page.is_closed()
        except Exception:
            return False

    def ensure_alive(self) -> Any:
        if not self.is_alive():
            self.start()
        return self.page

    def wait_until_closed(self) -> None:
        """Block until the user closes all tabs/windows in this browser context."""
        if self.context is None:
            return
        while True:
            try:
                pages = list(self.context.pages or [])
            except Exception:
                break
            if not pages:
                break
            try:
                pages[-1].wait_for_event("close", timeout=1000)
            except PatchrightTimeoutError:
                continue
            except Exception:
                break

    def close(self) -> None:
        try:
            if self.context is not None:
                try:
                    self.context.close()
                except Exception:
                    pass
                self.context = None
                self.page = None
        finally:
            if self._pw_cm is not None:
                try:
                    self._pw_cm.__exit__(None, None, None)
                except Exception:
                    pass
                self._pw_cm = None
            if self._lock_cm is not None:
                try:
                    self._lock_cm.__exit__(None, None, None)
                except Exception:
                    pass
                self._lock_cm = None

    def __enter__(self) -> "GoogleBrowserSession":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False
