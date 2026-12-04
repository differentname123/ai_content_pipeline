# -*- coding: utf-8 -*-
"""
采集运行态统一冷却护栏 (`platforms/harvesters/runtime_guards.py`)

高内聚职责：
1. `BurnerHealthGuard`：统一管控 X / Reddit 等共用爬虫小号的 6 小时熔断冷却状态与 Cookie 指纹自动自愈，
   并在最底层物理强制校验禁止触碰主号 `x_myself`。
2. `SubSourceCooldownGuard`：为 RSS 订阅源、Telegram 公开频道等多子源平台提供“单子源独立指数退避”，
   确保 1 个小站限流（429/403）只冷却该子源本身，绝不连坐整组健康通道降频。
"""
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple, Union

from common.common_utils import get_runtime_file_path, read_json, safe_int, save_json
from common.post_utils import assert_not_x_myself_dir

logger = logging.getLogger(__name__)

_PATH_LOCKS: Dict[str, threading.Lock] = {}
_REGISTRY_LOCK = threading.Lock()


def _get_path_lock(target_path: Union[str, Path]) -> threading.Lock:
    key = str(Path(target_path).resolve())
    with _REGISTRY_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


class BurnerHealthGuard:
    """统一管理只读爬虫小号冷却状态、会话指纹变化自动解封与主号物理隔离。"""

    def __init__(
        self,
        platform: str,
        state_filename: str,
        session_dir: Optional[str] = None,
        cooldown_seconds: int = 6 * 3600,
        auto_unlock_on_cookie_mtime: Optional[bool] = None,
    ) -> None:
        self.platform = str(platform or "unknown").strip().lower()
        assert_not_x_myself_dir(session_dir, context=f"{self.platform}_burner_guard")
        self.session_dir = str(session_dir).strip() if session_dir else ""
        self.state_path = Path(get_runtime_file_path(state_filename))
        self.cooldown_seconds = max(300, int(cooldown_seconds))
        # 小红书等持久化浏览器上下文在内部每次启动/关闭都会改写 Cookies mtime，不可当作人工解封指纹；
        # 仅在显式重置（重启/扫码登录）或未设禁用的纯脚本 Cookie 通道才按 mtime 自愈。
        self.auto_unlock_on_cookie_mtime = (
            (self.platform != "xiaohongshu")
            if auto_unlock_on_cookie_mtime is None
            else bool(auto_unlock_on_cookie_mtime)
        )
        self._lock = _get_path_lock(self.state_path)

    def compute_fingerprint(self, token_hint: str = "") -> str:
        """结合 token 尾号与本地浏览器 Cookies 文件更新时间计算会话指纹，人工解锁后自动感知解封。"""
        if not self.auto_unlock_on_cookie_mtime:
            return f"{token_hint}:locked"
        mtime_int = 0
        if self.session_dir and os.path.isdir(self.session_dir):
            for rel in (
                os.path.join("Default", "Network", "Cookies"),
                os.path.join("Default", "Cookies"),
            ):
                cand = os.path.join(self.session_dir, rel)
                if os.path.exists(cand):
                    try:
                        mtime_int = max(mtime_int, int(os.path.getmtime(cand)))
                    except OSError:
                        pass
        return f"{token_hint}:{mtime_int}"

    def _read_state_unlocked(self) -> Dict[str, Any]:
        if not self.state_path.exists():
            return {}
        try:
            data = read_json(str(self.state_path))
            return data if isinstance(data, dict) else {}
        except Exception:
            try:
                raw = json.loads(self.state_path.read_text(encoding="utf-8") or "{}")
                return raw if isinstance(raw, dict) else {}
            except Exception:
                return {}

    def _write_state_unlocked(self, data: Dict[str, Any]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            save_json(str(self.state_path), data)
        except Exception:
            self.state_path.write_text(
                json.dumps(data, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )

    def check_cooldown(self, account_key: str, token_hint: str = "") -> Tuple[bool, int, str]:
        """返回 `(是否在冷却期, 剩余秒数, 原因)`；若指纹变化或已到期则自动解除并清理。"""
        key = str(account_key or "default").strip()
        with self._lock:
            state_map = self._read_state_unlocked()
            entry: Optional[Dict[str, Any]] = None
            is_flat_legacy = False
            if isinstance(state_map.get(key), dict):
                entry = state_map[key]
            elif "cooldown_until_ts" in state_map or "cooldown_until" in state_map:
                entry = state_map
                is_flat_legacy = True

            if not isinstance(entry, dict):
                return False, 0, ""

            until_ts = safe_int(entry.get("cooldown_until") or entry.get("cooldown_until_ts"), 0)
            now_ts = int(time.time())
            if until_ts <= now_ts:
                return False, 0, ""

            saved_fp = str(entry.get("fingerprint") or "")
            cur_fp = self.compute_fingerprint(token_hint)
            if saved_fp and saved_fp != cur_fp:
                if is_flat_legacy:
                    state_map = {}
                else:
                    state_map.pop(key, None)
                try:
                    self._write_state_unlocked(state_map)
                except Exception:
                    pass
                return False, 0, ""

            return True, until_ts - now_ts, str(entry.get("reason") or "auth_blocked")

    def mark_cooldown(
        self,
        account_key: str,
        reason: str,
        channel: str = "",
        status: str = "cooldown",
        token_hint: str = "",
        cooldown_sec: Optional[int] = None,
    ) -> Dict[str, Any]:
        """写入账号级冷却记录，防止连续撞击 326 / 401 / 403 风控墙。"""
        key = str(account_key or "default").strip()
        now_ts = int(time.time())
        eff_sec = max(300, int(cooldown_sec if cooldown_sec is not None else self.cooldown_seconds))
        entry = {
            "status": str(status or "cooldown"),
            "reason": str(reason or "auth_blocked"),
            "channel": str(channel or ""),
            "locked_at": now_ts,
            "cooldown_until": now_ts + eff_sec,
            "fingerprint": self.compute_fingerprint(token_hint),
        }
        with self._lock:
            state_map = self._read_state_unlocked()
            # 清理历史扁平结构键，统一收敛为按 account_key 分桶
            for legacy_k in ("updated_at_ts", "cooldown_until_ts", "cooldown_until", "reason", "fingerprint"):
                state_map.pop(legacy_k, None)
            state_map[key] = entry
            try:
                self._write_state_unlocked(state_map)
            except Exception as e:
                logger.debug(f"[{self.platform}小号护栏] 写入冷却状态失败: {e}")
        return entry

    def mark_healthy(self, account_key: str) -> None:
        """清除账号冷却记录，恢复小号增强通道。"""
        key = str(account_key or "default").strip()
        with self._lock:
            state_map = self._read_state_unlocked()
            changed = False
            if key in state_map:
                state_map.pop(key, None)
                changed = True
            for legacy_k in ("updated_at_ts", "cooldown_until_ts", "cooldown_until", "reason", "fingerprint"):
                if legacy_k in state_map:
                    state_map.pop(legacy_k, None)
                    changed = True
            if changed:
                try:
                    self._write_state_unlocked(state_map)
                except Exception:
                    pass


def create_xhs_observer_guard(
    session_dir: Optional[str] = None,
    *,
    state_filename: str = "xhs_burner_health_state.json",
    cooldown_seconds: int = 6 * 3600,
) -> BurnerHealthGuard:
    """创建小红书观察号统一冷却护栏（搜帖采集与巡逻验存共用单一真源）。"""
    return BurnerHealthGuard(
        platform="xiaohongshu",
        state_filename=state_filename,
        session_dir=session_dir,
        cooldown_seconds=cooldown_seconds,
        auto_unlock_on_cookie_mtime=False,
    )


class SubSourceCooldownGuard:
    """多子源平台（RSS / Telegram 等）单子源独立指数冷却管理器，避免单站 429/403 连坐全盘。"""

    MAX_STORED_ENTRIES = 300

    def __init__(
        self,
        platform: str,
        state_path: Optional[Union[str, Path]] = None,
        base_cooldown_seconds: int = 1800,
        max_cooldown_seconds: int = 21600,
    ) -> None:
        self.platform = str(platform or "unknown").strip().lower()
        self.state_path = (
            Path(state_path)
            if state_path is not None
            else Path(get_runtime_file_path("subsource_cooldowns.json"))
        )
        self.base_cooldown_seconds = max(60, int(base_cooldown_seconds))
        self.max_cooldown_seconds = max(self.base_cooldown_seconds, int(max_cooldown_seconds))
        self._lock = _get_path_lock(self.state_path)

    def _key(self, sub_id: str) -> str:
        return f"{self.platform}:{str(sub_id or '').strip()}"

    def _read_map_unlocked(self) -> Dict[str, Any]:
        if not self.state_path.exists():
            return {}
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8") or "{}")
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _write_map_unlocked(self, data: Dict[str, Any], now_ts: int) -> None:
        # 剔除已过期条目并限制最大容量，防止长期运行文件无界增长
        pruned = {
            k: v
            for k, v in data.items()
            if isinstance(v, dict) and safe_int(v.get("cooldown_until"), 0) > now_ts
        }
        if len(pruned) > self.MAX_STORED_ENTRIES:
            sorted_items = sorted(
                pruned.items(),
                key=lambda kv: safe_int(kv[1].get("cooldown_until"), 0),
                reverse=True,
            )[: self.MAX_STORED_ENTRIES]
            pruned = dict(sorted_items)
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(pruned, ensure_ascii=False, indent=2), encoding="utf-8")

    def is_cooling_down(self, sub_id: str, now_ts: Optional[float] = None) -> Tuple[bool, int, str]:
        now_i = int(time.time() if now_ts is None else now_ts)
        key = self._key(sub_id)
        with self._lock:
            data = self._read_map_unlocked()
            entry = data.get(key)
            if not isinstance(entry, dict):
                return False, 0, ""
            until_ts = safe_int(entry.get("cooldown_until"), 0)
            if until_ts <= now_i:
                return False, 0, ""
            return True, until_ts - now_i, str(entry.get("reason") or "rate_limited")

    def record_failure(self, sub_id: str, reason: str, now_ts: Optional[float] = None) -> int:
        now_i = int(time.time() if now_ts is None else now_ts)
        key = self._key(sub_id)
        with self._lock:
            data = self._read_map_unlocked()
            prev = data.get(key) if isinstance(data.get(key), dict) else {}
            failures = safe_int(prev.get("failures"), 0) + 1
            delay = min(
                self.base_cooldown_seconds * (2 ** min(failures - 1, 4)),
                self.max_cooldown_seconds,
            )
            data[key] = {
                "failures": failures,
                "cooldown_until": now_i + delay,
                "updated_at": now_i,
                "reason": str(reason or "error")[:160],
            }
            try:
                self._write_map_unlocked(data, now_i)
            except Exception as e:
                logger.debug(f"[{self.platform}子源冷却] 写入失败 ({sub_id}): {e}")
            return delay

    def get_failure_count(self, sub_id: str, now_ts: Optional[float] = None) -> int:
        now_i = int(time.time() if now_ts is None else now_ts)
        key = self._key(sub_id)
        with self._lock:
            data = self._read_map_unlocked()
            entry = data.get(key)
            if not isinstance(entry, dict):
                return 0
            if safe_int(entry.get("cooldown_until"), 0) <= now_i:
                return 0
            return safe_int(entry.get("failures"), 0)

    def record_success(self, sub_id: str) -> None:
        key = self._key(sub_id)
        now_i = int(time.time())
        with self._lock:
            data = self._read_map_unlocked()
            if key in data:
                data.pop(key, None)
                try:
                    self._write_map_unlocked(data, now_i)
                except Exception:
                    pass


def read_active_subsource_cooldowns(
    state_path: Optional[Union[str, Path]] = None,
    now_ts: Optional[float] = None,
) -> Dict[str, Dict[str, Any]]:
    """读取当前处于冷却期内的子源状态摘要，供调度状态文件显式暴露。"""
    target = Path(state_path) if state_path is not None else Path(get_runtime_file_path("subsource_cooldowns.json"))
    if not target.exists():
        return {}
    now_i = int(time.time() if now_ts is None else now_ts)
    try:
        raw = json.loads(target.read_text(encoding="utf-8") or "{}")
    except Exception:
        return {}
    if not isinstance(raw, dict):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for k, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        until_ts = safe_int(entry.get("cooldown_until"), 0)
        if until_ts <= now_i:
            continue
        out[str(k)] = {
            "failures": safe_int(entry.get("failures"), 0),
            "cooldown_remaining_seconds": until_ts - now_i,
            "reason": str(entry.get("reason") or ""),
        }
    return out
