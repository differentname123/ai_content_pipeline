# -*- coding: utf-8 -*-
"""
公域推广「观测者」多账号早停与熔断系统 (`promotion/observer.py`)。
=================================================================
按 `account_id` 独立隔离健康状态机与配额闸门，确保同一平台某个发评号遇风控/暗吞熔断时，
仅停掉该问题账号，同平台其余健康账号无缝继续工作。
"""
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
from typing import Any, Dict, List, Optional

from common.common_utils import DEFAULT_LOG_DIR
from promotion.schemas import PromoAccountRecord
from promotion.store import PromoStore

_BJ_TZ = timezone(timedelta(hours=8))
DEFAULT_ALERT_LOG_PATH = DEFAULT_LOG_DIR / "promo_observer_alerts.log"

_HARD_TRIP_KEYWORDS = ("禁言", "违规", "封禁", "账号异常", "禁止评论", "权限限制", "captcha", "安全验证")
_FREQ_COOLING_KEYWORDS = ("频繁", "太快", "休息", "稍后再试", "上限")


@dataclass
class ObserverPolicy:
    respect_quiet_hours: bool = True
    quiet_hours_start: float = 0.5   # 00:30 北京时间
    quiet_hours_end: float = 7.5     # 07:30 北京时间
    max_posts_per_hour: int = 2
    max_posts_per_day: int = 8
    min_post_interval_sec: int = 480
    caution_interval_multiplier: float = 2.0
    max_unverified_backlog: int = 1
    shadowban_trip_threshold: int = 2
    failure_cooldown_threshold: int = 2
    failure_cooldown_sec: int = 6 * 3600
    survival_cooldown_sec: int = 12 * 3600
    min_survival_rate_24h: float = 0.5
    min_survival_samples_24h: int = 3
    alert_log_path: Optional[Path] = DEFAULT_ALERT_LOG_PATH
    alert_log_max_bytes: int = 512 * 1024


@dataclass
class GateDecision:
    allowed: bool
    health_state: str
    risk_score: int
    reason: str
    advice: str = ""
    wait_seconds: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _bj_hour_float(ts: int) -> float:
    dt = datetime.fromtimestamp(ts, tz=_BJ_TZ)
    return dt.hour + dt.minute / 60.0


def _is_in_quiet_hours(ts: int, start_h: float, end_h: float) -> bool:
    cur = _bj_hour_float(ts)
    if start_h <= end_h:
        return start_h <= cur < end_h
    return cur >= start_h or cur < end_h


class HealthObserver:
    """多平台多账号观测者早停熔断器。"""

    def __init__(
        self,
        store: PromoStore,
        policy: Optional[ObserverPolicy] = None,
    ) -> None:
        self.store = store
        self.policy = policy or ObserverPolicy()

    def _write_alert(
        self,
        *,
        platform: str,
        account_id: str,
        event_type: str,
        severity: str,
        message: str,
        post_key: str = "",
        reply_id: str = "",
        detail: Optional[Dict[str, Any]] = None,
        ts: Optional[int] = None,
    ) -> None:
        event_ts = int(ts if ts is not None else time.time())
        self.store.append_observer_log(
            platform=platform,
            account_id=account_id,
            event_type=event_type,
            severity=severity,
            message=message,
            post_key=post_key,
            reply_id=reply_id,
            detail=detail,
            ts=event_ts,
        )
        if severity in ("warn", "critical") and self.policy.alert_log_path is not None:
            self._append_alert_file(event_ts, severity, platform, account_id, event_type, message)

    def _append_alert_file(
        self,
        ts: int,
        severity: str,
        platform: str,
        account_id: str,
        event_type: str,
        message: str,
    ) -> None:
        log_path = Path(self.policy.alert_log_path)  # type: ignore[arg-type]
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            max_bytes = max(32 * 1024, int(self.policy.alert_log_max_bytes))
            if log_path.exists() and log_path.stat().st_size > max_bytes:
                raw_lines = log_path.read_text(encoding="utf-8", errors="ignore").splitlines()
                log_path.write_text("\n".join(raw_lines[-200:]) + "\n", encoding="utf-8")

            dt_str = datetime.fromtimestamp(ts, tz=_BJ_TZ).strftime("%Y-%m-%d %H:%M:%S")
            icon = "🚨" if severity == "critical" else "⚠️"
            line = f"[{dt_str}] {icon} [{severity.upper()}] [{platform}:{account_id}] ({event_type}) {message}\n"
            with log_path.open("a", encoding="utf-8") as f:
                f.write(line)
        except Exception:
            pass

    def _trip_account(
        self,
        account_id: str,
        platform: str,
        *,
        reason: str,
        event_type: str,
        post_key: str = "",
        reply_id: str = "",
        detail: Optional[Dict[str, Any]] = None,
        ts: Optional[int] = None,
    ) -> PromoAccountRecord:
        updated = self.store.update_account(
            account_id,
            health_state="tripped",
            risk_score=100,
            trip_reason=reason,
        )
        self._write_alert(
            platform=platform,
            account_id=account_id,
            event_type=event_type,
            severity="critical",
            message=f"触发硬熔断收手: {reason}",
            post_key=post_key,
            reply_id=reply_id,
            detail=detail,
            ts=ts,
        )
        return updated

    def _enter_cooling(
        self,
        account_id: str,
        platform: str,
        *,
        duration_sec: int,
        reason: str,
        event_type: str,
        risk_score: int,
        post_key: str = "",
        reply_id: str = "",
        detail: Optional[Dict[str, Any]] = None,
        ts: Optional[int] = None,
    ) -> PromoAccountRecord:
        now = int(ts if ts is not None else time.time())
        until = now + max(60, int(duration_sec))
        updated = self.store.update_account(
            account_id,
            health_state="cooling",
            risk_score=min(95, max(50, int(risk_score))),
            cooldown_until=until,
            trip_reason=reason,
        )
        hours = duration_sec / 3600.0
        self._write_alert(
            platform=platform,
            account_id=account_id,
            event_type=event_type,
            severity="critical",
            message=f"自动进入冷却 {hours:.1f} 小时: {reason}",
            post_key=post_key,
            reply_id=reply_id,
            detail=detail,
            ts=now,
        )
        return updated

    def preflight_check(
        self,
        account_id: str,
        platform: str = "xiaohongshu",
        action_type: str = "post",
        *,
        now_ts: Optional[int] = None,
        user_data_dir: str = "",
        max_per_hour: Optional[int] = None,
        max_per_day: Optional[int] = None,
        min_interval_sec: Optional[int] = None,
    ) -> GateDecision:
        now = int(now_ts if now_ts is not None else time.time())
        role = "poster" if action_type == "post" else "reader"
        acc = self.store.get_or_create_account(
            account_id,
            platform=platform,
            role=role,
            user_data_dir=user_data_dir,
            max_per_hour=max_per_hour,
            max_per_day=max_per_day,
            min_interval_sec=min_interval_sec,
        )

        sync_fields: Dict[str, Any] = {}
        if user_data_dir and acc.user_data_dir != user_data_dir:
            sync_fields["user_data_dir"] = user_data_dir
        if max_per_hour is not None and acc.max_per_hour != max_per_hour:
            sync_fields["max_per_hour"] = max_per_hour
        if max_per_day is not None and acc.max_per_day != max_per_day:
            sync_fields["max_per_day"] = max_per_day
        if min_interval_sec is not None and acc.min_interval_sec != min_interval_sec:
            sync_fields["min_interval_sec"] = min_interval_sec
        if sync_fields:
            acc = self.store.update_account(account_id, **sync_fields)

        if not acc.enabled:
            return GateDecision(
                allowed=False,
                health_state=acc.health_state,
                risk_score=acc.risk_score,
                reason="账号已被配置停用 (enabled=False)",
            )

        state = acc.health_state
        risk = acc.risk_score

        if state == "tripped":
            return GateDecision(
                allowed=False,
                health_state="tripped",
                risk_score=risk,
                reason=f"账号已硬熔断收手: {acc.trip_reason or '存在高危风控或连续暗吞'}",
                advice="请先人工核实该账号在平台端无禁言与异常，排查后执行 reset_circuit 恢复",
            )

        if state == "offline":
            return GateDecision(
                allowed=False,
                health_state="offline",
                risk_score=risk,
                reason=f"账号处于未登录/掉线状态: {acc.trip_reason or '登录凭证已失效'}",
                advice="请先执行扫码登录保存凭证",
            )

        if state == "cooling":
            if now < acc.cooldown_until:
                wait_sec = acc.cooldown_until - now
                return GateDecision(
                    allowed=False,
                    health_state="cooling",
                    risk_score=risk,
                    reason=f"账号处于自动冷却保护期（{acc.trip_reason or '风控降温'}），剩余约 {wait_sec // 60 + 1} 分钟",
                    advice="等待冷却期结束或人工排查后 reset_circuit",
                    wait_seconds=wait_sec,
                )
            acc = self.store.update_account(
                account_id,
                health_state="caution",
                risk_score=max(20, risk - 20),
                cooldown_until=0,
                recovery_at=now,
                trip_reason="",
            )
            state = "caution"
            risk = acc.risk_score
            self._write_alert(
                platform=platform,
                account_id=account_id,
                event_type="cooling_ended",
                severity="info",
                message="冷却期结束，已自动降级为 caution 谨慎试探状态",
                ts=now,
            )

        if action_type != "post":
            return GateDecision(allowed=True, health_state=state, risk_score=risk, reason="拉取账号状态正常")

        if self.policy.respect_quiet_hours and _is_in_quiet_hours(
            now, self.policy.quiet_hours_start, self.policy.quiet_hours_end
        ):
            return GateDecision(
                allowed=False,
                health_state=state,
                risk_score=risk,
                reason="当前处于深夜静默时段（00:30–07:30），为贴近真人作息禁止自动发评",
            )

        unverified = self.store.count_account_unverified(account_id)
        if unverified >= self.policy.max_unverified_backlog:
            return GateDecision(
                allowed=False,
                health_state=state,
                risk_score=risk,
                reason=f"该账号已有 {unverified} 条已发评论尚未完成公开可见性验存（上限 {self.policy.max_unverified_backlog}）",
                advice="必须先运行 verify 确认上一条评论没有被暗吞，再继续发下一条",
            )

        survival_since = max(now - 86400, int(acc.recovery_at or 0))
        stats_24h = self.store.get_account_verify_stats_since(account_id, survival_since)
        if (
            stats_24h["total"] >= self.policy.min_survival_samples_24h
            and stats_24h["survival_rate"] is not None
            and stats_24h["survival_rate"] < self.policy.min_survival_rate_24h
        ):
            rate_pct = int(round(stats_24h["survival_rate"] * 100))
            self._enter_cooling(
                account_id,
                platform,
                duration_sec=self.policy.survival_cooldown_sec,
                reason=f"近24小时评论公开存活率仅 {rate_pct}%（{stats_24h['alive']}/{stats_24h['total']}）",
                event_type="low_survival_rate",
                risk_score=risk + 30,
                detail=stats_24h,
                ts=now,
            )
            return GateDecision(
                allowed=False,
                health_state="cooling",
                risk_score=min(95, risk + 30),
                reason=f"近24小时存活率仅 {rate_pct}% 触发自动冷却停手",
                wait_seconds=self.policy.survival_cooldown_sec,
            )

        eff_hour_cap = int(acc.max_per_hour if acc.max_per_hour is not None else self.policy.max_posts_per_hour)
        eff_day_cap = int(acc.max_per_day if acc.max_per_day is not None else self.policy.max_posts_per_day)
        eff_interval = int(acc.min_interval_sec if acc.min_interval_sec is not None else self.policy.min_post_interval_sec)

        posts_1h = self.store.count_account_posts_since(account_id, now - 3600)
        if posts_1h >= eff_hour_cap:
            return GateDecision(
                allowed=False,
                health_state=state,
                risk_score=risk,
                reason=f"近 1 小时已发评 {posts_1h} 条，达到每小时上限 ({eff_hour_cap})",
            )

        posts_24h = self.store.count_account_posts_since(account_id, now - 86400)
        if posts_24h >= eff_day_cap:
            return GateDecision(
                allowed=False,
                health_state=state,
                risk_score=risk,
                reason=f"近 24 小时已发评 {posts_24h} 条，达到每日安全上限 ({eff_day_cap})",
            )

        required_interval = int(eff_interval * self.policy.caution_interval_multiplier) if state == "caution" else eff_interval
        elapsed = now - int(acc.last_post_at or 0)
        if acc.last_post_at > 0 and elapsed < required_interval:
            wait_sec = required_interval - elapsed
            return GateDecision(
                allowed=False,
                health_state=state,
                risk_score=risk,
                reason=f"距离上一条发评仅 {elapsed}s（要求至少间隔 {required_interval}s）",
                wait_seconds=wait_sec,
            )

        return GateDecision(allowed=True, health_state=state, risk_score=risk, reason="观测者放行：账号处于安全区")

    def record_post_outcome(
        self,
        account_id: str,
        platform: str = "xiaohongshu",
        *,
        ok: bool,
        post_key: str = "",
        reply_id: str = "",
        error_code: str = "",
        message: str = "",
        is_offline: bool = False,
        is_risk_blocked: bool = False,
        now_ts: Optional[int] = None,
    ) -> PromoAccountRecord:
        now = int(now_ts if now_ts is not None else time.time())
        acc = self.store.get_or_create_account(account_id, platform=platform, role="poster")
        msg_lower = str(message or "").lower()

        if ok:
            updated = self.store.update_account(account_id, consecutive_failures=0, last_post_at=now)
            self._write_alert(
                platform=platform,
                account_id=account_id,
                event_type="post_ok",
                severity="info",
                message="评论已发出，等待观测者公开可见性验存",
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )
            return updated

        if is_risk_blocked or error_code == "RISK_CONTROL_BLOCKED" or any(k in msg_lower for k in _HARD_TRIP_KEYWORDS):
            self.store.update_account(account_id, consecutive_risk_hits=acc.consecutive_risk_hits + 1)
            return self._trip_account(
                account_id,
                platform,
                reason=f"发评触发高危风控或禁言提示 ({error_code}: {message})",
                event_type="post_risk_tripped",
                post_key=post_key,
                reply_id=reply_id,
                detail={"error_code": error_code, "message": message},
                ts=now,
            )

        if is_offline or error_code == "ACCOUNT_OFFLINE":
            updated = self.store.update_account(
                account_id,
                health_state="offline",
                trip_reason=message or "发评账号掉线",
            )
            self._write_alert(
                platform=platform,
                account_id=account_id,
                event_type="post_offline",
                severity="critical",
                message=f"发评账号掉线: {message}",
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )
            return updated

        if any(k in msg_lower for k in _FREQ_COOLING_KEYWORDS):
            return self._enter_cooling(
                account_id,
                platform,
                duration_sec=self.policy.failure_cooldown_sec,
                reason=f"触发平台频控提示 ({error_code}: {message})",
                event_type="post_rate_limited",
                risk_score=acc.risk_score + 35,
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )

        failures = acc.consecutive_failures + 1
        risk = min(90, acc.risk_score + 20)
        if failures >= self.policy.failure_cooldown_threshold:
            self.store.update_account(account_id, consecutive_failures=failures)
            return self._enter_cooling(
                account_id,
                platform,
                duration_sec=self.policy.failure_cooldown_sec,
                reason=f"连续 {failures} 次发评失败 ({error_code}: {message})",
                event_type="post_consecutive_failures",
                risk_score=risk,
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )

        updated = self.store.update_account(
            account_id,
            consecutive_failures=failures,
            risk_score=risk,
            health_state="caution" if acc.health_state == "healthy" else acc.health_state,
        )
        self._write_alert(
            platform=platform,
            account_id=account_id,
            event_type="post_failed",
            severity="warn",
            message=f"发评失败（第 {failures} 次）[{error_code}]: {message}",
            post_key=post_key,
            reply_id=reply_id,
            ts=now,
        )
        return updated

    def record_verify_outcome(
        self,
        account_id: str,
        platform: str = "xiaohongshu",
        *,
        verdict: str,
        post_key: str = "",
        reply_id: str = "",
        likes: int = 0,
        replies_count: int = 0,
        error_code: str = "",
        message: str = "",
        is_risk_blocked: bool = False,
        now_ts: Optional[int] = None,
    ) -> PromoAccountRecord:
        now = int(now_ts if now_ts is not None else time.time())
        acc = self.store.get_or_create_account(account_id, platform=platform, role="poster")

        if verdict == "visible":
            new_risk = max(0, acc.risk_score - 10)
            new_state = "healthy" if acc.health_state == "caution" and new_risk <= 15 else acc.health_state
            updated = self.store.update_account(
                account_id,
                health_state=new_state,
                risk_score=new_risk,
                consecutive_shadowbans=0,
                last_verify_at=now,
                trip_reason="",
            )
            self._write_alert(
                platform=platform,
                account_id=account_id,
                event_type="verify_alive",
                severity="info",
                message=f"验存确认公开可见（赞={likes}，子回复={replies_count}）",
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )
            if replies_count > 0:
                self._write_alert(
                    platform=platform,
                    account_id=account_id,
                    event_type="buyer_reply_detected",
                    severity="info",
                    message=f"评论下收到 {replies_count} 条新追问/回复，可准备二次承接",
                    post_key=post_key,
                    reply_id=reply_id,
                    detail={"replies_count": replies_count, "likes": likes},
                    ts=now,
                )
            return updated

        if verdict == "not_visible":
            sb_cnt = acc.consecutive_shadowbans + 1
            risk = min(100, acc.risk_score + 40)
            self.store.update_account(
                account_id,
                consecutive_shadowbans=sb_cnt,
                risk_score=risk,
                last_verify_at=now,
            )
            if sb_cnt >= self.policy.shadowban_trip_threshold:
                return self._trip_account(
                    account_id,
                    platform,
                    reason=f"连续 {sb_cnt} 条评论在公开视角不可见（疑似系统暗吞）",
                    event_type="shadowban_tripped",
                    post_key=post_key,
                    reply_id=reply_id,
                    detail={"consecutive_shadowbans": sb_cnt},
                    ts=now,
                )

            survival_since = max(now - 86400, int(acc.recovery_at or 0))
            stats_24h = self.store.get_account_verify_stats_since(account_id, survival_since)
            if (
                stats_24h["total"] >= self.policy.min_survival_samples_24h
                and stats_24h["survival_rate"] is not None
                and stats_24h["survival_rate"] < self.policy.min_survival_rate_24h
            ):
                return self._enter_cooling(
                    account_id,
                    platform,
                    duration_sec=self.policy.survival_cooldown_sec,
                    reason=f"单条被暗吞且近24h存活率跌破阈值 ({stats_24h['alive']}/{stats_24h['total']})",
                    event_type="shadowban_low_survival_cooling",
                    risk_score=risk,
                    post_key=post_key,
                    reply_id=reply_id,
                    detail=stats_24h,
                    ts=now,
                )

            updated = self.store.update_account(
                account_id,
                health_state="caution",
                trip_reason="出现单次评论公开不可见，已自动降速为 caution",
            )
            self._write_alert(
                platform=platform,
                account_id=account_id,
                event_type="shadowban_warn",
                severity="warn",
                message=f"疑似暗吞告警（第 {sb_cnt} 次）：公开视角未找到刚发评论，已自动切换 caution 降速",
                post_key=post_key,
                reply_id=reply_id,
                ts=now,
            )
            return updated

        updated = self.store.update_account(account_id, last_verify_at=now)
        self._write_alert(
            platform=platform,
            account_id=account_id,
            event_type="verify_inconclusive",
            severity="warn" if is_risk_blocked else "info",
            message=f"验存未决（不计入暗吞）[{error_code}]: {message}",
            post_key=post_key,
            reply_id=reply_id,
            ts=now,
        )
        return updated

    def reset_circuit(self, account_id: str, note: str = "人工确认排查后恢复") -> PromoAccountRecord:
        now = int(time.time())
        acc = self.store.get_or_create_account(account_id)
        updated = self.store.update_account(
            account_id,
            health_state="healthy",
            risk_score=0,
            consecutive_failures=0,
            consecutive_shadowbans=0,
            consecutive_risk_hits=0,
            consecutive_empty_searches=0,
            cooldown_until=0,
            recovery_at=now,
            trip_reason="",
        )
        self._write_alert(
            platform=acc.platform,
            account_id=account_id,
            event_type="circuit_reset",
            severity="info",
            message=f"人工重置熔断/冷却状态: {note}",
        )
        return updated

    def build_health_report(self, platform: str = "", now_ts: Optional[int] = None) -> Dict[str, Any]:
        now = int(now_ts if now_ts is not None else time.time())
        accounts = self.store.list_accounts(platform=platform)
        enriched: List[Dict[str, Any]] = []
        for acc in accounts:
            eff_day = int(acc.max_per_day if acc.max_per_day is not None else self.policy.max_posts_per_day)
            posts_1h = self.store.count_account_posts_since(acc.account_id, now - 3600)
            posts_24h = self.store.count_account_posts_since(acc.account_id, now - 86400)
            unverified = self.store.count_account_unverified(acc.account_id)
            stats_24h = self.store.get_account_verify_stats_since(acc.account_id, now - 86400)
            enriched.append(
                {
                    **acc.to_dict(),
                    "posts_1h": posts_1h,
                    "posts_24h": posts_24h,
                    "remaining_today": max(0, eff_day - posts_24h),
                    "unverified_backlog": unverified,
                    "verify_stats_24h": stats_24h,
                }
            )

        alerts = self.store.list_observer_logs(limit=10, platform=platform, severity_in=("warn", "critical"))
        buyer_replies = [
            ev
            for ev in self.store.list_observer_logs(limit=20, platform=platform, severity_in=("info",))
            if ev.get("event_type") == "buyer_reply_detected"
        ][:5]
        reply_counts = self.store.count_replies_by_status(source=platform)

        return {
            "platform": platform or "all",
            "checked_at": datetime.fromtimestamp(now, tz=_BJ_TZ).isoformat(timespec="seconds"),
            "accounts": enriched,
            "reply_queue": reply_counts,
            "recent_alerts": alerts,
            "recent_buyer_replies": buyer_replies,
        }
