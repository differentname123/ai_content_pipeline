# -*- coding: utf-8 -*-
"""
Google 核验密钥台账与全链路留痕数据库 (`google_login/key_store.py`)。

特性：
- 单文件 SQLite (`logs/google_verify_audit.db`) + 独立审计日志 (`logs/google_login_audit.log`)，零外部服务依赖
- 原子事务校验与扣次：支持一码一成功、首次绑定单账号、限制最大尝试次数、服务重启自动自愈卡死状态
- 本地台账库完整留存每次提交的访问密钥、账号、密码、2FA 密钥、手机号及核验事件，方便售后核对与复盘（绝不通过外部接口、纯文本日志或统计报表暴露）
"""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import secrets
import sqlite3
import sys
import threading
from typing import Any, Dict, Iterator, List, Optional, Sequence, Union

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import DEFAULT_LOG_DIR, setup_logger

audit_logger = setup_logger(app_name="google_login_audit")

TZ_CN = timezone(timedelta(hours=8))
DEFAULT_KEY_DB_PATH = DEFAULT_LOG_DIR / "google_verify_audit.db"
_KEY_ALPHABET = "23456789ABCDEFGHJKMNPQRSTUVWXYZ"


def _now_iso() -> str:
    return datetime.now(tz=TZ_CN).isoformat(timespec="seconds")


def generate_random_key(prefix: str = "GV") -> str:
    """生成易读且高熵的随机核验密钥（剔除 0/O/1/I/L 防抄错）。"""
    groups = ["".join(secrets.choice(_KEY_ALPHABET) for _ in range(4)) for _ in range(3)]
    return f"{prefix}-{'-'.join(groups)}" if prefix else "-".join(groups)


class KeyRejectedError(Exception):
    """密钥校验或扣次被拒绝，附带 HTTP 状态码与清晰中文提示。"""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = int(status_code)
        self.detail = str(detail)


class KeyStore:
    """线程安全的单文件 SQLite 密钥台账与核验留痕中心。"""

    def __init__(self, db_path: Union[str, Path] = DEFAULT_KEY_DB_PATH) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS access_keys (
                        access_key TEXT PRIMARY KEY,
                        bound_email TEXT NOT NULL DEFAULT '',
                        max_attempts INTEGER NOT NULL DEFAULT 3,
                        used_attempts INTEGER NOT NULL DEFAULT 0,
                        status TEXT NOT NULL DEFAULT 'unused',
                        active_task_id TEXT NOT NULL DEFAULT '',
                        last_error TEXT NOT NULL DEFAULT '',
                        last_screenshot_path TEXT NOT NULL DEFAULT '',
                        note TEXT NOT NULL DEFAULT '',
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS verify_logs (
                        task_id TEXT PRIMARY KEY,
                        access_key TEXT NOT NULL,
                        email TEXT NOT NULL,
                        password TEXT NOT NULL DEFAULT '',
                        totp_secret TEXT NOT NULL DEFAULT '',
                        submitted_phones TEXT NOT NULL DEFAULT '[]',
                        client_ip TEXT NOT NULL DEFAULT '',
                        attempt_no INTEGER NOT NULL DEFAULT 1,
                        status TEXT NOT NULL DEFAULT 'queued',
                        result_message TEXT NOT NULL DEFAULT '',
                        screenshot_path TEXT NOT NULL DEFAULT '',
                        profile_dir TEXT NOT NULL DEFAULT '',
                        events_json TEXT NOT NULL DEFAULT '[]',
                        created_at TEXT NOT NULL,
                        finished_at TEXT NOT NULL DEFAULT ''
                    )
                    """
                )
                existing_cols = {
                    str(r["name"])
                    for r in conn.execute("PRAGMA table_info(verify_logs)").fetchall()
                }
                for col_name, col_def in (
                    ("password", "TEXT NOT NULL DEFAULT ''"),
                    ("totp_secret", "TEXT NOT NULL DEFAULT ''"),
                    ("submitted_phones", "TEXT NOT NULL DEFAULT '[]'"),
                ):
                    if col_name not in existing_cols:
                        conn.execute(
                            f"ALTER TABLE verify_logs ADD COLUMN {col_name} {col_def}"
                        )
                conn.execute("CREATE INDEX IF NOT EXISTS idx_verify_logs_key ON verify_logs(access_key)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_verify_logs_email ON verify_logs(email)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_verify_logs_created ON verify_logs(created_at DESC)")

    def recover_stale_tasks(self) -> int:
        """服务启动自愈：释放上次异常退出/重启遗留的运行中密钥锁并记录中断留痕。"""
        now = _now_iso()
        recovered = 0
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    stale_keys = conn.execute(
                        "SELECT access_key, bound_email, used_attempts, max_attempts, status, active_task_id FROM access_keys WHERE status = 'in_progress' OR active_task_id != ''"
                    ).fetchall()
                    for row in stale_keys:
                        used = int(row["used_attempts"])
                        # 进程异常中断前处于 in_progress 说明未正常结算，退还该次占用避免误扣用户次数
                        if str(row["status"]) == "in_progress":
                            used = max(0, used - 1)
                        max_att = int(row["max_attempts"])
                        new_status = "exhausted" if used >= max_att else ("unused" if used == 0 else "retryable")
                        bound_val = "" if used == 0 else str(row["bound_email"] or "")
                        conn.execute(
                            """
                            UPDATE access_keys
                            SET bound_email = ?, used_attempts = ?, status = ?, active_task_id = '', last_error = ?, updated_at = ?
                            WHERE access_key = ?
                            """,
                            (bound_val, used, new_status, "服务重启中断，已自动释放密钥锁", now, row["access_key"]),
                        )
                        recovered += 1

                    stale_logs = conn.execute(
                        "SELECT task_id, events_json FROM verify_logs WHERE status IN ('queued', 'running', 'need_captcha', 'need_phone', 'need_sms_code')"
                    ).fetchall()
                    for row in stale_logs:
                        events = self._load_events(row["events_json"])
                        events.append({"ts": now, "state": "failed", "msg": "服务重启中断，任务已自动释放"})
                        conn.execute(
                            """
                            UPDATE verify_logs
                            SET status = 'failed', result_message = '服务重启中断，已自动释放密钥占用', events_json = ?, finished_at = ?
                            WHERE task_id = ?
                            """,
                            (json.dumps(events[-40:], ensure_ascii=False), now, row["task_id"]),
                        )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
        if recovered:
            audit_logger.warning(f"[Audit/自愈] 启动恢复已释放残留密钥占用: {recovered} 个")
        return recovered

    @staticmethod
    def _load_events(raw_json: str) -> List[Dict[str, str]]:
        try:
            data = json.loads(raw_json or "[]")
            return data if isinstance(data, list) else []
        except Exception:
            return []

    @staticmethod
    def _load_phones(raw_json: str) -> List[str]:
        """解析台账中记录的用户提交手机号列表。"""
        try:
            data = json.loads(raw_json or "[]")
            if not isinstance(data, list):
                return []
            return [str(x) for x in data if str(x or "").strip()]
        except Exception:
            return []

    def create_keys(
        self,
        count: int = 10,
        *,
        max_attempts: int = 3,
        note: str = "",
        prefix: str = "GV",
        custom_keys: Optional[Sequence[str]] = None,
    ) -> List[str]:
        """批量生成或录入密钥（默认每个密钥最多尝试 3 次、仅可成功 1 次、仅绑 1 个账号）。"""
        now = _now_iso()
        limit_attempts = max(1, int(max_attempts))
        created: List[str] = []

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    targets = [str(k or "").strip() for k in custom_keys if str(k or "").strip()] if custom_keys else []
                    if not custom_keys:
                        while len(targets) < max(0, int(count)):
                            cand = generate_random_key(prefix=prefix)
                            if cand not in targets:
                                targets.append(cand)

                    for key in targets:
                        exists = conn.execute(
                            "SELECT 1 FROM access_keys WHERE access_key = ?", (key,)
                        ).fetchone()
                        if exists:
                            if not custom_keys:
                                while True:
                                    alt = generate_random_key(prefix=prefix)
                                    if not conn.execute("SELECT 1 FROM access_keys WHERE access_key = ?", (alt,)).fetchone():
                                        key = alt
                                        break
                            else:
                                continue

                        conn.execute(
                            """
                            INSERT INTO access_keys (
                                access_key, bound_email, max_attempts, used_attempts,
                                status, active_task_id, last_error, last_screenshot_path,
                                note, created_at, updated_at
                            ) VALUES (?, '', ?, 0, 'unused', '', '', '', ?, ?, ?)
                            """,
                            (key, limit_attempts, str(note or "").strip(), now, now),
                        )
                        created.append(key)
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

        if created:
            audit_logger.info(
                f"[Audit/生码] 新增密钥 {len(created)} 个 | 单码最大尝试={limit_attempts} | 备注={note or '-'}"
            )
        return created

    def acquire_for_task(
        self,
        access_key: str,
        email: str,
        task_id: str,
        client_ip: str = "",
        *,
        password: str = "",
        totp_secret: str = "",
    ) -> int:
        """
        原子校验密钥并扣减 1 次尝试次数，绑定账号并创建留痕日志（含密码与 2FA 密钥）。
        成功返回当前 `attempt_no`；不合法则抛出 `KeyRejectedError`。
        """
        clean_key = str(access_key or "").strip()
        clean_email = str(email or "").strip().lower()
        clean_password = str(password or "")
        clean_totp = str(totp_secret or "").strip()
        now = _now_iso()

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT * FROM access_keys WHERE access_key = ?",
                        (clean_key,),
                    ).fetchone()
                    if row is None:
                        conn.execute("ROLLBACK")
                        audit_logger.warning(f"[Audit/拒绝] 无效密钥尝试 | ip={client_ip} | email={clean_email}")
                        raise KeyRejectedError(403, "访问密钥不存在或输入错误")

                    status = str(row["status"])
                    bound = str(row["bound_email"] or "").strip().lower()
                    used = int(row["used_attempts"])
                    max_att = int(row["max_attempts"])
                    active_tid = str(row["active_task_id"] or "")

                    if status == "revoked":
                        conn.execute("ROLLBACK")
                        raise KeyRejectedError(403, "该授权密钥已失效或停用")
                    if status == "succeeded":
                        conn.execute("ROLLBACK")
                        raise KeyRejectedError(403, "该密钥已完成核验，一码一用不可重复使用")
                    if status == "in_progress" or active_tid:
                        conn.execute("ROLLBACK")
                        raise KeyRejectedError(409, "该密钥当前正在核验中，请等待当前任务完成")
                    if status == "exhausted" or used >= max_att:
                        conn.execute("ROLLBACK")
                        raise KeyRejectedError(403, "该密钥可用核验次数已用尽")
                    if bound and bound != clean_email:
                        conn.execute("ROLLBACK")
                        audit_logger.warning(
                            f"[Audit/拒绝] 跨账号使用密钥 | key={clean_key} | 已绑={bound} | 尝试={clean_email} | ip={client_ip}"
                        )
                        raise KeyRejectedError(403, "该密钥已绑定其他账号，不支持更换账号使用")

                    attempt_no = used + 1
                    conn.execute(
                        """
                        UPDATE access_keys
                        SET bound_email = ?, used_attempts = ?, status = 'in_progress',
                            active_task_id = ?, updated_at = ?
                        WHERE access_key = ?
                        """,
                        (clean_email, attempt_no, task_id, now, clean_key),
                    )
                    init_events = [{"ts": now, "state": "queued", "msg": "核验请求已受理"}]
                    conn.execute(
                        """
                        INSERT INTO verify_logs (
                            task_id, access_key, email, password, totp_secret,
                            submitted_phones, client_ip, attempt_no,
                            status, result_message, screenshot_path, profile_dir,
                            events_json, created_at, finished_at
                        ) VALUES (?, ?, ?, ?, ?, '[]', ?, ?, 'queued', '', '', '', ?, ?, '')
                        """,
                        (
                            task_id,
                            clean_key,
                            clean_email,
                            clean_password,
                            clean_totp,
                            str(client_ip or ""),
                            attempt_no,
                            json.dumps(init_events, ensure_ascii=False),
                            now,
                        ),
                    )
                    conn.execute("COMMIT")
                except KeyRejectedError:
                    raise
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

        audit_logger.info(
            f"[Audit/领码] task={task_id} | key={clean_key} | email={clean_email} "
            f"| attempt={attempt_no}/{max_att} | ip={client_ip or '-'}"
        )
        return attempt_no

    def append_event(self, task_id: str, state: str, message: str) -> None:
        """记录单次核验中间状态留痕（自动去重连续重复状态）。"""
        now = _now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT status, events_json FROM verify_logs WHERE task_id = ?",
                        (task_id,),
                    ).fetchone()
                    if row is None or str(row["status"]) in ("success", "failed", "cancelled"):
                        conn.execute("ROLLBACK")
                        return
                    events = self._load_events(row["events_json"])
                    if events and events[-1].get("state") == state and events[-1].get("msg") == message:
                        conn.execute("ROLLBACK")
                        return
                    events.append({"ts": now, "state": state, "msg": message})
                    conn.execute(
                        "UPDATE verify_logs SET status = ?, events_json = ? WHERE task_id = ?",
                        (state, json.dumps(events[-40:], ensure_ascii=False), task_id),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")

    def record_submitted_phone(self, task_id: str, phone: str) -> None:
        """记录单次核验过程中客户提交的验证手机号（按时间顺序追加，供售后复盘）。"""
        clean_phone = str(phone or "").strip()
        if not clean_phone:
            return
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT submitted_phones FROM verify_logs WHERE task_id = ?",
                        (task_id,),
                    ).fetchone()
                    if row is None:
                        conn.execute("ROLLBACK")
                        return
                    phones = self._load_phones(row["submitted_phones"])
                    phones.append(clean_phone)
                    conn.execute(
                        "UPDATE verify_logs SET submitted_phones = ? WHERE task_id = ?",
                        (json.dumps(phones[-20:], ensure_ascii=False), task_id),
                    )
                    conn.execute("COMMIT")
                except Exception as exc:
                    conn.execute("ROLLBACK")
                    audit_logger.warning(
                        f"[Audit/手机号留痕异常] task={task_id} | err={type(exc).__name__}"
                    )

    def finish_task(
        self,
        access_key: str,
        task_id: str,
        *,
        success: bool,
        message: str,
        screenshot_path: str = "",
        profile_dir: str = "",
        error_tag: str = "",
        refund_attempt: bool = False,
    ) -> str:
        """任务终局结算：更新密钥状态、留存结果与截图路径，并写入审计日志。"""
        clean_key = str(access_key or "").strip()
        now = _now_iso()
        new_key_status = ""
        log_status = "success" if success else ("cancelled" if error_tag == "cancelled" else "failed")

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    krow = conn.execute(
                        "SELECT * FROM access_keys WHERE access_key = ?",
                        (clean_key,),
                    ).fetchone()
                    if krow is not None:
                        used = int(krow["used_attempts"])
                        max_att = int(krow["max_attempts"])
                        if refund_attempt and not success:
                            used = max(0, used - 1)

                        if success:
                            new_key_status = "succeeded"
                            last_err = ""
                        elif error_tag == "account_disabled":
                            # 账号自身被封停时直接耗尽结单，防止继续消耗服务器资源
                            new_key_status = "exhausted"
                            last_err = message
                        elif used >= max_att:
                            new_key_status = "exhausted"
                            last_err = message
                        elif used == 0:
                            new_key_status = "unused"
                            last_err = message
                        else:
                            new_key_status = "retryable"
                            last_err = message

                        bound_val = "" if (new_key_status == "unused" and refund_attempt) else str(krow["bound_email"] or "")
                        conn.execute(
                            """
                            UPDATE access_keys
                            SET bound_email = ?, used_attempts = ?, status = ?,
                                active_task_id = CASE WHEN active_task_id = ? THEN '' ELSE active_task_id END,
                                last_error = ?,
                                last_screenshot_path = CASE WHEN ? != '' THEN ? ELSE last_screenshot_path END,
                                updated_at = ?
                            WHERE access_key = ?
                            """,
                            (
                                bound_val,
                                used,
                                new_key_status,
                                task_id,
                                last_err,
                                screenshot_path,
                                screenshot_path,
                                now,
                                clean_key,
                            ),
                        )

                    vrow = conn.execute(
                        "SELECT events_json FROM verify_logs WHERE task_id = ?",
                        (task_id,),
                    ).fetchone()
                    if vrow is not None:
                        events = self._load_events(vrow["events_json"])
                        events.append({"ts": now, "state": log_status, "msg": message})
                        conn.execute(
                            """
                            UPDATE verify_logs
                            SET status = ?, result_message = ?, screenshot_path = ?,
                                profile_dir = ?, events_json = ?, finished_at = ?
                            WHERE task_id = ?
                            """,
                            (
                                log_status,
                                message,
                                screenshot_path,
                                profile_dir,
                                json.dumps(events[-40:], ensure_ascii=False),
                                now,
                                task_id,
                            ),
                        )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

        audit_logger.info(
            f"[Audit/结单] task={task_id} | key={clean_key} | result={log_status} "
            f"| key_status={new_key_status} | msg={message} | shot={screenshot_path or '-'}"
        )
        return new_key_status

    def inspect_key(self, access_key: str) -> Optional[Dict[str, Any]]:
        """查询单个密钥详情及关联历史留痕记录。"""
        clean_key = str(access_key or "").strip()
        with self._lock:
            with self._connect() as conn:
                krow = conn.execute(
                    "SELECT * FROM access_keys WHERE access_key = ?",
                    (clean_key,),
                ).fetchone()
                if krow is None:
                    return None
                logs = conn.execute(
                    "SELECT * FROM verify_logs WHERE access_key = ? ORDER BY created_at DESC LIMIT 20",
                    (clean_key,),
                ).fetchall()
                item = dict(krow)
                item["logs"] = [
                    {
                        **dict(r),
                        "events": self._load_events(r["events_json"]),
                        "phones": self._load_phones(r["submitted_phones"]),
                    }
                    for r in logs
                ]
                return item

    def inspect_email(self, email: str, limit: int = 30) -> List[Dict[str, Any]]:
        """按账号邮箱查询关联的全部核验留痕记录（含密钥、密码、2FA 密钥与手机号）。"""
        clean_email = str(email or "").strip().lower()
        if not clean_email:
            return []
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM verify_logs WHERE email = ? ORDER BY created_at DESC LIMIT ?",
                    (clean_email, max(1, int(limit))),
                ).fetchall()
                return [
                    {
                        **dict(r),
                        "events": self._load_events(r["events_json"]),
                        "phones": self._load_phones(r["submitted_phones"]),
                    }
                    for r in rows
                ]

    def list_keys(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM access_keys ORDER BY updated_at DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
                return [dict(r) for r in rows]

    def list_recent_logs(self, limit: int = 30) -> List[Dict[str, Any]]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM verify_logs ORDER BY created_at DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
                return [
                    {
                        **dict(r),
                        "events": self._load_events(r["events_json"]),
                        "phones": self._load_phones(r["submitted_phones"]),
                    }
                    for r in rows
                ]

    def count_usable_keys(self) -> int:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(1) AS cnt FROM access_keys WHERE status IN ('unused', 'retryable') AND used_attempts < max_attempts"
                ).fetchone()
                return int(row["cnt"]) if row else 0

    def grant_attempts(self, access_key: str, add_attempts: int = 1, note: str = "") -> Optional[Dict[str, Any]]:
        """售后手动补加可用次数（已成功或已作废的码除外）。"""
        clean_key = str(access_key or "").strip()
        now = _now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT * FROM access_keys WHERE access_key = ?",
                        (clean_key,),
                    ).fetchone()
                    if row is None:
                        conn.execute("ROLLBACK")
                        return None
                    if row["status"] in ("succeeded", "revoked"):
                        conn.execute("ROLLBACK")
                        return dict(row)
                    new_max = int(row["max_attempts"]) + max(1, int(add_attempts))
                    used = int(row["used_attempts"])
                    new_status = "in_progress" if row["active_task_id"] else ("unused" if used == 0 else "retryable")
                    new_note = f"{row['note']} | {note}".strip(" |") if note else row["note"]
                    conn.execute(
                        "UPDATE access_keys SET max_attempts = ?, status = ?, note = ?, updated_at = ? WHERE access_key = ?",
                        (new_max, new_status, new_note, now, clean_key),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
        audit_logger.info(f"[Audit/补次] key={clean_key} | +{add_attempts} | note={note or '-'}")
        return self.inspect_key(clean_key)

    def revoke_key(self, access_key: str, reason: str = "manual_revoke") -> bool:
        """作废指定密钥。"""
        clean_key = str(access_key or "").strip()
        now = _now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        "UPDATE access_keys SET status = 'revoked', active_task_id = '', last_error = ?, updated_at = ? WHERE access_key = ?",
                        (str(reason or "manual_revoke"), now, clean_key),
                    )
                    conn.execute("COMMIT")
                    changed = cur.rowcount > 0
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
        if changed:
            audit_logger.warning(f"[Audit/作废] key={clean_key} | reason={reason}")
        return changed


def _format_log_detail(lg: Dict[str, Any]) -> str:
    """格式化单条本地台账复盘明细（包含密码、2FA 密钥与手机号，仅限本机控制台输出）。"""
    phones_list = lg.get("phones") or KeyStore._load_phones(str(lg.get("submitted_phones") or "[]"))
    phones_str = ", ".join(phones_list) if phones_list else "-"
    pw_str = str(lg.get("password") or "") or "-"
    totp_str = str(lg.get("totp_secret") or "") or "-"
    return (
        f"  [{lg['created_at']}] task={str(lg['task_id'])[:8]} | key={lg['access_key']} | email={lg['email']} "
        f"| password={pw_str} | 2fa={totp_str} | phones={phones_str} "
        f"| 第{lg['attempt_no']}次 | {lg['status']} | {lg['result_message'] or '-'} | 截图={lg['screenshot_path'] or '-'}"
    )


if __name__ == "__main__":
    # ==========================================================================
    # 密钥与留痕管理工具（支持命令行参数，也支持直接修改下方 ACTION 运行本文件）
    #   python google_login/key_store.py --recent 20        -> 查看最近 20 条核验全量明细
    #   python google_login/key_store.py --key GV-XXXX      -> 按密钥查询含账号/密码/2FA/手机号/时间线
    #   python google_login/key_store.py --email user@gm... -> 按账号反查密钥/密码/2FA/手机号/历史记录
    #
    # 无命令行快捷参数时沿用下方 ACTION 配置：
    #   "status"        -> 查看当前密钥台账与最近核验留痕
    #   "generate"      -> 批量生成 GENERATE_COUNT 个新密钥并导出到 logs/ 文本文件
    #   "inspect"       -> 查看 TARGET_KEY 的完整核验事件时间线与截图路径
    #   "inspect_email" -> 查看 TARGET_EMAIL 的全部提交凭据与核验历史
    #   "grant"         -> 给 TARGET_KEY 额外补加 GRANT_ATTEMPTS 次机会
    #   "revoke"        -> 作废 TARGET_KEY
    # ==========================================================================
    ACTION = "status"
    GENERATE_COUNT = 10
    DEFAULT_MAX_ATTEMPTS = 3
    KEY_NOTE = "常规卡密"
    TARGET_KEY = ""
    TARGET_EMAIL = ""
    GRANT_ATTEMPTS = 1

    parser = argparse.ArgumentParser(description="Google 核验密钥台账与本地凭据复盘工具")
    parser.add_argument("--key", type=str, default="", help="按访问密钥查询详细留痕")
    parser.add_argument("--email", type=str, default="", help="按 Google 账号邮箱反查提交凭据与历史记录")
    parser.add_argument("--recent", type=int, default=0, help="查看最近 N 条核验明细（含密码/2FA/手机号）")
    parser.add_argument("--db", type=Path, default=DEFAULT_KEY_DB_PATH, help="指定台账 SQLite 数据库路径")
    cli_args = parser.parse_args()

    store = KeyStore(db_path=cli_args.db)
    if cli_args.key:
        info = store.inspect_key(cli_args.key)
        if not info:
            print(f"未找到密钥: {cli_args.key}")
        else:
            print(json.dumps(info, ensure_ascii=False, indent=2))
    elif cli_args.email:
        rows = store.inspect_email(cli_args.email)
        if not rows:
            print(f"未找到账号记录: {cli_args.email}")
        else:
            print(json.dumps(rows, ensure_ascii=False, indent=2))
    elif cli_args.recent > 0:
        logs = store.list_recent_logs(limit=cli_args.recent)
        print(f"=== 最近核验明细（{len(logs)} 条） ===")
        for lg in logs:
            print(_format_log_detail(lg))
    elif ACTION == "generate":
        keys = store.create_keys(count=GENERATE_COUNT, max_attempts=DEFAULT_MAX_ATTEMPTS, note=KEY_NOTE)
        out_txt = DEFAULT_LOG_DIR / f"generated_keys_{datetime.now(tz=TZ_CN).strftime('%Y%m%d_%H%M%S')}.txt"
        out_txt.write_text("\n".join(keys) + "\n", encoding="utf-8")
        print(f"已生成 {len(keys)} 个密钥（每码最多 {DEFAULT_MAX_ATTEMPTS} 次、仅限绑定 1 个账号、成功 1 次即结单）:")
        for k in keys:
            print(" ", k)
        print(f"已保存至: {out_txt}")
    elif ACTION == "inspect":
        info = store.inspect_key(TARGET_KEY)
        print(json.dumps(info, ensure_ascii=False, indent=2) if info else f"未找到密钥: {TARGET_KEY}")
    elif ACTION == "inspect_email":
        rows = store.inspect_email(TARGET_EMAIL)
        print(json.dumps(rows, ensure_ascii=False, indent=2) if rows else f"未找到账号记录: {TARGET_EMAIL}")
    elif ACTION == "grant":
        info = store.grant_attempts(TARGET_KEY, add_attempts=GRANT_ATTEMPTS, note="售后补次")
        print(json.dumps(info, ensure_ascii=False, indent=2) if info else f"未找到密钥: {TARGET_KEY}")
    elif ACTION == "revoke":
        print("已作废" if store.revoke_key(TARGET_KEY) else f"未找到密钥: {TARGET_KEY}")
    else:
        keys = store.list_keys(limit=30)
        logs = store.list_recent_logs(limit=15)
        print(f"=== 密钥台账（最近 {len(keys)} 条，可用数 {store.count_usable_keys()}） ===")
        for k in keys:
            print(
                f"  {k['access_key']} | 状态={k['status']} | 次数={k['used_attempts']}/{k['max_attempts']} "
                f"| 绑定账号={k['bound_email'] or '-'} | 最近结果={k['last_error'] or '-'}"
            )
        print(f"\n=== 最近留痕记录（{len(logs)} 条） ===")
        for lg in logs:
            print(_format_log_detail(lg))
