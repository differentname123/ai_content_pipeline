# -*- coding: utf-8 -*-
"""
Google 账号验证模块本地运营统计与运行概览脚本 (`google_login/ops_stats.py`)。

特点：
- 只读查询本地审计库 (`logs/google_verify_audit.db`)、审计日志 (`logs/google_login_audit.log`) 与失败截图目录
- 直接运行即可输出面向运营人员的清晰中文统计报表（库存、成功率、耗时、卡点漏斗、失败原因排行、趋势与安全拦截）
- 自动剔除单元测试产生的 `ip=testclient` 审计记录，保证统计口径贴近真实线上运行态
"""
import argparse
from collections import Counter
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
import statistics
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import DEFAULT_LOG_DIR
from google_login.key_store import DEFAULT_KEY_DB_PATH, TZ_CN
from google_login.login import SCREENSHOT_DIR

DEFAULT_AUDIT_LOG_PATH = DEFAULT_LOG_DIR / "google_login_audit.log"

_FAILURE_RULES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("账号密码错误", ("密码错误", "wrong_password", "wrong password")),
    ("账号自身停用/封禁", ("停用", "封禁", "disabled", "suspended")),
    ("超过 5 分钟总时限", ("总时限", "超过 5 分钟", "task_timeout")),
    ("用户主动取消/页面断开", ("取消", "页面已关闭", "失联")),
    ("人机验证未完成/失败", ("人机", "captcha", "安全确认")),
    ("手机号/短信或身份验证受阻", ("手机号", "手机", "身份验证", "短信", "验证码", "sms", "phone")),
    ("2FA 两步验证失败/缺失", ("2fa", "两步验证", "totp")),
    ("服务重启中断(已自愈退次)", ("重启中断",)),
    ("超时未完成", ("超时", "timeout")),
    ("账号风控或无法登录", ("无法验证", "风控", "受阻", "不支持")),
)

_ACTIVE_STATES = frozenset({"queued", "running", "need_captcha", "need_phone", "need_sms_code"})
_KEY_STATUS_LABELS: Tuple[Tuple[str, str], ...] = (
    ("unused", "未使用"),
    ("in_progress", "验证中"),
    ("retryable", "可重试"),
    ("succeeded", "已成功"),
    ("exhausted", "已耗尽"),
    ("revoked", "已作废"),
)


def _parse_iso(raw: str) -> Optional[datetime]:
    val = str(raw or "").strip()
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(val)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=TZ_CN)
    except ValueError:
        return None


def _classify_failure_reason(msg: str) -> str:
    text = str(msg or "").strip()
    low = text.lower()
    if not text:
        return "未记录具体原因"
    for label, keywords in _FAILURE_RULES:
        if any(kw in low or kw in text for kw in keywords):
            return label
    return "其他失败/异常"


def _format_duration(seconds: Optional[float]) -> str:
    if seconds is None:
        return "-"
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    return f"{sec // 60}m{sec % 60:02d}s"


def _safe_rate(numerator: int, denominator: int) -> Optional[float]:
    if denominator <= 0:
        return None
    return round((numerator / denominator) * 100.0, 1)


def _open_readonly_db(db_path: Path) -> Optional[sqlite3.Connection]:
    if not db_path.is_file():
        return None
    conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def _load_events(raw_json: str) -> List[Dict[str, str]]:
    try:
        parsed = json.loads(raw_json or "[]")
        return [item for item in parsed if isinstance(item, dict)] if isinstance(parsed, list) else []
    except Exception:
        return []


_TEST_AUDIT_KEY_MARKERS = (
    "key=GV-TEST-",
    "key=GV-BAN-",
    "key=GV-CRASH-",
    "key=GV-REV-",
    "key=GV-WEB-",
    "key=GV-WS-",
    "key=GV-SEC-",
    "key=GV-TO-",
    "key=K-",
)
_TEST_AUDIT_IP_MARKERS = ("ip=testclient", "ip=127.0.0.1", "ip=127.0.0.2", "ip=-")


def _is_test_audit_line(line: str) -> bool:
    stripped = line.rstrip()
    if any(marker in stripped for marker in _TEST_AUDIT_IP_MARKERS):
        return True
    if stripped.endswith("ip=") or "| ip= |" in stripped:
        return True
    if any(kmarker in stripped for kmarker in _TEST_AUDIT_KEY_MARKERS):
        return True
    return False


def _scan_audit_log_security(audit_log_path: Path, today_prefix: str) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "log_exists": audit_log_path.is_file(),
        "total_invalid_key_hits": 0,
        "today_invalid_key_hits": 0,
        "total_cross_account_hits": 0,
        "today_cross_account_hits": 0,
        "total_crash_recoveries": 0,
        "top_invalid_ips": [],
    }
    if not audit_log_path.is_file():
        return result

    lines = audit_log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    test_crash_seconds = {
        line[:19]
        for line in lines
        if ("key=GV-CRASH-" in line or "key=GV-TEST-" in line or "ip=testclient" in line) and len(line) >= 19
    }

    ip_counter: Counter[str] = Counter()
    for line in lines:
        if _is_test_audit_line(line):
            continue
        is_today = line.startswith(today_prefix)
        if "[Audit/自愈]" in line:
            if line[:19] in test_crash_seconds:
                continue
            result["total_crash_recoveries"] += 1
            continue
        if "[Audit/拒绝]" not in line:
            continue
        if "无效密钥尝试" in line:
            result["total_invalid_key_hits"] += 1
            if is_today:
                result["today_invalid_key_hits"] += 1
            for part in line.split("|"):
                s = part.strip()
                if s.startswith("ip="):
                    ip_val = s[3:].strip()
                    if ip_val and ip_val != "-":
                        ip_counter[ip_val] += 1
                    break
        elif "跨账号使用密钥" in line:
            result["total_cross_account_hits"] += 1
            if is_today:
                result["today_cross_account_hits"] += 1

    result["top_invalid_ips"] = [
        {"ip": ip, "hits": cnt} for ip, cnt in ip_counter.most_common(5)
    ]
    return result


def _inspect_storage(db_path: Path, screenshot_dir: Path, audit_log_path: Path) -> Dict[str, Any]:
    shot_count = 0
    shot_bytes = 0
    if screenshot_dir.is_dir():
        for item in screenshot_dir.iterdir():
            if item.is_file():
                shot_count += 1
                shot_bytes += item.stat().st_size
    return {
        "db_path": str(db_path),
        "db_kb": round(db_path.stat().st_size / 1024.0, 1) if db_path.is_file() else 0.0,
        "audit_log_kb": round(audit_log_path.stat().st_size / 1024.0, 1) if audit_log_path.is_file() else 0.0,
        "screenshot_dir": str(screenshot_dir),
        "screenshot_count": shot_count,
        "screenshot_mb": round(shot_bytes / (1024.0 * 1024.0), 2),
    }


def _summarize_task_rows(rows: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    counts = {"total": len(rows), "success": 0, "failed": 0, "cancelled": 0, "active": 0}
    emails = set()
    ips = set()
    for row in rows:
        st = str(row.get("status") or "")
        if st == "success":
            counts["success"] += 1
        elif st == "cancelled":
            counts["cancelled"] += 1
        elif st in _ACTIVE_STATES:
            counts["active"] += 1
        else:
            counts["failed"] += 1
        email = str(row.get("email") or "").strip().lower()
        if email:
            emails.add(email)
        ip = str(row.get("client_ip") or "").strip()
        if ip:
            ips.add(ip)

    settled_ex_cancel = counts["success"] + counts["failed"]
    settled_all = settled_ex_cancel + counts["cancelled"]
    return {
        **counts,
        "distinct_emails": len(emails),
        "distinct_ips": len(ips),
        "success_rate_pct": _safe_rate(counts["success"], settled_ex_cancel),
        "success_rate_all_settled_pct": _safe_rate(counts["success"], settled_all),
    }


def collect_ops_stats(
    db_path: Path = DEFAULT_KEY_DB_PATH,
    *,
    audit_log_path: Path = DEFAULT_AUDIT_LOG_PATH,
    screenshot_dir: Path = SCREENSHOT_DIR,
    days: int = 7,
    recent_limit: int = 10,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """收集密钥台账、核验成功率、耗时、卡点漏斗、失败归类与安全日志统计。"""
    current_now = (now or datetime.now(tz=TZ_CN)).astimezone(TZ_CN)
    today_date = current_now.date()
    today_prefix = today_date.isoformat()
    lookback_days = max(1, int(days))
    cutoff_date = today_date - timedelta(days=lookback_days - 1)
    top_n = max(1, int(recent_limit))

    key_rows: List[Dict[str, Any]] = []
    log_rows: List[Dict[str, Any]] = []
    conn = _open_readonly_db(Path(db_path))
    db_exists = conn is not None
    if conn is not None:
        try:
            key_rows = [dict(r) for r in conn.execute("SELECT * FROM access_keys ORDER BY updated_at DESC").fetchall()]
            log_rows = [dict(r) for r in conn.execute("SELECT * FROM verify_logs ORDER BY created_at DESC").fetchall()]
        finally:
            conn.close()

    # 1. 密钥库存概览
    key_status_counts: Dict[str, int] = {k: 0 for k, _ in _KEY_STATUS_LABELS}
    usable_keys = 0
    total_used_attempts = 0
    total_max_attempts = 0
    in_progress_keys: List[Dict[str, Any]] = []
    for k in key_rows:
        st = str(k.get("status") or "unused")
        key_status_counts[st] = key_status_counts.get(st, 0) + 1
        used = int(k.get("used_attempts") or 0)
        max_att = int(k.get("max_attempts") or 0)
        total_used_attempts += used
        total_max_attempts += max_att
        if st in ("unused", "retryable") and used < max_att:
            usable_keys += 1
        if st == "in_progress" or str(k.get("active_task_id") or "").strip():
            in_progress_keys.append(
                {
                    "access_key": k.get("access_key", ""),
                    "bound_email": k.get("bound_email", ""),
                    "active_task_id": k.get("active_task_id", ""),
                    "updated_at": k.get("updated_at", ""),
                }
            )

    # 2. 按时间切分任务日志 + 解析事件与耗时
    today_rows: List[Dict[str, Any]] = []
    window_rows: List[Dict[str, Any]] = []
    by_day: Dict[str, List[Dict[str, Any]]] = {}

    all_durations: List[float] = []
    ok_durations: List[float] = []
    fail_durations: List[float] = []

    funnel = {
        "settled_total": 0,
        "direct_success": 0,
        "reached_captcha": 0,
        "captcha_success": 0,
        "reached_phone": 0,
        "phone_success": 0,
        "reached_sms": 0,
        "sms_success": 0,
    }
    failure_cat_counts: Counter[str] = Counter()
    failure_cat_sample: Dict[str, str] = {}
    recent_failures: List[Dict[str, Any]] = []

    for row in log_rows:
        c_dt = _parse_iso(str(row.get("created_at") or ""))
        f_dt = _parse_iso(str(row.get("finished_at") or ""))
        day_str = c_dt.astimezone(TZ_CN).date().isoformat() if c_dt else str(row.get("created_at") or "")[:10]
        if day_str == today_prefix:
            today_rows.append(row)
        if c_dt and c_dt.astimezone(TZ_CN).date() >= cutoff_date:
            window_rows.append(row)
            by_day.setdefault(day_str, []).append(row)

        dur_sec: Optional[float] = None
        if c_dt and f_dt:
            dur_sec = max(0.0, (f_dt - c_dt).total_seconds())
            all_durations.append(dur_sec)
            if row.get("status") == "success":
                ok_durations.append(dur_sec)
            elif row.get("status") in ("failed", "cancelled"):
                fail_durations.append(dur_sec)

        st = str(row.get("status") or "")
        events = _load_events(str(row.get("events_json") or "[]"))
        states_seen = {str(ev.get("state") or "") for ev in events}

        if st in ("success", "failed", "cancelled"):
            funnel["settled_total"] += 1
            hit_interactive = bool(states_seen & {"need_captcha", "need_phone", "need_sms_code"})
            if st == "success" and not hit_interactive:
                funnel["direct_success"] += 1
            if "need_captcha" in states_seen:
                funnel["reached_captcha"] += 1
                if st == "success":
                    funnel["captcha_success"] += 1
            if "need_phone" in states_seen:
                funnel["reached_phone"] += 1
                if st == "success":
                    funnel["phone_success"] += 1
            if "need_sms_code" in states_seen:
                funnel["reached_sms"] += 1
                if st == "success":
                    funnel["sms_success"] += 1

        if st in ("failed", "cancelled"):
            msg = str(row.get("result_message") or "")
            cat = "用户主动取消/页面断开" if st == "cancelled" else _classify_failure_reason(msg)
            failure_cat_counts[cat] += 1
            if cat not in failure_cat_sample and msg:
                failure_cat_sample[cat] = msg
            if len(recent_failures) < top_n:
                shot = str(row.get("screenshot_path") or "")
                recent_failures.append(
                    {
                        "created_at": str(row.get("created_at") or ""),
                        "task_id": str(row.get("task_id") or ""),
                        "access_key": str(row.get("access_key") or ""),
                        "email": str(row.get("email") or ""),
                        "client_ip": str(row.get("client_ip") or ""),
                        "attempt_no": int(row.get("attempt_no") or 1),
                        "status": st,
                        "duration_sec": round(dur_sec, 1) if dur_sec is not None else None,
                        "result_message": msg,
                        "screenshot_path": shot,
                        "screenshot_exists": bool(shot and Path(shot).is_file()),
                    }
                )

    total_fail_cnt = sum(failure_cat_counts.values())
    failure_reasons = [
        {
            "category": cat,
            "count": cnt,
            "share_pct": _safe_rate(cnt, total_fail_cnt) or 0.0,
            "sample_msg": failure_cat_sample.get(cat, ""),
        }
        for cat, cnt in failure_cat_counts.most_common()
    ]

    daily_list = [
        {"date": d, **_summarize_task_rows(items)}
        for d, items in sorted(by_day.items(), key=lambda x: x[0], reverse=True)
    ]

    duration_stats = {
        "sample_count": len(all_durations),
        "avg_sec": round(statistics.mean(all_durations), 1) if all_durations else None,
        "median_sec": round(statistics.median(all_durations), 1) if all_durations else None,
        "max_sec": round(max(all_durations), 1) if all_durations else None,
        "success_avg_sec": round(statistics.mean(ok_durations), 1) if ok_durations else None,
        "failed_avg_sec": round(statistics.mean(fail_durations), 1) if fail_durations else None,
    }

    return {
        "generated_at": current_now.isoformat(timespec="seconds"),
        "days": lookback_days,
        "db_exists": db_exists,
        "keys": {
            "total": len(key_rows),
            "usable": usable_keys,
            "by_status": key_status_counts,
            "total_used_attempts": total_used_attempts,
            "total_max_attempts": total_max_attempts,
            "in_progress": in_progress_keys,
        },
        "tasks": {
            "all": _summarize_task_rows(log_rows),
            "today": _summarize_task_rows(today_rows),
            "window": _summarize_task_rows(window_rows),
            "duration": duration_stats,
        },
        "funnel": funnel,
        "failure_reasons": failure_reasons,
        "daily": daily_list,
        "recent_failures": recent_failures,
        "security": _scan_audit_log_security(Path(audit_log_path), today_prefix),
        "storage": _inspect_storage(Path(db_path), Path(screenshot_dir), Path(audit_log_path)),
    }


def _fmt_rate_str(rate: Optional[float]) -> str:
    return f"{rate:.1f}%" if rate is not None else "-"


def format_ops_report(report: Dict[str, Any]) -> str:
    lines: List[str] = []
    keys = report["keys"]
    tasks_all = report["tasks"]["all"]
    tasks_today = report["tasks"]["today"]
    tasks_win = report["tasks"]["window"]
    dur = report["tasks"]["duration"]
    funnel = report["funnel"]
    sec = report["security"]
    stg = report["storage"]
    days = int(report.get("days") or 7)

    lines.append("=" * 68)
    lines.append(f"Google 账号验证运营统计总览 | 统计时间: {report['generated_at']}")
    lines.append("=" * 68)
    if not report["db_exists"]:
        lines.append(f"[提示] 尚未检测到审计数据库 ({stg['db_path']})，当前暂无核验记录。")

    # 1. 密钥库存
    lines.append("\n【1. 密钥库存与消耗】")
    status_parts = [f"{label}:{keys['by_status'].get(code, 0)}" for code, label in _KEY_STATUS_LABELS]
    lines.append(
        f"  总发行: {keys['total']} 个 | 当前可用库存: {keys['usable']} 个 | "
        f"已消耗次数: {keys['total_used_attempts']}/{keys['total_max_attempts']}"
    )
    lines.append("  状态分布: " + " | ".join(status_parts))
    if keys["in_progress"]:
        lines.append(f"  当前占用中({len(keys['in_progress'])}): " + ", ".join(
            f"{item['access_key']}({item['bound_email'] or '-'})" for item in keys["in_progress"][:5]
        ))

    # 2. 执行汇总
    lines.append(f"\n【2. 核验任务汇总（累计 / 今日 / 近 {days} 天）】")
    for title, bucket in (("累计全部", tasks_all), ("今日统计", tasks_today), (f"近 {days} 天 ", tasks_win)):
        lines.append(
            f"  {title}: 总任务={bucket['total']} | 成功={bucket['success']} | 失败={bucket['failed']} "
            f"| 取消={bucket['cancelled']} | 进行中={bucket['active']} "
            f"| 成功率(不含取消)={_fmt_rate_str(bucket['success_rate_pct'])} "
            f"| 独立账号={bucket['distinct_emails']} | 独立IP={bucket['distinct_ips']}"
        )

    # 3. 耗时与卡点漏斗
    lines.append("\n【3. 耗时分布与交互卡点漏斗】")
    lines.append(
        f"  单次耗时(样本 {dur['sample_count']}): 平均={_format_duration(dur['avg_sec'])} "
        f"| 中位数={_format_duration(dur['median_sec'])} | 最长={_format_duration(dur['max_sec'])} "
        f"| 成功平均={_format_duration(dur['success_avg_sec'])} | 失败平均={_format_duration(dur['failed_avg_sec'])}"
    )
    settled = funnel["settled_total"]
    if settled > 0:
        lines.append(
            f"  环节透视(已结单 {settled}): 免人工直接通过={funnel['direct_success']} ({_fmt_rate_str(_safe_rate(funnel['direct_success'], settled))})"
        )
        lines.append(
            f"    - 触发人机验证: {funnel['reached_captcha']} 次 ({_fmt_rate_str(_safe_rate(funnel['reached_captcha'], settled))})"
            f" -> 最终通过 {funnel['captcha_success']} ({_fmt_rate_str(_safe_rate(funnel['captcha_success'], funnel['reached_captcha']))})"
        )
        lines.append(
            f"    - 进入输手机号: {funnel['reached_phone']} 次 ({_fmt_rate_str(_safe_rate(funnel['reached_phone'], settled))})"
            f" -> 最终通过 {funnel['phone_success']} ({_fmt_rate_str(_safe_rate(funnel['phone_success'], funnel['reached_phone']))})"
        )
        lines.append(
            f"    - 进入收短信码: {funnel['reached_sms']} 次 ({_fmt_rate_str(_safe_rate(funnel['reached_sms'], settled))})"
            f" -> 最终通过 {funnel['sms_success']} ({_fmt_rate_str(_safe_rate(funnel['sms_success'], funnel['reached_sms']))})"
        )
    else:
        lines.append("  暂无已结单任务，暂无环节漏斗数据。")

    # 4. 失败归类
    lines.append("\n【4. 失败/中断原因归类排行】")
    if report["failure_reasons"]:
        for idx, item in enumerate(report["failure_reasons"], 1):
            sample = f" | 示例: {item['sample_msg'][:36]}" if item["sample_msg"] else ""
            lines.append(f"  {idx}. {item['category']}: {item['count']} 次 ({item['share_pct']:.1f}%){sample}")
    else:
        lines.append("  暂无失败或中断记录。")

    # 5. 每日趋势
    lines.append(f"\n【5. 近 {days} 天每日执行趋势】")
    if report["daily"]:
        for day in report["daily"]:
            lines.append(
                f"  {day['date']} | 总={day['total']} | 成功={day['success']} | 失败={day['failed']} "
                f"| 取消={day['cancelled']} | 成功率={_fmt_rate_str(day['success_rate_pct'])} "
                f"| 账号数={day['distinct_emails']}"
            )
    else:
        lines.append(f"  近 {days} 天暂无任务记录。")

    # 6. 最近失败明细
    lines.append(f"\n【6. 最近失败/中断明细（最多显示 {len(report['recent_failures'])} 条）】")
    if report["recent_failures"]:
        for item in report["recent_failures"]:
            shot_tag = "有截图" if item["screenshot_exists"] else ("记录截图已删" if item["screenshot_path"] else "无截图")
            st_label = "取消" if item["status"] == "cancelled" else "失败"
            lines.append(
                f"  [{item['created_at']}] {st_label} | key={item['access_key']} | {item['email']} | 第{item['attempt_no']}次 "
                f"| 耗时={_format_duration(item['duration_sec'])} | IP={item['client_ip'] or '-'} "
                f"| 原因={item['result_message'] or '-'} | {shot_tag}"
            )
    else:
        lines.append("  暂无失败记录。")

    # 7. 安全拦截与存储
    lines.append("\n【7. 安全拦截记录与本地磁盘占用（已排除 testclient 测试记录）】")
    lines.append(
        f"  审计拒码统计: 今日无效密钥={sec['today_invalid_key_hits']} 次 (累计 {sec['total_invalid_key_hits']}) "
        f"| 今日跨号盗用拦截={sec['today_cross_account_hits']} 次 (累计 {sec['total_cross_account_hits']}) "
        f"| 历史重启自愈={sec['total_crash_recoveries']} 次"
    )
    if sec["top_invalid_ips"]:
        lines.append("  无效密钥高频来源IP: " + ", ".join(f"{x['ip']}({x['hits']}次)" for x in sec["top_invalid_ips"]))
    lines.append(
        f"  本地留痕占用: 台账库={stg['db_kb']} KB | 审计日志={stg['audit_log_kb']} KB "
        f"| 失败截图={stg['screenshot_count']} 张 ({stg['screenshot_mb']} MB)"
    )
    lines.append("=" * 68)
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Google 账号验证本地运营数据统计工具")
    parser.add_argument("--days", type=int, default=7, help="查看最近几天的每日趋势（默认 7 天）")
    parser.add_argument("--recent", type=int, default=10, help="最近失败明细条数（默认 10 条）")
    parser.add_argument("--db", type=Path, default=DEFAULT_KEY_DB_PATH, help="指定审计数据库路径")
    parser.add_argument("--json", action="store_true", help="输出原始 JSON 结果")
    args = parser.parse_args(list(argv) if argv is not None else None)

    report = collect_ops_stats(db_path=args.db, days=args.days, recent_limit=args.recent)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_ops_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
