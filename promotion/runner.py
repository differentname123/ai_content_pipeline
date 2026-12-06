# -*- coding: utf-8 -*-
"""
独立推广工作台调度入口 (`promotion/runner.py`)
==============================================
单线程扁平串行调度器：所有账号完全对等（无角色区分），每个启用账号各自自动调度
「搜看评 (browse_comment) / 通知追问 (reply_followup) / 抽检他号 (verify_others)」3 个独立微流程。
"""
import argparse
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

try:
    from patchright.sync_api import sync_playwright  # type: ignore[import-not-found]
except ImportError:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        sync_playwright = None  # type: ignore[assignment]

from common.common_utils import DEFAULT_SESSION_ROOT, setup_logger
from common.daemon import interruptible_sleep
from platforms.xhs_actions import XhsBrowserSession, XhsClient
from promotion.config import (
    ACCOUNTS,
    BROWSE_COMMENT_INTERVAL_SEC,
    CONSECUTIVE_FOLDED_LIMIT,
    DAEMON_POLL_INTERVAL_SEC,
    DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    FOLLOWUP_INTERVAL_SEC,
    HEADLESS,
    MAX_CONSECUTIVE_BROWSER_CRASHES,
    PLATFORM,
    VERIFY_INTERVAL_SEC,
    VERIFY_MAX_PER_ROUND,
    VERIFY_MIN_AGE_SEC,
)
from promotion.flows import (
    run_browse_comment_flow,
    run_followup_flow,
    run_verify_others_flow,
)
from promotion.store import PromoStore, now_bj_iso

ALL_TASKS: Tuple[str, ...] = ("browse_comment", "reply_followup", "verify_others")

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行本文件即可，无需任何命令行参数
# ==============================================================================

# 运行模式：
# - "daemon"        : 启动扁平单线程串行守护（所有账号 × 3 个独立任务独立计时、错峰执行）
# - "once"          : 依次执行 1 轮当前选定任务后退出
# - "spot_check"    : 立即执行 1 次他号防折叠抽检（对满冷却或全部未首查评论抽检 1 次）
# - "status"        : 只读查看中文运行总览
# - "check_account" : 检查账号在线与风控状态
# - "login"         : 打开有头浏览器扫码登录/过验证（手动关窗后自动保存并解除该号风控冷却）
RUN_MODE = "login"

DRY_RUN = False          # True=预演模式（走完搜索/看帖/决策与输入框校验，不真实点击发送）
FORCE_HEADLESS = False   # True=强制使用无头模式（覆盖 config.HEADLESS）
TARGET_ACCOUNT = "xhs_post_2"  # login / check_account 的目标 account_id（留空默认第一个启用账号）

# ==============================================================================

_TASK_INTERVALS: Dict[str, int] = {
    "browse_comment": BROWSE_COMMENT_INTERVAL_SEC,
    "reply_followup": FOLLOWUP_INTERVAL_SEC,
    "verify_others": VERIFY_INTERVAL_SEC,
}

_TASK_LABELS: Dict[str, Tuple[str, str]] = {
    "browse_comment": ("🔎", "搜看评"),
    "reply_followup": ("💬", "通知追问"),
    "verify_others": ("👀", "抽检他号"),
}


def _get_logger():
    return setup_logger(app_name="promotion")


def _enabled_accounts(accounts: Sequence[Dict[str, Any]], platform: str) -> List[Dict[str, Any]]:
    plat = str(platform or PLATFORM).strip().lower()
    return [
        dict(acc)
        for acc in accounts
        if str(acc.get("platform") or plat).strip().lower() == plat and bool(acc.get("enabled", True))
    ]


def _tasks_for_account(acc: Dict[str, Any], requested: Sequence[str] = ALL_TASKS) -> List[str]:
    valid = [t for t in requested if t in ALL_TASKS]
    if bool(acc.get("can_comment", True)):
        return valid
    return ["verify_others"] if "verify_others" in valid else []


def _resolve_account_headless(acc: Dict[str, Any], global_headless: bool) -> bool:
    """全局强制无头时全部无头，否则尊重单个账号自己的 headless 配置。"""
    return True if bool(global_headless) else bool(acc.get("headless", False))


def _resolve_account_entry(arg_val: str, accounts: Sequence[Dict[str, Any]] = tuple(ACCOUNTS)) -> Tuple[str, str]:
    raw = str(arg_val or "").strip()
    if not raw:
        enabled = [a for a in accounts if bool(a.get("enabled", True))]
        picked = enabled[0] if enabled else (accounts[0] if accounts else None)
        if picked:
            return str(picked.get("account_id") or ""), str(picked.get("user_data_dir") or "")
        return "xhs_post_1", str(DEFAULT_SESSION_ROOT / "xhs_post_1")

    for acc in accounts:
        if acc.get("account_id") == raw:
            return raw, str(acc.get("user_data_dir") or "")
    p = Path(raw)
    if p.is_absolute() or os.sep in raw or "/" in raw:
        return p.name, raw
    return raw, str(DEFAULT_SESSION_ROOT / raw)


def _format_job_summary(task_name: str, aid: str, res: Dict[str, Any], elapsed_s: float) -> str:
    icon, label = _TASK_LABELS.get(task_name, ("📌", task_name))
    head = f"{icon} [{label}|{aid} | {elapsed_s:.1f}s]"
    if res.get("skipped"):
        return f"{head} ⏭ 跳过: {res.get('message') or res.get('skip_reason')}"
    if task_name == "browse_comment":
        if not res.get("ok"):
            return f"{head} ⚠️ {res.get('message') or res.get('error_code')}"
        return (
            f"{head} ✅ 词「{res.get('keyword', '')}」扫{res.get('cards_found', 0)}"
            f"→候{res.get('candidates', 0)}→选{res.get('selected', 0)}→看{res.get('opened', 0)}"
            f"→发{res.get('sent', 0)}/败{res.get('failed', 0)}"
        )
    if task_name == "reply_followup":
        if not res.get("ok"):
            return f"{head} ⚠️ {res.get('message') or res.get('error_code')}"
        return f"{head} ✅ 通知{res.get('notifications', 0)}→新追问{res.get('checked', 0)}→回{res.get('sent', 0)}/败{res.get('failed', 0)}"
    if task_name == "verify_others":
        flag = "✅" if res.get("ok") else "⚠️"
        return (
            f"{head} {flag} 抽检{res.get('checked', 0)}→"
            f"可见{res.get('visible', 0)}/折叠{res.get('folded', 0)}/未决{res.get('inconclusive', 0)}"
        )
    return head


def format_status_report(report: Dict[str, Any]) -> str:
    items = report.get("items") or {}
    posts = report.get("posts") or {}
    act_st = report.get("actions_by_status") or {}
    vis = report.get("sent_visibility") or {}
    accounts = report.get("accounts") or []

    lines: List[str] = [
        f"=== 推广工作台总览 ({report.get('source', 'all')}) @ {report.get('checked_at', '')} ===",
        f"1. 选品库 (promo_items): 共 {items.get('total', 0)} 个标的，启用中 {items.get('enabled', 0)} 个",
        (
            f"2. 推广台账 (promo_posts): 已建档 {posts.get('total', 0)} 篇"
            f"（已推={posts.get('matched', 0)} / 跳过={posts.get('skipped', 0)}"
            f" / 卡面汰={posts.get('card_rejected', 0)}）"
        ),
        (
            "3. 评论动作统计: "
            f"已发送={act_st.get('sent', 0)} | "
            f"已失败={act_st.get('failed', 0)}"
        ),
        (
            "4. 他号一次性抽检结果: "
            f"待抽检={vis.get('unchecked', 0)} | "
            f"公开可见={vis.get('visible', 0)} | "
            f"已折叠={vis.get('folded', 0)} | "
            f"暂未决={vis.get('inconclusive', 0)}"
        ),
        "5. 对等账号状态:",
    ]
    if not accounts:
        lines.append("   - （尚未配置启用账号）")
    for acc in accounts:
        if acc.get("state") == "verify_only" and acc.get("allowed"):
            flag = "👀仅抽检"
        else:
            flag = "✅可用" if acc.get("allowed") else "⏸暂停"
        lines.append(
            f"   - {acc.get('account_id')} [{acc.get('state')}] {flag} | "
            f"24h已发={acc.get('posts_24h', 0)} 连续折叠={acc.get('recent_folded_streak', 0)} | "
            f"{acc.get('reason', '')}"
        )
    return "\n".join(lines)


def _execute_single_job(
    *,
    task_name: str,
    account: Dict[str, Any],
    session: Any,
    store: PromoStore,
    keyword: str,
    dry_run: bool,
    daily_limit: int,
    consecutive_folded_limit: int,
    verify_min_age_sec: int,
    verify_limit: int,
    card_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    if task_name == "browse_comment":
        return run_browse_comment_flow(
            session,
            store,
            account,
            keyword=keyword,
            dry_run=dry_run,
            daily_limit=daily_limit,
            consecutive_folded_limit=consecutive_folded_limit,
            card_llm_fn=card_llm_fn,
            reply_llm_fn=reply_llm_fn,
            now_ts=now_ts,
        )
    if task_name == "reply_followup":
        return run_followup_flow(
            session,
            store,
            account,
            dry_run=dry_run,
            daily_limit=daily_limit,
            consecutive_folded_limit=consecutive_folded_limit,
            followup_llm_fn=followup_llm_fn or reply_llm_fn,
            now_ts=now_ts,
        )
    if task_name == "verify_others":
        return run_verify_others_flow(
            session,
            store,
            account,
            min_age_sec=verify_min_age_sec,
            limit=verify_limit,
            now_ts=now_ts,
        )
    raise ValueError(f"未知微流程任务: {task_name}")


def run_once(
    store: PromoStore,
    *,
    tasks: Sequence[str] = ALL_TASKS,
    platform: str = PLATFORM,
    accounts: Sequence[Dict[str, Any]] = tuple(ACCOUNTS),
    dry_run: bool = False,
    headless: bool = HEADLESS,
    daily_limit: int = DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    verify_min_age_sec: int = VERIFY_MIN_AGE_SEC,
    verify_limit: int = VERIFY_MAX_PER_ROUND,
    session_factory: Optional[Callable[..., Any]] = None,
    card_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    """对全部启用账号按顺序执行一轮选定独立任务，结束后关闭会话。"""
    logger = _get_logger()
    plat = str(platform or PLATFORM).strip().lower()
    enabled = _enabled_accounts(accounts, plat)
    if not enabled:
        return {"ok": False, "message": f"平台 `{plat}` 没有启用账号", "results": []}

    eff_tasks = [t for t in tasks if t in ALL_TASKS] or list(ALL_TASKS)
    active_kws = store.get_active_keywords()
    now = int(now_ts if now_ts is not None else time.time())

    pw_cm = sync_playwright() if (session_factory is None and sync_playwright is not None) else None
    pw_obj = pw_cm.__enter__() if pw_cm is not None else None
    sessions: Dict[str, Any] = {}
    results: List[Dict[str, Any]] = []

    try:
        for acc_idx, acc in enumerate(enabled):
            aid = acc["account_id"]
            acc_headless = _resolve_account_headless(acc, headless)
            kw = active_kws[acc_idx % len(active_kws)] if active_kws else ""
            for task_name in _tasks_for_account(acc, eff_tasks):
                if aid not in sessions:
                    sessions[aid] = (
                        session_factory(acc, headless=acc_headless, playwright=pw_obj)
                        if session_factory is not None
                        else XhsBrowserSession(acc["user_data_dir"], headless=acc_headless, playwright=pw_obj)
                    )
                t0 = time.monotonic()
                res = _execute_single_job(
                    task_name=task_name,
                    account=acc,
                    session=sessions[aid],
                    store=store,
                    keyword=kw,
                    dry_run=dry_run,
                    daily_limit=daily_limit,
                    consecutive_folded_limit=consecutive_folded_limit,
                    verify_min_age_sec=verify_min_age_sec,
                    verify_limit=verify_limit,
                    card_llm_fn=card_llm_fn,
                    reply_llm_fn=reply_llm_fn,
                    followup_llm_fn=followup_llm_fn,
                    now_ts=now,
                )
                results.append(res)
                logger.info(_format_job_summary(task_name, aid, res, time.monotonic() - t0))
        return {"ok": True, "platform": plat, "dry_run": dry_run, "results": results}
    finally:
        for sess in sessions.values():
            try:
                sess.close()
            except Exception:
                pass
        if pw_cm is not None:
            try:
                pw_cm.__exit__(None, None, None)
            except Exception:
                pass


def run_serial_daemon(
    *,
    platform: str = PLATFORM,
    accounts: Sequence[Dict[str, Any]] = tuple(ACCOUNTS),
    dry_run: bool = False,
    headless: bool = HEADLESS,
    max_consecutive_crashes: int = MAX_CONSECUTIVE_BROWSER_CRASHES,
    intervals: Optional[Dict[str, int]] = None,
    daily_limit: int = DAILY_COMMENT_LIMIT_PER_ACCOUNT,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    verify_min_age_sec: int = VERIFY_MIN_AGE_SEC,
    verify_limit: int = VERIFY_MAX_PER_ROUND,
    poll_sleep_sec: float = float(DAEMON_POLL_INTERVAL_SEC),
    max_ticks: int = 0,
    stop_event: Optional[threading.Event] = None,
    store: Optional[PromoStore] = None,
    session_factory: Optional[Callable[..., Any]] = None,
    card_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    clock_fn: Callable[[], float] = time.time,
) -> Dict[str, Any]:
    """
    单线程极简扁平串行守护调度：
    - N 个对等账号 × 3 个独立微流程展开为平铺任务列表；
    - 每次轮询按顺序挑第 1 个到期且可执行的任务运行，跳过项直接顺延到下一项；
    - 固定间隔重排，浏览器异常崩溃时自动按需重连（连续多次失败后暂停该号防死循环）。
    """
    logger = _get_logger()
    plat = str(platform or PLATFORM).strip().lower()
    enabled = _enabled_accounts(accounts, plat)
    if not enabled:
        logger.warning(f"🚀 [推广守护] 平台 `{plat}` 没有启用账号，退出")
        return {"ok": False, "executed": 0}

    eff_intervals = dict(_TASK_INTERVALS)
    if intervals:
        eff_intervals.update({k: int(v) for k, v in intervals.items()})
    eff_stop = stop_event or threading.Event()
    own_store = store is None
    eff_store = store or PromoStore()

    jobs: List[Dict[str, Any]] = []
    kw_cursor: Dict[str, int] = {}
    crash_counts: Dict[str, int] = {}
    browser_paused: Dict[str, bool] = {}

    for acc_idx, acc in enumerate(enabled):
        aid = acc["account_id"]
        kw_cursor[aid] = acc_idx
        crash_counts[aid] = 0
        browser_paused[aid] = False
        for task_name in _tasks_for_account(acc):
            jobs.append(
                {
                    "account": acc,
                    "account_id": aid,
                    "task_name": task_name,
                    "next_run_at": 0.0,
                }
            )

    pw_cm = sync_playwright() if (session_factory is None and sync_playwright is not None) else None
    pw_obj = pw_cm.__enter__() if pw_cm is not None else None
    sessions: Dict[str, Any] = {}
    executed_count = 0
    ticks = 0
    idle_logged = False

    acc_modes = [
        f"{a['account_id']}({'无头' if _resolve_account_headless(a, headless) else '有界面'})"
        for a in enabled
    ]
    run_tag = "演练模式(不真发)" if dry_run else "正式运行"
    logger.info(
        f"🚀 [推广守护] 启动极简串行调度 | {run_tag} "
        f"| 账号={len(enabled)}个 ({', '.join(acc_modes)}) "
        f"| 任务数={len(jobs)} | 巡检={int(poll_sleep_sec)}秒 | 单号日限={daily_limit}条"
    )

    try:
        while not eff_stop.is_set():
            if max_ticks > 0 and ticks >= max_ticks:
                break
            ticks += 1
            now = float(clock_fn())
            ran_any = False

            for job in jobs:
                if now < job["next_run_at"]:
                    continue
                aid = job["account_id"]
                acc = job["account"]
                task_name = job["task_name"]
                interval = max(1, int(eff_intervals[task_name]))

                if browser_paused.get(aid):
                    job["next_run_at"] = now + interval
                    continue

                if aid not in sessions:
                    acc_headless = _resolve_account_headless(acc, headless)
                    sessions[aid] = (
                        session_factory(acc, headless=acc_headless, playwright=pw_obj)
                        if session_factory is not None
                        else XhsBrowserSession(acc["user_data_dir"], headless=acc_headless, playwright=pw_obj)
                    )

                kw = ""
                if task_name == "browse_comment":
                    active_kws = eff_store.get_active_keywords()
                    if active_kws:
                        kw = active_kws[kw_cursor[aid] % len(active_kws)]

                t0 = time.monotonic()
                try:
                    res = _execute_single_job(
                        task_name=task_name,
                        account=acc,
                        session=sessions[aid],
                        store=eff_store,
                        keyword=kw,
                        dry_run=dry_run,
                        daily_limit=daily_limit,
                        consecutive_folded_limit=consecutive_folded_limit,
                        verify_min_age_sec=verify_min_age_sec,
                        verify_limit=verify_limit,
                        card_llm_fn=card_llm_fn,
                        reply_llm_fn=reply_llm_fn,
                        followup_llm_fn=followup_llm_fn,
                        now_ts=int(now),
                    )
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    crash_counts[aid] += 1
                    if crash_counts[aid] >= max(1, int(max_consecutive_crashes)):
                        browser_paused[aid] = True
                        logger.error(f"🛑 [{aid}] 连续异常 {crash_counts[aid]} 次，已暂停该账号调度: {exc}")
                    else:
                        logger.exception(f"❌ [串行调度] 任务 ({aid}, {task_name}) 异常（第 {crash_counts[aid]} 次）: {exc}")
                    job["next_run_at"] = float(clock_fn()) + interval
                    idle_logged = False
                    continue

                if res.get("skipped"):
                    icon, label = _TASK_LABELS.get(task_name, ("📌", task_name))
                    logger.info(
                        f"{icon} [{label}|{aid}] ⏭ 跳过未执行：{res.get('message') or res.get('skip_reason')}"
                        f"（约 {max(1, interval // 60)} 分钟后再检）"
                    )
                    job["next_run_at"] = now + interval
                    idle_logged = False
                    continue

                if task_name == "browse_comment" and kw:
                    kw_cursor[aid] += 1
                executed_count += 1
                if res.get("error_code") == "BROWSER_ERROR":
                    crash_counts[aid] += 1
                    if crash_counts[aid] >= max(1, int(max_consecutive_crashes)):
                        browser_paused[aid] = True
                        logger.error(f"🛑 [{aid}] 浏览器连续错误 {crash_counts[aid]} 次，已暂停该账号调度")
                else:
                    crash_counts[aid] = 0

                job["next_run_at"] = float(clock_fn()) + interval
                logger.info(f"{_format_job_summary(task_name, aid, res, time.monotonic() - t0)}（下次执行约 {max(1, interval // 60)} 分钟后）")
                idle_logged = False
                ran_any = True
                break

            if not ran_any:
                if not idle_logged:
                    for sess in sessions.values():
                        if hasattr(sess, "release_idle_memory"):
                            try:
                                sess.release_idle_memory()
                            except Exception:
                                pass
                    active_jobs = [j for j in jobs if not browser_paused.get(j["account_id"])] or jobs
                    next_job = min(active_jobs, key=lambda j: j["next_run_at"])
                    wait_sec = max(0, int(next_job["next_run_at"] - now))
                    wait_min = max(1, (wait_sec + 59) // 60) if wait_sec > 0 else 0
                    next_time = now_bj_iso(int(next_job["next_run_at"]))[11:19] if next_job["next_run_at"] > 1_000_000_000 else ""
                    _ni, next_label = _TASK_LABELS.get(next_job["task_name"], ("📌", next_job["task_name"]))
                    time_part = f" @ {next_time}" if next_time else ""
                    logger.info(
                        f"💤 [串行调度] 本轮到期任务已全部处理完毕，进入空闲等待（每 {int(poll_sleep_sec)} 秒巡检一次；"
                        f"最近下次任务：{next_label}|{next_job['account_id']} 约 {wait_min} 分钟后{time_part}）"
                    )
                    idle_logged = True
                if not interruptible_sleep(poll_sleep_sec, stop_event=eff_stop, step=1.0):
                    break

        return {"ok": True, "executed": executed_count}
    except KeyboardInterrupt:
        logger.info("🛑 [推广守护] 收到中断信号，正在优雅关闭全部常驻浏览器...")
        return {"ok": True, "executed": executed_count}
    finally:
        for sess in sessions.values():
            try:
                sess.close()
            except Exception:
                pass
        if pw_cm is not None:
            try:
                pw_cm.__exit__(None, None, None)
            except Exception:
                pass
        if own_store:
            eff_store.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="独立推广工作台调度入口（直接修改顶部配置区即可运行）")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="查看推广总览")
    mode.add_argument("--once", action="store_true", help="单次执行选定任务")
    mode.add_argument("--spot-check", action="store_true", help="立即执行一次他号防折叠抽检")
    mode.add_argument("--daemon", action="store_true", help="启动扁平单线程串行常驻守护")
    mode.add_argument("--login", nargs="?", const="", metavar="ACCOUNT_OR_DIR", help="打开有头浏览器扫码登录")
    mode.add_argument("--check-account", nargs="?", const="", metavar="ACCOUNT_OR_DIR", help="检查账号登录态与风控")

    parser.add_argument("--platform", default=PLATFORM, help="指定平台（默认 xiaohongshu）")
    parser.add_argument("--dry-run", action="store_true", help="发评仅预演不真实点击发送")
    parser.add_argument("--headless", action="store_true", help="强制采用无头模式")
    parser.add_argument("--json", action="store_true", help="输出原始 JSON")
    args = parser.parse_args(argv)

    if args.login is not None:
        eff_mode = "login"
        eff_target = args.login or TARGET_ACCOUNT
    elif args.check_account is not None:
        eff_mode = "check_account"
        eff_target = args.check_account or TARGET_ACCOUNT
    elif args.spot_check:
        eff_mode = "spot_check"
        eff_target = ""
    elif args.daemon:
        eff_mode = "daemon"
        eff_target = ""
    elif args.once:
        eff_mode = "once"
        eff_target = ""
    elif args.status:
        eff_mode = "status"
        eff_target = ""
    else:
        eff_mode = str(RUN_MODE or "daemon").strip().lower()
        eff_target = TARGET_ACCOUNT

    eff_headless = bool(args.headless or FORCE_HEADLESS or HEADLESS)
    eff_dry_run = bool(args.dry_run or DRY_RUN)
    logger = _get_logger()

    if eff_mode == "login":
        aid, target_dir = _resolve_account_entry(eff_target)
        res = XhsClient().open_for_login(target_dir, timeout_sec=0.0, wait_until_closed=True)
        if res.get("ok") and res.get("online"):
            with PromoStore() as store:
                store.clear_account_cooldown(aid)
            logger.info(f"[推广工作台] 账号 `{aid}` 扫码/验证完成，已解除持久化冷却。")
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if eff_mode == "check_account":
        _aid, target_dir = _resolve_account_entry(eff_target)
        res = XhsClient().check_account_status(target_dir, headless=eff_headless)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("online") else 1

    if eff_mode == "daemon":
        run_serial_daemon(
            platform=args.platform,
            dry_run=eff_dry_run,
            headless=eff_headless,
        )
        return 0

    with PromoStore() as store:
        if eff_mode == "once":
            res = run_once(
                store,
                platform=args.platform,
                dry_run=eff_dry_run,
                headless=eff_headless,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            report = store.build_status_report(
                ACCOUNTS,
                source=args.platform,
                daily_limit=DAILY_COMMENT_LIMIT_PER_ACCOUNT,
            )
            print("\n" + format_status_report(report))
            return 0 if res.get("ok") else 1

        if eff_mode == "spot_check":
            res = run_once(
                store,
                tasks=("verify_others",),
                platform=args.platform,
                dry_run=eff_dry_run,
                headless=eff_headless,
                verify_min_age_sec=0,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        if eff_mode == "status":
            report = store.build_status_report(
                ACCOUNTS,
                source=args.platform,
                daily_limit=DAILY_COMMENT_LIMIT_PER_ACCOUNT,
            )
            print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else format_status_report(report))
            return 0

        raise ValueError(f"未知 RUN_MODE={eff_mode!r}")


if __name__ == "__main__":
    raise SystemExit(main())
