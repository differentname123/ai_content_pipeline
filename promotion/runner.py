# -*- coding: utf-8 -*-
"""
独立推广工作台调度入口 (`promotion/runner.py`)
==============================================
无需命令行参数：直接修改下方【运行配置区】后点击运行本文件，即可按所选任务启动。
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

from common.common_utils import DEFAULT_SESSION_ROOT
from common.daemon import run_daemon_loop
from platforms.harvesters.runtime_guards import create_xhs_observer_guard
from platforms.xhs_actions import XhsClient
from promotion.config import (
    BATCH_SCREEN_SIZE,
    COLLECT_CARDS_PER_KEYWORD,
    COLLECT_DETAIL_LIMIT,
    COLLECT_HEADLESS,
    COLLECT_INTERVAL_SEC,
    CONSECUTIVE_FOLDED_LIMIT,
    DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
    DISPATCH_HEADLESS,
    DISPATCH_INTERVAL_SEC,
    DISPATCH_LIMIT,
    GENERATE_INTERVAL_SEC,
    INCREMENTAL_COMMENT_MIN_DELTA,
    OBSERVER_USER_DATA_DIR,
    PATROL_HEADLESS,
    PATROL_INTERVAL_SEC,
    PATROL_WINDOW_HOURS,
    PLATFORM,
    POSTER_ACCOUNTS,
)
from promotion.store import PromoStore
from promotion.workers import (
    _get_logger,
    _norm_dir,
    collect_posts,
    dispatch_replies,
    generate_followup_replies,
    generate_post_replies,
    generate_replies,
    patrol_comments,
)

ALL_PROMO_TASKS: Tuple[str, ...] = ("collect", "patrol", "generate", "dispatch")
VALID_TASK_NAMES: Tuple[str, ...] = ("collect", "patrol", "generate", "generate_posts", "generate_followups", "dispatch")

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行本文件即可，无需任何命令行参数
# ==============================================================================

# 运行模式：
# - "daemon"        : 启动独立并行守护线程，按各自周期持续自动循环运行（默认）
# - "once"          : 只单次跑完下面 RUN_TASKS 勾选的任务后退出（跑完顺带打印中文总览）
# - "status"        : 只看中文运行总览（只读不运行任务）
# - "check_account" : 检查账号登录态与风控状态
# - "login"         : 打开有头浏览器扫码登录/查看账号信息/过验证码（登录后不会自动关窗，需手动关闭浏览器）
RUN_MODE = "daemon"

# 当前要启动的任务列表（全闭环：搜帖、巡逻、生成、发评）：
# 可选: "collect" (搜帖), "patrol" (巡逻), "generate" (生成全部分支),
#       "generate_posts" (仅分支A), "generate_followups" (仅分支B), "dispatch" (发评)
RUN_TASKS: List[str] = ["collect", "patrol", "generate", "dispatch"]

# 额外开关：
DRY_RUN = False             # 仅当包含 "dispatch" 时生效：True=预演不真实点击发送
FORCE_HEADLESS = False      # 是否强制全部采用无头隐身浏览器
LOGIN_OR_CHECK_TARGET = ""  # "login" / "check_account" 的目标账号（留空=默认观察号，可填 "xhs_post_1" 等）

# ==============================================================================


def _normalize_tasks(tasks: Optional[Sequence[str]]) -> List[str]:
    if not tasks:
        return list(ALL_PROMO_TASKS)
    out: List[str] = []
    for t in tasks:
        name = str(t or "").strip().lower()
        if not name:
            continue
        if name not in VALID_TASK_NAMES:
            raise ValueError(f"未知推广任务 `{name}`，可选: {', '.join(VALID_TASK_NAMES)}")
        if name not in out:
            out.append(name)
    return out or list(ALL_PROMO_TASKS)


_TASK_META: Dict[str, Tuple[str, str]] = {
    "collect": ("🔎", "搜帖"),
    "patrol": ("👀", "巡逻"),
    "generate": ("✍️", "生成"),
    "generate_posts": ("✍️", "生成A"),
    "generate_followups": ("✍️", "生成B"),
    "dispatch": ("📤", "发评"),
}


def _build_ops_snapshot(store: PromoStore, source: str) -> Dict[str, int]:
    src = str(source or "").strip().lower()
    raw_q: Dict[str, Any] = {"source": src} if src else {}
    raw_total = int(store.raw_posts.count_documents(raw_q))
    raw_full = int(store.raw_posts.count_documents({**raw_q, "metadata.platform_extra.detail_fetched": {"$ne": False}}))
    pending_gen = len(store.find_posts_for_branch_a(source=src))

    ready = sent = failed = visible = folded = 0
    post_q: Dict[str, Any] = {"source": src} if src else {}
    for doc in store.posts.find(post_q, {"_id": 0, "actions.status": 1, "actions.visibility": 1}):
        for act in doc.get("actions") or []:
            st = act.get("status") or "ready"
            if st == "ready":
                ready += 1
            elif st == "sent":
                sent += 1
                vis = act.get("visibility") or "unchecked"
                if vis == "visible":
                    visible += 1
                elif vis == "folded":
                    folded += 1
            elif st == "failed":
                failed += 1
    return {
        "raw_total": raw_total,
        "raw_full": raw_full,
        "pending_gen": pending_gen,
        "ready": ready,
        "sent": sent,
        "failed": failed,
        "visible": visible,
        "folded": folded,
    }


def _format_snapshot_brief(snap: Dict[str, int]) -> str:
    return (
        f"大盘: 帖{snap.get('raw_total', 0)}(详{snap.get('raw_full', 0)}) "
        f"待生成{snap.get('pending_gen', 0)} 待发{snap.get('ready', 0)} "
        f"已发{snap.get('sent', 0)}(可见{snap.get('visible', 0)}/折叠{snap.get('folded', 0)})"
    )


def _is_active_task_round(task_name: str, task_res: Dict[str, Any]) -> bool:
    if not isinstance(task_res, dict):
        return False
    if task_name == "collect":
        return True
    if task_name in ("generate", "generate_posts", "generate_followups"):
        pb = task_res.get("post_branch") or (task_res if task_name == "generate_posts" else {})
        fb = task_res.get("followup_branch") or (task_res if task_name == "generate_followups" else {})
        return bool(int(pb.get("posts_scanned") or 0) or int(fb.get("followups_scanned") or 0) or int(task_res.get("llm_errors") or 0))
    if task_name == "dispatch":
        return bool(int(task_res.get("attempted") or 0) or not task_res.get("ok", True))
    if task_name == "patrol":
        return bool(int(task_res.get("checked") or 0) or task_res.get("errors"))
    return False


def _format_task_summary(
    task_name: str,
    task_res: Dict[str, Any],
    *,
    elapsed_s: float,
    round_idx: Optional[int] = None,
    next_wait_min: Optional[float] = None,
    snapshot: Optional[Dict[str, int]] = None,
) -> str:
    icon, label = _TASK_META.get(task_name, ("📌", task_name))
    head = f"{icon} [{label}{f' #{round_idx}' if round_idx else ''} | {elapsed_s:.1f}s]"

    if task_name == "collect":
        cs = task_res.get("card_screen") or {}
        if task_res.get("ok"):
            if cs:
                body = (
                    f"✅ 扫卡{cs.get('cards_total', 0)}(新{cs.get('cards_new', 0)})"
                    f"→预筛(荐{cs.get('kept', 0)}/待{cs.get('uncertain', 0)}/汰{cs.get('rejected', 0)})"
                    f"→详抓{task_res.get('total_posts', 0)}/{cs.get('selected_for_detail', 0)}"
                )
            else:
                body = f"✅ 详抓{task_res.get('total_posts', 0)}篇"
        else:
            body = f"⚠️ 异常: {task_res.get('message') or '受限或失败'}"
    elif task_name in ("generate", "generate_posts", "generate_followups"):
        pb = task_res.get("post_branch") or (task_res if task_name == "generate_posts" else {})
        fb = task_res.get("followup_branch") or (task_res if task_name == "generate_followups" else {})
        scanned = int(pb.get("posts_scanned") or 0)
        fw_scanned = int(fb.get("followups_scanned") or 0)
        ready_new = int(task_res.get("actions_ready") or 0)
        errs = int(task_res.get("llm_errors") or 0)
        if scanned == 0 and fw_scanned == 0 and errs == 0:
            body = "无待处理帖/追问"
        else:
            flag = "⚠️" if errs else "✅"
            err_tag = f" (异常{errs})" if errs else ""
            body = f"{flag} 扫帖{scanned}(过{pb.get('screen_passed', 0)}/汰{pb.get('screen_rejected', 0)}) 追问{fw_scanned}→新待发{ready_new}条{err_tag}"
    elif task_name == "dispatch":
        acc_map = task_res.get("account_statuses") or {}
        acc_parts = []
        for aid, st in acc_map.items():
            mark = "✅" if st.get("allowed") else "⏸"
            if st.get("allowed"):
                acc_parts.append(f"{aid}{mark}(24h={st.get('posts_24h', 0)},折={st.get('recent_folded_streak', 0)})")
            else:
                acc_parts.append(f"{aid}{mark}({st.get('state', 'paused')})")
        acc_str = " ".join(acc_parts) or "无账号"
        att = int(task_res.get("attempted") or 0)
        sent = int(task_res.get("sent") or 0)
        fail = int(task_res.get("failed") or 0)
        if att == 0 and not task_res.get("ok", True):
            body = f"⚠️ {task_res.get('message') or '不可用'} | 账号: {acc_str}"
        elif att == 0:
            body = f"待发=0 | 账号: {acc_str}"
        else:
            flag = "⚠️" if fail else "✅"
            body = f"{flag} 尝试{att}→成功{sent}/失败{fail} | 账号: {acc_str}"
    elif task_name == "patrol":
        chk = int(task_res.get("checked") or 0)
        vis = int(task_res.get("visible") or 0)
        fld = int(task_res.get("folded") or 0)
        inc = int(task_res.get("inconclusive") or 0)
        sync = int(task_res.get("synced_raw_posts") or 0)
        if chk == 0 and not task_res.get("errors"):
            body = "待查评论=0"
        else:
            flag = "⚠️" if (fld or inc) else "✅"
            body = f"{flag} 查{chk}→可见{vis}/折叠{fld}/未决{inc} | 回写原帖{sync}"
    else:
        body = "完成"

    parts = [head, body]
    if snapshot is not None:
        parts.append(_format_snapshot_brief(snapshot))
    if next_wait_min is not None:
        parts.append(f"下轮~{next_wait_min:g}m")
    return " | ".join(parts)


def run_once(
    store: PromoStore,
    *,
    tasks: Optional[Sequence[str]] = None,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    dry_run: bool = False,
    collect_limit: int = COLLECT_CARDS_PER_KEYWORD,
    collect_detail_limit: int = COLLECT_DETAIL_LIMIT,
    patrol_window_hours: int = PATROL_WINDOW_HOURS,
    batch_size: int = BATCH_SCREEN_SIZE,
    incremental_min_delta: int = INCREMENTAL_COMMENT_MIN_DELTA,
    dispatch_limit: int = DISPATCH_LIMIT,
    dispatch_daily_limit: int = DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
    collect_headless: bool = COLLECT_HEADLESS,
    patrol_headless: bool = PATROL_HEADLESS,
    dispatch_headless: bool = DISPATCH_HEADLESS,
    now_ts: Optional[int] = None,
    emit_summary: bool = True,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    card_screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """按选定模块列表单次执行各独立任务。"""
    eff_tasks = _normalize_tasks(tasks)
    plat = str(platform or PLATFORM).strip().lower()
    logger = _get_logger()
    result: Dict[str, Any] = {"ok": True, "tasks": eff_tasks, "platform": plat, "dry_run": bool(dry_run)}

    for task_name in eff_tasks:
        t0 = time.monotonic()
        if task_name == "collect":
            result["collect"] = collect_posts(
                store,
                platform=plat,
                limit=collect_limit,
                detail_limit=collect_detail_limit,
                incremental_min_delta=incremental_min_delta,
                headless=collect_headless,
                observer_user_data_dir=observer_user_data_dir,
                harvest_fn=harvest_fn,
                card_screen_llm_fn=card_screen_llm_fn,
            )
        elif task_name == "patrol":
            result["patrol"] = patrol_comments(
                store,
                platform=plat,
                observer_user_data_dir=observer_user_data_dir,
                poster_accounts=poster_accounts,
                window_hours=patrol_window_hours,
                headless=patrol_headless,
                now_ts=now_ts,
                xhs_client=xhs_client,
            )
        elif task_name == "generate":
            result["generate"] = generate_replies(
                store,
                platform=plat,
                batch_size=batch_size,
                incremental_min_delta=incremental_min_delta,
                now_ts=now_ts,
                screen_llm_fn=screen_llm_fn,
                reply_llm_fn=reply_llm_fn,
                followup_llm_fn=followup_llm_fn,
            )
        elif task_name == "generate_posts":
            result["generate_posts"] = generate_post_replies(
                store,
                platform=plat,
                batch_size=batch_size,
                incremental_min_delta=incremental_min_delta,
                now_ts=now_ts,
                screen_llm_fn=screen_llm_fn,
                reply_llm_fn=reply_llm_fn,
            )
        elif task_name == "generate_followups":
            result["generate_followups"] = generate_followup_replies(
                store,
                platform=plat,
                now_ts=now_ts,
                followup_llm_fn=followup_llm_fn or reply_llm_fn,
            )
        elif task_name == "dispatch":
            result["dispatch"] = dispatch_replies(
                store,
                platform=plat,
                poster_accounts=poster_accounts,
                limit=dispatch_limit,
                daily_limit=dispatch_daily_limit,
                consecutive_folded_limit=consecutive_folded_limit,
                dry_run=dry_run,
                headless=dispatch_headless,
                now_ts=now_ts,
                xhs_client=xhs_client,
            )
        if emit_summary:
            logger.info(_format_task_summary(task_name, result[task_name], elapsed_s=time.monotonic() - t0))

    return result


def run_parallel_workers(
    *,
    tasks: Optional[Sequence[str]] = None,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    dispatch_daily_limit: int = DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
    dry_run: bool = False,
    collect_headless: bool = COLLECT_HEADLESS,
    patrol_headless: bool = PATROL_HEADLESS,
    dispatch_headless: bool = DISPATCH_HEADLESS,
    intervals: Optional[Dict[str, int]] = None,
    max_rounds_per_task: int = 0,
    stop_event: Optional[threading.Event] = None,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    screen_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    reply_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    followup_llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, int]:
    """为各选定任务启动独立并行守护线程，各自按周期独立运行。"""
    eff_tasks = _normalize_tasks(tasks)
    plat = str(platform or PLATFORM).strip().lower()
    eff_stop = stop_event or threading.Event()
    logger = _get_logger()

    default_intervals = {
        "collect": COLLECT_INTERVAL_SEC,
        "patrol": PATROL_INTERVAL_SEC,
        "generate": GENERATE_INTERVAL_SEC,
        "generate_posts": GENERATE_INTERVAL_SEC,
        "generate_followups": GENERATE_INTERVAL_SEC,
        "dispatch": DISPATCH_INTERVAL_SEC,
    }
    if intervals:
        for k, v in intervals.items():
            if k in default_intervals:
                default_intervals[k] = max(1, int(v))

    rounds_done: Dict[str, int] = {t: 0 for t in eff_tasks}
    try:
        with PromoStore() as init_store:
            init_snap = _build_ops_snapshot(init_store, plat)
        snap_str = _format_snapshot_brief(init_snap)
    except Exception:
        snap_str = "大盘: 读取中"
    sched_str = " / ".join(
        f"{_TASK_META.get(t, ('', t))[1]}{round(default_intervals[t] / 60.0, 1):g}m" for t in eff_tasks
    )
    logger.info(f"🚀 [推广守护] 启动 | 平台={plat} | 周期: {sched_str} | {snap_str}")

    def _make_worker(task_name: str):
        def _step(round_idx: int) -> Dict[str, Any]:
            t0 = time.monotonic()
            with PromoStore() as store:
                out = run_once(
                    store,
                    tasks=(task_name,),
                    platform=plat,
                    poster_accounts=poster_accounts,
                    observer_user_data_dir=observer_user_data_dir,
                    consecutive_folded_limit=consecutive_folded_limit,
                    dispatch_daily_limit=dispatch_daily_limit,
                    dry_run=dry_run,
                    collect_headless=collect_headless,
                    patrol_headless=patrol_headless,
                    dispatch_headless=dispatch_headless,
                    now_ts=int(time.time()),
                    emit_summary=False,
                    harvest_fn=harvest_fn,
                    screen_llm_fn=screen_llm_fn,
                    reply_llm_fn=reply_llm_fn,
                    followup_llm_fn=followup_llm_fn,
                    xhs_client=xhs_client,
                )
                task_res = out.get(task_name) or {}
                snap = _build_ops_snapshot(store, plat) if _is_active_task_round(task_name, task_res) else None
            wait_min = (
                round(default_intervals[task_name] / 60.0, 1)
                if (max_rounds_per_task == 0 or round_idx < max_rounds_per_task)
                else None
            )
            logger.info(
                _format_task_summary(
                    task_name,
                    task_res,
                    elapsed_s=time.monotonic() - t0,
                    round_idx=round_idx,
                    next_wait_min=wait_min,
                    snapshot=snap,
                )
            )
            return out

        def _thread_target() -> None:
            rounds_done[task_name] = run_daemon_loop(
                _step,
                interval_seconds=default_intervals[task_name],
                jitter_ratio=0.1,
                name=f"promo_{task_name}",
                logger_obj=logger,
                max_rounds=max_rounds_per_task,
                stop_event=eff_stop,
            )

        return _thread_target

    threads = [threading.Thread(target=_make_worker(t), name=f"promo_{t}", daemon=True) for t in eff_tasks]
    for th in threads:
        th.start()

    try:
        while any(th.is_alive() for th in threads):
            for th in threads:
                th.join(timeout=0.5)
    except KeyboardInterrupt:
        eff_stop.set()
        for th in threads:
            th.join(timeout=5.0)

    return rounds_done


def format_status_report(report: Dict[str, Any]) -> str:
    items = report.get("items") or {}
    posts = report.get("posts") or {}
    act_st = report.get("actions_by_status") or {}
    vis = report.get("sent_visibility") or {}
    accounts = report.get("accounts") or []
    followups = report.get("pending_followups") or []

    card_part = ""
    if posts.get("card_rejected") or posts.get("card_kept_pending"):
        card_part = f" | 卡面过滤={posts.get('card_rejected', 0)} / 待详抓精写={posts.get('card_kept_pending', 0)}"

    lines: List[str] = [
        f"=== 推广工作台总览 ({report.get('source', 'all')}) @ {report.get('checked_at', '')} ===",
        f"1. 选品库 (promo_items): 共 {items.get('total', 0)} 个标的，启用中 {items.get('enabled', 0)} 个",
        (
            f"2. 推广帖子台账 (promo_posts): 已建档 {posts.get('total', 0)} 篇"
            f"（初筛过={posts.get('screen_passed', 0)} / 初筛未过={posts.get('screen_rejected', 0)}"
            f"{card_part} | 命中可推={posts.get('matched', 0)} / 跳过={posts.get('skipped', 0)}）"
        ),
        (
            "3. 评论队列: "
            f"待发送={act_st.get('ready', 0)} | "
            f"已领用锁定={act_st.get('claimed', 0)} | "
            f"已发送={act_st.get('sent', 0)} | "
            f"已失败停发={act_st.get('failed', 0)}"
        ),
        (
            "4. 观察号全量巡逻结果: "
            f"待查={vis.get('unchecked', 0)} | "
            f"公开可见={vis.get('visible', 0)} | "
            f"已折叠={vis.get('folded', 0)} | "
            f"暂未决={vis.get('inconclusive', 0)}"
        ),
        f"5. 待分支 B 独立判断的追问回复: {report.get('pending_followups_count', 0)} 条",
    ]
    for fw in followups[:5]:
        lines.append(f"   - [{fw.get('post_title') or fw.get('post_key')}] {fw.get('author_name') or '网友'}: {fw.get('content')}")

    lines.append("6. 发评账号状态:")
    if not accounts:
        lines.append("   - （尚未配置启用账号）")
    for acc in accounts:
        flag = "✅可用" if acc.get("allowed") else "⏸跳过"
        lines.append(
            f"   - {acc.get('account_id')} [{acc.get('state')}] {flag} | "
            f"24h已发={acc.get('posts_24h', 0)} 连续折叠={acc.get('recent_folded_streak', 0)} | "
            f"{acc.get('reason', '')}"
        )
    return "\n".join(lines)


def _resolve_account_dir(arg_val: str) -> str:
    raw = str(arg_val or "").strip()
    if not raw:
        return OBSERVER_USER_DATA_DIR
    for acc in POSTER_ACCOUNTS:
        if acc.get("account_id") == raw:
            return str(acc.get("user_data_dir") or "")
    p = Path(raw)
    if p.is_absolute() or os.sep in raw or "/" in raw:
        return raw
    return str(DEFAULT_SESSION_ROOT / raw)


def _clear_stale_observer_cooldown(
    platform: str,
    observer_user_data_dir: str,
    logger_obj: Any,
    *,
    state_filename: str = "xhs_burner_health_state.json",
) -> bool:
    """人工重启推广工作台时，跳过上次进程遗留的小红书观察号冷却（当前进程内再次遇风控仍自动冷却 6h）。"""
    if str(platform or "").strip().lower() != "xiaohongshu":
        return False
    guard = create_xhs_observer_guard(
        session_dir=observer_user_data_dir,
        state_filename=state_filename,
    )
    in_cd, left_sec, reason = guard.check_cooldown("xhs_pull")
    if not in_cd:
        return False
    guard.mark_healthy("xhs_pull")
    logger_obj.info(
        f"[推广工作台] 检测到上次运行遗留的观察号冷却状态（剩余约 {left_sec // 60 + 1} 分钟 | 原因: {reason}），"
        "本次重启已自动跳过并重置；运行期间若再次触发风控仍会自动冷却 6 小时保护。"
    )
    return True


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="独立推广工作台调度入口（直接修改顶部配置区即可运行）")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="查看推广总览")
    mode.add_argument("--once", action="store_true", help="单次运行选定任务")
    mode.add_argument("--daemon", action="store_true", help="并行启动各独立守护线程各自按周期运行")
    mode.add_argument("--login", nargs="?", const="", metavar="ACCOUNT_OR_DIR", help="打开浏览器扫码登录")
    mode.add_argument("--check-account", nargs="?", const="", metavar="ACCOUNT_OR_DIR", help="检查账号登录态（默认观察号）")

    parser.add_argument("--tasks", default=",".join(RUN_TASKS), help="任务列表（默认读取顶部 RUN_TASKS）")
    parser.add_argument("--platform", default=PLATFORM, help="指定平台（默认 xiaohongshu）")
    parser.add_argument("--dry-run", action="store_true", help="发评仅预演不真实点击发送")
    parser.add_argument("--headless", action="store_true", help="发评与检查也采用无头模式")
    parser.add_argument("--json", action="store_true", help="输出原始 JSON")
    args = parser.parse_args(argv)

    if args.login is not None:
        eff_mode = "login"
        eff_target = args.login or LOGIN_OR_CHECK_TARGET
    elif args.check_account is not None:
        eff_mode = "check_account"
        eff_target = args.check_account or LOGIN_OR_CHECK_TARGET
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
        eff_mode = str(RUN_MODE or "once").strip().lower()
        eff_target = LOGIN_OR_CHECK_TARGET

    eff_headless = bool(args.headless or FORCE_HEADLESS)
    eff_dry_run = bool(args.dry_run or DRY_RUN)
    selected_tasks = [t.strip() for t in str(args.tasks or "").split(",") if t.strip()]
    logger = _get_logger()
    if eff_mode not in ("status", "daemon"):
        logger.info(
            f"[推广工作台] 已启动 | 模式: {eff_mode} | 任务: {selected_tasks} | 平台: {args.platform}"
            + (" | 预演" if eff_dry_run else "")
        )

    if eff_mode == "login":
        target_dir = _resolve_account_dir(eff_target)
        res = XhsClient().open_for_login(
            target_dir,
            timeout_sec=0.0,
            wait_until_closed=True,
        )
        if (
            res.get("ok")
            and res.get("online")
            and str(args.platform or "").strip().lower() == "xiaohongshu"
            and _norm_dir(target_dir) == _norm_dir(OBSERVER_USER_DATA_DIR)
        ):
            create_xhs_observer_guard(OBSERVER_USER_DATA_DIR).mark_healthy("xhs_pull")
            logger.info("[推广工作台] 观察号扫码登录/过验证完成，已解除冷却保护。")
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if eff_mode == "check_account":
        res = XhsClient().check_account_status(_resolve_account_dir(eff_target), headless=eff_headless)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("online") else 1

    if eff_mode in ("daemon", "once") and ("collect" in selected_tasks or "patrol" in selected_tasks):
        _clear_stale_observer_cooldown(args.platform, OBSERVER_USER_DATA_DIR, logger)

    if eff_mode == "daemon":
        run_parallel_workers(
            tasks=selected_tasks,
            platform=args.platform,
            dry_run=eff_dry_run,
            collect_headless=True if eff_headless else COLLECT_HEADLESS,
            patrol_headless=True if eff_headless else PATROL_HEADLESS,
            dispatch_headless=True if eff_headless else DISPATCH_HEADLESS,
        )
        return 0

    with PromoStore() as store:
        if eff_mode == "once":
            res = run_once(
                store,
                tasks=selected_tasks,
                platform=args.platform,
                dry_run=eff_dry_run,
                dispatch_headless=True if eff_headless else DISPATCH_HEADLESS,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            report = store.build_status_report(
                POSTER_ACCOUNTS,
                source=args.platform,
                daily_limit=DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
            )
            print("\n" + format_status_report(report))
            return 0 if res.get("ok") else 1

        if eff_mode == "status":
            report = store.build_status_report(
                POSTER_ACCOUNTS,
                source=args.platform,
                daily_limit=DISPATCH_DAILY_LIMIT_PER_ACCOUNT,
            )
            print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else format_status_report(report))
            return 0

        raise ValueError(f"未知 RUN_MODE={eff_mode!r}")


if __name__ == "__main__":
    raise SystemExit(main())
