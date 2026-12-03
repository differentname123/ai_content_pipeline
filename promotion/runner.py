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
from platforms.harvesters.runtime_guards import BurnerHealthGuard
from platforms.xhs_actions import XhsClient
from promotion.config import (
    BATCH_SCREEN_SIZE,
    COLLECT_CARDS_PER_KEYWORD,
    COLLECT_DETAIL_LIMIT,
    COLLECT_HEADLESS,
    COLLECT_INTERVAL_SEC,
    CONSECUTIVE_FOLDED_LIMIT,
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

# 当前要启动的任务列表（已去掉 "dispatch" 发评任务，只跑搜帖、巡逻、生成三个任务）：
# 可选: "collect" (搜帖), "patrol" (巡逻), "generate" (生成全部分支),
#       "generate_posts" (仅分支A), "generate_followups" (仅分支B), "dispatch" (发评)
RUN_TASKS: List[str] = ["collect", "patrol", "generate"]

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
    collect_headless: bool = COLLECT_HEADLESS,
    patrol_headless: bool = PATROL_HEADLESS,
    dispatch_headless: bool = DISPATCH_HEADLESS,
    now_ts: Optional[int] = None,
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
    task_labels = {
        "collect": "搜帖 (collect)",
        "patrol": "观察号巡逻 (patrol)",
        "generate": "离线生成全分支 (generate)",
        "generate_posts": "离线生成分支A (generate_posts)",
        "generate_followups": "离线生成分支B (generate_followups)",
        "dispatch": "发评队列消耗 (dispatch)",
    }

    for step_idx, task_name in enumerate(eff_tasks, start=1):
        label = task_labels.get(task_name, task_name)
        logger.info(f"[推广调度] [{step_idx}/{len(eff_tasks)}] >>> 开始执行: {label}")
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
                consecutive_folded_limit=consecutive_folded_limit,
                dry_run=dry_run,
                headless=dispatch_headless,
                now_ts=now_ts,
                xhs_client=xhs_client,
            )
        logger.info(f"[推广调度] [{step_idx}/{len(eff_tasks)}] <<< 执行结束: {label} | 耗时: {round(time.monotonic() - t0, 1)}s")

    return result


def run_parallel_workers(
    *,
    tasks: Optional[Sequence[str]] = None,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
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
    logger.info(
        "[推广守护] 启动并行线程 | "
        + " | ".join(f"{t}(周期={default_intervals[t]}s)" for t in eff_tasks)
    )

    def _make_worker(task_name: str):
        def _step(round_idx: int) -> Dict[str, Any]:
            with PromoStore() as store:
                out = run_once(
                    store,
                    tasks=(task_name,),
                    platform=plat,
                    poster_accounts=poster_accounts,
                    observer_user_data_dir=observer_user_data_dir,
                    consecutive_folded_limit=consecutive_folded_limit,
                    dry_run=dry_run,
                    collect_headless=collect_headless,
                    patrol_headless=patrol_headless,
                    dispatch_headless=dispatch_headless,
                    now_ts=int(time.time()),
                    harvest_fn=harvest_fn,
                    screen_llm_fn=screen_llm_fn,
                    reply_llm_fn=reply_llm_fn,
                    followup_llm_fn=followup_llm_fn,
                    xhs_client=xhs_client,
                )
            logger.info(f"[parallel:{task_name} round={round_idx}] {json.dumps(out, ensure_ascii=False)}")
            if max_rounds_per_task == 0 or round_idx < max_rounds_per_task:
                wait_min = round(default_intervals[task_name] / 60.0, 1)
                logger.info(
                    f"[推广守护:{task_name}] 第 {round_idx} 轮已完成 | 休眠约 {wait_min} 分钟（±10% 抖动）后自动开始下一轮..."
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
    guard = BurnerHealthGuard(
        platform="xiaohongshu",
        state_filename=state_filename,
        session_dir=observer_user_data_dir,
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
    if not (eff_mode == "status" and args.json):
        logger.info(
            f"[推广工作台] 已启动 | 模式: {eff_mode} | 任务: {selected_tasks} | 平台: {args.platform} "
            f"| 无头覆盖: {eff_headless} | 预演: {eff_dry_run}"
        )

    if eff_mode == "login":
        res = XhsClient().open_for_login(
            _resolve_account_dir(eff_target),
            timeout_sec=0.0,
            wait_until_closed=True,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if eff_mode == "check_account":
        res = XhsClient().check_account_status(_resolve_account_dir(eff_target), headless=eff_headless)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("online") else 1

    if eff_mode in ("daemon", "once") and "collect" in selected_tasks:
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
            report = store.build_status_report(POSTER_ACCOUNTS, source=args.platform)
            print("\n" + format_status_report(report))
            return 0 if res.get("ok") else 1

        if eff_mode == "status":
            report = store.build_status_report(POSTER_ACCOUNTS, source=args.platform)
            print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else format_status_report(report))
            return 0

        raise ValueError(f"未知 RUN_MODE={eff_mode!r}")


if __name__ == "__main__":
    raise SystemExit(main())
