# -*- coding: utf-8 -*-
"""
独立推广工作台调度入口 (`promotion/runner.py`)
==============================================
直接驱动 4 个并行独立任务 (`collect` / `patrol` / `generate` / `dispatch`) 及扫码登录检查：
  python promotion/runner.py                         # 查看中文运行总览（默认安全只读）
  python promotion/runner.py --daemon                # 启动 4 个独立并行线程各自按周期运行
  python promotion/runner.py --once --dry-run        # 单次全链路试跑（发评仅预演）
  python promotion/runner.py --once --tasks generate # 单次运行指定任务
  python promotion/runner.py --login xhs_post_1      # 打开有头浏览器扫码登录指定账号目录
  python promotion/runner.py --check-account         # 检测观察号登录态与风控态
"""
import argparse
import json
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import DEFAULT_SESSION_ROOT
from common.daemon import run_daemon_loop
from platforms.xhs_actions import XhsClient
from promotion.config import (
    COLLECT_HEADLESS,
    COLLECT_INTERVAL_SEC,
    COLLECT_LIMIT,
    CONSECUTIVE_FOLDED_LIMIT,
    DISPATCH_HEADLESS,
    DISPATCH_INTERVAL_SEC,
    DISPATCH_LIMIT,
    GENERATE_INTERVAL_SEC,
    GENERATE_LIMIT,
    OBSERVER_USER_DATA_DIR,
    PATROL_HEADLESS,
    PATROL_INTERVAL_SEC,
    PATROL_LIMIT,
    PLATFORM,
    POSTER_ACCOUNTS,
)
from promotion.store import PromoStore
from promotion.workers import (
    _get_logger,
    collect_posts,
    dispatch_replies,
    generate_replies,
    patrol_comments,
)

ALL_PROMO_TASKS: Tuple[str, ...] = ("collect", "patrol", "generate", "dispatch")


def _normalize_tasks(tasks: Optional[Sequence[str]]) -> List[str]:
    if not tasks:
        return list(ALL_PROMO_TASKS)
    out: List[str] = []
    for t in tasks:
        name = str(t or "").strip().lower()
        if not name:
            continue
        if name not in ALL_PROMO_TASKS:
            raise ValueError(f"未知推广任务 `{name}`，可选: {', '.join(ALL_PROMO_TASKS)}")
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
    collect_limit: int = COLLECT_LIMIT,
    patrol_limit: int = PATROL_LIMIT,
    generate_limit: int = GENERATE_LIMIT,
    dispatch_limit: int = DISPATCH_LIMIT,
    collect_headless: bool = COLLECT_HEADLESS,
    patrol_headless: bool = PATROL_HEADLESS,
    dispatch_headless: bool = DISPATCH_HEADLESS,
    now_ts: Optional[int] = None,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    xhs_client: Optional[Any] = None,
) -> Dict[str, Any]:
    """按选定模块列表单次执行各独立任务。"""
    eff_tasks = _normalize_tasks(tasks)
    plat = str(platform or PLATFORM).strip().lower()
    result: Dict[str, Any] = {"ok": True, "tasks": eff_tasks, "platform": plat, "dry_run": bool(dry_run)}

    if "collect" in eff_tasks:
        result["collect"] = collect_posts(
            store,
            platform=plat,
            limit=collect_limit,
            headless=collect_headless,
            observer_user_data_dir=observer_user_data_dir,
            harvest_fn=harvest_fn,
        )
    if "patrol" in eff_tasks:
        result["patrol"] = patrol_comments(
            store,
            platform=plat,
            observer_user_data_dir=observer_user_data_dir,
            poster_accounts=poster_accounts,
            limit=patrol_limit,
            headless=patrol_headless,
            now_ts=now_ts,
            xhs_client=xhs_client,
        )
    if "generate" in eff_tasks:
        result["generate"] = generate_replies(
            store,
            platform=plat,
            limit=generate_limit,
            now_ts=now_ts,
            llm_fn=llm_fn,
        )
    if "dispatch" in eff_tasks:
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
    return result


def run_parallel_workers(
    *,
    tasks: Optional[Sequence[str]] = None,
    platform: str = PLATFORM,
    poster_accounts: Sequence[Dict[str, Any]] = tuple(POSTER_ACCOUNTS),
    observer_user_data_dir: str = OBSERVER_USER_DATA_DIR,
    consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
    intervals: Optional[Dict[str, int]] = None,
    max_rounds_per_task: int = 0,
    stop_event: Optional[threading.Event] = None,
    harvest_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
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
        "dispatch": DISPATCH_INTERVAL_SEC,
    }
    if intervals:
        for k, v in intervals.items():
            if k in default_intervals:
                default_intervals[k] = max(1, int(v))

    rounds_done: Dict[str, int] = {t: 0 for t in eff_tasks}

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
                    now_ts=int(time.time()),
                    harvest_fn=harvest_fn,
                    llm_fn=llm_fn,
                    xhs_client=xhs_client,
                )
            logger.info(f"[parallel:{task_name} round={round_idx}] {json.dumps(out, ensure_ascii=False)}")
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
    incoming = report.get("incoming_comments") or []

    lines: List[str] = [
        f"=== 推广工作台总览 ({report.get('source', 'all')}) @ {report.get('checked_at', '')} ===",
        f"1. 选品库 (promo_items): 共 {items.get('total', 0)} 个标的，启用中 {items.get('enabled', 0)} 个",
        f"2. 推广帖子台账 (promo_posts): 已扫描 {posts.get('total', 0)} 篇（命中可推 {posts.get('matched', 0)} / 跳过 {posts.get('skipped', 0)}）",
        f"3. 评论队列: 待发送={act_st.get('ready', 0)} | 发送中={act_st.get('sending', 0)} | 已发送={act_st.get('sent', 0)} | 失败={act_st.get('failed', 0)}",
        f"4. 观察号巡逻结果: 待查={vis.get('unchecked', 0)} | 公开可见={vis.get('visible', 0)} | 已折叠={vis.get('folded', 0)} | 暂未决={vis.get('inconclusive', 0)}",
        f"5. 巡逻新发现待判断回复我方评论的网友: {report.get('incoming_comments_count', 0)} 条",
    ]
    for inc in incoming[:5]:
        lines.append(f"   - [{inc.get('post_title') or inc.get('post_key')}] {inc.get('author_name') or '网友'}: {inc.get('content')}")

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


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="独立推广工作台并行调度入口 (极简 2 表架构)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="查看推广总览（默认）")
    mode.add_argument("--once", action="store_true", help="单次运行选定任务")
    mode.add_argument("--daemon", action="store_true", help="并行启动各独立守护线程各自按周期运行")
    mode.add_argument("--login", metavar="ACCOUNT_OR_DIR", help="打开浏览器扫码登录（可填账号ID或目录名，如 xhs_post_1）")
    mode.add_argument("--check-account", nargs="?", const="", metavar="ACCOUNT_OR_DIR", help="检查账号登录态（默认观察号）")

    parser.add_argument("--tasks", default=",".join(ALL_PROMO_TASKS), help="任务列表: collect,patrol,generate,dispatch")
    parser.add_argument("--platform", default=PLATFORM, help="指定平台（默认 xiaohongshu）")
    parser.add_argument("--dry-run", action="store_true", help="与 --once 联用：发评仅预演不真实点击发送")
    parser.add_argument("--headless", action="store_true", help="发评与检查也采用无头模式")
    parser.add_argument("--json", action="store_true", help="输出原始 JSON")
    args = parser.parse_args(argv)

    if args.login:
        res = XhsClient().open_for_login(_resolve_account_dir(args.login), timeout_sec=180.0)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.check_account is not None:
        res = XhsClient().check_account_status(_resolve_account_dir(args.check_account), headless=bool(args.headless))
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("online") else 1

    selected_tasks = [t.strip() for t in str(args.tasks or "").split(",") if t.strip()]
    if args.daemon:
        run_parallel_workers(tasks=selected_tasks, platform=args.platform)
        return 0

    with PromoStore() as store:
        if args.once:
            res = run_once(
                store,
                tasks=selected_tasks,
                platform=args.platform,
                dry_run=args.dry_run,
                dispatch_headless=True if args.headless else DISPATCH_HEADLESS,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        report = store.build_status_report(POSTER_ACCOUNTS, source=args.platform)
        print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else format_status_report(report))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
