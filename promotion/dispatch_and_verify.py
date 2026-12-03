# -*- coding: utf-8 -*-
"""
模块四：多平台多账号发送 + 第三方独立验存台 (`promotion/dispatch_and_verify.py`)
===============================================================================
高内聚、按账号严格故障域隔离：
1. 每个发评账号独立消费所属平台的 `ready` 评论，使用原子抢占锁防重复发送；
2. 某号遇风控/连续暗吞/掉线时立刻释放抢占锁并仅暂停该号，同平台其余健康账号照常运行；
3. 第三方独立验存器强制校验「观察目录 != 发评号目录」，杜绝自查假象；
4. 直接修改下方配置区后运行 `python promotion/dispatch_and_verify.py`，无需命令行参数。
"""
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import DEFAULT_SESSION_ROOT, resolve_session_dir
from promotion.observer import HealthObserver
from promotion.platform_actions import (
    PromoPlatformAdapter,
    canonical_promo_platform,
    get_promo_platform,
)
from promotion.safety_gate import check_comment_safety
from promotion.schemas import PromoAccountConfig, PromoReply
from promotion.store import PromoStore

# ==============================================================================
# 【运行配置区】直接修改下方 ACTION 等配置后运行 `python promotion/dispatch_and_verify.py`
# ==============================================================================

PLATFORM = "xiaohongshu"

# 可选动作:
# - "status"           : 查看账号健康、配额、待发队列与观测者告警（安全只读默认）
# - "login"            : 弹出 Chrome 扫码登录 LOGIN_ACCOUNT_DIR 并保存登录态
# - "check_account"    : 检查 LOGIN_ACCOUNT_DIR 当前登录与风控态
# - "list_replies"     : 列出处于 REPLY_FILTER_STATUS 的评论草稿
# - "approve"          : 批量审核通过 APPROVE_REPLY_IDS 为 ready
# - "reject"           : 批量作废 APPROVE_REPLY_IDS 为 rejected
# - "dispatch_dry_run" : 预演发送（仅核对登录与输入框，绝不点击发送）
# - "dispatch"         : 正式开启多账号轮流消费发送 ready 评论
# - "verify"           : 运行第三方公开可见性验存
# - "reset_circuit"    : 人工排查后解除 RESET_ACCOUNT_ID 熔断/冷却
ACTION = "status"
HEADLESS = False

# 单号登录 / 巡检目标目录（例如拉取小号或新的发评号目录）
LOGIN_ACCOUNT_DIR = resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull")

# 发评账号池：支持同平台配多个账号独立限额与熔断隔离（默认目录位于 ./browser_sessions/ 下）
POSTER_ACCOUNTS: List[PromoAccountConfig] = [
    PromoAccountConfig(
        account_id="xhs_post_1",
        platform=PLATFORM,
        role="poster",
        user_data_dir=str(DEFAULT_SESSION_ROOT / "xhs_post_1"),
        enabled=True,
        max_per_hour=2,
        max_per_day=8,
        min_interval_sec=480,
    ),
    # 第二个同平台发送号示例（如需启用，取消注释并填入扫码登录好的目录）：
    # PromoAccountConfig(
    #     account_id="xhs_post_2",
    #     platform=PLATFORM,
    #     role="poster",
    #     user_data_dir=str(DEFAULT_SESSION_ROOT / "xhs_post_2"),
    #     enabled=True,
    #     max_per_hour=2,
    #     max_per_day=8,
    #     min_interval_sec=480,
    # ),
]

# 第三方验存视角目录：留空则使用纯内存无痕浏览器；如遇访客登录墙可填独立观察号目录（如 xhs_pull）
VIEWER_USER_DATA_DIR = ""

REPLY_FILTER_STATUS = "pending_review"
APPROVE_REPLY_IDS: List[str] = []
DISPATCH_MAX_POSTS = 2
VERIFY_MIN_AGE_SEC = 60
VERIFY_LIMIT = 10
RESET_ACCOUNT_ID = "xhs_post_1"

# ==============================================================================


def _norm_dir(path_str: str) -> str:
    raw = str(path_str or "").strip()
    if not raw:
        return ""
    return os.path.normcase(os.path.abspath(str(Path(raw).expanduser())))


def _resolve_send_images(
    reply_images: Sequence[str],
    adapter: PromoPlatformAdapter,
    *,
    attach_images_if_supported: bool,
    require_images: bool,
) -> tuple[Optional[List[str]], Optional[str]]:
    local_files = [
        str(Path(p).resolve())
        for p in reply_images
        if p and not str(p).lower().startswith(("http://", "https://")) and Path(p).is_file()
    ]
    if not local_files:
        return None, None
    if adapter.capabilities.supports_image_reply and attach_images_if_supported:
        return local_files, None
    if not adapter.capabilities.supports_image_reply and require_images:
        return None, f"平台 {adapter.platform_code} 暂不支持评论带图且要求强制发图 (require_images=True)"
    return None, None


class MultiAccountDispatcher:
    """多平台多账号轮转消费与故障隔离发送器。"""

    def __init__(
        self,
        store: PromoStore,
        observer: HealthObserver,
        adapter_resolver: Callable[[str], PromoPlatformAdapter] = get_promo_platform,
    ) -> None:
        self.store = store
        self.observer = observer
        self.adapter_resolver = adapter_resolver

    def dispatch_platform(
        self,
        platform: str,
        poster_accounts: Sequence[PromoAccountConfig],
        *,
        max_total_posts: int = 4,
        dry_run: bool = False,
        headless: bool = False,
        attach_images_if_supported: bool = True,
        require_images: bool = False,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        plat = canonical_promo_platform(platform)
        now = int(now_ts if now_ts is not None else time.time())
        adapter = self.adapter_resolver(plat)

        active_accounts = [
            acc for acc in poster_accounts
            if canonical_promo_platform(acc.platform) == plat and acc.enabled
        ]
        summary: Dict[str, Any] = {
            "ok": True,
            "platform": plat,
            "dry_run": bool(dry_run),
            "accounts_configured": len(active_accounts),
            "account_decisions": {},
            "attempted": 0,
            "sent": 0,
            "failed": 0,
            "results": [],
        }

        if not active_accounts:
            summary["ok"] = False
            summary["message"] = f"平台 `{plat}` 没有已启用的发评账号"
            return summary

        if dry_run:
            return self._dispatch_dry_run(
                plat,
                adapter,
                active_accounts,
                summary=summary,
                max_total_posts=max(1, int(max_total_posts)),
                headless=headless,
                attach_images_if_supported=attach_images_if_supported,
                require_images=require_images,
                now_ts=now,
            )

        round_pool = list(active_accounts)
        idx = 0
        budget = max(1, int(max_total_posts))

        while round_pool and summary["sent"] < budget and summary["attempted"] < budget * 3:
            acc = round_pool[idx % len(round_pool)]
            gate = self.observer.preflight_check(
                acc.account_id,
                platform=plat,
                action_type="post",
                now_ts=now,
                user_data_dir=acc.user_data_dir,
                max_per_hour=acc.max_per_hour,
                max_per_day=acc.max_per_day,
                min_interval_sec=acc.min_interval_sec,
            )
            summary["account_decisions"][acc.account_id] = gate.to_dict()
            if not gate.allowed:
                round_pool.remove(acc)
                if round_pool:
                    idx = idx % len(round_pool)
                continue

            reply = self.store.claim_next_ready_reply(plat, acc.account_id, dry_run=False, now_ts=now)
            if reply is None:
                break

            safety = check_comment_safety(reply.text)
            if not safety.passed:
                self.store.mark_reply_failed(
                    reply.reply_id,
                    error_code="SAFETY_GATE_REJECTED",
                    error_message="; ".join(safety.violations),
                    status="rejected",
                    now_ts=now,
                )
                continue

            send_images, img_err = _resolve_send_images(
                reply.images,
                adapter,
                attach_images_if_supported=attach_images_if_supported,
                require_images=require_images,
            )
            if img_err:
                self.store.mark_reply_failed(
                    reply.reply_id,
                    error_code="IMAGE_COMMENT_NOT_SUPPORTED",
                    error_message=img_err,
                    status="failed",
                    now_ts=now,
                )
                summary["results"].append({"ok": False, "account_id": acc.account_id, "reply_id": reply.reply_id, "error_code": "IMAGE_COMMENT_NOT_SUPPORTED", "message": img_err})
                summary["failed"] += 1
                summary["attempted"] += 1
                idx += 1
                continue

            summary["attempted"] += 1
            res = adapter.send_reply(
                reply.post_url,
                reply.text,
                acc.user_data_dir,
                post_id=reply.post_id,
                platform_extra=reply.platform_extra,
                reply_to_comment_id=reply.target_comment_id,
                image_paths=send_images,
                dry_run=False,
                headless=headless,
            )

            if res.get("ok"):
                self.store.mark_reply_sent(
                    reply.reply_id,
                    account_id=acc.account_id,
                    comment_id=str(res.get("comment_id") or ""),
                    sent_with_images=bool(res.get("sent_with_images")),
                    sent_at=now,
                )
                self.observer.record_post_outcome(
                    acc.account_id,
                    plat,
                    ok=True,
                    post_key=reply.post_key,
                    reply_id=reply.reply_id,
                    now_ts=now,
                )
                summary["sent"] += 1
                summary["results"].append(
                    {
                        "ok": True,
                        "account_id": acc.account_id,
                        "post_key": reply.post_key,
                        "reply_id": reply.reply_id,
                        "comment_id": str(res.get("comment_id") or ""),
                        "sent_with_images": bool(res.get("sent_with_images")),
                        "text": reply.text,
                    }
                )
                idx += 1
            else:
                err_code = str(res.get("error_code") or "")
                err_msg = str(res.get("message") or "")
                if err_code in ("ACCOUNT_OFFLINE", "LOCK_TIMEOUT", "RISK_CONTROL_BLOCKED", "SUBMIT_BUTTON_NOT_FOUND"):
                    self.store.release_reply_claim(
                        reply.reply_id,
                        error_code=err_code,
                        error_message=err_msg,
                        now_ts=now,
                    )
                else:
                    self.store.mark_reply_failed(
                        reply.reply_id,
                        error_code=err_code,
                        error_message=err_msg,
                        status="failed",
                        now_ts=now,
                    )

                updated_acc = self.observer.record_post_outcome(
                    acc.account_id,
                    plat,
                    ok=False,
                    post_key=reply.post_key,
                    reply_id=reply.reply_id,
                    error_code=err_code,
                    message=err_msg,
                    is_offline=bool(res.get("is_offline")),
                    is_risk_blocked=bool(res.get("is_risk_blocked")),
                    now_ts=now,
                )
                summary["failed"] += 1
                summary["results"].append(
                    {
                        "ok": False,
                        "account_id": acc.account_id,
                        "post_key": reply.post_key,
                        "reply_id": reply.reply_id,
                        "error_code": err_code,
                        "message": err_msg,
                        "account_health_after": updated_acc.health_state,
                    }
                )
                if updated_acc.health_state in ("tripped", "cooling", "offline"):
                    round_pool.remove(acc)
                    if round_pool:
                        idx = idx % len(round_pool)
                else:
                    idx += 1

        return summary

    def _dispatch_dry_run(
        self,
        plat: str,
        adapter: PromoPlatformAdapter,
        active_accounts: List[PromoAccountConfig],
        *,
        summary: Dict[str, Any],
        max_total_posts: int,
        headless: bool,
        attach_images_if_supported: bool,
        require_images: bool,
        now_ts: int,
    ) -> Dict[str, Any]:
        healthy: List[PromoAccountConfig] = []
        for acc in active_accounts:
            gate = self.observer.preflight_check(
                acc.account_id,
                platform=plat,
                action_type="post",
                now_ts=now_ts,
                user_data_dir=acc.user_data_dir,
                max_per_hour=acc.max_per_hour,
                max_per_day=acc.max_per_day,
                min_interval_sec=acc.min_interval_sec,
            )
            summary["account_decisions"][acc.account_id] = gate.to_dict()
            if gate.allowed:
                healthy.append(acc)

        if not healthy:
            summary["message"] = "当前所有发评账号均被观测者闸门拦截"
            return summary

        ready_replies: List[PromoReply] = [
            r for r in self.store.list_replies(source=plat, status="ready", limit=max_total_posts * 2) if r.safety_passed
        ][:max_total_posts]

        for i, reply in enumerate(ready_replies):
            acc = healthy[i % len(healthy)]
            send_images, img_err = _resolve_send_images(
                reply.images,
                adapter,
                attach_images_if_supported=attach_images_if_supported,
                require_images=require_images,
            )
            if img_err:
                summary["results"].append({"ok": False, "dry_run": True, "account_id": acc.account_id, "reply_id": reply.reply_id, "error_code": "IMAGE_COMMENT_NOT_SUPPORTED", "message": img_err})
                summary["failed"] += 1
                summary["attempted"] += 1
                continue

            res = adapter.send_reply(
                reply.post_url,
                reply.text,
                acc.user_data_dir,
                post_id=reply.post_id,
                platform_extra=reply.platform_extra,
                reply_to_comment_id=reply.target_comment_id,
                image_paths=send_images,
                dry_run=True,
                headless=headless,
            )
            summary["attempted"] += 1
            if res.get("ok"):
                summary["sent"] += 1
            else:
                summary["failed"] += 1
            summary["results"].append(
                {
                    "ok": bool(res.get("ok")),
                    "dry_run": True,
                    "account_id": acc.account_id,
                    "post_key": reply.post_key,
                    "reply_id": reply.reply_id,
                    "error_code": str(res.get("error_code") or ""),
                    "message": str(res.get("message") or ""),
                    "text": reply.text,
                }
            )
        return summary


class ReplyVerifier:
    """第三方视角公开可见性验存器（严禁同号自查）。"""

    def __init__(
        self,
        store: PromoStore,
        observer: HealthObserver,
        adapter_resolver: Callable[[str], PromoPlatformAdapter] = get_promo_platform,
    ) -> None:
        self.store = store
        self.observer = observer
        self.adapter_resolver = adapter_resolver

    def verify_platform(
        self,
        platform: str,
        *,
        viewer_user_data_dir: str = "",
        min_age_sec: int = 60,
        limit: int = 10,
        max_comments: int = 30,
        headless: bool = True,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        plat = canonical_promo_platform(platform)
        now = int(now_ts if now_ts is not None else time.time())
        adapter = self.adapter_resolver(plat)

        pending = self.store.find_unverified_replies(
            plat,
            max_sent_before=now - max(0, int(min_age_sec)),
            limit=max(1, int(limit)),
        )
        viewer_norm = _norm_dir(viewer_user_data_dir)

        summary: Dict[str, Any] = {
            "ok": True,
            "platform": plat,
            "checked": 0,
            "visible": 0,
            "not_visible": 0,
            "inconclusive": 0,
            "buyer_replies_detected": 0,
            "errors": [],
            "details": [],
        }

        for reply in pending:
            poster_acc = self.store.get_account(reply.sent_by_account) if reply.sent_by_account else None
            if viewer_norm and poster_acc and viewer_norm == _norm_dir(poster_acc.user_data_dir):
                msg = f"严禁使用发评账号 ({reply.sent_by_account}) 同目录自我验存，请留空无痕或换独立观察号"
                summary["errors"].append(msg)
                summary["inconclusive"] += 1
                summary["details"].append(
                    {
                        "post_key": reply.post_key,
                        "reply_id": reply.reply_id,
                        "account_id": reply.sent_by_account,
                        "verdict": "inconclusive",
                        "error_code": "SELF_VERIFY_FORBIDDEN",
                        "message": msg,
                    }
                )
                continue

            v_res = adapter.verify_reply_visible(
                reply.post_url,
                post_id=reply.post_id,
                platform_extra=reply.platform_extra,
                comment_id=reply.sent_comment_id,
                expected_text=reply.text,
                viewer_user_data_dir=viewer_user_data_dir,
                max_comments=max(1, int(max_comments)),
                headless=headless,
            )
            summary["checked"] += 1
            verdict = str(v_res.get("verdict") or "inconclusive")
            likes = int(v_res.get("likes") or 0)
            sub_replies = list(v_res.get("sub_replies") or [])
            err_msg = str(v_res.get("message") or "")
            err_code = str(v_res.get("error_code") or "")

            self.store.mark_reply_verified(
                reply.reply_id,
                verdict=verdict,
                likes=likes,
                sub_replies=sub_replies,
                error_message=err_msg if verdict != "visible" else "",
                verified_at=now,
            )
            self.observer.record_verify_outcome(
                reply.sent_by_account or f"{plat}:unknown",
                plat,
                verdict=verdict,
                post_key=reply.post_key,
                reply_id=reply.reply_id,
                likes=likes,
                replies_count=len(sub_replies),
                error_code=err_code,
                message=err_msg,
                is_risk_blocked=bool(v_res.get("is_risk_blocked")),
                now_ts=now,
            )

            if verdict == "visible":
                summary["visible"] += 1
                if sub_replies:
                    summary["buyer_replies_detected"] += len(sub_replies)
            elif verdict == "not_visible":
                summary["not_visible"] += 1
            else:
                summary["inconclusive"] += 1

            summary["details"].append(
                {
                    "post_key": reply.post_key,
                    "reply_id": reply.reply_id,
                    "account_id": reply.sent_by_account,
                    "verdict": verdict,
                    "likes": likes,
                    "sub_replies_count": len(sub_replies),
                    "error_code": err_code,
                    "message": err_msg,
                }
            )
        return summary


def main() -> int:
    plat = canonical_promo_platform(PLATFORM)
    adapter = get_promo_platform(plat)

    if ACTION == "login":
        res = adapter.open_for_login(LOGIN_ACCOUNT_DIR, timeout_sec=180.0)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if ACTION == "check_account":
        res = adapter.check_account_status(LOGIN_ACCOUNT_DIR, headless=HEADLESS)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("online") else 1

    with PromoStore() as store:
        observer = HealthObserver(store)

        if ACTION == "list_replies":
            rows = [r.to_dict() for r in store.list_replies(source=plat, status=REPLY_FILTER_STATUS, limit=50)]
            print(json.dumps({"ok": True, "platform": plat, "status": REPLY_FILTER_STATUS, "count": len(rows), "replies": rows}, ensure_ascii=False, indent=2))
            return 0

        if ACTION in ("approve", "reject"):
            if not APPROVE_REPLY_IDS:
                raise ValueError("请先在顶部填写 APPROVE_REPLY_IDS")
            target_st = "ready" if ACTION == "approve" else "rejected"
            updated = [rid for rid in APPROVE_REPLY_IDS if store.update_reply_status(rid, target_st)]
            print(json.dumps({"ok": True, "action": ACTION, "updated": updated}, ensure_ascii=False, indent=2))
            return 0

        if ACTION in ("dispatch_dry_run", "dispatch"):
            res = MultiAccountDispatcher(store, observer).dispatch_platform(
                plat,
                POSTER_ACCOUNTS,
                max_total_posts=DISPATCH_MAX_POSTS,
                dry_run=(ACTION == "dispatch_dry_run"),
                headless=HEADLESS,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        if ACTION == "verify":
            res = ReplyVerifier(store, observer).verify_platform(
                plat,
                viewer_user_data_dir=VIEWER_USER_DATA_DIR,
                min_age_sec=VERIFY_MIN_AGE_SEC,
                limit=VERIFY_LIMIT,
                headless=HEADLESS,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if ACTION == "reset_circuit":
            if not RESET_ACCOUNT_ID:
                raise ValueError("请先在顶部填写 RESET_ACCOUNT_ID")
            rec = observer.reset_circuit(RESET_ACCOUNT_ID)
            print(json.dumps({"ok": True, "account": rec.to_dict()}, ensure_ascii=False, indent=2))
            return 0

        if ACTION == "status":
            print(json.dumps(observer.build_health_report(platform=""), ensure_ascii=False, indent=2))
            return 0

        raise ValueError(f"未知 ACTION={ACTION!r}")


if __name__ == "__main__":
    raise SystemExit(main())
