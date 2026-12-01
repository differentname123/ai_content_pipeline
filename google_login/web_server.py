# -*- coding: utf-8 -*-
"""
Google 安全核验通道 Web 服务 (`google_login/web_server.py`)。

稳定性与风控设计：
- 每个密钥独立持久化管理：一码一成功、绑定单账号、限制最大尝试次数、全链路留痕（SQLite + 审计日志）
- 固定并发工作池（`MAX_CONCURRENT_BROWSERS`）+ 有界排队队列，防止多人同时提交拉爆浏览器与代理
- 轮询心跳超时（`HEARTBEAT_TIMEOUT_SEC`）自动回收断开连接的“僵尸任务”释放槽位
- 同一 IP 连续输错密钥自动冷却防爆破
"""
import asyncio
import atexit
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
import inspect
import ipaddress
import json
from pathlib import Path
import socket
import struct
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import uuid

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse, Response
from pydantic import BaseModel
import uvicorn

from common.common_utils import get_proxy_url
from google_login.key_store import KeyRejectedError, KeyStore
from google_login.proxy_manager import (
    DEFAULT_CLASH_EXE,
    DEFAULT_PROXY_PORT,
    DEFAULT_PROXY_PROFILE,
    DedicatedProxySupervisor,
    get_windows_system_proxy_conflict,
    make_cached_proxy_checker,
    probe_proxy_connectivity,
)
from google_login.login import (
    DEFAULT_MAX_TASK_DURATION_SEC,
    DEFAULT_PROFILE_BASE_DIR,
    GoogleLoginResult,
    LoginInteractionController,
    _format_task_timeout_message,
    get_account_profile_dir,
    logger,
    login_google_account,
)

# ==============================================================================
# 常用服务配置（直接修改此处常量即可，无需命令行参数）
# ==============================================================================
PROFILE_BASE_DIR = DEFAULT_PROFILE_BASE_DIR
PROXY: Optional[str] = "http://127.0.0.1:7891"  # 固定使用 7891 独立代理端口；None=启用独立Clash或config默认；""=直连
HOST = "0.0.0.0"
PORT = 8088

MAX_CONCURRENT_BROWSERS = 4         # 同时允许执行的浏览器槽位数（防炸机/防同 IP 高并发风控）
MAX_QUEUED_TASKS = 10               # 允许排队等待的最大任务数
BACKGROUND_HEADLESS = True          # 后台零窗口静默核验，避免抢占主机前台焦点与键鼠输入
MAX_TASK_DURATION_SEC = DEFAULT_MAX_TASK_DURATION_SEC  # 单次核验会话总时长硬上限（5 分钟）
INTERACTION_TIMEOUT_SEC = 300.0     # 单步人机/手机等待上限（受全局 5 分钟硬截止共同约束）
HEARTBEAT_TIMEOUT_SEC = 45.0        # 前端失活自动释放超时秒数
WS_FRAME_ACK_TIMEOUT_SEC = 2.0      # WebSocket 帧确认超时兜底（防止丢 ACK 饿死）
WS_MIN_FRAME_INTERVAL_SEC = 0.08    # WebSocket 帧最小推流间隔（~12.5 FPS 上限）
WS_STATE_SYNC_INTERVAL_SEC = 1.5    # WebSocket 倒计时/状态周期同步间隔
WS_MAX_CONNS_PER_IP = 6             # 单 IP 允许同时保持的最大 WebSocket 连接数
WS_MAX_MSG_BYTES = 1024             # 单条 WebSocket 上行控制消息最大字节数
BAD_KEY_LIMIT = 10                  # 单 IP 窗口内最多输错密钥次数
BAD_KEY_WINDOW_SEC = 300.0          # 防猜码冷却窗口（5 分钟）
MAX_STORED_TASKS = 200

AUTO_START_TUNNEL = True            # 启动 web_server.py 时自动拉起并守护 frpc 内网穿透
TUNNEL_DIR = Path(__file__).resolve().parent / "tunnel"
FRPC_EXE_PATH = TUNNEL_DIR / ("frpc.exe" if sys.platform == "win32" else "frpc")
FRPC_CONFIG_PATH = TUNNEL_DIR / "frpc.toml"
PUBLIC_VERIFY_URL = "https://ai.easyeverything.cn"

# 核验专用独立代理配置（仅当上面 PROXY = None 时启用；直连 7891 独立客户端时保持 False 即可）
DEDICATED_PROXY_ENABLED = False
DEDICATED_PROXY_PORT = DEFAULT_PROXY_PORT
DEDICATED_PROXY_CLASH_EXE = DEFAULT_CLASH_EXE
DEDICATED_PROXY_PROFILE = DEFAULT_PROXY_PROFILE
# 首选主节点与备用节点（支持完整名或简短关键词；以下为 2026-12-01 实测可用优先排序）
# 如香港节点全部波动，也可改为其他地区可用节点如 "台湾03"、"台湾04"、"韩国02"
DEDICATED_PROXY_NODE = "香港04"
DEDICATED_PROXY_FALLBACK_NODES = [
    "香港03",
    "香港05",
    "香港06",
    "香港家宽01",
    "香港家宽02",
]
DEDICATED_PROXY_INTERFACE = "auto"  # "auto"=自动走物理网卡绕开本机 Clash TUN；可手填如 "以太网"

STATIC_INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"


class CreateTaskRequest(BaseModel):
    access_key: str
    email: str
    password: str
    totp_secret: str = ""


class ClickRequest(BaseModel):
    nx: float
    ny: float


class PhoneRequest(BaseModel):
    phone: str


class SmsCodeRequest(BaseModel):
    code: str


class LoginTaskManager:
    """管理核验任务队列、并发槽位、心跳回收与密钥全链路留痕。"""

    def __init__(
        self,
        *,
        key_store: Optional[KeyStore] = None,
        profile_base_dir: str = PROFILE_BASE_DIR,
        proxy: Optional[str] = PROXY,
        max_concurrent: int = MAX_CONCURRENT_BROWSERS,
        max_queued: int = MAX_QUEUED_TASKS,
        headless: bool = BACKGROUND_HEADLESS,
        interaction_timeout_sec: float = INTERACTION_TIMEOUT_SEC,
        max_task_duration_sec: float = MAX_TASK_DURATION_SEC,
        heartbeat_timeout_sec: float = HEARTBEAT_TIMEOUT_SEC,
        task_runner: Optional[Callable[..., Any]] = None,
        proxy_health_checker: Optional[Callable[[], Tuple[bool, str]]] = None,
    ) -> None:
        self.key_store = key_store or KeyStore()
        self.key_store.recover_stale_tasks()

        self.profile_base_dir = profile_base_dir
        self.proxy = proxy
        self.max_concurrent = max(1, int(max_concurrent))
        self.max_queued = max(0, int(max_queued))
        self.headless = bool(headless)
        self.interaction_timeout_sec = float(interaction_timeout_sec)
        self.max_task_duration_sec = max(0.0, float(max_task_duration_sec))
        self.heartbeat_timeout_sec = float(heartbeat_timeout_sec)
        self._task_runner = task_runner or login_google_account
        self._proxy_health_checker = proxy_health_checker

        self._lock = threading.Lock()
        self._tasks: Dict[str, LoginInteractionController] = {}
        self._task_meta: Dict[str, tuple[str, str, str]] = {}
        self._active_task_info: Dict[str, tuple[str, str, str]] = {}
        self._settled_tasks: Set[str] = set()
        self._task_order: List[str] = []
        self._waiting_order: List[str] = []
        self._active_emails: Set[str] = set()
        self._bad_key_hits: Dict[str, List[float]] = {}
        self._executor = ThreadPoolExecutor(
            max_workers=self.max_concurrent,
            thread_name_prefix="glogin-worker",
        )

    def _runner_accepts_max_duration(self) -> bool:
        try:
            sig = inspect.signature(self._task_runner)
        except (TypeError, ValueError):
            return False
        for param in sig.parameters.values():
            if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == "max_task_duration_sec":
                return True
        return False

    def _settle_task_once(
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
    ) -> None:
        with self._lock:
            if task_id in self._settled_tasks:
                return
            self._settled_tasks.add(task_id)
        self.key_store.finish_task(
            access_key,
            task_id,
            success=success,
            message=message,
            screenshot_path=screenshot_path,
            profile_dir=profile_dir,
            error_tag=error_tag,
            refund_attempt=refund_attempt,
        )

    def _prune_stale_queued(self) -> None:
        """立即回收排队期间已关闭页面或主动取消的任务，防止僵尸排队占用名额并准确更新前方人数。"""
        to_refund: List[tuple[str, str, str, str, LoginInteractionController]] = []
        with self._lock:
            for tid in list(self._waiting_order):
                ctrl = self._tasks.get(tid)
                meta = self._task_meta.get(tid)
                if ctrl is None or meta is None:
                    self._waiting_order.remove(tid)
                    continue
                if ctrl.is_cancelled() and tid not in self._settled_tasks:
                    clean_key, email_key, profile_dir = meta
                    self._waiting_order.remove(tid)
                    to_refund.append((clean_key, tid, profile_dir, email_key, ctrl))

        if not to_refund:
            return

        try:
            for clean_key, tid, profile_dir, _email_key, ctrl in to_refund:
                msg = "排队期间已取消或页面已关闭，未消耗本次次数"
                ctrl.set_state("failed", msg)
                self._settle_task_once(
                    clean_key,
                    tid,
                    success=False,
                    message=msg,
                    profile_dir=profile_dir,
                    error_tag="cancelled",
                    refund_attempt=True,
                )
        finally:
            with self._lock:
                for _clean_key, tid, _profile_dir, email_key, _ctrl in to_refund:
                    self._active_emails.discard(email_key)
                    if self._active_task_info.get(email_key, ("",))[0] == tid:
                        self._active_task_info.pop(email_key, None)

    def _check_bad_key_rate(self, client_ip: str) -> None:
        ip = str(client_ip or "unknown")
        now = time.monotonic()
        with self._lock:
            hits = [t for t in self._bad_key_hits.get(ip, []) if (now - t) < BAD_KEY_WINDOW_SEC]
            self._bad_key_hits[ip] = hits
            if len(hits) >= BAD_KEY_LIMIT:
                raise HTTPException(status_code=429, detail="密钥错误次数过多，请 5 分钟后再试")

    def _record_bad_key_hit(self, client_ip: str) -> None:
        ip = str(client_ip or "unknown")
        now = time.monotonic()
        with self._lock:
            hits = [t for t in self._bad_key_hits.get(ip, []) if (now - t) < BAD_KEY_WINDOW_SEC]
            hits.append(now)
            self._bad_key_hits[ip] = hits
            if len(self._bad_key_hits) > 512:
                stale_ips = [
                    k for k, ts_list in self._bad_key_hits.items()
                    if not any((now - ts) < BAD_KEY_WINDOW_SEC for ts in ts_list)
                ]
                for k in stale_ips:
                    self._bad_key_hits.pop(k, None)

    def _clear_bad_key_hits(self, client_ip: str) -> None:
        ip = str(client_ip or "unknown")
        with self._lock:
            self._bad_key_hits.pop(ip, None)

    def create_task(self, req: CreateTaskRequest, client_ip: str = "") -> str:
        self._check_bad_key_rate(client_ip)

        clean_key = str(req.access_key or "").strip()
        clean_email = str(req.email or "").strip()
        clean_password = str(req.password or "").strip()
        clean_totp = str(req.totp_secret or "").strip()
        if not clean_key:
            raise HTTPException(status_code=400, detail="请输入访问密钥")
        if not clean_email or "@" not in clean_email:
            raise HTTPException(status_code=400, detail="请输入有效的 Google 账号邮箱")
        if not clean_password:
            raise HTTPException(status_code=400, detail="请输入 Google 账号密码")

        email_key = clean_email.lower()
        task_id = uuid.uuid4().hex
        self._prune_stale_queued()

        with self._lock:
            if email_key in self._active_emails:
                active_info = self._active_task_info.get(email_key)
                if active_info is not None:
                    old_tid, old_key, old_pw = active_info
                    old_ctrl = self._tasks.get(old_tid)
                    if (
                        old_ctrl is not None
                        and not old_ctrl.is_cancelled()
                        and old_ctrl.snapshot().get("state") not in ("success", "failed")
                        and clean_key == old_key
                        and clean_password == old_pw
                    ):
                        # 页面刷新或换新窗口用同一凭据重提时，直接接管回当前仍在运行的任务，避免卡死或重复扣次
                        old_ctrl.touch_poll()
                        return old_tid
                raise HTTPException(status_code=409, detail="该账号正在验证或排队中，请勿重复提交")
            if len(self._active_emails) >= self.max_concurrent + self.max_queued:
                raise HTTPException(status_code=429, detail="当前排队人数较多，请 1 分钟后再试")

        if self._proxy_health_checker is not None:
            proxy_ok, proxy_err = self._proxy_health_checker()
            if not proxy_ok:
                logger.warning(
                    f"[WebServer] 验证通道当前不可用，已拒绝新建任务（未扣次）| email={email_key} | err={proxy_err}"
                )
                raise HTTPException(
                    status_code=503,
                    detail="当前验证服务暂不可用，请联系客服（QQ：2912883162）处理（本次不扣次数）",
                )

        try:
            self.key_store.acquire_for_task(
                clean_key,
                clean_email,
                task_id,
                client_ip=client_ip,
                password=clean_password,
                totp_secret=clean_totp,
            )
        except KeyRejectedError as exc:
            if exc.status_code == 403 and "不存在" in exc.detail:
                self._record_bad_key_hit(client_ip)
            raise HTTPException(status_code=exc.status_code, detail=exc.detail)

        self._clear_bad_key_hits(client_ip)
        profile_dir = get_account_profile_dir(clean_email, self.profile_base_dir)
        controller = LoginInteractionController(
            clean_email,
            profile_dir=profile_dir,
            heartbeat_timeout_sec=self.heartbeat_timeout_sec,
            on_event=lambda st, msg: self.key_store.append_event(task_id, st, msg),
        )

        with self._lock:
            self._tasks[task_id] = controller
            self._task_meta[task_id] = (clean_key, email_key, profile_dir)
            self._active_task_info[email_key] = (task_id, clean_key, clean_password)
            self._task_order.append(task_id)
            self._waiting_order.append(task_id)
            self._active_emails.add(email_key)
            if len(self._task_order) > MAX_STORED_TASKS:
                kept: List[str] = []
                excess = len(self._task_order) - MAX_STORED_TASKS
                for idx_t, old_id in enumerate(self._task_order):
                    if excess > 0 and idx_t < len(self._task_order) - 1:
                        old_ctrl = self._tasks.get(old_id)
                        if old_ctrl is None or old_ctrl.snapshot().get("state") in ("success", "failed"):
                            self._tasks.pop(old_id, None)
                            self._task_meta.pop(old_id, None)
                            self._settled_tasks.discard(old_id)
                            excess -= 1
                            continue
                    kept.append(old_id)
                self._task_order = kept

        def _worker() -> None:
            with self._lock:
                already_settled = task_id in self._settled_tasks
                if task_id in self._waiting_order:
                    self._waiting_order.remove(task_id)
            if already_settled:
                return

            res: Optional[GoogleLoginResult] = None
            refund_attempt = False
            mgr_done = threading.Event()
            mgr_timer: Optional[threading.Timer] = None
            timeout_msg = _format_task_timeout_message(
                self.max_task_duration_sec if self.max_task_duration_sec > 0 else MAX_TASK_DURATION_SEC
            )
            try:
                if controller.is_cancelled():
                    refund_attempt = True
                    msg = "排队期间已取消或页面已关闭，未消耗本次次数"
                    controller.set_state("failed", msg)
                    res = GoogleLoginResult(False, msg, profile_dir, error_tag="cancelled")
                    return

                if self.max_task_duration_sec > 0:
                    controller.start_task_deadline(self.max_task_duration_sec)
                    # 预留短暂宽限让 login_google_account 先完成超时现场截图并随终态一并推送，超时未退出再强制兜底
                    mgr_grace = min(3.5, max(0.05, self.max_task_duration_sec * 0.5))

                    def _on_mgr_timeout() -> None:
                        if not mgr_done.is_set():
                            controller.mark_timed_out(timeout_msg)

                    mgr_timer = threading.Timer(self.max_task_duration_sec + mgr_grace, _on_mgr_timeout)
                    mgr_timer.daemon = True
                    mgr_timer.start()

                runner_kwargs: Dict[str, Any] = {
                    "email": clean_email,
                    "password": clean_password,
                    "totp_secret": clean_totp,
                    "profile_base_dir": self.profile_base_dir,
                    "proxy": self.proxy,
                    "headless": self.headless,
                    "interaction_timeout_sec": self.interaction_timeout_sec,
                    "controller": controller,
                }
                if self.max_task_duration_sec > 0 and self._runner_accepts_max_duration():
                    runner_kwargs["max_task_duration_sec"] = self.max_task_duration_sec

                res = self._task_runner(**runner_kwargs)
            except Exception as exc:
                if controller.is_timed_out():
                    res = GoogleLoginResult(False, timeout_msg, profile_dir, error_tag="task_timeout")
                else:
                    err_msg = "服务暂时繁忙，请稍后重试"
                    controller.set_state("failed", err_msg)
                    res = GoogleLoginResult(False, f"{err_msg} ({exc})", profile_dir, error_tag="exception")
            finally:
                mgr_done.set()
                if mgr_timer is not None:
                    mgr_timer.cancel()

                with self._lock:
                    if task_id in self._waiting_order:
                        self._waiting_order.remove(task_id)
                    self._active_emails.discard(email_key)
                    if self._active_task_info.get(email_key, ("",))[0] == task_id:
                        self._active_task_info.pop(email_key, None)

                if controller.is_timed_out() and (
                    res is None or res.success or getattr(res, "error_tag", "") != "task_timeout"
                ):
                    controller.mark_timed_out(timeout_msg)
                    snap = controller.snapshot()
                    self._settle_task_once(
                        clean_key,
                        task_id,
                        success=False,
                        message=str(snap.get("message") or timeout_msg),
                        screenshot_path=str(getattr(res, "screenshot_path", "") or controller.screenshot_path or ""),
                        profile_dir=str(getattr(res, "profile_dir", "") or profile_dir),
                        error_tag="task_timeout",
                        refund_attempt=refund_attempt,
                    )
                elif res is not None:
                    if controller.snapshot().get("state") not in ("success", "failed"):
                        controller.set_state(
                            "success" if res.success else "failed",
                            str(res.message),
                            screenshot_path=str(res.screenshot_path or ""),
                        )
                    self._settle_task_once(
                        clean_key,
                        task_id,
                        success=bool(res.success),
                        message=str(res.message),
                        screenshot_path=str(res.screenshot_path or ""),
                        profile_dir=str(res.profile_dir or profile_dir),
                        error_tag=str(getattr(res, "error_tag", "") or ""),
                        refund_attempt=refund_attempt,
                    )
                else:
                    snap = controller.snapshot()
                    self._settle_task_once(
                        clean_key,
                        task_id,
                        success=(snap.get("state") == "success"),
                        message=str(snap.get("message") or ""),
                        screenshot_path=str(controller.screenshot_path or ""),
                        profile_dir=profile_dir,
                        refund_attempt=refund_attempt,
                    )

        try:
            self._executor.submit(_worker)
        except Exception:
            with self._lock:
                if task_id in self._waiting_order:
                    self._waiting_order.remove(task_id)
                self._active_emails.discard(email_key)
                if self._active_task_info.get(email_key, ("",))[0] == task_id:
                    self._active_task_info.pop(email_key, None)
                self._tasks.pop(task_id, None)
                self._task_meta.pop(task_id, None)
            self._settle_task_once(
                clean_key,
                task_id,
                success=False,
                message="任务调度异常，已自动退回次数",
                error_tag="dispatch_error",
                refund_attempt=True,
            )
            raise HTTPException(status_code=503, detail="服务繁忙，请稍后重试")

        return task_id

    def get_controller(self, task_id: str) -> LoginInteractionController:
        with self._lock:
            ctrl = self._tasks.get(task_id)
        if ctrl is None:
            raise HTTPException(status_code=404, detail="核验任务不存在或已清理")
        return ctrl

    def get_task_snapshot(self, task_id: str) -> Dict[str, Any]:
        ctrl = self.get_controller(task_id)
        ctrl.touch_poll()
        self._prune_stale_queued()
        snap = ctrl.snapshot()
        if snap.get("state") == "queued":
            with self._lock:
                if task_id in self._waiting_order:
                    ahead = self._waiting_order.index(task_id)
                    snap["queue_ahead"] = ahead
                    snap["message"] = (
                        f"前面还有 {ahead} 位正在验证，请留在本页耐心等待..."
                        if ahead > 0
                        else "即将为您开始验证，请稍候..."
                    )
        return {"task_id": task_id, **snap}


class _SelectiveGZipMiddleware:
    """仅对文本/JSON 接口启用 GZip，跳过 JPEG/PNG 二进制图片与 WebSocket 以消除压缩 CPU 损耗。"""

    def __init__(self, app: Any, minimum_size: int = 1024) -> None:
        self.app = app
        self.gzip_app = GZipMiddleware(app, minimum_size=minimum_size)

    async def __call__(self, scope: Dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "http":
            path = str(scope.get("path") or "")
            if not path.endswith("/frame") and not path.endswith("/screenshot"):
                await self.gzip_app(scope, receive, send)
                return
        await self.app(scope, receive, send)


_LOOPBACK_PEERS = frozenset({"127.0.0.1", "::1", "::ffff:127.0.0.1"})


def _parse_valid_ip(raw: str) -> str:
    val = str(raw or "").strip().strip('"').strip("'")
    if not val:
        return ""
    if val.startswith("[") and "]" in val:
        val = val[1 : val.index("]")]
    elif val.count(":") == 1 and "." in val:
        val = val.split(":", 1)[0]
    try:
        return str(ipaddress.ip_address(val))
    except ValueError:
        return ""


def _resolve_client_ip(request: Any) -> str:
    """仅当直连对端为本机回环（如 frpc/Nginx 反代）时才采信 X-Real-IP / X-Forwarded-For，防全站误限流与伪造头。"""
    client = getattr(request, "client", None)
    peer = client.host if client else ""
    if peer not in _LOOPBACK_PEERS:
        return peer

    headers = getattr(request, "headers", {})
    real_ip = _parse_valid_ip(headers.get("x-real-ip", ""))
    if real_ip:
        return real_ip

    xff = str(headers.get("x-forwarded-for") or "")
    if xff:
        for part in reversed(xff.split(",")):
            parsed = _parse_valid_ip(part)
            if parsed and parsed not in _LOOPBACK_PEERS:
                return parsed
    return peer


def create_app(task_manager: Optional[LoginTaskManager] = None) -> FastAPI:
    holder: Dict[str, Optional[LoginTaskManager]] = {"mgr": task_manager}
    mgr_lock = threading.Lock()
    ws_conn_lock = threading.Lock()
    ws_conns_by_ip: Dict[str, int] = {}

    def _get_manager() -> LoginTaskManager:
        if holder["mgr"] is None:
            with mgr_lock:
                if holder["mgr"] is None:
                    holder["mgr"] = LoginTaskManager()
        return holder["mgr"]

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        # 仅在真实服务启动时才初始化数据库并自愈残留状态，避免仅 import 模块时误触线上台账
        _get_manager()
        yield

    fastapi_app = FastAPI(
        title="Google 账号验证",
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    fastapi_app.add_middleware(_SelectiveGZipMiddleware, minimum_size=1024)

    @fastapi_app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        if not STATIC_INDEX_PATH.is_file():
            raise HTTPException(status_code=500, detail="前端页面文件缺失")
        return HTMLResponse(content=STATIC_INDEX_PATH.read_text(encoding="utf-8"))

    @fastapi_app.post("/api/tasks")
    def create_task(req: CreateTaskRequest, request: Request) -> Dict[str, Any]:
        manager = _get_manager()
        client_ip = _resolve_client_ip(request)
        task_id = manager.create_task(req, client_ip=client_ip)
        return manager.get_task_snapshot(task_id)

    @fastapi_app.get("/api/tasks/{task_id}")
    def get_task(task_id: str) -> Dict[str, Any]:
        return _get_manager().get_task_snapshot(task_id)

    @fastapi_app.get("/api/tasks/{task_id}/frame")
    def get_task_frame(task_id: str, request: Request) -> Response:
        ctrl = _get_manager().get_controller(task_id)
        frame, frame_seq = ctrl.get_live_frame_with_seq()
        if not frame:
            raise HTTPException(status_code=404, detail="当前状态不开放实时页面画面")
        etag = f'"{frame_seq}"'
        if str(request.headers.get("if-none-match") or "").strip() == etag:
            return Response(status_code=304, headers={"Cache-Control": "no-cache", "ETag": etag})
        return Response(
            content=frame,
            media_type="image/jpeg",
            headers={"Cache-Control": "no-cache", "ETag": etag},
        )

    @fastapi_app.post("/api/tasks/{task_id}/click")
    def post_task_click(task_id: str, req: ClickRequest) -> Dict[str, bool]:
        ctrl = _get_manager().get_controller(task_id)
        if not ctrl.push_click(req.nx, req.ny):
            raise HTTPException(status_code=409, detail="当前阶段不接受页面点击")
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/phone")
    def post_task_phone(task_id: str, req: PhoneRequest) -> Dict[str, bool]:
        manager = _get_manager()
        ctrl = manager.get_controller(task_id)
        phone = str(req.phone or "").strip()
        if not phone:
            raise HTTPException(status_code=400, detail="手机号码不能为空")
        if not ctrl.push_input("need_phone", "phone", phone):
            raise HTTPException(status_code=409, detail="当前阶段不需要提交手机号")
        manager.key_store.record_submitted_phone(task_id, phone)
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/sms_code")
    def post_task_sms_code(task_id: str, req: SmsCodeRequest) -> Dict[str, bool]:
        ctrl = _get_manager().get_controller(task_id)
        code = str(req.code or "").strip()
        if not code:
            raise HTTPException(status_code=400, detail="短信验证码不能为空")
        if not ctrl.push_input("need_sms_code", "sms_code", code):
            raise HTTPException(status_code=409, detail="当前阶段不需要提交短信验证码")
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/cancel")
    def post_task_cancel(task_id: str) -> Dict[str, bool]:
        ctrl = _get_manager().get_controller(task_id)
        ctrl.cancel()
        return {"ok": True}

    @fastapi_app.get("/api/tasks/{task_id}/screenshot")
    def get_task_screenshot(task_id: str) -> FileResponse:
        ctrl = _get_manager().get_controller(task_id)
        snap = ctrl.snapshot()
        shot_path = ctrl.screenshot_path
        if snap.get("state") != "failed" or not shot_path or not Path(shot_path).is_file():
            raise HTTPException(status_code=404, detail="当前无可用的失败截图")
        return FileResponse(
            path=shot_path,
            media_type="image/png",
            headers={"Cache-Control": "no-store"},
        )

    @fastapi_app.websocket("/ws/tasks/{task_id}")
    async def ws_task_stream(websocket: WebSocket, task_id: str) -> None:
        manager = _get_manager()
        try:
            ctrl = manager.get_controller(task_id)
        except HTTPException:
            await websocket.close(code=4404)
            return

        ws_ip = _resolve_client_ip(websocket) or "unknown"
        with ws_conn_lock:
            cur_cnt = ws_conns_by_ip.get(ws_ip, 0)
            if cur_cnt >= WS_MAX_CONNS_PER_IP:
                await websocket.close(code=4429)
                return
            ws_conns_by_ip[ws_ip] = cur_cnt + 1

        try:
            await websocket.accept()
            ctrl.touch_poll()

            loop = asyncio.get_running_loop()
            wake_event = asyncio.Event()
            send_lock = asyncio.Lock()
            flow: Dict[str, Any] = {
                "acked_seq": 0,
                "in_flight_seq": 0,
                "in_flight_since": 0.0,
                "last_sent_seq": 0,
                "last_frame_sent_mono": 0.0,
            }

            def _on_ctrl_update(_kind: str) -> None:
                try:
                    loop.call_soon_threadsafe(wake_event.set)
                except RuntimeError:
                    pass

            ctrl.add_listener(_on_ctrl_update)

            async def _send_json(payload: Dict[str, Any]) -> None:
                async with send_lock:
                    await websocket.send_text(json.dumps(payload, ensure_ascii=False))

            async def _send_binary(data: bytes) -> None:
                async with send_lock:
                    await websocket.send_bytes(data)

            async def _sender() -> None:
                last_state_sig: Any = None
                last_state_sent_mono = 0.0
                while True:
                    wake_event.clear()
                    try:
                        snap = manager.get_task_snapshot(task_id)
                    except HTTPException:
                        try:
                            await websocket.close(code=4404)
                        except Exception:
                            pass
                        return

                    now = time.monotonic()
                    state_sig = (
                        snap.get("state"),
                        snap.get("message"),
                        snap.get("has_live_frame"),
                        snap.get("has_screenshot"),
                        snap.get("queue_ahead"),
                        snap.get("timed_out"),
                    )
                    if state_sig != last_state_sig or (now - last_state_sent_mono) >= WS_STATE_SYNC_INTERVAL_SEC:
                        try:
                            await _send_json({"type": "state", **snap})
                        except (WebSocketDisconnect, RuntimeError, ConnectionError, OSError):
                            return
                        last_state_sig = state_sig
                        last_state_sent_mono = now

                    wait_timeout = WS_STATE_SYNC_INTERVAL_SEC
                    if snap.get("state") == "need_captcha":
                        frame_bytes, frame_seq, frame_fmt = ctrl.get_live_frame_with_meta()
                        if frame_bytes and frame_seq > flow["last_sent_seq"]:
                            ack_elapsed = now - flow["in_flight_since"]
                            ack_ready = (
                                flow["in_flight_seq"] == 0
                                or flow["acked_seq"] >= flow["in_flight_seq"]
                                or ack_elapsed >= WS_FRAME_ACK_TIMEOUT_SEC
                            )
                            rate_elapsed = now - flow["last_frame_sent_mono"]
                            rate_ready = rate_elapsed >= WS_MIN_FRAME_INTERVAL_SEC
                            if ack_ready and rate_ready:
                                fmt_code = 1 if frame_fmt == "webp" else 0
                                packet = struct.pack(">IB", frame_seq, fmt_code) + frame_bytes
                                try:
                                    await _send_binary(packet)
                                except (WebSocketDisconnect, RuntimeError, ConnectionError, OSError):
                                    return
                                flow["last_sent_seq"] = frame_seq
                                flow["in_flight_seq"] = frame_seq
                                flow["in_flight_since"] = now
                                flow["last_frame_sent_mono"] = now
                            else:
                                pending_wait = WS_STATE_SYNC_INTERVAL_SEC
                                if not rate_ready:
                                    pending_wait = min(pending_wait, max(0.02, WS_MIN_FRAME_INTERVAL_SEC - rate_elapsed))
                                if not ack_ready:
                                    pending_wait = min(pending_wait, max(0.02, WS_FRAME_ACK_TIMEOUT_SEC - ack_elapsed))
                                wait_timeout = pending_wait

                    if snap.get("state") in ("success", "failed"):
                        try:
                            await websocket.close(code=1000)
                        except Exception:
                            pass
                        return

                    try:
                        await asyncio.wait_for(wake_event.wait(), timeout=wait_timeout)
                    except asyncio.TimeoutError:
                        pass

            async def _receiver() -> None:
                while True:
                    try:
                        raw_text = await websocket.receive_text()
                    except (WebSocketDisconnect, RuntimeError, ConnectionError, OSError):
                        return
                    if len(raw_text) > WS_MAX_MSG_BYTES:
                        continue
                    ctrl.touch_poll()
                    try:
                        msg = json.loads(raw_text)
                    except Exception:
                        continue
                    if not isinstance(msg, dict):
                        continue
                    mtype = msg.get("type")
                    if mtype == "click":
                        try:
                            nx = float(msg.get("nx"))
                            ny = float(msg.get("ny"))
                        except (TypeError, ValueError):
                            continue
                        ctrl.push_click(nx, ny)
                    elif mtype == "ack":
                        try:
                            seq = int(msg.get("seq", 0))
                        except (TypeError, ValueError):
                            continue
                        if seq > flow["acked_seq"]:
                            flow["acked_seq"] = seq
                            wake_event.set()
                    elif mtype == "ping":
                        try:
                            await _send_json({"type": "pong", "ts": msg.get("ts")})
                        except (WebSocketDisconnect, RuntimeError, ConnectionError, OSError):
                            return
                    elif mtype == "cancel":
                        ctrl.cancel()

            sender_task = asyncio.create_task(_sender())
            receiver_task = asyncio.create_task(_receiver())
            try:
                done, _pending = await asyncio.wait(
                    {sender_task, receiver_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in done:
                    if not t.cancelled():
                        _ = t.exception()
            finally:
                for t in (sender_task, receiver_task):
                    if not t.done():
                        t.cancel()
                try:
                    await asyncio.gather(sender_task, receiver_task, return_exceptions=True)
                except BaseException:
                    pass
                ctrl.remove_listener(_on_ctrl_update)
        finally:
            with ws_conn_lock:
                rem = ws_conns_by_ip.get(ws_ip, 1) - 1
                if rem <= 0:
                    ws_conns_by_ip.pop(ws_ip, None)
                else:
                    ws_conns_by_ip[ws_ip] = rem

    return fastapi_app


def get_lan_ipv4_addresses() -> List[str]:
    """获取本机可用于手机/局域网访问的 IPv4 地址，过滤回环、APIPA 与 Clash TUN 地址。"""
    candidates: List[str] = []

    def _add(ip: str) -> None:
        clean = str(ip or "").strip()
        if not clean or clean.startswith(("127.", "169.254.", "198.18.", "0.")):
            return
        if clean not in candidates:
            candidates.append(clean)

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("223.5.5.5", 80))
            _add(sock.getsockname()[0])
    except Exception:
        pass

    try:
        for item in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            _add(item[4][0])
    except Exception:
        pass

    def _priority(ip: str) -> tuple:
        if ip.startswith("192.168."):
            return (0, ip)
        if ip.startswith("10."):
            return (1, ip)
        if ip.startswith("172."):
            return (2, ip)
        return (3, ip)

    return sorted(candidates, key=_priority)


class TunnelSupervisor:
    """随主服务启停的内网穿透进程守护器：存在 frpc 与配置时自动拉起、断线重启并优雅退出。"""

    def __init__(
        self,
        exe_path: Path = FRPC_EXE_PATH,
        config_path: Path = FRPC_CONFIG_PATH,
        *,
        public_url: str = PUBLIC_VERIFY_URL,
        restart_delay_sec: float = 3.0,
        popen_fn: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.exe_path = Path(exe_path)
        self.config_path = Path(config_path)
        self.public_url = str(public_url or "").strip()
        self.restart_delay_sec = max(0.2, float(restart_delay_sec))
        self._popen = popen_fn or subprocess.Popen
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._proc: Any = None
        self._thread: Optional[threading.Thread] = None
        self._connected = False

    def is_configured(self) -> bool:
        return self.exe_path.is_file() and self.config_path.is_file()

    def _terminate_proc(self, proc: Any) -> None:
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3.0)
                except Exception:
                    proc.kill()
                    try:
                        proc.wait(timeout=2.0)
                    except Exception:
                        pass
        except Exception:
            pass

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            proc: Any = None
            try:
                creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0
                proc = self._popen(
                    [str(self.exe_path), "-c", str(self.config_path)],
                    cwd=str(self.config_path.parent),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    creationflags=creationflags,
                )
            except Exception as exc:
                print(f"[Tunnel] 启动 frpc 失败: {exc}，{self.restart_delay_sec:.0f}s 后重试...")
                if self._stop_event.wait(timeout=self.restart_delay_sec):
                    break
                continue

            with self._lock:
                if self._stop_event.is_set():
                    self._terminate_proc(proc)
                    break
                self._proc = proc
                self._connected = False

            stdout = getattr(proc, "stdout", None)
            if stdout is not None:
                try:
                    for raw_line in iter(stdout.readline, ""):
                        if self._stop_event.is_set():
                            break
                        line = str(raw_line or "").strip()
                        if not line:
                            continue
                        low = line.lower()
                        if "start proxy success" in low:
                            self._connected = True
                            target = self.public_url or "公网入口"
                            print(f"[Tunnel] 隧道已就绪，客户可直接访问: {target}")
                        elif "login to server failed" in low or "error" in low:
                            print(f"[Tunnel] {line}")
                except Exception:
                    pass
                finally:
                    try:
                        stdout.close()
                    except Exception:
                        pass

            try:
                rc = proc.wait(timeout=2.0)
            except Exception:
                self._terminate_proc(proc)
                rc = proc.poll()

            with self._lock:
                if self._proc is proc:
                    self._proc = None
                self._connected = False

            if self._stop_event.is_set():
                break
            print(f"[Tunnel] frpc 已退出 (code={rc})，{self.restart_delay_sec:.0f}s 后自动重连...")
            if self._stop_event.wait(timeout=self.restart_delay_sec):
                break

    def start(self) -> bool:
        if not self.is_configured():
            return False
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return True
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="glogin-frpc-supervisor",
                daemon=True,
            )
            self._thread.start()
        return True

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            proc = self._proc
            self._proc = None
            thread = self._thread
            self._thread = None
            self._connected = False
        self._terminate_proc(proc)
        if thread is not None and thread.is_alive() and threading.current_thread() is not thread:
            thread.join(timeout=3.0)


app = create_app()

if __name__ == "__main__":
    usable_cnt = KeyStore().count_usable_keys()
    print(f"当前可用核验密钥数: {usable_cnt}")
    print(f"浏览器运行模式: {'后台零窗口静默（不抢占主机焦点）' if BACKGROUND_HEADLESS else '可见窗口模式'}")
    if usable_cnt == 0:
        print("[提示] 当前暂无可用密钥，请运行 python google_login/key_store.py（把 ACTION 改为 'generate'）生成密钥")
    print(f"本机访问地址: http://127.0.0.1:{PORT}")
    for lan_ip in get_lan_ipv4_addresses():
        print(f"手机/局域网访问地址: http://{lan_ip}:{PORT}")

    proxy_supervisor: Optional[DedicatedProxySupervisor] = None
    run_app = app
    if PROXY is None and DEDICATED_PROXY_ENABLED:
        proxy_supervisor = DedicatedProxySupervisor(
            clash_exe=DEDICATED_PROXY_CLASH_EXE,
            profile_path=DEDICATED_PROXY_PROFILE,
            primary_node=DEDICATED_PROXY_NODE,
            fallback_nodes=DEDICATED_PROXY_FALLBACK_NODES,
            listen_port=DEDICATED_PROXY_PORT,
            interface_name=DEDICATED_PROXY_INTERFACE,
        )
        try:
            proxy_supervisor.start(wait_ready_sec=10.0)
        except Exception as exc:
            print(f"[Proxy/严重错误] 独立核验代理启动失败（已拒绝回退走本机日常 7890 代理）: {exc}")
            raise SystemExit(1)
        atexit.register(proxy_supervisor.stop)
        nodes = proxy_supervisor.selected_node_names
        primary_hit = nodes[0] if nodes else "-"
        fallback_hits = " -> ".join(nodes[1:]) if len(nodes) > 1 else "无"
        print(
            f"[Proxy] 独立核验代理已就绪: {proxy_supervisor.proxy_url} "
            f"| 出口网卡={proxy_supervisor.resolved_interface or '默认'}"
        )
        print(f"[Proxy] 主用节点: {primary_hit} | 备用容灾: {fallback_hits}")
        ok, ms, probe_err = proxy_supervisor.probe_connectivity(timeout_sec=6.0)
        if ok:
            print(f"[Proxy] 节点连通性自检通过 (Google 响应 {ms}ms)")
        else:
            print(f"[Proxy/警告] 启动自检暂未连通 ({probe_err})，将依赖备用组自动切换或请检查节点状态")
        run_app = create_app(
            LoginTaskManager(
                proxy=proxy_supervisor.proxy_url,
                proxy_health_checker=proxy_supervisor.check_available,
            )
        )
    elif PROXY is not None:
        print(f"[Proxy] 使用手动指定代理: {PROXY or '直连'}")
        conflict_tip = get_windows_system_proxy_conflict(PROXY)
        if conflict_tip:
            print(f"[Proxy/省流警告] {conflict_tip}")
        ok, ms, probe_err = probe_proxy_connectivity(PROXY, timeout_sec=6.0)
        if ok:
            print(f"[Proxy] 指定代理连通性自检通过 (Google 响应 {ms}ms)")
        else:
            print(f"[Proxy/警告] 指定代理暂未连通 ({probe_err})，客户提交时将提示联系客服")
        run_app = create_app(
            LoginTaskManager(
                proxy=PROXY,
                proxy_health_checker=make_cached_proxy_checker(PROXY),
            )
        )
    else:
        fallback_proxy = get_proxy_url()
        run_app = create_app(
            LoginTaskManager(
                proxy=None,
                proxy_health_checker=make_cached_proxy_checker(fallback_proxy),
            )
        )

    tunnel = TunnelSupervisor()
    if AUTO_START_TUNNEL and tunnel.start():
        print(f"已随服务自动拉起内网穿透 -> 公网地址: {PUBLIC_VERIFY_URL}")
        atexit.register(tunnel.stop)
    elif AUTO_START_TUNNEL:
        print(f"[提示] 未检测到内网穿透文件 ({FRPC_EXE_PATH} / {FRPC_CONFIG_PATH})，当前仅本机/局域网可访问")

    try:
        uvicorn.run(run_app, host=HOST, port=PORT, workers=1)
    finally:
        tunnel.stop()
        if proxy_supervisor is not None:
            proxy_supervisor.stop()
