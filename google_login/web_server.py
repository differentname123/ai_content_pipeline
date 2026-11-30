# -*- coding: utf-8 -*-
"""
Google 安全核验通道 Web 服务 (`google_login/web_server.py`)。

稳定性与风控设计：
- 每个密钥独立持久化管理：一码一成功、绑定单账号、限制最大尝试次数、全链路留痕（SQLite + 审计日志）
- 固定并发工作池（`MAX_CONCURRENT_BROWSERS`）+ 有界排队队列，防止多人同时提交拉爆浏览器与代理
- 轮询心跳超时（`HEARTBEAT_TIMEOUT_SEC`）自动回收断开连接的“僵尸任务”释放槽位
- 同一 IP 连续输错密钥自动冷却防爆破
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set
import uuid

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, Response
from pydantic import BaseModel
import uvicorn

from google_login.key_store import KeyRejectedError, KeyStore
from google_login.login import (
    DEFAULT_PROFILE_BASE_DIR,
    GoogleLoginResult,
    LoginInteractionController,
    get_account_profile_dir,
    login_google_account,
)

# ==============================================================================
# 常用服务配置（直接修改此处常量即可，无需命令行参数）
# ==============================================================================
PROFILE_BASE_DIR = DEFAULT_PROFILE_BASE_DIR
PROXY: Optional[str] = None         # None=使用 config/config.json 默认代理；""=直连
HOST = "0.0.0.0"
PORT = 8088

MAX_CONCURRENT_BROWSERS = 2         # 同时允许执行的浏览器槽位数（防炸机/防同 IP 高并发风控）
MAX_QUEUED_TASKS = 10               # 允许排队等待的最大任务数
BACKGROUND_HEADLESS = True          # 后台零窗口静默核验，避免抢占主机前台焦点与键鼠输入
INTERACTION_TIMEOUT_SEC = 120.0     # 单步人机/手机等待超时秒数（2 分钟不操作自动结束释放槽位）
HEARTBEAT_TIMEOUT_SEC = 35.0        # 前端轮询失活自动释放超时秒数
BAD_KEY_LIMIT = 10                  # 单 IP 窗口内最多输错密钥次数
BAD_KEY_WINDOW_SEC = 300.0          # 防猜码冷却窗口（5 分钟）
MAX_STORED_TASKS = 200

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
        heartbeat_timeout_sec: float = HEARTBEAT_TIMEOUT_SEC,
        task_runner: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.key_store = key_store or KeyStore()
        self.key_store.recover_stale_tasks()

        self.profile_base_dir = profile_base_dir
        self.proxy = proxy
        self.max_concurrent = max(1, int(max_concurrent))
        self.max_queued = max(0, int(max_queued))
        self.headless = bool(headless)
        self.interaction_timeout_sec = float(interaction_timeout_sec)
        self.heartbeat_timeout_sec = float(heartbeat_timeout_sec)
        self._task_runner = task_runner or login_google_account

        self._lock = threading.Lock()
        self._tasks: Dict[str, LoginInteractionController] = {}
        self._task_meta: Dict[str, tuple[str, str, str]] = {}
        self._settled_tasks: Set[str] = set()
        self._task_order: List[str] = []
        self._waiting_order: List[str] = []
        self._active_emails: Set[str] = set()
        self._bad_key_hits: Dict[str, List[float]] = {}
        self._executor = ThreadPoolExecutor(
            max_workers=self.max_concurrent,
            thread_name_prefix="glogin-worker",
        )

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
                    self._active_emails.discard(email_key)
                    to_refund.append((clean_key, tid, profile_dir, email_key, ctrl))

        for clean_key, tid, profile_dir, _email_key, ctrl in to_refund:
            msg = "排队期间已取消或页面连接断开，未消耗此次次数"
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

    def _clear_bad_key_hits(self, client_ip: str) -> None:
        ip = str(client_ip or "unknown")
        with self._lock:
            self._bad_key_hits.pop(ip, None)

    def create_task(self, req: CreateTaskRequest, client_ip: str = "") -> str:
        self._check_bad_key_rate(client_ip)

        clean_key = str(req.access_key or "").strip()
        clean_email = str(req.email or "").strip()
        clean_password = str(req.password or "").strip()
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
                raise HTTPException(status_code=409, detail="该账号正在核验或排队中，请勿重复提交")
            if len(self._active_emails) >= self.max_concurrent + self.max_queued:
                raise HTTPException(status_code=429, detail="当前核验排队人数已满，请 1 分钟后再试")

        try:
            self.key_store.acquire_for_task(clean_key, clean_email, task_id, client_ip=client_ip)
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
            self._task_order.append(task_id)
            self._waiting_order.append(task_id)
            self._active_emails.add(email_key)
            while len(self._task_order) > MAX_STORED_TASKS:
                oldest = self._task_order.pop(0)
                old_ctrl = self._tasks.get(oldest)
                if old_ctrl and old_ctrl.snapshot().get("state") in ("success", "failed"):
                    self._tasks.pop(oldest, None)
                    self._task_meta.pop(oldest, None)
                    self._settled_tasks.discard(oldest)

        def _worker() -> None:
            with self._lock:
                already_settled = task_id in self._settled_tasks
                if task_id in self._waiting_order:
                    self._waiting_order.remove(task_id)
            if already_settled:
                return

            res: Optional[GoogleLoginResult] = None
            refund_attempt = False
            try:
                if controller.is_cancelled():
                    refund_attempt = True
                    msg = "排队期间已取消或页面连接断开，未消耗此次次数"
                    controller.set_state("failed", msg)
                    res = GoogleLoginResult(False, msg, profile_dir, error_tag="cancelled")
                    return

                res = self._task_runner(
                    email=clean_email,
                    password=clean_password,
                    totp_secret=str(req.totp_secret or "").strip(),
                    profile_base_dir=self.profile_base_dir,
                    proxy=self.proxy,
                    headless=self.headless,
                    interaction_timeout_sec=self.interaction_timeout_sec,
                    controller=controller,
                )
            except Exception as exc:
                err_msg = "核验节点响应异常，请稍后重试"
                controller.set_state("failed", err_msg)
                res = GoogleLoginResult(False, f"{err_msg} ({exc})", profile_dir, error_tag="exception")
            finally:
                with self._lock:
                    if task_id in self._waiting_order:
                        self._waiting_order.remove(task_id)
                    self._active_emails.discard(email_key)

                if res is not None:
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
                        f"当前高信誉节点满载调度中，前面尚余 {ahead} 位等候，请保持页面开启..."
                        if ahead > 0
                        else "即将为您接入专属安全节点，请稍候..."
                    )
        return {"task_id": task_id, **snap}


def create_app(task_manager: Optional[LoginTaskManager] = None) -> FastAPI:
    manager = task_manager or LoginTaskManager()
    fastapi_app = FastAPI(title="Google 安全核验通道", version="1.0.0")

    @fastapi_app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        if not STATIC_INDEX_PATH.is_file():
            raise HTTPException(status_code=500, detail="前端页面文件缺失")
        return HTMLResponse(content=STATIC_INDEX_PATH.read_text(encoding="utf-8"))

    @fastapi_app.post("/api/tasks")
    def create_task(req: CreateTaskRequest, request: Request) -> Dict[str, Any]:
        client_ip = request.client.host if request.client else ""
        task_id = manager.create_task(req, client_ip=client_ip)
        return manager.get_task_snapshot(task_id)

    @fastapi_app.get("/api/tasks/{task_id}")
    def get_task(task_id: str) -> Dict[str, Any]:
        return manager.get_task_snapshot(task_id)

    @fastapi_app.get("/api/tasks/{task_id}/frame")
    def get_task_frame(task_id: str) -> Response:
        ctrl = manager.get_controller(task_id)
        frame = ctrl.get_live_frame()
        if not frame:
            raise HTTPException(status_code=404, detail="当前状态不开放实时页面画面")
        return Response(
            content=frame,
            media_type="image/jpeg",
            headers={"Cache-Control": "no-store"},
        )

    @fastapi_app.post("/api/tasks/{task_id}/click")
    def post_task_click(task_id: str, req: ClickRequest) -> Dict[str, bool]:
        ctrl = manager.get_controller(task_id)
        if not ctrl.push_click(req.nx, req.ny):
            raise HTTPException(status_code=409, detail="当前阶段不接受页面点击")
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/phone")
    def post_task_phone(task_id: str, req: PhoneRequest) -> Dict[str, bool]:
        ctrl = manager.get_controller(task_id)
        phone = str(req.phone or "").strip()
        if not phone:
            raise HTTPException(status_code=400, detail="手机号码不能为空")
        if not ctrl.push_input("need_phone", "phone", phone):
            raise HTTPException(status_code=409, detail="当前阶段不需要提交手机号")
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/sms_code")
    def post_task_sms_code(task_id: str, req: SmsCodeRequest) -> Dict[str, bool]:
        ctrl = manager.get_controller(task_id)
        code = str(req.code or "").strip()
        if not code:
            raise HTTPException(status_code=400, detail="短信验证码不能为空")
        if not ctrl.push_input("need_sms_code", "sms_code", code):
            raise HTTPException(status_code=409, detail="当前阶段不需要提交短信验证码")
        return {"ok": True}

    @fastapi_app.post("/api/tasks/{task_id}/cancel")
    def post_task_cancel(task_id: str) -> Dict[str, bool]:
        ctrl = manager.get_controller(task_id)
        ctrl.cancel()
        return {"ok": True}

    @fastapi_app.get("/api/tasks/{task_id}/screenshot")
    def get_task_screenshot(task_id: str) -> FileResponse:
        ctrl = manager.get_controller(task_id)
        snap = ctrl.snapshot()
        shot_path = ctrl.screenshot_path
        if snap.get("state") != "failed" or not shot_path or not Path(shot_path).is_file():
            raise HTTPException(status_code=404, detail="当前无可用的失败截图")
        return FileResponse(
            path=shot_path,
            media_type="image/png",
            headers={"Cache-Control": "no-store"},
        )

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
    uvicorn.run(app, host=HOST, port=PORT, workers=1)
