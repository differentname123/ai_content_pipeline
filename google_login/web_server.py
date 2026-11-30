# -*- coding: utf-8 -*-
"""
Google 安全核验通道 Web 服务 (`google_login/web_server.py`)。

白名单展示策略由后端严格强制执行（不暴露底层实现与本地目录）：
- 默认仅返回简短文字进度；
- 仅 `need_captcha` 才开放实时验证画面与点击转发；
- `need_phone` / `need_sms_code` 仅要求前端输入手机号或短信验证码，不暴露页面画面；
- 失败时返回中文原因与问题现场 PNG 截图。
"""
from pathlib import Path
import socket
import sys
import threading
from typing import Any, Callable, Dict, List, Optional
import uuid

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, Response
from pydantic import BaseModel
import uvicorn

from google_login.login import (
    DEFAULT_PROFILE_BASE_DIR,
    LoginInteractionController,
    get_account_profile_dir,
    login_google_account,
)

# ==============================================================================
# 常用服务配置（直接修改此处常量即可，无需命令行参数）
# ==============================================================================
VALID_ACCESS_KEYS = {"123"}
PROFILE_BASE_DIR = DEFAULT_PROFILE_BASE_DIR
PROXY: Optional[str] = None  # None=使用 config/config.json 默认代理；""=直连
HOST = "0.0.0.0"
PORT = 8088
MAX_STORED_TASKS = 100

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
    """管理登录任务生命周期与白名单交互控制器。"""

    def __init__(
        self,
        *,
        valid_access_keys: Optional[set] = None,
        profile_base_dir: str = PROFILE_BASE_DIR,
        proxy: Optional[str] = PROXY,
        task_runner: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.valid_access_keys = set(valid_access_keys or VALID_ACCESS_KEYS)
        self.profile_base_dir = profile_base_dir
        self.proxy = proxy
        self._task_runner = task_runner or login_google_account
        self._lock = threading.Lock()
        self._tasks: Dict[str, LoginInteractionController] = {}
        self._order: list = []

    def create_task(self, req: CreateTaskRequest) -> str:
        if str(req.access_key or "").strip() not in self.valid_access_keys:
            raise HTTPException(status_code=403, detail="访问密钥错误，请输入正确的密钥")

        clean_email = str(req.email or "").strip()
        clean_password = str(req.password or "").strip()
        if not clean_email or "@" not in clean_email:
            raise HTTPException(status_code=400, detail="请输入有效的 Google 账号邮箱")
        if not clean_password:
            raise HTTPException(status_code=400, detail="请输入 Google 登录密码")

        profile_dir = get_account_profile_dir(clean_email, self.profile_base_dir)
        controller = LoginInteractionController(clean_email, profile_dir=profile_dir)
        controller.set_state("queued", "核验请求已受理，正在分配高信誉通道...")
        task_id = uuid.uuid4().hex

        with self._lock:
            self._tasks[task_id] = controller
            self._order.append(task_id)
            while len(self._order) > MAX_STORED_TASKS:
                oldest = self._order.pop(0)
                old_ctrl = self._tasks.get(oldest)
                if old_ctrl and old_ctrl.snapshot().get("state") in ("success", "failed"):
                    self._tasks.pop(oldest, None)

        def _worker() -> None:
            self._task_runner(
                email=clean_email,
                password=clean_password,
                totp_secret=str(req.totp_secret or "").strip(),
                profile_base_dir=self.profile_base_dir,
                proxy=self.proxy,
                controller=controller,
            )

        threading.Thread(target=_worker, daemon=True, name=f"glogin-{task_id[:8]}").start()
        return task_id

    def get_controller(self, task_id: str) -> LoginInteractionController:
        with self._lock:
            ctrl = self._tasks.get(task_id)
        if ctrl is None:
            raise HTTPException(status_code=404, detail="登录任务不存在或已清理")
        return ctrl


def create_app(task_manager: Optional[LoginTaskManager] = None) -> FastAPI:
    manager = task_manager or LoginTaskManager()
    fastapi_app = FastAPI(title="Google 安全核验通道", version="1.0.0")

    @fastapi_app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        if not STATIC_INDEX_PATH.is_file():
            raise HTTPException(status_code=500, detail="前端页面文件缺失")
        return HTMLResponse(content=STATIC_INDEX_PATH.read_text(encoding="utf-8"))

    @fastapi_app.post("/api/tasks")
    def create_task(req: CreateTaskRequest) -> Dict[str, Any]:
        task_id = manager.create_task(req)
        snap = manager.get_controller(task_id).snapshot()
        return {"task_id": task_id, **snap}

    @fastapi_app.get("/api/tasks/{task_id}")
    def get_task(task_id: str) -> Dict[str, Any]:
        ctrl = manager.get_controller(task_id)
        return {"task_id": task_id, **ctrl.snapshot()}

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
    print(f"本机访问地址: http://127.0.0.1:{PORT}")
    for lan_ip in get_lan_ipv4_addresses():
        print(f"手机/局域网访问地址: http://{lan_ip}:{PORT}")
    uvicorn.run(app, host=HOST, port=PORT)
