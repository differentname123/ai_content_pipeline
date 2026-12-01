# -*- coding: utf-8 -*-
"""
Google 核验服务专用独立代理守护与节点测活工具 (`google_login/proxy_manager.py`)。

设计目的：
- 从指定 Clash 订阅文件中仅提取需要的节点，使用本机已有 Clash 内核在独立本地端口
  （默认 `127.0.0.1:17890`）启动隔离代理实例，避免影响宿主机日常代理与海外 AI 工具。
- 自动绑定真实物理网卡（绕开 Clash for Windows 的 TUN 虚拟网卡），防止双层代理套娃；
  若节点或配置文件异常直接显式报错，绝不静默回退走日常 7890 代理。
"""
import argparse
import concurrent.futures
import copy
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
import urllib.parse
import urllib.request
import yaml

if sys.platform == "win32":
    import winreg
else:  # pragma: no cover - non-Windows fallback
    winreg = None

DEFAULT_CLASH_EXE = Path(r"D:\edge\Win2011\resources\static\files\win\x64\clash-win64.exe")
DEFAULT_CLASH_MMDB = Path.home() / ".config" / "clash" / "Country.mmdb"
DEFAULT_PROXY_PROFILE = Path.home() / ".config" / "clash" / "profiles" / "1796119085275.yml"
DEFAULT_PROXY_WORK_DIR = Path(__file__).resolve().parent / "proxy"
DEFAULT_PROXY_PORT = 17890

_INFO_NODE_HINTS = ("剩余流量", "套餐到期", "建议：", "官网", "到期", "流量重置", "失联")
_VIRTUAL_NIC_HINTS = (
    "clash",
    "tun",
    "tap",
    "wintun",
    "vethernet",
    "hyper-v",
    "loopback",
    "vmware",
    "virtual",
    "bluetooth",
    "tailscale",
    "zerotier",
    "wsl",
    "wireguard",
)
_HEALTH_CHECK_URL = "https://www.gstatic.com/generate_204"


def _is_virtual_nic(name: str, desc: str = "") -> bool:
    """判断网卡名或描述是否属于虚拟网卡/VPN 隧道（用于绕开 Clash TUN）。"""
    combined = f"{name} {desc}".lower()
    return any(hint in combined for hint in _VIRTUAL_NIC_HINTS)


def detect_physical_interface() -> str:
    """自动识别当前在线的真实物理出口网卡（优先有线网卡，其次无线网卡）。"""
    if sys.platform != "win32":
        return ""
    try:
        ps_cmd = (
            "[Console]::OutputEncoding = [System.Text.Encoding]::UTF8; "
            "Get-NetAdapter | Where-Object { $_.Status -eq 'Up' } | "
            "Select-Object Name, InterfaceDescription | ConvertTo-Json -Compress"
        )
        res = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps_cmd],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        if res.returncode != 0 or not res.stdout.strip():
            return ""
        raw = json.loads(res.stdout.strip())
        items = raw if isinstance(raw, list) else ([raw] if isinstance(raw, dict) else [])
        physical: List[Tuple[int, str]] = []
        for item in items:
            name = str(item.get("Name") or "").strip()
            desc = str(item.get("InterfaceDescription") or "").strip()
            if not name or _is_virtual_nic(name, desc):
                continue
            low = f"{name} {desc}".lower()
            # 有线网卡优先级最高，其次 Wi-Fi，其他物理网卡排后
            prio = 0 if ("以太网" in name or "ethernet" in low) else (1 if ("wi-fi" in low or "wlan" in low) else 2)
            physical.append((prio, name))
        if not physical:
            return ""
        physical.sort(key=lambda pair: pair[0])
        return physical[0][1]
    except Exception:
        return ""


def load_profile_proxies(profile_path: Path) -> List[Dict[str, Any]]:
    """从 Clash 订阅 YAML 读取全部真实代理节点，剔除机场状态/公告占位项。"""
    path = Path(profile_path)
    if not path.is_file():
        raise FileNotFoundError(f"未找到专用代理订阅文件: {path}")
    doc = yaml.safe_load(path.read_text(encoding="utf-8", errors="replace")) or {}
    raw_proxies = doc.get("proxies") if isinstance(doc, dict) else None
    if not isinstance(raw_proxies, list):
        raise ValueError(f"订阅文件格式无效，缺少 proxies 节点列表: {path}")

    real_proxies: List[Dict[str, Any]] = []
    for item in raw_proxies:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        if any(hint in name for hint in _INFO_NODE_HINTS):
            continue
        real_proxies.append(copy.deepcopy(item))
    return real_proxies


def select_profile_proxies(
    proxies: Sequence[Dict[str, Any]],
    primary: str,
    fallbacks: Sequence[str] = (),
) -> List[Dict[str, Any]]:
    """按 [主节点, *备用节点] 顺序匹配真实节点（先精确匹配，再不区分大小写子串匹配并去重）。"""
    selected: List[Dict[str, Any]] = []
    seen_names: set[str] = set()

    queries = [str(q or "").strip() for q in (primary, *fallbacks) if str(q or "").strip()]
    for query in queries:
        q_low = query.lower()
        exact = [p for p in proxies if str(p.get("name") or "").strip() == query]
        candidates = exact if exact else [p for p in proxies if q_low in str(p.get("name") or "").lower()]
        for cand in candidates:
            actual_name = str(cand.get("name") or "").strip()
            if actual_name and actual_name not in seen_names:
                seen_names.add(actual_name)
                selected.append(copy.deepcopy(cand))

    if not selected:
        sample = [str(p.get("name") or "") for p in list(proxies)[:8]]
        raise ValueError(
            f"在订阅节点中未匹配到指定节点 (primary={primary!r}, fallbacks={list(fallbacks)!r})；"
            f"示例可用节点: {sample}"
        )
    return selected


def build_runtime_clash_config(
    selected_proxies: Sequence[Dict[str, Any]],
    *,
    listen_port: int = DEFAULT_PROXY_PORT,
    interface_name: str = "",
    external_controller: str = "",
    log_level: str = "warning",
) -> Dict[str, Any]:
    """生成最小化独立运行的 Clash 配置，绑定本地回环端口并隔离 DNS 与物理出口。"""
    if not selected_proxies:
        raise ValueError("selected_proxies 不能为空")

    proxy_list = [copy.deepcopy(p) for p in selected_proxies]
    names = [str(p["name"]) for p in proxy_list]
    if len(names) >= 2:
        group = {
            "name": "VerifyProxy",
            "type": "fallback",
            "url": _HEALTH_CHECK_URL,
            "interval": 30,
            "lazy": False,
            "proxies": names,
        }
    else:
        group = {
            "name": "VerifyProxy",
            "type": "select",
            "proxies": names,
        }

    cfg: Dict[str, Any] = {
        "mixed-port": int(listen_port),
        "bind-address": "127.0.0.1",
        "allow-lan": False,
        "mode": "rule",
        "log-level": log_level,
        "dns": {
            "enable": True,
            "ipv6": False,
            "nameserver": ["223.5.5.5", "119.29.29.29", "114.114.114.114"],
        },
        "proxies": proxy_list,
        "proxy-groups": [group],
        "rules": [
            "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
            "MATCH,VerifyProxy",
        ],
    }
    if external_controller:
        cfg["external-controller"] = str(external_controller).strip()
    if interface_name:
        cfg["interface-name"] = str(interface_name).strip()
    return cfg


def probe_proxy_connectivity(
    proxy_url: Optional[str],
    *,
    timeout_sec: float = 3.0,
) -> Tuple[bool, int, str]:
    """探测指定代理（或直连）访问 Google 连通性检查端点的可用性与耗时。"""
    clean_proxy = str(proxy_url or "").strip()
    handlers = (
        urllib.request.ProxyHandler({"http": clean_proxy, "https": clean_proxy})
        if clean_proxy
        else urllib.request.ProxyHandler({})
    )
    opener = urllib.request.build_opener(handlers)
    t0 = time.monotonic()
    try:
        resp = opener.open(_HEALTH_CHECK_URL, timeout=max(0.5, float(timeout_sec)))
        ms = int((time.monotonic() - t0) * 1000)
        ok = 200 <= getattr(resp, "status", 0) < 400
        return ok, ms, "" if ok else f"HTTP {getattr(resp, 'status', 0)}"
    except Exception as exc:
        return False, -1, str(exc)


def make_cached_proxy_checker(
    proxy_url: Optional[str],
    *,
    timeout_sec: float = 3.0,
    healthy_ttl_sec: float = 5.0,
    unhealthy_ttl_sec: float = 8.0,
) -> Callable[[], Tuple[bool, str]]:
    """构造带短时缓存与冷却自愈能力的代理可用性检查函数。"""
    lock = threading.Lock()
    state: Dict[str, Any] = {"ts": 0.0, "ok": False, "err": ""}

    def _check() -> Tuple[bool, str]:
        with lock:
            now = time.monotonic()
            ts = float(state["ts"])
            if ts > 0.0:
                ttl = healthy_ttl_sec if state["ok"] else unhealthy_ttl_sec
                if (now - ts) < max(0.0, float(ttl)):
                    return bool(state["ok"]), str(state["err"])
            ok, _ms, err = probe_proxy_connectivity(proxy_url, timeout_sec=timeout_sec)
            state["ts"] = time.monotonic()
            state["ok"] = bool(ok)
            state["err"] = str(err or "")
            return bool(ok), str(err or "")

    return _check


def get_windows_system_proxy_conflict(
    target_proxy_url: Optional[str],
    *,
    read_registry_fn: Optional[Callable[[], Tuple[int, str]]] = None,
) -> str:
    """只读检测 Windows 系统代理是否占用了指定专用端口（防止其他浏览器/脚本偷跑流量）。"""
    clean_url = str(target_proxy_url or "").strip()
    if not clean_url:
        return ""
    parsed = urllib.parse.urlparse(clean_url if "://" in clean_url else f"http://{clean_url}")
    target_port = parsed.port
    if not target_port:
        return ""

    if read_registry_fn is not None:
        proxy_enable, proxy_server = read_registry_fn()
    else:
        if sys.platform != "win32" or winreg is None:
            return ""
        try:
            with winreg.OpenKey(
                winreg.HKEY_CURRENT_USER,
                r"Software\Microsoft\Windows\CurrentVersion\Internet Settings",
            ) as key:
                proxy_enable, _ = winreg.QueryValueEx(key, "ProxyEnable")
                proxy_server, _ = winreg.QueryValueEx(key, "ProxyServer")
        except OSError:
            return ""

    if int(proxy_enable or 0) != 1:
        return ""
    srv_text = str(proxy_server or "").strip()
    if f":{target_port}" in srv_text:
        return (
            f"检测到 Windows「系统代理」当前仍指向 {srv_text}，本机其他浏览器/软件会共用该代理并消耗流量！"
            f"请在代理客户端里关闭「系统代理」与「允许局域网」，仅保留本服务专用 http://127.0.0.1:{target_port}。"
        )
    return ""


class DedicatedProxySupervisor:
    """随核验主服务启停的独立 Clash 代理守护器（Fail-Closed，不回退宿主机日常代理）。"""

    def __init__(
        self,
        *,
        clash_exe: Path = DEFAULT_CLASH_EXE,
        profile_path: Path = DEFAULT_PROXY_PROFILE,
        primary_node: str = "香港04",
        fallback_nodes: Sequence[str] = (),
        listen_port: int = DEFAULT_PROXY_PORT,
        interface_name: str = "auto",
        work_dir: Path = DEFAULT_PROXY_WORK_DIR,
        mmdb_source: Path = DEFAULT_CLASH_MMDB,
        restart_delay_sec: float = 3.0,
        popen_fn: Optional[Callable[..., Any]] = None,
        run_fn: Optional[Callable[..., Any]] = None,
        interface_detector: Optional[Callable[[], str]] = None,
    ) -> None:
        self.clash_exe = Path(clash_exe)
        self.profile_path = Path(profile_path)
        self.primary_node = str(primary_node or "").strip()
        self.fallback_nodes = [str(n or "").strip() for n in fallback_nodes if str(n or "").strip()]
        self.listen_port = int(listen_port)
        self.interface_name = str(interface_name or "").strip()
        self.work_dir = Path(work_dir)
        self.mmdb_source = Path(mmdb_source) if mmdb_source else None
        self.restart_delay_sec = max(0.2, float(restart_delay_sec))
        self._popen = popen_fn or subprocess.Popen
        self._run = run_fn or subprocess.run
        self._detect_interface = interface_detector or detect_physical_interface

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._proc: Any = None
        self._thread: Optional[threading.Thread] = None
        self._config_path: Optional[Path] = None
        self._selected_node_names: List[str] = []
        self._resolved_interface: str = ""
        self._probe_lock = threading.Lock()
        self._probe_cache: Optional[Tuple[float, bool, str]] = None

    @property
    def proxy_url(self) -> str:
        return f"http://127.0.0.1:{self.listen_port}"

    @property
    def selected_node_names(self) -> List[str]:
        return list(self._selected_node_names)

    @property
    def resolved_interface(self) -> str:
        return self._resolved_interface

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

    def prepare_runtime_config(self) -> Path:
        """提取指定节点、写入隔离运行目录配置并使用 Clash -t 校验语法。"""
        if not self.clash_exe.is_file():
            raise FileNotFoundError(f"未找到 Clash 内核程序: {self.clash_exe}")
        proxies = load_profile_proxies(self.profile_path)
        selected = select_profile_proxies(proxies, self.primary_node, self.fallback_nodes)

        if self.interface_name.lower() == "auto":
            iface = self._detect_interface()
        else:
            iface = self.interface_name

        self.work_dir.mkdir(parents=True, exist_ok=True)
        if self.mmdb_source is not None and self.mmdb_source.is_file():
            target_mmdb = self.work_dir / "Country.mmdb"
            if not target_mmdb.is_file():
                shutil.copy2(self.mmdb_source, target_mmdb)

        cfg = build_runtime_clash_config(
            selected,
            listen_port=self.listen_port,
            interface_name=iface,
        )
        cfg_path = self.work_dir / "runtime_config.yaml"
        cfg_path.write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")

        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0
        check = self._run(
            [str(self.clash_exe), "-t", "-d", str(self.work_dir), "-f", str(cfg_path)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10.0,
            creationflags=creationflags,
        )
        if getattr(check, "returncode", 1) != 0:
            err_detail = (getattr(check, "stderr", "") or getattr(check, "stdout", "") or "").strip()
            raise RuntimeError(f"独立代理配置校验失败: {err_detail or f'code={check.returncode}'}")

        self._config_path = cfg_path
        self._selected_node_names = [str(p["name"]) for p in selected]
        self._resolved_interface = iface
        return cfg_path

    def _wait_port_ready(self, wait_ready_sec: float) -> bool:
        deadline = time.monotonic() + max(0.5, float(wait_ready_sec))
        while time.monotonic() < deadline:
            if self._stop_event.is_set():
                return False
            with self._lock:
                proc = self._proc
            if proc is not None and proc.poll() is not None:
                return False
            try:
                with socket.create_connection(("127.0.0.1", self.listen_port), timeout=0.25):
                    return True
            except OSError:
                time.sleep(0.1)
        return False

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            cfg_path = self._config_path
            if cfg_path is None:
                break
            proc: Any = None
            try:
                creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0
                proc = self._popen(
                    [str(self.clash_exe), "-d", str(self.work_dir), "-f", str(cfg_path)],
                    cwd=str(self.work_dir),
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=creationflags,
                )
            except Exception as exc:
                print(f"[Proxy] 启动独立代理失败: {exc}，{self.restart_delay_sec:.0f}s 后重试...")
                if self._stop_event.wait(timeout=self.restart_delay_sec):
                    break
                continue

            with self._lock:
                if self._stop_event.is_set():
                    self._terminate_proc(proc)
                    break
                self._proc = proc

            try:
                rc = proc.wait()
            except Exception:
                self._terminate_proc(proc)
                rc = proc.poll()

            with self._lock:
                if self._proc is proc:
                    self._proc = None

            if self._stop_event.is_set():
                break
            print(f"[Proxy] 独立代理已退出 (code={rc})，{self.restart_delay_sec:.0f}s 后自动拉起...")
            if self._stop_event.wait(timeout=self.restart_delay_sec):
                break

    def start(self, wait_ready_sec: float = 8.0) -> bool:
        """校验配置、拉起独立 Clash 进程并等待本地端口就绪；失败直接抛异常不静默降级。"""
        with self._probe_lock:
            self._probe_cache = None
        self.prepare_runtime_config()
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return True
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="glogin-proxy-supervisor",
                daemon=True,
            )
            self._thread.start()

        if not self._wait_port_ready(wait_ready_sec):
            self.stop()
            raise RuntimeError(
                f"独立代理未能就绪 (127.0.0.1:{self.listen_port})，请检查端口占用或网卡配置"
            )
        return True

    def probe_connectivity(self, timeout_sec: float = 6.0) -> Tuple[bool, int, str]:
        """探测独立代理到 Google 的端到端连通性与耗时。"""
        ok, ms, err = probe_proxy_connectivity(self.proxy_url, timeout_sec=timeout_sec)
        with self._probe_lock:
            self._probe_cache = (time.monotonic(), ok, err)
        return ok, ms, err

    def check_available(
        self,
        *,
        timeout_sec: float = 3.0,
        healthy_ttl_sec: float = 5.0,
        unhealthy_ttl_sec: float = 8.0,
    ) -> Tuple[bool, str]:
        """供提交入口调用的轻量可用性检查（带短时缓存避免并发重复探测与失败自愈恢复）。"""
        with self._probe_lock:
            cached = self._probe_cache
            if cached is not None:
                ts, prev_ok, prev_err = cached
                ttl = healthy_ttl_sec if prev_ok else unhealthy_ttl_sec
                if (time.monotonic() - ts) < max(0.0, float(ttl)):
                    return prev_ok, prev_err
            ok, _ms, err = probe_proxy_connectivity(self.proxy_url, timeout_sec=timeout_sec)
            self._probe_cache = (time.monotonic(), ok, err)
            return ok, err

    def stop(self) -> None:
        self._stop_event.set()
        with self._probe_lock:
            self._probe_cache = None
        with self._lock:
            proc = self._proc
            self._proc = None
            thread = self._thread
            self._thread = None
        self._terminate_proc(proc)
        if thread is not None and thread.is_alive() and threading.current_thread() is not thread:
            thread.join(timeout=3.0)


def check_profile_nodes(
    *,
    profile_path: Path = DEFAULT_PROXY_PROFILE,
    clash_exe: Path = DEFAULT_CLASH_EXE,
    mmdb_source: Path = DEFAULT_CLASH_MMDB,
    keyword: str = "香港",
    check_all: bool = False,
    timeout_ms: int = 5000,
    test_port: int = 17899,
    ctl_port: int = 19099,
) -> List[Tuple[str, Optional[int]]]:
    """一键测活订阅内指定关键词节点（默认只测香港节点，测完自动清理临时进程）。"""
    if not clash_exe.is_file():
        raise FileNotFoundError(f"未找到 Clash 内核程序: {clash_exe}")
    proxies = load_profile_proxies(profile_path)
    targets = proxies if check_all else [
        p for p in proxies if str(keyword or "").lower() in str(p.get("name") or "").lower()
    ]
    if not targets:
        print(f"未匹配到符合条件 ({'全部' if check_all else keyword}) 的节点。")
        return []

    iface = detect_physical_interface()
    print(f"正在测活 {len(targets)} 个节点（物理出口网卡: {iface or '默认'}，请稍候）...")
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        if mmdb_source.is_file():
            shutil.copy2(mmdb_source, tmp_dir / "Country.mmdb")
        cfg = build_runtime_clash_config(
            targets,
            listen_port=test_port,
            interface_name=iface,
            external_controller=f"127.0.0.1:{ctl_port}",
            log_level="silent",
        )
        cfg["proxy-groups"] = [{"name": "VerifyProxy", "type": "select", "proxies": [str(p["name"]) for p in targets]}]
        cfg_path = tmp_dir / "check.yaml"
        cfg_path.write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")

        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0
        proc = subprocess.Popen(
            [str(clash_exe), "-d", str(tmp_dir), "-f", str(cfg_path)],
            cwd=str(tmp_dir),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        try:
            deadline = time.monotonic() + 8.0
            ready = False
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", ctl_port), timeout=0.2):
                        ready = True
                        break
                except OSError:
                    time.sleep(0.1)
            if not ready:
                raise RuntimeError("测活临时代理未能启动")

            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

            def _probe(proxy_item: Dict[str, Any]) -> Tuple[str, Optional[int]]:
                name = str(proxy_item["name"])
                qname = urllib.parse.quote(name, safe="")
                url = (
                    f"http://127.0.0.1:{ctl_port}/proxies/{qname}/delay"
                    f"?timeout={int(timeout_ms)}&url={urllib.parse.quote(_HEALTH_CHECK_URL, safe='')}"
                )
                try:
                    raw = opener.open(url, timeout=(timeout_ms / 1000.0) + 2.0).read().decode("utf-8", "replace")
                    delay = json.loads(raw).get("delay")
                    return name, (int(delay) if delay is not None else None)
                except Exception:
                    return name, None

            with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
                results = list(ex.map(_probe, targets))
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except Exception:
                proc.kill()

    alive = sorted([r for r in results if r[1] is not None], key=lambda item: int(item[1] or 0))
    dead = [r for r in results if r[1] is None]
    print(f"=== 测活结果：可用 {len(alive)} / {len(results)} 个 ===")
    for name, delay in alive:
        print(f"  [可用] {delay:4d}ms | {name}")
    for name, _ in dead:
        print(f"  [不可用] ---- | {name}")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Google 核验服务独立代理与节点测活工具")
    parser.add_argument("--check", action="store_true", help="测活订阅中节点可用性（默认仅测香港节点）")
    parser.add_argument("--filter", type=str, default="香港", help="测活关键词过滤（默认：香港）")
    parser.add_argument("--all", action="store_true", help="测活订阅中全部节点")
    parser.add_argument("--profile", type=Path, default=DEFAULT_PROXY_PROFILE, help="指定 Clash 订阅 YAML 路径")
    cli_args = parser.parse_args()

    check_profile_nodes(
        profile_path=cli_args.profile,
        keyword=cli_args.filter,
        check_all=bool(cli_args.all),
    )
