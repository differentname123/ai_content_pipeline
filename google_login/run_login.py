# -*- coding: utf-8 -*-
"""
独立 Google 账号安全登录与会话留存入口 (`google_login/run_login.py`)。

直接修改下方 `ACCOUNTS` 列表与配置常量，运行 `python google_login/run_login.py`
即可使用 Patchright + 本机正版有头 Chrome 自动完成邮箱、密码、2FA(TOTP) 登录，
并将每个账号的浏览器数据独立持久化保存至指定目录中。
"""
import argparse
from pathlib import Path
import sys
from typing import List, Optional

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from google_login.account import (
    default_google_session_root,
    parse_account_entries,
)
from google_login.login import (
    GOOGLE_ACCOUNT_VERIFY_URL,
    LoginResult,
    login_google_accounts,
    open_google_profile,
)

# ==============================================================================
# 常用配置区（直接在这里填好账号与留存目录，无需额外命令参数即可直接运行）
# ==============================================================================

# 每个账号独立留存的根目录；实际每个账号会落在 `<PROFILE_BASE_DIR>/<sanitized_email>`
# 在当前 Windows 环境默认落在 W:\temp\google_accounts（与仓库内其它浏览器会话同盘管理），
# 跨平台或无 W:\ 盘时自动回退至 `./browser_sessions/google_accounts`。
PROFILE_BASE_DIR: str = default_google_session_root()

# 是否使用 config/config.json 中的代理（http://127.0.0.1:7890）
USE_PROXY: bool = True

# 可选覆盖代理地址；为 None 时自动读取 config/config.json -> proxy_url
PROXY_OVERRIDE: Optional[str] = None

# 登录成功后是否保持浏览器窗口不关闭，方便人工查看或操作（默认 False 自动关闭并保存会话）
KEEP_BROWSER_OPEN: bool = False

# 遇到图形验证码 / 手机短信等需人工介入的风控页时，是否暂停等待人工在浏览器内完成后自动继续
WAIT_FOR_MANUAL_ON_CHALLENGE: bool = False

# 单账号登录总超时秒数
LOGIN_TIMEOUT_SEC: int = 120

# 账号清单：支持 `邮箱----密码----2FA密钥`（也支持 dict 或多行文本）
ACCOUNTS = [
    "LousteauWeitzel@gmail.com----ersn5o0kedm----37gs lnaz p53x rtyx wxit nvct xehi hodz",
]


def _print_summary(results: List[LoginResult]) -> None:
    print("\n" + "=" * 88)
    print("Google Account Login Summary")
    print("=" * 88)
    for res in results:
        tag = "OK" if res.success else "FAIL"
        print(
            f"[{tag}] email={res.email} | status={res.status} "
            f"| already_logged_in={res.already_logged_in}"
        )
        print(f"     profile_dir : {res.profile_dir}")
        if res.final_url:
            print(f"     final_url   : {res.final_url}")
        print(f"     message     : {res.message}")
        if res.forensics_prefix:
            print(f"     forensics   : {res.forensics_prefix}")
    print("=" * 88)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Safe Google account login with per-account persistent Chrome profiles.")
    parser.add_argument("--base-dir", default=PROFILE_BASE_DIR, help="Root directory for per-account Chrome profiles.")
    parser.add_argument("--no-proxy", action="store_true", help="Disable proxy even if configured.")
    parser.add_argument("--proxy", default=PROXY_OVERRIDE, help="Explicit proxy server URL override.")
    parser.add_argument("--keep-open", action="store_true", default=KEEP_BROWSER_OPEN, help="Keep browser open after login.")
    parser.add_argument(
        "--manual-on-challenge",
        action="store_true",
        default=WAIT_FOR_MANUAL_ON_CHALLENGE,
        help="Wait for manual resolution if CAPTCHA/phone challenge appears.",
    )
    parser.add_argument("--timeout", type=int, default=LOGIN_TIMEOUT_SEC, help="Timeout per account in seconds.")
    parser.add_argument("--open-only", metavar="EMAIL", help="Open an existing persisted profile directory for EMAIL.")
    args = parser.parse_args(argv)

    use_proxy = False if args.no_proxy else USE_PROXY

    if args.open_only:
        open_google_profile(
            args.open_only,
            base_dir=args.base_dir,
            url=GOOGLE_ACCOUNT_VERIFY_URL,
            use_proxy=use_proxy,
            proxy=args.proxy,
        )
        return 0

    parsed_accounts = parse_account_entries(ACCOUNTS)
    if not parsed_accounts:
        print("No accounts configured in ACCOUNTS.")
        return 1

    results = login_google_accounts(
        parsed_accounts,
        base_dir=args.base_dir,
        use_proxy=use_proxy,
        proxy=args.proxy,
        keep_browser_open=bool(args.keep_open),
        wait_for_manual_on_challenge=bool(args.manual_on_challenge),
        timeout_sec=int(args.timeout),
    )
    _print_summary(results)
    return 0 if all(r.success for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
