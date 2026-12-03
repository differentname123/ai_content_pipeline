# -*- coding: utf-8 -*-
"""
推广动作平台适配抽象与注册中心 (`promotion/platform_actions.py`)。
==================================================================
将「发评、登录检查、第三方公开验存」封装为可插拔的平台适配能力：
- 当前内建 `XhsPromoAdapter`（注册标识 `"xiaohongshu"`，同时兼容 `"xhs"` 别名），直接复用 `platforms/xhs_actions.py:XhsClient`；
- 后续接入知乎、抖音等平台回复动作只需新增一个适配器并注册，零改动调度器与观测者。
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Type

from platforms.xhs_actions import XhsClient, build_xhs_note_url, parse_xhs_note_url


@dataclass(frozen=True)
class PromoPlatformCapabilities:
    supports_post_reply: bool = True
    supports_comment_reply: bool = True
    supports_image_reply: bool = False
    supports_public_verify: bool = True


class PromoPlatformAdapter(ABC):
    platform_code: str = ""
    capabilities: PromoPlatformCapabilities = PromoPlatformCapabilities()

    @abstractmethod
    def open_for_login(self, user_data_dir: str, timeout_sec: float = 180.0) -> Dict[str, Any]:
        """打开有头浏览器人工扫码登录。"""

    @abstractmethod
    def check_account_status(self, user_data_dir: str, headless: bool = True) -> Dict[str, Any]:
        """检测指定浏览器目录当前登录态与风控态。"""

    @abstractmethod
    def send_reply(
        self,
        post_url: str,
        text: str,
        user_data_dir: str,
        *,
        post_id: str = "",
        platform_extra: Optional[Dict[str, Any]] = None,
        reply_to_comment_id: str = "",
        image_paths: Optional[List[str]] = None,
        dry_run: bool = False,
        headless: bool = False,
    ) -> Dict[str, Any]:
        """发送主评论或回复指定评论。"""

    @abstractmethod
    def verify_reply_visible(
        self,
        post_url: str,
        *,
        post_id: str = "",
        platform_extra: Optional[Dict[str, Any]] = None,
        comment_id: str = "",
        expected_text: str = "",
        viewer_user_data_dir: str = "",
        max_comments: int = 30,
        headless: bool = True,
    ) -> Dict[str, Any]:
        """第三方视角验证已发评论是否公开可见。"""


class XhsPromoAdapter(PromoPlatformAdapter):
    """小红书推广动作适配器（直接复用 `XhsClient`，不重复实现浏览器协议）。"""

    platform_code = "xiaohongshu"
    capabilities = PromoPlatformCapabilities(
        supports_post_reply=True,
        supports_comment_reply=True,
        supports_image_reply=False,
        supports_public_verify=True,
    )

    def __init__(self, client: Optional[XhsClient] = None) -> None:
        self.client = client or XhsClient()

    @staticmethod
    def _resolve_note_url(
        post_url: str,
        post_id: str = "",
        platform_extra: Optional[Dict[str, Any]] = None,
    ) -> str:
        raw_url = str(post_url or "").strip()
        extra = platform_extra or {}
        uid_id, uid_tok, uid_src = parse_xhs_note_url(raw_url)
        nid = str(post_id or uid_id).strip()
        tok = str(extra.get("xsec_token") or uid_tok).strip()
        src = str(extra.get("xsec_source") or uid_src or "pc_search").strip()
        if raw_url.startswith("http") and ("xsec_token=" in raw_url or not tok):
            return raw_url
        if nid:
            return build_xhs_note_url(nid, xsec_token=tok, xsec_source=src)
        return raw_url

    def open_for_login(self, user_data_dir: str, timeout_sec: float = 180.0) -> Dict[str, Any]:
        return self.client.open_for_login(user_data_dir, timeout_sec=timeout_sec)

    def check_account_status(self, user_data_dir: str, headless: bool = True) -> Dict[str, Any]:
        return self.client.check_account_status(user_data_dir, headless=headless)

    def send_reply(
        self,
        post_url: str,
        text: str,
        user_data_dir: str,
        *,
        post_id: str = "",
        platform_extra: Optional[Dict[str, Any]] = None,
        reply_to_comment_id: str = "",
        image_paths: Optional[List[str]] = None,
        dry_run: bool = False,
        headless: bool = False,
    ) -> Dict[str, Any]:
        target_url = self._resolve_note_url(post_url, post_id=post_id, platform_extra=platform_extra)
        return self.client.post_comment(
            target_url,
            text,
            user_data_dir,
            reply_to_comment_id=reply_to_comment_id,
            image_paths=image_paths,
            dry_run=dry_run,
            headless=headless,
        )

    def verify_reply_visible(
        self,
        post_url: str,
        *,
        post_id: str = "",
        platform_extra: Optional[Dict[str, Any]] = None,
        comment_id: str = "",
        expected_text: str = "",
        viewer_user_data_dir: str = "",
        max_comments: int = 30,
        headless: bool = True,
    ) -> Dict[str, Any]:
        target_url = self._resolve_note_url(post_url, post_id=post_id, platform_extra=platform_extra)
        return self.client.verify_comment_visible(
            target_url,
            comment_id=comment_id,
            expected_text=expected_text,
            viewer_user_data_dir=viewer_user_data_dir,
            max_comments=max_comments,
            headless=headless,
        )


_PROMO_ADAPTERS: Dict[str, Type[PromoPlatformAdapter]] = {
    "xiaohongshu": XhsPromoAdapter,
}
_PLATFORM_ALIASES: Dict[str, str] = {
    "xhs": "xiaohongshu",
}


def canonical_promo_platform(platform: str) -> str:
    key = str(platform or "").strip().lower()
    return _PLATFORM_ALIASES.get(key, key)


def register_promo_platform(platform: str, adapter_cls: Type[PromoPlatformAdapter]) -> None:
    key = canonical_promo_platform(platform)
    if not key:
        raise ValueError("platform 名称不能为空")
    _PROMO_ADAPTERS[key] = adapter_cls


def get_promo_platform(platform: str) -> PromoPlatformAdapter:
    key = canonical_promo_platform(platform)
    cls = _PROMO_ADAPTERS.get(key)
    if cls is None:
        supported = ", ".join(sorted(_PROMO_ADAPTERS)) or "无"
        raise ValueError(f"暂未实现推广发送平台 `{platform}`（当前已注册: {supported}）")
    return cls()


def list_promo_platforms() -> List[str]:
    return sorted(_PROMO_ADAPTERS)
