# -*- coding: utf-8 -*-
"""
待推广商品 / 服务管理 (`promotion/item_manager.py`)。
======================================================
独立管理 `promo_items`：
- 不区分实体商品、AI 会员等虚拟服务或个人课程，统一结构存储；
- 支持本地配图路径校验与归档复制到 `promotion/data/item_images/<item_id>/`；
- 汇总启用标的的搜索关键词供独立拉取模块使用。
"""
from pathlib import Path
import shutil
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from common.common_utils import PROJECT_ROOT
from promotion.schemas import PromoItem
from promotion.store import PromoStore

DEFAULT_IMAGE_STORE_DIR = PROJECT_ROOT / "promotion" / "data" / "item_images"


class ItemManager:
    """待推广标的库管理器（操作 MongoDB `promo_items`）。"""

    def __init__(
        self,
        store: PromoStore,
        *,
        image_store_dir: Union[str, Path] = DEFAULT_IMAGE_STORE_DIR,
    ) -> None:
        self.store = store
        self.image_store_dir = Path(image_store_dir)

    def _process_images(
        self,
        item_id: str,
        raw_images: Sequence[str],
        *,
        validate_local_images: bool,
        copy_local_images: bool,
    ) -> List[str]:
        out: List[str] = []
        seen: set[str] = set()
        for raw in raw_images:
            val = str(raw or "").strip()
            if not val:
                continue
            if val.lower().startswith(("http://", "https://")):
                if val not in seen:
                    seen.add(val)
                    out.append(val)
                continue

            src_path = Path(val).expanduser().resolve()
            if validate_local_images and not src_path.is_file():
                raise FileNotFoundError(f"商品推广图片不存在: {val}")

            final_path = src_path
            if copy_local_images and src_path.is_file():
                dest_dir = self.image_store_dir / item_id
                dest_dir.mkdir(parents=True, exist_ok=True)
                dest_file = dest_dir / src_path.name
                if src_path != dest_file.resolve():
                    shutil.copy2(src_path, dest_file)
                final_path = dest_file.resolve()

            resolved_str = str(final_path)
            if resolved_str not in seen:
                seen.add(resolved_str)
                out.append(resolved_str)
        return out

    def save_item(
        self,
        item_or_dict: Union[PromoItem, Dict[str, Any]],
        *,
        validate_local_images: bool = True,
        copy_local_images: bool = False,
    ) -> PromoItem:
        item = item_or_dict if isinstance(item_or_dict, PromoItem) else PromoItem.from_dict(item_or_dict)
        if not item.title:
            raise ValueError("商品标题 (title) 不能为空")
        if item.images:
            item.images = self._process_images(
                item.item_id,
                item.images,
                validate_local_images=validate_local_images,
                copy_local_images=copy_local_images,
            )
        return self.store.upsert_item(item)

    def get_item(self, item_id: str) -> Optional[PromoItem]:
        return self.store.get_item(item_id)

    def list_items(
        self,
        *,
        enabled_only: bool = False,
        tag: str = "",
        limit: int = 100,
    ) -> List[PromoItem]:
        return self.store.list_items(enabled_only=enabled_only, tag=tag, limit=limit)

    def set_enabled(self, item_id: str, enabled: bool) -> bool:
        return self.store.set_item_enabled(item_id, enabled)

    def delete_item(self, item_id: str) -> bool:
        return self.store.delete_item(item_id)

    def collect_search_keywords(
        self,
        item_ids: Optional[Sequence[str]] = None,
    ) -> List[Tuple[str, List[str]]]:
        items = self.store.list_items(enabled_only=True, limit=200)
        allowed = {str(x).strip() for x in (item_ids or []) if str(x).strip()}
        kw_map: Dict[str, List[str]] = {}
        ordered_kws: List[str] = []

        for item in items:
            if allowed and item.item_id not in allowed:
                continue
            for kw in item.keywords:
                clean_kw = str(kw or "").strip()
                if not clean_kw:
                    continue
                if clean_kw not in kw_map:
                    kw_map[clean_kw] = []
                    ordered_kws.append(clean_kw)
                if item.item_id not in kw_map[clean_kw]:
                    kw_map[clean_kw].append(item.item_id)

        return [(kw, kw_map[kw]) for kw in ordered_kws]
