# -*- coding: utf-8 -*-
"""
模块一：独立待推广商品 / 服务选品台 (`promotion/select_items.py`)
==================================================================
无需任何命令行参数，直接修改下方配置区运行本文件即可管理待推广标的。
实体好物、AI 会员/虚拟服务、课程资料均按同一结构存入本机 MongoDB `promo_items`。
"""
import json
from pathlib import Path
import sys

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from promotion.item_manager import ItemManager
from promotion.store import PromoStore

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行 `python promotion/select_items.py`
# ==============================================================================

# 可选动作: "list" | "save" | "enable" | "disable" | "delete"
ACTION = "list"

# 若填入本地配图路径，是否自动归档复制到 promotion/data/item_images/ 下防止原图丢失
COPY_LOCAL_IMAGES = True

# ACTION = "save" 时填写下方标的表单（实体商品、虚拟会员写法完全相同）
ITEM_FORM = {
    "item_id": "demo_ai_member_01",
    "title": "主流 AI 会员四人拼团月卡",
    "price": 19.9,
    "price_desc": "四人拼团折合每月 19.9 元，单买官方原价 140 元档太贵不划算",
    "summary": "独立会话记录稳定不混用，适合日常写文案、总结长文档",
    "detail": "1. 适合写周报/整理资料/辅助学习；2. 需凑满4人分摊，按月续费不绑年；3. 避开几块钱的共享号以免随时掉线丢记录。",
    "keywords": ["AI会员太贵", "GPT怎么买划算", "AI办公工具推荐"],
    "images": [],
    "tags": ["虚拟服务", "AI工具"],
    "enabled": True,
}

# 实体商品参考写法：
# ITEM_FORM = {
#     "item_id": "vinda_tissue_24",
#     "title": "维达超韧抽纸 3层100抽 24包整箱",
#     "price": 29.9,
#     "price_desc": "领首页暗券后拍2件实付29.9元共24包，折合每包1.24元",
#     "summary": "大牌家用抽纸囤货价",
#     "detail": "1. 先在首页领隐藏满减券；2. 加购2件一起结算；3. 限领1张。",
#     "keywords": ["维达抽纸好价", "家用抽纸囤货推荐"],
#     "images": [r"W:\your_folder\vinda.png"],
#     "tags": ["日用百货", "抽纸"],
#     "enabled": True,
# }

# ACTION = "enable" / "disable" / "delete" 时填目标 item_id
TARGET_ITEM_ID = ""

# ==============================================================================


def main() -> int:
    with PromoStore() as store:
        manager = ItemManager(store)

        if ACTION == "list":
            items = manager.list_items(limit=200)
            print(json.dumps({"ok": True, "total": len(items), "items": [i.to_dict() for i in items]}, ensure_ascii=False, indent=2))
            return 0

        if ACTION == "save":
            saved = manager.save_item(ITEM_FORM, validate_local_images=True, copy_local_images=COPY_LOCAL_IMAGES)
            print(json.dumps({"ok": True, "action": "save", "item": saved.to_dict()}, ensure_ascii=False, indent=2))
            return 0

        if ACTION in ("enable", "disable"):
            if not TARGET_ITEM_ID:
                raise ValueError("请先在顶部填写 TARGET_ITEM_ID")
            ok = manager.set_enabled(TARGET_ITEM_ID, enabled=(ACTION == "enable"))
            print(json.dumps({"ok": ok, "action": ACTION, "item_id": TARGET_ITEM_ID}, ensure_ascii=False, indent=2))
            return 0 if ok else 1

        if ACTION == "delete":
            if not TARGET_ITEM_ID:
                raise ValueError("请先在顶部填写 TARGET_ITEM_ID")
            ok = manager.delete_item(TARGET_ITEM_ID)
            print(json.dumps({"ok": ok, "action": "delete", "item_id": TARGET_ITEM_ID}, ensure_ascii=False, indent=2))
            return 0 if ok else 1

        raise ValueError(f"未知 ACTION={ACTION!r}，可选: list/save/enable/disable/delete")


if __name__ == "__main__":
    raise SystemExit(main())
