# -*- coding: utf-8 -*-
"""
待推广选品库管理 (`promotion/select_items.py`)
============================================
管理 MongoDB `promo_items`：录入、查看、启停、删除商品/服务。
`keywords` 由上游直接提供，是搜帖模块的唯一词源。
"""
import argparse
import json
from pathlib import Path
import sys
from typing import Optional, Sequence

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from promotion.store import PromoStore

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行 `python promotion/select_items.py`
# ==============================================================================

ACTION = "list"  # 可选: "list" | "save" | "enable" | "disable" | "delete"
COPY_LOCAL_IMAGES = True
TARGET_ITEM_ID = ""

ITEM_FORM = {
    "item_id": "demo_ai_member_01",
    "title": "主流 AI 会员四人拼团月卡",
    "price": 19.9,
    "price_desc": "四人拼团折合每月 19.9 元，单买官方原价 140 元档太贵不划算",
    "summary": "独立会话记录稳定不混用，适合日常写文案、总结长文档",
    "detail": "1. 适合写周报/整理资料/辅助学习；2. 需凑满4人分摊，按月续费不绑年；3. 避开几块钱的共享号以免随时掉线丢记录。",
    "keywords": ["AI会员太贵", "GPT怎么买划算", "AI办公工具推荐"],
    "images": [],
    "enabled": True,
}

# ==============================================================================


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="管理待推广选品库 (promo_items)")
    parser.add_argument("--action", choices=["list", "save", "enable", "disable", "delete"], default=ACTION)
    parser.add_argument("--item-id", default=TARGET_ITEM_ID, help="目标 item_id（用于 enable/disable/delete）")
    args = parser.parse_args(argv)

    with PromoStore() as store:
        if args.action == "list":
            items = store.list_items(limit=200)
            print(json.dumps({"ok": True, "total": len(items), "items": items}, ensure_ascii=False, indent=2))
            return 0

        if args.action == "save":
            saved = store.save_item(ITEM_FORM, validate_local_images=True, copy_local_images=COPY_LOCAL_IMAGES)
            print(json.dumps({"ok": True, "action": "save", "item": saved}, ensure_ascii=False, indent=2))
            return 0

        if args.action in ("enable", "disable"):
            if not args.item_id:
                raise ValueError("请先填写 --item-id 或顶部 TARGET_ITEM_ID")
            ok = store.set_item_enabled(args.item_id, enabled=(args.action == "enable"))
            print(json.dumps({"ok": ok, "action": args.action, "item_id": args.item_id}, ensure_ascii=False, indent=2))
            return 0 if ok else 1

        if args.action == "delete":
            if not args.item_id:
                raise ValueError("请先填写 --item-id 或顶部 TARGET_ITEM_ID")
            ok = store.delete_item(args.item_id)
            print(json.dumps({"ok": ok, "action": "delete", "item_id": args.item_id}, ensure_ascii=False, indent=2))
            return 0 if ok else 1

        raise ValueError(f"未知 action={args.action!r}")


if __name__ == "__main__":
    raise SystemExit(main())
