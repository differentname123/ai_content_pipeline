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
    "item_id": "site_easyeverything_shop",
    "title": "「内部捡漏」淘宝/京东/拼多多隐藏券查价 & 拼多多多人团互助网站",
    "price": None,
    "price_desc": "完全免费使用，无需登录即可查券领券，跳转官方平台下单无任何额外收费或加价",
    "summary": "支持粘贴淘宝、京东、拼多多商品链接或口令一键查普通页面刷不到的隐藏大券与实时捡漏低价，并提供拼多多多人团/仅差1人互助广场，免登录、直跳官方店铺付款。",
    "detail": "网站名称：内部捡漏（入口：https://www.shop.easyeverything.cn/）。核心能力：1. 查隐藏券与实时捡漏：覆盖拼多多、淘宝/天猫、京东三大平台，可搜商品或直接粘贴商品链接/口令查隐藏大额券与实时低价爆料（涵盖日用百货、零食饮料、美妆个护、数码等官方好店/旗舰店），附省钱凑单攻略并支持用户点「能买到/买不到」核价纠偏；2. 拼多多多人团互助（/group_help）：专治拼多多2人团/多人团差1人凑不齐又不想打扰亲友的痛点，支持上传拼多多官方邀请海报自动识别发团或发口令凑团，也可在「仅差1人」区直接参团；3. 使用门槛与安全边界：免登录即可直接查券领券，下单全部跳转淘宝/京东/拼多多官方页面由原店铺付款发货，网站本身不经手交易资金、不抬高商品售价；注意隐藏券与捡漏价随时可能领完失效，最终到手价以官方平台结算页为准。",
    "keywords": ["拼多多多人团差一人", "拼多多拼单互助", "淘宝隐藏优惠券怎么查", "京东隐藏优惠券", "网购怎么查隐藏券"],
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
