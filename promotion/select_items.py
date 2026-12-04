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
    "title": "「内部捡漏」全网实时好价爆料 & 拼多多多人团互助网站",
    "price": None,
    "price_desc": "完全免费使用，无需登录即可浏览实时好价爆料并直跳官方店铺下单，无任何额外收费或加价",
    "summary": "专注淘宝、京东、拼多多全网实时好价爆料与真正低价捡漏（日用百货、零食饮料、美妆数码等官方好店），同时提供拼多多多人团/仅差1人互助广场，免登录、直跳官方店铺付款。",
    "detail": "网站名称：内部捡漏（入口：https://www.shop.easyeverything.cn/）。核心能力：1. 全网实时好价爆料与真低价捡漏：覆盖拼多多、淘宝/天猫、京东三大平台，持续实时更新真正划算的低价商品与大额优惠爆料（涵盖日用百货、零食饮料、美妆个护、数码等官方好店/旗舰店），附到手价拆解与凑单方式，并支持用户点「能买到/买不到」实时核价纠偏（不含返利模式）；2. 拼多多多人团互助（/group_help）：专治拼多多2人团/多人团差1人凑不齐又不想打扰亲友的痛点，支持上传拼多多官方邀请海报自动识别发团或发口令凑团，也可在「仅差1人」区直接参团；3. 使用门槛与安全边界：免登录即可直接看爆料领优惠，下单全部跳转淘宝/京东/拼多多官方页面由原店铺付款发货，网站本身不经手交易资金、不抬高商品售价；注意实时好价与优惠随时可能抢完失效，最终到手价以官方平台结算页为准。",
    "keywords": ["多人团", "三人团", "好价", "神价", "薅羊毛"],
    "comment_templates": [
        # 场景一：拼多多多人团 / 2人团 / 3人团 / 差1人凑单
        {"id": "tpl_group_1", "scene": "拼多多多人团/差1人互助", "text": "现在都已经有这种互拼的网站了呀，我自己都在用"},
        {"id": "tpl_group_2", "scene": "拼多多多人团/差1人互助", "text": "我最近都在一个互拼网站凑团，不用老打扰朋友了"},
        {"id": "tpl_group_3", "scene": "拼多多多人团/差1人互助", "text": "差一人的话我都是丢互拼网站上，一般很快能凑齐"},
        {"id": "tpl_group_4", "scene": "拼多多多人团/差1人互助", "text": "别在这干等啦，我都在互拼网站凑，省事多了"},
        {"id": "tpl_group_5", "scene": "拼多多多人团/差1人互助", "text": "我之前也老凑不齐，后来用个互拼网站，发上去挺快的"},
        {"id": "tpl_group_6", "scene": "拼多多多人团/差1人互助", "text": "现在有专门拼多人团的网站，我用好几次都挺顺的"},
        # 场景二：全网实时好价爆料 / 真正低价捡漏优惠
        {"id": "tpl_deal_1", "scene": "全网实时好价爆料/真低价", "text": "我现在买东西前都会刷个好价爆料网站，真挺便宜的"},
        {"id": "tpl_deal_2", "scene": "全网实时好价爆料/真低价", "text": "我最近都在一个实时爆料网站蹲好价，捡过好几次漏了"},
        {"id": "tpl_deal_3", "scene": "全网实时好价爆料/真低价", "text": "其实有个专门发实时好价的网站，我每天都会顺手刷"},
        {"id": "tpl_deal_4", "scene": "全网实时好价爆料/真低价", "text": "我平时囤日用品都在一个好价网站看，比直接买省不少"},
        {"id": "tpl_deal_5", "scene": "全网实时好价爆料/真低价", "text": "现在有专门放实时真低价的网站了呀，我自己一直在看"},
        {"id": "tpl_deal_6", "scene": "全网实时好价爆料/真低价", "text": "我懒得自己到处比价，平时就刷个实时好价网站捡漏"},
        {"id": "tpl_deal_7", "scene": "全网实时好价爆料/真低价", "text": "有个实时爆料真优惠的网站挺实在的，我都捡好几回漏了"},
        {"id": "tpl_deal_8", "scene": "全网实时好价爆料/真低价", "text": "不用老原价买呀，我现在都是去个好价网站蹲漏"},
    ],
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
