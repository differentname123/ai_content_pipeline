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
    "title": "「好价商品」公众号：拼多多多人团互助 & 全网实时好价爆料",
    "price": None,
    "price_desc": "完全免费使用，主页置顶笔记已整理完整入口与用法，按引导在微信搜索公众号「好价商品」即可使用拼团互助与查看实时好价爆料，无额外收费或加价",
    "summary": "微信公众号「好价商品」：内置拼多多多人团/仅差1人互助拼团功能，同时提供淘宝、京东、拼多多全网实时好价爆料与真正低价捡漏。",
    "detail": (
        "微信公众号名称：好价商品（已在我方小红书主页第一篇/置顶笔记中做好入口承接）。"
        "核心能力：1. 拼多多多人团互助拼团：专治拼多多2人团/3人团/多人团差1人凑不齐又不想打扰亲友的痛点，"
        "进入后使用拼团功能即可发团或直接凑团；"
        "2. 全网实时好价爆料与真低价捡漏：覆盖拼多多、淘宝/天猫、京东三大平台，"
        "持续更新真正划算的低价商品与大额优惠爆料（涵盖日用百货、零食饮料、美妆个护、数码等官方好店/旗舰店），"
        "下单均跳回官方原店铺付款，不经手交易资金、不抬价。"
        "推广承接纪律：评论区严禁出现网址或微信/绿泡泡/公众号/公重号等站外引流词；"
        "一轮评论绝不提名称；网友追问时一律按追问预制母句引导对方点我方头像看主页第一篇/置顶笔记承接。"
    ),
    "keywords": ["多人团", "三人团", "好价", "神价", "薅羊毛"],
    "comment_templates": [
        # 场景一：拼多多多人团 / 2人团 / 3人团 / 差1人凑单
        {"id": "tpl_group_1", "scene": "拼多多多人团/差1人互助", "text": "现在都有专门互拼的地方了呀，我自己都在用"},
        {"id": "tpl_group_2", "scene": "拼多多多人团/差1人互助", "text": "我最近都在一个专门互拼的号里凑团，不用老打扰朋友了"},
        {"id": "tpl_group_3", "scene": "拼多多多人团/差1人互助", "text": "差一人的话我都是丢专门互拼的地方，一般很快能凑齐"},
        {"id": "tpl_group_4", "scene": "拼多多多人团/差1人互助", "text": "别在这干等啦，我都在专门拼团的号里凑，省事多了"},
        {"id": "tpl_group_5", "scene": "拼多多多人团/差1人互助", "text": "我之前也老凑不齐，后来找了个专门互拼的，发上去挺快的"},
        {"id": "tpl_group_6", "scene": "拼多多多人团/差1人互助", "text": "现在有专门拼多人团的地方，我用好几次都挺顺的"},
        # 场景二：全网实时好价爆料 / 真正低价捡漏优惠
        {"id": "tpl_deal_1", "scene": "全网实时好价爆料/真低价", "text": "我现在买东西前都会刷个专门发好价的号，真挺便宜的"},
        {"id": "tpl_deal_2", "scene": "全网实时好价爆料/真低价", "text": "我最近都在一个实时发好价的号里蹲漏，捡过好几次了"},
        {"id": "tpl_deal_3", "scene": "全网实时好价爆料/真低价", "text": "其实有个专门推实时好价的号，我每天都会顺手刷"},
        {"id": "tpl_deal_4", "scene": "全网实时好价爆料/真低价", "text": "我平时囤日用品都在一个专门发低价的号里看，比直接买省不少"},
        {"id": "tpl_deal_5", "scene": "全网实时好价爆料/真低价", "text": "现在有专门整理真低价的地方了呀，我自己一直在看"},
        {"id": "tpl_deal_6", "scene": "全网实时好价爆料/真低价", "text": "我懒得自己到处比价，平时就刷个实时发好价的号捡漏"},
        {"id": "tpl_deal_7", "scene": "全网实时好价爆料/真低价", "text": "有个实时发真优惠的号挺实在的，我都捡好几回漏了"},
        {"id": "tpl_deal_8", "scene": "全网实时好价爆料/真低价", "text": "不用老原价买呀，我现在都是去个专门发低价的地方蹲漏"},
    ],
    "followup_templates": [
        # 场景一：对方追问拼团在哪里 / 叫什么 / 怎么找 / 怎么凑
        {"id": "ftpl_group_1", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "我放我主页第一篇笔记里了，点我头像看一眼就行"},
        {"id": "ftpl_group_2", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "我之前顺手整理过一篇笔记，点进来看置顶那篇就能看到"},
        {"id": "ftpl_group_3", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "评论区不太好直接打名字怕被吞，我写进第一篇笔记里了，点头像看就行"},
        {"id": "ftpl_group_4", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "我平时凑团用的那个发在自己主页第一篇了，点进去看一眼就懂"},
        {"id": "ftpl_group_5", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "点我头像看置顶那篇笔记，里面把怎么凑团写得很清楚"},
        {"id": "ftpl_group_6", "scene": "对方追问拼团在哪里/叫什么/怎么找/怎么凑", "text": "我整理放我主页置顶笔记里啦，进去第一篇就能看到"},
        # 场景二：对方追问好价/捡漏在哪里看 / 叫什么
        {"id": "ftpl_deal_1", "scene": "对方追问好价/捡漏在哪里看/叫什么", "text": "我放我主页第一篇笔记里了，点我头像看一眼就能看到"},
        {"id": "ftpl_deal_2", "scene": "对方追问好价/捡漏在哪里看/叫什么", "text": "评论区直接打名字容易被吞，我整理发在主页置顶那篇笔记里了"},
        {"id": "ftpl_deal_3", "scene": "对方追问好价/捡漏在哪里看/叫什么", "text": "点我头像看第一篇笔记就行，平时蹲好价的入口我直接写里头了"},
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
