# -*- coding: utf-8 -*-
"""小红书适配器迁移与独立推广工作台全链路测试。"""
from datetime import datetime
from pathlib import Path
import shutil
import tempfile
import unittest
import uuid

from common.common_utils import (
    ALL_POST_SOURCES,
    PLATFORM_XIAOHONGSHU,
    normalize_and_enrich_post_schema,
)
from common.mongo_db.mongo_base import gen_db_object
from common.mongo_db.mongo_manager import HarvestedPostManager
from platforms.harvester_runner import (
    ALL_ACTIVE_SOURCES,
    PLATFORM_SWITCHES,
    SOURCE_PROFILES,
    build_schedule_plan,
)
from platforms.harvesters import HARVESTER_REGISTRY, XiaohongshuHarvester
from platforms.harvesters.runtime_guards import BurnerHealthGuard
from platforms.xhs_actions import (
    BJ_TZ,
    XhsClient,
    build_xhs_note_url,
    detect_xhs_risk_or_offline,
    match_verified_comment,
    parse_xhs_comments,
    parse_xhs_count,
    parse_xhs_date_text,
    parse_xhs_note_detail,
    parse_xhs_note_url,
    parse_xhs_search_items,
    to_standard_post,
)
from promotion.dispatch_and_verify import MultiAccountDispatcher, ReplyVerifier
from promotion.generate_replies import ReplyGenerator
from promotion.item_manager import ItemManager
from promotion.observer import HealthObserver, ObserverPolicy
from promotion.platform_actions import PromoPlatformAdapter, PromoPlatformCapabilities
from promotion.safety_gate import check_comment_safety
from promotion.schemas import PromoAccountConfig, PromoItem, PromoReply
from promotion.store import PromoStore


class _TempMongoEnv:
    def __init__(self) -> None:
        self.base = gen_db_object()
        self.db_name = f"promo_acp_test_{uuid.uuid4().hex[:10]}"
        self.db = self.base._client[self.db_name]

    def close(self) -> None:
        self.base._client.drop_database(self.db_name)


class _FakeDbWrapper:
    def __init__(self, pymongo_db) -> None:
        self.db = pymongo_db

    def get_collection(self, name):
        return self.db[name]

    def create_index(self, name, keys, unique=False):
        self.db[name].create_index(keys, unique=unique)

    def find_many(self, name, query=None, projection=None, limit=0, sort=None):
        cur = self.db[name].find(query or {}, projection)
        if sort:
            cur = cur.sort(sort)
        if limit and limit > 0:
            cur = cur.limit(limit)
        return list(cur)

    def bulk_upsert(self, name, data_list, unique_key_field):
        from pymongo import UpdateOne

        keys = unique_key_field if isinstance(unique_key_field, list) else [unique_key_field]
        ops = []
        for item in data_list:
            upd = dict(item)
            q = {k: upd.pop(k) for k in keys}
            ops.append(UpdateOne(q, {"$set": upd}, upsert=True))
        if ops:
            self.db[name].bulk_write(ops, ordered=False)


class TestXiaohongshuMigrationAndUnifiedSchema(unittest.TestCase):
    def test_date_text_parser_relative_absolute_and_unknown(self) -> None:
        ref_dt = datetime(2026, 12, 3, 21, 0, 0, tzinfo=BJ_TZ)
        ref_ts = int(ref_dt.timestamp())

        ts1, ip1 = parse_xhs_date_text("昨天 13:04 河南", now_ts=ref_ts)
        self.assertEqual(ts1, int(datetime(2026, 12, 2, 13, 4, 0, tzinfo=BJ_TZ).timestamp()))
        self.assertEqual(ip1, "河南")

        ts2, ip2 = parse_xhs_date_text("编辑于 3天前 广东", now_ts=ref_ts)
        self.assertEqual(ts2, ref_ts - 3 * 86400)
        self.assertEqual(ip2, "广东")

        ts3, ip3 = parse_xhs_date_text("15分钟前", now_ts=ref_ts)
        self.assertEqual(ts3, ref_ts - 900)
        self.assertEqual(ip3, "")

        ts4, ip4 = parse_xhs_date_text("2026-11-18 上海", now_ts=ref_ts)
        self.assertEqual(ts4, int(datetime(2026, 11, 18, 0, 0, 0, tzinfo=BJ_TZ).timestamp()))
        self.assertEqual(ip4, "上海")

        ts5, _ = parse_xhs_date_text("11-05", now_ts=ref_ts)
        self.assertEqual(ts5, int(datetime(2026, 11, 5, 0, 0, 0, tzinfo=BJ_TZ).timestamp()))

        ts_bad, _ = parse_xhs_date_text("未知时间")
        self.assertEqual(ts_bad, 0)

    def test_parsers_to_standard_post_and_comment_parent_alignment(self) -> None:
        nid = "675a112233445566778899aa"
        url = build_xhs_note_url(nid, xsec_token="tok_xyz", xsec_source="pc_search")
        pid, tok, src = parse_xhs_note_url(url)
        self.assertEqual((pid, tok, src), (nid, "tok_xyz", "pc_search"))
        self.assertEqual(parse_xhs_count("1.5万"), 15000)

        comments = parse_xhs_comments(
            {
                "data": {
                    "comments": [
                        {
                            "id": "c_root",
                            "note_id": nid,
                            "content": "请问哪里买才29.9？",
                            "like_count": "12",
                            "user_info": {"user_id": "u1", "nickname": "阿花"},
                            "sub_comments": [
                                {
                                    "id": "c_sub",
                                    "note_id": nid,
                                    "content": "同问！",
                                    "like_count": "3",
                                    "target_comment": {"id": "c_root"},
                                    "user_info": {"user_id": "u2", "nickname": "小李"},
                                }
                            ],
                        }
                    ]
                }
            },
            note_id=nid,
        )
        self.assertEqual(len(comments), 2)
        self.assertEqual(comments[0]["parent_id"], nid)
        self.assertEqual(comments[1]["parent_id"], "c_root")
        self.assertEqual(match_verified_comment(comments, expected_text="哪里买才29.9")["reply_id"], "c_root")

        raw_note = {
            "note_id": nid,
            "note_url": url,
            "xsec_token": "tok_xyz",
            "xsec_source": "pc_search",
            "title": "维达抽纸划算吗",
            "desc": "日常囤货对比",
            "note_type": "image",
            "author_id": "auth1",
            "author_name": "家居达人",
            "images": ["https://img.example.com/1.jpg"],
            "tags": ["抽纸", "日用"],
            "liked_count": 30,
            "collected_count": 10,
            "comment_count": 2,
            "publish_time": 0,
            "publish_time_text": "",
            "ip_location": "江苏",
            "is_commercial": False,
            "comments": comments,
        }
        std = normalize_and_enrich_post_schema(to_standard_post(raw_note, search_keywords=["维达抽纸"]), download_media=False)
        self.assertEqual(std["source"], PLATFORM_XIAOHONGSHU)
        self.assertEqual(std["publish_time"], 0)
        self.assertTrue(std["metadata"]["platform_extra"]["publish_time_unknown"])
        self.assertEqual(std["metadata"]["platform_extra"]["xsec_token"], "tok_xyz")
        self.assertEqual(std["comments"][0]["parent_id"], nid)

        code_red, _ = detect_xhs_risk_or_offline([], "https://www.rednote.com/explore")
        self.assertEqual(code_red, "ACCOUNT_OFFLINE")
        code_cap, _ = detect_xhs_risk_or_offline([{"endpoint": "/feed", "status": 461}], "https://www.xiaohongshu.com/explore")
        self.assertEqual(code_cap, "RISK_CONTROL_BLOCKED")

    def test_harvested_manager_preserves_platform_extra_and_xsec_token(self) -> None:
        env = _TempMongoEnv()
        try:
            mgr = HarvestedPostManager(_FakeDbWrapper(env.db), collection_name="harvested_social_posts")
            nid = "675a112233445566778899bb"
            first = normalize_and_enrich_post_schema(
                to_standard_post(
                    {
                        "note_id": nid,
                        "note_url": build_xhs_note_url(nid, xsec_token="keep_me_tok"),
                        "xsec_token": "keep_me_tok",
                        "xsec_source": "pc_search",
                        "title": "标题A",
                        "desc": "正文A",
                        "publish_time": 1733200000,
                        "ip_location": "浙江",
                    },
                    search_keywords=["关键词1"],
                )
            )
            mgr.upsert_posts([first])

            # 复抓时若未传 xsec_token 且带新关键词2，不能抹掉旧 token 且必须合并 keywords
            second = normalize_and_enrich_post_schema(
                to_standard_post(
                    {
                        "note_id": nid,
                        "note_url": f"https://www.xiaohongshu.com/explore/{nid}",
                        "xsec_token": "",
                        "title": "标题A",
                        "desc": "正文A",
                        "publish_time": 1733200000,
                        "liked_count": 50,
                    },
                    search_keywords=["关键词2"],
                )
            )
            mgr.upsert_posts([second])

            saved = mgr.find_posts_by_ids([nid], source="xiaohongshu")[0]
            self.assertEqual(saved["metadata"]["platform_extra"]["xsec_token"], "keep_me_tok")
            self.assertEqual(saved["metadata"]["platform_extra"]["ip_location"], "浙江")
            self.assertEqual(saved["metadata"]["platform_extra"]["search_keywords"], ["关键词2", "关键词1"])
            self.assertIn("xsec_token=keep_me_tok", saved["metadata"]["url"])
        finally:
            env.close()

    def test_harvester_registry_scheduler_and_cooldown(self) -> None:
        self.assertIn(PLATFORM_XIAOHONGSHU, ALL_POST_SOURCES)
        self.assertEqual(HARVESTER_REGISTRY["xiaohongshu"], XiaohongshuHarvester)
        self.assertEqual(len(ALL_ACTIVE_SOURCES), 11)
        self.assertFalse(PLATFORM_SWITCHES["xiaohongshu"])
        self.assertIn("xiaohongshu", SOURCE_PROFILES)

        plan = build_schedule_plan(
            sources=["xiaohongshu"],
            schedule_overrides={"xiaohongshu": 300},
            enforce_min_interval=True,
        )
        self.assertTrue(plan["xiaohongshu"]["clamped"])
        self.assertEqual(plan["xiaohongshu"]["interval_seconds"], 1800)

        with tempfile.TemporaryDirectory() as tmp:
            guard = BurnerHealthGuard(
                "xiaohongshu",
                state_filename=str(Path(tmp) / "state.json"),
                session_dir=tmp,
                cooldown_seconds=3600,
            )
            guard.mark_cooldown("xhs_pull", "RISK_CONTROL_BLOCKED", cooldown_sec=3600)
            harv = XiaohongshuHarvester(burner_user_data_dir=tmp, health_guard=guard)
            self.assertEqual(harv.fetch_hot_or_recommended(count=5), [])
            self.assertTrue(any(x["code"] == "XHS_BURNER_COOLDOWN" for x in harv.health_issues))


class _FakePromoAdapter(PromoPlatformAdapter):
    platform_code = "xiaohongshu"
    capabilities = PromoPlatformCapabilities(supports_image_reply=False)

    def __init__(self, *, fail_dir_token: str = "") -> None:
        self.fail_dir_token = fail_dir_token
        self.sent: list[tuple[str, str, str]] = []

    def open_for_login(self, user_data_dir: str, timeout_sec: float = 180.0):
        raise NotImplementedError

    def check_account_status(self, user_data_dir: str, headless: bool = True):
        raise NotImplementedError

    def send_reply(self, post_url, text, user_data_dir, *, post_id="", platform_extra=None, reply_to_comment_id="", image_paths=None, dry_run=False, headless=False):
        if self.fail_dir_token and self.fail_dir_token in str(user_data_dir):
            return {"ok": False, "error_code": "RISK_CONTROL_BLOCKED", "message": "验证码拦截", "is_risk_blocked": True}
        self.sent.append((str(user_data_dir), post_url, text))
        return {"ok": True, "comment_id": f"cm_{len(self.sent)}", "sent_with_images": False, "dry_run": dry_run}

    def verify_reply_visible(self, post_url, *, post_id="", platform_extra=None, comment_id="", expected_text="", viewer_user_data_dir="", max_comments=30, headless=True):
        return {"ok": True, "verdict": "not_visible", "likes": 0, "sub_replies": [], "message": "公开视角未找到"}


class TestPromotionDecoupledModules(unittest.TestCase):
    def setUp(self) -> None:
        self.env = _TempMongoEnv()
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = PromoStore(db=self.env.db)
        self.policy = ObserverPolicy(
            respect_quiet_hours=False,
            max_posts_per_hour=2,
            max_posts_per_day=8,
            min_post_interval_sec=300,
            max_unverified_backlog=1,
            shadowban_trip_threshold=2,
            alert_log_path=Path(self.tmp_dir.name) / "alerts.log",
        )
        self.observer = HealthObserver(self.store, policy=self.policy)

    def tearDown(self) -> None:
        self.env.close()
        self.tmp_dir.cleanup()

    def test_safety_gate_and_item_manager(self) -> None:
        self.assertTrue(check_comment_safety("拍两件叠加隐藏满减券实付29.9元共24包，折合一块二毛多一包。").passed)
        self.assertFalse(check_comment_safety("私 信 看 主 页 加vx领返现").passed)
        self.assertFalse(check_comment_safety("闭眼入神车上车只需要5亓！！！").passed)

        img = Path(self.tmp_dir.name) / "pic.png"
        img.write_bytes(b"img")
        mgr = ItemManager(self.store, image_store_dir=Path(self.tmp_dir.name) / "archived")
        saved = mgr.save_item(
            PromoItem(item_id="it_1", title="AI 会员拼团", price=19.9, keywords=["AI会员"], images=[str(img)]),
            validate_local_images=True,
            copy_local_images=True,
        )
        self.assertIn("archived", saved.images[0])
        self.assertEqual(mgr.collect_search_keywords(), [("AI会员", ["it_1"])])

    def test_generator_reads_harvested_social_posts_readonly_and_skips_commercial(self) -> None:
        ItemManager(self.store).save_item(
            PromoItem(item_id="ai_vip", title="AI 会员四人拼团月卡", price=19.9, price_desc="19.9元/月", keywords=["AI会员", "GPT"], tags=["AI工具"])
        )

        # 存入统一公共表 harvested_social_posts（一条商业主帖应跳过 + 一条小红书正常求购贴）
        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        ad_post = normalize_and_enrich_post_schema(
            to_standard_post(
                {
                    "note_id": "675a00000000000000000001",
                    "title": "AI会员品牌合作",
                    "desc": "#广告 AI会员推荐",
                    "is_commercial": True,
                    "publish_time": 1733200000,
                }
            )
        )
        user_post = normalize_and_enrich_post_schema(
            to_standard_post(
                {
                    "note_id": "675a00000000000000000002",
                    "title": "GPT官方一个月太贵了怎么买划算",
                    "desc": "日常办公整理周报要用",
                    "xsec_token": "tok_read_only",
                    "publish_time": 1733200000,
                    "comments": [
                        {
                            "reply_id": "c_ask_1",
                            "parent_id": "675a00000000000000000002",
                            "content": "同蹲，请问怎么买便宜？",
                            "likes": 8,
                        }
                    ],
                },
                search_keywords=["AI会员"],
            )
        )
        hmgr.upsert_posts([ad_post, user_post])

        gen = ReplyGenerator(
            self.store,
            llm_fn=lambda _p: {
                "should_reply": True,
                "item_id": "ai_vip",
                "match_score": 90,
                "text": "可以找认识的人四人拼团分摊，折下来每月也就十九块九左右，还能保留自己的独立会话记录。",
                "use_images": False,
                "reason": "精准解答",
            },
        )
        out = gen.generate_for_pending_posts(source="xiaohongshu", limit=10, max_replies_per_post=1, auto_approve=True)
        self.assertEqual(out["posts_processed"], 2)
        self.assertEqual(out["replies_ready"], 1)

        # 确保公共原帖集合没有被推广字段污染
        raw_user_post = self.env.db["harvested_social_posts"].find_one({"post_id": "675a00000000000000000002"}, {"_id": 0})
        self.assertNotIn("replies", raw_user_post)
        self.assertNotIn("gen_status", raw_user_post)

        # 回复完整保存在独立台账并带回 xsec_token
        replies = self.store.list_replies(source="xiaohongshu", status="ready")
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0].target_type, "comment")
        self.assertEqual(replies[0].target_comment_id, "c_ask_1")
        self.assertEqual(replies[0].platform_extra["xsec_token"], "tok_read_only")

    def test_multi_account_failover_and_verifier_trips_single_account(self) -> None:
        self.store.save_replies_for_post(
            [
                PromoReply(source="xiaohongshu", post_id="n1", reply_id="r1", post_url="https://www.xiaohongshu.com/explore/n1?xsec_token=t1", text="可以凑满减拍两件，算下来每包差不多一块二", safety_passed=True, status="ready"),
                PromoReply(source="xiaohongshu", post_id="n2", reply_id="r2", post_url="https://www.xiaohongshu.com/explore/n2?xsec_token=t2", text="记得先在首页领隐藏券再结算，能便宜不少", safety_passed=True, status="ready"),
            ],
            now_ts=1000,
        )

        adapter = _FakePromoAdapter(fail_dir_token="post_1")
        dispatcher = MultiAccountDispatcher(self.store, self.observer, adapter_resolver=lambda _p: adapter)
        accounts = [
            PromoAccountConfig(platform="xiaohongshu", account_id="acc_1", user_data_dir=str(Path(self.tmp_dir.name) / "post_1")),
            PromoAccountConfig(platform="xiaohongshu", account_id="acc_2", user_data_dir=str(Path(self.tmp_dir.name) / "post_2")),
        ]
        res = dispatcher.dispatch_platform("xiaohongshu", accounts, max_total_posts=2, now_ts=5000)
        acc1 = self.store.get_account("acc_1")
        acc2 = self.store.get_account("acc_2")
        assert acc1 and acc2
        self.assertEqual(acc1.health_state, "tripped")
        self.assertEqual(acc2.health_state, "healthy")
        self.assertEqual(res["sent"], 1)
        self.assertEqual(len(self.store.list_replies(source="xiaohongshu", status="ready")), 1)

        # 再造 1 条 acc_2 已发待验存，测试同号禁止自查 + 连续 2 次暗吞只熔断 acc_2 不影响其他号
        self.store.save_replies_for_post(
            [
                PromoReply(source="xiaohongshu", post_id="n3", reply_id="r3", post_url="https://www.xiaohongshu.com/explore/n3?xsec_token=t3", text="测试另一条待验存评论内容", safety_passed=True, status="sent", sent_by_account="acc_2", sent_comment_id="cm_extra", sent_at=5010)
            ]
        )
        verifier = ReplyVerifier(self.store, self.observer, adapter_resolver=lambda _p: adapter)
        self_blk = verifier.verify_platform("xiaohongshu", viewer_user_data_dir=acc2.user_data_dir, min_age_sec=60, now_ts=6000)
        self.assertEqual(self_blk["checked"], 0)
        self.assertEqual(self_blk["details"][0]["error_code"], "SELF_VERIFY_FORBIDDEN")

        pub_res = verifier.verify_platform("xiaohongshu", viewer_user_data_dir="", min_age_sec=60, now_ts=6000)
        self.assertEqual(pub_res["not_visible"], 2)
        acc2_after = self.store.get_account("acc_2")
        assert acc2_after is not None
        self.assertEqual(acc2_after.health_state, "tripped")


if __name__ == "__main__":
    unittest.main()
