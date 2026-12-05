# -*- coding: utf-8 -*-
"""小红书适配器与极简并行 2 表独立推广工作台全链路测试。"""
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest import mock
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
    harvest_by_keywords,
)
from platforms.harvesters import HARVESTER_REGISTRY, XiaohongshuHarvester
from platforms.harvesters.runtime_guards import BurnerHealthGuard
from platforms.xhs_actions import (
    BJ_TZ,
    XhsBrowserSession,
    XhsClient,
    build_xhs_note_url,
    detect_xhs_risk_or_offline,
    human_click_locator,
    match_verified_comment,
    parse_xhs_comments,
    parse_xhs_count,
    parse_xhs_date_text,
    parse_xhs_mentions,
    parse_xhs_note_url,
    to_standard_post,
)
from promotion.brain import (
    _check_forbidden_comment_text,
    decide_followup_reply,
    decide_note_comment,
    pick_cards_to_open,
)
from promotion.config import DAEMON_POLL_INTERVAL_SEC, DAILY_COMMENT_LIMIT_PER_ACCOUNT
from promotion.flows import (
    run_browse_comment_flow,
    run_followup_flow,
    run_verify_others_flow,
)
from promotion.runner import _resolve_account_headless, format_status_report, run_once, run_serial_daemon
from promotion.select_items import ITEM_FORM
from promotion.store import PromoStore, create_promo_account_guard, make_action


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

    def test_harvest_by_keywords_forwards_xhs_config_kwargs(self) -> None:
        captured = {}

        class _StubHarvester:
            def search_or_topic_posts(self, query, count=20, **kwargs):
                captured["query"] = query
                captured["count"] = count
                captured["kwargs"] = dict(kwargs)
                return []

            def is_valuable_post(self, post, cfg):
                return True

            def get_health_summary(self):
                return {"health_status": "healthy", "issues": []}

        with mock.patch("platforms.harvester_runner.create_harvester_instance", return_value=_StubHarvester()):
            harvest_by_keywords(
                ["维达抽纸"],
                platforms=["xiaohongshu"],
                per_platform_limit=3,
                save_to_mongo=False,
                platform_configs={
                    "xiaohongshu": {
                        "max_comments": 35,
                        "headless": False,
                        "sort": "latest",
                        "note_type": "image",
                    }
                },
            )
        self.assertEqual(captured["kwargs"].get("max_comments"), 35)
        self.assertEqual(captured["kwargs"].get("headless"), False)
        self.assertEqual(captured["kwargs"].get("sort"), "latest")
        self.assertEqual(captured["kwargs"].get("note_type"), "image")

    def test_verify_comment_visible_truncated_returns_inconclusive(self) -> None:
        client = XhsClient()

        @contextmanager
        def _fake_ephemeral(*_args, **_kwargs):
            yield object(), object()

        with (
            mock.patch("platforms.xhs_actions.open_xhs_ephemeral_page", side_effect=_fake_ephemeral),
            mock.patch.object(client, "_attach_network_tracker", return_value={"comment_payloads": [{"data": {}}], "api_events": []}),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(
                client,
                "_collect_comments_with_meta",
                return_value=([{"reply_id": "other_c", "content": "路人评论"}], True),
            ),
        ):
            res_trunc = client.verify_comment_visible(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                expected_text="我发的测试评论",
            )
        self.assertEqual(res_trunc["verdict"], "inconclusive")
        self.assertEqual(res_trunc["error_code"], "SCAN_TRUNCATED")
        self.assertTrue(res_trunc.get("scan_truncated"))

        with (
            mock.patch("platforms.xhs_actions.open_xhs_ephemeral_page", side_effect=_fake_ephemeral),
            mock.patch.object(client, "_attach_network_tracker", return_value={"comment_payloads": [{"data": {}}], "api_events": []}),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(
                client,
                "_collect_comments_with_meta",
                return_value=([{"reply_id": "other_c", "content": "路人评论"}], False),
            ),
        ):
            res_folded = client.verify_comment_visible(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                expected_text="我发的测试评论",
            )
        self.assertEqual(res_folded["verdict"], "not_visible")
        self.assertEqual(len(res_folded["all_comments"]), 1)

    def test_collect_comments_no_longer_truncates_and_upsert_keeps_up_to_500(self) -> None:
        client = XhsClient()

        class _FakePage:
            def wait_for_timeout(self, _ms):
                pass

        tracker = {
            "comment_payloads": [
                {
                    "data": {
                        "has_more": False,
                        "comments": [
                            {"id": f"c_{i}", "note_id": "nid1", "content": f"评论{i}", "like_count": str(i)}
                            for i in range(5)
                        ],
                    }
                }
            ],
            "top_comment_payloads": [{"data": {"has_more": False}}],
        }
        # max_comments=2 仅控制停止继续下拉，已从接口拉回的 5 条评论绝不截断
        got, has_more = client._collect_comments_with_meta(_FakePage(), tracker, note_id="nid1", max_comments=2)
        self.assertEqual(len(got), 5)
        self.assertFalse(has_more)

        # HarvestedPostManager.upsert_posts 合并评论上限提升至 500，且 35 条新增评论不会丢失
        env = _TempMongoEnv()
        try:
            mgr = HarvestedPostManager(_FakeDbWrapper(env.db), collection_name="harvested_social_posts")
            nid = "675a112233445566778899cc"
            first = normalize_and_enrich_post_schema(
                to_standard_post(
                    {
                        "note_id": nid,
                        "title": "大帖",
                        "desc": "正文",
                        "publish_time": 1733200000,
                        "comments": [{"reply_id": f"old_{i}", "parent_id": nid, "content": f"老评{i}", "likes": 100 - i, "create_time": 1000 + i} for i in range(25)],
                    }
                )
            )
            mgr.upsert_posts([first])

            second = normalize_and_enrich_post_schema(
                to_standard_post(
                    {
                        "note_id": nid,
                        "title": "大帖",
                        "desc": "正文",
                        "publish_time": 1733200000,
                        "comments": [{"reply_id": f"new_{i}", "parent_id": nid, "content": f"新评{i}", "likes": 0, "create_time": 2000 + i} for i in range(15)],
                    }
                )
            )
            mgr.upsert_posts([second])
            saved = mgr.find_posts_by_ids([nid], source="xiaohongshu")[0]
            self.assertEqual(len(saved["comments"]), 40)
            saved_ids = {c["reply_id"] for c in saved["comments"]}
            self.assertIn("new_14", saved_ids)
        finally:
            env.close()

    def test_apply_search_filters_skips_honeypot_and_slices_preclick_payloads(self) -> None:
        clicks: list[str] = []
        tracker = {
            "search_payloads": [
                {"source": "init_general_p1"},
            ]
        }

        class _FakeNode:
            def __init__(self, *, visible=True, honeypot=False, on_click=None, on_hover=None) -> None:
                self._visible = visible
                self._honeypot = honeypot
                self._on_click = on_click
                self._on_hover = on_hover

            @property
            def first(self):
                return self

            def count(self) -> int:
                return 1

            def nth(self, _idx: int):
                return self

            def is_visible(self) -> bool:
                return self._visible

            def wait_for(self, **_kwargs) -> None:
                return None

            def hover(self) -> None:
                if self._on_hover:
                    self._on_hover()

            def click(self) -> None:
                if self._on_click:
                    self._on_click()

            def evaluate(self, _script: str):
                return self._honeypot

            def filter(self, **_kwargs):
                return self

        class _FakeLocatorList:
            def __init__(self, nodes) -> None:
                self._nodes = nodes

            @property
            def first(self):
                return self._nodes[0] if self._nodes else _FakeNode(visible=False)

            def count(self) -> int:
                return len(self._nodes)

            def nth(self, idx: int):
                return self._nodes[idx]

            def filter(self, **_kwargs):
                return self

        state = {"panel_open": False}

        def _hover_open() -> None:
            state["panel_open"] = True
            # Simulate auto-loaded page=2 general payload arriving during hover before click!
            tracker["search_payloads"].append({"source": "late_general_p2"})

        decoy_node = _FakeNode(
            visible=True,
            honeypot=True,
            on_click=lambda: clicks.append("decoy"),
        )
        real_node = _FakeNode(
            visible=True,
            honeypot=False,
            on_click=lambda: (
                clicks.append("real"),
                tracker["search_payloads"].append({"source": "latest_filtered_p1"}),
            ),
        )
        filter_btn = _FakeNode(visible=True, on_hover=_hover_open)

        class _FakePage:
            def wait_for_timeout(self, _ms: int) -> None:
                return None

            def locator(self, selector: str):
                if selector == "div.filter-panel":
                    return _FakeNode(visible=state["panel_open"])
                if selector.startswith("div.filter,"):
                    return filter_btn
                if "div.filter-panel div.tags:not(" in selector:
                    return _FakeLocatorList([decoy_node, real_node])
                if ":text-is(" in selector:
                    return _FakeLocatorList([real_node] if "latest" in selector or "最新" in selector else [])
                return _FakeLocatorList([])

        client = XhsClient()
        applied = client._apply_search_filters(_FakePage(), tracker, sort="latest", note_type="all")
        self.assertTrue(applied)
        self.assertEqual(clicks, ["real"])
        self.assertEqual(tracker["search_payloads"], [{"source": "latest_filtered_p1"}])

    def test_search_notes_batch_reuses_single_session_paces_and_aborts_on_risk(self) -> None:
        client = XhsClient()
        with tempfile.TemporaryDirectory() as tmp:
            session_dir = Path(tmp) / "xhs_pull"
            session_dir.mkdir(parents=True, exist_ok=True)
            nid_shared = "675a112233445566778899aa"
            nid_second = "675a112233445566778899bb"

            open_calls: list[bool] = []
            pause_calls: list[tuple[float, float]] = []
            searched_kws: list[str] = []
            detail_urls: list[str] = []

            @contextmanager
            def _fake_open(_dir, headless=True, **_kw):
                open_calls.append(bool(headless))
                yield object(), object()

            def _fake_search(_page, kw, **_kw):
                searched_kws.append(kw)
                if kw == "词A":
                    return {
                        "ok": True,
                        "keyword": kw,
                        "items": [{"note_id": nid_shared, "note_url": f"https://www.xiaohongshu.com/explore/{nid_shared}"}],
                    }
                if kw == "词B":
                    return {
                        "ok": True,
                        "keyword": kw,
                        "items": [
                            {"note_id": nid_shared, "note_url": f"https://www.xiaohongshu.com/explore/{nid_shared}"},
                            {"note_id": nid_second, "note_url": f"https://www.xiaohongshu.com/explore/{nid_second}"},
                        ],
                    }
                return {"ok": True, "keyword": kw, "items": []}

            def _fake_detail(_page, target_url, **_kw):
                detail_urls.append(target_url)
                nid = target_url.rsplit("/", 1)[-1]
                return {"ok": True, "detail": {"note_id": nid, "title": f"标题_{nid}", "comments": []}}

            with (
                mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=_fake_open),
                mock.patch("platforms.xhs_actions.human_pause", side_effect=lambda a=0.4, b=1.2: pause_calls.append((a, b))),
                mock.patch.object(client, "_search_notes_on_page", side_effect=_fake_search),
                mock.patch.object(client, "_fetch_detail_on_page", side_effect=_fake_detail),
            ):
                res = client.search_notes_batch(
                    ["词A", "词B", "词C"],
                    session_dir,
                    limit=5,
                    sort="latest",
                    fetch_details=True,
                    headless=True,
                )

            self.assertTrue(res["ok"])
            self.assertEqual(len(open_calls), 1)
            self.assertEqual(searched_kws, ["词A", "词B", "词C"])
            self.assertEqual([c["note_id"] for c in res["merged_cards"]], [nid_shared, nid_second])
            self.assertEqual(res["kw_by_note_id"][nid_shared], ["词A", "词B"])
            self.assertEqual(len(detail_urls), 2)
            # 2 keyword pauses + 1 pre-detail pause (3.0, 6.0) + 1 inter-detail pause (2.5, 5.0)
            self.assertEqual(pause_calls, [(3.0, 6.0), (3.0, 6.0), (3.0, 6.0), (2.5, 5.0)])

            # Case B: 风控中断后不再搜第 3 词，也不再去点任何帖子详情
            searched_kws.clear()
            detail_urls.clear()
            open_calls.clear()

            def _risk_search(_page, kw, **_kw):
                searched_kws.append(kw)
                if kw == "词B":
                    return {"ok": False, "keyword": kw, "items": [], "error_code": "RISK_CONTROL_BLOCKED", "is_risk_blocked": True, "message": "验证码拦截"}
                return {"ok": True, "keyword": kw, "items": [{"note_id": nid_shared, "note_url": f"https://www.xiaohongshu.com/explore/{nid_shared}"}]}

            with (
                mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=_fake_open),
                mock.patch("platforms.xhs_actions.human_pause"),
                mock.patch.object(client, "_search_notes_on_page", side_effect=_risk_search),
                mock.patch.object(client, "_fetch_detail_on_page", side_effect=_fake_detail),
            ):
                risk_res = client.search_notes_batch(["词A", "词B", "词C"], session_dir, fetch_details=True)

            self.assertFalse(risk_res["ok"])
            self.assertTrue(risk_res["is_risk_blocked"])
            self.assertEqual(searched_kws, ["词A", "词B"])
            self.assertEqual(detail_urls, [])

            # Case C: card_selector 返回空列表时跳过详抓并设置 selected_cards=[]
            detail_urls.clear()
            with (
                mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=_fake_open),
                mock.patch("platforms.xhs_actions.human_pause"),
                mock.patch.object(client, "_search_notes_on_page", side_effect=_fake_search),
                mock.patch.object(client, "_fetch_detail_on_page", side_effect=_fake_detail),
            ):
                empty_sel = client.search_notes_batch(
                    ["词A"],
                    session_dir,
                    fetch_details=True,
                    card_selector=lambda _cards, _kws: [],
                )
            self.assertTrue(empty_sel["ok"])
            self.assertEqual(empty_sel["selected_cards"], [])
            self.assertEqual(detail_urls, [])

            # 验证 _fetch_detail_on_page 在详情点赞数为 0 时从 summary_hint 兜底回填点赞/收藏/评论数
            fake_page = mock.MagicMock()
            with (
                mock.patch.object(client, "_attach_network_tracker", return_value={"feed_payloads": [], "comment_payloads": [], "api_events": []}),
                mock.patch.object(client, "_detach_network_tracker"),
                mock.patch.object(client, "_goto_resilient"),
                mock.patch.object(client, "_check_risk_or_offline", return_value=("", "")),
                mock.patch.object(
                    client,
                    "_dom_extract_note_detail",
                    return_value={
                        "note_id": nid_shared,
                        "note_url": f"https://www.xiaohongshu.com/explore/{nid_shared}",
                        "title": "互拼帖子",
                        "desc": "正文内容",
                        "liked_count": 0,
                        "collected_count": 0,
                        "comment_count": 0,
                        "publish_time": 1796300000,
                        "comments": [],
                    },
                ),
            ):
                det_res = client._fetch_detail_on_page(
                    fake_page,
                    f"https://www.xiaohongshu.com/explore/{nid_shared}",
                    summary_hint={"liked_count": 29, "collected_count": 7, "comment_count": 12},
                    fetch_comments=False,
                )
            self.assertTrue(det_res["ok"])
            self.assertEqual(det_res["detail"]["liked_count"], 29)
            self.assertEqual(det_res["detail"]["collected_count"], 7)
            self.assertEqual(det_res["detail"]["comment_count"], 12)

    def test_harvester_search_or_topic_posts_uses_single_batch_session_and_marks_cooldown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session_dir = Path(tmp) / "xhs_pull"
            session_dir.mkdir(parents=True, exist_ok=True)
            guard = BurnerHealthGuard(
                platform="xiaohongshu",
                state_filename=f"xhs_test_batch_{uuid.uuid4().hex}.json",
                session_dir=str(session_dir),
            )
            fake_client = mock.MagicMock(spec=XhsClient)
            harvester = XiaohongshuHarvester(
                burner_user_data_dir=str(session_dir),
                client=fake_client,
                health_guard=guard,
            )

            nid1 = "675a112233445566778899c1"
            fake_client.search_notes_batch.return_value = {
                "ok": True,
                "keyword_results": [
                    {"ok": True, "keyword": "拼团", "items": [{"note_id": nid1}]},
                    {"ok": True, "keyword": "隐藏券", "items": [{"note_id": nid1}]},
                ],
                "merged_cards": [{"note_id": nid1}],
                "kw_by_note_id": {nid1: ["拼团", "隐藏券"]},
                "detail_results": [
                    {
                        "ok": True,
                        "detail": {
                            "note_id": nid1,
                            "title": "拼团互助分享",
                            "desc": "正文内容足够长",
                            "publish_time": 1796330000,
                            "comments": [],
                        },
                    }
                ],
                "is_risk_blocked": False,
                "is_offline": False,
            }

            posts = harvester.search_or_topic_posts("拼团|隐藏券", count=5, max_comments=50, sort="latest")
            self.assertEqual(fake_client.search_notes_batch.call_count, 1)
            self.assertEqual(len(posts), 1)
            self.assertEqual(posts[0]["metadata"]["platform_extra"]["search_keywords"], ["拼团", "隐藏券"])

            # 详情阶段遇到风控拦截时，必须触发观察号冷却保护
            fake_client.search_notes_batch.return_value = {
                "ok": True,
                "keyword_results": [{"ok": True, "keyword": "拼团", "items": [{"note_id": nid1}]}],
                "merged_cards": [{"note_id": nid1}],
                "kw_by_note_id": {nid1: ["拼团"]},
                "detail_results": [
                    {
                        "ok": False,
                        "error_code": "RISK_CONTROL_BLOCKED",
                        "is_risk_blocked": True,
                        "message": "页面触发小红书安全验证码拦截",
                    }
                ],
                "is_risk_blocked": False,
                "is_offline": False,
            }
            blocked_posts = harvester.search_or_topic_posts("拼团", count=5)
            self.assertEqual(blocked_posts, [])
            in_cd, _left, reason = guard.check_cooldown(harvester.account_key)
            self.assertTrue(in_cd)
            self.assertIn("RISK_CONTROL_BLOCKED", reason)

    def test_open_for_login_stays_open_until_user_closes_window(self) -> None:
        client = XhsClient()
        with tempfile.TemporaryDirectory() as tmp:
            session_dir = Path(tmp) / "xhs_pull"
            session_dir.mkdir(parents=True, exist_ok=True)

            class _FakePage:
                def __init__(self, on_tick=None) -> None:
                    self._closed = False
                    self._on_tick = on_tick

                def is_closed(self) -> bool:
                    return self._closed

                def wait_for_timeout(self, _ms: int) -> None:
                    if self._on_tick:
                        self._on_tick()

                def on(self, *_args) -> None:
                    return None

                def goto(self, *_args, **_kwargs) -> None:
                    return None

            class _FakeCtx:
                def __init__(self, pages) -> None:
                    self.pages = pages
                    self._listeners: dict[str, list] = {}

                def on(self, event: str, cb) -> None:
                    self._listeners.setdefault(event, []).append(cb)

                def emit_page(self, p) -> None:
                    self.pages.append(p)
                    for cb in self._listeners.get("page", []):
                        cb(p)

            ticks = {"n": 0}
            tab1 = _FakePage()
            tab2 = _FakePage()
            ctx_holder: dict[str, _FakeCtx] = {}

            def _advance() -> None:
                ticks["n"] += 1
                if ticks["n"] == 3:
                    # 模拟用户新开第 2 个标签页并关闭第 1 个标签页
                    ctx_holder["ctx"].emit_page(tab2)
                    tab1._closed = True
                elif ticks["n"] >= 5:
                    # 模拟用户看完账号信息后手动关闭最后一个标签页
                    tab2._closed = True

            tab1._on_tick = _advance
            tab2._on_tick = _advance
            ctx = _FakeCtx([tab1])
            ctx_holder["ctx"] = ctx

            @contextmanager
            def _fake_open(_dir, headless=False, **_kw):
                yield ctx, tab1

            with (
                mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=_fake_open),
                mock.patch.object(
                    client,
                    "_attach_network_tracker",
                    return_value={
                        "user_me": {"data": {"guest": False, "user_id": "uid_123", "nickname": "测试号"}},
                        "search_payloads": [],
                        "search_filter_ready": False,
                        "feed_payloads": [],
                        "comment_payloads": [],
                        "top_comment_payloads": [],
                        "post_comment_payloads": [],
                        "api_events": [],
                    },
                ),
                mock.patch.object(client, "_goto_resilient"),
            ):
                res = client.open_for_login(session_dir, timeout_sec=0.0, wait_until_closed=True)

            self.assertEqual(ticks["n"], 5)
            self.assertTrue(res["ok"])
            self.assertTrue(res["online"])
            self.assertEqual(res["user_id"], "uid_123")
            self.assertEqual(res["nickname"], "测试号")

            # 未登录直接关窗应返回 WINDOW_CLOSED
            offline_tab = _FakePage()
            offline_ctx = _FakeCtx([offline_tab])
            offline_tab._on_tick = lambda: setattr(offline_tab, "_closed", True)

            @contextmanager
            def _fake_open_offline(_dir, headless=False, **_kw):
                yield offline_ctx, offline_tab

            with (
                mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=_fake_open_offline),
                mock.patch.object(
                    client,
                    "_attach_network_tracker",
                    return_value={
                        "user_me": None,
                        "search_payloads": [],
                        "search_filter_ready": False,
                        "feed_payloads": [],
                        "comment_payloads": [],
                        "top_comment_payloads": [],
                        "post_comment_payloads": [],
                        "api_events": [],
                    },
                ),
                mock.patch.object(client, "_goto_resilient"),
                mock.patch.object(client, "_check_risk_or_offline", return_value=("", "")),
                mock.patch.object(client, "_has_session_cookies", return_value=False),
            ):
                closed_res = client.open_for_login(session_dir, timeout_sec=0.0, wait_until_closed=True)

            self.assertFalse(closed_res["ok"])
            self.assertFalse(closed_res["online"])
            self.assertEqual(closed_res["error_code"], "WINDOW_CLOSED")


class _FakeXhsSession:
    """可编程的常驻浏览器会话桩，用于全链路验证 3 个独立微流程与串行调度。"""

    def __init__(self, account_id: str = "xhs_post_1", *, alive: bool = True) -> None:
        self.account_id = account_id
        self._alive = alive
        self.calls: list[tuple[str, tuple, dict]] = []
        self.search_script: dict[str, dict] = {}
        self.detail_script: dict[str, dict] = {}
        self.comment_script: dict[str, dict] = {}
        self.notifications_res: dict = {"ok": True, "items": []}
        self.notif_reply_res: dict = {"ok": True, "comment_id": "cm_follow_1"}
        self.verify_script: dict[str, dict] = {}

    def is_alive(self) -> bool:
        return self._alive

    def ensure_alive(self) -> None:
        self.calls.append(("ensure_alive", (), {}))
        self._alive = True

    def close(self) -> None:
        self.calls.append(("close", (), {}))
        self._alive = False

    def release_idle_memory(self) -> bool:
        self.calls.append(("release_idle_memory", (), {}))
        return True

    def search_keyword(self, keyword: str, *, sort: str = "latest", limit: int = 20):
        self.calls.append(("search_keyword", (keyword,), {"sort": sort, "limit": limit}))
        if keyword in self.search_script:
            return dict(self.search_script[keyword])
        return {"ok": True, "keyword": keyword, "items": []}

    def open_card_and_read(self, note_id: str, *, summary_hint=None, max_comments: int = 25):
        self.calls.append(("open_card_and_read", (note_id,), {"max_comments": max_comments}))
        if note_id in self.detail_script:
            return dict(self.detail_script[note_id])
        return {"ok": False, "error_code": "CARD_NOT_IN_DOM", "message": "not found"}

    def close_note_modal(self) -> None:
        self.calls.append(("close_note_modal", (), {}))

    def comment_on_current_note(self, text: str, *, note_id: str = "", reply_to_comment_id: str = "", dry_run: bool = False):
        self.calls.append(("comment_on_current_note", (text,), {"note_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run}))
        if note_id in self.comment_script:
            return dict(self.comment_script[note_id])
        return {"ok": True, "comment_id": f"cm_{note_id}_{len(self.calls)}", "dry_run": dry_run}

    def list_comment_notifications(self):
        self.calls.append(("list_comment_notifications", (), {}))
        return dict(self.notifications_res)

    def reply_notification_row(self, row_index: int, expected_nickname: str, text: str, *, note_id: str = "", reply_to_comment_id: str = "", dry_run: bool = False):
        self.calls.append(("reply_notification_row", (row_index, expected_nickname, text), {"note_id": note_id, "reply_to_comment_id": reply_to_comment_id, "dry_run": dry_run}))
        return dict(self.notif_reply_res)

    def verify_comment_by_url(
        self,
        note_url: str,
        *,
        comment_id: str = "",
        expected_text: str = "",
        parent_comment_id: str = "",
        max_comments: int = 60,
    ):
        self.calls.append(
            (
                "verify_comment_by_url",
                (note_url,),
                {"comment_id": comment_id, "expected_text": expected_text, "parent_comment_id": parent_comment_id},
            )
        )
        if comment_id in self.verify_script:
            return dict(self.verify_script[comment_id])
        return {"ok": True, "verdict": "visible", "likes": 1, "scanned_comments": 5}


class TestPromotionDecoupledModules(unittest.TestCase):
    def setUp(self) -> None:
        self.env = _TempMongoEnv()
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.guard = create_promo_account_guard(
            state_filename=str(Path(self.tmp_dir.name) / f"cd_{uuid.uuid4().hex}.json"),
            cooldown_seconds=3600,
        )
        self.store = PromoStore(db=self.env.db, cooldown_guard=self.guard)

    def tearDown(self) -> None:
        self.env.close()
        self.tmp_dir.cleanup()

    def test_post_comment_rejects_http_461_and_missing_id_plus_daily_limit(self) -> None:
        client = XhsClient()

        class _FakeBtn:
            def __init__(self, on_click):
                self._on_click = on_click

            def count(self):
                return 1

            def is_visible(self):
                return True

            def click(self):
                self._on_click()

        class _FakeLoc:
            def __init__(self, first_obj):
                self.first = first_obj

        class _FakePage:
            url = "https://www.xiaohongshu.com/explore/675a112233445566778899aa"

            def __init__(self, on_click):
                self._on_click = on_click

            def wait_for_load_state(self, *_a, **_k):
                pass

            def wait_for_timeout(self, _ms):
                pass

            def locator(self, _sel):
                return _FakeLoc(_FakeBtn(self._on_click))

        @contextmanager
        def _fake_ctx(page_obj):
            yield object(), page_obj

        tracker_461 = {"post_comment_payloads": [], "post_comment_events": [], "api_events": []}

        def _click_461():
            tracker_461["api_events"].append({"endpoint": "/api/sns/web/v1/comment/post", "status": 461, "code": 0, "msg": "", "body": {}})
            tracker_461["post_comment_events"].append({"status": 461, "verify_type": "209", "body": {"code": 0, "success": True, "data": {}}})
            tracker_461["post_comment_payloads"].append({"code": 0, "success": True, "data": {}})

        p461 = _FakePage(_click_461)
        with (
            mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=lambda *_a, **_k: _fake_ctx(p461)),
            mock.patch.object(client, "_attach_network_tracker", return_value=tracker_461),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_wait_user_me_online", return_value=(True, "u1", "nick")),
            mock.patch.object(client, "_inspect_dom_flags", return_value=(False, False)),
            mock.patch.object(client, "_activate_comment_input", return_value=object()),
            mock.patch("platforms.xhs_actions.human_type"),
            mock.patch("platforms.xhs_actions.human_pause"),
            mock.patch.object(client, "_collect_page_toasts", return_value=""),
        ):
            res_461 = client.post_comment("https://www.xiaohongshu.com/explore/675a112233445566778899aa", "蹲一下", self.tmp_dir.name)
        self.assertFalse(res_461["ok"])
        self.assertEqual(res_461["error_code"], "RISK_CONTROL_BLOCKED")
        self.assertTrue(res_461["is_risk_blocked"])

        tracker_noid = {"post_comment_payloads": [], "post_comment_events": [], "api_events": []}

        def _click_noid():
            tracker_noid["api_events"].append({"endpoint": "/api/sns/web/v1/comment/post", "status": 200, "code": 0, "msg": "", "body": {}})
            tracker_noid["post_comment_events"].append({"status": 200, "verify_type": "", "body": {"code": 0, "success": True, "data": {}}})
            tracker_noid["post_comment_payloads"].append({"code": 0, "success": True, "data": {}})

        p_noid = _FakePage(_click_noid)
        with (
            mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=lambda *_a, **_k: _fake_ctx(p_noid)),
            mock.patch.object(client, "_attach_network_tracker", return_value=tracker_noid),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_wait_user_me_online", return_value=(True, "u1", "nick")),
            mock.patch.object(client, "_inspect_dom_flags", return_value=(False, False)),
            mock.patch.object(client, "_activate_comment_input", return_value=object()),
            mock.patch("platforms.xhs_actions.human_type"),
            mock.patch("platforms.xhs_actions.human_pause"),
            mock.patch.object(client, "_collect_page_toasts", return_value=""),
        ):
            res_noid = client.post_comment("https://www.xiaohongshu.com/explore/675a112233445566778899aa", "蹲一下", self.tmp_dir.name)
        self.assertFalse(res_noid["ok"])
        self.assertEqual(res_noid["error_code"], "COMMENT_ID_MISSING")

    def test_parse_xhs_mentions_and_honeypot_search_box_selection(self) -> None:
        mentions = parse_xhs_mentions(
            {
                "data": {
                    "message_list": [
                        {
                            "id": "notif_1",
                            "type": "comment/comment",
                            "time": 1796373094,
                            "title": "回复了你的评论",
                            "item_info": {"id": "6b121f9b0000000028012967", "xsec_token": "tok_n", "content": "拼团笔记"},
                            "user_info": {"userid": "u_asker", "nickname": "必须连踩30天椭圆机"},
                            "comment_info": {
                                "id": "c_ask",
                                "content": "在哪里哟",
                                "target_comment": {"id": "c_ours", "content": "我都在互拼网站凑"},
                            },
                        }
                    ]
                }
            }
        )
        self.assertEqual(len(mentions), 1)
        self.assertEqual(mentions[0]["row_index"], 0)
        self.assertEqual(mentions[0]["from_nickname"], "必须连踩30天椭圆机")
        self.assertEqual(mentions[0]["comment_id"], "c_ask")
        self.assertEqual(mentions[0]["target_comment_id"], "c_ours")

        class _SearchNode:
            def __init__(self, valid: bool) -> None:
                self._valid = valid
                self.first = self

            def count(self) -> int:
                return 1

            def evaluate(self, _js: str) -> bool:
                return self._valid

        class _Page:
            def locator(self, sel: str):
                # #search-input-in-feeds returns honeypot (False), #search-input-ai returns real (True)
                return _SearchNode(valid=("search-input-ai" in sel))

        picked = XhsBrowserSession._find_real_search_box(_Page())
        self.assertIsNotNone(picked)
        self.assertTrue(picked._valid)

    def test_xhs_browser_session_atomic_fail_closed_behaviors(self) -> None:
        sess = XhsBrowserSession(Path(self.tmp_dir.name) / "sess_a", headless=True)
        sess.context = object()

        # 1) comment_on_current_note: 当回复目标未激活底部横幅时，Fail-Closed 返回 REPLY_BANNER_NOT_ACTIVE
        fake_page = mock.MagicMock()
        fake_page.url = "https://www.xiaohongshu.com/explore/675a112233445566778899aa"
        fake_page.is_closed.return_value = False
        fake_page.get_by_role.return_value.first.wait_for.side_effect = TimeoutError("no crash")
        sess.page = fake_page

        with (
            mock.patch.object(sess._xhs, "_attach_network_tracker", return_value={"post_comment_payloads": [], "post_comment_events": [], "api_events": []}),
            mock.patch.object(sess._xhs, "_detach_network_tracker"),
            mock.patch.object(sess._xhs, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(sess, "_focus_comment_reply_in_modal", return_value=(False, "REPLY_BANNER_NOT_ACTIVE")),
        ):
            res_nb = sess.comment_on_current_note("回复内容", note_id="675a112233445566778899aa", reply_to_comment_id="c_target")
        self.assertFalse(res_nb["ok"])
        self.assertEqual(res_nb["error_code"], "REPLY_BANNER_NOT_ACTIVE")

        # 2) reply_notification_row: placeholder 昵称不匹配时 Fail-Closed (REPLY_INPUT_MISMATCH)
        class _RowItem:
            def __init__(self, txt: str, placeholder: str) -> None:
                self._txt = txt
                self._ph = placeholder
                self.first = self

            def nth(self, _idx: int):
                return self

            def count(self) -> int:
                return 1

            def inner_text(self) -> str:
                return self._txt

            def is_visible(self) -> bool:
                return True

            def get_attribute(self, attr: str) -> str:
                return self._ph if attr == "placeholder" else ""

            def locator(self, _sel: str):
                return self

        class _NotifPage:
            url = "https://www.xiaohongshu.com/notification"

            def is_closed(self) -> bool:
                return False

            def get_by_role(self, **_kw):
                m = mock.MagicMock()
                m.first.wait_for.side_effect = TimeoutError("no crash")
                return m

            def wait_for_timeout(self, _ms: int) -> None:
                pass

            def locator(self, sel: str):
                if ".container" in sel:
                    return _RowItem("必须连踩30天椭圆机 回复了你的评论", "回复 其他人")
                return _RowItem("必须连踩30天椭圆机", "回复 其他人")

        sess.page = _NotifPage()
        with mock.patch("platforms.xhs_actions.human_click_locator"):
            res_mismatch = sess.reply_notification_row(0, "必须连踩30天椭圆机", "测试回复")
        self.assertFalse(res_mismatch["ok"])
        self.assertEqual(res_mismatch["error_code"], "REPLY_INPUT_MISMATCH")

    def test_two_collections_only_unified_cooldown_and_cross_account_dedup(self) -> None:
        cols = sorted(c for c in self.env.db.list_collection_names() if c.startswith("promo_"))
        self.assertEqual(cols, ["promo_items", "promo_posts"])

        # 1) 任意账号发出主动评论后，全系统各对等账号均自动跳过该帖，绝不重复评论
        pk = "xiaohongshu:675a11223344556677889901"
        post_meta = {"source": "xiaohongshu", "post_id": "675a11223344556677889901", "post_key": pk, "post_title": "拼团", "post_body": "正文内容"}
        act1 = self.store.record_comment_action(
            post_meta,
            {"item_id": "it1", "target_type": "post", "text": "评论1"},
            "xhs_post_1",
            ok=True,
            comment_id="cid_1",
            now_ts=1000,
        )
        self.assertEqual(act1["status"], "sent")
        self.assertTrue(self.store.has_proactive_comment(pk))
        skip, _why = self.store.should_skip_card(pk)
        self.assertTrue(skip)

        # 2) 持久化风控冷却在重启重建 PromoStore 后依然生效，绝不自动清空
        self.store.mark_account_cooldown("xhs_post_1", "HTTP 461", status="risk", cooldown_sec=3600)
        restarted_store = PromoStore(
            db=self.env.db,
            cooldown_guard=create_promo_account_guard(state_filename=str(self.guard.state_path), cooldown_seconds=3600),
        )
        st_cd = restarted_store.check_account_available(
            {"account_id": "xhs_post_1", "platform": "xiaohongshu", "enabled": True},
            now_ts=1100,
        )
        self.assertFalse(st_cd["allowed"])
        self.assertEqual(st_cd["state"], "risk_cooldown")

        # 3) verify_others 只返回他号发出且满 30 分钟且未首查的评论；查完一次后不再出现
        self.assertEqual(
            self.store.find_actions_to_verify_once("xhs_post_1", min_age_sec=1800, now_ts=3000),
            [],
        )
        self.assertEqual(
            self.store.find_actions_to_verify_once("xhs_pull", min_age_sec=1800, now_ts=2000),
            [],
        )
        found = self.store.find_actions_to_verify_once("xhs_pull", min_age_sec=1800, now_ts=3000)
        self.assertEqual(len(found), 1)
        self.store.save_verify_result(pk, act1["action_id"], verdict="visible", likes=2, now_ts=3000)
        self.assertEqual(
            self.store.find_actions_to_verify_once("xhs_pull", min_age_sec=1800, now_ts=4000),
            [],
        )

    def test_brain_offline_decisions_and_visible_comment_filtering(self) -> None:
        prompt_dir = Path(__file__).resolve().parent.parent / "prompt" / "promotion"
        for fname in ("card_screen.md", "reply_post_and_comments.md", "reply_followup.md"):
            self.assertTrue((prompt_dir / fname).is_file(), f"缺少提示词文件: {fname}")

        self.store.save_item(
            {
                "item_id": "it_group",
                "title": "互助拼团工具",
                "keywords": ["三人团"],
                "comment_templates": [{"id": "tpl_1", "scene": "凑团", "text": "差一人我都在专门互拼的地方凑"}],
                "followup_templates": [{"id": "ftpl_1", "scene": "问入口", "text": "我放我主页第一篇笔记里了，点我头像看一眼就行"}],
            }
        )
        items = self.store.list_items(enabled_only=True)
        self.assertEqual(len(self.store.get_item("it_group")["followup_templates"]), 1)

        cards = [
            {"note_id": "n1", "title": "闲聊"},
            {"note_id": "n2", "title": "三人团差一人"},
        ]
        sel, decs = pick_cards_to_open(
            cards,
            items,
            open_limit=1,
            llm_fn=lambda _p, _m: {
                "results": [
                    {"post_key": "xiaohongshu:n1", "decision": "reject", "priority": None, "reason": "无关"},
                    {"post_key": "xiaohongshu:n2", "decision": "keep", "priority": 1, "reason": "精准"},
                ]
            },
        )
        self.assertEqual([c["note_id"] for c in sel], ["n2"])
        self.assertEqual(decs["xiaohongshu:n1"]["decision"], "reject")

        # decide_note_comment 仅允许针对 visible_comment_ids 中可见评论或主帖生成动作
        captured_prompts = []

        def _fake_reply_llm(prompt: str, _meta: dict):
            captured_prompts.append(prompt)
            return {
                "replies": [
                    {
                        "target_type": "comment",
                        "target_comment_id": "c_vis",
                        "item_id": "it_group",
                        "template_id": "tpl_1",
                        "text": "差一人的话我一般丢互拼网站凑",
                        "reason": "贴合眼前提问",
                    }
                ],
                "skipped_targets": [],
                "post_decision_reason": "选中可见提问",
            }

        res_dec = decide_note_comment(
            {
                "note_id": "n2",
                "title": "三人团差一人",
                "desc": "急凑",
                "comments": [
                    {"reply_id": "c_vis", "author_name": "甲", "content": "怎么凑最快"},
                    {"reply_id": "c_hidden", "author_name": "乙", "content": "看不到我"},
                ],
            },
            items,
            visible_comment_ids=["c_vis"],
            llm_fn=_fake_reply_llm,
        )
        self.assertTrue(res_dec["ok"])
        self.assertEqual(res_dec["reply"]["target_comment_id"], "c_vis")
        self.assertIn("c_vis", captured_prompts[0])
        self.assertNotIn("c_hidden", captured_prompts[0].split("本次待判断的原帖网友评论列表")[1])

        # decide_followup_reply 必须严格命中追问预制母句池且禁止任何 URL
        fw_prompts = []
        notif_sample = {"comment_id": "c_ask", "from_nickname": "甲", "comment_content": "在哪里找呀", "note_title": "三人团"}
        parent_sample = {"sent_comment_id": "c_ours", "text": "我在专门互拼的号里凑团", "sent_at": 1000}

        res_fw_ok = decide_followup_reply(
            notif_sample,
            parent_action=parent_sample,
            orig_item=items[0],
            enabled_items=items,
            llm_fn=lambda p, _m: (fw_prompts.append(p) or {
                "should_reply": True,
                "item_id": "it_group",
                "template_id": "ftpl_1",
                "text": "我放我主页第一篇笔记里了，点我头像看一眼就行",
                "reason": "命中问入口场景",
            }),
        )
        self.assertTrue(res_fw_ok["ok"])
        self.assertTrue(res_fw_ok["should_reply"])
        self.assertEqual(res_fw_ok["template_id"], "ftpl_1")
        self.assertIn("追问预制回复母句池", fw_prompts[0])

        res_fw_miss = decide_followup_reply(
            notif_sample,
            parent_action=parent_sample,
            orig_item=items[0],
            enabled_items=items,
            llm_fn=lambda _p, _m: {
                "should_reply": True,
                "item_id": "it_group",
                "template_id": "",
                "text": "自由发挥内容",
                "reason": "未套模板",
            },
        )
        self.assertFalse(res_fw_miss["should_reply"])
        self.assertEqual(res_fw_miss["text"], "")

        res_fw_url = decide_followup_reply(
            notif_sample,
            parent_action=parent_sample,
            orig_item=items[0],
            enabled_items=items,
            llm_fn=lambda _p, _m: {
                "should_reply": True,
                "item_id": "it_group",
                "template_id": "ftpl_1",
                "text": "点这里 https://example.com 拼",
                "reason": "含网址",
            },
        )
        self.assertFalse(res_fw_url["should_reply"])
        self.assertEqual(res_fw_url["text"], "")

        # 小红书防吞评硬拦截：一轮/二轮均禁止站外导流词；非小红书平台不误伤；现有全部预制句零误杀
        for bad_txt in (
            "绿泡泡搜好价商品就行",
            "公重号就叫好价商品",
            "去微信搜这个名字",
            "可以加vx或者wx看看",
        ):
            self.assertTrue(_check_forbidden_comment_text(bad_txt, "xiaohongshu"))
            res_fw_bad = decide_followup_reply(
                notif_sample,
                parent_action=parent_sample,
                orig_item=items[0],
                enabled_items=items,
                platform="xiaohongshu",
                llm_fn=lambda _p, _m, t=bad_txt: {
                    "should_reply": True,
                    "item_id": "it_group",
                    "template_id": "ftpl_1",
                    "text": t,
                    "reason": "含敏感词测试",
                },
            )
            self.assertFalse(res_fw_bad["should_reply"], bad_txt)
            self.assertEqual(res_fw_bad["text"], "")

            res_p1_bad = decide_note_comment(
                {
                    "note_id": "n2",
                    "title": "三人团差一人",
                    "desc": "急凑",
                    "comments": [{"reply_id": "c_vis", "author_name": "甲", "content": "怎么凑最快"}],
                },
                items,
                visible_comment_ids=["c_vis"],
                platform="xiaohongshu",
                llm_fn=lambda _p, _m, t=bad_txt: {
                    "replies": [
                        {
                            "target_type": "comment",
                            "target_comment_id": "c_vis",
                            "item_id": "it_group",
                            "template_id": "tpl_1",
                            "text": t,
                            "reason": "一轮泄露敏感词测试",
                        }
                    ],
                    "post_decision_reason": "测试拦截",
                },
            )
            self.assertTrue(res_p1_bad["ok"])
            self.assertIsNone(res_p1_bad["reply"], bad_txt)

        # 非小红书平台保持中立，不触发小红书专属拦截
        self.assertEqual(_check_forbidden_comment_text("可以搜同名公众号看看", "zhihu"), "")
        self.assertTrue(_check_forbidden_comment_text("点这里 https://example.com", "zhihu"))
        # 选品库全部 14 条一轮与 9 条二轮预制句零误杀
        for tpl in ITEM_FORM["comment_templates"] + ITEM_FORM["followup_templates"]:
            self.assertEqual(_check_forbidden_comment_text(tpl["text"], "xiaohongshu"), "", tpl["id"])

    def test_three_independent_flows_and_prechecks(self) -> None:
        self.store.save_item(
            {
                "item_id": "it_main",
                "title": "互助拼团工具",
                "keywords": ["三人团", "好价"],
                "comment_templates": [{"id": "tpl_1", "scene": "凑团", "text": "差一人我都在专门互拼的地方凑"}],
                "followup_templates": [{"id": "ftpl_1", "scene": "问入口", "text": "我放我主页第一篇笔记里了，点我头像看一眼就行"}],
            }
        )
        acc_a = {"account_id": "xhs_post_1", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "a"), "enabled": True}
        acc_b = {"account_id": "xhs_pull", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "b"), "enabled": True}

        sess_a = _FakeXhsSession("xhs_post_1")
        sess_a.search_script["三人团"] = {
            "ok": True,
            "items": [
                {"note_id": "n_skip", "title": "闲聊", "note_url": "https://www.xiaohongshu.com/explore/n_skip"},
                {"note_id": "n_hit", "title": "三人团急差一人", "note_url": "https://www.xiaohongshu.com/explore/n_hit"},
            ],
        }
        sess_a.detail_script["n_hit"] = {
            "ok": True,
            "detail": {
                "note_id": "n_hit",
                "note_url": "https://www.xiaohongshu.com/explore/n_hit",
                "title": "三人团急差一人",
                "desc": "还有谁要拼",
                "comments": [{"reply_id": "c_u1", "parent_id": "n_hit", "author_name": "路人甲", "content": "我也差一人怎么凑", "likes": 3}],
            },
            "visible_comment_ids": ["c_u1"],
        }

        res_bc = run_browse_comment_flow(
            sess_a,
            self.store,
            acc_a,
            keyword="三人团",
            card_llm_fn=lambda _p, _m: {"results": [{"post_key": "xiaohongshu:n_hit", "decision": "keep", "priority": 1, "reason": "匹配"}]},
            reply_llm_fn=lambda _p, _m: {
                "replies": [
                    {
                        "target_type": "comment",
                        "target_comment_id": "c_u1",
                        "item_id": "it_main",
                        "template_id": "tpl_1",
                        "text": "差一人我都在互拼网站凑，挺快",
                        "reason": "回复指定路人",
                    }
                ],
                "post_decision_reason": "精准回复指定评论",
            },
            now_ts=1000,
        )
        self.assertTrue(res_bc["ok"])
        self.assertEqual(res_bc["sent"], 1)
        self.assertIn(("close_note_modal", (), {}), sess_a.calls)
        # 完全独立：绝不写入公共原帖库 harvested_social_posts，正文直接存在 promo_posts
        self.assertEqual(self.env.db["harvested_social_posts"].count_documents({}), 0)
        sent_doc = self.store.get_promo_post("xiaohongshu:n_hit")
        self.assertEqual(sent_doc["post_body"], "还有谁要拼")

        # 微流程 2：通知追问（匹配到我方已发 cid 后行内回复，且能读到 promo_posts.post_body）
        our_cid = sent_doc["actions"][0]["sent_comment_id"]
        sess_a.notifications_res = {
            "ok": True,
            "items": [
                {
                    "row_index": 0,
                    "type": "comment/comment",
                    "time": 1200,
                    "note_id": "n_hit",
                    "note_title": "三人团急差一人",
                    "from_nickname": "路人甲",
                    "comment_id": "c_follow_ask",
                    "comment_content": "叫啥网站呀",
                    "target_comment_id": our_cid,
                }
            ],
        }
        res_fw = run_followup_flow(
            sess_a,
            self.store,
            acc_a,
            followup_llm_fn=lambda _p, _m: {
                "should_reply": True,
                "item_id": "it_main",
                "template_id": "ftpl_1",
                "text": "我放我主页第一篇笔记里了，点我头像看一眼就行",
                "reason": "对方问了名字",
            },
            now_ts=1300,
        )
        self.assertTrue(res_fw["ok"])
        self.assertEqual(res_fw["sent"], 1)
        after_fw_doc = self.store.get_promo_post("xiaohongshu:n_hit")
        self.assertEqual(after_fw_doc["actions"][-1]["template_id"], "ftpl_1")

        # 微流程 3：另一对等号 xhs_pull 在 30 分钟后一次性抽检折叠；连折 2 条后暂停 xhs_post_1 发评
        sess_b = _FakeXhsSession("xhs_pull")
        sess_b.verify_script[our_cid] = {"ok": True, "verdict": "not_visible", "likes": 0, "scanned_comments": 12, "message": "未找到"}
        sess_b.verify_script["cm_follow_1"] = {"ok": True, "verdict": "not_visible", "likes": 0, "scanned_comments": 12, "message": "未找到"}
        res_vf = run_verify_others_flow(sess_b, self.store, acc_b, min_age_sec=1800, limit=5, now_ts=10_000)
        self.assertTrue(res_vf["ok"])
        self.assertEqual(res_vf["checked"], 2)
        self.assertEqual(res_vf["folded"], 2)
        verify_calls = [c for c in sess_b.calls if c[0] == "verify_comment_by_url"]
        followup_verify = next(c for c in verify_calls if c[2]["comment_id"] == "cm_follow_1")
        self.assertEqual(followup_verify[2]["parent_comment_id"], our_cid)

        st_a = self.store.check_account_available(acc_a, consecutive_folded_limit=2, now_ts=10_000)
        self.assertFalse(st_a["allowed"])
        self.assertEqual(st_a["state"], "folded_paused")
        # 日限或折叠停发后，browse_comment 直接跳过且 0 浏览器调用
        calls_before = len(sess_a.calls)
        res_skip = run_browse_comment_flow(sess_a, self.store, acc_a, now_ts=10_000)
        self.assertTrue(res_skip["skipped"])
        self.assertEqual(len(sess_a.calls), calls_before)

    def test_flat_serial_daemon_order_and_crash_self_healing(self) -> None:
        self.assertEqual(DAILY_COMMENT_LIMIT_PER_ACCOUNT, 24)
        self.assertEqual(DAEMON_POLL_INTERVAL_SEC, 60)

        self.store.save_item({"item_id": "it1", "title": "商品", "keywords": ["词A", "词B"]})
        accounts = [
            {"account_id": "acc_1", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "acc1"), "enabled": True},
            {"account_id": "acc_2", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "acc2"), "enabled": True},
        ]

        created_sessions: dict[str, _FakeXhsSession] = {}

        def _make_sess(acc, **_kw):
            aid = acc["account_id"]
            s = _FakeXhsSession(aid)
            s.search_script["词A"] = {"ok": True, "items": []}
            s.search_script["词B"] = {"ok": True, "items": []}
            created_sessions[aid] = s
            return s

        fake_clock = [1000.0]

        def _clock():
            fake_clock[0] += 100.0
            return fake_clock[0]

        res_d = run_serial_daemon(
            accounts=accounts,
            store=self.store,
            session_factory=_make_sess,
            intervals={"browse_comment": 300, "reply_followup": 300, "verify_others": 300},
            max_ticks=6,
            poll_sleep_sec=0.01,
            clock_fn=_clock,
        )
        self.assertTrue(res_d["ok"])
        self.assertGreaterEqual(res_d["executed"], 2)
        # 两个账号都没发过评且无待抽检，因此只有 browse_comment 真正执行搜索（verify_others/followup 直接跳过并顺延至下一个）
        self.assertIn("acc_1", created_sessions)
        self.assertIn("acc_2", created_sessions)
        # 退出时全部会话确定性关闭
        self.assertIn(("close", (), {}), created_sessions["acc_1"].calls)

        # 测试崩溃自愈上限：连续异常达到 max_consecutive_crashes=2 后暂停该账号调度
        crash_sess = _FakeXhsSession("acc_1", alive=False)
        crash_sess.search_keyword = mock.MagicMock(side_effect=RuntimeError("boom"))
        res_crash = run_serial_daemon(
            accounts=[accounts[0]],
            store=self.store,
            session_factory=lambda acc, **_kw: crash_sess,
            max_consecutive_crashes=2,
            intervals={"browse_comment": 10, "reply_followup": 99999, "verify_others": 99999},
            max_ticks=6,
            poll_sleep_sec=0.01,
            clock_fn=lambda: fake_clock.__setitem__(0, fake_clock[0] + 100.0) or fake_clock[0],
        )
        self.assertTrue(res_crash["ok"])
        self.assertEqual(crash_sess.search_keyword.call_count, 2)

        report = self.store.build_status_report(accounts, source="xiaohongshu", daily_limit=24, now_ts=1000)
        text = format_status_report(report)
        self.assertIn("对等账号状态", text)
        self.assertNotIn("锁定待发", text)
        self.assertIn("acc_1", text)

    def test_open_card_and_read_waits_for_body_and_scrolls_to_top(self) -> None:
        sess = XhsBrowserSession(Path(self.tmp_dir.name) / "sess_body", headless=True)
        sess.context = object()
        nid = "6b121cb3000000000d03a6d2"
        tracker = {
            "feed_payloads": [],
            "comment_payloads": [],
            "top_comment_payloads": [],
            "api_events": [],
        }
        fake_page = mock.MagicMock()
        fake_page.url = f"https://www.xiaohongshu.com/search_result?keyword=test"
        fake_page.is_closed.return_value = False
        fake_page.get_by_role.return_value.first.wait_for.side_effect = TimeoutError("alive")
        fake_page.locator.return_value.count.return_value = 1

        scroll_calls = []

        def _fake_eval(js, *_a):
            scroll_calls.append(str(js))
            return None

        fake_page.evaluate.side_effect = _fake_eval

        def _fake_wait_timeout(_ms):
            # Simulate /feed payload arriving shortly after the DOM modal shell renders without desc
            if not tracker["feed_payloads"]:
                tracker["feed_payloads"].append(
                    {
                        "data": {
                            "items": [
                                {
                                    "id": nid,
                                    "note_card": {
                                        "note_id": nid,
                                        "title": "三人团蹲互拼",
                                        "desc": "完整帖子正文在这里",
                                        "type": "normal",
                                        "user": {"user_id": "u1", "nickname": "楼主"},
                                        "interact_info": {"liked_count": "3", "comment_count": "0"},
                                    },
                                }
                            ]
                        }
                    }
                )

        fake_page.wait_for_timeout.side_effect = _fake_wait_timeout
        sess.page = fake_page

        fake_card_loc = object()
        find_seq = iter([None, fake_card_loc])

        with (
            mock.patch.object(sess, "_find_visible_card_link", side_effect=lambda *_a, **_k: next(find_seq, fake_card_loc)),
            mock.patch.object(sess._xhs, "_attach_network_tracker", return_value=tracker),
            mock.patch.object(sess._xhs, "_detach_network_tracker"),
            mock.patch.object(sess._xhs, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(
                sess._xhs,
                "_dom_extract_note_detail",
                return_value={"note_id": nid, "note_url": fake_page.url, "title": "三人团蹲互拼", "desc": "", "images": ["a.jpg"], "comment_count": 0, "comments": []},
            ),
            mock.patch.object(sess, "_get_scroller_box", return_value=None),
            mock.patch.object(sess, "_collect_visible_modal_comment_ids", return_value=[]),
            mock.patch("platforms.xhs_actions.human_click_locator"),
            mock.patch("platforms.xhs_actions.human_pause"),
        ):
            res = sess.open_card_and_read(nid, max_comments=25)

        self.assertTrue(res["ok"])
        self.assertEqual(res["detail"]["desc"], "完整帖子正文在这里")
        self.assertTrue(any("window.scrollTo(0, 0)" in s for s in scroll_calls))

    def test_verify_comment_by_url_paginates_past_page1_and_releases_idle_memory(self) -> None:
        sess = XhsBrowserSession(Path(self.tmp_dir.name) / "sess_vf", headless=True)
        sess.context = object()
        nid = "6b121cb3000000000d03a6d2"
        goto_urls = []

        fake_page = mock.MagicMock()
        fake_page.url = f"https://www.xiaohongshu.com/explore/{nid}"
        fake_page.is_closed.return_value = False
        fake_page.get_by_role.return_value.first.wait_for.side_effect = TimeoutError("alive")

        def _goto(u, **_kw):
            goto_urls.append(str(u))
            fake_page.url = str(u)

        fake_page.goto.side_effect = _goto
        sess.page = fake_page

        p1 = {
            "data": {
                "has_more": True,
                "comments": [{"id": f"c_{i}", "content": f"留言{i}", "user_info": {"nickname": "路人"}} for i in range(18)],
            }
        }
        p2 = {
            "data": {
                "has_more": False,
                "comments": [{"id": "c_target_99", "content": "我的评论", "like_count": 3, "user_info": {"nickname": "我"}}],
            }
        }
        tracker = {"comment_payloads": [p1], "top_comment_payloads": [p1], "api_events": []}
        step_calls = [0]

        def _fake_scroll_step(*_a, **_k):
            step_calls[0] += 1
            if step_calls[0] == 1:
                return True, False  # still scrolling note body, not at bottom yet
            if step_calls[0] == 2:
                tracker["comment_payloads"].append(p2)
                tracker["top_comment_payloads"].append(p2)
                return True, True
            return False, True

        with (
            mock.patch.object(sess._xhs, "_attach_network_tracker", return_value=tracker),
            mock.patch.object(sess._xhs, "_detach_network_tracker"),
            mock.patch.object(sess._xhs, "_goto_resilient", side_effect=lambda p, u, **_k: p.goto(u)),
            mock.patch.object(sess._xhs, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(sess, "_get_scroller_box", return_value={"x": 100, "y": 200, "width": 300, "height": 500}),
            mock.patch.object(sess, "_scroll_comments_step", side_effect=_fake_scroll_step),
        ):
            v_res = sess.verify_comment_by_url(
                f"https://www.xiaohongshu.com/explore/{nid}",
                comment_id="c_target_99",
                expected_text="我的评论",
                max_comments=100,
            )

        self.assertTrue(v_res["ok"])
        self.assertEqual(v_res["verdict"], "visible")
        self.assertEqual(v_res["scanned_comments"], 19)
        self.assertEqual(step_calls[0], 2)
        self.assertEqual(goto_urls, [f"https://www.xiaohongshu.com/explore/{nid}"])

        self.assertTrue(sess.release_idle_memory())
        self.assertEqual(goto_urls[-1], "about:blank")

    def test_human_click_locator_centers_and_falls_back_on_header_obstruction(self) -> None:
        evals = []
        clicks = []

        class _FakeLoc:
            def wait_for(self, **_kw):
                pass

            def evaluate(self, js, *_a):
                evals.append(str(js))
                if "elementFromPoint" in str(js):
                    return False  # simulate sticky search header blocking mouse point
                return None

            def bounding_box(self):
                return {"x": 100.0, "y": 50.0, "width": 200.0, "height": 40.0}

            def click(self, **_kw):
                clicks.append(True)

        fake_page = mock.MagicMock()
        fake_page.evaluate.return_value = 900.0
        with mock.patch("platforms.xhs_actions.human_pause"):
            human_click_locator(fake_page, _FakeLoc())

        self.assertTrue(any("block: 'center'" in e for e in evals))
        self.assertFalse(fake_page.mouse.down.called)
        self.assertEqual(len(clicks), 1)

    def test_verify_only_account_never_comments_and_idle_releases_memory(self) -> None:
        self.store.save_item({"item_id": "it1", "title": "商品", "keywords": ["词A"]})
        accounts = [
            {"account_id": "acc_1", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "a1"), "enabled": True, "can_comment": True},
            {"account_id": "acc_2", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "a2"), "enabled": True, "can_comment": False},
        ]
        created_sessions: dict[str, _FakeXhsSession] = {}

        def _make_sess(acc, **_kw):
            aid = acc["account_id"]
            s = _FakeXhsSession(aid)
            s.search_script["词A"] = {"ok": True, "items": []}
            created_sessions[aid] = s
            return s

        fake_clock = [1000.0]

        def _clock():
            fake_clock[0] += 10.0
            return fake_clock[0]

        res_d = run_serial_daemon(
            accounts=accounts,
            store=self.store,
            session_factory=_make_sess,
            intervals={"browse_comment": 3600, "reply_followup": 3600, "verify_others": 7200},
            max_ticks=2,
            poll_sleep_sec=0.01,
            clock_fn=_clock,
        )
        self.assertTrue(res_d["ok"])
        self.assertEqual(res_d["executed"], 1)
        self.assertIn("acc_1", created_sessions)
        self.assertIn(("release_idle_memory", (), {}), created_sessions["acc_1"].calls)
        if "acc_2" in created_sessions:
            acc2_methods = [c[0] for c in created_sessions["acc_2"].calls]
            self.assertNotIn("search_keyword", acc2_methods)
            self.assertNotIn("list_comment_notifications", acc2_methods)

        sess_v = _FakeXhsSession("acc_2")
        skip_bc = run_browse_comment_flow(sess_v, self.store, accounts[1], now_ts=1000)
        self.assertTrue(skip_bc["skipped"])
        self.assertEqual(skip_bc["skip_reason"], "verify_only")
        skip_fw = run_followup_flow(sess_v, self.store, accounts[1], now_ts=1000)
        self.assertTrue(skip_fw["skipped"])
        self.assertEqual(skip_fw["skip_reason"], "verify_only")
        self.assertEqual(sess_v.calls, [])

        rep = self.store.build_status_report(accounts, source="xiaohongshu", daily_limit=24, now_ts=1000)
        rep_txt = format_status_report(rep)
        self.assertIn("👀仅抽检", rep_txt)

        # 验证按账号 headless 解析及父评楼中楼展开抽检
        self.assertFalse(_resolve_account_headless({"account_id": "a1", "headless": False}, False))
        self.assertTrue(_resolve_account_headless({"account_id": "a2", "headless": True}, False))
        self.assertTrue(_resolve_account_headless({"account_id": "a1", "headless": False}, True))

        sess_hl: dict[str, bool] = {}

        def _make_hl_sess(acc, *, headless=False, **_kw):
            sess_hl[acc["account_id"]] = headless
            s = _FakeXhsSession(acc["account_id"])
            s.search_script["词A"] = {"ok": True, "items": []}
            return s

        run_once(
            self.store,
            tasks=("browse_comment", "verify_others"),
            accounts=[
                {"account_id": "acc_win", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "w"), "enabled": True, "can_comment": True, "headless": False},
                {"account_id": "acc_hl", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "h"), "enabled": True, "can_comment": False, "headless": True},
            ],
            headless=False,
            session_factory=_make_hl_sess,
            now_ts=1000,
        )
        self.assertFalse(sess_hl["acc_win"])
        self.assertTrue(sess_hl["acc_hl"])

        # verify_comment_by_url 遇到 parent_comment_id 且首屏未见子评时自动展开楼中楼
        sess_exp = XhsBrowserSession(Path(self.tmp_dir.name) / "sess_exp", headless=True)
        sess_exp.context = object()
        nid_exp = "6b121cb3000000000d03a6d2"
        fake_page_exp = mock.MagicMock()
        fake_page_exp.url = f"https://www.xiaohongshu.com/explore/{nid_exp}"
        fake_page_exp.is_closed.return_value = False
        fake_page_exp.get_by_role.return_value.first.wait_for.side_effect = TimeoutError("alive")
        sess_exp.page = fake_page_exp
        tracker_exp = {
            "comment_payloads": [
                {
                    "data": {
                        "has_more": False,
                        "comments": [
                            {
                                "id": "c_parent_1",
                                "content": "我的主评",
                                "sub_comment_count": "2",
                                "sub_comments": [],
                                "user_info": {"nickname": "我"},
                            }
                        ],
                    }
                }
            ],
            "top_comment_payloads": [{"data": {"has_more": False}}],
            "api_events": [],
        }
        expand_calls = []

        def _fake_expand(_page, pid):
            expand_calls.append(pid)
            tracker_exp["comment_payloads"].append(
                {
                    "data": {
                        "comments": [
                            {
                                "id": "c_sub_followup",
                                "content": "我放我主页第一篇笔记里了，点我头像看一眼就行",
                                "like_count": "1",
                                "target_comment": {"id": "c_parent_1"},
                                "user_info": {"nickname": "我"},
                            }
                        ]
                    }
                }
            )
            return True

        with (
            mock.patch.object(sess_exp._xhs, "_attach_network_tracker", return_value=tracker_exp),
            mock.patch.object(sess_exp._xhs, "_detach_network_tracker"),
            mock.patch.object(sess_exp._xhs, "_goto_resilient"),
            mock.patch.object(sess_exp._xhs, "_check_risk_or_offline", return_value=("", "")),
            mock.patch.object(sess_exp._xhs, "_try_expand_sub_comments", side_effect=_fake_expand),
            mock.patch.object(sess_exp, "_get_scroller_box", return_value=None),
        ):
            res_exp = sess_exp.verify_comment_by_url(
                f"https://www.xiaohongshu.com/explore/{nid_exp}",
                comment_id="c_sub_followup",
                expected_text="点我头像看一眼就行",
                parent_comment_id="c_parent_1",
                max_comments=100,
            )
        self.assertEqual(expand_calls, ["c_parent_1"])
        self.assertTrue(res_exp["ok"])
        self.assertEqual(res_exp["verdict"], "visible")


if __name__ == "__main__":
    unittest.main()
