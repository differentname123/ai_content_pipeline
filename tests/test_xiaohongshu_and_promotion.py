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
    XhsClient,
    build_xhs_note_url,
    detect_xhs_risk_or_offline,
    match_verified_comment,
    parse_xhs_comments,
    parse_xhs_count,
    parse_xhs_date_text,
    parse_xhs_note_url,
    to_standard_post,
)
from promotion.runner import format_status_report, run_once, run_parallel_workers
from promotion.store import PromoStore, make_action
from promotion.workers import (
    _build_item_cards_view,
    collect_posts,
    dispatch_replies,
    generate_followup_replies,
    generate_post_replies,
    generate_replies,
    patrol_comments,
)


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


class _FakeXhsClient:
    def __init__(self, *, fail_dir_token: str = "") -> None:
        self.fail_dir_token = fail_dir_token
        self.sent: list[tuple[str, str, str, str]] = []
        self.verify_script: dict[str, dict] = {}
        self.default_verdict = {"ok": True, "verdict": "visible", "likes": 1, "sub_replies": []}

    def post_comment(
        self,
        note_url,
        text,
        user_data_dir,
        *,
        reply_to_comment_id="",
        image_paths=None,
        dry_run=False,
        headless=False,
    ):
        s_dir = str(user_data_dir)
        if self.fail_dir_token and self.fail_dir_token in s_dir:
            return {"ok": False, "error_code": "RISK_CONTROL_BLOCKED", "message": "验证码拦截", "is_risk_blocked": True}
        cid = f"cm_{len(self.sent) + 1}"
        self.sent.append((s_dir, note_url, text, reply_to_comment_id))
        return {"ok": True, "comment_id": cid, "sent_with_images": False, "dry_run": dry_run}

    def verify_comment_visible(
        self,
        note_url,
        *,
        comment_id="",
        expected_text="",
        reply_to_comment_id="",
        viewer_user_data_dir="",
        max_comments=80,
        headless=True,
    ):
        if comment_id and comment_id in self.verify_script:
            return dict(self.verify_script[comment_id])
        return dict(self.default_verdict)


class TestPromotionDecoupledModules(unittest.TestCase):
    def setUp(self) -> None:
        self.env = _TempMongoEnv()
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = PromoStore(db=self.env.db)

    def tearDown(self) -> None:
        self.env.close()
        self.tmp_dir.cleanup()

    def test_two_collections_only_and_upstream_keywords_required(self) -> None:
        cols = sorted(c for c in self.env.db.list_collection_names() if c.startswith("promo_"))
        self.assertEqual(cols, ["promo_items", "promo_posts"])

        # 上游未提供关键词时直接报错提示，绝不调大模型瞎编搜索词
        self.store.save_item({"item_id": "it_empty", "title": "未填词商品", "keywords": []})
        empty_res = collect_posts(self.store)
        self.assertFalse(empty_res["ok"])
        self.assertIn("keywords", empty_res["message"])

        img = Path(self.tmp_dir.name) / "pic.png"
        img.write_bytes(b"img")
        saved = self.store.save_item(
            {
                "item_id": "it_manual",
                "title": "维达抽纸 24包",
                "price": 29.9,
                "keywords": ["维达抽纸好价", "家用抽纸囤货"],
                "images": [str(img)],
            },
            validate_local_images=True,
            copy_local_images=True,
            image_store_dir=Path(self.tmp_dir.name) / "archived",
        )
        self.assertIn("archived", saved["images"][0])

        captured = {}

        def _fake_harvest(kws, **_kwargs):
            captured["kws"] = list(kws)
            return {"platform_errors": {}, "platform_health": {}, "total_posts": 0}

        c_res = collect_posts(self.store, harvest_fn=_fake_harvest)
        self.assertTrue(c_res["ok"])
        self.assertEqual(captured["kws"], ["维达抽纸好价", "家用抽纸囤货"])

    def test_two_stage_branch_a_incremental_and_all_decision_reasons(self) -> None:
        # 3 份独立外置提示词均存在且保持纯抽象原则（零具体案例词锚定）
        prompt_dir = Path(__file__).resolve().parent.parent / "prompt" / "promotion"
        for fname in ("batch_screen.md", "reply_post_and_comments.md", "reply_followup.md"):
            tpl_path = prompt_dir / fname
            self.assertTrue(tpl_path.is_file(), f"缺少提示词文件: {fname}")
            tpl_text = tpl_path.read_text(encoding="utf-8")
            for forbidden_anchor in ("十九块九", "维达", "拼团月卡"):
                self.assertNotIn(forbidden_anchor, tpl_text)

        now = 1_765_000_000
        long_detail = "步骤1到N详细操作说明-" + ("无截断保留细节-" * 25) + "【末尾关键注意点】"
        self.store.save_item(
            {
                "item_id": "ai_vip",
                "title": "AI 会员四人拼团月卡",
                "price": 19.9,
                "price_desc": "19.9元/月",
                "summary": "独立会话记录不串号",
                "detail": long_detail,
                "keywords": ["AI会员太贵", "GPT怎么买划算"],
            }
        )

        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        # 刻意放一篇不含任何关键词且标记 is_commercial=True、正文超过 2500 字的帖子，验证不会被擅自过滤或截断
        long_desc = "无匹配关键词但是确实有潜在需求-" + ("正文不截断测试内容" * 200) + "【末尾不截断校验标记】"
        reject_post = normalize_and_enrich_post_schema(
            to_standard_post(
                {
                    "note_id": "675a00000000000000000001",
                    "title": "日常工作体验记录",
                    "desc": long_desc,
                    "is_commercial": True,
                    "publish_time": now - 3600,
                }
            )
        )
        user_post = normalize_and_enrich_post_schema(
            to_standard_post(
                {
                    "note_id": "675a00000000000000000002",
                    "title": "日常写周报，GPT官网好贵",
                    "desc": "只想找个稳定一点的办公工具",
                    "xsec_token": "tok_read_only",
                    "publish_time": now - 30 * 86400,
                    "comments": [
                        {
                            "reply_id": "c_skip_1",
                            "parent_id": "675a00000000000000000002",
                            "author_name": "路人",
                            "content": "求个搞笑表情包",
                            "likes": 12,
                        },
                        {
                            "reply_id": "c_ask_1",
                            "parent_id": "675a00000000000000000002",
                            "author_name": "小王",
                            "content": "官网月付确实肉疼，一直在找稳定不掉线的替代方案",
                            "likes": 8,
                        },
                    ],
                },
                search_keywords=["AI会员太贵"],
            )
        )
        hmgr.upsert_posts([reject_post, user_post])

        screen_calls = []
        reply_calls = []

        def _screen_llm(prompt: str, prompt_meta: dict):
            screen_calls.append((prompt, prompt_meta))
            if "c_inc_1" in prompt:
                return {
                    "results": [
                        {
                            "post_key": "xiaohongshu:675a00000000000000000002",
                            "worth_deep_gen": True,
                            "reason": "新增评论里出现真实选购提问",
                        }
                    ]
                }
            return {
                "results": [
                    {
                        "post_key": "xiaohongshu:675a00000000000000000001",
                        "worth_deep_gen": False,
                        "reason": "初筛判定无回复必要",
                    },
                    {
                        "post_key": "xiaohongshu:675a00000000000000000002",
                        "worth_deep_gen": True,
                        "reason": "主帖与评论区均体现成本替换需求",
                    },
                ]
            }

        def _reply_llm(prompt: str, prompt_meta: dict):
            reply_calls.append((prompt, prompt_meta))
            if "c_inc_1" in prompt:
                return {
                    "replies": [
                        {
                            "target_type": "comment",
                            "target_comment_id": "c_inc_1",
                            "item_id": "",
                            "text": "可以去我们网站或看我主页了解全站工具合集。",
                            "reason": "推荐整体网站且不受词表限制",
                        }
                    ],
                    "skipped_targets": [
                        {"target_type": "comment", "target_comment_id": "c_inc_2", "reason": "纯点赞表情无需回复"}
                    ],
                    "post_decision_reason": "增量重审 5 条新评，回应其中 1 条实问",
                }
            return {
                "replies": [
                    {
                        "target_type": "comment",
                        "target_comment_id": "c_ask_1",
                        "item_id": "ai_vip",
                        "text": "可以私信或看主页了解四人拼团，独立会话比较稳。",
                        "reason": "直接契合需求且不被擅自拦截词卡住",
                    },
                    {
                        "target_type": "post",
                        "target_comment_id": "",
                        "item_id": "ai_vip",
                        "text": "如果写周报用量稳定，找靠谱朋友四人合租人均十九块九够用了。",
                        "reason": "匹配主帖诉求",
                    },
                ],
                "skipped_targets": [
                    {"target_type": "comment", "target_comment_id": "c_skip_1", "reason": "非商品需求求表情包"}
                ],
                "post_decision_reason": "主帖及 1 条高意向评论已回复，跳过 1 条无关评论",
            }

        out = generate_post_replies(
            self.store,
            platform="xiaohongshu",
            batch_size=20,
            incremental_min_delta=5,
            now_ts=now,
            screen_llm_fn=_screen_llm,
            reply_llm_fn=_reply_llm,
        )
        # 不包含关键词、带商业标记的帖子同样完整送入 20 篇批筛，且超长正文完全不截断
        self.assertEqual(out["posts_scanned"], 2)
        self.assertEqual(out["screen_batches"], 1)
        self.assertEqual(out["screen_passed"], 1)
        self.assertEqual(out["screen_rejected"], 1)
        self.assertEqual(out["actions_ready"], 2)
        self.assertEqual(len(screen_calls), 1)
        self.assertEqual(screen_calls[0][1]["prompt_file"], "batch_screen.md")
        self.assertIn("【末尾不截断校验标记】", screen_calls[0][0])
        self.assertEqual(len(reply_calls), 1)
        self.assertEqual(reply_calls[0][1]["prompt_file"], "reply_post_and_comments.md")
        self.assertIn("【末尾关键注意点】", reply_calls[0][0])

        # 验证过与不过的原因全部留档，且公共原帖库无推广字段污染
        p_rej = self.store.get_promo_post("xiaohongshu:675a00000000000000000001")
        p_usr = self.store.get_promo_post("xiaohongshu:675a00000000000000000002")
        assert p_rej and p_usr
        self.assertFalse(p_rej["screen_passed"])
        self.assertEqual(p_rej["screen_reason"], "初筛判定无回复必要")
        self.assertTrue(p_usr["screen_passed"])
        self.assertEqual(p_usr["screen_reason"], "主帖与评论区均体现成本替换需求")
        self.assertEqual(len(p_rej["decision_logs"]), 1)
        self.assertGreaterEqual(len(p_usr["decision_logs"]), 4)
        self.assertEqual(p_usr["actions"][0]["designated_account"], "")
        self.assertEqual(p_usr["actions"][0]["status"], "ready")

        raw_user = self.env.db["harvested_social_posts"].find_one({"post_id": "675a00000000000000000002"}, {"_id": 0})
        self.assertNotIn("actions", raw_user)
        self.assertNotIn("decision_logs", raw_user)

        # 新增 3 条评论 (< 5)：不触发重审
        for i in range(1, 4):
            user_post["comments"].append({"reply_id": f"c_small_{i}", "parent_id": "675a00000000000000000002", "author_name": "甲", "content": f"围观{i}", "likes": 1})
        hmgr.upsert_posts([user_post])
        screen_calls.clear()
        out_small = generate_post_replies(self.store, platform="xiaohongshu", incremental_min_delta=5, now_ts=now + 20, screen_llm_fn=_screen_llm, reply_llm_fn=_reply_llm)
        self.assertEqual(out_small["posts_scanned"], 0)
        self.assertEqual(len(screen_calls), 0)

        # 再新增 2 条（累计增量 >= 5）：触发增量重新初筛 + 精写（且允许返回空 item_id 推荐整体网站）
        user_post["comments"].append({"reply_id": "c_inc_1", "parent_id": "675a00000000000000000002", "author_name": "小张", "content": "怎么拼比较靠谱？", "likes": 3})
        user_post["comments"].append({"reply_id": "c_inc_2", "parent_id": "675a00000000000000000002", "author_name": "路人乙", "content": "哈哈", "likes": 1})
        hmgr.upsert_posts([user_post])

        screen_calls.clear()
        reply_calls.clear()
        out_inc = generate_post_replies(self.store, platform="xiaohongshu", incremental_min_delta=5, now_ts=now + 60, screen_llm_fn=_screen_llm, reply_llm_fn=_reply_llm)
        self.assertEqual(out_inc["screen_passed"], 1)
        self.assertEqual(out_inc["actions_created"], 1)
        self.assertIn("c_inc_1", reply_calls[0][0])
        self.assertNotIn("c_skip_1", reply_calls[0][0])

    def test_patrol_syncs_raw_keeps_objective_threads_and_dispatch_irreversible(self) -> None:

        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        hmgr.upsert_posts(
            [
                normalize_and_enrich_post_schema(
                    to_standard_post(
                        {
                            "note_id": "n1",
                            "title": "抽纸测评",
                            "desc": "对比几款抽纸",
                            "xsec_token": "t1",
                            "publish_time": 1_765_000_000,
                        }
                    )
                )
            ]
        )

        # 构造两条已生成动作：一条专用给 acc_2（追问），一条通用（acc_1/acc_2 都可领）
        self.store.save_deep_gen_result(
            {"source": "xiaohongshu", "post_id": "n1", "post_url": "https://www.xiaohongshu.com/explore/n1?xsec_token=t1"},
            scan_status="matched",
            scan_note="测试发送",
            comments_count=0,
            new_actions=[
                make_action(action_id="a_gen", text="通用评论：先领首页隐藏券拍两件更划算。", designated_account="", status="ready", created_at=1000),
                make_action(action_id="a_ded", text="专用追问：是三层加厚那款。", designated_account="acc_2", target_type="comment", target_comment_id="c_u1", status="ready", created_at=2000),
            ],
            now_ts=2000,
        )

        acc1 = {"account_id": "acc_1", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "post_1"), "enabled": True, "resume_after": ""}
        acc2 = {"account_id": "acc_2", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "post_2"), "enabled": True, "resume_after": ""}
        viewer_dir = str(Path(self.tmp_dir.name) / "xhs_pull")

        # acc_1 触发风控失败：最高安全铁律下该条评论直接标 failed，绝不退回 ready 让其他账号重发
        client_fail = _FakeXhsClient(fail_dir_token="post_1")
        res_disp = dispatch_replies(self.store, platform="xiaohongshu", poster_accounts=[acc1, acc2], limit=0, now_ts=5000, xhs_client=client_fail)
        self.assertEqual(res_disp["sent"], 1)
        self.assertEqual(res_disp["failed"], 1)
        post_after_disp = self.store.get_promo_post("xiaohongshu:n1")
        assert post_after_disp
        by_id = {a["action_id"]: a for a in post_after_disp["actions"]}
        self.assertEqual(by_id["a_gen"]["status"], "failed")
        self.assertEqual(by_id["a_ded"]["status"], "sent")
        self.assertEqual(by_id["a_ded"]["sent_by_account"], "acc_2")

        # 测试先专用后通用：同一账号有专有与通用两条 ready 时，必先领专有
        self.store.save_deep_gen_result(
            {"source": "xiaohongshu", "post_id": "n2", "post_url": "https://www.xiaohongshu.com/explore/n2?xsec_token=t2"},
            scan_status="matched",
            scan_note="测试顺序",
            comments_count=0,
            new_actions=[
                make_action(action_id="b_gen", text="后领通用", designated_account="", status="ready", created_at=100),
                make_action(action_id="b_ded", text="先领专用", designated_account="acc_2", target_type="comment", target_comment_id="c_b_ded", status="ready", created_at=999),
            ],
            now_ts=1000,
        )
        claimed1 = self.store.claim_next_ready_action("xiaohongshu", "acc_2", now_ts=5050)
        claimed2 = self.store.claim_next_ready_action("xiaohongshu", "acc_2", now_ts=5051)
        assert claimed1 and claimed2
        self.assertEqual(claimed1[1]["action_id"], "b_ded")
        self.assertEqual(claimed1[1]["status"], "claimed")
        self.assertEqual(claimed2[1]["action_id"], "b_gen")

        # 巡逻任务：全量巡逻近 24h（按时间顺序），原样客观保留 thread_replies（含我方自己的回复）并回写公共原帖库
        client_patrol = _FakeXhsClient()
        self_blk = patrol_comments(self.store, platform="xiaohongshu", observer_user_data_dir=acc2["user_data_dir"], poster_accounts=[acc2], now_ts=5100, xhs_client=client_patrol)
        self.assertEqual(self_blk["details"][0]["error_code"], "SELF_VERIFY_FORBIDDEN")

        client_patrol.verify_script["cm_1"] = {
            "ok": True,
            "verdict": "visible",
            "likes": 9,
            "sub_replies": [
                {"reply_id": "cm_1", "author_name": "我自己", "content": "专用追问：是三层加厚那款。", "create_time": 5000},
                {"reply_id": "cm_new_sub", "author_name": "路人", "content": "谢谢解答，准备下单试试", "create_time": 5050},
            ],
            "all_comments": [
                {"reply_id": "cm_1", "parent_id": "n1", "author_name": "我自己", "content": "专用追问：是三层加厚那款。", "likes": 9, "create_time": 5000},
                {"reply_id": "cm_new_sub", "parent_id": "cm_1", "author_name": "路人", "content": "谢谢解答，准备下单试试", "likes": 0, "create_time": 5050},
            ],
            "note_detail": {
                "note_id": "n1",
                "title": "抽纸测评",
                "desc": "对比几款抽纸",
                "liked_count": 88,
                "comment_count": 2,
                "publish_time": 1_765_000_000,
            },
        }
        p_res = patrol_comments(self.store, platform="xiaohongshu", observer_user_data_dir=viewer_dir, poster_accounts=[acc2], window_hours=24, now_ts=5200, xhs_client=client_patrol)
        self.assertEqual(p_res["visible"], 1)
        self.assertEqual(p_res["synced_raw_posts"], 1)

        # 验证 thread_replies 原样保留了包括我方自身发言 cm_1 在内的全部对话，且公共原帖库已拿到新评论与 88 赞
        p_after_patrol = self.store.get_promo_post("xiaohongshu:n1")
        assert p_after_patrol
        ded_act = next(a for a in p_after_patrol["actions"] if a["action_id"] == "a_ded")
        self.assertEqual([r["comment_id"] for r in ded_act["thread_replies"]], ["cm_1", "cm_new_sub"])
        raw_synced = self.env.db["harvested_social_posts"].find_one({"post_id": "n1"}, {"_id": 0})
        self.assertEqual(raw_synced["engagement"]["like_count"], 88)
        self.assertEqual(len(raw_synced["comments"]), 2)
        self.assertNotIn("actions", raw_synced)

        # 验证连续 2 条折叠暂停与人工解冻恢复
        self.store.save_deep_gen_result(
            {"source": "xiaohongshu", "post_id": "n3"},
            scan_status="matched",
            scan_note="fold",
            comments_count=0,
            new_actions=[
                make_action(action_id="f1", status="sent", sent_by_account="acc_fold", sent_at=4000, visibility="folded"),
                make_action(action_id="f2", target_type="comment", target_comment_id="c_f2", status="sent", sent_by_account="acc_fold", sent_at=4500, visibility="folded"),
            ],
            now_ts=4500,
        )
        acc_fold = {"account_id": "acc_fold", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "pf"), "enabled": True, "resume_after": ""}
        self.assertEqual(self.store.check_account_available(acc_fold, consecutive_folded_limit=2, now_ts=5300)["state"], "folded_paused")
        self.assertTrue(self.store.check_account_available(dict(acc_fold, resume_after=4600), consecutive_folded_limit=2, now_ts=5300)["allowed"])

    def test_parallel_workers_and_independent_branch_b_followup_closed_loop(self) -> None:
        self.store.save_item(
            {
                "item_id": "tissue_24",
                "title": "维达抽纸 24包",
                "price": 29.9,
                "price_desc": "领首页满减券拍2件实付29.9元共24包",
                "summary": "三层加厚不掉屑",
                "detail": "先领首页隐藏券，加购2件一起拍",
                "keywords": ["维达抽纸"],
                "enabled": True,
            }
        )
        self.store.save_deep_gen_result(
            {
                "source": "xiaohongshu",
                "post_id": "n_follow",
                "post_url": "https://www.xiaohongshu.com/explore/n_follow?xsec_token=tk",
                "post_title": "家里抽纸快用完了有推荐吗",
            },
            scan_status="matched",
            scan_note="历史已发",
            comments_count=0,
            new_actions=[
                make_action(
                    action_id="act_init_1",
                    item_id="retired_item_001",
                    target_type="post",
                    text="领首页隐藏券拍两件24包实付29.9。",
                    status="sent",
                    sent_by_account="acc_1",
                    sent_comment_id="cm_ours_1",
                    sent_at=2000,
                    visibility="visible",
                    checked_at=2500,
                )
            ],
            now_ts=2000,
        )

        client = _FakeXhsClient()
        client.verify_script["cm_ours_1"] = {
            "ok": True,
            "verdict": "visible",
            "likes": 6,
            "sub_replies": [
                {"reply_id": "cm_ours_1", "author_name": "我自己", "content": "领首页隐藏券拍两件24包实付29.9。", "create_time": 2000},
                {"reply_id": "cm_buyer_1", "author_name": "路人甲", "content": "真的只要29.9吗？会不会很薄？", "create_time": 4200},
            ],
        }

        acc1 = {"account_id": "acc_1", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "p1"), "enabled": True}
        acc2 = {"account_id": "acc_2", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "p2"), "enabled": True}
        viewer_dir = str(Path(self.tmp_dir.name) / "xhs_pull")

        def _fake_harvest(kws, **_kwargs):
            hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
            new_post = normalize_and_enrich_post_schema(
                to_standard_post(
                    {
                        "note_id": "675a00000000000000000099",
                        "title": "维达抽纸怎么买划算",
                        "desc": "家里快用完了想囤点维达抽纸",
                        "xsec_token": "tk_new",
                        "publish_time": 4500,
                    },
                    search_keywords=list(kws),
                )
            )
            hmgr.upsert_posts([new_post])
            return {"platform_errors": {}, "platform_health": {}, "total_posts": 1}

        def _screen_llm(_prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "batch_screen.md")
            return {
                "results": [
                    {
                        "post_key": "xiaohongshu:675a00000000000000000099",
                        "worth_deep_gen": True,
                        "reason": "抽纸囤货需求匹配",
                    }
                ]
            }

        def _reply_llm(_prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "reply_post_and_comments.md")
            return {
                "replies": [
                    {
                        "target_type": "post",
                        "target_comment_id": "",
                        "item_id": "tissue_24",
                        "text": "可以领首页隐藏券加购两件一起结算，24包实付29.9。",
                        "use_images": False,
                        "reason": "匹配抽纸需求",
                    }
                ],
                "skipped_targets": [],
                "post_decision_reason": "主帖需求明确已回",
            }

        # 即使原推荐商品 retired_item_001 已下架删除，分支 B 依然照常交由大模型判断（可改推其他商品或整个网站）
        def _followup_llm(prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "reply_followup.md")
            # 分支 B 提示词收到包含我方自己发言与新追问在内的完整客观对话历史
            self.assertIn("cm_ours_1", prompt)
            self.assertIn("cm_buyer_1", prompt)
            return {
                "should_reply": True,
                "item_id": "",
                "text": "那款暂时下架了，可以看看我们网站其他几款加厚款抽纸。",
                "reason": "原商品停用后顺势推荐整体网站",
            }

        out = run_once(
            self.store,
            tasks=("collect", "patrol", "generate", "dispatch"),
            platform="xiaohongshu",
            poster_accounts=[acc2, acc1],
            observer_user_data_dir=viewer_dir,
            patrol_window_hours=48,
            dispatch_limit=0,
            now_ts=5000,
            harvest_fn=_fake_harvest,
            screen_llm_fn=_screen_llm,
            reply_llm_fn=_reply_llm,
            followup_llm_fn=_followup_llm,
            xhs_client=client,
        )

        self.assertEqual(out["patrol"]["visible"], 1)
        self.assertEqual(out["generate"]["actions_ready"], 2)
        self.assertEqual(out["dispatch"]["sent"], 2)

        post_follow = self.store.get_promo_post("xiaohongshu:n_follow")
        assert post_follow
        self.assertEqual(len(post_follow["actions"]), 2)
        self.assertEqual([r["comment_id"] for r in post_follow["actions"][0]["thread_replies"]], ["cm_ours_1", "cm_buyer_1"])
        reply_act = post_follow["actions"][1]
        self.assertEqual(reply_act["target_type"], "comment")
        self.assertEqual(reply_act["target_comment_id"], "cm_buyer_1")
        self.assertEqual(reply_act["parent_action_id"], "act_init_1")
        self.assertEqual(reply_act["designated_account"], "acc_1")
        self.assertEqual(reply_act["sent_by_account"], "acc_1")
        self.assertEqual(reply_act["status"], "sent")

        # 测试 4 个并行独立线程启动与退出
        with mock.patch("promotion.runner.PromoStore", return_value=self.store):
            rounds = run_parallel_workers(
                tasks=("collect", "patrol", "generate", "dispatch"),
                platform="xiaohongshu",
                poster_accounts=[acc1, acc2],
                observer_user_data_dir=viewer_dir,
                intervals={"collect": 60, "patrol": 60, "generate": 60, "dispatch": 60},
                max_rounds_per_task=1,
                harvest_fn=lambda *_a, **_k: {"platform_errors": {}, "platform_health": {}, "total_posts": 0},
                screen_llm_fn=lambda _p: {"results": []},
                reply_llm_fn=lambda _p: {"replies": []},
                followup_llm_fn=lambda _p: {"should_reply": False, "text": "", "reason": "跳过"},
                xhs_client=client,
            )
        self.assertEqual(rounds, {"collect": 1, "patrol": 1, "generate": 1, "dispatch": 1})

        report = self.store.build_status_report([acc1, acc2], source="xiaohongshu", now_ts=5100)
        summary_text = format_status_report(report)
        self.assertIn("推广工作台总览", summary_text)
        self.assertIn("acc_1", summary_text)

        import promotion.runner as runner_mod
        self.assertIn(runner_mod.RUN_MODE, ("daemon", "once", "status", "check_account", "login"))
        self.assertTrue(len(runner_mod.RUN_TASKS) > 0)
        self.assertTrue(set(runner_mod.RUN_TASKS).issubset(set(runner_mod.VALID_TASK_NAMES)))

    def test_clear_stale_observer_cooldown_on_runner_restart(self) -> None:
        import promotion.runner as runner_mod

        session_dir = str(Path(self.tmp_dir.name) / "xhs_pull")
        Path(session_dir).mkdir(parents=True, exist_ok=True)
        fname = f"xhs_test_restart_{uuid.uuid4().hex}.json"
        guard = BurnerHealthGuard(
            platform="xiaohongshu",
            state_filename=fname,
            session_dir=session_dir,
        )
        try:
            guard.mark_cooldown("xhs_pull", reason="RISK_CONTROL_BLOCKED: test")
            self.assertTrue(guard.check_cooldown("xhs_pull")[0])

            mock_logger = mock.MagicMock()
            cleared = runner_mod._clear_stale_observer_cooldown(
                "xiaohongshu",
                session_dir,
                mock_logger,
                state_filename=fname,
            )
            self.assertTrue(cleared)
            self.assertFalse(guard.check_cooldown("xhs_pull")[0])
            self.assertEqual(mock_logger.info.call_count, 1)
            self.assertFalse(
                runner_mod._clear_stale_observer_cooldown(
                    "xiaohongshu",
                    session_dir,
                    mock_logger,
                    state_filename=fname,
                )
            )
        finally:
            if guard.state_path.exists():
                guard.state_path.unlink()

    def test_card_prescreen_saves_all_cards_preserves_existing_and_picks_top_k(self) -> None:
        self.store.save_item(
            {
                "item_id": "site_shop",
                "title": "内部捡漏",
                "summary": "淘宝京东拼多多隐藏券与拼多多多人团互助",
                "keywords": ["拼团互助"],
                "enabled": True,
            }
        )
        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        nid_full = "675a22000000000000000001"
        nid_prior_rej = "675a22000000000000000002"
        nid_keep_p2 = "675a22000000000000000003"
        nid_keep_p1 = "675a22000000000000000004"
        nid_omitted_uncertain = "675a22000000000000000005"
        nid_reject = "675a22000000000000000006"

        # 预置 1 篇已抓完整详情与评论的原帖，验证绝不被摘要卡片覆盖降级
        hmgr.upsert_posts(
            [
                normalize_and_enrich_post_schema(
                    to_standard_post(
                        {
                            "note_id": nid_full,
                            "title": "已抓完整老帖",
                            "desc": "非常完整的历史正文，不能被摘要覆盖",
                            "publish_time": 4000,
                            "detail_fetched": True,
                            "comments": [
                                {"reply_id": "c_old_1", "parent_id": nid_full, "content": "历史评论1", "create_time": 4001},
                                {"reply_id": "c_old_2", "parent_id": nid_full, "content": "历史评论2", "create_time": 4002},
                            ],
                        },
                        search_keywords=["拼团互助"],
                    )
                )
            ]
        )
        # 预置 1 篇历史已被卡面预筛淘汰的帖子，本轮应直接跳过不再复审
        self.store.save_card_screen_result(
            {"source": "xiaohongshu", "post_id": nid_prior_rej, "post_title": "历史已淘汰"},
            decision="reject",
            priority=None,
            reason="历史明确无关",
            now_ts=3000,
        )

        mock_cards = [
            {"note_id": nid_full, "note_url": f"https://www.xiaohongshu.com/explore/{nid_full}?xsec_token=tk_new_1", "xsec_token": "tk_new_1", "title": "已抓完整老帖", "comment_count": 2, "liked_count": 5},
            {"note_id": nid_prior_rej, "note_url": f"https://www.xiaohongshu.com/explore/{nid_prior_rej}", "title": "历史已淘汰", "comment_count": 0},
            {"note_id": nid_keep_p2, "note_url": f"https://www.xiaohongshu.com/explore/{nid_keep_p2}?xsec_token=tk3", "xsec_token": "tk3", "title": "拼多多双人团互拼", "comment_count": 3},
            {"note_id": nid_keep_p1, "note_url": f"https://www.xiaohongshu.com/explore/{nid_keep_p1}?xsec_token=tk4", "xsec_token": "tk4", "title": "PDD三人团急差一人", "comment_count": 9},
            {"note_id": nid_omitted_uncertain, "note_url": f"https://www.xiaohongshu.com/explore/{nid_omitted_uncertain}?xsec_token=tk5", "xsec_token": "tk5", "title": "", "comment_count": 1},
            {"note_id": nid_reject, "note_url": f"https://www.xiaohongshu.com/explore/{nid_reject}?xsec_token=tk6", "xsec_token": "tk6", "title": "商家客服不退运费维权吐槽", "comment_count": 4},
        ]

        captured_prompt: dict[str, str] = {}

        def _fake_card_llm(prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "card_screen.md")
            captured_prompt["text"] = prompt
            # 故意漏掉 nid_omitted_uncertain，验证默认走 uncertain 保留
            return {
                "results": [
                    {"post_key": f"xiaohongshu:{nid_keep_p2}", "decision": "keep", "priority": 2, "reason": "拼团场景较匹配"},
                    {"post_key": f"xiaohongshu:{nid_keep_p1}", "decision": "keep", "priority": 1, "reason": "最急需凑三人团，优先级最高"},
                    {"post_key": f"xiaohongshu:{nid_reject}", "decision": "reject", "priority": None, "reason": "纯维权吐槽，100%无推广潜力"},
                ]
            }

        def _fake_harvest(_kws, **kwargs):
            selector = kwargs["platform_configs"]["xiaohongshu"]["card_selector"]
            picked = selector(mock_cards, {c["note_id"]: ["拼团互助"] for c in mock_cards})
            fetched_posts = [
                normalize_and_enrich_post_schema(
                    to_standard_post(
                        {
                            "note_id": c["note_id"],
                            "note_url": c["note_url"],
                            "title": c["title"],
                            "desc": f"点开后拉到的真实正文_{c['note_id']}",
                            "detail_fetched": True,
                            "publish_time": 5000,
                            "liked_count": 11,
                            "comments": [{"reply_id": f"cm_{c['note_id']}", "parent_id": c["note_id"], "content": "蹲拼单", "create_time": 5010}],
                        },
                        search_keywords=["拼团互助"],
                    )
                )
                for c in picked
            ]
            hmgr.upsert_posts(fetched_posts)
            return {"platform_errors": {}, "platform_health": {}, "total_posts": len(fetched_posts), "new_count": len(fetched_posts), "updated_count": 0}

        res = collect_posts(
            self.store,
            platform="xiaohongshu",
            limit=20,
            detail_limit=2,
            harvest_fn=_fake_harvest,
            card_screen_llm_fn=_fake_card_llm,
        )
        self.assertTrue(res["ok"])
        cs = res["card_screen"]
        self.assertEqual(cs["kept"], 2)
        self.assertEqual(cs["uncertain"], 1)
        self.assertEqual(cs["rejected"], 1)
        self.assertEqual(cs["selected_for_detail"], 2)

        # 验证老帖完整正文、评论与 detail_fetched=True 绝对保留
        old_saved = self.store.get_raw_post("xiaohongshu", nid_full)
        assert old_saved
        self.assertIn("非常完整的历史正文，不能被摘要覆盖", old_saved["content"]["text_content"])
        self.assertEqual(len(old_saved["comments"]), 2)
        self.assertTrue(old_saved["metadata"]["platform_extra"]["detail_fetched"])
        self.assertIn("tk_new_1", old_saved["metadata"]["url"])

        # 未点开详情的摘要卡已入库且标记 detail_fetched=False
        uncertain_raw = self.store.get_raw_post("xiaohongshu", nid_omitted_uncertain)
        assert uncertain_raw
        self.assertFalse(uncertain_raw["metadata"]["platform_extra"]["detail_fetched"])

        # AI 淘汰原因、uncertain 默认保留、优先级排序全部落库且准确
        rej_promo = self.store.get_promo_post(f"xiaohongshu:{nid_reject}")
        assert rej_promo
        self.assertFalse(rej_promo["card_screen_passed"])
        self.assertEqual(rej_promo["card_screen_decision"], "reject")
        self.assertEqual(rej_promo["scan_status"], "skipped")

        unc_promo = self.store.get_promo_post(f"xiaohongshu:{nid_omitted_uncertain}")
        assert unc_promo
        self.assertTrue(unc_promo["card_screen_passed"])
        self.assertEqual(unc_promo["card_screen_decision"], "uncertain")
        self.assertEqual(unc_promo["scan_status"], "card_kept")

        # 验证只点了 Top 2 详情（priority 1 先于 priority 2），而且仅这 2 篇已详抓的会进入分支 A 生成队列（未详抓的 uncertain 不进入）
        p1_raw = self.store.get_raw_post("xiaohongshu", nid_keep_p1)
        p2_raw = self.store.get_raw_post("xiaohongshu", nid_keep_p2)
        assert p1_raw and p2_raw
        self.assertTrue(p1_raw["metadata"]["platform_extra"]["detail_fetched"])
        self.assertTrue(p2_raw["metadata"]["platform_extra"]["detail_fetched"])

        branch_a_work = self.store.find_posts_for_branch_a(source="xiaohongshu")
        branch_a_keys = {w["post_key"] for w in branch_a_work}
        self.assertEqual(
            branch_a_keys,
            {f"xiaohongshu:{nid_full}", f"xiaohongshu:{nid_keep_p1}", f"xiaohongshu:{nid_keep_p2}"},
        )
        self.assertNotIn(f"xiaohongshu:{nid_omitted_uncertain}", branch_a_keys)

    def test_preset_comment_templates_roundtrip_rotation_and_fallback(self) -> None:
        # 1. 保存含字典与纯字符串混合的预制母句 + 无母句商品（兼容旧格式）
        saved_with_tpl = self.store.save_item(
            {
                "item_id": "item_with_tpl",
                "title": "互拼查券站",
                "summary": "互拼凑团加查券",
                "keywords": ["互拼"],
                "comment_templates": [
                    {"id": "tpl_1", "scene": "多人团", "text": "现在都有互拼网站了呀，我都在用"},
                    {"id": "tpl_2", "scene": "查隐藏券", "text": "我下单前都会去查券网站看一眼"},
                    "我懒得下软件，平时就用网页查",
                ],
                "enabled": True,
            }
        )
        saved_plain = self.store.save_item(
            {
                "item_id": "item_plain",
                "title": "普通无母句商品",
                "keywords": ["普通"],
                "enabled": True,
            }
        )

        self.assertEqual(len(saved_with_tpl["comment_templates"]), 3)
        self.assertEqual(saved_with_tpl["comment_templates"][0]["id"], "tpl_1")
        self.assertEqual(saved_with_tpl["comment_templates"][2], {"id": "tpl_3", "scene": "", "text": "我懒得下软件，平时就用网页查"})
        self.assertEqual(saved_plain["comment_templates"], [])

        # 2. _build_item_cards_view：默认不含母句池，仅精写时按“少用优先 + 轮换”输出
        screen_cards = _build_item_cards_view([saved_with_tpl, saved_plain])
        self.assertNotIn("预制评论母句池", screen_cards[0])
        self.assertNotIn("预制评论母句池", screen_cards[1])

        deep_cards_rotated = _build_item_cards_view(
            [saved_with_tpl, saved_plain],
            include_templates=True,
            template_usage={"tpl_1": 2, "tpl_2": 0, "tpl_3": 0},
            rotate_offset=1,
        )
        pool_ids = [t["id"] for t in deep_cards_rotated[0]["预制评论母句池"]]
        self.assertEqual(pool_ids, ["tpl_2", "tpl_3", "tpl_1"])
        self.assertNotIn("预制评论母句池", deep_cards_rotated[1])

        # 3. 端到端 generate_post_replies：初筛不带母句池、精写按本批使用实时轮换并记录 template_id
        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        for pid, title in [("tpl_p1", "三人团差一人"), ("tpl_p2", "买前怎么查隐藏券")]:
            hmgr.upsert_posts(
                [
                    normalize_and_enrich_post_schema(
                        to_standard_post(
                            {
                                "note_id": pid,
                                "title": title,
                                "desc": title,
                                "detail_fetched": True,
                                "publish_time": 6000,
                            },
                            search_keywords=["互拼"],
                        )
                    )
                ]
            )

        def _screen_llm(prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "batch_screen.md")
            self.assertNotIn("预制评论母句池", prompt)
            return {
                "results": [
                    {"post_key": "xiaohongshu:tpl_p1", "worth_deep_gen": True, "reason": "ok"},
                    {"post_key": "xiaohongshu:tpl_p2", "worth_deep_gen": True, "reason": "ok"},
                ]
            }

        deep_prompts: list[str] = []

        def _reply_llm(prompt: str, prompt_meta: dict):
            self.assertEqual(prompt_meta["prompt_file"], "reply_post_and_comments.md")
            self.assertIn("预制评论母句池", prompt)
            deep_prompts.append(prompt)
            if len(deep_prompts) == 1:
                return {
                    "replies": [
                        {
                            "target_type": "post",
                            "target_comment_id": "",
                            "item_id": "item_with_tpl",
                            "template_id": "tpl_1",
                            "text": "现在都有这种互拼网站啦，我自己也在用",
                            "reason": "匹配 tpl_1 轻量微调",
                        }
                    ],
                    "skipped_targets": [],
                    "post_decision_reason": "匹配母句 tpl_1",
                }
            # 第二篇调用时，tpl_1 在该批已被使用 1 次，在 JSON 中应被轮换到 tpl_2 之后
            self.assertLess(prompt.index('"id": "tpl_2"'), prompt.index('"id": "tpl_1"'))
            return {
                "replies": [
                    {
                        "target_type": "post",
                        "target_comment_id": "",
                        "item_id": "item_plain",
                        "template_id": "",
                        "text": "我自己平时买东西前也会顺手搜下",
                        "reason": "无母句商品兼容自由生成",
                    }
                ],
                "skipped_targets": [],
                "post_decision_reason": "兼容无母句商品",
            }

        res = generate_post_replies(
            self.store,
            platform="xiaohongshu",
            now_ts=6500,
            screen_llm_fn=_screen_llm,
            reply_llm_fn=_reply_llm,
        )
        self.assertEqual(res["actions_ready"], 2)

        p1 = self.store.get_promo_post("xiaohongshu:tpl_p1")
        p2 = self.store.get_promo_post("xiaohongshu:tpl_p2")
        assert p1 and p2
        first_is_p1 = "三人团差一人" in deep_prompts[0]
        first_post, second_post = (p1, p2) if first_is_p1 else (p2, p1)
        self.assertEqual(first_post["actions"][0]["template_id"], "tpl_1")
        self.assertEqual(second_post["actions"][0]["template_id"], "")
        self.assertEqual(self.store.get_recent_template_usage(source="xiaohongshu"), {"tpl_1": 1})

    def test_high_density_ops_log_summary_formatting(self) -> None:
        from promotion.runner import _format_task_summary

        snap = {
            "raw_total": 95,
            "raw_full": 5,
            "pending_gen": 5,
            "ready": 2,
            "sent": 4,
            "failed": 0,
            "visible": 3,
            "folded": 0,
        }
        cases = [
            _format_task_summary(
                "collect",
                {
                    "ok": True,
                    "total_posts": 5,
                    "card_screen": {"cards_total": 95, "cards_new": 95, "kept": 54, "uncertain": 35, "rejected": 6, "selected_for_detail": 5},
                },
                elapsed_s=209.2,
                round_idx=1,
                next_wait_min=30.0,
                snapshot=snap,
            ),
            _format_task_summary(
                "generate",
                {"ok": True, "post_branch": {"posts_scanned": 0}, "followup_branch": {"followups_scanned": 0}, "actions_ready": 0, "llm_errors": 0},
                elapsed_s=0.0,
                round_idx=1,
                next_wait_min=30.0,
            ),
            _format_task_summary(
                "generate",
                {
                    "ok": True,
                    "post_branch": {"posts_scanned": 5, "screen_passed": 4, "screen_rejected": 1},
                    "followup_branch": {"followups_scanned": 1},
                    "actions_ready": 4,
                    "llm_errors": 0,
                },
                elapsed_s=12.4,
                round_idx=2,
                next_wait_min=30.0,
                snapshot=snap,
            ),
            _format_task_summary(
                "dispatch",
                {
                    "ok": True,
                    "attempted": 0,
                    "sent": 0,
                    "failed": 0,
                    "account_statuses": {"xhs_post_1": {"allowed": True, "posts_24h": 0, "recent_folded_streak": 0}},
                },
                elapsed_s=0.0,
                round_idx=2,
                next_wait_min=5.0,
            ),
            _format_task_summary(
                "dispatch",
                {
                    "ok": True,
                    "attempted": 4,
                    "sent": 4,
                    "failed": 0,
                    "account_statuses": {"xhs_post_1": {"allowed": True, "posts_24h": 4, "recent_folded_streak": 0}},
                },
                elapsed_s=18.2,
                round_idx=4,
                next_wait_min=5.0,
                snapshot=snap,
            ),
            _format_task_summary(
                "patrol",
                {"ok": True, "checked": 4, "visible": 3, "folded": 0, "inconclusive": 1, "synced_raw_posts": 2},
                elapsed_s=8.5,
                round_idx=2,
                next_wait_min=30.0,
                snapshot=snap,
            ),
        ]
        for line in cases:
            self.assertNotIn("\n", line)
            self.assertNotIn("{", line)
            self.assertLess(len(line), 180)
        self.assertIn("扫卡95(新95)→预筛(荐54/待35/汰6)→详抓5/5", cases[0])
        self.assertIn("大盘: 帖95(详5)", cases[0])
        self.assertIn("无待处理帖/追问", cases[1])
        self.assertIn("扫帖5(过4/汰1) 追问1→新待发4条", cases[2])
        self.assertIn("待发=0 | 账号: xhs_post_1✅(24h=0,折=0)", cases[3])
        self.assertIn("尝试4→成功4/失败0", cases[4])
        self.assertIn("查4→可见3/折叠0/未决1", cases[5])

    def test_post_comment_rejects_http_461_and_missing_id_plus_daily_limit(self) -> None:
        from contextlib import contextmanager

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

        # 1) HTTP 461 + 假成功 JSON body {code: 0, success: true, data: {}} -> 必须拒绝成功并判 RISK_CONTROL_BLOCKED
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

        # 2) HTTP 200 但 data 缺少 comment_id -> 必须 Fail-Closed (COMMENT_ID_MISSING)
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

        # 3) check_account_available 单号 24h 上限拦截
        self.store.save_deep_gen_result(
            {"source": "xiaohongshu", "post_id": "n_cap"},
            scan_status="matched",
            scan_note="cap",
            comments_count=0,
            new_actions=[
                make_action(action_id="d1", status="sent", sent_by_account="acc_cap", sent_at=4800, sent_comment_id="c1"),
                make_action(action_id="d2", target_type="comment", target_comment_id="u2", status="sent", sent_by_account="acc_cap", sent_at=4900, sent_comment_id="c2"),
            ],
            now_ts=4900,
        )
        acc_cap = {"account_id": "acc_cap", "platform": "xiaohongshu", "user_data_dir": str(Path(self.tmp_dir.name) / "pc"), "enabled": True}
        st_blk = self.store.check_account_available(acc_cap, daily_limit=2, now_ts=5000)
        self.assertFalse(st_blk["allowed"])
        self.assertEqual(st_blk["state"], "daily_limit_reached")
        st_ok = self.store.check_account_available(acc_cap, daily_limit=3, now_ts=5000)
        self.assertTrue(st_ok["allowed"])

    def test_targeted_reply_scrolls_centers_clicks_expands_subcomments_and_resolves_parent(self) -> None:
        from promotion.workers import _resolve_reply_parent_id

        client = XhsClient()

        class _Btn:
            def __init__(self, on_click):
                self._on_click = on_click
                self.first = self

            def count(self):
                return 1

            def is_visible(self):
                return True

            def inner_text(self):
                return "展开 3 条回复"

            def evaluate(self, _js):
                return None

            def scroll_into_view_if_needed(self):
                pass

            def click(self, **_kw):
                self._on_click()

        class _CommentNode:
            def __init__(self, visible_ref, key, on_click):
                self._visible_ref = visible_ref
                self._key = key
                self._on_click = on_click
                self.first = self

            def count(self):
                return 1 if self._key in self._visible_ref else 0

            def evaluate(self, _js):
                return None

            def scroll_into_view_if_needed(self):
                pass

            def locator(self, _sel):
                return _Btn(self._on_click)

        class _Page:
            def __init__(self, initial_keys):
                self.visible = set(initial_keys)
                self.banner_active = False
                self.scrolls = 0
                self.show_more_clicks = 0

            def wait_for_timeout(self, _ms):
                pass

            def evaluate(self, script):
                if ".note-scroller" in script and "scrollHeight" in script:
                    self.scrolls += 1
                    self.visible.add("c_page2")
                    return True
                if ".reply-content" in script:
                    return self.banner_active
                return None

            def locator(self, sel):
                if "#comment-c_page2" in sel:
                    def _click_p2():
                        self.banner_active = True
                    return _CommentNode(self.visible, "c_page2", _click_p2)
                if "#comment-c_sub" in sel:
                    def _click_sub():
                        self.banner_active = True
                    return _CommentNode(self.visible, "c_sub", _click_sub)
                if "#comment-c_root" in sel:
                    return _CommentNode(self.visible, "c_root", lambda: None)
                if "show-more" in sel:
                    def _click_sm():
                        self.show_more_clicks += 1
                        self.visible.add("c_sub")
                    return _Btn(_click_sm) if self.show_more_clicks == 0 else _CommentNode(self.visible, "__none__", lambda: None)
                return _CommentNode(self.visible, "__none__", lambda: None)

        # 1) 目标评论在第 2 页：必须能通过 _scroll_comment_container 翻出并点击激活 .reply-content
        p_page2 = _Page(initial_keys=["c_page1"])
        tr_p2 = {"comment_payloads": [{"data": {"has_more": True, "comments": []}}], "top_comment_payloads": [{"data": {"has_more": True}}]}
        with mock.patch("platforms.xhs_actions.human_pause"):
            ok_p2 = client._click_reply_button(p_page2, "c_page2", tracker=tr_p2, max_scroll_rounds=4)
        self.assertTrue(ok_p2)
        self.assertGreaterEqual(p_page2.scrolls, 1)
        self.assertTrue(p_page2.banner_active)

        # 2) 未传父评提示的楼中楼隐藏子评：滚动后走 .show-more 兜底展开找到并回复
        p_sub = _Page(initial_keys=["c_root"])
        tr_sub = {"comment_payloads": [{"data": {"has_more": False, "comments": []}}], "top_comment_payloads": [{"data": {"has_more": False}}]}
        with mock.patch("platforms.xhs_actions.human_pause"):
            ok_sub = client._click_reply_button(p_sub, "c_sub", tracker=tr_sub, max_scroll_rounds=3)
        self.assertTrue(ok_sub)
        self.assertEqual(p_sub.show_more_clicks, 1)
        self.assertTrue(p_sub.banner_active)

        # 3) _is_reply_banner_active 若点击后未激活 .reply-content（一直 False），必须 Fail-Closed 返回 False
        p_nobanner = _Page(initial_keys=["c_page2"])
        with mock.patch.object(client, "_is_reply_banner_active", return_value=False):
            ok_nb = client._click_reply_button(p_nobanner, "c_page2", tracker=tr_sub, max_scroll_rounds=1)
        self.assertFalse(ok_nb)

        # 4) _resolve_reply_parent_id 解析楼中楼所属主评 ID（含原帖评论与 Branch B parent_action）
        hmgr = HarvestedPostManager(_FakeDbWrapper(self.env.db), collection_name="harvested_social_posts")
        hmgr.upsert_posts(
            [
                normalize_and_enrich_post_schema(
                    to_standard_post(
                        {
                            "note_id": "n_parent_res",
                            "title": "父评解析",
                            "desc": "正文",
                            "publish_time": 4000,
                            "comments": [
                                {"reply_id": "root_1", "parent_id": "n_parent_res", "content": "主评", "create_time": 4001},
                                {"reply_id": "sub_1", "parent_id": "root_1", "content": "楼中楼", "create_time": 4002},
                            ],
                        }
                    )
                )
            ]
        )
        post_stub = {
            "source": "xiaohongshu",
            "post_id": "n_parent_res",
            "actions": [{"action_id": "act_root", "sent_comment_id": "our_root_9"}],
        }
        self.assertEqual(
            _resolve_reply_parent_id(
                self.store,
                post_stub,
                {"target_type": "comment", "target_comment_id": "sub_1"},
            ),
            "root_1",
        )
        self.assertEqual(
            _resolve_reply_parent_id(
                self.store,
                post_stub,
                {"target_type": "comment", "target_comment_id": "root_1"},
            ),
            "",
        )
        self.assertEqual(
            _resolve_reply_parent_id(
                self.store,
                post_stub,
                {"target_type": "comment", "target_comment_id": "sub_follow_2", "parent_action_id": "act_root"},
            ),
            "our_root_9",
        )

        # 5) 评论正文含 "回复" span 时，必须按结构优先级点击 .interactions .reply.icon-container，绝不能先误点正文 span
        clicked_sels = []

        class _OrderCommentNode:
            def __init__(self):
                self.first = self

            def count(self):
                return 1

            def evaluate(self, _js):
                return None

            def scroll_into_view_if_needed(self):
                pass

            def locator(self, sel):
                class _SelBtn:
                    def __init__(self):
                        self.first = self

                    def count(self):
                        return 1 if sel in (".interactions .reply.icon-container", "span:has-text('回复')") else 0

                    def is_visible(self):
                        return True

                    def click(self, **_kw):
                        clicked_sels.append(sel)

                return _SelBtn()

        class _OrderPage:
            def wait_for_timeout(self, _ms):
                pass

            def evaluate(self, script):
                if ".reply-content" in script:
                    return True
                return None

            def locator(self, sel):
                if "#comment-c_dom_order" in sel:
                    return _OrderCommentNode()
                return _CommentNode(set(), "__none__", lambda: None)

        with mock.patch("platforms.xhs_actions.human_pause"):
            ok_order = client._click_reply_button(
                _OrderPage(),
                "c_dom_order",
                tracker={"comment_payloads": [], "top_comment_payloads": []},
                max_scroll_rounds=1,
            )
        self.assertTrue(ok_order)
        self.assertEqual(clicked_sels, [".interactions .reply.icon-container"])

        # 6) .show-more 兜底展开必须先 click 再标记 data-acp-expanded（防止提前设属性导致 Playwright 懒定位器失效）
        sm_events = []

        class _LazyShowMorePage:
            def __init__(self):
                self.marked = set()
                self.current_idx = 0
                self.visible = set()
                self.banner_active = False

            def wait_for_timeout(self, _ms):
                pass

            def evaluate(self, script):
                if ".reply-content" in script:
                    return self.banner_active
                return None

            def locator(self, sel):
                if "#comment-c_sub_late" in sel:
                    return _CommentNode(
                        self.visible,
                        "c_sub_late",
                        lambda: setattr(self, "banner_active", True),
                    )
                if "data-acp-expanded" in sel:
                    page_ref = self
                    while page_ref.current_idx in page_ref.marked and page_ref.current_idx < 2:
                        page_ref.current_idx += 1
                    idx = page_ref.current_idx

                    class _LazyBtn:
                        def __init__(self):
                            self.first = self

                        def count(self):
                            return 0 if idx >= 2 or idx in page_ref.marked else 1

                        def is_visible(self):
                            return idx not in page_ref.marked

                        def inner_text(self):
                            return f"展开 {idx + 1} 条回复"

                        def evaluate(self, js):
                            if "data-acp-expanded" in js:
                                page_ref.marked.add(idx)
                                sm_events.append(f"mark:{idx}")

                        def scroll_into_view_if_needed(self):
                            pass

                        def click(self, **_kw):
                            if idx in page_ref.marked:
                                raise RuntimeError("lazy locator invalidated before click")
                            sm_events.append(f"click:{idx}")
                            if idx == 1:
                                page_ref.visible.add("c_sub_late")

                    return _LazyBtn()
                return _CommentNode(self.visible, "__none__", lambda: None)

        p_lazy_sm = _LazyShowMorePage()
        tr_lazy_sm = {"comment_payloads": [{"data": {"has_more": False}}], "top_comment_payloads": [{"data": {"has_more": False}}]}
        with mock.patch("platforms.xhs_actions.human_pause"):
            ok_lazy_sm = client._click_reply_button(p_lazy_sm, "c_sub_late", tracker=tr_lazy_sm, max_scroll_rounds=1)
        self.assertTrue(ok_lazy_sm)
        self.assertEqual(sm_events, ["click:0", "mark:0", "click:1"])

        # 7) 回复目标评论等待期遭遇 /comment/page HTTP 461 (假成功体 {code:0, success:true, data:{}}) -> 不得污染载荷且必须判 RISK_CONTROL_BLOCKED
        class _Resp461:
            url = "https://edith.xiaohongshu.com/api/sns/web/v2/comment/page?note_id=675a112233445566778899aa"
            status = 461
            headers = {"verifytype": "124"}

            def json(self):
                return {"code": 0, "success": True, "data": {}}

        class _Page461Comment:
            url = "https://www.xiaohongshu.com/explore/675a112233445566778899aa"

            def __init__(self):
                self._cbs = []

            def on(self, evt, cb):
                if evt == "response":
                    self._cbs.append(cb)

            def remove_listener(self, evt, cb):
                if evt == "response" and cb in self._cbs:
                    self._cbs.remove(cb)

            def wait_for_load_state(self, *_a, **_k):
                pass

            def wait_for_timeout(self, _ms):
                for cb in list(self._cbs):
                    cb(_Resp461())

            def locator(self, _sel):
                return _CommentNode(set(), "__none__", lambda: None)

        @contextmanager
        def _ctx_461(pg):
            yield object(), pg

        captured_trackers = []
        orig_attach = client._attach_network_tracker

        def _spy_attach(pg):
            tr = orig_attach(pg)
            captured_trackers.append(tr)
            return tr

        p461_cmt = _Page461Comment()
        with (
            mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=lambda *_a, **_k: _ctx_461(p461_cmt)),
            mock.patch.object(client, "_attach_network_tracker", side_effect=_spy_attach),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_wait_user_me_online", return_value=(True, "u1", "nick")),
            mock.patch.object(client, "_inspect_dom_flags", return_value=(False, False)),
            mock.patch.object(client, "_collect_page_toasts", return_value="请求太频繁，请一分钟后再试"),
        ):
            res_461_cmt = client.post_comment(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                "你好",
                self.tmp_dir.name,
                reply_to_comment_id="c_missing",
            )
        self.assertFalse(res_461_cmt["ok"])
        self.assertEqual(res_461_cmt["error_code"], "RISK_CONTROL_BLOCKED")
        self.assertTrue(res_461_cmt["is_risk_blocked"])
        self.assertIn("请求太频繁", res_461_cmt["message"])
        self.assertEqual(captured_trackers[0]["comment_payloads"], [])
        self.assertEqual(captured_trackers[0]["top_comment_payloads"], [])

        # 8) /api/redcaptcha/v2/qr/init 即使 HTTP 200 也必须判 RISK_CONTROL_BLOCKED
        class _RespQr:
            url = "https://edith.xiaohongshu.com/api/redcaptcha/v2/qr/init"
            status = 200
            headers = {}

            def json(self):
                return {"code": 0, "success": True, "data": {}}

        p_qr = _Page461Comment()
        p_qr.wait_for_timeout = lambda _ms: [cb(_RespQr()) for cb in list(p_qr._cbs)]
        with (
            mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=lambda *_a, **_k: _ctx_461(p_qr)),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_wait_user_me_online", return_value=(True, "u1", "nick")),
            mock.patch.object(client, "_inspect_dom_flags", return_value=(False, False)),
            mock.patch.object(client, "_collect_page_toasts", return_value=""),
        ):
            res_qr = client.post_comment(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                "你好",
                self.tmp_dir.name,
                reply_to_comment_id="c_missing",
            )
        self.assertFalse(res_qr["ok"])
        self.assertEqual(res_qr["error_code"], "RISK_CONTROL_BLOCKED")
        self.assertTrue(res_qr["is_risk_blocked"])

        # 9) 评论区完全未加载 (0 载荷且 0 评论节点) 必须 3 轮内早退并返回 COMMENT_LIST_NOT_LOADED，不能空转或错报 REPLY_TARGET_NOT_FOUND
        fake_clock = [0.0]

        def _adv_monotonic():
            fake_clock[0] += 3.0
            return fake_clock[0]

        empty_scrolls = [0]

        class _EmptyCmtPage:
            url = "https://www.xiaohongshu.com/explore/675a112233445566778899aa"

            def on(self, *_a):
                pass

            def remove_listener(self, *_a):
                pass

            def wait_for_load_state(self, *_a, **_k):
                pass

            def wait_for_timeout(self, _ms):
                pass

            def evaluate(self, script):
                if ".note-scroller" in script:
                    empty_scrolls[0] += 1
                    return False
                return None

            def locator(self, _sel):
                return _CommentNode(set(), "__none__", lambda: None)

        p_empty = _EmptyCmtPage()
        with (
            mock.patch("platforms.xhs_actions.time.monotonic", side_effect=_adv_monotonic),
            mock.patch.object(client, "_scroll_comment_container", side_effect=lambda *_a: empty_scrolls.__setitem__(0, empty_scrolls[0] + 1) or False),
        ):
            ok_empty = client._click_reply_button(
                p_empty,
                "c_missing",
                tracker={"comment_payloads": [], "top_comment_payloads": [], "api_events": []},
                max_scroll_rounds=10,
            )
        self.assertFalse(ok_empty)
        self.assertEqual(empty_scrolls[0], 3)

        with (
            mock.patch("platforms.xhs_actions.open_xhs_persistent_page", side_effect=lambda *_a, **_k: _ctx_461(p_empty)),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_wait_user_me_online", return_value=(True, "u1", "nick")),
            mock.patch.object(client, "_inspect_dom_flags", return_value=(False, False)),
            mock.patch.object(client, "_collect_page_toasts", return_value=""),
            mock.patch.object(client, "_click_reply_button", return_value=False),
            mock.patch("platforms.xhs_actions.time.monotonic", side_effect=_adv_monotonic),
        ):
            res_empty = client.post_comment(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                "你好",
                self.tmp_dir.name,
                reply_to_comment_id="c_missing",
            )
        self.assertFalse(res_empty["ok"])
        self.assertEqual(res_empty["error_code"], "COMMENT_LIST_NOT_LOADED")

    def test_observer_cooldown_and_patrol_circuit_breaker_plus_load_wait(self) -> None:
        import os
        import time
        from platforms.harvesters.runtime_guards import create_xhs_observer_guard

        # 1) 小红书观察号冷却不被 Cookies mtime 改动误清除（必须显式 mark_healthy 或到期才解封）
        obs_dir = Path(self.tmp_dir.name) / "xhs_pull_test"
        cookie_path = obs_dir / "Default" / "Network" / "Cookies"
        cookie_path.parent.mkdir(parents=True, exist_ok=True)
        cookie_path.write_bytes(b"c1")
        guard = create_xhs_observer_guard(str(obs_dir), state_filename=f"xhs_test_cd_{uuid.uuid4().hex}.json")
        try:
            guard.mark_cooldown("xhs_pull", reason="RISK_CONTROL_BLOCKED: 页面触发安全验证", cooldown_sec=3600)
            self.assertTrue(guard.check_cooldown("xhs_pull")[0])

            now_mtime = cookie_path.stat().st_mtime + 20
            os.utime(cookie_path, (now_mtime, now_mtime))
            self.assertTrue(guard.check_cooldown("xhs_pull")[0])

            # 2) patrol_comments 遇风控立刻熔断本轮后续帖子并写入同一冷却护栏；下轮在冷却期直接跳过
            viewer_dir = str(obs_dir)
            poster_dir = str(Path(self.tmp_dir.name) / "xhs_post_test")
            acc = {"account_id": "acc_p", "platform": "xiaohongshu", "user_data_dir": poster_dir, "enabled": True}
            now_ts = int(time.time())
            for i in range(1, 4):
                self.store.save_deep_gen_result(
                    {"source": "xiaohongshu", "post_id": f"np_{i}", "post_title": f"待巡逻帖{i}"},
                    scan_status="matched",
                    scan_note="ok",
                    comments_count=0,
                    new_actions=[make_action(action_id=f"ap_{i}", status="sent", sent_by_account="acc_p", sent_at=now_ts - i * 10, sent_comment_id=f"cid_{i}")],
                    now_ts=now_ts - i * 10,
                )

            guard.mark_healthy("xhs_pull")
            verify_calls = []

            class _RiskPatrolClient:
                def verify_comment_visible(self, note_url, **_kw):
                    verify_calls.append(note_url)
                    return {
                        "ok": False,
                        "verdict": "inconclusive",
                        "error_code": "RISK_CONTROL_BLOCKED",
                        "is_risk_blocked": True,
                        "message": "页面触发小红书安全验证码拦截",
                    }

            res_round1 = patrol_comments(
                self.store,
                platform="xiaohongshu",
                observer_user_data_dir=viewer_dir,
                poster_accounts=[acc],
                window_hours=24,
                now_ts=now_ts,
                xhs_client=_RiskPatrolClient(),
                health_guard=guard,
            )
            self.assertEqual(len(verify_calls), 1)
            self.assertEqual(res_round1["checked"], 1)
            self.assertEqual(res_round1["inconclusive"], 1)
            self.assertTrue(guard.check_cooldown("xhs_pull")[0])

            res_round2 = patrol_comments(
                self.store,
                platform="xiaohongshu",
                observer_user_data_dir=viewer_dir,
                poster_accounts=[acc],
                window_hours=24,
                now_ts=now_ts + 60,
                xhs_client=_RiskPatrolClient(),
                health_guard=guard,
            )
            self.assertEqual(len(verify_calls), 1)
            self.assertEqual(res_round2["checked"], 0)
            self.assertTrue(res_round2.get("skipped_cooldown"))
        finally:
            if guard.state_path.exists():
                guard.state_path.unlink()

        # 3) verify_comment_visible 先等 domcontentloaded，且 _collect_comments_with_meta 遇风控立刻早退（不等满 15s）
        client = XhsClient()
        load_states = []
        waits = [0]

        class _LoadPage:
            def wait_for_load_state(self, state, **_kw):
                load_states.append(state)

            def wait_for_timeout(self, _ms):
                waits[0] += 1

        @contextmanager
        def _fake_eph(*_a, **_k):
            yield object(), _LoadPage()

        with (
            mock.patch("platforms.xhs_actions.open_xhs_ephemeral_page", side_effect=_fake_eph),
            mock.patch.object(client, "_attach_network_tracker", return_value={"comment_payloads": [], "api_events": []}),
            mock.patch.object(client, "_goto_resilient"),
            mock.patch.object(client, "_check_risk_or_offline", return_value=("RISK_CONTROL_BLOCKED", "验证码")),
        ):
            res_v = client.verify_comment_visible(
                "https://www.xiaohongshu.com/explore/675a112233445566778899aa",
                expected_text="测试评论",
            )
        self.assertEqual(load_states, ["domcontentloaded"])
        self.assertEqual(waits[0], 0)
        self.assertEqual(res_v["error_code"], "RISK_CONTROL_BLOCKED")


if __name__ == "__main__":
    unittest.main()
