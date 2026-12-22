# -*- coding: utf-8 -*-
"""X & platform automation unit tests: X retry safety, Binance WAF, x_api isolation/fallback, x_auto_publisher, x_growth."""
import inspect
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from common.post_utils import AccountIsolationError
from platforms.binance_playwright import (
    _detect_binance_logged_out,
    _detect_binance_waf_or_challenge,
    _run_binance_browser_action,
)
from platforms.playwright_base import ChallengeRequiredError
from platforms.x_api import (
    CURRENT_PROMPT_VERSION,
    _discover_tweet_ids_via_timeline,
    build_x_selection_prompt,
    extract_domain_cookies_from_user_data_dir,
    fetch_recent_viral_candidates,
    fetch_x_tweet_zero_auth,
    fetch_x_user_posts,
)
from platforms.x_auto_publisher import (
    build_account_historical_posts_block,
    build_candidate_prompt_data,
    rank_and_trim_x_candidates,
    run_single_check_cycle,
    validate_double_gates,
)
from platforms.x_playwright import _submit_x_post
from x_growth.comment_publisher import _filter_and_rank_candidates, sync_recent_comment_metrics
from x_growth.x_browser_collector import collect_and_save_posts


class _FakeLocator:
    def __init__(self, *, text="hello x", visible=True, enabled=True, count=1, aria_disabled=None, media_count=0):
        self._text = text
        self._visible = visible
        self._enabled = enabled
        self._count = count
        self._aria_disabled = aria_disabled
        self._media_count = media_count
        self.click_calls = 0
        self.first = self

    def count(self):
        return self._count

    def is_visible(self, **_kwargs):
        return self._visible

    def is_enabled(self):
        return self._enabled

    def get_attribute(self, attr):
        if attr == "aria-disabled":
            return self._aria_disabled
        if attr == "href":
            return None
        return None

    def inner_text(self):
        return self._text

    def click(self, **_kwargs):
        self.click_calls += 1

    def evaluate(self, _js):
        self.click_calls += 1
        return True

    def locator(self, selector):
        if "img" in selector or "attachments" in selector:
            return _FakeLocator(count=self._media_count, visible=False)
        return self

    def filter(self, **_kwargs):
        return self


class TestXPlaywrightSubmitRetry(unittest.TestCase):
    def _run_submit_with_watcher_factory(self, watcher_factory):
        send_btn = _FakeLocator(text="Post", visible=True, enabled=True)
        editor_box = _FakeLocator(text="hello x", visible=True, enabled=True)

        class _FakePage:
            url = "https://x.com/home"
            keyboard = MagicMock()

            def wait_for_timeout(self, _ms):
                pass

            def locator(self, _sel):
                return _FakeLocator(count=0, visible=False)

        page = _FakePage()
        container = MagicMock()
        container.locator.return_value = send_btn

        with patch("platforms.x_playwright._dismiss_overlays"), \
             patch("platforms.x_playwright._wake_x_editor", return_value=editor_box), \
             patch("platforms.x_playwright._force_caret_to_tail"), \
             patch("platforms.x_playwright._type_x_body"), \
             patch("platforms.x_playwright._dismiss_x_typeahead_if_open"), \
             patch("platforms.x_playwright._pick_trusted_send_button", return_value=send_btn), \
             patch("platforms.x_playwright.expect"), \
             patch("platforms.x_playwright.human_click", side_effect=lambda _page, btn, **_kw: btn.click()), \
             patch("platforms.x_playwright._XApiWatcher", side_effect=watcher_factory):
            post_id = _submit_x_post(page, container, content="hello x", prepared_images=[])
        return post_id, send_btn

    def test_safe_retry_triggers_only_when_zero_requests_fired(self):
        created_watchers = []

        def _factory(_page):
            w = MagicMock()
            w.primary = []
            w.primary_request_count = 0
            # First wait_primary(6000) misses response; after retry, watcher sees CreateTweet
            def _wait_primary(_ms):
                if w.wait_primary.call_count == 1:
                    return None
                w.primary_request_count = 1
                return SimpleNamespace(status=200, url="https://x.com/i/api/graphql/abc/CreateTweet")

            w.wait_primary.side_effect = _wait_primary
            created_watchers.append(w)
            return w

        with patch("platforms.x_playwright._read_x_api_verdict", return_value=(True, "999888777666555")):
            pid, btn = self._run_submit_with_watcher_factory(_factory)

        self.assertEqual(pid, "999888777666555")
        self.assertEqual(btn.click_calls, 2)  # 1 initial + 1 safe retry

    def test_no_retry_when_primary_request_already_in_flight(self):
        def _factory(_page):
            w = MagicMock()
            w.primary = []
            w.primary_request_count = 1  # Already sent over network! Must NEVER double-click!
            w.wait_primary.return_value = None
            return w

        with patch("platforms.x_playwright._read_x_api_verdict", return_value=(True, "111222333444555")):
            pid, btn = self._run_submit_with_watcher_factory(_factory)

        self.assertEqual(pid, "111222333444555")
        self.assertEqual(btn.click_calls, 1)  # Strictly single click!


class TestBinanceWafDetection(unittest.TestCase):
    def test_detects_http_405_and_human_challenge_text(self):
        fake_page = MagicMock()
        waf_405 = _detect_binance_waf_or_challenge(fake_page, response=SimpleNamespace(status=405))
        self.assertIsNotNone(waf_405)
        self.assertIn("405", waf_405)

        fake_page.evaluate.return_value = "安全验证：我们需要确认您是人类，请完成检查"
        waf_text = _detect_binance_waf_or_challenge(fake_page, response=SimpleNamespace(status=200))
        self.assertIsNotNone(waf_text)
        self.assertIn("WAF", waf_text)

        fake_page.evaluate.return_value = "币安广场正常内容"
        self.assertIsNone(_detect_binance_waf_or_challenge(fake_page, response=SimpleNamespace(status=200)))

    def test_detects_binance_logged_out_modal_and_signup_widget(self):
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

        def _make_auth_page(*, body_text, visible_ok, hidden_ok, editor_visible):
            login_probe = MagicMock()

            def _wait_for(*, state="visible", timeout=None):
                if state == "visible" and not visible_ok:
                    raise PlaywrightTimeoutError("timeout")
                if state == "hidden" and not hidden_ok:
                    raise PlaywrightTimeoutError("timeout")

            login_probe.wait_for.side_effect = _wait_for
            login_loc = MagicMock()
            login_loc.first = login_probe

            editor_probe = MagicMock()
            editor_probe.is_visible.return_value = editor_visible
            editor_loc = MagicMock()
            editor_loc.first = editor_probe

            page = MagicMock()
            page.evaluate.return_value = body_text
            page.locator.side_effect = lambda sel: editor_loc if "short-editor-inner" in sel else login_loc
            return page

        # Case 1: Session expired modal text
        page_modal = _make_auth_page(
            body_text="需要验证 登录会话已超时，请完成安全验证以保持登录状态 执行安全验证",
            visible_ok=False,
            hidden_ok=True,
            editor_visible=False,
        )
        err_modal = _detect_binance_logged_out(page_modal, wait_ms=10, settle_ms=10)
        self.assertIsNotNone(err_modal)
        self.assertIn("会话已超时", err_modal)

        # Case 2: Truly logged-out persistent signup widget (stays visible and no post editor)
        page_widget = _make_auth_page(
            body_text="币安广场",
            visible_ok=True,
            hidden_ok=False,
            editor_visible=False,
        )
        err_widget = _detect_binance_logged_out(page_widget, wait_ms=10, settle_ms=10)
        self.assertIsNotNone(err_widget)
        self.assertIn("登录", err_widget)

        # Case 3: SSR hydration flash (signup widget disappears within settle_ms)
        page_ssr_flash = _make_auth_page(
            body_text="币安广场",
            visible_ok=True,
            hidden_ok=True,
            editor_visible=False,
        )
        self.assertIsNone(_detect_binance_logged_out(page_ssr_flash, wait_ms=10, settle_ms=10))

        # Case 4: Slow hydration where signup widget lingers, but post editor is already visible
        page_slow_hydration = _make_auth_page(
            body_text="币安广场 写点什么吧",
            visible_ok=True,
            hidden_ok=False,
            editor_visible=True,
        )
        self.assertIsNone(_detect_binance_logged_out(page_slow_hydration, wait_ms=10, settle_ms=10))

        # Case 5: Healthy logged-in page (no modal text, signup widget times out)
        page_ok = _make_auth_page(
            body_text="币安广场 写点什么吧",
            visible_ok=False,
            hidden_ok=True,
            editor_visible=True,
        )
        self.assertIsNone(_detect_binance_logged_out(page_ok, wait_ms=10, settle_ms=10))

    def test_waf_error_prefix_is_not_duplicated(self):
        class _DummySession:
            def __enter__(self):
                return MagicMock(), MagicMock()

            def __exit__(self, *args):
                return False

        def _raise_prefixed(_ctx, _page):
            raise ChallengeRequiredError("[WAF/人机验证] 广场页面返回 HTTP 405")

        with patch("platforms.binance_playwright.persistent_browser_session", return_value=_DummySession()):
            err, ok, pid = _run_binance_browser_action(
                "dummy_dir",
                debug=False,
                forensic_tag="tag",
                forensic_url="https://example",
                fn=_raise_prefixed,
            )

        self.assertFalse(ok)
        self.assertIsNone(pid)
        self.assertEqual(err.count("[WAF/人机验证]"), 1)


class TestXApiAndAutoPublisher(unittest.TestCase):
    def test_x_api_blocks_x_myself_cookie_extraction(self):
        with self.assertRaises(AccountIsolationError):
            extract_domain_cookies_from_user_data_dir(r"W:\sessions\x_myself", ["https://x.com"])

    def test_build_x_selection_prompt_renders_and_saves(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "prompt_out.txt"
            sample_post = {
                "post_id": "1900000000000000001",
                "publish_time": 1_700_000_000,
                "publish_time_str": "2026-11-20 12:00:00",
                "author": {"username": "peterzhu1003", "followers_count": 1200},
                "content": {"text_content": "$BTC 突破回踩确认"},
                "engagement": {"view_count": 5000, "like_count": 20, "comment_count": 3, "share_count": 2, "bookmark_count": 4, "engagement_rate_pct": 0.58},
                "media": {"images": []},
                "account_alias": "myself",
                "account_screen_name": "peterzhu1003",
            }
            prompt_text = build_x_selection_prompt(
                accounts=[{"alias": "myself", "screen_name": "peterzhu1003"}],
                recent_count=10,
                posts_data=[sample_post],
                candidate_posts=[{"remodeled_article": {"usable": True, "id": "cand_1", "post_text": "候选爆款测试"}}],
                save_prompt_path=str(out_path),
            )
            self.assertNotIn("{HISTORICAL_X_POSTS}", prompt_text)
            self.assertNotIn("{CANDIDATE_POSTS}", prompt_text)
            self.assertIn("$BTC 突破回踩确认", prompt_text)
            self.assertIn("候选爆款测试", prompt_text)
            self.assertTrue(out_path.exists())
            self.assertEqual(out_path.read_text(encoding="utf-8"), prompt_text)

    def test_fetch_recent_viral_candidates_filters_by_prompt_version(self):
        captured_queries = []
        mock_manager = MagicMock()

        def _fake_find_articles(*, query=None, sort=None, limit=0):
            captured_queries.append(dict(query or {}))
            return [
                {
                    "post_id_list": ["cand_v2"],
                    "article_info": {"usable": True, "post_text": "新版本测试"},
                }
            ]

        mock_manager.find_articles.side_effect = _fake_find_articles

        with patch("platforms.x_api.gen_db_object", return_value=MagicMock()), \
             patch("platforms.x_api.GeneratedArticleManager", return_value=mock_manager):
            res_default = fetch_recent_viral_candidates(hours=6)
            self.assertEqual(len(res_default), 1)
            self.assertEqual(res_default[0]["remodeled_article"]["id"], "cand_v2")
            self.assertEqual(captured_queries[-1]["prompt_version"], CURRENT_PROMPT_VERSION)

            fetch_recent_viral_candidates(hours=6, prompt_version=None)
            self.assertNotIn("prompt_version", captured_queries[-1])

            fetch_recent_viral_candidates(hours=6, prompt_version="")
            self.assertNotIn("prompt_version", captured_queries[-1])

        with patch("platforms.x_api.fetch_recent_viral_candidates", return_value=[]) as mock_fetch, \
             tempfile.TemporaryDirectory() as tmp:
            build_x_selection_prompt(
                accounts=[{"alias": "myself", "screen_name": "peterzhu1003"}],
                recent_count=5,
                posts_data=[],
                candidate_hours=6,
                candidate_prompt_version="custom-v99",
                save_prompt_path=str(Path(tmp) / "p.txt"),
            )
            mock_fetch.assert_called_once_with(hours=6, prompt_version="custom-v99")

    def test_fetch_recent_viral_candidates_trims_biased_and_redundant_fields(self):
        mock_articles = [
            {
                "post_id_list": ["p_one"],
                "article_info": {
                    "usable": True,
                    "topic_tag": "搞钱与盈亏",
                    "viral_score": 8.8,
                    "selected_images": ["[IMAGE_1]", "[IMAGE_2]"],
                    "image_semantics": [
                        {"id": "[IMAGE_1]", "semantic_role": "主实盘图", "exchange_ui": "okx", "keep": True},
                        {"id": "[IMAGE_2]", "semantic_role": "持仓明细", "exchange_ui": "", "keep": True},
                        {"id": "[IMAGE_3]", "semantic_role": "引流二维码", "exchange_ui": "", "keep": False},
                    ],
                    "viral_analysis": "核心实盘看点",
                    "decision_reason": "内部审计依据",
                    "image_role": "内部改写策略",
                    "post_text": "强版本正文",
                    "bait_comments": ["神评一", "神评二"],
                },
            },
            {
                "post_id_list": ["p_two"],
                "article_info": {
                    "usable": True,
                    "topic_tag": "搞笑与整活",
                    "viral_score": 7.4,
                    "selected_images": ["[IMAGE_1]"],
                    "image_semantics": [{"id": "[IMAGE_1]", "semantic_role": "同图二号帖", "exchange_ui": "binance", "keep": True}],
                    "viral_analysis": "独立事件看点",
                    "post_text": "二号正文",
                    "bait_comments": ["神评三"],
                },
            },
        ]
        mock_manager = MagicMock()
        mock_manager.find_articles.return_value = mock_articles

        with patch("platforms.x_api.gen_db_object", return_value=MagicMock()), \
             patch("platforms.x_api.GeneratedArticleManager", return_value=mock_manager):
            res = fetch_recent_viral_candidates(hours=6)

        self.assertEqual([item["remodeled_article"]["id"] for item in res], ["p_one", "p_two"])
        first = res[0]["remodeled_article"]
        for removed_key in ("viral_score", "decision_reason", "image_role", "usable"):
            self.assertNotIn(removed_key, first)
        self.assertEqual(first["topic_tag"], "搞钱与盈亏")
        self.assertEqual(first["selected_images"], ["[IMAGE_1]", "[IMAGE_2]"])
        self.assertEqual(
            first["image_semantics"],
            [
                {"id": "[IMAGE_1]", "semantic_role": "主实盘图", "exchange_ui": "okx"},
                {"id": "[IMAGE_2]", "semantic_role": "持仓明细"},
            ],
        )
        self.assertEqual(first["post_text"], "强版本正文")
        self.assertEqual(first["viral_analysis"], "核心实盘看点")
        self.assertEqual(first["bait_comments"], ["神评一", "神评二"])

    def test_build_x_selection_prompt_uses_xml_candidate_blocks(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "xml_prompt.txt"
            cand_payload = [
                {
                    "remodeled_article": {
                        "id": "cand_xml_1",
                        "topic_tag": "搞钱与盈亏",
                        "viral_score": 8.9,
                        "selected_images": ["[IMAGE_1]"],
                        "image_semantics": [
                            {"id": "[IMAGE_1]", "semantic_role": "核心实盘图", "exchange_ui": "okx", "keep": True},
                            {"id": "[IMAGE_2]", "semantic_role": "引流二维码", "keep": False},
                        ],
                        "viral_analysis": "巨鲸多空极端反差",
                        "decision_reason": "不应出现的内部审查原因",
                        "post_text": "50倍扛单反手爆赚\n\n细节看图",
                        "bait_comments": ["这也敢扛？", "真狠人"],
                    }
                }
            ]
            prompt_text = build_x_selection_prompt(
                accounts=[{"alias": "myself", "screen_name": "peterzhu1003"}],
                recent_count=5,
                posts_data=[],
                candidate_posts=cand_payload,
                save_prompt_path=str(out_path),
            )
            self.assertEqual(
                inspect.signature(build_x_selection_prompt).parameters["recent_count"].default,
                50,
            )
            self.assertIn("<candidate_posts>", prompt_text)
            self.assertIn("</candidate_posts>", prompt_text)
            self.assertIn('<candidate idx="1" id="cand_xml_1" tag="搞钱与盈亏">', prompt_text)
            self.assertIn("<text>50倍扛单反手爆赚\n\n细节看图</text>", prompt_text)
            self.assertIn("<images>\n[IMAGE_1](okx): 核心实盘图\n</images>", prompt_text)
            self.assertIn("<truth>巨鲸多空极端反差</truth>", prompt_text)
            self.assertIn("<comments>这也敢扛？ | 真狠人</comments>", prompt_text)
            self.assertIn("</candidate>", prompt_text)
            self.assertNotIn("'remodeled_article'", prompt_text)
            self.assertNotIn("引流二维码", prompt_text)
            self.assertNotIn("不应出现的内部审查原因", prompt_text)
            self.assertNotIn("8.9", prompt_text)

    def test_fetch_x_tweet_zero_auth_syndication_fallback(self):
        syn_payload = {
            "id_str": "1888888888888888888",
            "text": "Bitcoin ETF inflows accelerating today",
            "created_at": "Thu Nov 20 12:00:00 +0000 2026",
            "user": {"id_str": "42", "screen_name": "satoshi_test", "name": "Satoshi", "followers_count": 500},
            "favorite_count": 12,
            "conversation_count": 3,
        }
        mock_resp = SimpleNamespace(status_code=200, json=lambda: syn_payload)
        with patch("platforms.x_api.fetch_x_single_post_raw", return_value=None), \
             patch("platforms.x_api.requests.get", return_value=mock_resp):
            parsed = fetch_x_tweet_zero_auth("1888888888888888888", screen_name="satoshi_test", proxies={})
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["post_id"], "1888888888888888888")
        self.assertEqual(parsed["engagement"]["like_count"], 12)
        self.assertEqual(parsed["engagement"]["comment_count"], 3)

    def test_discover_tweet_ids_via_timeline_delegates_and_retries_only_when_burner_usable(self):
        fake_harvester = MagicMock()
        fake_harvester.is_burner_usable = True
        fake_harvester.burner_account_summary = "mock-online"
        fake_harvester.fetch_user_posts.side_effect = [
            [],
            [{"post_id": "2135302081565343936"}, {"post_id": "2135283631094706657"}],
        ]
        with patch("platforms.harvesters.x_harvester.XHarvester", return_value=fake_harvester) as mock_cls, \
             patch("platforms.x_api.time.sleep"):
            ids = _discover_tweet_ids_via_timeline(
                "2434954452qqc",
                user_rest_id="2111393904209936384",
                count=20,
                include_replies=False,
                expect_non_empty=True,
            )
        self.assertEqual(ids, {"2135302081565343936", "2135283631094706657"})
        mock_cls.assert_called_once_with(burner_cookies="", burner_user_data_dir=None)
        self.assertEqual(fake_harvester.fetch_user_posts.call_count, 2)
        first_call = fake_harvester.fetch_user_posts.call_args_list[0]
        self.assertEqual(first_call.args[0], "2434954452qqc")
        self.assertTrue(first_call.kwargs["force_burner"])
        self.assertTrue(first_call.kwargs["exclude_replies"])
        self.assertEqual(first_call.kwargs["known_uid"], "2111393904209936384")

        # When burner is cooling down / unusable, must NOT retry
        cooling_harvester = MagicMock()
        cooling_harvester.is_burner_usable = False
        cooling_harvester.burner_account_summary = "mock-cooldown"
        cooling_harvester.fetch_user_posts.return_value = []
        with patch("platforms.harvesters.x_harvester.XHarvester", return_value=cooling_harvester):
            ids_cooling = _discover_tweet_ids_via_timeline("2434954452qqc", expect_non_empty=True)
        self.assertEqual(ids_cooling, set())
        self.assertEqual(cooling_harvester.fetch_user_posts.call_count, 1)

    def test_fetch_x_user_posts_merges_timeline_ids_and_isolates_x_myself(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache_file = Path(tmp) / "known_ids.json"
            json_file = Path(tmp) / "posts.json"
            csv_file = Path(tmp) / "posts.csv"

            fake_tw = {
                "id": "2135302081565343936",
                "created_timestamp": 1798017062,
                "text": "最新测试帖 $BTC",
                "author": {"id": "2111393904209936384", "screen_name": "2434954452qqc", "name": "pro", "followers": 882},
                "views": 123,
                "likes": 4,
                "replies": 1,
                "retweets": 0,
                "quotes": 0,
                "bookmarks": 2,
                "media": {},
            }
            captured_dirs = []

            def _fake_timeline(**kwargs):
                captured_dirs.append(kwargs.get("user_data_dir"))
                return {"2135302081565343936"}

            with patch("platforms.x_api.fetch_x_user_profile", return_value={"id": "2111393904209936384", "followers": 882, "tweets": 460}), \
                 patch("platforms.x_api._get_known_ids_cache_path", return_value=str(cache_file)), \
                 patch("platforms.x_api._discover_tweet_ids_via_timeline", side_effect=_fake_timeline), \
                 patch("platforms.x_api._discover_tweet_ids_from_local_browsers", return_value=set()), \
                 patch("platforms.x_api.fetch_x_single_post_raw", return_value=fake_tw):
                posts = fetch_x_user_posts(
                    screen_name="2434954452qqc",
                    count=10,
                    user_data_dir=r"W:\temp\x_myself",
                    save_json_path=str(json_file),
                    save_csv_path=str(csv_file),
                    sort_by="time",
                )

            self.assertEqual(captured_dirs, [""])  # x_myself intercepted -> explicit zero-auth ""
            self.assertEqual([p["post_id"] for p in posts], ["2135302081565343936"])
            self.assertTrue(cache_file.exists())
            self.assertIn("2135302081565343936", cache_file.read_text(encoding="utf-8"))

    def test_x_auto_publisher_double_gate_and_cooldown_sleep(self):
        ok, _, raw_len, units = validate_double_gates(
            {"id": "1", "grade": "S", "final_x_text": "$BTC 链上筹码稳定，短期洗盘接近尾声。"}
        )
        self.assertTrue(ok)
        self.assertLessEqual(raw_len, 140)
        self.assertLessEqual(units, 280)

        bad_grade = validate_double_gates({"id": "2", "grade": "A", "final_x_text": "$BTC short"})
        self.assertFalse(bad_grade[0])

        oversized = validate_double_gates({"id": "3", "grade": "S", "final_x_text": "币" * 141})
        self.assertFalse(oversized[0])

        with patch("platforms.x_auto_publisher.TARGET_ACCOUNTS", [{"alias": "myself", "screen_name": "peter", "session_dir": "x"}]), \
             patch("platforms.x_auto_publisher.fetch_unposted_viral_candidates") as mock_fetch:
            res = run_single_check_cycle(
                {"myself": {"last_publish_time": time.time() - 100}},
                dry_run=False,
                cooldown_seconds=10800,
            )
        mock_fetch.assert_not_called()
        self.assertEqual(res["status"], "cooldown")
        self.assertGreater(res["next_sleep_seconds"], 10600)

    def test_x_auto_publisher_rank_trim_split_history_and_compact_candidates(self):
        # 1. rank_and_trim_x_candidates trims to top N using viral_score + source engagement
        cands = [
            {
                "article_id": f"art_{i}",
                "post_id_list": [f"p_{i}"],
                "creation_brief": {"original_post": {"text_content": f"原帖人话 {i} [插图: https://a.com/{i}.jpg]"}},
                "article_info": {
                    "viral_score": 6.0 + (i % 4),
                    "topic_tag": "搞钱与盈亏",
                    "post_text": f"改写稿 {i}",
                    "image_semantics": [
                        {"id": "[IMAGE_1]", "semantic_role": "核心实盘图", "keep": True},
                        {"id": "[IMAGE_2]", "semantic_role": "废图", "keep": False},
                    ],
                },
                "_src_engagement": {"view_count": 1000 * (i + 1), "like_count": i, "comment_count": 0},
            }
            for i in range(10)
        ]
        from platforms.x_auto_publisher import MAX_LLM_CANDIDATES

        self.assertEqual(MAX_LLM_CANDIDATES, 50)
        with patch("platforms.x_auto_publisher.UniversalPostManager") as mock_pm:
            mock_pm.return_value.find_posts.return_value = []
            trimmed = rank_and_trim_x_candidates(cands, max_candidates=4, now_ts=1_800_000_000.0)
        self.assertEqual(len(trimmed), 4)
        self.assertGreaterEqual(trimmed[0]["_src_views"], trimmed[-1]["_src_views"])

        # Stale penalty applies past 24h, not at 20h
        age_cands = [
            {"article_id": "a_20h", "post_id_list": ["p20"], "article_info": {"viral_score": 8.0}, "_src_engagement": {"view_count": 5000}, "_src_publish_time": 1_800_000_000 - 20 * 3600},
            {"article_id": "a_30h", "post_id_list": ["p30"], "article_info": {"viral_score": 8.0}, "_src_engagement": {"view_count": 5000}, "_src_publish_time": 1_800_000_000 - 30 * 3600},
        ]
        with patch("platforms.x_auto_publisher.UniversalPostManager") as mock_pm:
            mock_pm.return_value.find_posts.return_value = []
            age_ranked = rank_and_trim_x_candidates(age_cands, max_candidates=2, now_ts=1_800_000_000.0)
        self.assertEqual([c["article_id"] for c in age_ranked], ["a_20h", "a_30h"])

        plist, cmap = build_candidate_prompt_data(trimmed)
        self.assertEqual(len(plist), 4)
        self.assertIn(plist[0]["id"], cmap)
        self.assertIn("原始人话", plist[0])
        self.assertIn("图意一句话", plist[0])
        self.assertNotIn("[插图:", plist[0]["原始人话"])
        self.assertNotIn("draft_text", plist[0])

        # 2. build_account_historical_posts_block includes ONLY current account's concise anti-dup lines
        fake_posts = {
            "peterzhu1003": [
                {
                    "post_id": "111",
                    "publish_time": 1_800_000_000,
                    "publish_time_str": "2026-11-21 10:00:00",
                    "author": {"username": "peterzhu1003", "followers_count": 17},
                    "content": {"text_content": "本号自己发过的旧闻"},
                    "engagement": {"view_count": 40, "like_count": 1, "comment_count": 0, "share_count": 0, "bookmark_count": 0, "engagement_rate_pct": 2.5},
                    "media": {"images": []},
                }
            ],
            "2434954452qqc": [
                {
                    "post_id": "222",
                    "publish_time": 1_799_990_000,
                    "publish_time_str": "2026-11-21 08:00:00",
                    "author": {"username": "2434954452qqc", "followers_count": 665},
                    "content": {"text_content": "对照号跑出的大爆款"},
                    "engagement": {"view_count": 80000, "like_count": 120, "comment_count": 50, "share_count": 10, "bookmark_count": 30, "engagement_rate_pct": 0.26},
                    "media": {"images": []},
                }
            ],
        }
        with patch("platforms.x_auto_publisher.fetch_multi_x_user_posts", return_value=fake_posts):
            hist_block = build_account_historical_posts_block({"alias": "myself", "screen_name": "peterzhu1003"})
        self.assertIn("<target_account_posted_history>", hist_block)
        self.assertIn("本号自己发过的旧闻", hist_block)
        self.assertNotIn("对照号跑出的大爆款", hist_block)

        # 3. draft_x_post_with_vision sends real image file + visual anchor, enforces length gate, and sets selected_images
        from platforms.x_auto_publisher import draft_x_post_with_vision

        with tempfile.TemporaryDirectory() as tmp:
            img_path = Path(tmp) / "real_chart.png"
            img_path.write_bytes(b"\x89PNG\r\n\x1a\n")
            cand_doc = {
                "article_id": "art_vis_1",
                "creation_brief": {"original_post": {"text_content": "ETH扛单快爆了 [插图: https://a.com/1.png]"}},
                "article_info": {
                    "selected_images": ["[IMAGE_1]"],
                    "image_semantics": [{"id": "[IMAGE_1]", "semantic_role": "5倍ETH多单浮亏4万刀", "keep": True}],
                    "image_mapping": {"[IMAGE_1]": {"local_path": str(img_path)}},
                    "post_text": "上游二改冗余稿",
                },
                "_src_views": 35000,
            }
            captured = {}

            def _fake_vision(**kwargs):
                captured["kwargs"] = kwargs
                # Ensure validator blocks oversized tweet
                self.assertIsNotNone(kwargs["validator"]({"final_x_text": "币" * 141, "bait_comments": ["ok"]}))
                self.assertIsNone(kwargs["validator"]({"final_x_text": "$ETH 5倍多单硬扛四万刀，强平线就在脚下。", "bait_comments": ["太狠了"]}))
                return (
                    {"final_x_text": "$ETH 5倍多单硬扛四万刀，强平线就在脚下。", "bait_comments": ["太狠了"]},
                    {"ok": True, "model_used": "vision-model-v1"},
                )

            with patch("platforms.x_auto_publisher.call_llm_json", side_effect=_fake_vision):
                draft, trace = draft_x_post_with_vision(cand_doc, selection_reason="极端扛单")

        self.assertEqual(trace["model_used"], "vision-model-v1")
        self.assertIsNone(captured["kwargs"]["model"])
        self.assertEqual(captured["kwargs"]["preset_model_group"], "medium")
        self.assertEqual(captured["kwargs"]["file_paths"], [str(img_path)])
        self.assertIn("5倍ETH多单浮亏4万刀", captured["kwargs"]["prompt"])
        self.assertNotIn("上游二改冗余稿", captured["kwargs"]["prompt"])
        self.assertEqual(draft["selected_images"], ["[IMAGE_1]"])


class TestXGrowth(unittest.TestCase):
    def test_collector_blocks_x_myself_before_browser(self):
        with tempfile.TemporaryDirectory() as tmp:
            myself_dir = Path(tmp) / "x_myself"
            myself_dir.mkdir()
            with patch("x_growth.x_browser_collector.persistent_browser_session") as mock_browser:
                with self.assertRaises(AccountIsolationError):
                    collect_and_save_posts(user_data_dir=str(myself_dir))
                mock_browser.assert_not_called()

    def test_sync_recent_comment_metrics_uses_zero_auth(self):
        fake_doc = {
            "post_id": "1001",
            "author": {"username": "target_user"},
            "auto_comment": {
                "consumed": True,
                "consumed_by": "@peterzhu1003",
                "published_comment_id": "2002",
                "comment_engagement": {},
            },
        }
        mock_col = MagicMock()
        cursor = MagicMock()
        cursor.sort.return_value.limit.return_value = [fake_doc]
        mock_col.find.return_value = cursor
        mock_db = MagicMock()
        mock_db.get_collection.return_value = mock_col

        fake_parsed = {"engagement": {"view_count": 320, "like_count": 5, "comment_count": 1}}
        with patch("x_growth.comment_publisher.gen_db_object", return_value=mock_db), \
             patch("x_growth.comment_publisher.fetch_x_tweet_zero_auth", return_value=fake_parsed) as mock_zero:
            res = sync_recent_comment_metrics(lookback_hours=72, min_refresh_interval_sec=0)

        mock_zero.assert_called_once()
        self.assertEqual(mock_zero.call_args.args[0], "2002")
        self.assertEqual(res["synced_count"], 1)
        mock_col.update_one.assert_called_once()

    def test_candidate_filter_and_ranking_respects_replies_15_and_priority(self):
        now = 1_700_000_000
        docs = [
            {
                "post_id": "crowded",
                "publish_time": now - 600,
                "engagement": {"like_count": 20, "comment_count": 16},
                "auto_comment": {"best_score": 95},
            },
            {
                "post_id": "stale",
                "publish_time": now - 8000,
                "engagement": {"like_count": 0, "comment_count": 0},
                "auto_comment": {"best_score": 90},
            },
            {
                "post_id": "good_1",
                "publish_time": now - 1200,
                "engagement": {"like_count": 4, "comment_count": 2},
                "auto_comment": {"best_score": 82},
            },
            {
                "post_id": "good_0_replies",
                "publish_time": now - 1000,
                "engagement": {"like_count": 3, "comment_count": 0},
                "auto_comment": {"best_score": 80},
            },
        ]
        picked, stats = _filter_and_rank_candidates(
            docs,
            now_ts=now,
            max_post_comments=15,
            stale_zero_engagement_seconds=7200,
            stale_min_likes=1,
        )
        self.assertEqual(stats["filtered_crowded"], 1)
        self.assertEqual(stats["filtered_stale"], 1)
        self.assertEqual([d["post_id"] for d in picked], ["good_0_replies", "good_1"])


if __name__ == "__main__":
    unittest.main()
