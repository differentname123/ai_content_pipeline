# -*- coding: utf-8 -*-
"""Deterministic offline tests for config-driven breaking-news harvesters and non-destructive upsert."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.common_utils import (
    ALL_POST_SOURCES,
    PLATFORM_NEWSNOW,
    PLATFORM_POLYMARKET,
    PLATFORM_RSS,
    PLATFORM_TELEGRAM,
    PLATFORM_TREENEWS,
    PLATFORM_WALLSTREETCN,
)
from common.mongo_db.mongo_manager import HarvestedPostManager
from platforms.harvester_runner import (
    ALL_ACTIVE_SOURCES,
    FlexibleHarvestScheduler,
    SOURCE_GROUPS,
    SOURCE_PROFILES,
    build_schedule_plan,
    compute_next_due_state,
    parse_schedule_overrides,
    resolve_target_sources,
)
from platforms.harvesters import HARVESTER_REGISTRY
from platforms.harvesters.base_harvester import ensure_sub_source_extra, resolve_post_sub_source
from platforms.harvesters.news_source_config import get_adapter_source_config, load_news_sources_config
from platforms.harvesters.newsnow_harvester import NewsNowHarvester
from platforms.harvesters.polymarket_harvester import PolymarketHarvester
from platforms.harvesters.rss_harvester import RssHarvester
from platforms.harvesters.telegram_harvester import TelegramHarvester, parse_compact_number
from platforms.harvesters.treenews_harvester import TreeNewsHarvester
from platforms.harvesters.wallstreetcn_harvester import (
    WallstreetCNHarvester,
    apply_wallstreetcn_article_to_post,
)


def _make_response(status_code=200, text="", content=None, json_data=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.content = content if content is not None else text.encode("utf-8")
    if json_data is not None:
        resp.json.return_value = json_data
    return resp


class _FakeDB:
    def __init__(self):
        self.docs = {}

    def create_index(self, *args, **kwargs):
        return None

    def find_many(self, collection, query=None, projection=None, limit=100):
        src = (query or {}).get("source")
        pids = set(((query or {}).get("post_id") or {}).get("$in") or [])
        return [
            dict(doc)
            for (s, pid), doc in self.docs.items()
            if s == src and pid in pids
        ]

    def bulk_upsert(self, collection, data_list, unique_keys):
        for item in data_list:
            self.docs[(item["source"], item["post_id"])] = dict(item)


class TestNewsHarvesters(unittest.TestCase):
    def test_registry_and_constants(self):
        for name in (
            PLATFORM_RSS,
            PLATFORM_TELEGRAM,
            PLATFORM_WALLSTREETCN,
            PLATFORM_NEWSNOW,
            PLATFORM_POLYMARKET,
            PLATFORM_TREENEWS,
        ):
            self.assertIn(name, ALL_POST_SOURCES)
            self.assertIn(name, HARVESTER_REGISTRY)

    def test_declarative_config_loading_and_enable_disable(self):
        cfg = load_news_sources_config()
        self.assertIn("rss", cfg)
        self.assertIn("telegram", cfg)
        self.assertTrue(len(cfg["rss"]["feeds"]) >= 20)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "custom_sources.json"
            p.write_text(
                json.dumps({
                    "rss": {"enabled": False, "feeds": []},
                    "telegram": {"enabled": True, "channels": [{"handle": "EQNtradfi", "enabled": True}]},
                    "wallstreetcn": {"enabled": True},
                    "newsnow": {"enabled": False, "sources": []},
                    "polymarket": {"enabled": False},
                    "treenews": {"enabled": True},
                }),
                encoding="utf-8",
            )
            self.assertEqual(resolve_target_sources(group="news", config_path=str(p)), ["telegram", "wallstreetcn", "treenews"])
            self.assertEqual(resolve_target_sources(group="fast_news", config_path=str(p)), ["telegram", "wallstreetcn", "treenews"])
            self.assertEqual(resolve_target_sources(group="broad_news", config_path=str(p)), [])
            self.assertEqual(resolve_target_sources(sources=["RSS", "telegram", "rss"]), ["rss", "telegram"])
            self.assertIn("fast_news", SOURCE_GROUPS)
            tg_cfg = get_adapter_source_config("telegram", config_path=str(p))
            self.assertEqual(tg_cfg["channels"][0]["handle"], "EQNtradfi")

    def test_rss_harvester_rss2_atom_google_cluster_and_images(self):
        rss2_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/">
          <channel>
            <item>
              <title>Test Breaking Story</title>
              <link>https://example.com/story-1</link>
              <guid>story-1</guid>
              <pubDate>Wed, 02 Dec 2026 10:00:00 GMT</pubDate>
              <description><![CDATA[<p>Detailed lead paragraph here.</p><img src="https://example.com/pic1.jpg" /><img src="https://example.com/pixel.svg" />]]></description>
              <media:thumbnail url="https://example.com/thumb.jpg" />
            </item>
          </channel>
        </rss>"""
        techmeme_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0">
          <channel>
            <item>
              <title>OpenAI launches Dots (The Deep View)</title>
              <link>https://www.techmeme.com/261202/p22#a261202p22</link>
              <guid>https://www.techmeme.com/261202/p22#a261202p22</guid>
              <pubDate>Wed, 02 Dec 2026 11:00:00 GMT</pubDate>
              <description><![CDATA[<a href="https://thedeepview.com/articles/dots-live"><img src="https://www.techmeme.com/261202/i22.jpg" /></a><a href="https://www.techmeme.com/261202/p22#a261202p22"><img width="11" height="12" src="https://www.techmeme.com/img/pml.png" /></a><b><a href="https://thedeepview.com/articles/dots-live">Headline</a></b>]]></description>
            </item>
          </channel>
        </rss>"""
        gn_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0">
          <channel>
            <item>
              <title>Cluster Headline - BBC</title>
              <link>https://news.google.com/rss/articles/CBMiTEST</link>
              <guid isPermaLink="false">CBMiTEST</guid>
              <pubDate>Wed, 02 Dec 2026 11:00:00 GMT</pubDate>
              <description><![CDATA[<ol><li><a href="https://news.google.com/1">Story A</a> <font>BBC</font></li><li><a href="https://news.google.com/2">Story B</a> <font>Reuters</font></li></ol>]]></description>
              <source url="https://www.bbc.com">BBC</source>
            </item>
          </channel>
        </rss>"""
        atom_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <id>atom-1</id>
            <title>Atom Science Breakthrough</title>
            <link rel="alternate" href="https://example.org/atom-1" />
            <published>2026-12-02T09:30:00Z</published>
            <summary>Summary of atom entry with enough details.</summary>
          </entry>
        </feed>"""

        harvester = RssHarvester(proxies={})

        def _fake_get(url, **kwargs):
            if "news.google.com" in url:
                return _make_response(200, content=gn_xml)
            if "techmeme.com" in url:
                return _make_response(200, content=techmeme_xml)
            if "atom" in url:
                return _make_response(200, content=atom_xml)
            return _make_response(200, content=rss2_xml)

        with patch.object(harvester.session, "get", side_effect=_fake_get), \
             patch("platforms.harvesters.rss_harvester.enrich_posts_with_external_articles", return_value=1):
            posts = harvester.harvest({
                "enabled": True,
                "download_media": False,
                "fetch_external_links": True,
                "feeds": [
                    {"id": "pub_rss", "name": "Pub", "url": "https://example.com/rss", "use_proxy": False, "enabled": True},
                    {"id": "techmeme", "name": "Techmeme", "url": "https://www.techmeme.com/feed.xml", "use_proxy": True, "enabled": True},
                    {"id": "gn_us", "name": "GN", "url": "https://news.google.com/rss", "use_proxy": True, "fetch_external_links": False, "enabled": True},
                    {"id": "atom_sci", "name": "Atom", "url": "https://example.org/atom", "use_proxy": True, "enabled": True},
                ],
            })

        self.assertEqual(len(posts), 4)
        by_fid = {p["metadata"]["platform_extra"]["feed_id"]: p for p in posts}
        self.assertIn("https://example.com/thumb.jpg", by_fid["pub_rss"]["media"]["images"])
        self.assertIn("https://example.com/pic1.jpg", by_fid["pub_rss"]["media"]["images"])
        self.assertNotIn("https://example.com/pixel.svg", by_fid["pub_rss"]["media"]["images"])
        self.assertEqual(by_fid["techmeme"]["metadata"]["platform_extra"]["external_url"], "https://thedeepview.com/articles/dots-live")
        self.assertNotIn("https://www.techmeme.com/img/pml.png", by_fid["techmeme"]["media"]["images"])
        self.assertIn("https://www.techmeme.com/261202/i22.jpg", by_fid["techmeme"]["media"]["images"])
        self.assertEqual(by_fid["pub_rss"]["metadata"]["platform_extra"]["sub_source_id"], "pub_rss")
        self.assertEqual(by_fid["pub_rss"]["metadata"]["platform_extra"]["sub_source_name"], "Pub")
        self.assertEqual(by_fid["gn_us"]["metadata"]["platform_extra"]["cluster_count"], 2)
        self.assertIn("Google News 同事件聚合报道", by_fid["gn_us"]["content"]["text_content"])
        self.assertEqual(by_fid["atom_sci"]["content"]["title"], "Atom Science Breakthrough")

    def test_telegram_harvester_parses_views_photos_video_and_compact_counts(self):
        self.assertEqual(parse_compact_number("1.27K"), 1270)
        self.assertEqual(parse_compact_number("3.11M"), 3110000)

        tg_html = """
        <div class="tgme_channel_info_header_title"><span dir="auto">EQN TradFi</span></div>
        <div class="tgme_header_counter">13K subscribers</div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="EQNtradfi/101">
            <a class="tgme_widget_message_photo_wrap" style="background-image:url('https://cdn.telesco.pe/file/a.jpg')"></a>
            <a class="tgme_widget_message_photo_wrap" style="background-image:url('https://cdn.telesco.pe/file/b.jpg')"></a>
            <div class="tgme_widget_message_text">BREAKING: $NVDA launches new chip #AI<br/>Details at https://example.com/news</div>
            <span class="tgme_widget_message_views">1.27K</span>
            <time datetime="2026-12-02T02:37:53+00:00"></time>
          </div>
        </div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="EQNtradfi/102">
            <a class="tgme_widget_message_reply" href="https://t.me/EQNtradfi/99"><div class="tgme_widget_message_text js-message_reply_text" dir="auto">Old quoted rumor with https://old.example.com/old</div></a>
            <div class="tgme_widget_message_video_player"><video src="x.mp4"></video></div>
            <div class="tgme_widget_message_text js-message_text" dir="auto">Live video clip from hearing https://new.example.com/real</div>
            <span class="tgme_widget_message_views">520</span>
            <time datetime="2026-12-02T02:40:00+00:00"></time>
          </div>
        </div>
        """
        harvester = TelegramHarvester(proxies={})
        with patch.object(harvester.session, "get", return_value=_make_response(200, text=tg_html)):
            posts = harvester.harvest({
                "enabled": True,
                "download_media": False,
                "fetch_external_links": False,
                "channels": [{"handle": "EQNtradfi", "name": "EQN", "category": "finance", "lang": "bilingual", "enabled": True}],
            })

        self.assertEqual(len(posts), 2)
        by_pid = {p["post_id"]: p for p in posts}
        p1 = by_pid["tg_eqntradfi_101"]
        self.assertEqual(p1["author"]["followers_count"], 13000)
        self.assertEqual(p1["engagement"]["view_count"], 1270)
        self.assertEqual(p1["media"]["images"], ["https://cdn.telesco.pe/file/a.jpg", "https://cdn.telesco.pe/file/b.jpg"])
        self.assertIn("NVDA", p1["content"]["mentioned_coins"])
        self.assertIn("AI", p1["content"]["hashtags"])
        self.assertEqual(p1["metadata"]["platform_extra"]["external_url"], "https://example.com/news")
        self.assertEqual(p1["metadata"]["platform_extra"]["sub_source_id"], "EQNtradfi")
        self.assertEqual(p1["metadata"]["platform_extra"]["sub_source_name"], "EQN TradFi")
        self.assertEqual(by_pid["tg_eqntradfi_102"]["card_type"], "BUZZ_VIDEO")
        self.assertEqual(by_pid["tg_eqntradfi_102"]["content"]["text_content"], "Live video clip from hearing https://new.example.com/real")
        self.assertEqual(by_pid["tg_eqntradfi_102"]["metadata"]["platform_extra"]["external_url"], "https://new.example.com/real")
        self.assertIn("Old quoted rumor", by_pid["tg_eqntradfi_102"]["metadata"]["platform_extra"]["reply_to_text"])
        self.assertIsNotNone(by_pid["tg_eqntradfi_102"]["media"]["video_url"])

    def test_wallstreetcn_harvester_keeps_all_scores_and_enriches_article(self):
        lives_json = {
            "data": {
                "items": [
                    {
                        "id": 99001,
                        "display_time": 1796166184,
                        "score": 1,
                        "title": "",
                        "content_text": "伯克希尔宣布巴菲特逝世快讯。",
                        "content_more": "",
                        "comment_count": 12,
                        "images": [],
                        "cover_images": [],
                        "article": {"id": 3787134},
                        "author": {"id": 1, "display_name": "见闻编辑"},
                        "channels": ["global-channel"],
                        "symbols": [{"key": "BRK.A", "name": "伯克希尔"}],
                        "tags": [{"name": "美股"}],
                        "uri": "https://wallstreetcn.com/live/global/99001",
                    }
                ]
            }
        }
        article_json = {
            "data": {
                "title": "“股神”巴菲特逝世，终年96岁",
                "content": "<p>完整深度长文第一段。</p><p>第二段细节。</p>",
                "image": {"uri": "https://wpimg-wscn.awtmt.com/cover.png"},
                "images": [],
                "uri": "https://wallstreetcn.com/articles/3787134",
            }
        }
        harvester = WallstreetCNHarvester(proxies={})
        with patch.object(harvester.session, "get", return_value=_make_response(200, json_data=lives_json)), \
             patch("platforms.harvesters.wallstreetcn_harvester.requests.get", return_value=_make_response(200, json_data=article_json)):
            posts = harvester.harvest({"enabled": True, "download_media": False, "channels": ["global-channel"]})

        self.assertEqual(len(posts), 1)
        p = posts[0]
        self.assertEqual(p["post_id"], "wscn_live_99001")
        self.assertEqual(p["metadata"]["platform_extra"]["score"], 1)
        self.assertEqual(p["metadata"]["platform_extra"]["sub_source_id"], "global-channel")
        self.assertEqual(p["metadata"]["platform_extra"]["category"], "finance")
        self.assertIn("【原帖关联外链全文", p["content"]["text_content"])
        self.assertIn("完整深度长文第一段", p["content"]["text_content"])
        self.assertIn("https://wpimg-wscn.awtmt.com/cover.png", p["media"]["images"])
        self.assertFalse(apply_wallstreetcn_article_to_post(p, None))

    def test_newsnow_harvester_batch_fallback_and_article_enrichment(self):
        entire_resp = [
            {
                "id": "baidu",
                "updatedTime": 1796217623323,
                "items": [
                    {
                        "id": "baidu-1",
                        "title": "热搜第一条",
                        "url": "https://www.baidu.com/s?wd=test",
                        "extra": {"hover": "详细摘要描述信息", "info": "480万热度"},
                    }
                ],
            }
        ]
        fallback_wscn = {
            "id": "wallstreetcn-hot",
            "updatedTime": 1796217623323,
            "items": [
                {
                    "id": 3787134,
                    "title": "“股神”巴菲特逝世，终年96岁",
                    "url": "https://wallstreetcn.com/articles/3787134",
                }
            ],
        }
        wscn_art = {
            "data": {
                "title": "“股神”巴菲特逝世，终年96岁",
                "content": "<p>长文正文细节。</p>",
                "image": {"uri": "https://wpimg-wscn.awtmt.com/hot.png"},
                "images": [],
            }
        }
        harvester = NewsNowHarvester(proxies={})
        with patch.object(harvester.session, "post", return_value=_make_response(200, json_data=entire_resp)), \
             patch.object(harvester.session, "get", return_value=_make_response(200, json_data=fallback_wscn)), \
             patch("platforms.harvesters.wallstreetcn_harvester.requests.get", return_value=_make_response(200, json_data=wscn_art)):
            posts = harvester.harvest({
                "enabled": True,
                "download_media": False,
                "sources": [
                    {"id": "baidu", "name": "百度热搜", "category": "social", "lang": "zh", "enabled": True},
                    {"id": "wallstreetcn-hot", "name": "见闻热榜", "category": "finance", "lang": "zh", "enabled": True},
                ],
            })

        self.assertEqual(len(posts), 2)
        by_sub = {p["metadata"]["platform_extra"]["sub_source_id"]: p for p in posts}
        self.assertEqual(by_sub["baidu"]["metadata"]["platform_extra"]["rank_in_feed"], 1)
        self.assertIn("详细摘要描述信息", by_sub["baidu"]["content"]["text_content"])
        self.assertIn("480万热度", by_sub["baidu"]["content"]["text_content"])
        self.assertIn("长文正文细节", by_sub["wallstreetcn-hot"]["content"]["text_content"])
        self.assertIn("https://wpimg-wscn.awtmt.com/hot.png", by_sub["wallstreetcn-hot"]["media"]["images"])

    def test_polymarket_and_treenews_harvesters(self):
        pm_data = [
            {
                "id": "770450",
                "slug": "fed-decision",
                "title": "Fed Decision in December?",
                "description": "Resolves according to FOMC statement.",
                "volume24hr": 6630086.0,
                "liquidity": 1200000.0,
                "image": "https://example.com/pm.jpg",
                "updatedAt": "2026-12-02T03:00:00Z",
                "markets": [
                    {
                        "groupItemTitle": "25 bps decrease",
                        "outcomes": '["Yes", "No"]',
                        "outcomePrices": '["0.852", "0.148"]',
                        "volume24hr": 5000000.0,
                    }
                ],
            }
        ]
        pm_harvester = PolymarketHarvester(proxies={})
        with patch.object(pm_harvester.session, "get", return_value=_make_response(200, json_data=pm_data)):
            pm_posts = pm_harvester.harvest({"enabled": True, "download_media": False, "limit": 5})
        self.assertEqual(len(pm_posts), 1)
        self.assertEqual(pm_posts[0]["engagement"]["view_count"], 0)
        self.assertEqual(pm_posts[0]["metadata"]["platform_extra"]["sub_source_id"], "gamma_events")
        self.assertEqual(pm_posts[0]["metadata"]["platform_extra"]["category"], "prediction")
        self.assertGreater(pm_posts[0]["metadata"]["platform_extra"]["volume_24h"], 0)
        self.assertIn("Yes: 85.2%", pm_posts[0]["content"]["text_content"])

        tn_data = [
            {
                "_id": "abc123",
                "source": "Twitter",
                "title": "ETH ETF inflow hits record",
                "body": "Details of record inflow.",
                "url": "https://example.com/eth",
                "image": "https://example.com/eth.jpg",
                "time": 1796170000000,
                "suggestions": [{"coin": "ETH"}],
                "importance": 2,
            }
        ]
        tn_harvester = TreeNewsHarvester(proxies={})
        with patch.object(tn_harvester.session, "get", return_value=_make_response(200, json_data=tn_data)):
            tn_posts = tn_harvester.harvest({"enabled": True, "download_media": False, "fetch_external_links": False})
        self.assertEqual(len(tn_posts), 1)
        self.assertEqual(tn_posts[0]["post_id"], "tn_abc123")
        self.assertEqual(tn_posts[0]["publish_time"], 1796170000)
        self.assertEqual(tn_posts[0]["content"]["mentioned_coins"], ["ETH"])
        self.assertEqual(tn_posts[0]["metadata"]["platform_extra"]["sub_source_id"], "twitter")
        self.assertEqual(tn_posts[0]["metadata"]["platform_extra"]["treenews_source"], "Twitter")
        self.assertEqual(tn_posts[0]["metadata"]["platform_extra"]["category"], "crypto")

    def test_harvested_post_manager_preserves_enriched_text_on_repoll(self):
        fake_db = _FakeDB()
        mgr = HarvestedPostManager(fake_db, collection_name="harvested_social_posts")
        first = {
            "source": "rss",
            "post_id": "rss_bbc_1",
            "publish_time": 1796170000,
            "content": {"title": "Headline", "text_content": "Headline\n\n【原帖关联外链全文 | 来源: bbc.co.uk】\nFull long body."},
            "media": {"images": ["https://bbc.co.uk/img.jpg"], "cover_image": "https://bbc.co.uk/img.jpg", "local_mapping": {"https://bbc.co.uk/img.jpg": "/tmp/a.jpg"}},
            "engagement": {"view_count": 0, "like_count": 0, "comment_count": 0},
            "metadata": {"platform_extra": {"external_link_enriched": True}},
        }
        mgr.upsert_posts([first])

        repoll = {
            "source": "rss",
            "post_id": "rss_bbc_1",
            "publish_time": 1796170000,
            "content": {"title": "Headline", "text_content": "Headline short"},
            "media": {"images": [], "cover_image": None, "local_mapping": {}},
            "engagement": {"view_count": 0, "like_count": 0, "comment_count": 0},
            "metadata": {"platform_extra": {}},
        }
        stats = mgr.upsert_posts([repoll])
        self.assertEqual(stats["updated_count"], 1)
        stored = fake_db.docs[("rss", "rss_bbc_1")]
        self.assertIn("【原帖关联外链全文", stored["content"]["text_content"])
        self.assertEqual(stored["media"]["images"], ["https://bbc.co.uk/img.jpg"])
        self.assertTrue(stored["metadata"]["platform_extra"]["external_link_enriched"])

    def test_all_11_adapters_have_profiles_and_unified_sub_source_ssot(self):
        self.assertEqual(len(ALL_ACTIVE_SOURCES), 11)
        for src in ALL_ACTIVE_SOURCES:
            self.assertIn(src, HARVESTER_REGISTRY)
            self.assertIn(src, SOURCE_PROFILES)
            self.assertGreaterEqual(SOURCE_PROFILES[src]["default_interval"], SOURCE_PROFILES[src]["min_interval"])

        # Legacy social schema docs unify seamlessly via base_harvester SSOT
        x_post = ensure_sub_source_extra({"source": "x", "post_id": "1", "metadata": {"platform_extra": {"category": "macro_money"}}})
        self.assertEqual(x_post["metadata"]["platform_extra"]["sub_source_id"], "macro_money")
        bn_post = ensure_sub_source_extra({"source": "binance", "post_id": "2", "metadata": {"platform_extra": {}}})
        self.assertEqual(resolve_post_sub_source(bn_post), ("binance", "币安广场", "crypto"))

    def test_flexible_schedule_plan_rate_limit_guardrails_and_backoff(self):
        overrides = parse_schedule_overrides("wallstreetcn=120,x=60,rss=1200")
        self.assertEqual(overrides, {"wallstreetcn": 120, "x": 60, "rss": 1200})

        plan = build_schedule_plan(
            sources=["wallstreetcn", "x", "rss", "newsnow"],
            schedule_overrides=overrides,
            enforce_min_interval=True,
        )
        # wallstreetcn min=60 -> 120 accepted; x min=1800 -> 60 clamped safely to 1800!
        self.assertEqual(plan["wallstreetcn"]["interval_seconds"], 120)
        self.assertFalse(plan["wallstreetcn"]["clamped"])
        self.assertEqual(plan["x"]["interval_seconds"], 1800)
        self.assertTrue(plan["x"]["clamped"])
        self.assertEqual(plan["rss"]["interval_seconds"], 1200)
        self.assertEqual(plan["newsnow"]["interval_seconds"], 600)

        # Rate-limit / error isolated exponential backoff & auto-recovery
        st1 = compute_next_due_state(None, {"status": "error"}, base_interval=180, now_ts=1000.0)
        self.assertEqual(st1["consecutive_failures"], 1)
        self.assertEqual(st1["next_due_ts"], 1180.0)
        st2 = compute_next_due_state(st1, {"status": "critical"}, base_interval=180, now_ts=1200.0)
        self.assertEqual(st2["consecutive_failures"], 2)
        self.assertEqual(st2["last_delay_seconds"], 360)
        st_rec = compute_next_due_state(st2, {"status": "ok"}, base_interval=180, now_ts=1600.0)
        self.assertEqual(st_rec["consecutive_failures"], 0)
        self.assertEqual(st_rec["next_due_ts"], 1780.0)

        # Staggered due-time execution: fast source re-runs at t=100+120 while slow source waits
        sched = FlexibleHarvestScheduler(
            {
                "wallstreetcn": plan["wallstreetcn"],
                "rss": plan["rss"],
            },
            start_now_ts=100.0,
        )
        with patch("platforms.harvester_runner.run_harvest_once") as mock_once:
            mock_once.return_value = {
                "platform_stats": {
                    "wallstreetcn": {"status": "ok", "harvested_count": 50},
                    "rss": {"status": "ok", "harvested_count": 200},
                }
            }
            sched.run_pending_cycle(now_ts=100.0, round_no=1, enable_mongo=False, print_report=False)
            self.assertEqual(mock_once.call_args_list[0].kwargs["sources"], ["wallstreetcn", "rss"])

            # At t=225s (125s later), ONLY wallstreetcn (120s) is due; rss (1200s) is skipped!
            self.assertEqual(sched.get_due_sources(now_ts=225.0), ["wallstreetcn"])
            mock_once.return_value = {"platform_stats": {"wallstreetcn": {"status": "ok", "harvested_count": 50}}}
            sched.run_pending_cycle(now_ts=225.0, round_no=2, enable_mongo=False, print_report=False)
            self.assertEqual(mock_once.call_args_list[1].kwargs["sources"], ["wallstreetcn"])

    def test_code_first_switches_and_platform_configs_override_defaults(self):
        from platforms.harvester_runner import PLATFORM_SWITCHES, _build_effective_platform_config

        custom_switches = dict(PLATFORM_SWITCHES)
        custom_switches["rss"] = False
        custom_switches["treenews"] = True
        custom_switches["x"] = False
        resolved = resolve_target_sources(group="all", switches=custom_switches)
        self.assertNotIn("rss", resolved)
        self.assertNotIn("x", resolved)
        self.assertIn("treenews", resolved)

        plan = build_schedule_plan(
            sources=["wallstreetcn", "treenews"],
            platform_configs={
                "wallstreetcn": {"interval_seconds": 120},
                "treenews": {"interval_seconds": 90},
            },
        )
        self.assertEqual(plan["wallstreetcn"]["interval_seconds"], 120)
        self.assertEqual(plan["treenews"]["interval_seconds"], 90)

        eff_cfg = _build_effective_platform_config(
            "treenews",
            effective_p_cfgs={"treenews": {"limit": 15}},
            news_cfg={"treenews": {"enabled": False, "limit": 30}},
            download_media=False,
            config_path=None,
            force_enabled=False,
        )
        self.assertTrue(eff_cfg["enabled"])
        self.assertEqual(eff_cfg["limit"], 15)

    def test_long_run_incident_ledger_cumulative_counters_and_global_config_forwarding(self):
        import json as _json
        import sys
        import tempfile
        from pathlib import Path
        from unittest.mock import patch

        from platforms import harvester_runner as hr

        with tempfile.TemporaryDirectory() as tmpdir:
            inc_path = Path(tmpdir) / "incidents.jsonl"
            plan = build_schedule_plan(sources=["wallstreetcn"], enforce_min_interval=False)
            sched = FlexibleHarvestScheduler(plan, start_now_ts=100.0, incident_path=inc_path)

            with patch("platforms.harvester_runner.run_harvest_once") as mock_once:
                # 1. Healthy run writes ZERO incident lines
                mock_once.return_value = {
                    "platform_stats": {
                        "wallstreetcn": {"status": "ok", "harvested_count": 50, "new_count": 3, "elapsed_seconds": 1.2}
                    }
                }
                sched.run_pending_cycle(now_ts=100.0, round_no=1, enable_mongo=False, print_report=False)
                self.assertFalse(inc_path.exists())

                # 2. Failure run writes 1 anomaly event and increments error_runs
                mock_once.return_value = {
                    "platform_stats": {
                        "wallstreetcn": {
                            "status": "error",
                            "harvested_count": 0,
                            "new_count": 0,
                            "elapsed_seconds": 0.4,
                            "alerts": ["timeout"],
                        }
                    }
                }
                sched.run_pending_cycle(now_ts=300.0, round_no=2, enable_mongo=False, print_report=False)
                lines = [ln for ln in inc_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
                self.assertEqual(len(lines), 1)
                self.assertEqual(_json.loads(lines[0])["event_type"], "anomaly")

                # 3. Recovery run writes 1 recovered event
                mock_once.return_value = {
                    "platform_stats": {
                        "wallstreetcn": {"status": "ok", "harvested_count": 40, "new_count": 2, "elapsed_seconds": 1.0}
                    }
                }
                sched.run_pending_cycle(now_ts=600.0, round_no=3, enable_mongo=False, print_report=False)
                lines = [ln for ln in inc_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
                self.assertEqual(len(lines), 2)
                self.assertEqual(_json.loads(lines[1])["event_type"], "recovered")

            rt = sched.export_runtime_status(now_ts=600.0)["sources"]["wallstreetcn"]
            self.assertEqual(rt["total_runs"], 3)
            self.assertEqual(rt["ok_runs"], 2)
            self.assertEqual(rt["error_runs"], 1)
            self.assertEqual(rt["recovered_count"], 1)
            self.assertEqual(rt["total_new_inserted"], 5)

            # Cap check on _append_incident_records
            cap_path = Path(tmpdir) / "capped.jsonl"
            hr._append_incident_records([{"idx": i} for i in range(6)], incident_path=cap_path, max_records=3)
            kept = [_json.loads(x)["idx"] for x in cap_path.read_text(encoding="utf-8").splitlines() if x.strip()]
            self.assertEqual(kept, [3, 4, 5])

        # Verify IDE zero-arg main() forwards GLOBAL_SCHEDULE_CONFIG cleanly
        patched_global = {
            "continuous_loop": True,
            "daemon_default_group": "news",
            "download_media": False,
            "enable_mongo_upsert": False,
            "mongo_collection_name": "custom_test_col",
            "snapshot_filename": "custom_snap.json",
        }
        with patch.object(sys, "argv", ["harvester_runner.py"]), patch.dict(
            hr.GLOBAL_SCHEDULE_CONFIG, patched_global, clear=True
        ), patch("platforms.harvester_runner.run_flexible_daemon") as mock_daemon:
            hr.main(None)
            mock_daemon.assert_called_once_with(
                group="news",
                download_media=False,
                enable_mongo=False,
                collection_name="custom_test_col",
                snapshot_filename="custom_snap.json",
            )

    def test_extractor_watcherguru_jsonld_coindesk_rss_x_hydration_newsnow_and_comments(self):
        from types import SimpleNamespace
        from unittest.mock import patch

        from platforms import external_link_extractor as ext
        from platforms.harvesters.binance_harvester import BinanceHarvester
        from platforms.harvesters.newsnow_harvester import _is_enrichable_newsnow_url
        from platforms.harvesters.reddit_harvester import RedditHarvester
        from platforms.harvesters.treenews_harvester import TreeNewsHarvester

        # 1. WatcherGuru alert follows embedded l.url and preserves card.png fallback og_image
        wg_html = (
            '<html><head><meta property="og:image" content="https://watcherguru.com/alert/abc/card.png"/>'
            '<meta property="og:title" content="Watcher Guru Alert Headline"/>'
            '<script>var cfg={};l.url="https://example.org/full-story";</script></head>'
            '<body><h3>Alert Terminal</h3>' + ("<!-- pad -->" * 12) + '</body></html>'
        )
        downstream_html = (
            '<html><head><meta property="og:title" content="Full Story"/></head><body>'
            + ("<p>" + ("Detailed reporting paragraph about the event. " * 7) + "</p>")
            + "</body></html>"
        )

        def fake_get(url, headers=None, proxies=None, timeout=10, fallback_proxies=None):
            if "watcherguru.com/alert/" in url:
                return SimpleNamespace(status_code=200, url=url, headers={"content-type": "text/html"}, text=wg_html)
            if "example.org/full-story" in url:
                return SimpleNamespace(status_code=200, url=url, headers={"content-type": "text/html"}, text=downstream_html)
            if "coindesk.com/business/" in url:
                return SimpleNamespace(status_code=429, url=url, headers={"content-type": "text/html"}, text="Vercel Security Checkpoint")
            return SimpleNamespace(status_code=404, url=url, headers={}, text="")

        with patch("platforms.external_link_extractor._http_get_with_fallback", side_effect=fake_get):
            wg_art = ext.fetch_external_article("https://watcherguru.com/alert/abc")
            self.assertIsNotNone(wg_art)
            self.assertIn("Detailed reporting paragraph", wg_art["text"])
            self.assertEqual(wg_art["og_image"], "https://watcherguru.com/alert/abc/card.png")

            # CoinDesk 429 falls back cleanly to official RSS summary & image
            rss_xml = (
                '<?xml version="1.0"?><rss xmlns:media="http://search.yahoo.com/mrss/"><channel><item>'
                '<title>CoinDesk Headline</title>'
                '<link>https://www.coindesk.com/business/2026/12/02/test-slug</link>'
                '<description>' + ("CoinDesk official editorial summary with detailed context for the story. " * 2) + '</description>'
                '<media:content url="https://cdn.sanity.io/images/test.jpg"/>'
                '</item></channel></rss>'
            )
            with ext._COINDESK_RSS_LOCK:
                ext._COINDESK_RSS_CACHE["fetched_at"] = 0.0
                ext._COINDESK_RSS_CACHE["by_path"] = {}
            with patch("platforms.external_link_extractor.requests.get", return_value=SimpleNamespace(status_code=200, text=rss_xml)):
                cd_art = ext.fetch_external_article("https://www.coindesk.com/business/2026/12/02/test-slug")
                self.assertIsNotNone(cd_art)
                self.assertIn("CoinDesk official editorial summary", cd_art["text"])
                self.assertEqual(cd_art["og_image"], "https://cdn.sanity.io/images/test.jpg")

        # 2. JSON-LD respects isAccessibleForFree=false paywall while extracting open articleBody
        open_ld = (
            '<html><head><script type="application/ld+json">'
            '{"headline":"Open Piece","articleBody":"' + ("Open full body sentence. " * 10) + '"}'
            '</script></head><body></body></html>'
        )
        paywall_ld = (
            '<html><head><script type="application/ld+json">'
            '{"isAccessibleForFree":false,"articleBody":"' + ("Paywalled body sentence. " * 10) + '"}'
            '</script></head><body></body></html>'
        )
        self.assertIn("Open full body sentence", ext._extract_structured_article_text(open_ld)[0])
        self.assertEqual(ext._extract_structured_article_text(paywall_ld)[0], "")

        # 3. NewsNow enrichable hosts allow cls.cn & github.com while skipping wallstreetcn/livenews & weibo
        self.assertTrue(_is_enrichable_newsnow_url("https://www.cls.cn/detail/2550862"))
        self.assertTrue(_is_enrichable_newsnow_url("https://api3.cls.cn/share/article/123"))
        self.assertTrue(_is_enrichable_newsnow_url("https://github.com/owner/repo"))
        self.assertFalse(_is_enrichable_newsnow_url("https://wallstreetcn.com/livenews/3209554"))
        self.assertFalse(_is_enrichable_newsnow_url("https://s.weibo.com/weibo?q=test"))

        # 4. Reddit video extracts poster preview image into cover_image & images
        rh = RedditHarvester()
        vid_post = rh._build_post_from_reddit_dict({
            "id": "vid123",
            "title": "Cool clip",
            "subreddit": "videos",
            "is_video": True,
            "created_utc": 1765000000,
            "media": {"reddit_video": {"fallback_url": "https://v.redd.it/vid123/CMAF_480.mp4", "duration": 9}},
            "preview": {"images": [{"source": {"url": "https://external-preview.redd.it/poster.jpg"}}]},
        })
        self.assertEqual(vid_post["card_type"], "BUZZ_VIDEO")
        self.assertEqual(vid_post["media"]["cover_image"], "https://external-preview.redd.it/poster.jpg")
        self.assertEqual(vid_post["media"]["images"], ["https://external-preview.redd.it/poster.jpg"])

        # 5. Unified link router hydrates X tweets (TreeNews & Telegram) + 2-hop chase while ignoring X profile URLs
        tn = TreeNewsHarvester()
        p_tn = tn._convert_item({
            "_id": "2128173265210483114",
            "source": "Twitter",
            "title": "Alice (@alice): Short",
            "url": "https://x.com/alice/status/2128173265210483114#",
            "time": 1765000000000,
        })
        p_tg = {
            "source": "telegram",
            "post_id": "tg_ch_99",
            "content": {"text_content": "Breaking alert via X"},
            "metadata": {"external_url": "https://x.com/bob/status/2128173265210483999"},
            "media": {"images": []},
        }
        p_profile = {
            "source": "telegram",
            "post_id": "tg_ch_100",
            "content": {"text_content": "Follow official account"},
            "metadata": {"external_url": "https://x.com/OpenAI"},
            "media": {"images": []},
        }
        self.assertTrue(ext.is_enrichable_link_url("https://x.com/bob/status/2128173265210483999"))
        self.assertFalse(ext.is_enrichable_link_url("https://x.com/OpenAI"))

        def fake_x_lookup(url_or_id, screen_name="", timeout=8, proxies=None):
            if "2128173265210483114" in str(url_or_id):
                return {"text": "Short\n[引用 @bob]: Deep quote body", "images": ["https://pbs.twimg.com/img1.jpg"], "external_url": "https://news.example.org/deep-story"}
            if "2128173265210483999" in str(url_or_id):
                return {"text": "Full TG-linked tweet text with details.", "images": ["https://pbs.twimg.com/tg.jpg"], "external_url": None}
            return None

        hop2_html = "<html><head><title>Deep Story</title></head><body>" + ("<p>" + ("Long analytical reporting paragraph from 2nd hop article. " * 6) + "</p>") + "</body></html>"
        with patch("platforms.external_link_extractor.fetch_x_status_zero_auth", side_effect=fake_x_lookup), \
             patch("platforms.external_link_extractor._http_get_with_fallback", return_value=SimpleNamespace(status_code=200, headers={"content-type": "text/html"}, text=hop2_html, url="https://news.example.org/deep-story")):
            cnt = ext.enrich_posts_with_external_articles([p_tn, p_tg, p_profile], proxies={})
            self.assertEqual(cnt, 2)
            self.assertIn("[引用 @bob]: Deep quote body", p_tn["content"]["text_content"])
            self.assertIn("【原帖关联外链全文", p_tn["content"]["text_content"])
            self.assertEqual(p_tn["media"]["images"], ["https://pbs.twimg.com/img1.jpg"])
            self.assertIn("Full TG-linked tweet text with details.", p_tg["content"]["text_content"])
            self.assertEqual(p_tg["media"]["images"], ["https://pbs.twimg.com/tg.jpg"])
            self.assertEqual(p_profile["content"]["text_content"], "Follow official account")

        # 6. Shared BasePlatformHarvester.attach_comments_concurrent attaches replies only on commented posts
        bh = BinanceHarvester()
        posts_in = [
            {"post_id": "p0", "engagement": {"comment_count": 0}, "comments": []},
            {"post_id": "p5", "engagement": {"comment_count": 5}, "comments": []},
        ]
        with patch.object(bh, "fetch_post_comments", return_value=[{"reply_id": "r1", "content": "hi"}]) as mock_cmt:
            attached = bh.attach_comments_concurrent(posts_in, top_n_comments=5, max_comments_per_post=5)
            self.assertEqual(attached, 1)
            mock_cmt.assert_called_once_with("p5", max_comments=5)
            self.assertEqual(len(posts_in[1]["comments"]), 1)
            self.assertEqual(posts_in[0]["comments"], [])

    def test_headless_spa_fallback_strict_non_bypass_and_batch_enrichment(self):
        """开放 HTTP 200 JS/SPA 触发无头无图兜底，反爬/登录/付费门禁严格拦截且环境无 Playwright 时平滑降级。"""
        from types import SimpleNamespace
        from unittest.mock import patch
        from platforms import external_link_extractor as ext

        spa_shell_html = (
            '<html><head><title>Toutiao Trending</title></head><body>'
            '<div id="root"></div>'
            + '<script src="/static/app.js"></script>'
            + ("<!-- spa chunk -->" * 80)
            + '</body></html>'
        )
        paywall_spa_html = spa_shell_html.replace('</head>', '<script type="application/ld+json">{"isAccessibleForFree":false}</script></head>')
        turnstile_spa_html = spa_shell_html.replace('<body>', '<body><div class="cf-turnstile"></div>')

        self.assertTrue(ext._looks_like_open_js_spa(spa_shell_html, "https://www.toutiao.com/trending/7714661238466154038/", "Toutiao Trending", 0))
        self.assertFalse(ext._looks_like_open_js_spa(paywall_spa_html, "https://example.com/paid-story", "Paid", 0))
        self.assertFalse(ext._looks_like_open_js_spa(turnstile_spa_html, "https://example.com/gated", "Gated", 0))
        self.assertFalse(ext._looks_like_open_js_spa(spa_shell_html, "https://www.baidu.com/s?wd=hot", "Baidu", 0))
        self.assertFalse(ext._looks_like_login_or_challenge_page("https://example.com/news/why-login-outage-happened", "Outage News", "Long report body " * 20))
        self.assertTrue(ext._looks_like_login_or_challenge_page("https://passport.weibo.com/sso/signin", "Login", "Please sign in"))

        def fake_get(url, headers=None, proxies=None, timeout=10, fallback_proxies=None):
            if "toutiao.com/trending" in url:
                return SimpleNamespace(status_code=200, headers={"content-type": "text/html"}, text=spa_shell_html, url=url)
            if "waf-blocked.example" in url:
                return SimpleNamespace(status_code=403, headers={"content-type": "text/html"}, text="Just a moment...", url=url)
            if "redirect-login.example" in url:
                return SimpleNamespace(status_code=200, headers={"content-type": "text/html"}, text=spa_shell_html, url="https://passport.weibo.com/sso/signin")
            return SimpleNamespace(status_code=404, headers={"content-type": "text/html"}, text="not found", url=url)

        captured_candidates = []

        def fake_headless(candidates, timeout_ms=10000, max_chars=15000, max_pages=8):
            captured_candidates.extend(candidates)
            return {
                "https://www.toutiao.com/trending/7714661238466154038/": {
                    "url": "https://www.toutiao.com/trending/7714661238466154038/",
                    "title": "头条热榜详情",
                    "description": "热议摘要",
                    "text": "完整渲染的开放 SPA 新闻正文详情内容。" * 15,
                    "og_image": "https://p3.toutiaoimg.com/cover.jpg",
                    "char_count": 300,
                }
            }

        posts = [
            {"content": {"text_content": "头条标题"}, "metadata": {"external_url": "https://www.toutiao.com/trending/7714661238466154038/"}, "media": {"images": []}},
            {"content": {"text_content": "WAF 标题"}, "metadata": {"external_url": "https://waf-blocked.example/post"}, "media": {"images": []}},
            {"content": {"text_content": "登录跳转"}, "metadata": {"external_url": "https://redirect-login.example/post"}, "media": {"images": []}},
        ]

        with patch("platforms.external_link_extractor._http_get_with_fallback", side_effect=fake_get), \
             patch("platforms.external_link_extractor._fetch_articles_via_headless_browser", side_effect=fake_headless):
            enriched = ext.enrich_posts_with_external_articles(posts, proxies={})

        self.assertEqual(enriched, 1)
        self.assertEqual([c["orig_url"] for c in captured_candidates], ["https://www.toutiao.com/trending/7714661238466154038/"])
        self.assertIn("【原帖关联外链全文", posts[0]["content"]["text_content"])
        self.assertEqual(posts[0]["media"]["images"], ["https://p3.toutiaoimg.com/cover.jpg"])
        self.assertNotIn("【原帖关联外链全文", posts[1]["content"]["text_content"])
        self.assertNotIn("【原帖关联外链全文", posts[2]["content"]["text_content"])

        # 无 playwright 时平滑降级为空字典，绝不抛错
        with patch("platforms.external_link_extractor.sync_playwright", None):
            self.assertEqual(ext._fetch_articles_via_headless_browser(captured_candidates), {})

    def test_refactored_guards_direct_router_cache_short_circuit_and_two_lanes(self):
        """验证独立小号/子源冷却护栏、CoinDesk/见闻一步到位直达、30分钟复抓短路与双跑道调度拆分。"""
        import tempfile
        import time
        from datetime import datetime, timedelta, timezone
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import patch

        from common.post_utils import AccountIsolationError
        from platforms import external_link_extractor as ext
        from platforms import harvester_runner as hr
        from platforms.harvesters.base_harvester import BasePlatformHarvester
        from platforms.harvesters.rss_harvester import RssHarvester
        from platforms.harvesters.runtime_guards import BurnerHealthGuard, SubSourceCooldownGuard

        # 1. BurnerHealthGuard: physical isolation of x_myself & auto-unlock on fingerprint change
        with self.assertRaises(AccountIsolationError):
            BurnerHealthGuard("x", "x_burner_health_state.json", session_dir=r"W:\sessions\x_myself")

        with tempfile.TemporaryDirectory() as tmpdir:
            sess_dir = Path(tmpdir) / "x_xiaohao"
            (sess_dir / "Default").mkdir(parents=True)
            cookie_file = sess_dir / "Default" / "Cookies"
            cookie_file.write_bytes(b"v1")
            guard = BurnerHealthGuard("x", str(Path(tmpdir) / "burner.json"), session_dir=str(sess_dir))
            guard.mark_cooldown("u1", reason="code 326", channel="HomeTimeline")
            cooling, rem, reason = guard.check_cooldown("u1")
            self.assertTrue(cooling)
            self.assertGreater(rem, 0)
            self.assertEqual(reason, "code 326")

            # Simulate user refreshing cookies cleanly (fingerprint shifts -> auto unlock)
            with patch.object(guard, "compute_fingerprint", return_value="u1:new_mtime"):
                cooling2, _, _ = guard.check_cooldown("u1")
                self.assertFalse(cooling2)

            # 2. SubSourceCooldownGuard isolates 1 bad RSS feed (429) without warning/slowing healthy feeds
            sub_guard = SubSourceCooldownGuard("rss", state_path=Path(tmpdir) / "sub_cd.json", base_cooldown_seconds=1800)
            rh = RssHarvester(subsource_guard=sub_guard)
            rss_ok_xml = (
                '<?xml version="1.0"?><rss version="2.0"><channel><title>Good</title>'
                '<item><title>Good Story Title</title><link>https://good.example/1</link>'
                '<description>Detailed valid body text.</description></item></channel></rss>'
            )
            fake_cfg = {
                "rss": {
                    "enabled": True,
                    "per_feed_limit": 5,
                    "fetch_external_links": False,
                    "feeds": [
                        {"id": "good1", "name": "Good1", "url": "https://good1.example/rss", "enabled": True, "use_proxy": False},
                        {"id": "good2", "name": "Good2", "url": "https://good2.example/rss", "enabled": True, "use_proxy": False},
                        {"id": "bad429", "name": "Bad429", "url": "https://bad.example/rss", "enabled": True, "use_proxy": False},
                    ],
                }
            }

            def fake_rss_get(url, proxies=None, timeout=15):
                if "bad.example" in url:
                    return SimpleNamespace(status_code=429, content=b"")
                return SimpleNamespace(status_code=200, content=rss_ok_xml.encode("utf-8"))

            with patch("platforms.harvesters.rss_harvester.get_adapter_source_config", return_value=fake_cfg["rss"]), \
                 patch.object(rh.session, "get", side_effect=fake_rss_get), \
                 patch("platforms.harvesters.rss_harvester.normalize_and_enrich_posts_batch", side_effect=lambda ps, **kw: ps):
                posts = rh.harvest({"download_media": False})
            self.assertTrue(len(posts) >= 1)
            self.assertEqual(rh.get_health_summary()["health_status"], "healthy")
            self.assertTrue(sub_guard.is_cooling_down("bad429")[0])
            self.assertFalse(sub_guard.is_cooling_down("good1")[0])

        # 3. Direct-to-RSS CoinDesk (0 wasted _http_get_with_fallback probes!) & WallstreetCN JSON routing from Telegram
        rss_xml = (
            '<?xml version="1.0"?><rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/">'
            '<channel><item><title>CD Direct Title</title>'
            '<link>https://www.coindesk.com/markets/2026/12/03/direct-hit</link>'
            '<description>' + ("Direct official CoinDesk RSS summary without touching 429 HTML page. " * 2) + '</description>'
            '<media:content url="https://cdn.sanity.io/cd.jpg" medium="image"/></item></channel></rss>'
        )
        with ext._COINDESK_RSS_LOCK:
            ext._COINDESK_RSS_CACHE["fetched_at"] = 0.0
            ext._COINDESK_RSS_CACHE["by_path"] = {}
        with patch("platforms.external_link_extractor._http_get_with_fallback") as mock_http, \
             patch("platforms.external_link_extractor.requests.get", return_value=SimpleNamespace(status_code=200, text=rss_xml)):
            cd_res = ext.fetch_external_article("https://www.coindesk.com/markets/2026/12/03/direct-hit")
            mock_http.assert_not_called()
            self.assertIsNotNone(cd_res)
            self.assertEqual(cd_res["og_image"], "https://cdn.sanity.io/cd.jpg")

        tg_wscn = {
            "source": "telegram",
            "post_id": "tg_wscn_1",
            "content": {"text_content": "见闻快讯"},
            "metadata": {"external_url": "https://wallstreetcn.com/articles/3789012"},
            "media": {"images": []},
        }
        wscn_json = {"data": {"title": "见闻深文", "content": "<p>" + ("宏观深度正文分析内容。" * 25) + "</p>", "image": {"uri": "https://img.wscn/1.png"}, "uri": "https://wallstreetcn.com/articles/3789012"}}
        with patch("platforms.harvesters.wallstreetcn_harvester.requests.get", return_value=SimpleNamespace(status_code=200, json=lambda: wscn_json)):
            w_cnt = ext.enrich_posts_with_external_articles([tg_wscn], proxies={})
            self.assertEqual(w_cnt, 1)
            self.assertIn("宏观深度正文分析内容", tg_wscn["content"]["text_content"])
            self.assertEqual(tg_wscn["media"]["images"], ["https://img.wscn/1.png"])

        # 4. Pre-enrichment DB short-circuit & healthy skipped-fresh accounting
        class _DummyHarv(BasePlatformHarvester):
            SOURCE_NAME = "telegram"
            def fetch_hot_or_recommended(self, count=20, **kwargs):
                return []
            def harvest(self, config=None):
                return []

        now_utc = datetime.now(timezone.utc)
        existing_db = {
            "tg_fresh": {
                "post_id": "tg_fresh",
                "db_update_time": now_utc - timedelta(minutes=5),
                "content": {"text_content": "old"},
                "metadata": {"platform_extra": {}},
                "media": {},
            },
            "tg_aged_ok": {
                "post_id": "tg_aged_ok",
                "db_update_time": now_utc - timedelta(hours=2),
                "content": {"text_content": "Title\n\n【原帖关联外链全文 | 来源: x.com】\nCached body"},
                "metadata": {"platform_extra": {"external_link_enriched": True}},
                "media": {"images": ["https://img/a.jpg"], "local_mapping": {"https://img/a.jpg": "a.jpg"}},
            },
            "tg_dead_link": {
                "post_id": "tg_dead_link",
                "db_update_time": now_utc - timedelta(hours=1),
                "content": {"text_content": "Short"},
                "metadata": {"platform_extra": {"external_link_status": "failed_or_empty", "external_link_checked_at": int(time.time()) - 600}},
                "media": {},
            },
        }
        dh = _DummyHarv(proxies={})
        in_posts = [
            {"post_id": "tg_fresh", "content": {"text_content": "Title"}, "metadata": {"platform_extra": {}}, "media": {}},
            {"post_id": "tg_aged_ok", "content": {"text_content": "Title"}, "metadata": {"platform_extra": {}}, "media": {}},
            {"post_id": "tg_dead_link", "content": {"text_content": "Short"}, "metadata": {"platform_extra": {"external_url": "https://dead.example/403"}}, "media": {}},
        ]
        filtered = dh.apply_existing_post_cache(
            in_posts,
            {
                "_existing_lookup": lambda src, pids: existing_db,
                "re_poll_refresh_seconds": 1800,
                "failed_link_retry_seconds": 86400,
            },
        )
        self.assertEqual([p["post_id"] for p in filtered], ["tg_aged_ok", "tg_dead_link"])
        self.assertEqual(dh.last_skipped_fresh_count, 1)
        self.assertTrue(filtered[0]["metadata"]["platform_extra"]["external_link_enriched"])
        self.assertIn("Cached body", filtered[0]["content"]["text_content"])
        self.assertTrue(filtered[1]["metadata"]["platform_extra"]["external_link_skip_retry"])
        self.assertEqual(ext.enrich_posts_with_external_articles([filtered[1]], proxies={}), 0)

        dh.last_skipped_fresh_count = 15
        summary = hr._summarize_platform_execution("telegram", {"download_media": True}, dh, [], {"new_count": 0, "updated_count": 0}, 1.2)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["alerts"], [])

        # 5. Two-lane concurrency: hn/binance/okx run concurrently; only x/reddit serialize
        conc_lane, ser_lane = hr.split_execution_lanes(["telegram", "hackernews", "binance", "okx", "x", "reddit"])
        self.assertEqual(conc_lane, ["telegram", "hackernews", "binance", "okx"])
        self.assertEqual(ser_lane, ["x", "reddit"])

    def test_binance_comment_fix_alert_and_media_protocol_guards(self):
        """验证币安评论不被二次清洗清空、>=3帖补评全空必告警，以及下载器协议层拒收视频与>15MB大图。"""
        import asyncio
        import tempfile
        from pathlib import Path
        from unittest.mock import patch

        from common import common_utils as cu
        from platforms.harvesters.base_harvester import BasePlatformHarvester
        from platforms.harvesters.binance_harvester import BinanceHarvester

        # 1. BinanceHarvester.fetch_post_comments keeps already-cleaned dicts from fetch_binance_replies
        bh = BinanceHarvester()
        cleaned_payload = [{
            "reply_id": 9001,
            "parent_id": "394265332168491",
            "create_time": 1765000000000,
            "author_uid": "u1",
            "author_name": "TraderJoe",
            "content": "Bullish setup on BTC!",
            "likes": 18,
            "replies": 2,
            "views": 120,
            "images": ["https://img.example/reply.png"],
        }]
        with patch("platforms.harvesters.binance_harvester.fetch_binance_replies", return_value=cleaned_payload):
            cmts = bh.fetch_post_comments("394265332168491", max_comments=5)
        self.assertEqual(len(cmts), 1)
        self.assertIn("Bullish setup on BTC!", cmts[0]["content"])
        self.assertIn("[插图: https://img.example/reply.png]", cmts[0]["content"])
        self.assertEqual(cmts[0]["author_name"], "TraderJoe")
        self.assertEqual(cmts[0]["likes"], 18)

        # 2. attach_comments_concurrent emits COMMENTS_FETCH_BROKEN when >= 3 commented targets return []
        class _Dummy(BasePlatformHarvester):
            SOURCE_NAME = "binance"
            def fetch_hot_or_recommended(self, count=20, **kwargs):
                return []
            def harvest(self, config=None):
                return []

        d = _Dummy(proxies={})
        targets = [{"post_id": f"p{i}", "engagement": {"comment_count": 10}, "comments": []} for i in range(3)]
        with patch.object(d, "fetch_post_comments", return_value=[]):
            cnt = d.attach_comments_concurrent(targets, top_n_comments=5, max_workers=2)
        self.assertEqual(cnt, 0)
        codes = [iss["code"] for iss in d.get_health_summary()["issues"]]
        self.assertIn("COMMENTS_FETCH_BROKEN", codes)

        # 3. _download_media_async blocks video/* Content-Type and >15MB streams at HTTP layer
        class _FakeStreamResp:
            def __init__(self, headers, chunks):
                self.headers = headers
                self._chunks = chunks
            def raise_for_status(self):
                return None
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def aiter_bytes(self):
                for c in self._chunks:
                    yield c

        class _FakeAsyncClient:
            def __init__(self, resp):
                self._resp = resp
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            def stream(self, *args, **kwargs):
                return self._resp

        with tempfile.TemporaryDirectory() as tmpdir:
            vid_resp = _FakeStreamResp({"content-type": "video/mp4"}, [b"fake-video-bytes"])
            with patch("httpx.AsyncClient", return_value=_FakeAsyncClient(vid_resp)):
                out_vid = asyncio.run(cu._download_media_async("https://cdn.example/no-ext-video", save_dir=tmpdir, proxy=""))
            self.assertIsNone(out_vid)
            self.assertEqual(list(Path(tmpdir).iterdir()), [])

            big_chunk = b"x" * (8 * 1024 * 1024)
            big_resp = _FakeStreamResp({"content-type": "image/png"}, [big_chunk, big_chunk])
            with patch("httpx.AsyncClient", return_value=_FakeAsyncClient(big_resp)):
                out_big = asyncio.run(cu._download_media_async("https://cdn.example/huge.png", save_dir=tmpdir, proxy=""))
            self.assertIsNone(out_big)
            self.assertEqual(list(Path(tmpdir).iterdir()), [])

    def test_okx_buzz_long_oss_hydration_and_non_ascii_coin_referer(self):
        """验证 OKX BUZZ_LONG 自动拉取并解析 contentOssUrl 正文与配图，且非 ASCII 币种 referer 安全编码。"""
        from types import SimpleNamespace
        from platforms import okx_api

        blocks = [
            {"type": "heading", "children": [{"text": "策略原理"}]},
            {"type": "paragraph", "children": [{"text": "第一段完整正文分析"}, {"text": "$BTC", "marks": ["cashtag"]}]},
            {"type": "bulletList", "items": [{"children": [{"text": "买入现货"}]}]},
            {"type": "orderedList", "items": [{"children": [{"text": "设置对冲"}]}]},
            {"type": "blockquote", "blocks": [{"type": "paragraph", "children": [{"text": "关键公式"}]}]},
            {"type": "image", "url": "cdn/trade/content/planet/images/test_oss.jpg"},
        ]
        parsed_txt, parsed_imgs = okx_api._parse_okx_oss_blocks(blocks)
        self.assertIn("### 策略原理", parsed_txt)
        self.assertIn("第一段完整正文分析$BTC", parsed_txt)
        self.assertIn("- 买入现货", parsed_txt)
        self.assertIn("1. 设置对冲", parsed_txt)
        self.assertIn("> 关键公式", parsed_txt)
        self.assertEqual(parsed_imgs, ["https://www.okx.com/cdn/trade/content/planet/images/test_oss.jpg"])

        item = {
            "post_id": "94438013365728",
            "card_type": "BUZZ_LONG",
            "content": {"title": "策略标题", "text_content": "策略标题\n短短导语摘要"},
            "media": {"images": [], "local_mapping": {}},
        }
        fake_session = MagicMock()
        fake_session.get.return_value = SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"version": 1, "blocks": blocks},
        )
        with patch("platforms.okx_api.fetch_okx_post_detail", return_value={"contentList": [{"contentOssUrl": "https://www.okx.com/cdn/trade/content/article-body/94438013365728.json"}]}):
            okx_api._enrich_single_okx_post(item, session=fake_session, download_media=False)
        self.assertIn("策略标题", item["content"]["text_content"])
        self.assertIn("第一段完整正文分析$BTC", item["content"]["text_content"])
        self.assertIn("[插图: https://www.okx.com/cdn/trade/content/planet/images/test_oss.jpg]", item["content"]["text_content"])
        self.assertIn("https://www.okx.com/cdn/trade/content/planet/images/test_oss.jpg", item["media"]["images"])

        # Fallback: OSS HTTP fails -> excerpt preserved cleanly
        item_fb = {
            "post_id": "94438013365729",
            "card_type": "BUZZ_LONG",
            "content": {"title": "标题", "text_content": "原有摘要"},
            "media": {"images": [], "local_mapping": {}},
        }
        with patch("platforms.okx_api.fetch_okx_post_detail", side_effect=RuntimeError("network")):
            okx_api._enrich_single_okx_post(item_fb, session=fake_session, download_media=False)
        self.assertEqual(item_fb["content"]["text_content"], "原有摘要")

        # Non-ASCII coin referer safety in fetch_okx_coin_feed
        with patch("platforms.okx_api._paginate_okx_cursor_feed", return_value=[]) as mock_pg:
            okx_api.fetch_okx_coin_feed("哈基米", required_count=5)
            passed_ref = mock_pg.call_args.kwargs.get("referer") or mock_pg.call_args.args[1]
            passed_ref.encode("latin-1")

    def test_binance_non_ascii_token_encoding_and_error_surfacing(self):
        """验证币安中文热搜币 referer 编码与失败显式上抛健康预警。"""
        from platforms import binance_api
        from platforms.harvesters.binance_harvester import BinanceHarvester

        with patch("platforms.binance_api.requests.post") as mock_post:
            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.raise_for_status.return_value = None
            mock_resp.json.return_value = {"data": []}
            mock_post.return_value = mock_resp

            binance_api.get_binance_feed_token(token="哈基米", required_count=5, raise_on_error=True)
            sent_headers = mock_post.call_args.kwargs["headers"]
            for k, v in sent_headers.items():
                str(v).encode("latin-1")
            self.assertIn("%E5%93%88%E5%9F%BA%E7%B1%B3", sent_headers["referrer"])

        bh = BinanceHarvester()
        with patch("platforms.harvesters.binance_harvester.fetch_binance_feed", side_effect=RuntimeError("boom")):
            hits = bh.search_or_topic_posts("哈基米", count=5, is_coin_token=True, reset_health=True)
        self.assertEqual(hits, [])
        issues = bh.get_health_summary()["issues"]
        self.assertTrue(any(i["code"] == "BINANCE_SEARCH_ERROR" and i["level"] == "warning" for i in issues))

    def test_media_download_follows_redirects_and_rejects_html_redirects(self):
        """验证媒体下载开启 follow_redirects=True 并拒收重定向后的 text/html 网页响应。"""
        import asyncio
        from common import common_utils as cu

        class _FakeStreamResp:
            def __init__(self, headers, chunks):
                self.headers = headers
                self._chunks = chunks
            def raise_for_status(self):
                return None
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def aiter_bytes(self):
                for c in self._chunks:
                    yield c

        captured_kwargs = []

        class _FakeAsyncClient:
            def __init__(self, **kwargs):
                captured_kwargs.append(kwargs)
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            def stream(self, *args, **kwargs):
                return _FakeStreamResp({"content-type": "text/html; charset=utf-8"}, [b"<html>redirected</html>"])

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch("httpx.AsyncClient", side_effect=_FakeAsyncClient):
                out = asyncio.run(cu._download_media_async("http://www.techmeme.com/261203/i13.jpg", save_dir=tmpdir, proxy=""))
            self.assertIsNone(out)
            self.assertTrue(captured_kwargs and captured_kwargs[0].get("follow_redirects") is True)
            self.assertEqual(list(Path(tmpdir).iterdir()), [])

    def test_external_link_extractor_cjk_length_utf8_next_data_and_overflow_non_lockout(self):
        """验证缺省编码 UTF-8 回退、CJK 等价长度、__NEXT_DATA__ 取最长正文、广告/畸形链接拦截与超额/瞬时错不锁死。"""
        from types import SimpleNamespace
        from platforms import external_link_extractor as ext

        # 1. URL hygiene
        self.assertFalse(ext.is_enrichable_link_url("https://www.bsmkweb.cc/register?ref=107466145"))
        self.assertFalse(ext.is_enrichable_link_url("http://AMZN%EF%BC%88Amazon.com/"))
        self.assertFalse(ext.is_enrichable_link_url("https://example.com/news/abc…"))
        self.assertTrue(ext.is_enrichable_link_url("https://ai-killchain.airwars.org"))

        # 2. Missing charset UTF-8 decode + CJK __NEXT_DATA__ articleDetail (140 CJK chars) + detailData.summary
        cls_body = "财联社12月3日电，据中核矿业科技集团有限公司消息，核工业北京化工冶金研究院与中核海外有限公司在广州签署四方合作协议，中国—纳米比亚铀资源高效开发联合实验室科研试验基地正式签约揭牌成立，各方将围绕天然铀绿色开采与选冶协同攻关。"
        nd_payload = json.dumps({"props": {"pageProps": {"articleDetail": {"title": "签约揭牌", "content": cls_body}}}}, ensure_ascii=False)
        cls_html_bytes = f'<html><head><title>财联社</title></head><body><script id="__NEXT_DATA__" type="application/json">{nd_payload}</script></body></html>'.encode("utf-8")
        cls_resp = SimpleNamespace(
            status_code=200,
            headers={"content-type": "text/html"},
            content=cls_html_bytes,
            encoding="ISO-8859-1",
            apparent_encoding="utf-8",
            text=cls_html_bytes.decode("latin-1", errors="replace"),
            url="https://www.cls.cn/detail/2552308",
        )
        with patch("platforms.external_link_extractor._http_get_with_fallback", return_value=cls_resp):
            art = ext.fetch_external_article("https://www.cls.cn/detail/2552308", proxies={})
        self.assertIsNotNone(art)
        self.assertIn("核工业北京化工冶金研究院", art["text"])

        # Short English shell still rejected (< 200)
        en_short_html = "<html><head><title>Sign in</title></head><body><p>Please sign in to read full content on this portal today.</p></body></html>"
        en_resp = SimpleNamespace(status_code=200, headers={"content-type": "text/html"}, text=en_short_html, url="https://example.com/p")
        with patch("platforms.external_link_extractor._http_get_with_fallback", return_value=en_resp):
            self.assertIsNone(ext.fetch_external_article("https://example.com/p", proxies={}))

        # 3. Headless overflow & transient 500 error MUST NOT stamp failed_or_empty
        spa_html = '<html><head><title>SPA</title></head><body><div id="root"></div><script src="/a.js"></script>' + ("<!--x-->" * 160) + "</body></html>"
        def fake_get_mixed(url, **kwargs):
            if "http500" in url:
                return SimpleNamespace(status_code=500, headers={"content-type": "text/html"}, text="err", url=url)
            if "403" in url:
                return SimpleNamespace(status_code=403, headers={"content-type": "text/html"}, text="forbidden", url=url)
            return SimpleNamespace(status_code=200, headers={"content-type": "text/html"}, text=spa_html, url=url)

        posts = [
            {"content": {"text_content": "t1"}, "metadata": {"platform_extra": {"external_url": "https://spa.example/1"}}, "media": {"images": []}},
            {"content": {"text_content": "t2"}, "metadata": {"platform_extra": {"external_url": "https://spa.example/2"}}, "media": {"images": []}},
            {"content": {"text_content": "t500"}, "metadata": {"platform_extra": {"external_url": "https://http500.example/3"}}, "media": {"images": []}},
            {"content": {"text_content": "t403"}, "metadata": {"platform_extra": {"external_url": "https://403.example/4"}}, "media": {"images": []}},
        ]
        with patch("platforms.external_link_extractor._http_get_with_fallback", side_effect=fake_get_mixed), \
             patch("platforms.external_link_extractor._fetch_articles_via_headless_browser", return_value={"https://spa.example/1": {"url": "https://spa.example/1", "title": "SPA1", "text": "完整渲染长文正文详情内容。" * 15, "og_image": None}}) as mock_hl:
            enriched = ext.enrich_posts_with_external_articles(posts, proxies={}, max_headless_per_batch=1)
        self.assertEqual(enriched, 1)
        self.assertEqual(len(mock_hl.call_args.args[0]), 1)
        self.assertEqual(posts[0]["metadata"]["platform_extra"].get("external_link_status"), "ok")
        self.assertIsNone(posts[1]["metadata"]["platform_extra"].get("external_link_status"))
        self.assertIsNone(posts[2]["metadata"]["platform_extra"].get("external_link_status"))
        self.assertEqual(posts[3]["metadata"]["platform_extra"].get("external_link_status"), "failed_or_empty")

    def test_telegram_skips_service_messages_and_bare_root_urls(self):
        """验证 Telegram 剔除 pinned 等 service_message，并跳过纯根域名与股票假域名外链。"""
        tg_html = """
        <div class="tgme_channel_info_header_title"><span dir="auto">Jin10</span></div>
        <div class="tgme_header_counter">10K subscribers</div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message service_message" data-post="jin10light/1">
            <div class="tgme_widget_message_text">Jin10 pinned a photo</div>
            <time datetime="2026-12-03T10:00:00+00:00"></time>
          </div>
        </div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="jin10light/2">
            <div class="tgme_widget_message_text">港股理想汽车(<a href="http://02015.HK">02015.HK</a>)跌超3%，点此关注<a href="https://watcherguru.com/">主页</a></div>
            <time datetime="2026-12-03T10:01:00+00:00"></time>
          </div>
        </div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="jin10light/3">
            <div class="tgme_widget_message_text">真实快讯 <a href="https://example.com/news/2026">详情</a></div>
            <time datetime="2026-12-03T10:02:00+00:00"></time>
          </div>
        </div>
        """
        harvester = TelegramHarvester(proxies={})
        with patch.object(harvester.session, "get", return_value=_make_response(200, text=tg_html)):
            posts = harvester.harvest({
                "enabled": True,
                "download_media": False,
                "fetch_external_links": False,
                "channels": [{"handle": "jin10light", "name": "Jin10", "category": "finance", "lang": "zh", "enabled": True}],
            })
        by_id = {p["post_id"]: p for p in posts}
        self.assertNotIn("tg_jin10light_1", by_id)
        self.assertIsNone(by_id["tg_jin10light_2"]["metadata"]["platform_extra"]["external_url"])
        self.assertEqual(by_id["tg_jin10light_3"]["metadata"]["platform_extra"]["external_url"], "https://example.com/news/2026")

    def test_x_quoted_core_screen_name_unescape_and_newsnow_html_strip_and_dedup_alerts(self):
        """验证 X 新版 quoted.core.screen_name 与 HTML 反转义，及 NewsNow HTML 清洗与告警去重。"""
        from platforms.harvesters.x_harvester import XHarvester

        xh = XHarvester()
        tw = {
            "rest_id": "999001",
            "core": {"user_results": {"result": {"core": {"screen_name": "poster", "name": "Poster"}, "legacy": {}}}},
            "legacy": {"id_str": "999001", "full_text": "S&amp;P 500 update", "entities": {}, "extended_entities": {}, "created_at": "Wed Dec 03 10:00:00 +0000 2026"},
            "quoted_status_result": {
                "result": {
                    "rest_id": "888001",
                    "core": {"user_results": {"result": {"core": {"screen_name": "alice"}, "legacy": {}}}},
                    "legacy": {"full_text": "Quoted AT&amp;T post", "entities": {}},
                }
            },
        }
        parsed = xh._convert_raw_tweet(tw)
        self.assertIn("S&P 500 update", parsed["content"]["text_content"])
        self.assertIn("[引用 @alice]: Quoted AT&T post", parsed["content"]["text_content"])

        nh = NewsNowHarvester(proxies={})
        with patch.object(nh, "_fetch_entire_batch", return_value={"ok_b": {"items": [{"id": "1", "title": "A &amp; B", "url": "https://example.com/a", "extra": {"hover": "Line1<br/><span class='s'>Line2</span>"}}]}}), \
             patch.object(nh.session, "get", return_value=_make_response(500, text="err")):
            posts = nh.fetch_hot_or_recommended(
                count=5,
                sources=[
                    {"id": "ok_b", "name": "OK", "enabled": True},
                    {"id": "err_b", "name": "ERR", "enabled": True},
                ],
                use_proxy=False,
            )
        self.assertEqual(len(posts), 1)
        self.assertIn("A & B", posts[0]["content"]["text_content"])
        self.assertIn("Line1\nLine2", posts[0]["content"]["text_content"])
        self.assertNotIn("<br", posts[0]["content"]["text_content"])
        codes = [i["code"] for i in nh.get_health_summary()["issues"]]
        self.assertIn("HTTP_500", codes)
        self.assertNotIn("BOARD_EMPTY", codes)

    def test_comment_cache_reuse_and_persistent_subsource_alert(self):
        """验证老帖已存评论优先复用以释放补评配额，及持续失败子源上警告但不连坐整源退避。"""
        from datetime import datetime, timedelta, timezone
        from platforms.harvesters.base_harvester import BasePlatformHarvester
        from platforms.harvesters.runtime_guards import SubSourceCooldownGuard, read_active_subsource_cooldowns

        class _DummyCmtHarv(BasePlatformHarvester):
            SOURCE_NAME = "binance"
            def fetch_hot_or_recommended(self, count=20, **kwargs):
                return []
            def harvest(self, config=None):
                return []

        old_time = datetime.now(timezone.utc) - timedelta(hours=2)
        existing_db = {
            "p_cached_5": {
                "post_id": "p_cached_5",
                "db_update_time": old_time,
                "content": {"text_content": "Cached 5 comments"},
                "metadata": {"platform_extra": {}},
                "media": {},
                "comments": [{"reply_id": f"c{i}", "content": f"hi {i}"} for i in range(5)],
            },
            "p_surged": {
                "post_id": "p_surged",
                "db_update_time": old_time,
                "content": {"text_content": "Surged comments"},
                "metadata": {"platform_extra": {}},
                "media": {},
                "comments": [{"reply_id": "s1", "content": "one"}],
            },
        }
        in_posts = [
            {"post_id": "p_cached_5", "content": {"text_content": "Cached 5 comments"}, "engagement": {"comment_count": 100}, "metadata": {"platform_extra": {}}, "media": {}, "comments": []},
            {"post_id": "p_surged", "content": {"text_content": "Surged comments"}, "engagement": {"comment_count": 20}, "metadata": {"platform_extra": {}}, "media": {}, "comments": []},
            {"post_id": "p_missing", "content": {"text_content": "No comments yet"}, "engagement": {"comment_count": 15}, "metadata": {"platform_extra": {}}, "media": {}, "comments": []},
        ]
        dh = _DummyCmtHarv(proxies={})
        active = dh.apply_existing_post_cache(in_posts, {"_existing_lookup": lambda s, pids: existing_db, "re_poll_refresh_seconds": 1800})
        self.assertEqual(len(active[0]["comments"]), 5)
        self.assertEqual(active[1]["comments"], [])
        with patch.object(dh, "fetch_post_comments", return_value=[{"reply_id": "new1", "content": "fresh"}]) as mock_fetch:
            attached = dh.attach_comments_concurrent(active, top_n_comments=2, max_workers=1)
        self.assertEqual(attached, 2)
        called_ids = {c.args[0] for c in mock_fetch.call_args_list}
        self.assertEqual(called_ids, {"p_surged", "p_missing"})

        # Persistent subsource >= 3 emits SUBSOURCE_PERSISTENT_FAILURE warning without platform backoff
        with tempfile.TemporaryDirectory() as tmpdir:
            cd_path = Path(tmpdir) / "cd.json"
            guard = SubSourceCooldownGuard("rss", state_path=cd_path, base_cooldown_seconds=1800)
            guard.record_failure("phys_org", "HTTP 429", now_ts=1000)
            guard.record_failure("phys_org", "HTTP 429", now_ts=1001)
            self.assertEqual(guard.get_failure_count("phys_org", now_ts=1002), 2)
            active_cd = read_active_subsource_cooldowns(cd_path, now_ts=1002)
            self.assertEqual(active_cd["rss:phys_org"]["failures"], 2)

            rh = RssHarvester(subsource_guard=guard)
            rss_ok_xml = '<?xml version="1.0"?><rss version="2.0"><channel><item><title>OK Title</title><link>https://ok.example/1</link><description>Valid description text here.</description></item></channel></rss>'
            fake_cfg = {
                "enabled": True,
                "per_feed_limit": 5,
                "fetch_external_links": False,
                "feeds": [
                    {"id": "good1", "name": "Good", "url": "https://good.example/rss", "enabled": True, "use_proxy": False},
                    {"id": "phys_org", "name": "Phys", "url": "https://phys.org/rss-feed/", "enabled": True, "use_proxy": False, "user_agent": "AIContentResearchBot/1.0 (+https://example)"},
                ],
            }
            seen_headers = []
            def _fake_get(url, proxies=None, timeout=15, headers=None):
                seen_headers.append((url, headers))
                if "phys.org" in url:
                    return _make_response(429, text="rate limit")
                return _make_response(200, content=rss_ok_xml.encode("utf-8"))

            with patch.object(guard, "is_cooling_down", return_value=(False, 0, "")), \
                 patch("platforms.harvesters.rss_harvester.get_adapter_source_config", return_value=fake_cfg), \
                 patch.object(rh.session, "get", side_effect=_fake_get), \
                 patch("platforms.harvesters.rss_harvester.normalize_and_enrich_posts_batch", side_effect=lambda ps, **kw: ps):
                rh.harvest({"download_media": False, "_subsource_guard": guard})
            self.assertTrue(any("phys.org" in u and (h or {}).get("User-Agent", "").startswith("AIContentResearchBot") for u, h in seen_headers))
            summary = rh.get_health_summary()
            self.assertEqual(summary["health_status"], "degraded")
            self.assertTrue(any(i["code"] == "SUBSOURCE_PERSISTENT_FAILURE" and i["level"] == "warning" for i in summary["issues"]))

            next_st = compute_next_due_state(
                prev_state=None,
                plat_summary={"status": "degraded", "health_issues": summary["issues"], "harvested_count": 1, "new_count": 1, "elapsed_seconds": 1.0},
                base_interval=900,
                now_ts=2000.0,
            )
            self.assertEqual(next_st["consecutive_failures"], 0)
            self.assertEqual(next_st["last_delay_seconds"], 900)

    def test_rss_harvester_google_trends_ht_namespace_and_unique_ids(self):
        trends_xml = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:ht="https://trends.google.com/trending/rss">
  <channel>
    <title>Daily Search Trends</title>
    <item>
      <title>caitlin clark</title>
      <ht:approx_traffic>500+</ht:approx_traffic>
      <description />
      <link>https://trends.google.com/trending/rss?geo=US</link>
      <pubDate>Thu, 3 Dec 2026 05:40:00 -0800</pubDate>
      <ht:picture>https://encrypted-tbn0.gstatic.com/images?q=tbn:hero1</ht:picture>
      <ht:news_item>
        <ht:news_item_title>Highlights Video</ht:news_item_title>
        <ht:news_item_snippet />
        <ht:news_item_url>https://www.youtube.com/watch?v=abc123</ht:news_item_url>
        <ht:news_item_picture>https://encrypted-tbn0.gstatic.com/images?q=tbn:thumb1</ht:news_item_picture>
        <ht:news_item_source>YouTube</ht:news_item_source>
      </ht:news_item>
      <ht:news_item>
        <ht:news_item_title>Clark calls teammates ride-or-die</ht:news_item_title>
        <ht:news_item_snippet>Full story on Indiana Fever training camp.</ht:news_item_snippet>
        <ht:news_item_url>https://www.indystar.com/story/sports/2026/12/03/clark/123/</ht:news_item_url>
        <ht:news_item_picture>https://encrypted-tbn0.gstatic.com/images?q=tbn:thumb2</ht:news_item_picture>
        <ht:news_item_source>IndyStar</ht:news_item_source>
      </ht:news_item>
    </item>
    <item>
      <title>amazon ergo</title>
      <ht:approx_traffic>200+</ht:approx_traffic>
      <description />
      <link>https://trends.google.com/trending/rss?geo=US</link>
      <pubDate>Thu, 3 Dec 2026 06:10:00 -0800</pubDate>
      <ht:picture>https://encrypted-tbn0.gstatic.com/images?q=tbn:hero2</ht:picture>
      <ht:news_item>
        <ht:news_item_title>Introducing Amazon Ergo</ht:news_item_title>
        <ht:news_item_snippet />
        <ht:news_item_url>https://www.aboutamazon.com/amazon-ergo</ht:news_item_url>
        <ht:news_item_picture>https://encrypted-tbn0.gstatic.com/images?q=tbn:thumb3</ht:news_item_picture>
        <ht:news_item_source>About Amazon</ht:news_item_source>
      </ht:news_item>
    </item>
  </channel>
</rss>""".encode("utf-8")

        rh = RssHarvester(proxies={})
        feed_cfg = {
            "id": "google_trends_us",
            "name": "Google Trends US",
            "url": "https://trends.google.com/trending/rss?geo=US",
            "category": "trends",
            "lang": "en",
            "use_proxy": False,
            "fetch_external_links": True,
        }
        with patch.object(rh.session, "get", return_value=_make_response(200, content=trends_xml)):
            fid, posts, err = rh._fetch_single_feed(feed_cfg, limit=10)
        self.assertIsNone(err)
        self.assertEqual(fid, "google_trends_us")
        self.assertEqual(len(posts), 2)
        self.assertNotEqual(posts[0]["post_id"], posts[1]["post_id"])

        p0 = posts[0]
        self.assertIn("500+", p0["content"]["text_content"])
        self.assertIn("[IndyStar] Clark calls teammates ride-or-die", p0["content"]["text_content"])
        self.assertIn("Full story on Indiana Fever training camp.", p0["content"]["text_content"])
        self.assertEqual(p0["content"]["title"], "caitlin clark — Highlights Video")
        self.assertEqual(
            p0["metadata"]["platform_extra"]["external_url"],
            "https://www.indystar.com/story/sports/2026/12/03/clark/123/",
        )
        self.assertTrue(p0["metadata"]["platform_extra"]["allow_external_enrich"])
        self.assertEqual(p0["metadata"]["platform_extra"]["approx_traffic"], "500+")
        self.assertEqual(p0["metadata"]["platform_extra"]["cluster_count"], 2)
        self.assertEqual(len(p0["media"]["images"]), 3)

    def test_news_sources_json_no_duplicates_and_expected_additions(self):
        cfg = load_news_sources_config()
        rss_ids = [f["id"] for f in cfg["rss"]["feeds"]]
        tg_handles = [c["handle"].lower() for c in cfg["telegram"]["channels"]]
        nn_ids = [s["id"] for s in cfg["newsnow"]["sources"]]
        self.assertEqual(len(rss_ids), len(set(rss_ids)))
        self.assertEqual(len(tg_handles), len(set(tg_handles)))
        self.assertEqual(len(nn_ids), len(set(nn_ids)))
        self.assertGreaterEqual(len(rss_ids), 49)
        self.assertGreaterEqual(len(tg_handles), 35)
        self.assertGreaterEqual(len(nn_ids), 25)
        self.assertIn("a-stock-channel", cfg["wallstreetcn"]["channels"])
        self.assertIn("google_trends_us", rss_ids)
        self.assertIn("cnbc_breaking", rss_ids)
        self.assertIn("binance_announcements", tg_handles)
        self.assertIn("cls-depth", nn_ids)


if __name__ == "__main__":
    unittest.main()
