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


if __name__ == "__main__":
    unittest.main()
