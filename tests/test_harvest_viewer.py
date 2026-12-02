# -*- coding: utf-8 -*-
"""Deterministic offline tests for app.harvest_viewer service, HTTP APIs, and security guards."""
import json
from pathlib import Path
import re
import sys
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.harvest_viewer import (
    HarvestViewerService,
    build_media_list,
    create_http_server,
    extract_sub_source,
    safe_resolve_under,
    split_post_body,
)
from platforms.external_link_extractor import EXTERNAL_TEXT_MARKER


def _get_path(doc, dotted):
    cur = doc
    for part in dotted.split("."):
        if isinstance(cur, list):
            if not part.isdigit():
                return None
            idx = int(part)
            if idx < 0 or idx >= len(cur):
                return None
            cur = cur[idx]
        elif isinstance(cur, dict):
            if part not in cur:
                return None
            cur = cur[part]
        else:
            return None
    return cur


def _match_query(doc, q):
    if not q:
        return True
    for key, val in q.items():
        if key == "$and":
            if not all(_match_query(doc, sub) for sub in val):
                return False
            continue
        if key == "$or":
            if not any(_match_query(doc, sub) for sub in val):
                return False
            continue
        cur = _get_path(doc, key)
        if isinstance(val, dict):
            if "$exists" in val:
                exists = cur is not None
                if bool(val["$exists"]) != exists:
                    return False
            if "$in" in val:
                if cur not in val["$in"]:
                    return False
            if "$ne" in val:
                if cur == val["$ne"]:
                    return False
            if "$gte" in val:
                if cur is None or cur < val["$gte"]:
                    return False
            if "$regex" in val:
                flags = re.I if "i" in str(val.get("$options") or "") else 0
                if cur is None or not re.search(val["$regex"], str(cur), flags):
                    return False
        else:
            if isinstance(cur, list):
                if val not in cur:
                    return False
            elif cur != val:
                return False
    return True


def _eval_expr(doc, expr):
    if isinstance(expr, str):
        if expr.startswith("$"):
            return _get_path(doc, expr[1:])
        return expr
    if not isinstance(expr, dict):
        return expr
    if "$ifNull" in expr:
        a, b = expr["$ifNull"]
        va = _eval_expr(doc, a)
        return va if va is not None else _eval_expr(doc, b)
    if "$cond" in expr:
        cond, t_expr, f_expr = expr["$cond"]
        return _eval_expr(doc, t_expr if _eval_expr(doc, cond) else f_expr)
    if "$eq" in expr:
        a, b = expr["$eq"]
        return _eval_expr(doc, a) == _eval_expr(doc, b)
    if "$gt" in expr:
        a, b = expr["$gt"]
        va, vb = _eval_expr(doc, a), _eval_expr(doc, b)
        return (va or 0) > (vb or 0)
    if "$gte" in expr:
        a, b = expr["$gte"]
        va, vb = _eval_expr(doc, a), _eval_expr(doc, b)
        return (va or 0) >= (vb or 0)
    if "$or" in expr:
        return any(_eval_expr(doc, x) for x in expr["$or"])
    if "$size" in expr:
        v = _eval_expr(doc, expr["$size"])
        return len(v) if isinstance(v, list) else 0
    if "$strLenCP" in expr:
        v = _eval_expr(doc, expr["$strLenCP"])
        return len(str(v or ""))
    if "$indexOfCP" in expr:
        s_expr, sub_expr = expr["$indexOfCP"]
        s = str(_eval_expr(doc, s_expr) or "")
        sub = str(_eval_expr(doc, sub_expr) or "")
        return s.find(sub)
    if "$arrayElemAt" in expr:
        arr_expr, idx = expr["$arrayElemAt"]
        arr = _eval_expr(doc, arr_expr)
        if isinstance(arr, list) and 0 <= idx < len(arr):
            return arr[idx]
        return None
    return expr


class _FakeCollection:
    """Minimal in-memory PyMongo Collection double supporting find/find_one/count_documents/aggregate."""

    def __init__(self, docs):
        self.docs = [dict(d) for d in docs]

    def count_documents(self, query):
        return sum(1 for d in self.docs if _match_query(d, query))

    def find_one(self, query, projection=None):
        for d in self.docs:
            if _match_query(d, query):
                return dict(d)
        return None

    def find(self, query, projection=None, sort=None, skip=0, limit=0):
        rows = [dict(d) for d in self.docs if _match_query(d, query)]
        if sort:
            for field, direction in reversed(sort):
                rows.sort(key=lambda r: (_get_path(r, field) is None, _get_path(r, field) or 0), reverse=(direction < 0))
        if skip:
            rows = rows[skip:]
        if limit:
            rows = rows[:limit]
        return rows

    def aggregate(self, pipeline):
        rows = [dict(d) for d in self.docs]
        for stage in pipeline:
            if "$match" in stage:
                rows = [r for r in rows if _match_query(r, stage["$match"])]
            elif "$project" in stage:
                proj = stage["$project"]
                new_rows = []
                for r in rows:
                    nr = {}
                    for k, spec in proj.items():
                        nr[k] = r.get(k) if spec == 1 else _eval_expr(r, spec)
                    new_rows.append(nr)
                rows = new_rows
            elif "$addFields" in stage:
                for r in rows:
                    for k, spec in stage["$addFields"].items():
                        r[k] = _eval_expr(r, spec)
            elif "$group" in stage:
                spec = stage["$group"]
                groups = {}
                for r in rows:
                    gid = {gk: _eval_expr(r, gv) for gk, gv in spec["_id"].items()}
                    gkey = tuple(sorted(gid.items()))
                    if gkey not in groups:
                        groups[gkey] = {"_id": gid}
                        for fk, fexpr in spec.items():
                            if fk == "_id":
                                continue
                            if "$first" in fexpr:
                                groups[gkey][fk] = _eval_expr(r, fexpr["$first"])
                            elif "$sum" in fexpr:
                                groups[gkey][fk] = 0
                            elif "$max" in fexpr:
                                groups[gkey][fk] = _eval_expr(r, fexpr["$max"])
                    grp = groups[gkey]
                    for fk, fexpr in spec.items():
                        if fk == "_id":
                            continue
                        if "$sum" in fexpr:
                            val = 1 if fexpr["$sum"] == 1 else (_eval_expr(r, fexpr["$sum"]) or 0)
                            grp[fk] += val
                        elif "$max" in fexpr:
                            v = _eval_expr(r, fexpr["$max"]) or 0
                            if v > (grp[fk] or 0):
                                grp[fk] = v
                rows = list(groups.values())
            elif "$sort" in stage:
                for field, direction in reversed(list(stage["$sort"].items())):
                    rows.sort(key=lambda r: (r.get(field) is None, r.get(field) or 0), reverse=(direction < 0))
            elif "$skip" in stage:
                rows = rows[stage["$skip"]:]
            elif "$limit" in stage:
                rows = rows[:stage["$limit"]]
        return rows


class TestHarvestViewer(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.media_dir = Path(self.tmpdir.name) / "media_downloads"
        self.media_dir.mkdir(parents=True, exist_ok=True)
        self.img_file = self.media_dir / "sample_pic.jpg"
        self.img_file.write_bytes(b"\xff\xd8\xff\xe0TESTJPG")
        self.outside_file = Path(self.tmpdir.name) / "secret.txt"
        self.outside_file.write_text("TOP_SECRET", encoding="utf-8")

        now_ts = int(time.time())
        self.sample_docs = [
            {
                "source": "telegram",
                "post_id": "tg_bwenews_1",
                "card_type": "BUZZ_SHORT",
                "publish_time": now_ts - 120,
                "author": {"username": "BWEnews", "author_name": "BWE News", "followers_count": 73000},
                "content": {
                    "title": "Fed signals policy shift",
                    "text_content": f"Short TG alert.\n\n{EXTERNAL_TEXT_MARKER} | 来源: reuters.com】\nExtended full article body.",
                    "hashtags": ["macro"],
                    "mentioned_coins": ["BTC"],
                },
                "media": {
                    "images": ["https://cdn.example.com/sample_pic.jpg"],
                    "local_mapping": {"https://cdn.example.com/sample_pic.jpg": str(self.img_file)},
                    "video_url": None,
                },
                "engagement": {"view_count": 5000, "like_count": 10, "comment_count": 0, "viral_score": 88.5, "poll_count": 2},
                "engagement_history": [{"time_str": "2026-12-02 20:00:00 UTC", "view_count": 3000, "like_count": 5, "comment_count": 0, "viral_score": 70.0}],
                "comments": [{"reply_id": "c1", "author_uid": "alice_u", "author_name": "Alice", "content": "Huge news!", "likes": 12, "replies": 2, "views": 300, "create_time": now_ts - 60}],
                "metadata": {
                    "url": "https://t.me/BWEnews/1",
                    "lang": "en",
                    "platform_extra": {
                        "channel_handle": "BWEnews",
                        "channel_name": "BWE News",
                        "category": "finance",
                        "external_link_enriched": True,
                    },
                },
            },
            {
                "source": "newsnow",
                "post_id": "nn_baidu_1",
                "card_type": "BUZZ_SHORT",
                "publish_time": now_ts - 600,
                "author": {"username": "baidu", "author_name": "百度热搜"},
                "content": {"title": "微博热搜第一", "text_content": "【百度热搜 #1】微博热搜第一"},
                "media": {"images": [], "local_mapping": {}, "video_url": None},
                "engagement": {"view_count": 0, "like_count": 0, "comment_count": 0, "viral_score": 10.0},
                "comments": [],
                "metadata": {
                    "url": "https://www.baidu.com/s?wd=1",
                    "lang": "zh",
                    "platform_extra": {
                        "sub_source_id": "baidu",
                        "sub_source_name": "百度热搜",
                        "category": "social",
                        "rank_in_feed": 1,
                        "heat_info": "480万",
                    },
                },
            },
            {
                "source": "x",
                "post_id": "x_vid_1",
                "card_type": "BUZZ_VIDEO",
                "publish_time": now_ts - 3600,
                "author": {"username": "watcherguru", "author_name": "Watcher.Guru"},
                "content": {"title": "Video clip post", "text_content": "Video post body"},
                "media": {"images": [], "local_mapping": {}, "video_url": "https://video.example.com/1.mp4"},
                "engagement": {"view_count": 9000, "like_count": 200, "comment_count": 5, "viral_score": 75.0},
                "comments": [],
                "metadata": {
                    "url": "https://x.com/watcherguru/status/1",
                    "lang": "en",
                    "platform_extra": {"category": "x_kol"},
                },
            },
        ]
        self.collection = _FakeCollection(self.sample_docs)
        self.service = HarvestViewerService(collection=self.collection, media_dir=self.media_dir)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_helpers_sub_source_body_split_and_media_safety(self):
        self.assertEqual(extract_sub_source(self.sample_docs[0]), ("BWEnews", "BWE News", "finance"))
        self.assertEqual(extract_sub_source(self.sample_docs[1]), ("baidu", "百度热搜", "social"))
        self.assertEqual(extract_sub_source(self.sample_docs[2]), ("x_kol", "x_kol", "x_kol"))

        split = split_post_body(self.sample_docs[0]["content"]["text_content"])
        self.assertTrue(split["has_external_article"])
        self.assertEqual(split["main_text"], "Short TG alert.")
        self.assertEqual(split["external_body"], "Extended full article body.")

        media_list = build_media_list(
            ["https://cdn.example.com/sample_pic.jpg", "https://cdn.example.com/missing.jpg"],
            {
                "https://cdn.example.com/sample_pic.jpg": str(self.img_file),
                "https://cdn.example.com/missing.jpg": str(self.outside_file),
            },
            self.media_dir,
        )
        self.assertEqual(media_list[0]["local_url"], "/media/sample_pic.jpg")
        self.assertTrue(media_list[0]["is_local"])
        self.assertIsNone(media_list[1]["local_url"])
        self.assertFalse(media_list[1]["is_local"])

        self.assertIsNotNone(safe_resolve_under(self.media_dir, "sample_pic.jpg"))
        self.assertIsNone(safe_resolve_under(self.media_dir, "../secret.txt"))
        self.assertIsNone(safe_resolve_under(self.media_dir, "%2e%2e/secret.txt"))
        self.assertIsNone(safe_resolve_under(self.media_dir, "..\\secret.txt"))

    def test_service_overview_filtering_and_detail(self):
        ov = self.service.get_overview()
        self.assertEqual(ov["summary"]["total_docs"], 3)
        self.assertEqual(ov["summary"]["active_sources"], 3)
        self.assertEqual(ov["summary"]["enriched"], 1)

        # Group filter
        fast = self.service.query_posts(group="fast_news")
        self.assertEqual(fast["total"], 1)
        self.assertEqual(fast["items"][0]["post_id"], "tg_bwenews_1")

        # Keyword search + exclude_video + has_image + enriched_only
        non_vid = self.service.query_posts(exclude_video=True)
        self.assertEqual(non_vid["total"], 2)
        img_only = self.service.query_posts(has_image=True, enriched_only=True)
        self.assertEqual(img_only["total"], 1)
        rank_sorted = self.service.query_posts(sort="rank")
        self.assertEqual(rank_sorted["items"][0]["post_id"], "nn_baidu_1")
        len_sorted = self.service.query_posts(sort="text_len")
        self.assertEqual(len_sorted["items"][0]["post_id"], "tg_bwenews_1")

        detail = self.service.get_post_detail("telegram", "tg_bwenews_1")
        self.assertIsNotNone(detail)
        self.assertTrue(detail["has_external_article"])
        self.assertEqual(detail["images"][0]["src"], "/media/sample_pic.jpg")
        self.assertEqual(len(detail["comments"]), 1)
        self.assertEqual(detail["comments"][0]["text"], "Huge news!")
        self.assertGreater(detail["comments"][0]["publish_time"], 0)
        self.assertIn("raw_doc", detail)

    def test_http_server_endpoints_and_path_traversal_protection(self):
        server = create_http_server(host="127.0.0.1", port=0, service=self.service)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"

        try:
            with urlopen(f"{base}/") as r:
                self.assertEqual(r.status, 200)
                html = r.read().decode("utf-8")
                self.assertIn("多源情报浏览台", html)

            with urlopen(f"{base}/api/overview") as r:
                ov = json.loads(r.read().decode("utf-8"))
                self.assertEqual(ov["summary"]["total_docs"], 3)

            with urlopen(f"{base}/api/posts?source=telegram&page_size=10") as r:
                posts = json.loads(r.read().decode("utf-8"))
                self.assertEqual(posts["total"], 1)
                self.assertEqual(posts["items"][0]["post_id"], "tg_bwenews_1")

            with urlopen(f"{base}/api/posts/telegram/tg_bwenews_1") as r:
                detail = json.loads(r.read().decode("utf-8"))
                self.assertEqual(detail["main_text"], "Short TG alert.")

            with urlopen(f"{base}/api/sources-config") as r:
                cfg = json.loads(r.read().decode("utf-8"))
                self.assertEqual(len(cfg["all_sources"]), 11)
                by_src = {x["source"]: x for x in cfg["all_sources"]}
                self.assertEqual(by_src["x"]["rate_limit_risk"], "极高")
                self.assertGreaterEqual(by_src["x"]["interval_seconds"], by_src["x"]["min_interval"])

            with urlopen(f"{base}/media/sample_pic.jpg") as r:
                self.assertEqual(r.status, 200)
                self.assertTrue(r.read().startswith(b"\xff\xd8"))

            for bad_url in (
                f"{base}/media/../secret.txt",
                f"{base}/media/%2e%2e/secret.txt",
                f"{base}/static/../harvest_viewer.py",
            ):
                with self.assertRaises(HTTPError) as ctx:
                    urlopen(bad_url)
                self.assertEqual(ctx.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
