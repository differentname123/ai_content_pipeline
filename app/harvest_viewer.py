# -*- coding: utf-8 -*-
"""
多源情报与社媒采集数据浏览台 (`app/harvest_viewer.py`)

职责说明：
- 纯只读（除显式触发 `POST /api/harvest` 外）连接 MongoDB `crawler_data.harvested_social_posts` 与本地 `media_downloads/`；
- 提供数据源质量对比总览、多维度筛选检索（源/子频道/分组/分类/时间窗/有图/含外链全文/去视频/多排序）、
  单帖无损详情审阅（主帖正文 vs 外链全文拆分、本地原图安全静态映射、评论区与图库、历史轮询趋势）及实时配置查看与手拉触发；
- 零额外 Web 框架依赖，基于 Python 标准库 `http.server.ThreadingHTTPServer` 实现，支持命令行自定义 `--host` / `--port`。
"""
import argparse
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import mimetypes
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlparse

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import get_media_save_dir, get_runtime_file_path, read_json, safe_int, setup_logger
from common.mongo_db.mongo_base import gen_db_object
from common.mongo_db.mongo_manager import NEW_HARVESTED_COLLECTION_NAME
from platforms.external_link_extractor import EXTERNAL_TEXT_MARKER
from platforms.harvester_runner import (
    ALL_ACTIVE_SOURCES,
    NEWS_SOURCES,
    PLATFORM_HARVEST_CONFIGS,
    PLATFORM_SWITCHES,
    SOURCE_GROUPS,
    SOURCE_PROFILES,
    build_schedule_plan,
    resolve_target_sources,
    run_harvest_once,
)
from platforms.harvesters.base_harvester import resolve_post_sub_source
from platforms.harvesters.news_source_config import load_news_sources_config

TZ_CN = timezone(timedelta(hours=8))
STATIC_DIR = Path(__file__).resolve().parent / "static" / "harvest_viewer"
# 在 IDE 中直接修改默认监听地址与端口后点击运行即可启动
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765

logger = setup_logger(app_name="harvest_viewer")

# 所有活跃采集源展示元数据（统一控制分组、标签与视觉徽标）
SOURCE_META: Dict[str, Dict[str, str]] = {
    "telegram": {
        "label": "Telegram 快讯",
        "short": "TG",
        "group": "fast_news",
        "group_label": "突发快讯",
        "color": "#0ea5e9",
        "default_category": "breaking",
    },
    "wallstreetcn": {
        "label": "华尔街见闻",
        "short": "见闻",
        "group": "fast_news",
        "group_label": "突发快讯",
        "color": "#2563eb",
        "default_category": "finance",
    },
    "treenews": {
        "label": "TreeNews",
        "short": "Tree",
        "group": "fast_news",
        "group_label": "突发快讯",
        "color": "#10b981",
        "default_category": "crypto",
    },
    "rss": {
        "label": "全球垂直 RSS",
        "short": "RSS",
        "group": "broad_news",
        "group_label": "广谱资讯",
        "color": "#f97316",
        "default_category": "global",
    },
    "newsnow": {
        "label": "NewsNow 热榜",
        "short": "热榜",
        "group": "broad_news",
        "group_label": "广谱资讯",
        "color": "#ec4899",
        "default_category": "social",
    },
    "polymarket": {
        "label": "Polymarket",
        "short": "PM",
        "group": "broad_news",
        "group_label": "广谱资讯",
        "color": "#8b5cf6",
        "default_category": "prediction",
    },
    "x": {
        "label": "X (Twitter)",
        "short": "X",
        "group": "social",
        "group_label": "社媒社区",
        "color": "#0f172a",
        "default_category": "social",
    },
    "reddit": {
        "label": "Reddit",
        "short": "Reddit",
        "group": "social",
        "group_label": "社媒社区",
        "color": "#ef4444",
        "default_category": "social",
    },
    "hackernews": {
        "label": "HackerNews",
        "short": "HN",
        "group": "social",
        "group_label": "社媒社区",
        "color": "#d97706",
        "default_category": "tech",
    },
    "binance": {
        "label": "币安广场",
        "short": "Binance",
        "group": "social",
        "group_label": "社媒社区",
        "color": "#eab308",
        "default_category": "crypto",
    },
    "okx": {
        "label": "OKX Orbit",
        "short": "OKX",
        "group": "social",
        "group_label": "社媒社区",
        "color": "#14b8a6",
        "default_category": "crypto",
    },
}

_SOURCE_ORDER = list(SOURCE_META.keys())


def extract_sub_source(doc: Dict[str, Any]) -> Tuple[str, str, str]:
    """统一提取任意新旧 Schema 帖子的 (sub_source_id, sub_source_name, category)（复用采集层 SSOT）。"""
    return resolve_post_sub_source(doc)


def split_post_body(text: str) -> Dict[str, Any]:
    """将主帖正文与 `【原帖关联外链全文...】` 段落干净拆分，便于界面分层审阅。"""
    raw = str(text or "")
    idx = raw.find(EXTERNAL_TEXT_MARKER)
    if idx < 0:
        return {
            "main_text": raw.strip(),
            "has_external_article": False,
            "external_header": "",
            "external_body": "",
        }

    main_text = raw[:idx].strip()
    ext_chunk = raw[idx:].strip()
    lines = ext_chunk.splitlines()
    ext_header = lines[0].strip() if lines else EXTERNAL_TEXT_MARKER
    ext_body = "\n".join(lines[1:]).strip() if len(lines) > 1 else ""
    return {
        "main_text": main_text,
        "has_external_article": True,
        "external_header": ext_header,
        "external_body": ext_body,
    }


def safe_resolve_under(base_dir: Path, raw_filename: str) -> Optional[Path]:
    """安全校验静态文件或本地下载图片文件名：严防 `..` / 斜杠穿越 / 越界访问。"""
    if not raw_filename:
        return None
    if "\x00" in raw_filename:
        return None
    decoded = unquote(raw_filename)
    if not decoded or "/" in raw_filename or "\\" in raw_filename or "/" in decoded or "\\" in decoded:
        return None
    if decoded in (".", "..") or ".." in Path(decoded).parts:
        return None
    if os.path.isabs(decoded):
        return None

    base_resolved = base_dir.resolve()
    candidate = (base_resolved / decoded).resolve()
    if candidate.parent != base_resolved:
        return None
    if not candidate.is_file():
        return None
    return candidate


def build_media_list(
    images: Any,
    local_mapping: Any,
    media_dir: Path,
) -> List[Dict[str, Any]]:
    """构造图片渲染清单：优先命中本地 `media_downloads/` 文件走 `/media/<filename>`，兼顾远程兜底。"""
    img_urls: List[str] = []
    for u in images or []:
        su = str(u or "").strip()
        if su and su not in img_urls:
            img_urls.append(su)

    lmap = local_mapping if isinstance(local_mapping, dict) else {}
    for k in lmap.keys():
        sk = str(k or "").strip()
        if sk and sk not in img_urls:
            img_urls.append(sk)

    base_resolved = media_dir.resolve()
    out: List[Dict[str, Any]] = []
    for url in img_urls:
        raw_local = str(lmap.get(url) or "").strip()
        local_url: Optional[str] = None
        if raw_local:
            lp = Path(raw_local)
            fname = lp.name
            safe_file = safe_resolve_under(base_resolved, fname)
            if safe_file is not None:
                local_url = f"/media/{fname}"
        out.append({
            "remote_url": url,
            "local_url": local_url,
            "src": local_url or url,
            "is_local": bool(local_url),
        })
    return out


def _serialize_dt(val: Any) -> Optional[str]:
    if isinstance(val, datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.astimezone(TZ_CN).strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(val, str) and val.strip():
        return val.strip()
    return None


def _json_safe(val: Any) -> Any:
    if isinstance(val, datetime):
        return _serialize_dt(val)
    if isinstance(val, dict):
        return {str(k): _json_safe(v) for k, v in val.items() if k != "_id"}
    if isinstance(val, list):
        return [_json_safe(v) for v in val]
    if isinstance(val, (str, int, float, bool)) or val is None:
        return val
    return str(val)


def _format_card_item(doc: Dict[str, Any], media_dir: Path) -> Dict[str, Any]:
    source = str(doc.get("source") or "").strip().lower()
    smeta = SOURCE_META.get(source) or {
        "label": source,
        "short": source,
        "group": "other",
        "group_label": "其他",
        "color": "#64748b",
    }
    sub_id, sub_name, category = extract_sub_source(doc)

    content = doc.get("content") or {}
    author = doc.get("author") or {}
    media = doc.get("media") or {}
    meta = doc.get("metadata") or {}
    pextra = meta.get("platform_extra") or {}
    eng = doc.get("engagement") or {}

    raw_text = str(content.get("text_content") or "")
    split = split_post_body(raw_text)
    title = str(content.get("title") or "").strip()

    snippet_src = split["main_text"] or raw_text
    if title and snippet_src.startswith(title):
        trimmed = snippet_src[len(title):].lstrip(" \n\r:-—")
        if trimmed:
            snippet_src = trimmed
    snippet = re.sub(r"\s+", " ", snippet_src).strip()[:240]

    media_items = build_media_list(media.get("images"), media.get("local_mapping"), media_dir)
    cover_src = media_items[0]["src"] if media_items else None
    local_img_count = sum(1 for m in media_items if m["is_local"])
    has_video = (doc.get("card_type") == "BUZZ_VIDEO") or bool(media.get("video_url"))

    ext_enriched = bool(pextra.get("external_link_enriched")) or split["has_external_article"]
    highlights: Dict[str, Any] = {}
    if pextra.get("rank_in_feed") is not None:
        highlights["rank_in_feed"] = safe_int(pextra.get("rank_in_feed"), 0)
    if pextra.get("score") is not None:
        highlights["score"] = safe_int(pextra.get("score"), 0)
    if pextra.get("heat_info"):
        highlights["heat_info"] = str(pextra.get("heat_info"))
    if pextra.get("volume_24h") is not None:
        highlights["volume_24h"] = round(float(pextra.get("volume_24h") or 0), 2)
    if pextra.get("importance"):
        highlights["importance"] = pextra.get("importance")
    if eng.get("poll_count"):
        highlights["poll_count"] = safe_int(eng.get("poll_count"), 1)

    return {
        "source": source,
        "source_label": smeta["label"],
        "source_short": smeta["short"],
        "source_group": smeta["group"],
        "source_color": smeta["color"],
        "post_id": str(doc.get("post_id") or ""),
        "card_type": str(doc.get("card_type") or "BUZZ_SHORT"),
        "publish_time": safe_int(doc.get("publish_time"), 0),
        "title": title,
        "snippet": snippet,
        "text_len": len(raw_text),
        "main_len": len(split["main_text"]),
        "external_len": len(split["external_body"]),
        "has_external_article": ext_enriched,
        "author_name": str(author.get("author_name") or author.get("username") or source),
        "username": str(author.get("username") or ""),
        "followers_count": safe_int(author.get("followers_count"), 0),
        "sub_source_id": sub_id,
        "sub_source_name": sub_name,
        "category": category,
        "lang": str(meta.get("lang") or ""),
        "url": str(meta.get("url") or ""),
        "cover_src": cover_src,
        "image_count": len(media_items),
        "local_image_count": local_img_count,
        "has_video": has_video,
        "comment_count": max(safe_int(eng.get("comment_count"), 0), len(doc.get("comments") or [])),
        "engagement": {
            "view_count": safe_int(eng.get("view_count"), 0),
            "like_count": safe_int(eng.get("like_count"), 0),
            "comment_count": safe_int(eng.get("comment_count"), 0),
            "share_count": safe_int(eng.get("share_count"), 0),
            "viral_score": round(float(eng.get("viral_score") or 0.0), 2),
        },
        "highlights": highlights,
    }


class HarvestViewerService:
    """面向 MongoDB `harvested_social_posts` 的只读查询、聚合统计与详情映射服务。"""

    def __init__(self, collection: Any = None, media_dir: Optional[Path] = None):
        if collection is None:
            collection = gen_db_object().get_collection(NEW_HARVESTED_COLLECTION_NAME)
        self.collection = collection
        self.media_dir = Path(media_dir) if media_dir is not None else Path(get_media_save_dir())

    def get_overview(self, hours: float = 0.0) -> Dict[str, Any]:
        """聚合全库各采集源、子频道及内容完整度指标（用于侧边栏树状计数与质量对比总览）。"""
        now_ts = int(time.time())
        recent_cutoff = now_ts - 86400
        match_stage: Dict[str, Any] = {}
        if hours and hours > 0:
            match_stage["publish_time"] = {"$gte": int(now_ts - hours * 3600)}

        sub_id_expr = {
            "$ifNull": [
                "$metadata.platform_extra.sub_source_id",
                {
                    "$ifNull": [
                        "$metadata.platform_extra.feed_id",
                        {
                            "$ifNull": [
                                "$metadata.platform_extra.channel_handle",
                                {
                                    "$ifNull": [
                                        "$metadata.platform_extra.subreddit",
                                        {
                                            "$ifNull": [
                                                {
                                                    "$cond": [
                                                        {"$eq": ["$source", "wallstreetcn"]},
                                                        {
                                                            "$ifNull": [
                                                                {"$arrayElemAt": ["$metadata.platform_extra.channels", 0]},
                                                                "global-channel",
                                                            ]
                                                        },
                                                        None,
                                                    ]
                                                },
                                                {
                                                    "$ifNull": [
                                                        "$metadata.platform_extra.treenews_source",
                                                        {
                                                            "$ifNull": [
                                                                {
                                                                    "$cond": [
                                                                        {"$eq": ["$source", "x"]},
                                                                        "$metadata.platform_extra.category",
                                                                        None,
                                                                    ]
                                                                },
                                                                "$source",
                                                            ]
                                                        },
                                                    ]
                                                },
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                    ]
                },
            ]
        }

        sub_name_expr = {
            "$ifNull": [
                "$metadata.platform_extra.sub_source_name",
                {
                    "$ifNull": [
                        "$metadata.platform_extra.feed_name",
                        {
                            "$ifNull": [
                                "$metadata.platform_extra.channel_name",
                                {
                                    "$ifNull": [
                                        "$metadata.platform_extra.subreddit",
                                        {
                                            "$ifNull": [
                                                "$metadata.platform_extra.global_channel_name",
                                                {
                                                    "$ifNull": [
                                                        "$metadata.platform_extra.treenews_source",
                                                        "$sub_id",
                                                    ]
                                                },
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                    ]
                },
            ]
        }

        pipeline: List[Dict[str, Any]] = []
        if match_stage:
            pipeline.append({"$match": match_stage})

        pipeline.extend([
            {
                "$project": {
                    "source": 1,
                    "publish_time": {"$ifNull": ["$publish_time", 0]},
                    "card_type": 1,
                    "sub_id": sub_id_expr,
                    "metadata": 1,
                    "text_len": {"$strLenCP": {"$ifNull": ["$content.text_content", ""]}},
                    "has_img": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$media.images", []]}}, 0]}, 1, 0]},
                    "has_cmt": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$comments", []]}}, 0]}, 1, 0]},
                    "is_video": {
                        "$cond": [
                            {
                                "$or": [
                                    {"$eq": ["$card_type", "BUZZ_VIDEO"]},
                                    {"$gt": [{"$strLenCP": {"$ifNull": ["$media.video_url", ""]}}, 0]},
                                ]
                            },
                            1,
                            0,
                        ]
                    },
                    "is_enriched": {
                        "$cond": [
                            {
                                "$or": [
                                    {"$eq": ["$metadata.platform_extra.external_link_enriched", True]},
                                    {
                                        "$gte": [
                                            {"$indexOfCP": [{"$ifNull": ["$content.text_content", ""]}, EXTERNAL_TEXT_MARKER]},
                                            0,
                                        ]
                                    },
                                ]
                            },
                            1,
                            0,
                        ]
                    },
                    "is_recent_24h": {"$cond": [{"$gte": [{"$ifNull": ["$publish_time", 0]}, recent_cutoff]}, 1, 0]},
                    "category": {"$ifNull": ["$metadata.platform_extra.category", "general"]},
                }
            },
            {
                "$addFields": {
                    "sub_name": sub_name_expr,
                }
            },
            {
                "$group": {
                    "_id": {"source": "$source", "sub_id": "$sub_id"},
                    "sub_name": {"$first": "$sub_name"},
                    "category": {"$first": "$category"},
                    "count": {"$sum": 1},
                    "recent_24h": {"$sum": "$is_recent_24h"},
                    "with_image": {"$sum": "$has_img"},
                    "enriched": {"$sum": "$is_enriched"},
                    "with_comments": {"$sum": "$has_cmt"},
                    "video_count": {"$sum": "$is_video"},
                    "total_text_len": {"$sum": "$text_len"},
                    "latest_publish_time": {"$max": "$publish_time"},
                }
            },
        ])

        rows = list(self.collection.aggregate(pipeline))

        by_source: Dict[str, Dict[str, Any]] = {}
        categories_map: Dict[str, int] = {}

        for row in rows:
            gid = row.get("_id") or {}
            src = str(gid.get("source") or "").strip().lower()
            sub_id = str(gid.get("sub_id") or src).strip()
            sub_name = str(row.get("sub_name") or sub_id).strip()
            cat = str(row.get("category") or (SOURCE_META.get(src) or {}).get("default_category", "general")).strip()
            if not src:
                continue

            cnt = int(row.get("count") or 0)
            rec24 = int(row.get("recent_24h") or 0)
            w_img = int(row.get("with_image") or 0)
            enr = int(row.get("enriched") or 0)
            w_cmt = int(row.get("with_comments") or 0)
            v_cnt = int(row.get("video_count") or 0)
            tlen = int(row.get("total_text_len") or 0)
            latest_pt = int(row.get("latest_publish_time") or 0)

            categories_map[cat] = categories_map.get(cat, 0) + cnt

            bucket = by_source.get(src)
            if bucket is None:
                smeta = SOURCE_META.get(src) or {
                    "label": src,
                    "short": src,
                    "group": "other",
                    "group_label": "其他",
                    "color": "#64748b",
                }
                bucket = {
                    "source": src,
                    "label": smeta["label"],
                    "short": smeta["short"],
                    "group": smeta["group"],
                    "group_label": smeta["group_label"],
                    "color": smeta["color"],
                    "total": 0,
                    "recent_24h": 0,
                    "with_image": 0,
                    "enriched": 0,
                    "with_comments": 0,
                    "video_count": 0,
                    "total_text_len": 0,
                    "latest_publish_time": 0,
                    "sub_sources": [],
                }
                by_source[src] = bucket

            bucket["total"] += cnt
            bucket["recent_24h"] += rec24
            bucket["with_image"] += w_img
            bucket["enriched"] += enr
            bucket["with_comments"] += w_cmt
            bucket["video_count"] += v_cnt
            bucket["total_text_len"] += tlen
            if latest_pt > bucket["latest_publish_time"]:
                bucket["latest_publish_time"] = latest_pt

            bucket["sub_sources"].append({
                "id": sub_id,
                "name": sub_name,
                "category": cat,
                "count": cnt,
                "recent_24h": rec24,
                "with_image": w_img,
                "enriched": enr,
                "latest_publish_time": latest_pt,
            })

        sources_list: List[Dict[str, Any]] = []
        ordered_keys = [k for k in _SOURCE_ORDER if k in by_source] + sorted(
            k for k in by_source if k not in _SOURCE_ORDER
        )
        summary = {
            "total_docs": 0,
            "recent_24h": 0,
            "with_image": 0,
            "enriched": 0,
            "with_comments": 0,
            "active_sources": 0,
        }

        for src in ordered_keys:
            b = by_source[src]
            tot = max(1, b["total"])
            b["avg_text_len"] = round(b.pop("total_text_len") / tot)
            b["image_rate"] = round(b["with_image"] * 100.0 / tot, 1)
            b["enriched_rate"] = round(b["enriched"] * 100.0 / tot, 1)
            b["sub_sources"].sort(key=lambda x: (-x["count"], x["name"]))
            b["sub_source_count"] = len(b["sub_sources"])
            b["sub_sources"] = b["sub_sources"][:50]
            sources_list.append(b)

            summary["total_docs"] += b["total"]
            summary["recent_24h"] += b["recent_24h"]
            summary["with_image"] += b["with_image"]
            summary["enriched"] += b["enriched"]
            summary["with_comments"] += b["with_comments"]
            summary["active_sources"] += 1

        categories_list = [
            {"category": k, "count": v}
            for k, v in sorted(categories_map.items(), key=lambda kv: (-kv[1], kv[0]))
        ]
        return {
            "server_time_ts": now_ts,
            "summary": summary,
            "sources": sources_list,
            "categories": categories_list,
        }

    def query_posts(
        self,
        *,
        source: str = "",
        group: str = "",
        sub_source: str = "",
        category: str = "",
        q: str = "",
        hours: float = 0.0,
        has_image: bool = False,
        enriched_only: bool = False,
        exclude_video: bool = False,
        sort: str = "publish_time",
        page: int = 1,
        page_size: int = 30,
    ) -> Dict[str, Any]:
        """按多维条件分页检索采集原帖，返回精简高信息密度卡片数据。"""
        now_ts = int(time.time())
        and_clauses: List[Dict[str, Any]] = []

        src_clean = str(source or "").strip().lower()
        grp_clean = str(group or "").strip().lower()
        if src_clean:
            and_clauses.append({"source": src_clean})
        elif grp_clean and grp_clean != "all" and grp_clean in SOURCE_GROUPS:
            and_clauses.append({"source": {"$in": list(SOURCE_GROUPS[grp_clean])}})

        sub_clean = str(sub_source or "").strip()
        if sub_clean:
            sub_or: List[Dict[str, Any]] = [
                {"metadata.platform_extra.sub_source_id": sub_clean},
                {"metadata.platform_extra.feed_id": sub_clean},
                {"metadata.platform_extra.channel_handle": sub_clean},
                {"metadata.platform_extra.subreddit": sub_clean},
                {"metadata.platform_extra.global_channel_name": sub_clean},
                {"metadata.platform_extra.treenews_source": sub_clean},
                {"metadata.platform_extra.channels": sub_clean},
                {"metadata.platform_extra.category": sub_clean},
            ]
            if sub_clean == "global-channel":
                sub_or.append({"metadata.platform_extra.global_channel_name": "7x24快讯"})
            and_clauses.append({"$or": sub_or})

        cat_clean = str(category or "").strip()
        if cat_clean:
            cat_defaults = [s for s, m in SOURCE_META.items() if m.get("default_category") == cat_clean]
            cat_or: List[Dict[str, Any]] = [{"metadata.platform_extra.category": cat_clean}]
            if cat_defaults:
                cat_or.append({
                    "$and": [
                        {"source": {"$in": cat_defaults}},
                        {"metadata.platform_extra.category": {"$exists": False}},
                    ]
                })
            and_clauses.append({"$or": cat_or})

        if hours and hours > 0:
            and_clauses.append({"publish_time": {"$gte": int(now_ts - hours * 3600)}})

        if has_image:
            and_clauses.append({"media.images.0": {"$exists": True}})

        if enriched_only:
            marker_regex = re.escape(EXTERNAL_TEXT_MARKER)
            and_clauses.append({
                "$or": [
                    {"metadata.platform_extra.external_link_enriched": True},
                    {"content.text_content": {"$regex": marker_regex}},
                ]
            })

        if exclude_video:
            and_clauses.append({"card_type": {"$ne": "BUZZ_VIDEO"}})
            and_clauses.append({"media.video_url": {"$in": [None, ""]}})

        q_clean = str(q or "").strip()
        if q_clean:
            pat = re.escape(q_clean)
            and_clauses.append({
                "$or": [
                    {"content.title": {"$regex": pat, "$options": "i"}},
                    {"content.text_content": {"$regex": pat, "$options": "i"}},
                    {"author.author_name": {"$regex": pat, "$options": "i"}},
                    {"author.username": {"$regex": pat, "$options": "i"}},
                    {"post_id": {"$regex": pat, "$options": "i"}},
                ]
            })

        mongo_query: Dict[str, Any] = {}
        if len(and_clauses) == 1:
            mongo_query = and_clauses[0]
        elif len(and_clauses) > 1:
            mongo_query = {"$and": and_clauses}

        safe_page_size = min(max(1, safe_int(page_size, 30)), 100)
        safe_page = max(1, safe_int(page, 1))
        total = int(self.collection.count_documents(mongo_query))
        total_pages = max(1, (total + safe_page_size - 1) // safe_page_size)
        if safe_page > total_pages:
            safe_page = total_pages
        skip = (safe_page - 1) * safe_page_size

        projection = {
            "_id": 0,
            "source": 1,
            "post_id": 1,
            "card_type": 1,
            "publish_time": 1,
            "author": 1,
            "content.title": 1,
            "content.text_content": 1,
            "media.images": 1,
            "media.local_mapping": 1,
            "media.video_url": 1,
            "engagement": 1,
            "metadata": 1,
            "comments": {"$slice": 0},
        }
        # 兼容极简 FakeCollection，对不支持 $slice 投影的返回安全回退
        sort_key = str(sort or "publish_time").strip().lower()
        if sort_key == "text_len":
            agg = [
                {"$match": mongo_query},
                {"$addFields": {"_sort_tlen": {"$strLenCP": {"$ifNull": ["$content.text_content", ""]}}}},
                {"$sort": {"_sort_tlen": -1, "publish_time": -1}},
                {"$skip": skip},
                {"$limit": safe_page_size},
            ]
            docs = list(self.collection.aggregate(agg))
        elif sort_key == "rank":
            agg = [
                {"$match": mongo_query},
                {
                    "$addFields": {
                        "_sort_rank": {"$ifNull": ["$metadata.platform_extra.rank_in_feed", 999999]},
                    }
                },
                {"$sort": {"_sort_rank": 1, "publish_time": -1}},
                {"$skip": skip},
                {"$limit": safe_page_size},
            ]
            docs = list(self.collection.aggregate(agg))
        else:
            sort_spec = (
                [("engagement.viral_score", -1), ("publish_time", -1)]
                if sort_key == "viral_score"
                else [("publish_time", -1)]
            )
            docs = list(
                self.collection.find(
                    mongo_query,
                    projection={k: v for k, v in projection.items() if k != "comments"},
                    sort=sort_spec,
                    skip=skip,
                    limit=safe_page_size,
                )
            )

        items = [_format_card_item(d, self.media_dir) for d in docs]
        return {
            "total": total,
            "page": safe_page,
            "page_size": safe_page_size,
            "total_pages": total_pages,
            "sort": sort_key,
            "server_time_ts": now_ts,
            "items": items,
        }

    def get_post_detail(self, source: str, post_id: str) -> Optional[Dict[str, Any]]:
        """获取单帖完整详情：原文与外链正文分层、全部本地原图、评论及历史快照。"""
        doc = self.collection.find_one({"source": source, "post_id": post_id}, {"_id": 0})
        if not doc:
            return None

        src = str(doc.get("source") or "").strip().lower()
        smeta = SOURCE_META.get(src) or {
            "label": src,
            "short": src,
            "group": "other",
            "group_label": "其他",
            "color": "#64748b",
        }
        sub_id, sub_name, category = extract_sub_source(doc)
        content = doc.get("content") or {}
        media = doc.get("media") or {}
        meta = doc.get("metadata") or {}
        pextra = meta.get("platform_extra") or {}
        eng = doc.get("engagement") or {}
        author = doc.get("author") or {}

        raw_text = str(content.get("text_content") or "")
        split = split_post_body(raw_text)
        combined_imgs = list(media.get("images") or [])
        for iu in media.get("inline_images") or []:
            if iu not in combined_imgs:
                combined_imgs.append(iu)
        media_items = build_media_list(combined_imgs, media.get("local_mapping"), self.media_dir)

        comments_out: List[Dict[str, Any]] = []
        for c in doc.get("comments") or []:
            if not isinstance(c, dict):
                continue
            c_media = build_media_list(c.get("images"), c.get("local_mapping"), self.media_dir)
            comments_out.append({
                "reply_id": str(c.get("reply_id") or ""),
                "author_name": str(c.get("author_name") or c.get("author_uid") or c.get("username") or "匿名用户"),
                "username": str(c.get("author_uid") or c.get("username") or ""),
                "text": str(c.get("content") or c.get("text") or c.get("text_content") or ""),
                "likes": safe_int(c.get("likes") or c.get("like_count"), 0),
                "replies": safe_int(c.get("replies"), 0),
                "views": safe_int(c.get("views"), 0),
                "publish_time": safe_int(c.get("create_time") or c.get("publish_time"), 0),
                "images": c_media,
            })

        return {
            "source": src,
            "source_label": smeta["label"],
            "source_short": smeta["short"],
            "source_group": smeta["group"],
            "source_color": smeta["color"],
            "post_id": str(doc.get("post_id") or ""),
            "card_type": str(doc.get("card_type") or "BUZZ_SHORT"),
            "publish_time": safe_int(doc.get("publish_time"), 0),
            "first_seen_at": _serialize_dt(doc.get("first_seen_at")),
            "db_update_time": _serialize_dt(doc.get("db_update_time")),
            "sub_source_id": sub_id,
            "sub_source_name": sub_name,
            "category": category,
            "title": str(content.get("title") or "").strip(),
            "raw_text": raw_text,
            "main_text": split["main_text"],
            "has_external_article": bool(pextra.get("external_link_enriched")) or split["has_external_article"],
            "external_header": split["external_header"],
            "external_body": split["external_body"],
            "hashtags": list(content.get("hashtags") or []),
            "mentioned_coins": list(content.get("mentioned_coins") or []),
            "author": _json_safe(author),
            "images": media_items,
            "video_url": media.get("video_url"),
            "video_duration": safe_int(media.get("video_duration"), 0),
            "has_video": (doc.get("card_type") == "BUZZ_VIDEO") or bool(media.get("video_url")),
            "engagement": _json_safe(eng),
            "engagement_history": _json_safe(doc.get("engagement_history") or []),
            "comments": comments_out,
            "url": str(meta.get("url") or ""),
            "lang": str(meta.get("lang") or ""),
            "metadata": _json_safe(meta),
            "platform_extra": _json_safe(pextra),
            "raw_doc": _json_safe(doc),
        }

    def get_sources_config(self) -> Dict[str, Any]:
        """返回全量 11 个活跃源的统一配置、分源调度周期、限流风控档案及子频道明细。"""
        raw_cfg = load_news_sources_config()
        news_adapters: Dict[str, Any] = {}
        all_adapters: List[Dict[str, Any]] = []
        full_plan = build_schedule_plan(sources=list(ALL_ACTIVE_SOURCES))
        try:
            runtime_status = read_json(get_runtime_file_path("harvester_schedule_status.json")) or {}
        except Exception:
            runtime_status = {}
        runtime_map = runtime_status.get("sources") if isinstance(runtime_status, dict) else {}

        for src in ALL_ACTIVE_SOURCES:
            prof = SOURCE_PROFILES.get(src) or {}
            plan_item = full_plan.get(src) or {}
            if src in NEWS_SOURCES:
                scfg = dict(raw_cfg.get(src) or {})
                items_key = "feeds" if "feeds" in scfg else ("channels" if "channels" in scfg else ("sources" if "sources" in scfg else None))
                entries = list(scfg.get(items_key) or []) if items_key else []
                enabled_cnt = sum(
                    1
                    for x in entries
                    if (isinstance(x, dict) and x.get("enabled", True)) or (isinstance(x, str) and x.strip())
                )
                is_enabled = bool(PLATFORM_SWITCHES.get(src, scfg.get("enabled", True)))
                news_adapters[src] = {
                    "enabled": is_enabled,
                    "meta": SOURCE_META.get(src, {}),
                    "items_key": items_key,
                    "total_entries": len(entries),
                    "enabled_entries": enabled_cnt,
                    "entries": entries,
                    "raw": scfg,
                }
            else:
                scfg = dict(PLATFORM_HARVEST_CONFIGS.get(src) or {})
                is_enabled = bool(PLATFORM_SWITCHES.get(src, True))
                items_key = "kol_handles" if "kol_handles" in scfg else ("subreddits" if "subreddits" in scfg else None)
                raw_items = list(scfg.get(items_key) or []) if items_key else []
                entries = [{"id": x, "name": x, "enabled": True} for x in raw_items]
                enabled_cnt = len(entries)

            rt = (runtime_map or {}).get(src) or {}
            all_adapters.append({
                "source": src,
                "label": (SOURCE_META.get(src) or {}).get("label") or prof.get("label") or src,
                "group": prof.get("group", "social"),
                "enabled": is_enabled,
                "interval_seconds": plan_item.get("interval_seconds", prof.get("default_interval", 3600)),
                "min_interval": prof.get("min_interval", 60),
                "rate_limit_risk": prof.get("rate_limit_risk", "中"),
                "auth_mode": prof.get("auth_mode", "免登录模式"),
                "note": prof.get("note", ""),
                "total_entries": len(entries),
                "enabled_entries": enabled_cnt,
                "runtime": rt,
            })

        return {
            "source_groups": {k: list(v) for k, v in SOURCE_GROUPS.items()},
            "platform_switches": dict(PLATFORM_SWITCHES),
            "all_sources": all_adapters,
            "runtime_schedule": runtime_status,
            "news_sources": news_adapters,
        }


class HarvestJobManager:
    """单并发后台手拉触发器，支持在浏览台一键触发新一轮采集并轮询结果。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._running = False
        self._target = ""
        self._started_at: Optional[str] = None
        self._finished_at: Optional[str] = None
        self._last_report: Optional[Dict[str, Any]] = None
        self._last_error: Optional[str] = None

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "running": self._running,
                "target": self._target,
                "started_at": self._started_at,
                "finished_at": self._finished_at,
                "last_error": self._last_error,
                "last_report": _json_safe(self._last_report) if self._last_report else None,
            }

    def start(self, *, group: Optional[str] = None, sources: Optional[List[str]] = None) -> Tuple[bool, str]:
        with self._lock:
            if self._running:
                return False, f"已有采集任务正在执行 ({self._target})，请等待完成后再触发。"
            if sources:
                resolved = resolve_target_sources(sources=sources)
                target_label = "sources:" + ",".join(resolved)
            else:
                grp = group or "news"
                resolved = resolve_target_sources(group=grp)
                target_label = f"group:{grp}"
            if not resolved:
                return False, "没有解析到任何可用/已启用的数据源。"

            self._running = True
            self._target = target_label
            self._started_at = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S")
            self._finished_at = None
            self._last_error = None

        def _worker() -> None:
            try:
                rep = run_harvest_once(
                    sources=sources if sources else None,
                    group=None if sources else (group or "news"),
                    global_config={"snapshot_filename": None},
                    print_report=False,
                )
                with self._lock:
                    self._last_report = rep
            except Exception as e:
                logger.error(f"❌ [浏览台触发采集失败] {e}", exc_info=True)
                with self._lock:
                    self._last_error = str(e)
            finally:
                with self._lock:
                    self._running = False
                    self._finished_at = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M:%S")

        threading.Thread(target=_worker, name="harvest-viewer-job", daemon=True).start()
        return True, f"已启动后台采集 ({target_label})，共 {len(resolved)} 个源。"


def _parse_bool_arg(qs: Dict[str, List[str]], key: str) -> bool:
    val = (qs.get(key) or [""])[0].strip().lower()
    return val in ("1", "true", "yes", "on")


def _parse_float_arg(qs: Dict[str, List[str]], key: str, default: float = 0.0) -> float:
    raw = (qs.get(key) or [""])[0].strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def create_http_server(
    host: str = "127.0.0.1",
    port: int = 8765,
    *,
    service: Optional[HarvestViewerService] = None,
    job_manager: Optional[HarvestJobManager] = None,
    static_dir: Optional[Path] = None,
) -> ThreadingHTTPServer:
    """构建线程安全的本地 HTTP 服务实例（支持注入 FakeService 与 `port=0` 供单元测试复用）。"""
    svc = service or HarvestViewerService()
    jobs = job_manager or HarvestJobManager()
    sdir = Path(static_dir) if static_dir is not None else STATIC_DIR

    class HarvestViewerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            logger.debug("HTTP %s - %s", self.address_string(), format % args)

        def _send_bytes(
            self,
            status: int,
            body: bytes,
            content_type: str,
            extra_headers: Optional[Dict[str, str]] = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, status: int, payload: Any) -> None:
            raw = json.dumps(_json_safe(payload), ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, raw, "application/json; charset=utf-8")

        def _serve_file(self, base_dir: Path, filename: str, cache_seconds: int = 0) -> None:
            target = safe_resolve_under(base_dir, filename)
            if target is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "File not found or forbidden path"})
                return
            ctype, _ = mimetypes.guess_type(str(target))
            if not ctype:
                ext = target.suffix.lower()
                ctype = {
                    ".js": "application/javascript; charset=utf-8",
                    ".css": "text/css; charset=utf-8",
                    ".html": "text/html; charset=utf-8",
                    ".webp": "image/webp",
                }.get(ext, "application/octet-stream")
            elif ctype.startswith("text/") or ctype == "application/javascript":
                ctype = f"{ctype}; charset=utf-8"

            headers = {"Cache-Control": f"public, max-age={cache_seconds}"} if cache_seconds > 0 else None
            self._send_bytes(HTTPStatus.OK, target.read_bytes(), ctype, extra_headers=headers)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            try:
                if path in ("/", "/index.html"):
                    self._serve_file(sdir, "index.html")
                    return

                if path.startswith("/static/"):
                    fname = path[len("/static/"):]
                    self._serve_file(sdir, fname)
                    return

                if path.startswith("/media/"):
                    fname = path[len("/media/"):]
                    self._serve_file(svc.media_dir, fname, cache_seconds=86400)
                    return

                if path == "/api/overview":
                    hours = _parse_float_arg(qs, "hours", 0.0)
                    self._send_json(HTTPStatus.OK, svc.get_overview(hours=hours))
                    return

                if path == "/api/posts":
                    res = svc.query_posts(
                        source=(qs.get("source") or [""])[0],
                        group=(qs.get("group") or [""])[0],
                        sub_source=(qs.get("sub_source") or [""])[0],
                        category=(qs.get("category") or [""])[0],
                        q=(qs.get("q") or [""])[0],
                        hours=_parse_float_arg(qs, "hours", 0.0),
                        has_image=_parse_bool_arg(qs, "has_image"),
                        enriched_only=_parse_bool_arg(qs, "enriched_only"),
                        exclude_video=_parse_bool_arg(qs, "exclude_video"),
                        sort=(qs.get("sort") or ["publish_time"])[0],
                        page=safe_int((qs.get("page") or ["1"])[0], 1),
                        page_size=safe_int((qs.get("page_size") or ["30"])[0], 30),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return

                if path.startswith("/api/posts/"):
                    rest = path[len("/api/posts/"):]
                    parts = rest.split("/", 1)
                    if len(parts) != 2 or not parts[0] or not parts[1]:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected /api/posts/<source>/<post_id>"})
                        return
                    src_arg = unquote(parts[0]).strip().lower()
                    pid_arg = unquote(parts[1]).strip()
                    detail = svc.get_post_detail(src_arg, pid_arg)
                    if detail is None:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Post not found"})
                        return
                    self._send_json(HTTPStatus.OK, detail)
                    return

                if path == "/api/sources-config":
                    self._send_json(HTTPStatus.OK, svc.get_sources_config())
                    return

                if path == "/api/harvest/status":
                    self._send_json(HTTPStatus.OK, jobs.get_status())
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
            except Exception as e:
                logger.error(f"❌ [HTTP GET 异常] path={path}: {e}", exc_info=True)
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(e)})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path != "/api/harvest":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {parsed.path}"})
                return

            try:
                clen = safe_int(self.headers.get("Content-Length"), 0)
                body_bytes = self.rfile.read(clen) if clen > 0 else b"{}"
                payload = json.loads(body_bytes.decode("utf-8") or "{}")
                if not isinstance(payload, dict):
                    payload = {}
                grp = payload.get("group")
                raw_sources = payload.get("sources")
                src_list = (
                    [str(s).strip().lower() for s in raw_sources if str(s).strip()]
                    if isinstance(raw_sources, list)
                    else None
                )
                ok, msg = jobs.start(group=grp, sources=src_list)
                status_code = HTTPStatus.ACCEPTED if ok else HTTPStatus.CONFLICT
                self._send_json(status_code, {"ok": ok, "message": msg, "status": jobs.get_status()})
            except Exception as e:
                logger.error(f"❌ [HTTP POST /api/harvest 异常] {e}", exc_info=True)
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "message": str(e)})

    return ThreadingHTTPServer((host, port), HarvestViewerHandler)


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="多源情报与社媒采集数据浏览台")
    parser.add_argument("--host", type=str, default=DEFAULT_HOST, help=f"监听地址，默认 {DEFAULT_HOST}")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"监听端口，默认 {DEFAULT_PORT}")
    args = parser.parse_args(argv)

    server = create_http_server(host=args.host, port=args.port)
    url = f"http://{args.host}:{args.port}"
    print("=" * 72)
    print("多源情报与社媒采集数据浏览台已启动 (MongoDB: harvested_social_posts)")
    print(f"访问地址: {url}")
    print("按 Ctrl+C 停止服务")
    print("=" * 72, flush=True)
    logger.info(f"🌐 [多源数据浏览台已启动] {url}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
