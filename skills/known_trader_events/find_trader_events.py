# -*- coding: utf-8 -*-
"""
1 号技能 (`known_trader_events`) 模块 1：找对料（极简起步版）

唯一目标：
从 `social_media_posts` 的币安/OKX 原始带图帖中，稳稳筛出中文币圈知名交易员
或自带硬身份/硬体量标签的实盘/带单大事件，原样交付「原帖 + 原图」（没好料出 0 条）。

工程约束：
- 严格只读 `social_media_posts`，不实例化 UniversalPostManager，绝不写回原库。
- 统一经 `app.ai_api.model_api.generate_content(..., model=None, preset_model_group=...)` 调用模型。
- 全程留存输入、原始模型输出、解析结果、耗时与错误到 `runs/<run_id>/`。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

_SKILL_DIR = Path(__file__).resolve().parent
_PROJECT_ROOT = _SKILL_DIR.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from app.ai_api.model_api import generate_content
from common.common_utils import download_web_media, setup_logger
from common.mongo_db.mongo_base import gen_db_object

setup_logger()

CST = timezone(timedelta(hours=8))
PROMPTS_DIR = _SKILL_DIR / "prompts"
RUNS_DIR = _SKILL_DIR / "runs"

IMG_TAG_RE = re.compile(r"\[插图:\s*https?://[^\]]+\]")
CN_RE = re.compile(r"[\u4e00-\u9fff]")


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _load_prompt(filename: str) -> Tuple[str, str]:
    path = PROMPTS_DIR / filename
    text = path.read_text(encoding="utf-8")
    return text, _sha256_text(text)


def _clean_post_text(title: Optional[str], text_content: Optional[str]) -> str:
    """合并标题与正文，并剥离采集器注入的 `[插图: https://...]` 占位文本。"""
    parts = []
    if title and str(title).strip():
        parts.append(str(title).strip())
    if text_content and str(text_content).strip():
        parts.append(str(text_content).strip())
    raw = "\n".join(parts)
    # 【保留过滤原因说明】采集器将图片链接以 `[插图: https://...]` 拼入正文，其中包含汉字“插图”，
    # 若不先剥离会导致纯英文帖误判为含中文，且占用模型文本窗口。
    cleaned = IMG_TAG_RE.sub("", raw)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned


def _extract_json_object(raw_text: str) -> Dict[str, Any]:
    """兼容 Markdown 代码围栏与前后杂文，提取最外层 JSON 对象。"""
    text = (raw_text or "").strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*```$", "", text)
        text = text.strip()
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass

    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        obj = json.loads(text[start : end + 1])
        if isinstance(obj, dict):
            return obj
    raise ValueError(f"无法从模型输出解析 JSON 对象: {text[:200]!r}")


def _call_llm_json(
    prompt: str,
    file_paths: Optional[List[str]] = None,
    preset_model_group: str = "medium",
    max_json_retries: int = 1,
) -> Dict[str, Any]:
    """统一走 model_api 调用模型并解析 JSON；任何异常显式返回在结构中，不静默吞错。"""
    attempts = []
    last_error = None
    for retry_idx in range(max_json_retries + 1):
        effective_prompt = prompt
        if retry_idx > 0:
            effective_prompt = (
                prompt
                + "\n\n【格式纠正】上一次返回未能解析为合法 JSON，请严格只输出单个合法 JSON 对象，不要输出任何额外解释或非 JSON 文本。"
            )
        res = generate_content(
            prompt=effective_prompt,
            model=None,
            file_paths=file_paths,
            max_retries_per_model=2,
            timeout=180,
            preset_model_group=preset_model_group,
        )
        metrics = res.get("metrics") or {}
        attempt_info = {
            "json_try": retry_idx + 1,
            "status": res.get("status"),
            "model_used": metrics.get("model_used"),
            "total_time_seconds": metrics.get("total_time_seconds"),
            "attempts": metrics.get("attempts"),
            "trace_id": res.get("trace_id"),
            "error_history": res.get("error_history") or [],
            "raw_reply": res.get("content") or "",
        }
        if res.get("status") != "✅ 成功":
            last_error = f"模型调用失败: {res.get('status')} | {res.get('error_history')}"
            attempt_info["parse_error"] = last_error
            attempts.append(attempt_info)
            continue

        try:
            parsed = _extract_json_object(res.get("content") or "")
            attempt_info["parse_ok"] = True
            attempts.append(attempt_info)
            return {
                "ok": True,
                "parsed": parsed,
                "model_used": metrics.get("model_used"),
                "elapsed_seconds": metrics.get("total_time_seconds"),
                "raw_reply": res.get("content") or "",
                "attempts": attempts,
                "error": None,
            }
        except Exception as exc:
            last_error = f"JSON 解析失败: {exc}"
            attempt_info["parse_ok"] = False
            attempt_info["parse_error"] = last_error
            attempts.append(attempt_info)

    return {
        "ok": False,
        "parsed": None,
        "model_used": attempts[-1].get("model_used") if attempts else None,
        "elapsed_seconds": sum((a.get("total_time_seconds") or 0.0) for a in attempts),
        "raw_reply": attempts[-1].get("raw_reply") if attempts else "",
        "attempts": attempts,
        "error": last_error or "未知模型调用失败",
    }


def _resolve_local_images(doc: Dict[str, Any]) -> Dict[str, Any]:
    """优先复用 media.local_mapping 中已存在文件，缺失的通过 download_web_media(内置代理+缓存) 拉取。"""
    media = doc.get("media") or {}
    urls = [str(u).strip() for u in (media.get("images") or []) if str(u).strip()]
    local_map = media.get("local_mapping") or {}

    resolved_paths: List[str] = []
    image_records: List[Dict[str, Any]] = []
    for url in urls:
        mapped = local_map.get(url)
        if mapped and os.path.exists(mapped):
            abs_path = str(Path(mapped).resolve())
            resolved_paths.append(abs_path)
            image_records.append({"url": url, "local_path": abs_path, "origin": "local_mapping", "ok": True})
            continue

        dl_path = download_web_media(url)
        if dl_path and os.path.exists(dl_path):
            abs_path = str(Path(dl_path).resolve())
            resolved_paths.append(abs_path)
            image_records.append({"url": url, "local_path": abs_path, "origin": "download_web_media", "ok": True})
        else:
            image_records.append({"url": url, "local_path": None, "origin": "download_web_media", "ok": False})

    return {
        "total_urls": len(urls),
        "resolved_paths": resolved_paths,
        "records": image_records,
        "all_ok": len(urls) > 0 and len(resolved_paths) == len(urls),
        "any_ok": len(resolved_paths) > 0,
    }


def step1_query_and_clean(
    date_str: str,
    min_likes: int,
    min_comments: int,
) -> Dict[str, Any]:
    """第 1 步：只读查询指定 CST 日期内的币安/OKX 热门中文带图帖并去完全重复。"""
    day_start = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=CST)
    day_end = day_start + timedelta(days=1)
    t0 = int(day_start.timestamp())
    t1 = int(day_end.timestamp())

    db = gen_db_object()
    col = db.get_collection("social_media_posts")

    # 【保留过滤原因说明】起步阶段遵循“先捞高纯度够用好料，宁可前期漏杀不把起步做重”的边界：
    # 1) source 限定 binance/okx（当前技能指定起步源头）；
    # 2) media.images.0 存在（本技能要求交付带原图素材）；
    # 3) like_count >= min_likes OR comment_count >= min_comments（不用跨源差 38 倍的 view_count；
    #    将日均 ~1 万条带图帖无模型成本地压缩到 ~400 条高互动候选）。
    query = {
        "source": {"$in": ["binance", "okx"]},
        "publish_time": {"$gte": t0, "$lt": t1},
        "media.images.0": {"$exists": True},
        "$or": [
            {"engagement.like_count": {"$gte": min_likes}},
            {"engagement.comment_count": {"$gte": min_comments}},
        ],
    }
    projection = {
        "_id": 0,
        "post_id": 1,
        "source": 1,
        "publish_time": 1,
        "author": 1,
        "author_id": 1,
        "card_type": 1,
        "content": 1,
        "engagement": 1,
        "media": 1,
        "metadata.url": 1,
    }

    raw_docs = list(col.find(query, projection))
    raw_docs.sort(key=lambda d: (d.get("publish_time") or 0, d.get("source") or "", str(d.get("post_id") or "")))

    drop_empty = 0
    drop_non_zh = 0
    dedup_map: Dict[str, Dict[str, Any]] = {}
    drop_exact_dup = 0

    for doc in raw_docs:
        content = doc.get("content") or {}
        clean_text = _clean_post_text(content.get("title"), content.get("text_content"))
        if not clean_text:
            # 【保留过滤原因说明】剥离图片占位后无任何文本，无法做阶段 1 纯文本初筛。
            drop_empty += 1
            continue
        if not CN_RE.search(clean_text):
            # 【保留过滤原因说明】1 号技能专注中文币圈受众，剥离 `[插图:]` 后 0 汉字属于纯外文帖。
            drop_non_zh += 1
            continue

        eng = doc.get("engagement") or {}
        score_tuple = (
            int(eng.get("like_count") or 0) + int(eng.get("comment_count") or 0),
            len((doc.get("media") or {}).get("images") or []),
            -int(doc.get("publish_time") or 0),
        )
        sig = re.sub(r"\s+", "", clean_text)

        item = {
            "post_id": str(doc.get("post_id")),
            "source": doc.get("source"),
            "publish_time": int(doc.get("publish_time") or 0),
            "publish_time_str": datetime.fromtimestamp(int(doc.get("publish_time") or 0), CST).strftime("%Y-%m-%d %H:%M:%S"),
            "author_name": ((doc.get("author") or {}).get("author_name") or "").strip(),
            "author_username": ((doc.get("author") or {}).get("username") or "").strip(),
            "author_id": doc.get("author_id") or "",
            "clean_text": clean_text,
            "raw_title": content.get("title"),
            "raw_text_content": content.get("text_content"),
            "mentioned_coins": content.get("mentioned_coins") or [],
            "image_urls": [str(u).strip() for u in ((doc.get("media") or {}).get("images") or []) if str(u).strip()],
            "local_mapping": (doc.get("media") or {}).get("local_mapping") or {},
            "url": (doc.get("metadata") or {}).get("url") or "",
            "engagement": {
                "like_count": int(eng.get("like_count") or 0),
                "comment_count": int(eng.get("comment_count") or 0),
                "view_count": int(eng.get("view_count") or 0),
            },
            "_score_tuple": score_tuple,
        }

        if sig in dedup_map:
            # 【保留过滤原因说明】去空白后 100% 完全一致的复读文案，仅保留互动/图数更高的一条以减少重复调用。
            drop_exact_dup += 1
            if score_tuple > dedup_map[sig]["_score_tuple"]:
                dedup_map[sig] = item
        else:
            dedup_map[sig] = item

    kept_items = list(dedup_map.values())
    kept_items.sort(key=lambda x: (x["publish_time"], x["source"], x["post_id"]))
    for x in kept_items:
        x.pop("_score_tuple", None)

    by_source = {}
    for x in kept_items:
        by_source[x["source"]] = by_source.get(x["source"], 0) + 1

    return {
        "date": date_str,
        "window_cst": [day_start.isoformat(), day_end.isoformat()],
        "min_likes": min_likes,
        "min_comments": min_comments,
        "stats": {
            "raw_matched_db": len(raw_docs),
            "drop_empty_after_clean": drop_empty,
            "drop_non_zh": drop_non_zh,
            "drop_exact_dup": drop_exact_dup,
            "kept_total": len(kept_items),
            "kept_by_source": by_source,
        },
        "items": kept_items,
    }


def step2_text_recall(
    items: List[Dict[str, Any]],
    prompt_tpl: str,
    batch_size: int,
    text_cap: int = 300,
) -> Dict[str, Any]:
    """第 2 步：分批纯文本初筛，只传 4 个干净字段，不喂浏览量/点赞/旧初筛字段。"""
    batches_log: List[Dict[str, Any]] = []
    candidate_map: Dict[str, Dict[str, Any]] = {}
    failed_batches = 0

    for idx in range(0, len(items), batch_size):
        batch = items[idx : idx + batch_size]
        batch_no = idx // batch_size + 1
        valid_ids = {it["post_id"] for it in batch}

        payload = []
        for it in batch:
            txt = it["clean_text"]
            if len(txt) > text_cap:
                # 【保留过滤原因说明】纯文本粗召回阶段将单帖正文截断到前 300 字以防止个别千字长文挤爆批量窗口，
                # 进入第 3 步终审后会恢复传入完整未截断正文。
                txt = txt[:text_cap] + "..."
            payload.append(
                {
                    "post_id": it["post_id"],
                    "author_name": it["author_name"],
                    "image_count": len(it["image_urls"]),
                    "text": txt,
                }
            )

        prompt = prompt_tpl.replace("{{POSTS_JSON}}", json.dumps(payload, ensure_ascii=False, indent=2))
        call_res = _call_llm_json(prompt=prompt, file_paths=None, preset_model_group="medium", max_json_retries=1)

        parsed_candidates: List[Dict[str, str]] = []
        invalid_ids: List[str] = []
        error = call_res.get("error")

        if call_res["ok"]:
            raw_cands = (call_res["parsed"] or {}).get("candidates")
            if not isinstance(raw_cands, list):
                error = f"返回值缺少 candidates 列表: {call_res['parsed']}"
            else:
                for c in raw_cands:
                    if not isinstance(c, dict):
                        continue
                    pid = str(c.get("post_id") or "").strip()
                    reason = str(c.get("reason") or "").strip()
                    if pid in valid_ids:
                        parsed_candidates.append({"post_id": pid, "reason": reason})
                        if pid not in candidate_map:
                            candidate_map[pid] = {"post_id": pid, "batch_no": batch_no, "recall_reason": reason}
                    else:
                        invalid_ids.append(pid)

        if error:
            failed_batches += 1

        batches_log.append(
            {
                "batch_no": batch_no,
                "item_count": len(batch),
                "input_items": payload,
                "ok": error is None,
                "model_used": call_res.get("model_used"),
                "elapsed_seconds": call_res.get("elapsed_seconds"),
                "raw_reply": call_res.get("raw_reply"),
                "parsed_candidates": parsed_candidates,
                "invalid_post_ids": invalid_ids,
                "error": error,
                "attempts": call_res.get("attempts"),
            }
        )
        print(
            f"[Step 2] Batch {batch_no}: items={len(batch)} -> candidates={len(parsed_candidates)} "
            f"| model={call_res.get('model_used')} | err={error}",
            flush=True,
        )

    return {
        "batch_size": batch_size,
        "text_cap": text_cap,
        "total_batches": len(batches_log),
        "failed_batches": failed_batches,
        "unique_candidates_count": len(candidate_map),
        "candidates": list(candidate_map.values()),
        "batches": batches_log,
    }


def step3_image_verify(
    candidate_ids: List[str],
    item_by_id: Dict[str, Dict[str, Any]],
    prompt_tpl: str,
) -> Dict[str, Any]:
    """第 3 步：仅为候选下载原图，图文同看终审。"""
    reviews: List[Dict[str, Any]] = []
    passed_items: List[Dict[str, Any]] = []
    failed_reviews = 0
    download_failed_posts = 0

    for idx, pid in enumerate(candidate_ids, 1):
        it = item_by_id[pid]
        img_res = _resolve_local_images(
            {"media": {"images": it["image_urls"], "local_mapping": it["local_mapping"]}}
        )
        if not img_res["any_ok"]:
            download_failed_posts += 1
            reviews.append(
                {
                    "post_id": pid,
                    "source": it["source"],
                    "author_name": it["author_name"],
                    "publish_time_str": it["publish_time_str"],
                    "clean_text": it["clean_text"],
                    "image_download": img_res,
                    "ok": False,
                    "pass": False,
                    "event_key": "",
                    "reason": "",
                    "error": "全部原图下载失败，按 Fail-Closed 拒绝放行",
                }
            )
            print(f"[Step 3] {idx}/{len(candidate_ids)} pid={pid} IMAGE_DOWNLOAD_FAILED", flush=True)
            continue

        prompt = (
            prompt_tpl.replace("{{SOURCE}}", it["source"])
            .replace("{{AUTHOR_NAME}}", it["author_name"])
            .replace("{{PUBLISH_TIME_STR}}", it["publish_time_str"])
            .replace("{{TEXT_CONTENT}}", it["clean_text"])
        )
        call_res = _call_llm_json(
            prompt=prompt,
            file_paths=img_res["resolved_paths"],
            preset_model_group="medium",
            max_json_retries=1,
        )

        error = call_res.get("error")
        passed = False
        event_key = ""
        reason = ""

        if call_res["ok"]:
            parsed = call_res["parsed"] or {}
            if "pass" not in parsed or not isinstance(parsed.get("pass"), bool):
                error = f"返回值缺少布尔字段 pass: {parsed}"
            else:
                passed = bool(parsed.get("pass"))
                event_key = str(parsed.get("event_key") or "").strip()
                reason = str(parsed.get("reason") or "").strip()

        if error:
            failed_reviews += 1

        review_rec = {
            "post_id": pid,
            "source": it["source"],
            "author_name": it["author_name"],
            "publish_time": it["publish_time"],
            "publish_time_str": it["publish_time_str"],
            "url": it["url"],
            "clean_text": it["clean_text"],
            "raw_title": it["raw_title"],
            "raw_text_content": it["raw_text_content"],
            "mentioned_coins": it["mentioned_coins"],
            "engagement": it["engagement"],
            "image_download": img_res,
            "ok": error is None,
            "model_used": call_res.get("model_used"),
            "elapsed_seconds": call_res.get("elapsed_seconds"),
            "raw_reply": call_res.get("raw_reply"),
            "pass": passed,
            "event_key": event_key,
            "reason": reason,
            "error": error,
            "attempts": call_res.get("attempts"),
        }
        reviews.append(review_rec)
        if passed:
            passed_items.append(review_rec)

        print(
            f"[Step 3] {idx}/{len(candidate_ids)} pid={pid} pass={passed} event_key={event_key!r} "
            f"| imgs={len(img_res['resolved_paths'])}/{img_res['total_urls']} | model={call_res.get('model_used')} | err={error}",
            flush=True,
        )

    return {
        "total_candidates": len(candidate_ids),
        "download_failed_posts": download_failed_posts,
        "failed_reviews": failed_reviews,
        "passed_count": len(passed_items),
        "reviews": reviews,
        "passed_items": passed_items,
    }


def step3_dedup_events(
    passed_items: List[Dict[str, Any]],
    prompt_tpl: str,
) -> Dict[str, Any]:
    """将通过图文核验的帖子按同人同事件归组，产出模块 2 可直接消费的纯净事件列表。"""
    if len(passed_items) <= 1:
        events = []
        for idx, it in enumerate(passed_items, 1):
            events.append(_build_selected_event(idx, it.get("event_key") or "事件1", it, []))
        return {
            "mode": "trivial_no_llm",
            "ok": True,
            "error": None,
            "input_items": [],
            "raw_reply": "",
            "events": events,
        }

    by_id = {it["post_id"]: it for it in passed_items}
    payload = [
        {
            "post_id": it["post_id"],
            "event_key": it["event_key"],
            "author_name": it["author_name"],
            "publish_time_str": it["publish_time_str"],
            "image_count": len(it["image_download"]["resolved_paths"]),
            "text_preview": it["clean_text"][:150],
            "verify_reason": it["reason"],
        }
        for it in passed_items
    ]
    prompt = prompt_tpl.replace("{{PASSED_JSON}}", json.dumps(payload, ensure_ascii=False, indent=2))
    call_res = _call_llm_json(prompt=prompt, file_paths=None, preset_model_group="medium", max_json_retries=1)

    groups_out = None
    error = call_res.get("error")
    if call_res["ok"]:
        raw_groups = (call_res["parsed"] or {}).get("groups")
        if isinstance(raw_groups, list):
            groups_out = raw_groups
        else:
            error = f"返回值缺少 groups 列表: {call_res['parsed']}"

    events: List[Dict[str, Any]] = []
    used_ids = set()

    if groups_out is not None and error is None:
        for g in groups_out:
            if not isinstance(g, dict):
                continue
            primary_id = str(g.get("primary_post_id") or "").strip()
            related_ids = [str(x).strip() for x in (g.get("related_post_ids") or []) if str(x).strip()]
            group_ids = [pid for pid in [primary_id] + related_ids if pid in by_id and pid not in used_ids]
            if not group_ids:
                continue
            for pid in group_ids:
                used_ids.add(pid)
            primary_item = by_id[group_ids[0]]
            related_items = [by_id[pid] for pid in group_ids[1:]]
            ekey = str(g.get("event_key") or primary_item.get("event_key") or "").strip()
            events.append(_build_selected_event(len(events) + 1, ekey, primary_item, related_items))

        # 若有遗漏未被分入组的已通过帖，显式兜底独立保留，绝不静默丢失
        for it in passed_items:
            if it["post_id"] not in used_ids:
                events.append(_build_selected_event(len(events) + 1, it.get("event_key") or "", it, []))
    else:
        # 归并模型调用失败时显式降级为按 event_key 精确分组，绝不丢帖
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for it in passed_items:
            k = it.get("event_key") or it["post_id"]
            grouped.setdefault(k, []).append(it)
        for k, members in grouped.items():
            events.append(_build_selected_event(len(events) + 1, k, members[0], members[1:]))

    return {
        "mode": "llm_group" if error is None else "fallback_exact_event_key",
        "ok": error is None,
        "model_used": call_res.get("model_used"),
        "elapsed_seconds": call_res.get("elapsed_seconds"),
        "error": error,
        "input_items": payload,
        "raw_reply": call_res.get("raw_reply"),
        "events": events,
    }


def _build_selected_event(
    seq: int,
    event_key: str,
    primary: Dict[str, Any],
    related: List[Dict[str, Any]],
) -> Dict[str, Any]:
    return {
        "event_index": seq,
        "event_key": event_key or primary.get("event_key") or "",
        "primary_post": {
            "post_id": primary["post_id"],
            "source": primary["source"],
            "author_name": primary["author_name"],
            "publish_time": primary["publish_time"],
            "publish_time_str": primary["publish_time_str"],
            "url": primary["url"],
            "text": primary["clean_text"],
            "mentioned_coins": primary["mentioned_coins"],
            "image_paths": primary["image_download"]["resolved_paths"],
            "image_urls": [r["url"] for r in primary["image_download"]["records"] if r["ok"]],
            "verify_reason": primary["reason"],
            "engagement": primary["engagement"],
        },
        "related_posts": [
            {
                "post_id": rel["post_id"],
                "source": rel["source"],
                "author_name": rel["author_name"],
                "publish_time": rel["publish_time"],
                "publish_time_str": rel["publish_time_str"],
                "url": rel["url"],
                "text": rel["clean_text"],
                "image_paths": rel["image_download"]["resolved_paths"],
                "verify_reason": rel["reason"],
                "engagement": rel["engagement"],
            }
            for rel in related
        ],
    }


def _render_report(
    run_id: str,
    step1: Dict[str, Any],
    step2: Dict[str, Any],
    step3: Dict[str, Any],
    dedup: Dict[str, Any],
) -> str:
    s1 = step1["stats"]
    lines = [
        f"# 模块 1 运行报告：`{run_id}`",
        "",
        f"- 日期窗口（CST）：`{step1['date']}`（`{step1['window_cst'][0]}` ~ `{step1['window_cst'][1]}`）",
        f"- 互动筛选阈值：`like_count >= {step1['min_likes']} OR comment_count >= {step1['min_comments']}`",
        "",
        "## 一、全链路漏斗与异常状态",
        "",
        "| 阶段 | 数量 | 说明 |",
        "| :--- | :---: | :--- |",
        f"| 原始带图+高互动命中 | {s1['raw_matched_db']} | 币安+OKX 原库只读查询 |",
        f"| 剔除纯外文/空文本/完全复读 | -{s1['drop_non_zh'] + s1['drop_empty_after_clean'] + s1['drop_exact_dup']} | 纯外文 -{s1['drop_non_zh']}，空文本 -{s1['drop_empty_after_clean']}，完全重复 -{s1['drop_exact_dup']} |",
        f"| 第 1 步保留 | **{s1['kept_total']}** | {s1['kept_by_source']} |",
        f"| 第 2 步纯文本初筛放行 | **{step2['unique_candidates_count']}** | 共 {step2['total_batches']} 批（每批 {step2['batch_size']} 条），失败批次：**{step2['failed_batches']}** |",
        f"| 第 3 步图文终审通过 | **{step3['passed_count']}** | 下图失败：{step3['download_failed_posts']}，评审失败：**{step3['failed_reviews']}** |",
        f"| 同事件归并后最终事件数 | **{len(dedup['events'])}** | 归并模式：`{dedup['mode']}`（err={dedup.get('error')}） |",
        "",
    ]

    if step2["failed_batches"] or step3["failed_reviews"] or step3["download_failed_posts"] or dedup.get("error"):
        lines.append("> [!WARNING]")
        lines.append(
            f"> 本次运行存在异常：step2_failed={step2['failed_batches']}, "
            f"step3_img_fail={step3['download_failed_posts']}, step3_llm_fail={step3['failed_reviews']}, "
            f"dedup_err={dedup.get('error')}"
        )
        lines.append("")

    lines.append(f"## 二、最终入选事件（共 {len(dedup['events'])} 组）")
    lines.append("")
    if not dedup["events"]:
        lines.append("本次未筛选出够格的大事件（输出 `0` 条，绝不凑数）。")
        lines.append("")
    else:
        for ev in dedup["events"]:
            p = ev["primary_post"]
            lines.append(f"### {ev['event_index']}. {ev['event_key']}（`{p['source']}` / `{p['post_id']}`）")
            lines.append(f"- 作者：`{p['author_name']}` | 发布时间：`{p['publish_time_str']}` | 原互动：赞 {p['engagement']['like_count']} / 评 {p['engagement']['comment_count']} / 览 {p['engagement']['view_count']}")
            lines.append(f"- 终审依据：{p['verify_reason']}")
            lines.append(f"- 原帖链接：{p['url']}")
            lines.append("- 原帖完整正文：")
            lines.append("```text")
            lines.append(p["text"])
            lines.append("```")
            lines.append("- 原图本地路径（可直接打开核验）：")
            for idx, ipath in enumerate(p["image_paths"]):
                lines.append(f"  - 图 {idx}: [{Path(ipath).name}](file:///{ipath.replace(os.sep, '/')})")
            if ev["related_posts"]:
                lines.append(f"- 同事件关联帖（{len(ev['related_posts'])} 条）：")
                for rel in ev["related_posts"]:
                    lines.append(f"  - `[{rel['source']}/{rel['post_id']}]` {rel['author_name']}（{rel['publish_time_str']}）：{rel['text'][:100].replace(chr(10), ' ')}")
            lines.append("")

    rejected = [r for r in step3["reviews"] if not r["pass"]]
    lines.append(f"## 三、第 2 步放行但第 3 步被拦截的帖子（共 {len(rejected)} 条）")
    lines.append("")
    for idx, r in enumerate(rejected, 1):
        snippet = r["clean_text"][:120].replace("\n", " ")
        lines.append(f"{idx}. `[{r['source']}/{r['post_id']}]` **{r['author_name']}**（赞 {r.get('engagement',{}).get('like_count',0)} / 评 {r.get('engagement',{}).get('comment_count',0)}）")
        lines.append(f"   - 正文摘录：{snippet}")
        lines.append(f"   - 拦截理由：{r['reason'] or r['error']}")
        if r["image_download"]["resolved_paths"]:
            img_links = ", ".join(
                f"[图{i}](file:///{p.replace(os.sep, '/')})"
                for i, p in enumerate(r["image_download"]["resolved_paths"])
            )
            lines.append(f"   - 本地原图：{img_links}")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="1 号技能模块 1：找对料")
    parser.add_argument("--date", required=True, help="北京时间日期 YYYY-MM-DD")
    parser.add_argument("--run-id", default="", help="运行目录名（默认自动按时间生成）")
    parser.add_argument("--min-likes", type=int, default=10, help="第 1 步最低点赞数阈值")
    parser.add_argument("--min-comments", type=int, default=10, help="第 1 步最低评论数阈值")
    parser.add_argument("--batch-size", type=int, default=50, help="第 2 步纯文本每批条数")
    parser.add_argument("--reuse-step12-from", default="", help="可选：复用已有 run_id 的第1/2步输出，用于控制变量对照第3步改动")
    args = parser.parse_args()

    run_id = args.run_id.strip() or f"m1_{args.date}_{datetime.now(CST).strftime('%H%M%S')}"
    run_dir = RUNS_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    p_recall, p_recall_sha = _load_prompt("event_text_recall.txt")
    p_verify, p_verify_sha = _load_prompt("event_image_verify.txt")
    p_dedup, p_dedup_sha = _load_prompt("event_dedup_merge.txt")

    t_start = time.perf_counter()
    print(f"=== 启动模块 1 | run_id={run_id} | date={args.date} ===", flush=True)

    if args.reuse_step12_from.strip():
        src_dir = RUNS_DIR / args.reuse_step12_from.strip()
        step1 = json.loads((src_dir / "step1_filtered.json").read_text(encoding="utf-8"))
        step2 = json.loads((src_dir / "step2_batches.json").read_text(encoding="utf-8"))
        print(f"[Step 1 & 2] 复用对照基线 {args.reuse_step12_from}: kept={step1['stats']['kept_total']}, candidates={step2['unique_candidates_count']}", flush=True)
    else:
        step1 = step1_query_and_clean(args.date, args.min_likes, args.min_comments)
        print(f"[Step 1] 完成: {step1['stats']}", flush=True)
        step2 = step2_text_recall(step1["items"], p_recall, batch_size=args.batch_size, text_cap=300)
        print(f"[Step 2] 完成: candidates={step2['unique_candidates_count']}, failed_batches={step2['failed_batches']}", flush=True)

    (run_dir / "step1_filtered.json").write_text(json.dumps(step1, ensure_ascii=False, indent=2), encoding="utf-8")
    (run_dir / "step2_batches.json").write_text(json.dumps(step2, ensure_ascii=False, indent=2), encoding="utf-8")

    item_by_id = {it["post_id"]: it for it in step1["items"]}
    cand_ids = [c["post_id"] for c in step2["candidates"]]
    step3 = step3_image_verify(cand_ids, item_by_id, p_verify)
    (run_dir / "step3_reviews.json").write_text(json.dumps(step3, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[Step 3] 完成: passed={step3['passed_count']}/{step3['total_candidates']}, "
        f"img_fail={step3['download_failed_posts']}, llm_fail={step3['failed_reviews']}",
        flush=True,
    )

    dedup = step3_dedup_events(step3["passed_items"], p_dedup)
    (run_dir / "step3_dedup.json").write_text(json.dumps(dedup, ensure_ascii=False, indent=2), encoding="utf-8")

    selected_payload = {
        "run_id": run_id,
        "date": args.date,
        "created_at_cst": datetime.now(CST).isoformat(),
        "events_count": len(dedup["events"]),
        "events": dedup["events"],
    }
    (run_dir / "selected_events.json").write_text(json.dumps(selected_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    report_md = _render_report(run_id, step1, step2, step3, dedup)
    (run_dir / "report.md").write_text(report_md, encoding="utf-8")

    meta = {
        "run_id": run_id,
        "module": "find_trader_events",
        "created_at_cst": datetime.now(CST).isoformat(),
        "elapsed_seconds": round(time.perf_counter() - t_start, 2),
        "args": vars(args),
        "prompts": {
            "event_text_recall.txt": {"sha256": p_recall_sha, "content": p_recall},
            "event_image_verify.txt": {"sha256": p_verify_sha, "content": p_verify},
            "event_dedup_merge.txt": {"sha256": p_dedup_sha, "content": p_dedup},
        },
        "summary": {
            "step1_stats": step1["stats"],
            "step2_candidates": step2["unique_candidates_count"],
            "step2_failed_batches": step2["failed_batches"],
            "step3_passed": step3["passed_count"],
            "step3_download_failed": step3["download_failed_posts"],
            "step3_failed_reviews": step3["failed_reviews"],
            "final_events_count": len(dedup["events"]),
            "dedup_mode": dedup["mode"],
            "dedup_error": dedup.get("error"),
        },
    }
    (run_dir / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"=== 模块 1 完成 | 最终入选事件={len(dedup['events'])} | 报告: {run_dir / 'report.md'} ===", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
