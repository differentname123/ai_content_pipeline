# -*- coding: utf-8 -*-
"""
推广工作台极简 2 表仓储 (`promotion/store.py`)
==============================================
仅维护 2 张推广专属集合：
1. `promo_items` : 待推广商品/服务选品库（`keywords` 由上游直接提供）
2. `promo_posts` : 一帖一行推广总台账（批量初筛与精写全链路留因、2 类评论动作、客观楼中楼全集）

公共原帖库 `harvested_social_posts` 仅保留客观原帖与评论数据（巡逻顺手抓到的新评论/新数据通过
`HarvestedPostManager.upsert_posts` 非破坏性回写合并，绝不写入任何推广专属字段）。
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import shutil
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
import uuid

from pymongo import ASCENDING, DESCENDING, ReturnDocument, UpdateOne

from common.common_utils import PROJECT_ROOT, normalize_and_enrich_post_schema
from common.mongo_db.mongo_base import gen_db_object
from common.mongo_db.mongo_manager import HarvestedPostManager
from platforms.harvesters.base_harvester import NEW_HARVESTED_COLLECTION_NAME
from platforms.xhs_actions import to_standard_post
from promotion.config import CONSECUTIVE_FOLDED_LIMIT

DEFAULT_IMAGE_STORE_DIR = PROJECT_ROOT / "promotion" / "data" / "item_images"

_BJ_TZ = timezone(timedelta(hours=8))
_ACTIVE_ACTION_STATUSES = frozenset({"ready", "claimed", "sent"})


def now_bj_iso(ts: Optional[int] = None) -> str:
    if ts is not None:
        return datetime.fromtimestamp(int(ts), tz=_BJ_TZ).isoformat(timespec="seconds")
    return datetime.now(_BJ_TZ).isoformat(timespec="seconds")


def clean_str_list(values: Optional[Sequence[Any]]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for v in values or []:
        s = str(v or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def parse_resume_after_ts(val: Any) -> int:
    """解析可选解冻时间（支持时间戳整数或 `"YYYY-MM-DD HH:MM:SS"` 北京时间）。"""
    if val is None or val == "":
        return 0
    if isinstance(val, (int, float)):
        return max(0, int(val))
    text = str(val).strip()
    if not text:
        return 0
    if text.isdigit():
        return int(text)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=_BJ_TZ)
            return max(0, int(dt.timestamp()))
        except ValueError:
            continue
    return 0


def clean_comment_templates(raw: Any) -> List[Dict[str, str]]:
    """规范化商品预制评论母句列表，支持字典或纯字符串并自动补全唯一 id。"""
    out: List[Dict[str, str]] = []
    seen_ids: set[str] = set()
    seen_texts: set[Tuple[str, str]] = set()
    if not isinstance(raw, (list, tuple)):
        return out
    for idx, entry in enumerate(raw, start=1):
        if isinstance(entry, str):
            text = entry.strip()
            scene = ""
            tid = ""
        elif isinstance(entry, dict):
            text = str(entry.get("text") or "").strip()
            scene = str(entry.get("scene") or "").strip()
            tid = str(entry.get("id") or entry.get("template_id") or "").strip()
        else:
            continue
        if not text:
            continue
        dedup_key = (scene, text)
        if dedup_key in seen_texts:
            continue
        seen_texts.add(dedup_key)
        if not tid:
            tid = f"tpl_{len(out) + 1}"
        if tid in seen_ids:
            tid = f"{tid}_{idx}"
        seen_ids.add(tid)
        out.append({"id": tid, "scene": scene, "text": text})
    return out


def normalize_item(data: Dict[str, Any]) -> Dict[str, Any]:
    raw_price = data.get("price")
    price_val: Optional[float] = None
    if raw_price is not None and str(raw_price).strip() != "":
        price_val = round(float(raw_price), 2)
    return {
        "item_id": str(data.get("item_id") or "").strip() or f"item_{uuid.uuid4().hex[:10]}",
        "title": str(data.get("title") or "").strip(),
        "price": price_val,
        "price_desc": str(data.get("price_desc") or "").strip(),
        "summary": str(data.get("summary") or "").strip(),
        "detail": str(data.get("detail") or "").strip(),
        "keywords": clean_str_list(data.get("keywords")),
        "comment_templates": clean_comment_templates(data.get("comment_templates")),
        "images": clean_str_list(data.get("images")),
        "enabled": bool(data.get("enabled", True)),
        "created_at": int(data.get("created_at") or 0),
        "updated_at": int(data.get("updated_at") or 0),
    }


def make_action(
    *,
    action_id: str = "",
    item_id: str = "",
    template_id: str = "",
    target_type: str = "post",
    target_comment_id: str = "",
    target_comment_author: str = "",
    target_comment_text: str = "",
    parent_action_id: str = "",
    designated_account: str = "",
    text: str = "",
    images: Optional[Sequence[str]] = None,
    reason: str = "",
    status: str = "ready",
    sent_by_account: str = "",
    sent_at: int = 0,
    sent_comment_id: str = "",
    error_code: str = "",
    error_message: str = "",
    visibility: str = "unchecked",
    checked_at: int = 0,
    likes: int = 0,
    thread_replies: Optional[Sequence[Dict[str, Any]]] = None,
    created_at: int = 0,
    updated_at: int = 0,
) -> Dict[str, Any]:
    ttype = "comment" if str(target_type or "").strip() == "comment" else "post"
    st = str(status or "ready").strip()
    vis = str(visibility or "unchecked").strip()
    clean_thread = [dict(r) for r in (thread_replies or []) if isinstance(r, dict) and r.get("comment_id")]
    return {
        "action_id": str(action_id or "").strip() or f"act_{uuid.uuid4().hex[:12]}",
        "item_id": str(item_id or "").strip(),
        "template_id": str(template_id or "").strip(),
        "target_type": ttype,
        "target_comment_id": str(target_comment_id or "").strip(),
        "target_comment_author": str(target_comment_author or "").strip(),
        "target_comment_text": str(target_comment_text or "").strip(),
        "parent_action_id": str(parent_action_id or "").strip(),
        "designated_account": str(designated_account or "").strip(),
        "text": str(text or "").strip(),
        "images": clean_str_list(images),
        "reason": str(reason or "").strip(),
        "status": st if st in ("ready", "claimed", "sent", "failed") else "ready",
        "sent_by_account": str(sent_by_account or "").strip(),
        "sent_at": int(sent_at or 0),
        "sent_comment_id": str(sent_comment_id or "").strip(),
        "error_code": str(error_code or "").strip(),
        "error_message": str(error_message or "").strip(),
        "visibility": vis if vis in ("unchecked", "visible", "folded", "inconclusive") else "unchecked",
        "checked_at": int(checked_at or 0),
        "likes": max(0, int(likes or 0)),
        "thread_replies": clean_thread,
        "created_at": int(created_at or 0),
        "updated_at": int(updated_at or 0),
    }


class _PyMongoDbAdapter:
    """将 PyMongo Database 最小适配给 `HarvestedPostManager` 复用，消除双套合并逻辑。"""

    def __init__(self, pymongo_db: Any) -> None:
        self.db = pymongo_db

    def get_collection(self, name: str) -> Any:
        return self.db[name]

    def create_index(self, name: str, keys: Any, unique: bool = False) -> None:
        self.db[name].create_index(keys, unique=unique)

    def find_many(self, name: str, query: Any = None, projection: Any = None, limit: int = 0, sort: Any = None) -> List[Dict[str, Any]]:
        cur = self.db[name].find(query or {}, projection)
        if sort:
            cur = cur.sort(sort)
        if limit and limit > 0:
            cur = cur.limit(limit)
        return list(cur)

    def bulk_upsert(self, name: str, data_list: Sequence[Dict[str, Any]], unique_key_field: Any) -> None:
        keys = unique_key_field if isinstance(unique_key_field, list) else [unique_key_field]
        ops = []
        for item in data_list:
            upd = dict(item)
            q = {k: upd.pop(k) for k in keys}
            ops.append(UpdateOne(q, {"$set": upd}, upsert=True))
        if ops:
            self.db[name].bulk_write(ops, ordered=False)


class PromoStore:
    """推广工作台极简 2 表仓储（`promo_items` + `promo_posts`）。"""

    def __init__(
        self,
        db: Optional[Any] = None,
        *,
        collection_prefix: str = "promo_",
        posts_collection: str = NEW_HARVESTED_COLLECTION_NAME,
    ) -> None:
        self.db = db if db is not None else gen_db_object().db
        self.collection_prefix = str(collection_prefix or "promo_")
        self.raw_posts_name = str(posts_collection or NEW_HARVESTED_COLLECTION_NAME)
        self.raw_posts = self.db[self.raw_posts_name]
        self.items = self.db[f"{self.collection_prefix}items"]
        self.posts = self.db[f"{self.collection_prefix}posts"]
        self._harvest_mgr = HarvestedPostManager(_PyMongoDbAdapter(self.db), collection_name=self.raw_posts_name)
        self._ensure_indexes()

    def close(self) -> None:
        pass

    def __enter__(self) -> "PromoStore":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _ensure_indexes(self) -> None:
        self.items.create_index([("item_id", ASCENDING)], unique=True)
        self.items.create_index([("enabled", ASCENDING), ("updated_at", DESCENDING)])

        self.posts.create_index([("post_key", ASCENDING)], unique=True)
        self.posts.create_index([("source", ASCENDING), ("scan_status", ASCENDING), ("updated_at", DESCENDING)])
        self.posts.create_index([("source", ASCENDING), ("actions.status", ASCENDING), ("actions.designated_account", ASCENDING)])
        # actions.action_id 严禁建 unique 索引：跳过帖的空 actions 数组会触发 DuplicateKeyError
        self.posts.create_index([("actions.action_id", ASCENDING)])
        self.posts.create_index([("actions.sent_by_account", ASCENDING), ("actions.sent_at", DESCENDING)])
        self.posts.create_index([("source", ASCENDING), ("actions.visibility", ASCENDING), ("actions.sent_at", DESCENDING)])

    # ------------------------------------------------------------------
    # 1. 选品库 (promo_items)
    # ------------------------------------------------------------------
    @staticmethod
    def _process_item_images(
        item_id: str,
        raw_images: Sequence[str],
        *,
        validate_local_images: bool,
        copy_local_images: bool,
        image_store_dir: Union[str, Path],
    ) -> List[str]:
        out: List[str] = []
        seen: set[str] = set()
        dest_root = Path(image_store_dir)
        for raw in raw_images:
            val = str(raw or "").strip()
            if not val:
                continue
            if val.lower().startswith(("http://", "https://")):
                if val not in seen:
                    seen.add(val)
                    out.append(val)
                continue

            src_path = Path(val).expanduser().resolve()
            if validate_local_images and not src_path.is_file():
                raise FileNotFoundError(f"商品推广图片不存在: {val}")

            final_path = src_path
            if copy_local_images and src_path.is_file():
                dest_dir = dest_root / item_id
                dest_dir.mkdir(parents=True, exist_ok=True)
                dest_file = dest_dir / src_path.name
                if src_path != dest_file.resolve():
                    shutil.copy2(src_path, dest_file)
                final_path = dest_file.resolve()

            resolved_str = str(final_path)
            if resolved_str not in seen:
                seen.add(resolved_str)
                out.append(resolved_str)
        return out

    def save_item(
        self,
        item_dict: Dict[str, Any],
        *,
        validate_local_images: bool = True,
        copy_local_images: bool = False,
        image_store_dir: Union[str, Path] = DEFAULT_IMAGE_STORE_DIR,
    ) -> Dict[str, Any]:
        item = normalize_item(item_dict)
        if not item["title"]:
            raise ValueError("商品标题 (title) 不能为空")
        if item["images"]:
            item["images"] = self._process_item_images(
                item["item_id"],
                item["images"],
                validate_local_images=validate_local_images,
                copy_local_images=copy_local_images,
                image_store_dir=image_store_dir,
            )

        now = int(time.time())
        item["updated_at"] = now
        created_val = int(item.pop("created_at", 0) or now)
        self.items.update_one(
            {"item_id": item["item_id"]},
            {"$set": item, "$setOnInsert": {"created_at": created_val}},
            upsert=True,
        )
        return self.get_item(item["item_id"]) or {**item, "created_at": created_val}

    def get_item(self, item_id: str) -> Optional[Dict[str, Any]]:
        return self.items.find_one({"item_id": str(item_id)}, {"_id": 0})

    def list_items(self, *, enabled_only: bool = False, limit: int = 200) -> List[Dict[str, Any]]:
        query: Dict[str, Any] = {"enabled": True} if enabled_only else {}
        return list(
            self.items.find(query, {"_id": 0})
            .sort([("updated_at", DESCENDING)])
            .limit(max(1, int(limit)))
        )

    def set_item_enabled(self, item_id: str, enabled: bool) -> bool:
        res = self.items.update_one(
            {"item_id": str(item_id)},
            {"$set": {"enabled": bool(enabled), "updated_at": int(time.time())}},
        )
        return res.matched_count > 0

    def delete_item(self, item_id: str) -> bool:
        res = self.items.delete_one({"item_id": str(item_id)})
        return res.deleted_count > 0

    def get_active_keywords(self, item_ids: Optional[Sequence[str]] = None) -> List[str]:
        allowed = {str(x).strip() for x in (item_ids or []) if str(x).strip()}
        kws: List[str] = []
        seen: set[str] = set()
        for item in self.list_items(enabled_only=True, limit=200):
            if allowed and item["item_id"] not in allowed:
                continue
            for kw in item.get("keywords") or []:
                s = str(kw or "").strip()
                if s and s not in seen:
                    seen.add(s)
                    kws.append(s)
        return kws

    # ------------------------------------------------------------------
    # 2. 分支 A（原帖初筛→单帖精写）& 分支 B（追问独立生成）读写
    # ------------------------------------------------------------------
    def get_raw_post(self, source: str, post_id: str) -> Optional[Dict[str, Any]]:
        return self.raw_posts.find_one(
            {"source": str(source).strip().lower(), "post_id": str(post_id).strip()},
            {"_id": 0},
        )

    def get_promo_post(self, post_key: str) -> Optional[Dict[str, Any]]:
        return self.posts.find_one({"post_key": str(post_key).strip()}, {"_id": 0})

    def _ensure_post_skeleton(self, post_meta: Dict[str, Any], now: int) -> Tuple[str, Dict[str, Any]]:
        src = str(post_meta.get("source") or "").strip().lower()
        pid = str(post_meta.get("post_id") or "").strip()
        pk = str(post_meta.get("post_key") or "").strip() or f"{src}:{pid}"
        skeleton = {
            "post_key": pk,
            "source": src,
            "post_id": pid,
            "post_url": str(post_meta.get("post_url") or "").strip(),
            "post_title": str(post_meta.get("post_title") or "").strip(),
            "platform_extra": dict(post_meta.get("platform_extra") or {}),
            "scan_status": "skipped",
            "scan_note": "",
            "comments_count_at_scan": 0,
            "screen_passed": None,
            "screen_reason": "",
            "screen_history": [],
            "decision_logs": [],
            "actions": [],
            "skipped_target_ids": [],
            "followup_handled_ids": [],
            "created_at": now,
            "updated_at": now,
        }
        self.posts.update_one({"post_key": pk}, {"$setOnInsert": skeleton}, upsert=True)
        existing = self.get_promo_post(pk) or skeleton
        return pk, existing

    def find_posts_for_branch_a(
        self,
        *,
        source: str = "",
        incremental_min_delta: int = 5,
    ) -> List[Dict[str, Any]]:
        """
        全量拉取分支 A 待处理帖子（不设单轮篇数上限）：
        1. 公共原帖库中尚未在 `promo_posts` 处理过的新帖；
        2. 已处理过的老帖中，公共原帖库评论总数比上次处理时新增达到 `incremental_min_delta`（默认 5 条）的帖子。
        """
        src_filter = str(source or "").strip().lower()
        raw_query: Dict[str, Any] = {"source": src_filter} if src_filter else {}
        raw_docs = list(
            self.raw_posts.find(raw_query, {"_id": 0}).sort([("db_update_time", DESCENDING), ("publish_time", DESCENDING)])
        )
        if not raw_docs:
            return []

        keys = [f"{p.get('source')}:{p.get('post_id')}" for p in raw_docs if p.get("source") and p.get("post_id")]
        existing_map = {
            doc["post_key"]: doc
            for doc in self.posts.find({"post_key": {"$in": keys}}, {"_id": 0})
        }

        min_delta = max(1, int(incremental_min_delta))
        work: List[Dict[str, Any]] = []
        for raw in raw_docs:
            src = str(raw.get("source") or "").strip().lower()
            pid = str(raw.get("post_id") or "").strip()
            if not src or not pid:
                continue
            extra = ((raw.get("metadata") or {}).get("platform_extra") or {})
            if extra.get("detail_fetched") is False:
                continue
            pk = f"{src}:{pid}"
            pdoc = existing_map.get(pk)
            cur_cnt = len(raw.get("comments") or [])
            if pdoc is None or (pdoc.get("screen_passed") is None and pdoc.get("scan_status") == "card_kept"):
                work.append(
                    {
                        "post_key": pk,
                        "raw_post": raw,
                        "promo_post": pdoc,
                        "is_incremental": False,
                        "delta_comments": cur_cnt,
                    }
                )
            else:
                delta = cur_cnt - int(pdoc.get("comments_count_at_scan") or 0)
                if delta >= min_delta:
                    work.append(
                        {
                            "post_key": pk,
                            "raw_post": raw,
                            "promo_post": pdoc,
                            "is_incremental": True,
                            "delta_comments": delta,
                        }
                    )
        return work

    def find_followups_for_branch_b(self, *, source: str = "") -> List[Dict[str, Any]]:
        """
        全量拉取分支 B 待判断追问：
        从 `promo_posts` 中已发评论的客观 `thread_replies` 里，找出尚未处理且非我方自己发出的新网友回复，
        连同所属主楼评论、完整客观楼层对话及原帖子上下文一起返回。
        """
        query: Dict[str, Any] = {"actions.thread_replies.0": {"$exists": True}}
        if source:
            query["source"] = str(source).strip().lower()

        work: List[Dict[str, Any]] = []
        for pdoc in self.posts.find(query, {"_id": 0}).sort([("updated_at", DESCENDING)]):
            actions = pdoc.get("actions") or []
            our_comment_ids = {a.get("sent_comment_id") for a in actions if a.get("sent_comment_id")}
            handled_ids = (
                set(pdoc.get("followup_handled_ids") or [])
                | set(pdoc.get("skipped_target_ids") or [])
                | {a.get("target_comment_id") for a in actions if a.get("target_comment_id")}
            )
            seen_this_post: set[str] = set()
            raw_post: Optional[Dict[str, Any]] = None
            loaded_raw = False

            for act in actions:
                if act.get("status") != "sent":
                    continue
                thread = act.get("thread_replies") or []
                if not thread:
                    continue
                for sub in thread:
                    cid = str(sub.get("comment_id") or "").strip()
                    content = str(sub.get("content") or "").strip()
                    if not cid or not content:
                        continue
                    if cid in our_comment_ids or cid in handled_ids or cid in seen_this_post:
                        continue
                    seen_this_post.add(cid)
                    if not loaded_raw:
                        raw_post = self.get_raw_post(pdoc.get("source", ""), pdoc.get("post_id", ""))
                        loaded_raw = True
                    work.append(
                        {
                            "post_key": pdoc["post_key"],
                            "promo_post": pdoc,
                            "raw_post": raw_post,
                            "parent_action": act,
                            "new_reply": sub,
                            "full_thread": list(thread),
                        }
                    )
        return work

    def save_search_cards_to_raw_posts(
        self,
        cards: Sequence[Dict[str, Any]],
        kw_by_note_id: Dict[str, List[str]],
        *,
        source: str = "xiaohongshu",
    ) -> Dict[str, int]:
        """将搜索列表卡片非破坏性写入公共原帖库（标为 detail_fetched=False，绝不覆盖已有正文和评论）。"""
        src = str(source or "xiaohongshu").strip().lower()
        std_cards: List[Dict[str, Any]] = []
        for c in cards or []:
            if not isinstance(c, dict):
                continue
            nid = str(c.get("note_id") or c.get("post_id") or "").strip()
            if not nid:
                continue
            raw_note = dict(c)
            raw_note["detail_fetched"] = False
            std = normalize_and_enrich_post_schema(
                to_standard_post(
                    raw_note,
                    search_keywords=kw_by_note_id.get(nid, []),
                    sub_source_id=src,
                    sub_source_name="小红书" if src == "xiaohongshu" else src,
                ),
                download_media=False,
            )
            std_cards.append(std)
        if not std_cards:
            return {"total": 0, "new": 0, "updated": 0}
        res = self._harvest_mgr.upsert_posts(std_cards)
        return {
            "total": int((res or {}).get("total") or len(std_cards)),
            "new": int((res or {}).get("new_count") or (res or {}).get("new") or 0),
            "updated": int((res or {}).get("updated_count") or (res or {}).get("updated") or 0),
        }

    def save_card_screen_result(
        self,
        post_meta: Dict[str, Any],
        *,
        decision: str,
        priority: Optional[int],
        reason: str,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """保存搜索列表卡面预筛结论（keep / uncertain / reject）、优先级与理由。"""
        now = int(now_ts if now_ts is not None else time.time())
        pk, existing = self._ensure_post_skeleton(post_meta, now)

        raw_dec = str(decision or "").strip().lower()
        clean_dec = raw_dec if raw_dec in ("keep", "uncertain", "reject") else "uncertain"
        passed = clean_dec != "reject"
        eff_priority = int(priority) if (passed and isinstance(priority, int) and priority > 0) else None
        clean_reason = str(reason or "").strip()

        card_entry = {
            "at": now,
            "decision": clean_dec,
            "passed": passed,
            "priority": eff_priority,
            "reason": clean_reason,
        }
        decision_entry = {
            "at": now,
            "stage": "card_screen",
            "target_type": "post",
            "target_comment_id": "",
            "decision": clean_dec,
            "passed": passed,
            "priority": eff_priority,
            "reason": clean_reason,
        }

        sets: Dict[str, Any] = {
            "card_screen_decision": clean_dec,
            "card_screen_passed": passed,
            "card_screen_priority": eff_priority,
            "card_screen_reason": clean_reason,
            "updated_at": now,
        }
        if post_meta.get("post_url"):
            sets["post_url"] = str(post_meta["post_url"])
        if post_meta.get("post_title"):
            sets["post_title"] = str(post_meta["post_title"])
        if post_meta.get("platform_extra"):
            sets["platform_extra"] = dict(post_meta["platform_extra"])

        has_prior_valid = any(a.get("status") != "failed" for a in (existing.get("actions") or []))
        if existing.get("screen_passed") is None and not has_prior_valid:
            if not passed:
                sets["scan_status"] = "skipped"
                sets["scan_note"] = clean_reason or "卡面预筛过滤"
            else:
                sets["scan_status"] = "card_kept"
                sets["scan_note"] = clean_reason or ("卡面预筛保留" if clean_dec == "keep" else "卡面无法判定默认保留")

        self.posts.update_one(
            {"post_key": pk},
            {
                "$set": sets,
                "$push": {
                    "card_screen_history": card_entry,
                    "decision_logs": decision_entry,
                },
            },
        )
        return self.get_promo_post(pk) or existing

    def save_batch_screen_result(
        self,
        post_meta: Dict[str, Any],
        *,
        passed: bool,
        reason: str,
        comments_count: int,
        is_incremental: bool,
        new_comments_count: int,
        skipped_target_ids: Sequence[str] = (),
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """保存阶段一批量初筛结论与原因（无论过与不过均留档，便于后续分析提示词准确度）。"""
        now = int(now_ts if now_ts is not None else time.time())
        pk, existing = self._ensure_post_skeleton(post_meta, now)

        clean_reason = str(reason or "").strip()
        screen_entry = {
            "at": now,
            "passed": bool(passed),
            "reason": clean_reason,
            "is_incremental": bool(is_incremental),
            "new_comments_count": int(new_comments_count or 0),
        }
        decision_entry = {
            "at": now,
            "stage": "batch_screen",
            "target_type": "post",
            "target_comment_id": "",
            "passed": bool(passed),
            "reason": clean_reason,
        }

        sets: Dict[str, Any] = {
            "screen_passed": bool(passed),
            "screen_reason": clean_reason,
            "updated_at": now,
        }
        if post_meta.get("post_url"):
            sets["post_url"] = str(post_meta["post_url"])
        if post_meta.get("post_title"):
            sets["post_title"] = str(post_meta["post_title"])
        if post_meta.get("platform_extra"):
            sets["platform_extra"] = dict(post_meta["platform_extra"])

        if not passed:
            has_prior_valid = any(a.get("status") != "failed" for a in (existing.get("actions") or []))
            sets["scan_status"] = "matched" if has_prior_valid else "skipped"
            sets["scan_note"] = clean_reason or "初筛未通过"
            sets["comments_count_at_scan"] = max(int(comments_count or 0), int(existing.get("comments_count_at_scan") or 0))

        update_ops: Dict[str, Any] = {
            "$set": sets,
            "$push": {
                "screen_history": screen_entry,
                "decision_logs": decision_entry,
            },
        }
        clean_skips = clean_str_list(skipped_target_ids)
        if clean_skips:
            update_ops["$addToSet"] = {"skipped_target_ids": {"$each": clean_skips}}

        self.posts.update_one({"post_key": pk}, update_ops)
        return self.get_promo_post(pk) or existing

    def save_deep_gen_result(
        self,
        post_meta: Dict[str, Any],
        *,
        scan_status: str,
        scan_note: str,
        comments_count: int,
        new_actions: Sequence[Dict[str, Any]] = (),
        skipped_target_ids: Sequence[str] = (),
        decision_logs: Sequence[Dict[str, Any]] = (),
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """原子保存分支 A 阶段二（单帖精写）动作、跳过目标及全部判断原因。"""
        now = int(now_ts if now_ts is not None else time.time())
        pk, existing = self._ensure_post_skeleton(post_meta, now)

        old_actions = existing.get("actions") or []
        existing_ids = {a.get("action_id") for a in old_actions}
        active_targets = {
            (a.get("target_type"), a.get("target_comment_id") or "")
            for a in old_actions
            if a.get("status") in _ACTIVE_ACTION_STATUSES
        }

        actions_to_push: List[Dict[str, Any]] = []
        for raw_act in new_actions:
            act = make_action(**raw_act)
            if act["action_id"] in existing_ids:
                continue
            tkey = (act["target_type"], act["target_comment_id"])
            if act["status"] != "failed" and tkey in active_targets:
                continue
            act["created_at"] = int(act["created_at"] or now)
            act["updated_at"] = now
            actions_to_push.append(act)
            existing_ids.add(act["action_id"])
            if act["status"] != "failed":
                active_targets.add(tkey)

        has_prior_valid = any(a.get("status") != "failed" for a in old_actions)
        has_new_valid = any(a["status"] != "failed" for a in actions_to_push)
        final_scan_status = "matched" if (scan_status == "matched" or has_prior_valid or has_new_valid) else "skipped"

        sets: Dict[str, Any] = {
            "scan_status": final_scan_status,
            "scan_note": str(scan_note or ""),
            "comments_count_at_scan": max(int(comments_count or 0), int(existing.get("comments_count_at_scan") or 0)),
            "updated_at": now,
        }
        if post_meta.get("post_url"):
            sets["post_url"] = str(post_meta["post_url"])
        if post_meta.get("post_title"):
            sets["post_title"] = str(post_meta["post_title"])
        if post_meta.get("platform_extra"):
            sets["platform_extra"] = dict(post_meta["platform_extra"])

        update_ops: Dict[str, Any] = {"$set": sets}
        push_ops: Dict[str, Any] = {}
        if actions_to_push:
            push_ops["actions"] = {"$each": actions_to_push}
        clean_logs = [dict(lg) for lg in decision_logs if isinstance(lg, dict)]
        if clean_logs:
            push_ops["decision_logs"] = {"$each": clean_logs}
        if push_ops:
            update_ops["$push"] = push_ops

        clean_skips = clean_str_list(skipped_target_ids)
        if clean_skips:
            update_ops["$addToSet"] = {"skipped_target_ids": {"$each": clean_skips}}

        self.posts.update_one({"post_key": pk}, update_ops)
        return self.get_promo_post(pk) or existing

    def save_followup_result(
        self,
        post_key: str,
        *,
        handled_comment_id: str,
        new_action: Optional[Dict[str, Any]] = None,
        decision_log: Optional[Dict[str, Any]] = None,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """原子保存分支 B（独立追问判断）结果：无论回否均标记已处理并保存原因。"""
        now = int(now_ts if now_ts is not None else time.time())
        pk = str(post_key).strip()
        existing = self.get_promo_post(pk)
        if existing is None:
            return {}

        update_ops: Dict[str, Any] = {
            "$set": {"updated_at": now},
            "$addToSet": {"followup_handled_ids": str(handled_comment_id).strip()},
        }
        push_ops: Dict[str, Any] = {}
        if decision_log:
            push_ops["decision_logs"] = dict(decision_log)

        if new_action is not None:
            act = make_action(**new_action)
            old_actions = existing.get("actions") or []
            existing_ids = {a.get("action_id") for a in old_actions}
            active_targets = {
                (a.get("target_type"), a.get("target_comment_id") or "")
                for a in old_actions
                if a.get("status") in _ACTIVE_ACTION_STATUSES
            }
            tkey = (act["target_type"], act["target_comment_id"])
            if act["action_id"] not in existing_ids and (act["status"] == "failed" or tkey not in active_targets):
                act["created_at"] = int(act["created_at"] or now)
                act["updated_at"] = now
                push_ops["actions"] = act
                if act["status"] != "failed":
                    update_ops["$set"]["scan_status"] = "matched"

        if push_ops:
            update_ops["$push"] = push_ops

        self.posts.update_one({"post_key": pk}, update_ops)
        return self.get_promo_post(pk) or existing

    def get_recent_template_usage(self, *, source: str = "", limit_posts: int = 100) -> Dict[str, int]:
        """统计近期生成/发送过的预制母句使用次数，便于轮换避免重复。"""
        query: Dict[str, Any] = {}
        src = str(source or "").strip().lower()
        if src:
            query["source"] = src
        counts: Dict[str, int] = {}
        cursor = (
            self.posts.find(query, {"_id": 0, "actions.template_id": 1, "actions.status": 1})
            .sort([("updated_at", DESCENDING)])
            .limit(max(1, int(limit_posts)))
        )
        for doc in cursor:
            for act in doc.get("actions") or []:
                if not isinstance(act, dict) or act.get("status") == "failed":
                    continue
                tid = str(act.get("template_id") or "").strip()
                if tid:
                    counts[tid] = counts.get(tid, 0) + 1
        return counts

    # ------------------------------------------------------------------
    # 3. 发送队列：按先专用后通用原子领取，领即不可逆锁定，绝不退回重发
    # ------------------------------------------------------------------
    def list_ready_actions(self, source: str = "", limit: int = 0) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        query: Dict[str, Any] = {"actions.status": "ready"}
        if source:
            query["source"] = str(source).strip().lower()
        rows: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for doc in self.posts.find(query, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") == "ready":
                    rows.append((doc, act))
        rows.sort(
            key=lambda pair: (
                0 if pair[1].get("designated_account") else 1,
                int(pair[1].get("created_at") or 0),
            )
        )
        return rows[: int(limit)] if limit and int(limit) > 0 else rows

    def claim_next_ready_action(
        self,
        source: str,
        account_id: str,
        *,
        now_ts: Optional[int] = None,
    ) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
        """
        极简安全原子领取（先专用、后通用；一旦领走立即置为 `claimed`，永不退回 `ready`）：
        1. 先查 `designated_account == account_id`（追问固定回复原号）；
        2. 若无，再查 `designated_account == ""`（通用可领）。
        """
        src = str(source or "").strip().lower()
        now = int(now_ts if now_ts is not None else time.time())

        dedicated: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        general: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []

        for doc in self.posts.find({"source": src, "actions.status": "ready"}, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") != "ready":
                    continue
                des = str(act.get("designated_account") or "").strip()
                if des == account_id:
                    dedicated.append((doc, act))
                elif not des:
                    general.append((doc, act))

        dedicated.sort(key=lambda pair: int(pair[1].get("created_at") or 0))
        general.sort(key=lambda pair: int(pair[1].get("created_at") or 0))

        for doc, act in dedicated + general:
            updated_doc = self.posts.find_one_and_update(
                {
                    "post_key": doc["post_key"],
                    "actions": {"$elemMatch": {"action_id": act["action_id"], "status": "ready"}},
                },
                {
                    "$set": {
                        "actions.$.status": "claimed",
                        "actions.$.sent_by_account": str(account_id),
                        "actions.$.updated_at": now,
                        "updated_at": now,
                    }
                },
                projection={"_id": 0},
                return_document=ReturnDocument.AFTER,
            )
            if updated_doc:
                for u_act in updated_doc.get("actions") or []:
                    if u_act.get("action_id") == act["action_id"]:
                        return updated_doc, u_act
        return None

    def mark_action_sent(
        self,
        post_key: str,
        action_id: str,
        *,
        account_id: str,
        comment_id: str = "",
        sent_at: Optional[int] = None,
    ) -> None:
        ts = int(sent_at if sent_at is not None else time.time())
        self.posts.update_one(
            {"post_key": str(post_key), "actions.action_id": str(action_id)},
            {
                "$set": {
                    "actions.$.status": "sent",
                    "actions.$.sent_by_account": str(account_id),
                    "actions.$.sent_comment_id": str(comment_id or ""),
                    "actions.$.sent_at": ts,
                    "actions.$.error_code": "",
                    "actions.$.error_message": "",
                    "actions.$.visibility": "unchecked",
                    "actions.$.updated_at": ts,
                    "updated_at": ts,
                }
            },
        )

    def mark_action_failed(
        self,
        post_key: str,
        action_id: str,
        *,
        account_id: str = "",
        error_code: str = "",
        error_message: str = "",
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        sets: Dict[str, Any] = {
            "actions.$.status": "failed",
            "actions.$.error_code": str(error_code or ""),
            "actions.$.error_message": str(error_message or ""),
            "actions.$.updated_at": now,
            "updated_at": now,
        }
        if account_id:
            sets["actions.$.sent_by_account"] = str(account_id)
        self.posts.update_one(
            {"post_key": str(post_key), "actions.action_id": str(action_id)},
            {"$set": sets},
        )

    # ------------------------------------------------------------------
    # 4. 观察号全量巡逻读写 + 公共库非破坏性快照同步
    # ------------------------------------------------------------------
    def find_actions_to_patrol(
        self,
        source: str,
        *,
        window_hours: int = 24,
        now_ts: Optional[int] = None,
    ) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        """
        全量返回待巡逻评论（按发送时间倒序，不设条数截断）：
        覆盖「近 N 小时（默认 24 小时）内发出的全部已发评论」+「更早以前仍未首次查验（unchecked）的已发评论」。
        """
        now = int(now_ts if now_ts is not None else time.time())
        cutoff = now - max(1, int(window_hours)) * 3600
        src = str(source or "").strip().lower()
        rows: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []

        for doc in self.posts.find({"source": src, "actions.status": "sent"}, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") != "sent":
                    continue
                sent_ts = int(act.get("sent_at") or 0)
                vis = act.get("visibility") or "unchecked"
                if sent_ts >= cutoff or vis == "unchecked":
                    rows.append((doc, act))

        rows.sort(key=lambda pair: int(pair[1].get("sent_at") or 0), reverse=True)
        return rows

    def save_patrol_result(
        self,
        post_key: str,
        action_id: str,
        *,
        verdict: str,
        likes: int = 0,
        raw_sub_replies: Sequence[Dict[str, Any]] = (),
        error_message: str = "",
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        更新单条动作可见性，并将挂在该评论下的全部子回复**原样客观保存**于 `thread_replies`
        （含我方自己的回复，不做任何过滤删减）。
        """
        now = int(now_ts if now_ts is not None else time.time())
        post = self.get_promo_post(post_key)
        if post is None:
            return {"ok": False, "visibility": "inconclusive", "thread_replies_count": 0}

        if verdict == "visible":
            new_vis, err_msg = "visible", ""
        elif verdict == "not_visible":
            new_vis = "folded"
            err_msg = str(error_message or "公开视角未找到评论（已折叠或删除）")
        else:
            new_vis = "inconclusive"
            err_msg = str(error_message or "")

        sets: Dict[str, Any] = {
            "actions.$.visibility": new_vis,
            "actions.$.checked_at": now,
            "actions.$.likes": max(0, int(likes or 0)),
            "actions.$.updated_at": now,
            "updated_at": now,
        }
        if new_vis == "visible":
            sets["actions.$.error_message"] = ""
        elif err_msg:
            sets["actions.$.error_message"] = err_msg

        target_act = next((a for a in (post.get("actions") or []) if a.get("action_id") == action_id), {})
        merged_map: Dict[str, Dict[str, Any]] = {}
        ordered_cids: List[str] = []

        for old_sub in target_act.get("thread_replies") or []:
            cid = str(old_sub.get("comment_id") or "").strip()
            if cid:
                merged_map[cid] = dict(old_sub)
                if cid not in ordered_cids:
                    ordered_cids.append(cid)

        for sub in raw_sub_replies or ():
            if not isinstance(sub, dict):
                continue
            cid = str(sub.get("reply_id") or sub.get("comment_id") or "").strip()
            if not cid:
                continue
            entry = {
                "comment_id": cid,
                "author_uid": str(sub.get("author_uid") or "").strip(),
                "author_name": str(sub.get("author_name") or "").strip(),
                "content": str(sub.get("content") or "").strip(),
                "create_time": int(sub.get("create_time") or 0),
                "likes": max(0, int(sub.get("likes") or 0)),
                "reply_to_id": str(sub.get("reply_to_id") or sub.get("parent_id") or "").strip(),
            }
            if cid not in merged_map:
                ordered_cids.append(cid)
            merged_map[cid] = entry

        if new_vis == "visible" and ordered_cids:
            thread_list = [merged_map[cid] for cid in ordered_cids]
            thread_list.sort(key=lambda r: int(r.get("create_time") or 0))
            sets["actions.$.thread_replies"] = thread_list

        self.posts.update_one({"post_key": post["post_key"], "actions.action_id": action_id}, {"$set": sets})
        return {
            "ok": True,
            "visibility": new_vis,
            "thread_replies_count": len(ordered_cids) if new_vis == "visible" else len(target_act.get("thread_replies") or []),
        }

    def sync_patrol_snapshot_to_raw_posts(
        self,
        post: Dict[str, Any],
        *,
        all_comments: Sequence[Dict[str, Any]] = (),
        note_detail: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        将观察号巡逻顺带拉回的最新评论列表与笔记详情，非破坏性回写进公共原帖库 `harvested_social_posts`
        （复用 `HarvestedPostManager.upsert_posts`，绝不写入任何推广字段）。
        """
        if not all_comments and not note_detail:
            return False
        src = str(post.get("source") or "xiaohongshu").strip().lower()
        pid = str(post.get("post_id") or "").strip()
        if not pid:
            return False

        old_raw = self.get_raw_post(src, pid)
        if note_detail is None and old_raw is None:
            return False

        if note_detail is not None:
            raw_payload = dict(note_detail)
            raw_payload["comments"] = list(all_comments or [])
            std_post = normalize_and_enrich_post_schema(to_standard_post(raw_payload), download_media=False)
        else:
            assert old_raw is not None
            std_post = dict(old_raw)
            std_post.pop("_id", None)
            std_post["comments"] = list(all_comments or [])

        res = self._harvest_mgr.upsert_posts([std_post])
        return bool(res and int(res.get("total") or 0) > 0)

    # ------------------------------------------------------------------
    # 5. 发评账号资格检查（直接查 promo_posts）
    # ------------------------------------------------------------------
    def check_account_available(
        self,
        account: Dict[str, Any],
        *,
        consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
        daily_limit: int = 0,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        now = int(now_ts if now_ts is not None else time.time())
        plat = str(account.get("platform") or "").strip().lower()
        aid = str(account.get("account_id") or "").strip()
        resume_ts = parse_resume_after_ts(account.get("resume_after"))

        sent_actions: List[Dict[str, Any]] = []
        cursor = self.posts.find({"source": plat, "actions.sent_by_account": aid}, {"_id": 0, "actions": 1})
        for doc in cursor:
            for act in doc.get("actions") or []:
                if act.get("sent_by_account") == aid and act.get("status") == "sent":
                    sent_actions.append(act)

        sent_actions.sort(key=lambda a: int(a.get("sent_at") or 0), reverse=True)
        posts_24h = sum(1 for a in sent_actions if int(a.get("sent_at") or 0) >= now - 86400)

        decided = [
            a
            for a in sent_actions
            if a.get("visibility") in ("visible", "folded") and int(a.get("sent_at") or 0) >= resume_ts
        ]
        folded_streak = 0
        for a in decided:
            if a.get("visibility") == "folded":
                folded_streak += 1
            else:
                break

        if not bool(account.get("enabled", True)):
            return {
                "account_id": aid,
                "platform": plat,
                "allowed": False,
                "state": "disabled",
                "reason": "账号已在配置中停用",
                "posts_24h": posts_24h,
                "recent_folded_streak": folded_streak,
            }

        limit_n = max(1, int(consecutive_folded_limit))
        if folded_streak >= limit_n:
            return {
                "account_id": aid,
                "platform": plat,
                "allowed": False,
                "state": "folded_paused",
                "reason": f"最近连续 {folded_streak} 条评论被折叠，已暂停跳过该账号",
                "posts_24h": posts_24h,
                "recent_folded_streak": folded_streak,
            }

        day_cap = max(0, int(daily_limit or 0))
        if day_cap > 0 and posts_24h >= day_cap:
            return {
                "account_id": aid,
                "platform": plat,
                "allowed": False,
                "state": "daily_limit_reached",
                "reason": f"近 24 小时已发 {posts_24h} 条，已达单号日上限 ({day_cap})，等待窗口释放",
                "posts_24h": posts_24h,
                "recent_folded_streak": folded_streak,
            }

        return {
            "account_id": aid,
            "platform": plat,
            "allowed": True,
            "state": "available",
            "reason": "账号可用",
            "posts_24h": posts_24h,
            "recent_folded_streak": folded_streak,
        }

    # ------------------------------------------------------------------
    # 6. 总览报告
    # ------------------------------------------------------------------
    def build_status_report(
        self,
        accounts: Sequence[Dict[str, Any]],
        *,
        source: str = "",
        consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
        daily_limit: int = 0,
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        now = int(now_ts if now_ts is not None else time.time())
        items = self.list_items(limit=200)
        enabled_items = [i for i in items if i.get("enabled")]

        src_filter = str(source or "").strip().lower()
        post_query: Dict[str, Any] = {"source": src_filter} if src_filter else {}
        post_counts = {
            "total": 0,
            "matched": 0,
            "skipped": 0,
            "card_kept_pending": 0,
            "card_rejected": 0,
            "screen_passed": 0,
            "screen_rejected": 0,
        }
        action_status_counts: Dict[str, int] = {}
        visibility_counts: Dict[str, int] = {}

        for doc in self.posts.find(post_query, {"_id": 0}):
            post_counts["total"] += 1
            st_scan = doc.get("scan_status")
            if st_scan == "matched":
                post_counts["matched"] += 1
            elif st_scan == "card_kept":
                post_counts["card_kept_pending"] += 1
            else:
                post_counts["skipped"] += 1
            if doc.get("card_screen_passed") is False:
                post_counts["card_rejected"] += 1
            if doc.get("screen_passed") is True:
                post_counts["screen_passed"] += 1
            elif doc.get("screen_passed") is False:
                post_counts["screen_rejected"] += 1

            for act in doc.get("actions") or []:
                st = act.get("status") or "ready"
                action_status_counts[st] = action_status_counts.get(st, 0) + 1
                if st == "sent":
                    vis = act.get("visibility") or "unchecked"
                    visibility_counts[vis] = visibility_counts.get(vis, 0) + 1

        pending_followups = self.find_followups_for_branch_b(source=src_filter)
        account_statuses = [
            self.check_account_available(
                acc,
                consecutive_folded_limit=consecutive_folded_limit,
                daily_limit=daily_limit,
                now_ts=now,
            )
            for acc in accounts
            if not src_filter or str(acc.get("platform") or "").strip().lower() == src_filter
        ]

        return {
            "source": source or "all",
            "checked_at": now_bj_iso(now),
            "items": {"total": len(items), "enabled": len(enabled_items)},
            "posts": post_counts,
            "actions_by_status": action_status_counts,
            "sent_visibility": visibility_counts,
            "pending_followups_count": len(pending_followups),
            "pending_followups": [
                {
                    "post_key": fw["post_key"],
                    "post_title": (fw["promo_post"] or {}).get("post_title", ""),
                    "comment_id": fw["new_reply"].get("comment_id", ""),
                    "author_name": fw["new_reply"].get("author_name", ""),
                    "content": fw["new_reply"].get("content", ""),
                }
                for fw in pending_followups[:10]
            ],
            "accounts": account_statuses,
        }
