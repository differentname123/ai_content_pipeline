# -*- coding: utf-8 -*-
"""
推广工作台极简 2 表仓储 (`promotion/store.py`)
==============================================
仅维护 2 张推广专属表（对公共原帖库 `harvested_social_posts` 严格只读）：
1. `promo_items` : 待推广商品/服务选品库（`keywords` 由上游直接提供）
2. `promo_posts` : 一帖一行推广总台账（扫描状态、2 类评论动作 `actions[]`、新网友追问 `incoming_comments[]`）

直接操作干净字典，零 dataclass 反复互转开销；4 个并行任务通过原子操作协作。
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import shutil
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
import uuid

from pymongo import ASCENDING, DESCENDING, ReturnDocument

from common.common_utils import PROJECT_ROOT
from common.mongo_db.mongo_base import gen_db_object
from platforms.harvesters.base_harvester import NEW_HARVESTED_COLLECTION_NAME
from promotion.config import CONSECUTIVE_FOLDED_LIMIT, STALE_SENDING_TIMEOUT_SEC

DEFAULT_IMAGE_STORE_DIR = PROJECT_ROOT / "promotion" / "data" / "item_images"

_BJ_TZ = timezone(timedelta(hours=8))
_ACTIVE_ACTION_STATUSES = frozenset({"ready", "sending", "sent"})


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
        "images": clean_str_list(data.get("images")),
        "enabled": bool(data.get("enabled", True)),
        "created_at": int(data.get("created_at") or 0),
        "updated_at": int(data.get("updated_at") or 0),
    }


def make_action(
    *,
    action_id: str = "",
    item_id: str = "",
    target_type: str = "post",
    target_comment_id: str = "",
    target_comment_author: str = "",
    target_comment_text: str = "",
    parent_action_id: str = "",
    preferred_account: str = "",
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
    created_at: int = 0,
    updated_at: int = 0,
) -> Dict[str, Any]:
    ttype = "comment" if str(target_type or "").strip() == "comment" else "post"
    st = str(status or "ready").strip()
    vis = str(visibility or "unchecked").strip()
    return {
        "action_id": str(action_id or "").strip() or f"act_{uuid.uuid4().hex[:12]}",
        "item_id": str(item_id or "").strip(),
        "target_type": ttype,
        "target_comment_id": str(target_comment_id or "").strip(),
        "target_comment_author": str(target_comment_author or "").strip(),
        "target_comment_text": str(target_comment_text or "").strip(),
        "parent_action_id": str(parent_action_id or "").strip(),
        "preferred_account": str(preferred_account or "").strip(),
        "text": str(text or "").strip(),
        "images": clean_str_list(images),
        "reason": str(reason or "").strip(),
        "status": st if st in ("ready", "sending", "sent", "failed") else "ready",
        "sent_by_account": str(sent_by_account or "").strip(),
        "sent_at": int(sent_at or 0),
        "sent_comment_id": str(sent_comment_id or "").strip(),
        "error_code": str(error_code or "").strip(),
        "error_message": str(error_message or "").strip(),
        "visibility": vis if vis in ("unchecked", "visible", "folded", "inconclusive") else "unchecked",
        "checked_at": int(checked_at or 0),
        "likes": max(0, int(likes or 0)),
        "created_at": int(created_at or 0),
        "updated_at": int(updated_at or 0),
    }


class PromoStore:
    """推广工作台极简 2 表仓储（`promo_items` + `promo_posts`，对 `harvested_social_posts` 严格只读）。"""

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
        self.posts.create_index([("source", ASCENDING), ("actions.status", ASCENDING)])
        # actions.action_id 严禁建 unique 索引：跳过帖的空 actions 数组会触发 DuplicateKeyError
        self.posts.create_index([("actions.action_id", ASCENDING)])
        self.posts.create_index([("actions.sent_by_account", ASCENDING), ("actions.sent_at", DESCENDING)])
        self.posts.create_index([("source", ASCENDING), ("actions.visibility", ASCENDING), ("actions.checked_at", ASCENDING)])
        self.posts.create_index([("source", ASCENDING), ("incoming_comments.comment_id", ASCENDING)])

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
    # 2. 公共原帖只读读取 + 推广总台账原子读写 (promo_posts)
    # ------------------------------------------------------------------
    def get_raw_post(self, source: str, post_id: str) -> Optional[Dict[str, Any]]:
        return self.raw_posts.find_one(
            {"source": str(source).strip().lower(), "post_id": str(post_id).strip()},
            {"_id": 0},
        )

    def get_promo_post(self, post_key: str) -> Optional[Dict[str, Any]]:
        return self.posts.find_one({"post_key": str(post_key).strip()}, {"_id": 0})

    def find_posts_to_generate(
        self,
        *,
        source: str = "",
        limit: int = 10,
        scan_window: int = 200,
    ) -> List[Dict[str, Any]]:
        """
        拉取待 AI 生成处理的帖子（对 `harvested_social_posts` 严格只读）：
        1. `promo_posts` 中有待处理 `incoming_comments` 的帖子优先；
        2. `harvested_social_posts` 中尚未扫描过、或当前评论数比上次增多的新原帖。
        """
        eff_limit = max(1, int(limit))
        src_filter = str(source or "").strip().lower()
        result: List[Dict[str, Any]] = []
        seen_keys: set[str] = set()

        inc_query: Dict[str, Any] = {"incoming_comments.0": {"$exists": True}}
        if src_filter:
            inc_query["source"] = src_filter
        for pdoc in self.posts.find(inc_query, {"_id": 0}).sort([("updated_at", DESCENDING)]).limit(eff_limit):
            pk = pdoc["post_key"]
            raw = self.get_raw_post(pdoc.get("source", ""), pdoc.get("post_id", ""))
            result.append({"post_key": pk, "raw_post": raw, "promo_post": pdoc})
            seen_keys.add(pk)

        if len(result) >= eff_limit:
            return result[:eff_limit]

        raw_query: Dict[str, Any] = {"source": src_filter} if src_filter else {}
        candidates = list(
            self.raw_posts.find(raw_query, {"_id": 0})
            .sort([("db_update_time", DESCENDING), ("publish_time", DESCENDING)])
            .limit(max(eff_limit * 4, int(scan_window)))
        )
        if candidates:
            keys = [f"{p.get('source')}:{p.get('post_id')}" for p in candidates if p.get("source") and p.get("post_id")]
            existing_map = {
                doc["post_key"]: doc
                for doc in self.posts.find({"post_key": {"$in": keys}}, {"_id": 0})
            }
            for raw in candidates:
                src = str(raw.get("source") or "").strip().lower()
                pid = str(raw.get("post_id") or "").strip()
                if not src or not pid:
                    continue
                pk = f"{src}:{pid}"
                if pk in seen_keys:
                    continue
                pdoc = existing_map.get(pk)
                cur_cnt = len(raw.get("comments") or [])
                if pdoc is None or cur_cnt > int(pdoc.get("comments_count_at_scan") or 0):
                    result.append({"post_key": pk, "raw_post": raw, "promo_post": pdoc})
                    seen_keys.add(pk)
                if len(result) >= eff_limit:
                    break

        return result[:eff_limit]

    def save_generation_result(
        self,
        post_meta: Dict[str, Any],
        *,
        scan_status: str,
        scan_note: str,
        comments_count: int,
        new_actions: Sequence[Dict[str, Any]] = (),
        skipped_target_ids: Sequence[str] = (),
        processed_incoming_ids: Sequence[str] = (),
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """原子局部更新生成结论，不覆盖并发线程正在修改的发评或巡逻状态。"""
        now = int(now_ts if now_ts is not None else time.time())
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
            "actions": [],
            "incoming_comments": [],
            "skipped_target_ids": [],
            "created_at": now,
            "updated_at": now,
        }
        self.posts.update_one({"post_key": pk}, {"$setOnInsert": skeleton}, upsert=True)

        existing = self.get_promo_post(pk) or skeleton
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
        if actions_to_push:
            update_ops["$push"] = {"actions": {"$each": actions_to_push}}
        clean_skips = clean_str_list(skipped_target_ids)
        if clean_skips:
            update_ops["$addToSet"] = {"skipped_target_ids": {"$each": clean_skips}}
        clean_inc_ids = clean_str_list(processed_incoming_ids)
        if clean_inc_ids:
            update_ops["$pull"] = {"incoming_comments": {"comment_id": {"$in": clean_inc_ids}}}

        self.posts.update_one({"post_key": pk}, update_ops)
        return self.get_promo_post(pk) or existing

    # ------------------------------------------------------------------
    # 3. 发送队列：超时锁回收、原子抢占与回写
    # ------------------------------------------------------------------
    def reclaim_stale_sending(
        self,
        *,
        stale_seconds: int = STALE_SENDING_TIMEOUT_SEC,
        now_ts: Optional[int] = None,
    ) -> int:
        now = int(now_ts if now_ts is not None else time.time())
        cutoff = now - max(60, int(stale_seconds))
        reclaimed = 0
        cursor = self.posts.find(
            {"actions": {"$elemMatch": {"status": "sending", "updated_at": {"$lte": cutoff}}}},
            {"_id": 0, "post_key": 1, "actions": 1},
        )
        for doc in cursor:
            for act in doc.get("actions") or []:
                if act.get("status") == "sending" and int(act.get("updated_at") or 0) <= cutoff:
                    res = self.posts.update_one(
                        {
                            "post_key": doc["post_key"],
                            "actions": {
                                "$elemMatch": {
                                    "action_id": act["action_id"],
                                    "status": "sending",
                                    "updated_at": {"$lte": cutoff},
                                }
                            },
                        },
                        {
                            "$set": {
                                "actions.$.status": "ready",
                                "actions.$.sent_by_account": "",
                                "actions.$.updated_at": now,
                                "updated_at": now,
                            }
                        },
                    )
                    reclaimed += int(res.modified_count)
        return reclaimed

    def list_ready_actions(self, source: str = "", limit: int = 50) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        query: Dict[str, Any] = {"actions.status": "ready"}
        if source:
            query["source"] = str(source).strip().lower()
        rows: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for doc in self.posts.find(query, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") == "ready":
                    rows.append((doc, act))
        rows.sort(key=lambda pair: (0 if pair[1].get("parent_action_id") else 1, int(pair[1].get("created_at") or 0)))
        return rows[: max(1, int(limit))]

    def claim_next_ready_action(
        self,
        source: str,
        account_id: str,
        *,
        now_ts: Optional[int] = None,
    ) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
        """原子抢占下一条待发评论（追问优先；若绑定原评论账号则只匹配该号）。"""
        src = str(source or "").strip().lower()
        candidates: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for doc in self.posts.find({"source": src, "actions.status": "ready"}, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") != "ready":
                    continue
                pref = str(act.get("preferred_account") or "").strip()
                if pref and pref != account_id:
                    continue
                candidates.append((doc, act))

        if not candidates:
            return None

        candidates.sort(key=lambda pair: (0 if pair[1].get("parent_action_id") else 1, int(pair[1].get("created_at") or 0)))
        now = int(now_ts if now_ts is not None else time.time())

        for doc, act in candidates:
            updated_doc = self.posts.find_one_and_update(
                {
                    "post_key": doc["post_key"],
                    "actions": {"$elemMatch": {"action_id": act["action_id"], "status": "ready"}},
                },
                {
                    "$set": {
                        "actions.$.status": "sending",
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

    def release_action_claim(
        self,
        post_key: str,
        action_id: str,
        *,
        error_code: str = "",
        error_message: str = "",
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        self.posts.update_one(
            {"post_key": str(post_key), "actions.action_id": str(action_id)},
            {
                "$set": {
                    "actions.$.status": "ready",
                    "actions.$.sent_by_account": "",
                    "actions.$.error_code": str(error_code or ""),
                    "actions.$.error_message": str(error_message or ""),
                    "actions.$.updated_at": now,
                    "updated_at": now,
                }
            },
        )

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
    # 4. 观察号巡逻读写
    # ------------------------------------------------------------------
    def find_actions_to_patrol(self, source: str, *, limit: int = 10) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        src = str(source or "").strip().lower()
        need_verify: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        recheck_visible: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []

        for doc in self.posts.find({"source": src, "actions.status": "sent"}, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") != "sent":
                    continue
                vis = act.get("visibility") or "unchecked"
                if vis in ("unchecked", "inconclusive"):
                    need_verify.append((doc, act))
                elif vis == "visible":
                    recheck_visible.append((doc, act))

        need_verify.sort(key=lambda pair: int(pair[1].get("sent_at") or 0))
        recheck_visible.sort(key=lambda pair: int(pair[1].get("checked_at") or 0))
        return (need_verify + recheck_visible)[: max(1, int(limit))]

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
        now = int(now_ts if now_ts is not None else time.time())
        post = self.get_promo_post(post_key)
        if post is None:
            return {"ok": False, "visibility": "inconclusive", "new_incoming_count": 0}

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

        added_incoming: List[Dict[str, Any]] = []
        if new_vis == "visible" and raw_sub_replies:
            actions = post.get("actions") or []
            our_ids = {a.get("sent_comment_id") for a in actions if a.get("sent_comment_id")}
            handled_ids = {a.get("target_comment_id") for a in actions if a.get("target_comment_id")}
            skipped_ids = set(post.get("skipped_target_ids") or [])
            existing_inc_ids = {ic.get("comment_id") for ic in (post.get("incoming_comments") or []) if ic.get("comment_id")}

            for sub in raw_sub_replies:
                if not isinstance(sub, dict):
                    continue
                cid = str(sub.get("reply_id") or sub.get("comment_id") or "").strip()
                content = str(sub.get("content") or "").strip()
                if not cid or not content:
                    continue
                if cid in our_ids or cid in handled_ids or cid in skipped_ids or cid in existing_inc_ids:
                    continue
                added_incoming.append(
                    {
                        "comment_id": cid,
                        "author_name": str(sub.get("author_name") or "").strip(),
                        "content": content,
                        "create_time": int(sub.get("create_time") or 0),
                        "parent_action_id": action_id,
                    }
                )
                existing_inc_ids.add(cid)

        update_ops: Dict[str, Any] = {"$set": sets}
        if added_incoming:
            update_ops["$push"] = {"incoming_comments": {"$each": added_incoming}}

        self.posts.update_one({"post_key": post["post_key"], "actions.action_id": action_id}, update_ops)
        return {"ok": True, "visibility": new_vis, "new_incoming_count": len(added_incoming)}

    # ------------------------------------------------------------------
    # 5. 发评账号实时检查（直接查 promo_posts，仅查启用态 + 连续折叠阈值）
    # ------------------------------------------------------------------
    def check_account_available(
        self,
        account: Dict[str, Any],
        *,
        consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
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
        now_ts: Optional[int] = None,
    ) -> Dict[str, Any]:
        now = int(now_ts if now_ts is not None else time.time())
        items = self.list_items(limit=200)
        enabled_items = [i for i in items if i.get("enabled")]

        src_filter = str(source or "").strip().lower()
        post_query: Dict[str, Any] = {"source": src_filter} if src_filter else {}
        post_counts = {"total": 0, "matched": 0, "skipped": 0}
        action_status_counts: Dict[str, int] = {}
        visibility_counts: Dict[str, int] = {}
        pending_incoming: List[Dict[str, Any]] = []

        for doc in self.posts.find(post_query, {"_id": 0}):
            post_counts["total"] += 1
            if doc.get("scan_status") == "matched":
                post_counts["matched"] += 1
            else:
                post_counts["skipped"] += 1

            for act in doc.get("actions") or []:
                st = act.get("status") or "ready"
                action_status_counts[st] = action_status_counts.get(st, 0) + 1
                if st == "sent":
                    vis = act.get("visibility") or "unchecked"
                    visibility_counts[vis] = visibility_counts.get(vis, 0) + 1

            for inc in doc.get("incoming_comments") or []:
                pending_incoming.append(
                    {
                        "post_key": doc.get("post_key", ""),
                        "post_title": doc.get("post_title", ""),
                        "comment_id": inc.get("comment_id", ""),
                        "author_name": inc.get("author_name", ""),
                        "content": inc.get("content", ""),
                        "parent_action_id": inc.get("parent_action_id", ""),
                    }
                )

        account_statuses = [
            self.check_account_available(acc, consecutive_folded_limit=consecutive_folded_limit, now_ts=now)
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
            "incoming_comments_count": len(pending_incoming),
            "incoming_comments": pending_incoming[:10],
            "accounts": account_statuses,
        }
