# -*- coding: utf-8 -*-
"""
推广工作台 MongoDB 持久层 (`promotion/store.py`)。
====================================================
完全复用 `ai_content_pipeline` 已有 `MongoBase` 连接 (`crawler_data`)：
- 对公共原帖集合 `harvested_social_posts` **严格只读**，绝不向公共原帖文档写入推广业务字段；
- 推广状态独立收敛在 5 张高内聚集合中：
  1. `promo_items`         : 待推广商品/虚拟服务库
  2. `promo_replies`       : 拟发/已发/已验存的推广评论台账（通过 `post_key = source:post_id` 关联原帖）
  3. `promo_post_scans`    : 已扫描原帖游标与评论数水位（避免重复扫描跳过帖，新评论到来时自动重扫）
  4. `promo_accounts`      : 多平台多账号配额与观测者健康态
  5. `promo_observer_logs` : 观测者告警与熔断审计日志
"""
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple
import uuid

from pymongo import ASCENDING, DESCENDING, ReturnDocument

from common.mongo_db.mongo_base import gen_db_object
from platforms.harvesters.base_harvester import NEW_HARVESTED_COLLECTION_NAME
from promotion.schemas import PromoAccountRecord, PromoItem, PromoReply

_PROTECTED_REPLY_STATUSES = frozenset({"sending", "sent", "verified_alive", "shadowbanned"})


class PromoStore:
    """推广工作台持久化仓储（对 `harvested_social_posts` 严格只读）。"""

    def __init__(
        self,
        db: Optional[Any] = None,
        *,
        collection_prefix: str = "promo_",
        posts_collection: str = NEW_HARVESTED_COLLECTION_NAME,
    ) -> None:
        if db is not None:
            self.db = db
        else:
            self.db = gen_db_object().db

        self.collection_prefix = str(collection_prefix or "promo_")
        self.raw_posts_name = str(posts_collection or NEW_HARVESTED_COLLECTION_NAME)
        self.raw_posts = self.db[self.raw_posts_name]
        self.items = self.db[f"{self.collection_prefix}items"]
        self.replies = self.db[f"{self.collection_prefix}replies"]
        self.post_scans = self.db[f"{self.collection_prefix}post_scans"]
        self.accounts = self.db[f"{self.collection_prefix}accounts"]
        self.observer_logs = self.db[f"{self.collection_prefix}observer_logs"]
        self._ensure_indexes()

    def close(self) -> None:
        # MongoBase 维护全局连接池，避免误关共享连接；若由独立临时客户端传入可按需显式释放
        pass

    def __enter__(self) -> "PromoStore":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _ensure_indexes(self) -> None:
        self.items.create_index([("item_id", ASCENDING)], unique=True)
        self.items.create_index([("enabled", ASCENDING), ("updated_at", DESCENDING)])

        self.replies.create_index([("reply_id", ASCENDING)], unique=True)
        self.replies.create_index([("source", ASCENDING), ("status", ASCENDING), ("match_score", DESCENDING)])
        self.replies.create_index([("post_key", ASCENDING), ("target_type", ASCENDING), ("target_comment_id", ASCENDING)])
        self.replies.create_index([("sent_by_account", ASCENDING), ("sent_at", DESCENDING)])

        self.post_scans.create_index([("post_key", ASCENDING)], unique=True)
        self.post_scans.create_index([("source", ASCENDING), ("scan_status", ASCENDING), ("updated_at", DESCENDING)])

        self.accounts.create_index([("account_id", ASCENDING)], unique=True)
        self.accounts.create_index([("platform", ASCENDING), ("role", ASCENDING), ("enabled", ASCENDING)])

        self.observer_logs.create_index([("event_id", ASCENDING)], unique=True)
        self.observer_logs.create_index([("ts", DESCENDING)])
        self.observer_logs.create_index([("severity", ASCENDING), ("ts", DESCENDING)])

    # ------------------------------------------------------------------
    # 1. 待推广标的（promo_items）
    # ------------------------------------------------------------------
    def upsert_item(self, item: PromoItem) -> PromoItem:
        now = int(time.time())
        doc = item.to_dict()
        doc["updated_at"] = now
        created_val = int(doc.pop("created_at", 0) or now)
        self.items.update_one(
            {"item_id": item.item_id},
            {"$set": doc, "$setOnInsert": {"created_at": created_val}},
            upsert=True,
        )
        return self.get_item(item.item_id) or item

    def get_item(self, item_id: str) -> Optional[PromoItem]:
        doc = self.items.find_one({"item_id": str(item_id)}, {"_id": 0})
        return PromoItem.from_dict(doc) if doc else None

    def list_items(
        self,
        *,
        enabled_only: bool = False,
        tag: str = "",
        limit: int = 100,
    ) -> List[PromoItem]:
        query: Dict[str, Any] = {}
        if enabled_only:
            query["enabled"] = True
        if tag:
            query["tags"] = str(tag).strip()
        cursor = self.items.find(query, {"_id": 0}).sort([("updated_at", DESCENDING)]).limit(max(1, int(limit)))
        return [PromoItem.from_dict(d) for d in cursor]

    def set_item_enabled(self, item_id: str, enabled: bool) -> bool:
        now = int(time.time())
        res = self.items.update_one(
            {"item_id": str(item_id)},
            {"$set": {"enabled": bool(enabled), "updated_at": now}},
        )
        return res.matched_count > 0

    def delete_item(self, item_id: str) -> bool:
        res = self.items.delete_one({"item_id": str(item_id)})
        return res.deleted_count > 0

    # ------------------------------------------------------------------
    # 2. 公共帖子只读查询 + 扫描游标（promo_post_scans）
    # ------------------------------------------------------------------
    def get_raw_post(self, source: str, post_id: str) -> Optional[Dict[str, Any]]:
        return self.raw_posts.find_one({"source": str(source).strip().lower(), "post_id": str(post_id).strip()}, {"_id": 0})

    def find_posts_for_generation(
        self,
        *,
        source: str = "",
        limit: int = 20,
        scan_window: int = 200,
    ) -> List[Dict[str, Any]]:
        """
        只读扫描公共原帖集合 `harvested_social_posts`，筛出尚未扫描或评论区新增了评论的原帖。
        绝不写入 `harvested_social_posts`。
        """
        query: Dict[str, Any] = {}
        if source:
            query["source"] = str(source).strip().lower()

        candidates = list(
            self.raw_posts.find(query, {"_id": 0})
            .sort([("db_update_time", DESCENDING), ("publish_time", DESCENDING)])
            .limit(max(limit * 4, int(scan_window)))
        )
        if not candidates:
            return []

        keys = [f"{p.get('source')}:{p.get('post_id')}" for p in candidates if p.get("source") and p.get("post_id")]
        scans_map = {
            doc["post_key"]: doc
            for doc in self.post_scans.find({"post_key": {"$in": keys}}, {"_id": 0})
        }

        selected: List[Dict[str, Any]] = []
        for post in candidates:
            src = str(post.get("source") or "")
            pid = str(post.get("post_id") or "")
            if not src or not pid:
                continue
            pk = f"{src}:{pid}"
            scan = scans_map.get(pk)
            cur_cmt_cnt = len(post.get("comments") or [])
            if scan is None:
                selected.append(post)
            else:
                # 若原帖后续补充抓取了更多新评论，允许增量重扫评论区
                prev_cmt_cnt = int(scan.get("comments_count_at_scan") or 0)
                if cur_cmt_cnt > prev_cmt_cnt and scan.get("scan_status") != "exhausted":
                    selected.append(post)
            if len(selected) >= max(1, int(limit)):
                break
        return selected

    def mark_post_scanned(
        self,
        source: str,
        post_id: str,
        *,
        scan_status: str,
        comments_count: int,
        note: str = "",
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        pk = f"{str(source).strip().lower()}:{str(post_id).strip()}"
        self.post_scans.update_one(
            {"post_key": pk},
            {
                "$set": {
                    "post_key": pk,
                    "source": str(source).strip().lower(),
                    "post_id": str(post_id).strip(),
                    "scan_status": str(scan_status or "done"),
                    "comments_count_at_scan": max(0, int(comments_count or 0)),
                    "note": str(note or ""),
                    "updated_at": now,
                }
            },
            upsert=True,
        )

    # ------------------------------------------------------------------
    # 3. 推广评论台账与多账号原子抢占（promo_replies）
    # ------------------------------------------------------------------
    def save_replies_for_post(
        self,
        new_replies: Sequence[PromoReply],
        *,
        now_ts: Optional[int] = None,
    ) -> List[PromoReply]:
        if not new_replies:
            return []
        now = int(now_ts if now_ts is not None else time.time())
        post_keys = list({r.post_key for r in new_replies})
        existing = list(self.replies.find({"post_key": {"$in": post_keys}}, {"_id": 0}))

        existing_ids = {str(r.get("reply_id") or "") for r in existing}
        active_item_targets = {
            (str(r.get("post_key") or ""), str(r.get("target_type") or "post"), str(r.get("target_comment_id") or ""), str(r.get("item_id") or ""))
            for r in existing
            if str(r.get("status") or "") in (_PROTECTED_REPLY_STATUSES | {"pending_review", "ready"}) and r.get("item_id")
        }

        saved: List[PromoReply] = []
        for rep in new_replies:
            if rep.reply_id in existing_ids:
                continue
            item_key = (rep.post_key, rep.target_type, rep.target_comment_id, rep.item_id)
            if rep.status not in ("rejected", "failed") and rep.item_id and item_key in active_item_targets:
                continue

            doc = rep.to_dict()
            doc["created_at"] = int(doc.get("created_at") or now)
            doc["updated_at"] = now
            self.replies.insert_one(doc)
            existing_ids.add(rep.reply_id)
            if rep.status not in ("rejected", "failed") and rep.item_id:
                active_item_targets.add(item_key)
            saved.append(PromoReply.from_dict(doc))
        return saved

    def get_reply(self, reply_id: str) -> Optional[PromoReply]:
        doc = self.replies.find_one({"reply_id": str(reply_id)}, {"_id": 0})
        return PromoReply.from_dict(doc) if doc else None

    def list_replies(
        self,
        *,
        source: str = "",
        status: str = "",
        limit: int = 50,
    ) -> List[PromoReply]:
        query: Dict[str, Any] = {}
        if source:
            query["source"] = str(source).strip().lower()
        if status:
            query["status"] = str(status).strip()
        cursor = (
            self.replies.find(query, {"_id": 0})
            .sort([("match_score", DESCENDING), ("updated_at", DESCENDING)])
            .limit(max(1, int(limit)))
        )
        return [PromoReply.from_dict(d) for d in cursor]

    def update_reply_status(
        self,
        reply_id: str,
        new_status: str,
        *,
        allowed_from: Optional[Sequence[str]] = None,
        now_ts: Optional[int] = None,
    ) -> bool:
        now = int(now_ts if now_ts is not None else time.time())
        query: Dict[str, Any] = {"reply_id": str(reply_id)}
        if allowed_from:
            query["status"] = {"$in": list(allowed_from)}
        res = self.replies.update_one(query, {"$set": {"status": str(new_status), "updated_at": now}})
        return res.matched_count > 0

    def claim_next_ready_reply(
        self,
        source: str,
        account_id: str,
        *,
        dry_run: bool = False,
        now_ts: Optional[int] = None,
    ) -> Optional[PromoReply]:
        """原子领取下一条待发评论；dry_run=True 仅只读预览，不改变数据库状态。"""
        src = str(source or "").strip().lower()
        query = {"source": src, "status": "ready", "safety_passed": True}
        if dry_run:
            doc = self.replies.find_one(query, {"_id": 0}, sort=[("match_score", DESCENDING), ("created_at", ASCENDING)])
            return PromoReply.from_dict(doc) if doc else None

        now = int(now_ts if now_ts is not None else time.time())
        claim_token = uuid.uuid4().hex[:12]
        doc = self.replies.find_one_and_update(
            query,
            {
                "$set": {
                    "status": "sending",
                    "sent_by_account": str(account_id),
                    "claim_token": claim_token,
                    "updated_at": now,
                }
            },
            projection={"_id": 0},
            sort=[("match_score", DESCENDING), ("created_at", ASCENDING)],
            return_document=ReturnDocument.AFTER,
        )
        return PromoReply.from_dict(doc) if doc else None

    def release_reply_claim(
        self,
        reply_id: str,
        *,
        error_code: str = "",
        error_message: str = "",
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        self.replies.update_one(
            {"reply_id": str(reply_id)},
            {
                "$set": {
                    "status": "ready",
                    "sent_by_account": "",
                    "claim_token": "",
                    "error_code": str(error_code or ""),
                    "error_message": str(error_message or ""),
                    "updated_at": now,
                }
            },
        )

    def mark_reply_sent(
        self,
        reply_id: str,
        *,
        account_id: str,
        comment_id: str = "",
        sent_with_images: bool = False,
        sent_at: Optional[int] = None,
    ) -> None:
        ts = int(sent_at if sent_at is not None else time.time())
        self.replies.update_one(
            {"reply_id": str(reply_id)},
            {
                "$set": {
                    "status": "sent",
                    "sent_by_account": str(account_id),
                    "sent_comment_id": str(comment_id or ""),
                    "sent_with_images": bool(sent_with_images),
                    "sent_at": ts,
                    "claim_token": "",
                    "error_code": "",
                    "error_message": "",
                    "updated_at": ts,
                }
            },
        )

    def mark_reply_failed(
        self,
        reply_id: str,
        *,
        error_code: str,
        error_message: str,
        status: str = "failed",
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        self.replies.update_one(
            {"reply_id": str(reply_id)},
            {
                "$set": {
                    "status": str(status or "failed"),
                    "claim_token": "",
                    "error_code": str(error_code or ""),
                    "error_message": str(error_message or ""),
                    "updated_at": now,
                }
            },
        )

    def find_unverified_replies(
        self,
        source: str,
        *,
        max_sent_before: int,
        limit: int = 10,
    ) -> List[PromoReply]:
        src = str(source or "").strip().lower()
        cursor = (
            self.replies.find(
                {
                    "source": src,
                    "status": "sent",
                    "sent_at": {"$gt": 0, "$lte": int(max_sent_before)},
                },
                {"_id": 0},
            )
            .sort([("sent_at", ASCENDING)])
            .limit(max(1, int(limit)))
        )
        return [PromoReply.from_dict(d) for d in cursor]

    def mark_reply_verified(
        self,
        reply_id: str,
        *,
        verdict: str,
        likes: int = 0,
        sub_replies: Optional[List[Dict[str, Any]]] = None,
        error_message: str = "",
        verified_at: Optional[int] = None,
    ) -> None:
        ts = int(verified_at if verified_at is not None else time.time())
        update_fields: Dict[str, Any] = {
            "verify_verdict": str(verdict),
            "verified_at": ts,
            "verify_likes": max(0, int(likes or 0)),
            "verify_sub_replies": list(sub_replies or []),
            "updated_at": ts,
        }
        if verdict == "visible":
            update_fields["status"] = "verified_alive"
            update_fields["error_message"] = ""
        elif verdict == "not_visible":
            update_fields["status"] = "shadowbanned"
            update_fields["error_message"] = str(error_message or "公开视角未找到评论")
        else:
            update_fields["error_message"] = str(error_message or "")

        self.replies.update_one({"reply_id": str(reply_id)}, {"$set": update_fields})

    # ------------------------------------------------------------------
    # 4. 账号发评节律与存活率聚合统计
    # ------------------------------------------------------------------
    def count_account_posts_since(self, account_id: str, since_ts: int) -> int:
        return int(
            self.replies.count_documents(
                {
                    "sent_by_account": str(account_id),
                    "status": {"$in": ["sent", "verified_alive", "shadowbanned"]},
                    "sent_at": {"$gte": int(since_ts)},
                }
            )
        )

    def count_account_unverified(self, account_id: str) -> int:
        return int(
            self.replies.count_documents(
                {
                    "sent_by_account": str(account_id),
                    "status": "sent",
                }
            )
        )

    def get_account_verify_stats_since(self, account_id: str, since_ts: int) -> Dict[str, Any]:
        pipeline = [
            {
                "$match": {
                    "sent_by_account": str(account_id),
                    "status": {"$in": ["verified_alive", "shadowbanned"]},
                    "verified_at": {"$gte": int(since_ts)},
                }
            },
            {"$group": {"_id": "$status", "cnt": {"$sum": 1}}},
        ]
        counts = {row["_id"]: int(row["cnt"]) for row in self.replies.aggregate(pipeline)}
        alive = counts.get("verified_alive", 0)
        shadow = counts.get("shadowbanned", 0)
        total = alive + shadow
        return {
            "alive": alive,
            "shadowbanned": shadow,
            "total": total,
            "survival_rate": (alive / total) if total > 0 else None,
        }

    def count_replies_by_status(self, source: str = "") -> Dict[str, int]:
        pipeline: List[Dict[str, Any]] = []
        if source:
            pipeline.append({"$match": {"source": str(source).strip().lower()}})
        pipeline.append({"$group": {"_id": "$status", "cnt": {"$sum": 1}}})
        return {str(row["_id"]): int(row["cnt"]) for row in self.replies.aggregate(pipeline)}

    # ------------------------------------------------------------------
    # 5. 多平台账号台账与观测者日志（promo_accounts / promo_observer_logs）
    # ------------------------------------------------------------------
    def get_or_create_account(
        self,
        account_id: str,
        *,
        platform: str = "xiaohongshu",
        role: str = "poster",
        user_data_dir: str = "",
        enabled: bool = True,
        max_per_hour: Optional[int] = None,
        max_per_day: Optional[int] = None,
        min_interval_sec: Optional[int] = None,
    ) -> PromoAccountRecord:
        now = int(time.time())
        aid = str(account_id)
        on_insert = PromoAccountRecord(
            account_id=aid,
            platform=str(platform or "xiaohongshu").strip().lower(),
            role=str(role or "poster").strip(),
            user_data_dir=str(user_data_dir or "").strip(),
            enabled=bool(enabled),
            max_per_hour=max_per_hour,
            max_per_day=max_per_day,
            min_interval_sec=min_interval_sec,
            updated_at=now,
        ).to_dict()
        self.accounts.update_one({"account_id": aid}, {"$setOnInsert": on_insert}, upsert=True)
        return self.get_account(aid) or PromoAccountRecord.from_dict(on_insert)

    def get_account(self, account_id: str) -> Optional[PromoAccountRecord]:
        doc = self.accounts.find_one({"account_id": str(account_id)}, {"_id": 0})
        return PromoAccountRecord.from_dict(doc) if doc else None

    def update_account(self, account_id: str, **fields: Any) -> PromoAccountRecord:
        now = int(time.time())
        clean = {k: v for k, v in fields.items() if k != "_id"}
        clean["updated_at"] = now
        self.accounts.update_one({"account_id": str(account_id)}, {"$set": clean})
        return self.get_account(account_id) or self.get_or_create_account(account_id)

    def list_accounts(self, *, platform: str = "", role: str = "") -> List[PromoAccountRecord]:
        query: Dict[str, Any] = {}
        if platform:
            query["platform"] = str(platform).strip().lower()
        if role:
            query["role"] = str(role).strip()
        cursor = self.accounts.find(query, {"_id": 0}).sort([("platform", ASCENDING), ("updated_at", DESCENDING)])
        return [PromoAccountRecord.from_dict(d) for d in cursor]

    def append_observer_log(
        self,
        *,
        platform: str,
        account_id: str,
        event_type: str,
        severity: str,
        message: str,
        post_key: str = "",
        reply_id: str = "",
        detail: Optional[Dict[str, Any]] = None,
        ts: Optional[int] = None,
    ) -> str:
        event_id = f"ev_{uuid.uuid4().hex[:12]}"
        event_ts = int(ts if ts is not None else time.time())
        self.observer_logs.insert_one(
            {
                "event_id": event_id,
                "ts": event_ts,
                "platform": str(platform or "").strip().lower(),
                "account_id": str(account_id or "").strip(),
                "event_type": str(event_type or "").strip(),
                "severity": str(severity or "info").strip(),
                "post_key": str(post_key or "").strip(),
                "reply_id": str(reply_id or "").strip(),
                "message": str(message or "").strip(),
                "detail": dict(detail or {}),
            }
        )
        return event_id

    def list_observer_logs(
        self,
        *,
        limit: int = 20,
        platform: str = "",
        account_id: str = "",
        severity_in: Optional[Sequence[str]] = None,
    ) -> List[Dict[str, Any]]:
        query: Dict[str, Any] = {}
        if platform:
            query["platform"] = str(platform).strip().lower()
        if account_id:
            query["account_id"] = str(account_id).strip()
        if severity_in:
            query["severity"] = {"$in": list(severity_in)}
        cursor = self.observer_logs.find(query, {"_id": 0}).sort([("ts", DESCENDING)]).limit(max(1, int(limit)))
        return list(cursor)
