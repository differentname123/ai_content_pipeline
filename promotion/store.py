# -*- coding: utf-8 -*-
"""
推广工作台极简 2 表仓储 (`promotion/store.py`)
==============================================
仅维护 2 张推广专属集合 + 统一账号冷却护栏：
1. `promo_items` : 待推广商品/服务选品库（`keywords` 由上游直接提供）
2. `promo_posts` : 一帖一行推广总台账（卡面筛选、决策留因、动作状态与一次性抽检可见性）

公共原帖库 `harvested_social_posts` 仅保留客观原帖与评论数据（通过
`HarvestedPostManager.upsert_posts` 非破坏性回写合并，绝不写入任何推广专属字段）。
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import shutil
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
import uuid

from pymongo import ASCENDING, DESCENDING, UpdateOne

from common.common_utils import PROJECT_ROOT, normalize_and_enrich_post_schema
from common.mongo_db.mongo_base import gen_db_object
from common.mongo_db.mongo_manager import HarvestedPostManager
from platforms.harvesters.base_harvester import NEW_HARVESTED_COLLECTION_NAME
from platforms.harvesters.runtime_guards import BurnerHealthGuard
from platforms.xhs_actions import to_standard_post
from promotion.config import CONSECUTIVE_FOLDED_LIMIT, RISK_COOLDOWN_SEC

DEFAULT_IMAGE_STORE_DIR = PROJECT_ROOT / "promotion" / "data" / "item_images"

_BJ_TZ = timezone(timedelta(hours=8))
_ACTIVE_ACTION_STATUSES = frozenset({"ready", "claimed", "sent"})


def create_promo_account_guard(
    state_filename: str = "xhs_promo_account_cooldowns.json",
    cooldown_seconds: int = RISK_COOLDOWN_SEC,
) -> BurnerHealthGuard:
    """为所有推广账号提供统一的持久化风控/掉线冷却护栏（不随重启或 Cookie mtime 自动解锁）。"""
    return BurnerHealthGuard(
        platform="xiaohongshu",
        state_filename=state_filename,
        session_dir=None,
        cooldown_seconds=max(300, int(cooldown_seconds)),
        auto_unlock_on_cookie_mtime=False,
    )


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
        cooldown_guard: Optional[BurnerHealthGuard] = None,
    ) -> None:
        self.db = db if db is not None else gen_db_object().db
        self.collection_prefix = str(collection_prefix or "promo_")
        self.raw_posts_name = str(posts_collection or NEW_HARVESTED_COLLECTION_NAME)
        self.raw_posts = self.db[self.raw_posts_name]
        self.items = self.db[f"{self.collection_prefix}items"]
        self.posts = self.db[f"{self.collection_prefix}posts"]
        self._harvest_mgr = HarvestedPostManager(_PyMongoDbAdapter(self.db), collection_name=self.raw_posts_name)
        self.cooldown_guard = cooldown_guard or create_promo_account_guard()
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
    # 2. 公共原帖库读写与台账去重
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

    def has_proactive_comment(self, post_key: str) -> bool:
        """只要任意账号已占坑(claimed)或已发出(sent)主动评论，全系统不再对该帖主动评论。"""
        doc = self.get_promo_post(post_key)
        if not doc:
            return False
        for act in doc.get("actions") or []:
            if not isinstance(act, dict):
                continue
            if not str(act.get("parent_action_id") or "").strip() and act.get("status") in ("claimed", "sent"):
                return True
        return False

    def should_skip_card(
        self,
        post_key: str,
        current_comment_count: int = 0,
        *,
        incremental_min_delta: int = 5,
    ) -> Tuple[bool, str]:
        if self.has_proactive_comment(post_key):
            return True, "已有主动评论记录"
        doc = self.get_promo_post(post_key)
        if doc is None:
            return False, ""
        if doc.get("card_screen_passed") is False:
            return True, "卡面历史判定无潜力"
        if doc.get("scan_status") == "skipped":
            prev_cnt = int(doc.get("comments_count_at_scan") or 0)
            if int(current_comment_count or 0) - prev_cnt < max(1, int(incremental_min_delta)):
                return True, "此前已跳过且评论无显著增量"
        return False, ""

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

    def save_note_detail_to_raw_posts(
        self,
        raw_note: Dict[str, Any],
        *,
        search_keywords: Sequence[str] = (),
        source: str = "xiaohongshu",
    ) -> bool:
        """将点开弹窗读到的完整正文与评论非破坏性写入公共原帖库。"""
        if not isinstance(raw_note, dict):
            return False
        nid = str(raw_note.get("note_id") or "").strip()
        if not nid:
            return False
        src = str(source or "xiaohongshu").strip().lower()
        payload = dict(raw_note)
        payload["detail_fetched"] = True
        std = normalize_and_enrich_post_schema(
            to_standard_post(
                payload,
                search_keywords=list(search_keywords or ()),
                sub_source_id=src,
                sub_source_name="小红书" if src == "xiaohongshu" else src,
            ),
            download_media=False,
        )
        res = self._harvest_mgr.upsert_posts([std])
        return bool(res and int(res.get("total") or 0) > 0)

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
        if not has_prior_valid:
            if not passed:
                sets["scan_status"] = "skipped"
                sets["scan_note"] = clean_reason or "卡面预筛过滤"
            elif existing.get("scan_status") != "matched":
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

    # ------------------------------------------------------------------
    # 3. 发评占坑（领即不可逆）与跳过留因
    # ------------------------------------------------------------------
    def claim_proactive_action(
        self,
        post_meta: Dict[str, Any],
        action_dict: Dict[str, Any],
        account_id: str,
        *,
        comments_count: int = 0,
        decision_logs: Sequence[Dict[str, Any]] = (),
        skipped_target_ids: Sequence[str] = (),
        scan_note: str = "",
        now_ts: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """发送主动评论前立即锁定为 `claimed`；若该帖已被任何账号占坑或发出则返回 `None`。"""
        now = int(now_ts if now_ts is not None else time.time())
        pk, existing = self._ensure_post_skeleton(post_meta, now)
        if self.has_proactive_comment(pk):
            return None

        act = make_action(
            **{
                **dict(action_dict),
                "parent_action_id": "",
                "status": "claimed",
                "sent_by_account": str(account_id),
                "created_at": now,
                "updated_at": now,
            }
        )
        sets: Dict[str, Any] = {
            "scan_status": "matched",
            "scan_note": str(scan_note or act.get("reason") or "已锁定待发"),
            "comments_count_at_scan": max(int(comments_count or 0), int(existing.get("comments_count_at_scan") or 0)),
            "updated_at": now,
        }
        if post_meta.get("post_url"):
            sets["post_url"] = str(post_meta["post_url"])
        if post_meta.get("post_title"):
            sets["post_title"] = str(post_meta["post_title"])
        if post_meta.get("platform_extra"):
            sets["platform_extra"] = dict(post_meta["platform_extra"])

        push_ops: Dict[str, Any] = {"actions": act}
        clean_logs = [dict(lg) for lg in decision_logs if isinstance(lg, dict)]
        if clean_logs:
            push_ops["decision_logs"] = {"$each": clean_logs}

        upd: Dict[str, Any] = {"$set": sets, "$push": push_ops}
        clean_skips = clean_str_list(skipped_target_ids)
        if clean_skips:
            upd["$addToSet"] = {"skipped_target_ids": {"$each": clean_skips}}

        res = self.posts.update_one(
            {
                "post_key": pk,
                "actions": {"$not": {"$elemMatch": {"parent_action_id": "", "status": {"$in": ["claimed", "sent"]}}}},
            },
            upd,
        )
        return act if res.matched_count > 0 else None

    def record_post_skipped(
        self,
        post_meta: Dict[str, Any],
        *,
        comments_count: int = 0,
        reason: str = "",
        skipped_target_ids: Sequence[str] = (),
        decision_logs: Sequence[Dict[str, Any]] = (),
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        pk, existing = self._ensure_post_skeleton(post_meta, now)
        has_valid = any(a.get("status") in ("claimed", "sent") for a in (existing.get("actions") or []))
        sets: Dict[str, Any] = {
            "scan_status": "matched" if has_valid else "skipped",
            "scan_note": str(reason or "暂不评论"),
            "comments_count_at_scan": max(int(comments_count or 0), int(existing.get("comments_count_at_scan") or 0)),
            "updated_at": now,
        }
        if post_meta.get("post_url"):
            sets["post_url"] = str(post_meta["post_url"])
        if post_meta.get("post_title"):
            sets["post_title"] = str(post_meta["post_title"])

        upd: Dict[str, Any] = {"$set": sets}
        clean_logs = [dict(lg) for lg in decision_logs if isinstance(lg, dict)]
        if clean_logs:
            upd["$push"] = {"decision_logs": {"$each": clean_logs}}
        clean_skips = clean_str_list(skipped_target_ids)
        if clean_skips:
            upd["$addToSet"] = {"skipped_target_ids": {"$each": clean_skips}}
        self.posts.update_one({"post_key": pk}, upd)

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

    def get_recent_template_usage(self, *, source: str = "", limit_posts: int = 100) -> Dict[str, int]:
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
    # 4. 通知追问匹配与记录
    # ------------------------------------------------------------------
    def count_sent_actions_by_account(self, account_id: str, *, source: str = "xiaohongshu") -> int:
        src = str(source or "xiaohongshu").strip().lower()
        aid = str(account_id or "").strip()
        if not aid:
            return 0
        cnt = 0
        for doc in self.posts.find({"source": src, "actions.sent_by_account": aid}, {"_id": 0, "actions": 1}):
            for act in doc.get("actions") or []:
                if act.get("sent_by_account") == aid and act.get("status") == "sent":
                    cnt += 1
        return cnt

    def find_parent_action_by_comment_id(
        self,
        account_id: str,
        sent_comment_id: str,
        *,
        source: str = "xiaohongshu",
    ) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
        src = str(source or "xiaohongshu").strip().lower()
        aid = str(account_id or "").strip()
        scid = str(sent_comment_id or "").strip()
        if not aid or not scid:
            return None
        doc = self.posts.find_one(
            {
                "source": src,
                "actions": {"$elemMatch": {"sent_by_account": aid, "sent_comment_id": scid, "status": "sent"}},
            },
            {"_id": 0},
        )
        if not doc:
            return None
        for act in doc.get("actions") or []:
            if act.get("sent_by_account") == aid and act.get("sent_comment_id") == scid and act.get("status") == "sent":
                return doc, act
        return None

    def is_followup_handled(self, post_key: str, reply_comment_id: str) -> bool:
        cid = str(reply_comment_id or "").strip()
        if not cid:
            return True
        doc = self.get_promo_post(post_key)
        if not doc:
            return False
        if cid in set(doc.get("followup_handled_ids") or []):
            return True
        for act in doc.get("actions") or []:
            if act.get("target_comment_id") == cid and act.get("status") in ("claimed", "sent"):
                return True
        return False

    def claim_followup_action(
        self,
        post_key: str,
        *,
        handled_comment_id: str,
        action_dict: Dict[str, Any],
        account_id: str,
        decision_log: Optional[Dict[str, Any]] = None,
        now_ts: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        now = int(now_ts if now_ts is not None else time.time())
        pk = str(post_key).strip()
        cid = str(handled_comment_id or "").strip()
        if not cid or self.is_followup_handled(pk, cid):
            return None

        act = make_action(
            **{
                **dict(action_dict),
                "target_type": "comment",
                "target_comment_id": cid,
                "status": "claimed",
                "sent_by_account": str(account_id),
                "created_at": now,
                "updated_at": now,
            }
        )
        push_ops: Dict[str, Any] = {"actions": act}
        if decision_log:
            push_ops["decision_logs"] = dict(decision_log)

        res = self.posts.update_one(
            {"post_key": pk, "followup_handled_ids": {"$ne": cid}},
            {
                "$set": {"scan_status": "matched", "updated_at": now},
                "$addToSet": {"followup_handled_ids": cid},
                "$push": push_ops,
            },
        )
        return act if res.matched_count > 0 else None

    def record_followup_skipped(
        self,
        post_key: str,
        *,
        handled_comment_id: str,
        decision_log: Optional[Dict[str, Any]] = None,
        now_ts: Optional[int] = None,
    ) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        cid = str(handled_comment_id or "").strip()
        if not cid:
            return
        upd: Dict[str, Any] = {
            "$set": {"updated_at": now},
            "$addToSet": {"followup_handled_ids": cid},
        }
        if decision_log:
            upd["$push"] = {"decision_logs": dict(decision_log)}
        self.posts.update_one({"post_key": str(post_key).strip()}, upd)

    # ------------------------------------------------------------------
    # 5. 他号一次性抽检读写（每条一生只查 1 次）
    # ------------------------------------------------------------------
    def find_actions_to_verify_once(
        self,
        verifier_account_id: str,
        *,
        source: str = "xiaohongshu",
        min_age_sec: int = 1800,
        limit: int = 3,
        now_ts: Optional[int] = None,
    ) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        now = int(now_ts if now_ts is not None else time.time())
        cutoff = now - max(0, int(min_age_sec))
        src = str(source or "xiaohongshu").strip().lower()
        verifier = str(verifier_account_id or "").strip()
        rows: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []

        for doc in self.posts.find({"source": src, "actions.status": "sent", "actions.visibility": "unchecked"}, {"_id": 0}):
            for act in doc.get("actions") or []:
                if act.get("status") != "sent":
                    continue
                if (act.get("visibility") or "unchecked") != "unchecked":
                    continue
                sender = str(act.get("sent_by_account") or "").strip()
                if sender == verifier:
                    continue
                sent_ts = int(act.get("sent_at") or 0)
                if sent_ts <= 0 or sent_ts > cutoff:
                    continue
                rows.append((doc, act))

        rows.sort(key=lambda pair: int(pair[1].get("sent_at") or 0))
        max_n = max(0, int(limit or 0))
        return rows[:max_n] if max_n > 0 else rows

    def save_verify_result(
        self,
        post_key: str,
        action_id: str,
        *,
        verdict: str,
        likes: int = 0,
        error_message: str = "",
        now_ts: Optional[int] = None,
    ) -> str:
        now = int(now_ts if now_ts is not None else time.time())
        if verdict == "visible":
            new_vis, err_msg = "visible", ""
        elif verdict == "not_visible":
            new_vis = "folded"
            err_msg = str(error_message or "他号抽检未找到评论（已折叠或删除）")
        else:
            new_vis = "inconclusive"
            err_msg = str(error_message or "抽检未决")

        sets: Dict[str, Any] = {
            "actions.$.visibility": new_vis,
            "actions.$.checked_at": now,
            "actions.$.likes": max(0, int(likes or 0)),
            "actions.$.error_message": err_msg,
            "actions.$.updated_at": now,
            "updated_at": now,
        }
        self.posts.update_one({"post_key": str(post_key), "actions.action_id": str(action_id)}, {"$set": sets})
        return new_vis

    # ------------------------------------------------------------------
    # 6. 统一账号风控冷却与资格检查
    # ------------------------------------------------------------------
    def mark_account_cooldown(
        self,
        account_id: str,
        reason: str,
        *,
        status: str = "risk",
        cooldown_sec: Optional[int] = None,
    ) -> Dict[str, Any]:
        return self.cooldown_guard.mark_cooldown(
            account_id,
            reason=reason,
            channel="推广",
            status=status,
            cooldown_sec=cooldown_sec,
        )

    def clear_account_cooldown(self, account_id: str) -> None:
        self.cooldown_guard.mark_healthy(account_id)

    def get_account_cooldown(self, account_id: str) -> Tuple[bool, int, str]:
        return self.cooldown_guard.check_cooldown(account_id)

    def check_account_available(
        self,
        account: Dict[str, Any],
        *,
        consecutive_folded_limit: int = CONSECUTIVE_FOLDED_LIMIT,
        daily_limit: int = 0,
        now_ts: Optional[int] = None,
        require_comment_quota: bool = True,
    ) -> Dict[str, Any]:
        now = int(now_ts if now_ts is not None else time.time())
        plat = str(account.get("platform") or "xiaohongshu").strip().lower()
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

        in_cd, left_sec, cd_reason = self.get_account_cooldown(aid)

        if not bool(account.get("enabled", True)):
            return {
                "account_id": aid,
                "platform": plat,
                "allowed": False,
                "state": "disabled",
                "reason": "账号已在配置中停用",
                "posts_24h": posts_24h,
                "recent_folded_streak": folded_streak,
                "cooldown_left_sec": left_sec,
            }

        if in_cd:
            return {
                "account_id": aid,
                "platform": plat,
                "allowed": False,
                "state": "risk_cooldown",
                "reason": f"风控/掉线冷却保护期（剩余 {left_sec // 60 + 1} 分钟）: {cd_reason}",
                "posts_24h": posts_24h,
                "recent_folded_streak": folded_streak,
                "cooldown_left_sec": left_sec,
            }

        if require_comment_quota:
            limit_n = max(1, int(consecutive_folded_limit))
            if folded_streak >= limit_n:
                return {
                    "account_id": aid,
                    "platform": plat,
                    "allowed": False,
                    "state": "folded_paused",
                    "reason": f"最近连续 {folded_streak} 条评论被折叠，已暂停该账号发评",
                    "posts_24h": posts_24h,
                    "recent_folded_streak": folded_streak,
                    "cooldown_left_sec": 0,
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
                    "cooldown_left_sec": 0,
                }

        return {
            "account_id": aid,
            "platform": plat,
            "allowed": True,
            "state": "available",
            "reason": "账号可用",
            "posts_24h": posts_24h,
            "recent_folded_streak": folded_streak,
            "cooldown_left_sec": 0,
        }

    # ------------------------------------------------------------------
    # 7. 总览报告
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

            for act in doc.get("actions") or []:
                st = act.get("status") or "ready"
                action_status_counts[st] = action_status_counts.get(st, 0) + 1
                if st == "sent":
                    vis = act.get("visibility") or "unchecked"
                    visibility_counts[vis] = visibility_counts.get(vis, 0) + 1

        account_statuses = [
            self.check_account_available(
                acc,
                consecutive_folded_limit=consecutive_folded_limit,
                daily_limit=daily_limit,
                now_ts=now,
                require_comment_quota=True,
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
            "accounts": account_statuses,
        }
