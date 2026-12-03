# -*- coding: utf-8 -*-
"""
小红书 (Xiaohongshu) 平台采集与差异抹平适配器 (`platforms/harvesters/xiaohongshu_harvester.py`)
============================================================================================
职责说明：
1. 继承 `BasePlatformHarvester`，复用 `platforms/xhs_actions.py` 执行真实浏览器探索推荐流与关键词搜索；
2. 将原生笔记摘要、完整详情、真实发布时间（由 `.bottom-container .date` 换算）、IP 归属地、
   `xsec_token` 及一二级评论树抹平并写入 `harvested_social_posts` 统一标准 Schema；
3. 受 `BurnerHealthGuard`（6 小时冷却 + Cookie 指纹自愈）与 `assert_not_x_myself_dir` 隔离守卫保护；
4. 2026-12 实测结论：小红书网页端无官方免登“热榜”，未登录跳转国际版 `rednote.com` 且 `-101` 拦截，
   故发现页推荐流需小号会话支持，默认在广谱新闻守护中关闭、按需由关键词深挖或显式开启调度。
"""
import logging
from typing import Any, Dict, List, Optional

from common.common_utils import (
    PLATFORM_XIAOHONGSHU,
    resolve_session_dir,
    safe_int,
)
from common.post_utils import assert_not_x_myself_dir
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.runtime_guards import BurnerHealthGuard
from platforms.xhs_actions import XhsClient, to_standard_post

logger = logging.getLogger(__name__)

BURNER_COOLDOWN_SECONDS = 6 * 3600


class XiaohongshuHarvester(BasePlatformHarvester):
    """小红书 (Xiaohongshu) 统一采集适配器。"""

    SOURCE_NAME = PLATFORM_XIAOHONGSHU

    def __init__(
        self,
        *,
        burner_user_data_dir: Optional[str] = None,
        client: Optional[XhsClient] = None,
        health_guard: Optional[BurnerHealthGuard] = None,
    ) -> None:
        super().__init__(proxies={})
        raw_dir = burner_user_data_dir or resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull")
        self.burner_user_data_dir = str(raw_dir or "").strip()
        assert_not_x_myself_dir(self.burner_user_data_dir, context="xiaohongshu_harvester")

        self.client = client or XhsClient()
        self.health_guard = health_guard or BurnerHealthGuard(
            platform=PLATFORM_XIAOHONGSHU,
            state_filename="xhs_burner_health_state.json",
            session_dir=self.burner_user_data_dir,
            cooldown_seconds=BURNER_COOLDOWN_SECONDS,
        )
        self.account_key = "xhs_pull"
        self.burner_account_summary = f"专用拉取号({self.burner_user_data_dir})"

    def _check_account_ready(self, channel: str) -> bool:
        if not self.burner_user_data_dir:
            self.record_health_issue(
                code="XHS_NO_SESSION_DIR",
                message="未配置小红书拉取账号目录 (xhs_pull_browser_session_dir)",
                level="critical",
                channel=channel,
            )
            self.burner_account_summary = "未配置拉取账号目录"
            logger.warning(f"[小红书采集/{channel}] ❌ 未配置拉取账号目录 (xhs_pull_browser_session_dir)")
            return False

        in_cooldown, left_sec, reason = self.health_guard.check_cooldown(self.account_key)
        if in_cooldown:
            msg = f"小红书拉取小号处于冷却保护期（剩余 {left_sec // 60 + 1} 分钟）: {reason}"
            self.record_health_issue(
                code="XHS_BURNER_COOLDOWN",
                message=msg,
                level="warning",
                channel=channel,
            )
            self.burner_account_summary = f"冷却中({left_sec // 60 + 1}m): {reason}"
            logger.warning(f"[小红书采集/{channel}] ⏸ {msg}")
            return False
        return True

    def _handle_failure(self, channel: str, res: Dict[str, Any]) -> None:
        err_code = str(res.get("error_code") or "XHS_ERROR")
        msg = str(res.get("message") or "小红书接口异常")
        is_risk = bool(res.get("is_risk_blocked")) or err_code == "RISK_CONTROL_BLOCKED"
        is_offline = bool(res.get("is_offline")) or err_code == "ACCOUNT_OFFLINE"

        if is_risk or is_offline:
            self.health_guard.mark_cooldown(
                self.account_key,
                reason=f"{err_code}: {msg[:120]}",
                channel=channel,
                status="risk" if is_risk else "offline",
                cooldown_sec=BURNER_COOLDOWN_SECONDS,
            )
            self.burner_account_summary = f"已冷却({err_code})"

        logger.warning(f"[小红书采集/{channel}] ⚠️ 请求失败 [{err_code}]: {msg}")
        self.record_health_issue(
            code=err_code,
            message=msg,
            level="critical" if (is_risk or is_offline) else "warning",
            channel=channel,
        )

    def _enrich_cards_to_standard_posts(
        self,
        raw_cards: List[Dict[str, Any]],
        *,
        search_keywords: Optional[List[str]] = None,
        sub_source_id: str = "xiaohongshu",
        sub_source_name: str = "小红书",
        fetch_details: bool = True,
        fetch_comments: bool = True,
        max_comments: int = 20,
        download_media: bool = False,
        headless: bool = True,
        existing_config: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        if not raw_cards:
            return []

        if not fetch_details:
            std_posts = [
                to_standard_post(
                    c,
                    search_keywords=search_keywords,
                    sub_source_id=sub_source_id,
                    sub_source_name=sub_source_name,
                )
                for c in raw_cards
            ]
            if existing_config:
                std_posts = self.apply_existing_post_cache(std_posts, existing_config)
            return self.normalize_batch(std_posts, download_media=download_media)

        # 若外部传入了鲜活缓存检查配置，先按摘要做库内刷新冷却过滤，避免无意义复打开老帖详情页
        cards_to_fetch = list(raw_cards)
        if existing_config and callable(existing_config.get("_existing_lookup")):
            pre_std = [
                to_standard_post(
                    c,
                    search_keywords=search_keywords,
                    sub_source_id=sub_source_id,
                    sub_source_name=sub_source_name,
                )
                for c in cards_to_fetch
            ]
            need_refresh = self.apply_existing_post_cache(pre_std, existing_config)
            keep_ids = {str(p.get("post_id") or "") for p in need_refresh}
            cards_to_fetch = [c for c in cards_to_fetch if str(c.get("note_id") or "") in keep_ids]
            if not cards_to_fetch:
                return []

        det_results = self.client.get_note_details_batch(
            cards_to_fetch,
            self.burner_user_data_dir,
            fetch_comments=fetch_comments,
            max_comments=max(1, int(max_comments)),
            headless=headless,
        )
        return self._detail_results_to_standard_posts(
            det_results,
            len(cards_to_fetch),
            search_keywords=search_keywords,
            sub_source_id=sub_source_id,
            sub_source_name=sub_source_name,
            download_media=download_media,
        )

    def _detail_results_to_standard_posts(
        self,
        det_results: List[Dict[str, Any]],
        expected_count: int,
        *,
        search_keywords: Optional[List[str]] = None,
        sub_source_id: str = "xiaohongshu",
        sub_source_name: str = "小红书",
        download_media: bool = False,
    ) -> List[Dict[str, Any]]:
        std_posts: List[Dict[str, Any]] = []
        for det in det_results:
            if not det.get("ok") or not isinstance(det.get("detail"), dict):
                if det.get("is_risk_blocked") or det.get("is_offline"):
                    self._handle_failure("详情补全", det)
                    break
                continue
            std_posts.append(
                to_standard_post(
                    det["detail"],
                    search_keywords=search_keywords,
                    sub_source_id=sub_source_id,
                    sub_source_name=sub_source_name,
                )
            )

        if expected_count > 0 and not std_posts and not any(
            x.get("code") in ("RISK_CONTROL_BLOCKED", "ACCOUNT_OFFLINE") for x in self.health_issues
        ):
            self.record_health_issue(
                code="XHS_DETAIL_ALL_FAILED",
                message=f"拉取到 {expected_count} 条小红书卡片，但详情页全部解析失败",
                level="warning",
                channel="详情补全",
            )

        if not std_posts:
            return []
        return self.normalize_batch(std_posts, download_media=download_media)

    def fetch_hot_or_recommended(
        self,
        count: int = 20,
        *,
        fetch_details: bool = True,
        fetch_comments: bool = True,
        max_comments: int = 15,
        download_media: bool = False,
        headless: bool = True,
        existing_config: Optional[Dict[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Dict[str, Any]]:
        """原语 1：拉取小红书发现页（/explore）算法推荐流（实测网页端无官方排行榜）。"""
        if not self._check_account_ready("发现页推荐"):
            return []

        # 【保留过滤原因说明】单轮发现页推荐流限制在 count（上限 40）以内，避免大批量逐帖打开详情触发滑块。
        eff_count = max(1, min(40, int(count or 20)))
        res = self.client.fetch_explore_feed(
            self.burner_user_data_dir,
            limit=eff_count,
            headless=headless,
        )
        self.last_channel_stats["发现页推荐"] = len(res.get("items") or []) if res.get("ok") else 0
        if not res.get("ok"):
            self._handle_failure("发现页推荐", res)
            return []

        posts = self._enrich_cards_to_standard_posts(
            res.get("items") or [],
            sub_source_id="xiaohongshu_explore",
            sub_source_name="小红书发现页",
            fetch_details=fetch_details,
            fetch_comments=fetch_comments,
            max_comments=max_comments,
            download_media=download_media,
            headless=headless,
            existing_config=existing_config,
        )
        if posts:
            self.health_guard.mark_healthy(self.account_key)
        return posts

    def search_or_topic_posts(
        self,
        query: str,
        count: int = 20,
        *,
        hours_back: int = 0,
        fetch_comments: bool = True,
        max_comments: int = 20,
        fetch_external_links: bool = False,
        download_media: bool = False,
        headless: bool = True,
        sort: str = "general",
        note_type: str = "all",
        card_selector: Optional[Any] = None,
        **kwargs: Any,
    ) -> List[Dict[str, Any]]:
        """原语 3：按 `|` 分隔的多关键词或单个关键词搜索小红书笔记、详情与评论区。"""
        self.reset_health_state()
        raw_queries = [q.strip() for q in str(query or "").split("|") if q.strip()]
        if not raw_queries:
            return []
        if not self._check_account_ready("关键词搜索"):
            return []

        per_kw_limit = max(1, int(count or 10))
        logger.info(
            f"[小红书采集] 开始单会话批量关键词搜索与详情抓取 | 共 {len(raw_queries)} 个词: {raw_queries} "
            f"| 每词条数: {per_kw_limit} | 排序: {sort} | 评论停滚目标: {max_comments} | 无头: {headless}"
        )

        batch_res = self.client.search_notes_batch(
            raw_queries,
            self.burner_user_data_dir,
            limit=per_kw_limit,
            sort=sort,
            note_type=note_type,
            fetch_details=True,
            fetch_comments=fetch_comments,
            max_comments=max(1, int(max_comments)),
            headless=headless,
            card_selector=card_selector,
        )

        keyword_results = list(batch_res.get("keyword_results") or [])
        for res in keyword_results:
            kw_label = str(res.get("keyword") or "")
            hits = res.get("items") or [] if res.get("ok") else []
            if kw_label:
                self.last_channel_stats[f"搜索:{kw_label}"] = len(hits)
            if not res.get("ok"):
                self._handle_failure(f"搜索:{kw_label or '关键词'}", res)

        if not keyword_results and not batch_res.get("ok"):
            self._handle_failure("关键词搜索", batch_res)
            return []
        if batch_res.get("is_risk_blocked") or batch_res.get("is_offline"):
            return []

        merged_cards = list(batch_res.get("merged_cards") or [])
        selected_cards = list(batch_res["selected_cards"]) if "selected_cards" in batch_res else merged_cards
        kw_by_note_id = dict(batch_res.get("kw_by_note_id") or {})
        if not merged_cards:
            logger.warning("[小红书采集] 本轮关键词搜索未命中任何有效笔记")
            return []
        if card_selector is not None and not selected_cards:
            logger.info("[小红书采集] 本轮卡面预筛后无需新拉详情（0 篇待拉）")
            self.health_guard.mark_healthy(self.account_key)
            return []

        detail_results = list(batch_res.get("detail_results") or [])
        posts = self._detail_results_to_standard_posts(
            detail_results,
            len(selected_cards),
            sub_source_id="xiaohongshu",
            sub_source_name="小红书",
            download_media=download_media,
        )
        for p in posts:
            pid = str(p.get("post_id") or "")
            pextra = p.setdefault("metadata", {}).setdefault("platform_extra", {})
            pextra["search_keywords"] = kw_by_note_id.get(pid, raw_queries)

        if posts:
            self.health_guard.mark_healthy(self.account_key)
        self.audit_posts_quality(
            posts,
            scene="search",
            expect_comments=fetch_comments,
            expect_media_download=download_media,
        )
        logger.info(f"[小红书采集] 本轮关键词搜索结束 | 成功规范化入库候选: {len(posts)}/{len(selected_cards)} 篇")
        return posts

    def fetch_post_comments(
        self,
        post_id: str,
        max_comments: int = 20,
        *,
        note_url: str = "",
        headless: bool = True,
        **kwargs: Any,
    ) -> List[Dict[str, Any]]:
        """原语 4：拉取单条小红书笔记的前排主评论与楼中楼回复。"""
        if not self._check_account_ready("单帖补评"):
            return []
        target = note_url or post_id
        res = self.client.get_note_detail(
            target,
            self.burner_user_data_dir,
            fetch_comments=True,
            max_comments=max(1, int(max_comments)),
            headless=headless,
        )
        if not res.get("ok") or not isinstance(res.get("detail"), dict):
            self._handle_failure("单帖补评", res)
            return []
        return self.normalize_comments(res["detail"].get("comments") or [], parent_post_id=str(post_id))

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """按标准调度配置执行单轮小红书采集（发现页推荐 + 可选预设关键词）。"""
        cfg = dict(config or {})
        self.reset_health_state()
        self.last_channel_stats = {}

        if cfg.get("burner_user_data_dir"):
            self.burner_user_data_dir = str(cfg["burner_user_data_dir"]).strip()
            assert_not_x_myself_dir(self.burner_user_data_dir, context="xiaohongshu_harvest")
            self.burner_account_summary = f"专用拉取号({self.burner_user_data_dir})"

        download_media = bool(cfg.get("download_media", False))
        fetch_comments = bool(cfg.get("fetch_comments", True))
        max_comments = safe_int(cfg.get("max_comments"), 20)
        headless = bool(cfg.get("headless", True))

        by_post_id: Dict[str, Dict[str, Any]] = {}

        keywords = [str(k).strip() for k in (cfg.get("keywords") or []) if str(k).strip()]
        if keywords:
            kw_limit = safe_int(cfg.get("per_keyword_limit"), 5)
            kw_posts = self.search_or_topic_posts(
                "|".join(keywords),
                count=kw_limit,
                fetch_comments=fetch_comments,
                max_comments=max_comments,
                download_media=download_media,
                headless=headless,
            )
            for p in kw_posts:
                by_post_id[str(p.get("post_id") or "")] = p

        if bool(cfg.get("include_explore_feed", True)):
            exp_limit = safe_int(cfg.get("explore_limit"), 15)
            exp_posts = self.fetch_hot_or_recommended(
                count=exp_limit,
                fetch_details=True,
                fetch_comments=fetch_comments,
                max_comments=max_comments,
                download_media=download_media,
                headless=headless,
                existing_config=cfg,
            )
            for p in exp_posts:
                pid = str(p.get("post_id") or "")
                if pid and pid not in by_post_id:
                    by_post_id[pid] = p

        posts = [p for p in by_post_id.values() if self.is_valuable_post(p, cfg)]
        self.audit_posts_quality(
            posts,
            scene="harvest",
            expect_comments=fetch_comments,
            expect_media_download=download_media,
        )
        return posts
