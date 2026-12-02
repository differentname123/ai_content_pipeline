# -*- coding: utf-8 -*-
"""
Polymarket 全球预测市场实时赔率与突发验证适配器 (PolymarketHarvester)

设计说明：
- 100% 免登录直连官方公开 Gamma API (`https://gamma-api.polymarket.com/events`)，绕过网页端地区 451 限制；
- 如实记录 24 小时成交额 (`volume24hr`)、流动性 (`liquidity`) 与各子盘实时概率 (`outcomePrices`)，
  绝不虚构点赞/阅读量；
- 既可作为全球高焦点突发事件雷达，也可作为下游 AI 过滤器的假新闻验真锚点。
"""
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any, Dict, List, Optional

import requests

from common.common_utils import (
    PLATFORM_POLYMARKET,
    clean_post_text,
    safe_int,
)
from platforms.harvesters.base_harvester import BasePlatformHarvester
from platforms.harvesters.news_source_config import get_adapter_source_config

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 15
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)
GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"


def _parse_iso_ts(raw: Any) -> int:
    s = str(raw or "").strip()
    if not s:
        return 0
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return 0


def _parse_json_list(val: Any) -> List[Any]:
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            return []
    return []


def _format_market_odds(markets: List[Dict[str, Any]], max_items: int = 5) -> List[str]:
    ranked = sorted(
        [m for m in markets if isinstance(m, dict) and not m.get("closed", False)],
        key=lambda m: float(m.get("volume24hr") or 0.0),
        reverse=True,
    )
    if not ranked:
        ranked = [m for m in markets if isinstance(m, dict)]

    lines: List[str] = []
    for m in ranked[:max_items]:
        label = str(m.get("groupItemTitle") or m.get("question") or "").strip()
        outcomes = _parse_json_list(m.get("outcomes"))
        prices = _parse_json_list(m.get("outcomePrices"))
        odds_parts: List[str] = []
        for idx, out in enumerate(outcomes):
            if idx >= len(prices):
                break
            try:
                pct = float(prices[idx]) * 100.0
                odds_parts.append(f"{out}: {pct:.1f}%")
            except (TypeError, ValueError):
                continue
        vol = float(m.get("volume24hr") or 0.0)
        odds_str = " | ".join(odds_parts) if odds_parts else "暂无盘口报价"
        lines.append(f"- {label}: {odds_str} (24h成交 ${vol:,.0f})")
    return lines


class PolymarketHarvester(BasePlatformHarvester):
    """Polymarket 预测市场高成交热门事件适配器（100% 免登录、Gamma API）。"""

    SOURCE_NAME = PLATFORM_POLYMARKET

    def __init__(self, proxies: Optional[Dict[str, str]] = None):
        super().__init__(proxies=proxies)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": DEFAULT_UA})

    def _convert_event(self, ev: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        eid = str(ev.get("id") or "").strip()
        title = clean_post_text(str(ev.get("title") or ""))
        if not eid or not title:
            return None

        slug = str(ev.get("slug") or "").strip()
        desc = clean_post_text(str(ev.get("description") or ""))
        vol24h = float(ev.get("volume24hr") or 0.0)
        total_vol = float(ev.get("volume") or 0.0)
        liquidity = float(ev.get("liquidity") or 0.0)
        pub_ts = _parse_iso_ts(ev.get("updatedAt")) or _parse_iso_ts(ev.get("creationDate")) or _parse_iso_ts(ev.get("startDate")) or int(time.time())

        odds_lines = _format_market_odds(ev.get("markets") or [], max_items=5)
        body_parts = [
            f"【Polymarket 预测市场焦点 | 24h成交 ${vol24h:,.0f}】{title}",
        ]
        if odds_lines:
            body_parts.append("当前实时赔率:\n" + "\n".join(odds_lines))
        if desc:
            body_parts.append(f"结算规则与背景: {desc[:1200]}")
        body_text = "\n\n".join(body_parts).strip()

        imgs: List[str] = []
        for k in ("image", "icon"):
            u = str(ev.get(k) or "").strip()
            if u.startswith(("http://", "https://")) and not u.lower().endswith(".svg") and u not in imgs:
                imgs.append(u)
                break

        tags = [
            str(t.get("label") or t.get("slug") or "").strip()
            for t in (ev.get("tags") or [])
            if isinstance(t, dict) and (t.get("label") or t.get("slug"))
        ] or ["Polymarket", "PredictionMarket"]

        item = self.create_empty_post(card_type="BUZZ_LONG" if len(body_text) > 400 else "BUZZ_SHORT")
        item["post_id"] = f"pm_{eid}"
        item["publish_time"] = pub_ts
        item["author_id"] = "polymarket"
        item["author"].update({
            "username": "Polymarket",
            "author_name": "Polymarket",
            "is_verified": True,
        })
        item["content"].update({
            "title": title,
            "text_content": body_text,
            "hashtags": tags,
            "mentioned_coins": [],
        })
        item["media"].update({
            "images": imgs,
            "cover_image": imgs[0] if imgs else None,
        })
        item["metadata"].update({
            "url": f"https://polymarket.com/event/{slug}" if slug else "https://polymarket.com",
            "lang": "en",
        })
        item["metadata"]["platform_extra"].update({
            "sub_source_id": "gamma_events",
            "sub_source_name": "Polymarket 预测盘口",
            "category": "prediction",
            "volume_24h": round(vol24h, 2),
            "volume_total": round(total_vol, 2),
            "liquidity": round(liquidity, 2),
            "ticker": ev.get("ticker"),
            "market_count": len(ev.get("markets") or []),
        })
        return item

    def fetch_hot_or_recommended(
        self,
        count: int = 20,
        use_proxy: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        req_proxies = self.proxies if use_proxy else {}
        try:
            resp = self.session.get(
                GAMMA_EVENTS_URL,
                params={
                    "limit": min(max(1, count), 50),
                    "active": "true",
                    "closed": "false",
                    "order": "volume24hr",
                    "ascending": "false",
                },
                proxies=req_proxies,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code != 200:
                self.record_health_issue(
                    code=f"HTTP_{resp.status_code}",
                    message=f"Polymarket Gamma API 返回 HTTP {resp.status_code}",
                    level="warning",
                    channel="gamma_events",
                )
                return []
            data = resp.json()
        except Exception as e:
            self.record_health_issue(
                code="REQUEST_ERROR",
                message=f"Polymarket Gamma API 请求异常: {e}",
                level="warning",
                channel="gamma_events",
            )
            return []

        posts: List[Dict[str, Any]] = []
        for ev in data or []:
            if isinstance(ev, dict):
                item = self._convert_event(ev)
                if item and self.is_valuable_post(item):
                    posts.append(item)
        return posts[:count]

    def search_or_topic_posts(
        self,
        query: str,
        count: int = 10,
        download_media: bool = True,
        reset_health: bool = True,
        **kwargs,
    ) -> List[Dict[str, Any]]:
        if reset_health:
            self.reset_health_state()
        terms = [t.strip().lower() for t in str(query or "").replace("|", ",").split(",") if t.strip()]
        if not terms:
            return []
        cfg = get_adapter_source_config("polymarket")
        events = self.fetch_hot_or_recommended(count=50, use_proxy=bool(cfg.get("use_proxy", True)))
        matched = [
            p for p in events
            if any(term in str((p.get("content") or {}).get("text_content") or "").lower() for term in terms)
        ][:count]
        return self.normalize_batch(matched, download_media=download_media)

    def harvest(self, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        self.reset_health_state()
        cfg = get_adapter_source_config("polymarket", override_cfg=config)
        if not cfg.get("enabled", True):
            self.last_channel_stats = {}
            return []

        limit = safe_int(cfg.get("limit"), 20)
        use_proxy = bool(cfg.get("use_proxy", True))
        download_media = bool(cfg.get("download_media", True))

        posts = self.fetch_hot_or_recommended(count=limit, use_proxy=use_proxy)
        self.last_channel_stats = {"gamma_events": len(posts)}
        posts = self.apply_existing_post_cache(posts, cfg)
        final_posts = self.normalize_batch(posts, download_media=download_media) if posts else []
        self.audit_posts_quality(
            final_posts,
            scene="harvest",
            expect_comments=False,
            expect_media_download=download_media,
            max_fresh_age_hours=720,
        )
        return [p for p in final_posts if self.is_valuable_post(p, cfg)]
