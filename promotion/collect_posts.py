# -*- coding: utf-8 -*-
"""
模块二：独立定向内容拉取脚本 (`promotion/collect_posts.py`)
============================================================
职责彻底纯粹：
1. 若未显式指定关键词，自动从 `promo_items` 读取当前启用的推广商品关键词；
2. 直接调用主仓库统一拉取能力 `platforms.harvester_runner.harvest_by_keywords`，
   将拉回的帖子正文、真实发布时间、IP 归属地、xsec_token 及评论区
   全部按统一格式存入 `harvested_social_posts` 公共帖子库；
3. 本模块不生成回复，也不发评论，你随时可独立运行或由自己的定时程序调用。
"""
import json
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Sequence

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import resolve_session_dir
from platforms.harvester_runner import PLATFORM_HARVEST_CONFIGS, harvest_by_keywords
from promotion.item_manager import ItemManager
from promotion.store import PromoStore

# ==============================================================================
# 【运行配置区】直接修改下方变量后运行 `python promotion/collect_posts.py`
# ==============================================================================

# 要定向检索的平台列表（默认仅小红书；也可填入如 ["xiaohongshu", "reddit"]）
PLATFORMS: List[str] = ["xiaohongshu"]

# 若留空 []，则自动汇总 `promo_items` 中所有启用商品的 keywords
KEYWORDS: List[str] = []

# 每个平台本次最多返回条数
PER_PLATFORM_LIMIT = 5
MAX_COMMENTS_PER_POST = 20
DOWNLOAD_MEDIA = False
HEADLESS = True

# 专用拉取号目录（默认读取 config/config.json 中的 xhs_pull_browser_session_dir）
XHS_READER_USER_DATA_DIR = resolve_session_dir("xhs_pull_browser_session_dir", "xhs_pull")

# ==============================================================================


def collect_posts_for_items(
    store: PromoStore,
    *,
    platforms: Sequence[str] = ("xiaohongshu",),
    keywords: Optional[Sequence[str]] = None,
    item_ids: Optional[Sequence[str]] = None,
    per_platform_limit: int = 5,
    max_comments: int = 20,
    download_media: bool = False,
    headless: bool = True,
    xhs_reader_user_data_dir: str = "",
) -> Dict[str, Any]:
    """根据推广标的关键词调用主仓 `harvest_by_keywords` 拉取帖子并统一落入 `harvested_social_posts`。"""
    if keywords:
        target_kws = [str(k).strip() for k in keywords if str(k).strip()]
    else:
        pairs = ItemManager(store).collect_search_keywords(item_ids=item_ids)
        target_kws = [kw for kw, _ in pairs]

    if not target_kws:
        return {"ok": False, "message": "未找到可用于搜索的启用商品关键词，请先运行 select_items.py 添加商品"}

    p_cfgs = {k: dict(v) for k, v in PLATFORM_HARVEST_CONFIGS.items()}
    xhs_cfg = dict(p_cfgs.get("xiaohongshu") or {})
    if xhs_reader_user_data_dir:
        xhs_cfg["burner_user_data_dir"] = xhs_reader_user_data_dir
    xhs_cfg["max_comments"] = int(max_comments)
    xhs_cfg["headless"] = bool(headless)
    p_cfgs["xiaohongshu"] = xhs_cfg

    res = harvest_by_keywords(
        target_kws,
        platforms=list(platforms),
        per_platform_limit=max(1, int(per_platform_limit)),
        hours_back=0,
        fetch_comments=True,
        fetch_external_links=False,
        download_media=download_media,
        save_to_mongo=True,
        collection_name=store.raw_posts_name,
        platform_configs=p_cfgs,
    )
    res["ok"] = not bool(res.get("platform_errors"))
    return res


def main() -> int:
    with PromoStore() as store:
        res = collect_posts_for_items(
            store,
            platforms=PLATFORMS,
            keywords=KEYWORDS or None,
            per_platform_limit=PER_PLATFORM_LIMIT,
            max_comments=MAX_COMMENTS_PER_POST,
            download_media=DOWNLOAD_MEDIA,
            headless=HEADLESS,
            xhs_reader_user_data_dir=XHS_READER_USER_DATA_DIR,
        )
        # 打印摘要（省略完整帖子大文本保持清爽）
        brief = {k: v for k, v in res.items() if k != "posts"}
        print(json.dumps(brief, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
