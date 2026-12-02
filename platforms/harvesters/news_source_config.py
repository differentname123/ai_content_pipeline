# -*- coding: utf-8 -*-
"""
全领域突发新闻源声明式配置加载器 (`news_source_config.py`)

设计原则：
- 单一真源：所有 RSS 订阅、Telegram 公开频道、华尔街见闻通道、NewsNow 热榜 ID、
  Polymarket 与 TreeNews 配置统一托管于 `config/news_sources.json`；
- 增删零改代码：修改 JSON 中条目或切换 `"enabled": true/false` 即可动态生效；
- 允许调用方通过 `override_cfg` 传入字典按需覆盖任意配置字段。
"""
import copy
import json
from pathlib import Path
from typing import Any, Dict, Optional, Union

from common.common_utils import CONFIG_DIR

DEFAULT_NEWS_SOURCES_PATH: Path = CONFIG_DIR / "news_sources.json"


def load_news_sources_config(config_path: Optional[Union[str, Path]] = None) -> Dict[str, Any]:
    """读取 `config/news_sources.json`（或指定路径）并返回完整配置字典。"""
    target = Path(config_path) if config_path else DEFAULT_NEWS_SOURCES_PATH
    if not target.exists():
        return {}
    raw = json.loads(target.read_text(encoding="utf-8"))
    return raw if isinstance(raw, dict) else {}


def get_adapter_source_config(
    adapter_name: str,
    override_cfg: Optional[Dict[str, Any]] = None,
    config_path: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """
    获取指定适配器（`rss` / `telegram` / `wallstreetcn` / `newsnow` / `polymarket` / `treenews`）
    的有效运行配置；支持通过 `override_cfg` 进行局部覆盖。
    """
    override = dict(override_cfg or {})
    explicit_path = override.get("config_path") or config_path
    all_cfg = load_news_sources_config(explicit_path)
    base = copy.deepcopy(all_cfg.get(adapter_name) or {})
    if override:
        base.update(override)
    return base
