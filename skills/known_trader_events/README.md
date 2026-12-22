# 专项找料模块：`known_trader_events`（中文币圈知名交易员与实盘大事件）

> 公共内容生成与盲评规范统一遵循 [`CONTENT_CREATION_GUIDE.md`](../../CONTENT_CREATION_GUIDE.md)，本文只记录本模块的选料边界与保留资产。

---

## 一、模块定位与已验证选料边界

- **职责**：只读扫描 `social_media_posts` 中的币安/OKX 原始带图帖，筛出中文币圈知名交易员或自带硬身份/硬体量标签的实盘与带单大事件，并将讲同一件事的多条原帖归并为「主帖 + 关联补充帖」，交给下游公共内容生成流程（没好料输出 `0` 条，不凑数）。
- **已验证的币圈交易员选料范围**（基于自家账号 185 条真实成熟帖的无偏统计，`p = 2.39 × 10⁻⁷`）：
  - **高稳态优先区**（正常时段 `<1k` 扑街率仅 `6.1%`）：中文圈熟脸交易员 IP 事件、自带硬身份标签（实盘榜单、跟单规模、人设反差）的实盘/带单事件；
  - **优先避开区**：冷门英文或纯匿名链上地址（中文受众无认知）、全网刷烂的宏观名人二手新闻、散户打卡广告、第一人称冒充他人；
  - **不预设形式死规**：字数、图数、emoji、固定反转句式在选对事件内均未证明有效，不写入硬门槛。

---

## 二、保留的可用资产（旧范式单写手与跨素材评测文件已全部清理）

- [`find_trader_events.py`](./find_trader_events.py)：找料、图文核验与同事件多帖归并主脚本（连续实测 `0` 掺水、`0` 重复；天然产出同事件的 `primary_post` 与 `related_posts`，可直接支持多源素材聚合）。
- [`prompts/event_text_recall.txt`](./prompts/event_text_recall.txt)：纯文本初筛提示词。
- [`prompts/event_image_verify.txt`](./prompts/event_image_verify.txt)：图文联合核验提示词。
- [`prompts/event_dedup_merge.txt`](./prompts/event_dedup_merge.txt)：同事件多帖归并去重提示词。

> 说明：旧阶段的单个写手草稿、跨事件历史爆款评测集、旧版二选一裁判及配套审校页已全部清理；后续内容创作与盲评按 [`CONTENT_CREATION_GUIDE.md`](../../CONTENT_CREATION_GUIDE.md) 的公共内容生成新规范从简新建。
