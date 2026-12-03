# 数据源采集期望与边界规格手册 (`DATA_SOURCE_EXPECTATIONS.md`)

> 本文档是全量采集层（`platforms/harvesters/` + `platforms/harvester_runner.py` + `config/news_sources.json`）的**统一需求契约与边界基准**。  
> 用途：明确**每个数据源希望拉回什么、受限条件是什么、哪些情况是故意不做（Non-Goals）**，便于长期无人值守运行后的对齐复盘，防止后续接手人误把“平台客观边界/刻意取舍”当成缺陷去过度修补。

---

## 一、全局统一契约与共性边界

### 1. 入库真源与幂等增量规则
- **目标集合**：MongoDB `crawler_data.harvested_social_posts`，唯一主键 `["source", "post_id"]`（[mongo_manager.py](./common/mongo_db/mongo_manager.py)）。
- **复抓不重复生行**：热榜/快讯同一条目在不同轮次重复命中时，不会新增文档，而是更新当前互动数据、保留首次发现时间 `first_seen_at`，并将增量快照追加进 `engagement_history`（上限 `MAX_HISTORY_SNAPSHOTS = 48` 条）计算蹿升速度指标（`likes_per_hour` / `viral_score`）。
- **子源统一归属字段**：所有入库文档均通过 `ensure_sub_source_extra()` 统一写入 `metadata.platform_extra.sub_source_id`、`sub_source_name`、`category`，语种保存在 `metadata.lang`（全系统**不做任何语种丢弃门槛**）。

### 2. 上游拉取层的共性「故意不做」事项
1. **不做按发布时间硬删旧帖**：默认 `hours_back=0` / `max_age_hours=0`，时效窗口过滤由下游流水线控制（[CORE_MODULE_RULES.md](./CORE_MODULE_RULES.md)）。
2. **不做主观热度/字数门槛过滤**：不在采集层设“至少 N 赞 / 至少 N 字”门槛；仅剔除“既无标题正文又无任何媒体”的 100% 空壳死帖与确定性垃圾噪声（并在代码处强制标注 `【保留过滤原因说明】`）。
3. **不无限翻页考古**：信息流/社媒/快讯均为每轮**固定顶部窗口切片 + 分频高频轮询**，确保单轮耗时与风控可预期。
4. **不下载视频二进制文件**：含视频帖仅保留封面图、`video_url` 与时长元数据，跳过 `.mp4` 原文件落盘（节省带宽与磁盘）。
5. **不做跨源语义去重**：同一条突发新闻若同时被 `wallstreetcn`、`telegram`、`treenews`、`x` 抓到，属于**多源互证与首报速度比对基准**，均按各自 `source` 独立保留。
6. **外链正文抓取严格避开登录墙、反爬验证与纯短视频/搜索壳**：仅对 **HTTP 200 且无反爬/登录/付费门禁的开放式 JS/SPA/Shadow-DOM 页面**（如 MSN Shadow DOM、头条热榜详情页、React CSR 博客等），在批处理末尾可选复用单实例无图 Chromium 渲染补全（单批上限 `20`）；所有平台均经 [`external_link_extractor.py`](./platforms/external_link_extractor.py) 统一分诊直达最优通道（CoinDesk 直取官方 RSS 零 429 碰撞、X 单条推文直走零账号双镜像、华尔街见闻文章直取官方 JSON，最多追踪 `2` 跳）；对 Cloudflare/Vercel/DataDome/百度安全验证/豆瓣验证/微博登录墙、付费墙 (`isAccessibleForFree=false`)、Google News 加密跳转壳、以及抖音短视频与 B站搜索列表页，**严格遵守红线故意不破解、不硬抓**。
7. **老帖查库短路与流量刷新冷却（`re_poll_refresh_seconds = 1800` / `failed_link_retry_seconds = 86400`）**：每次各源抓回列表后、抓外链与评论前，先统一调用 `apply_existing_post_cache()` 批量比对数据库；距上次入库更新不足 `30` 分钟的老帖直接短路跳过（正常轮次不计为空数据），超过 `30` 分钟才重新放行刷新点赞/浏览增速快照（且直接复用已抓好的外链全文和本地图片映射）；对 `24` 小时内已确认为反爬/死链的外链自动冷却跳过。

### 3. 长期无人值守可观测性与异常复盘出口
直接运行 [platforms/harvester_runner.py](./platforms/harvester_runner.py) 时产生 3 个高信噪比观测文件：
1. **`logs/harvester_runner.log`**：按午夜自动轮转、保留 30 天。健康轮次仅输出 **1 行高密度摘要**（含 `跳过N` 鲜活短路统计）；仅在出现 `WARNING` / `ERROR` / 降级 / 真 0 数据时输出详细告警与异常堆栈。
2. **`logs/runtime/harvester_incidents.jsonl`**：**纯异常事件账本**（健康轮次 **0 写入**）。专门记录各源何时出现 `anomaly` / `warning` / `daemon_exception` 及何时 `recovered`（连续失败次数恢复记录），循环截断保留最近 `500` 条，适合运行数天/数周后一分钟定位问题。
3. **`logs/runtime/harvester_schedule_status.json`**：每源最新运行状态 + **累计统计**（`total_runs` / `ok_runs` / `degraded_runs` / `empty_runs` / `error_runs` / `recovered_count` / `total_harvested` / `total_new_inserted` / `last_ok_at` / `last_issue_at` / `last_alerts`）。
4. **双跑道并发与子源级故障域严格隔离**：
   - 免登并发安全源（共 `9` 路：6 路新闻 + `hackernews` / `binance` / `okx`）全员并发执行；仅共用 `x_xiaohao` 会话目录的高风控源（`x` 与 `reddit`）走串行互斥跑道；
   - 多子源平台（RSS / Telegram）内置 `SubSourceCooldownGuard`，单个子源遇 `429`/`403`/超时只对其自身指数冷却，绝不连坐整组健康通道降频；仅整源崩溃/全部异常/限流告警才触发平台级独立指数退避（最高 `6h`）。

---

## 二、全量 11 个活跃源 + 2 个预留槽位逐源规格清单

> 所有活跃源当前在 [platforms/harvester_runner.py](./platforms/harvester_runner.py) 的 `PLATFORM_SWITCHES` 中均已设为 `True`，在 [config/news_sources.json](./config/news_sources.json) 中所有预设子源均已设为 `enabled: true`。

### A. 社交与社区源（`group = "social"`）

| 源标识 | 周期 / 底线 | 期望拉取的内容 | 认证与降级路径 | 故意不做 / 已知边界（对齐基准） |
| :--- | :--- | :--- | :--- | :--- |
| **`x`** | `3600s` (`>=1800s`) | 1) `25` 个实证免登实时大 V（财经/加密/AI：`Polymarket`、`Kalshi`、`KobeissiLetter`、`WatcherGuru`、`OpenAI`、`AnthropicAI`、`GoogleDeepMind`、`testingcatalog`、`WuBlockchain` + 全球突发/娱乐/体育/游戏/航天：`BBCBreaking`、`AP`、`TMZ`、`CultureCrave`、`espn`、`BleacherReport`、`F1`、`IGN`、`NASA`、`SpaceX` 等）各自最新 `5` 条推文；<br>2) 小号可用时每轮 `1` 次 `HomeTimeline`（`40` 条）；<br>3) Top `8` 重点有评帖的前排评论（每帖最多 `10` 条）+ 外链正文 + 原图下载 | **免登大 V 主干 + 小号最小特权**：大 V 全程免登；推荐流与 `TweetDetail` 补评用 `x_xiaohao`；遇 `401/403/326` 经 `BurnerHealthGuard` 熔断 `6h` 并退化免登；**物理隔离 `x_myself` 主号** | • **默认关闭雅虎 `site:x.com` 热搜反查 (`include_trending=False`)**：实测雅虎检索接口持续返回 `HTTP 500` 空白页，关闭以防每轮白耗 60s<br>• **仅把经实测 Guest Token 返回实时时间线的 `25` 个大 V 放进免登池**：经 `2026-12-03` 逐一探测，`PopCrave`/`PopBase`/`DiscussingFilm`/`btibor91`/`AdamSchefter`/`FabrizioRomano`/`ShamsCharania`/`geoffkeighley`/`Wario64`/`VGC_News`/`gematsu`/`nature`/`statnews`/`SawyerMerritt` 等 `14` 个账号在免登接口返回 `2025` 年 Top 归档旧帖（`385~481` 天前），按边界规定不加入免登大 V 池<br>• **不翻页扫历史**；跳过置顶帖与纯转推；补评硬顶 **10 帖/轮** |
| **`reddit`** | `2400s` (`>=900s`) | 1) `/r/popular` 全站热榜（`50` 条 / RSS `100`）；<br>2) `15` 个垂直板块（`wallstreetbets`, `stocks`, `investing`, `technology`, `news`, `worldnews`, `nvidia`, `openai`, `singularity`, `CryptoCurrency`, `Bitcoin`, `FluentInFinance`, `Fauxmoi`, `OutOfTheLoop`, `business`）`top/day` 聚合；<br>3) Top `40` 热帖前排评论（每帖最多 `10` 条）+ 外链全文 + 原图 | 小号 `.json` 优先；若风控则走免登 `.rss`（严格遵守每分钟 `1` 次令牌桶）+ ArcticShift 补全指标与评论树 | • `sort != "new"` 时**故意跳过版规置顶公告 (`stickied=True`)**<br>• 剔除 `[removed]`/`[deleted]` 被删空死帖<br>• 评论剔除 `AutoModerator` / `VisualMod` 机器人套话与已删空占位<br>• 令牌桶不足时不硬撞 `.rss`（防 `429`），改走 ArcticShift |
| **`hackernews`** | `1800s` (`>=600s`) | 1) 首页 `front_page` 全部 `30` 帖；<br>2) 过去 `24h` 全站高分榜（`preserve_all_hot=True`，不设最低赞数）；<br>3) 预设 `5` 关键词（`AI`/`OpenAI`/`Nvidia`/`crypto`/`billion`）各 `3` 帖；<br>4) Top `60` 帖前排评论（最多 `10` 条/帖）+ 外链正文与头图 | 100% 免登 Algolia API + 站外正文抓取 | • **不设置分数门槛截断榜单**<br>• 跳过 `dead` / `deleted` / `[flagged]` 折叠评论与 `0` 评论帖请求<br>• 搜索接口跳过纯中文词（英文社区无中文讨论） |
| **`binance`** | `1800s` (`>=600s`) | 1) 广场首页推荐流（`20` 条）；<br>2) 官方实时热门话题榜 **全量遍历**（`hot_hashtag_count=0`，每话题 `4` 条）；<br>3) 合约热搜榜前 `10` 币 + `BTC`/`ETH`/`SOL`（每币 `5` 条）+ 并发补齐 Top `12` 帖前排评论与原图 | 100% 免登 Web 公共 API | • 按广场当前返回窗口取数，不无限翻页<br>• 评论非中文且存在官方 `translatedData` 时优先输出中文译文，否则保留原文<br>• 仅对高互动 Top `12` 帖并发补评（跳过 0 评论帖） |
| **`okx`** | `1800s` (`>=600s`) | 1) Orbit 广场推荐流（`20` 条）；<br>2) 官方 `hot-rank` 前 `10` 热门币 + `BTC`/`ETH`/`SOL`（每币 `5` 条）+ 并发补齐 Top `12` 帖前排评论与原图 | 100% 免登 Web 公共 API | • 默认 `author_ids=[]`（可按需填入交易员 ID）<br>• 剔除自营账号帖子（防回音室效应）；仅对 Top `12` 有评帖补评 |

---

### B. 高频突发快讯源（`group = "fast_news"`）

| 源标识 | 周期 / 底线 | 期望拉取的内容 | 认证与通道 | 故意不做 / 已知边界（对齐基准） |
| :--- | :--- | :--- | :--- | :--- |
| **`treenews`** | `120s` (`>=30s`) | Tree of Alpha 公开 API 最新 `30` 条秒级快讯（原生涵盖 **英 / 中 / 韩** 交易所公告、Twitter 与机构媒体电报）；对 Twitter 推文免登补全完整正文、`[引用 @...]` 与多图及推文内嵌外链；对媒体外链抓正文（CoinDesk 网页遇 `429 Vercel Security Checkpoint` 时走其官方 HTTP 200 RSS 补全官方导语与高画质封面图） | 100% 免登 REST JSON API（走代理） | • **原生无评论区**（`expect_comments=False`）<br>• CoinDesk / TheBlock / TheStreet / Forbes / Unchained 等带 JS 反爬证明墙或 DataDome 校验的站外链接，**故意不破解反爬**；其中 CoinDesk 通过官方公开 RSS 补齐导语+封面图，其余保留真实标题+原链接 |
| **`wallstreetcn`** | `180s` (`>=60s`) | 华尔街见闻官方 `global-channel` + `a-stock-channel` 7×24 各最新 `50` 条快讯（全量保留 `score=1/2/3`），带 `article.id` 时自动调官方文章 JSON 接口补齐完整正文与封面图 | 100% 免登官方 CDN（默认直连 `use_proxy=False`） | • **故意保留 `score=1` 普通快讯**（不因重要度评分低而丢弃，实证其首报更快且含独家细节，评分原样存入 `platform_extra.score`）<br>• **只接 `global-channel` + `a-stock-channel`**：实测 `forex`/`commodity`/`tech`/`us-stock` 在同时段内与 `global-channel` 重合度达 `95%~100%`（`enterprise` 空），不重复拉取<br>• 原生无评论区 |
| **`telegram`** | `180s` (`>=120s`) | [news_sources.json](./config/news_sources.json) 全部 **`35 / 35` 个频道**（在原 `25` 路基础上补全 `@binance_announcements`、`@clsvip`、`@jin10data`、`@bricsnews`、`@solidot`、`@NewlearnerChannel`、`@AI_Copilot_Channel`、`@worldnews`、`@liveuamap`、`@osintdefender`）；每频道最新 `20` 条；完整保留 `view_count`、图片/视频链接、`forwarded_from`、独立字段 `reply_to_text`；`<500` 字消息自动抓外链正文 | 100% 免登解析 `t.me/s/<handle>` 公开预览页（最多 8 并发） | • **故意只抓最新首屏 1 页（<=20 条/频道），不向上翻页补历史**<br>• **不接实测无增量/重度延迟频道**：`@jin10shandian`（70% 复读 `@jin10light`）、`@ithome_rss`（与 IT之家直连 RSS 同源重复）、`@sspai`（与 NewsNow `sspai` 重复且仅百字摘要）、`@lutouzhongwen_rss`（滞后 `4.4h` 且 `telegra.ph` 外链实测 `len=0`）<br>• 将引用回复 `js-message_reply_text` 单独拆入 `reply_to_text`，不混淆进主正文和主 `external_url`；跳过 `t.me/` 内部跳转链接与图片直链二次抓取；`>=500` 字自带全文频道不再重抓外链 |

---

### C. 广谱媒体、热榜与事件源（`group = "broad_news"`）

| 源标识 | 周期 / 底线 | 期望拉取的内容 | 认证与通道 | 故意不做 / 已知边界（对齐基准） |
| :--- | :--- | :--- | :--- | :--- |
| **`newsnow`** | `600s` (`>=300s`) | [news_sources.json](./config/news_sources.json) 全部 **`25 / 25` 个榜单**（在原 `22` 路基础上新增实测可补全长文的 **`cls-depth` 财联社深度**、**`wallstreetcn-news` 见闻深度文章**、**`tencent-hot` 腾讯新闻热榜**）；保留 `rank_in_feed`、摘要/热度；对真实新闻页、头条热榜开放 SPA 详情页（无头无图兜底）与开源仓自动补全正文/README 与封面图 | 100% 免登批量 JSON (`/api/s/entire`) + 单榜兜底 + 开放 SPA 无头无图兜底 | • **受限/无正文热榜维持克制**：微博 (`passport.weibo.com`)、百度 (`安全验证`)、知乎 (`403`)、V2EX (`403`)、豆瓣 (`sec.douban.com`)、抖音（纯短视频无文）、B站搜索（搜索列表非正文）与快讯纯标题（`wallstreetcn-quick` / `jin10`）**故意不破解也不虚构正文**；实测确认其余 NewsNow 额外榜（`cankaoxiaoxi`/`zaobao`/`sputniknewscn`/`kaopu`/`mktnews`/`juejin`/`producthunt`/`tieba`/`coolapk`）外链正文实拉均为 `len=0`，故不盲目接入<br>• 受限于上游公益缓存刷新节奏，强制 `min_interval >= 300s` |
| **`rss`** | `900s` (`>=300s`) | [news_sources.json](./config/news_sources.json) 全部 **`49 / 49` 个订阅源**（含 **`en` / `zh` / `ja` / `ko`**，在原 `43` 路基础上补全 **`cnbc_breaking` 突发流** 与 **`google_trends_us/gb/jp/tw/kr` 5 区 Google Trends 飙升词+`<ht:news_item>` 关联新闻+原文富化**；`phys_org` 按站方要求配置规范 Bot UA）；每源最新 `20` 条；兼容 RSS 2.0 / Atom 与 Google Trends `<ht:>` 命名空间 | 100% 免登 XML/Atom + 智能代理分桶 + 开放 SPA 无头无图兜底 | • **Google News 聚合 RSS（含 `google_jp_top` 等）故意关闭外链深抓**（`allow_external_enrich=False`），只完整还原 `<ol><li>` 多媒体新闻簇标题，避免撞 Google 加密跳转反爬<br>• **明确不受支持的外链源**：强付费墙（NYT/FT/TheInformation/Bloomberg `isAccessibleForFree=false`）、Cloudflare/DataDome JS 校验页（MarketWatch/Gematsu/VGC）与 CoinDesk Vercel 校验页（通过 CoinDesk 官方 RSS 保底导语+封面图）<br>• **过滤追踪像素与微徽标**（`.svg`/`.ico`/`1x1`/`pixel`/`<=24px`/`pml.png`） |
| **`polymarket`** | `900s` (`>=300s`) | Gamma API 上全部处于活跃且未结算的事件中按 `24h` 成交额排序前 `20` 个热点盘口，展开子盘实时概率 (`outcomePrices`)、`volume24hr`、`liquidity` 与封面图 | 100% 免登 Gamma REST API（绕过主站地区 451 限制） | • **绝不虚构点赞/评论/阅读数**：社交字段归 0，真实成交额与赔率存入 `platform_extra`<br>• 无评论区；盘口波动较慢，默认 `15m` 轮询 |

---

### D. 按需开启源 & 预留扩展槽位（默认关闭）

| 源标识 | 当前状态 | 说明 |
| :--- | :--- | :--- |
| **`xiaohongshu`** | **已正式实现**（`enabled=False`，按需调用） | 定义于 [xiaohongshu_harvester.py](./platforms/harvesters/xiaohongshu_harvester.py)。2026-12 实测确认小红书网页端**没有官方免登热榜**（`/explore` 为强依赖登录态的小号发现推荐流，访客态跳 `rednote.com` 且 `-101` 拦截）；因此广谱新闻定时轮询默认保持关闭以免空耗 `xhs_pull` 小号；通过 `harvest_by_keywords(..., platforms=["xiaohongshu"])` 或单独改 `PLATFORM_SWITCHES["xiaohongshu"] = True` 即可随时拉取发现页推荐与关键词搜索+评论，受 `BurnerHealthGuard` 6h 冷却保护。 |
| **`zhihu`** | 占位模板（`enabled=False`，返回 `[]`） | 定义于 [extensible_template.py](./platforms/harvesters/extensible_template.py)，仅预留扩展接口；待正式实现对应解析器后再于 `PLATFORM_SWITCHES` 打开。 |

---

## 三、日常改配与启停速查（直接改代码变量，无需命令行）

- **主采集入口**：直接运行 [platforms/harvester_runner.py](./platforms/harvester_runner.py)
  - 开关某源：改 `PLATFORM_SWITCHES["源名"] = True / False`
  - 单次运行 vs 常驻轮询：改 `GLOBAL_SCHEDULE_CONFIG["continuous_loop"] = True / False`
  - 全量 vs 分组运行：改 `GLOBAL_SCHEDULE_CONFIG["daemon_default_group"]`（`"all"` / `"news"` / `"fast_news"` / `"broad_news"` / `"social"`）
  - 改轮询频率或数量上限：改 `PLATFORM_HARVEST_CONFIGS["源名"]["interval_seconds"]` 等字段
  - 增删具体的 RSS / Telegram 频道 / NewsNow 榜单：直接编辑 [config/news_sources.json](./config/news_sources.json)
- **数据浏览台入口**：直接运行 [app/harvest_viewer.py](./app/harvest_viewer.py)（顶部可改 `DEFAULT_HOST` / `DEFAULT_PORT`，默认浏览器访问 `http://127.0.0.1:8765`）

---

## 四、已尝试但确定放弃的技术方案与站点清单（防后人重走弯路）

> 以下条目均经在线实测或历史事故验证，明确记入“为什么不做 / 为何换路”，后续迭代**严禁未拿出新证据便重复投入开发**。

### 1. 已试探并确定放弃爬取/渲染的站外链接与技术路线

| 目标 / 尝试方案 | 当时遇到的问题与实测表现 | 最终决策（为何放弃 / 替代方案） |
| :--- | :--- | :--- |
| **百度/微博搜索外链补全**<br>(`baidu.com/s`, `s.weibo.com`) | 无头浏览器打开分别跳转 `bioc-static`「百度安全验证」滑块页与 `passport.weibo.com` 登录墙 | **确定放弃**；列入 [`HEADLESS_SKIP_HOSTS`](./platforms/external_link_extractor.py) 与 `_SKIP_ENRICH_HOSTS`，保留原热搜词条 |
| **抖音热榜 / B站热搜链接**<br>(`douyin.com`, `search.bilibili.com`) | 无头浏览器实测抖音仅 53 字短视频字幕，B站仅返回无关视频搜索列表 | **确定放弃**；无文章正文可供提取，避免无意义拉起浏览器 |
| **强 WAF / 验证码 / 付费墙外链**<br>(`theblock.co`, `forbes.com`, `marketwatch.com`, `thestreet.com`, `gematsu.com`, `vgc`, `zhihu.com`, `v2ex.com`, `nytimes.com`, `wsj.com`, `bloomberg.com`, `sec.douban.com`) | 实测返回 `401/403/429` 或 Cloudflare / DataDome / Turnstile / 豆瓣安全验证 / `isAccessibleForFree=false` | **确定放弃网页抓取**；严格遵守红线不破解不打码，仅保留标题+原链；`CoinDesk`（`429 Vercel`）改走官方公开 RSS 补齐导语与头图 |
| **Al Jazeera Liveblog 等非标准动态流** | 无头 Shadow DOM 实测仅抓出 79 字，正文被高度定制动态容器拆分且结构易变 | **暂不定制易碎规则**；统一按通用 `<p>`+Shadow DOM 提取，不足 200 字即安全放弃 |
| **用浏览器抓取单条 X 推文详情** | 重且易触发风控 | **改用零认证轻量接口**：`fetch_x_status_zero_auth`（`fxtwitter` + `syndication` 双通道），并纳入统一外链分诊供全平台通用 |
| **Yahoo Search 反查 X 25 个热搜词** | `search.yahoo.com?p=site:x.com+...` 持续返回 `HTTP 500` 空响应，每轮白耗 ~60 秒且误报降级 | **默认关闭 (`include_trending=False`)**：核心聚焦小号推荐流 + `12` 位高频垂直大 V 池（可随时按需扩充大 V） |
| **CoinDesk RSS 再回头抓自己网页外链** | 从官方 CoinDesk RSS 抓回 ~280 字摘要后又去撞 CoinDesk 网页 `429 Vercel` 墙再转查同一份 RSS | **一步到位直连 + 关重抓**：RSS 配置关闭 `fetch_external_links`，且外链路由器见到 `coindesk.com` **0 次试探网页直接查官方 RSS** |
| **Playwright 默认无 `channel` 启动** | 本地未装 `chromium_headless_shell` 时直接 `chromium.launch()` 报错崩溃 | **明确规避**：无头模式统一优先启动系统 `channel="chrome"` / `"msedge"`，再平滑回退 |

### 2. 已证伪的旧接口、停更/假冒渠道黑名单

以下信源在初期调研或历史尝试中已被证伪淘汰（完整明细与替代源见 [`BREAKING_NEWS_SOURCES.md`](./BREAKING_NEWS_SOURCES.md#五2026-12-02-实测避坑黑名单避免后人踩坑)）：
- **失效或停更接口**：财联社旧版 `nodeapi/telegraphList`（`404`，改走 NewsNow `cls-telegraph`/`cls-hot`）、Yahoo Finance RSS（`404`）、Guardian/TMZ RSS（`403`）、ESPN RSS（`202`）、36氪 `36kr-quick`（`500`/XML 解析失败）、虎嗅 RSS（超时）、Polymarket 网页端（节点 `451`，改走 `gamma-api.polymarket.com`）。
- **已停更或变质频道**：TG `@cailianshe`、`@wallstreetcn`、`@kobeissiletter`、`@treenewsfeed`、`@bbcnews`、`@reuters`、`@techmeme` 等已停更；TG `@espn`、`@warmonitors`、`@News_Of_Alpha` 实测已被博彩或垃圾广告污染。
- **X 免登主页乱序坑**：免登抓取部分 X 大号时间线会返回按历史高赞排序的旧帖而非实时流，因此 X 不能仅靠单一免登主页，需结合验证有效的核心大 V、热搜榜及 TG/官方 JSON/RSS 主干互证。
