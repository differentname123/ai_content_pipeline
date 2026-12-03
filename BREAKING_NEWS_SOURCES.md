# 全领域现成突发新闻源实证档案与 AI 过滤配源指南 (`BREAKING_NEWS_SOURCES.md`)

> 本文档隶属全局最高准则 [`AGENTS.md`](./AGENTS.md) 之下的**外部情报源选型与防踩坑专项档案**。
>
> **实证基准日期**：`2026-12-02`（东八区）
> **实测覆盖范围**：对全网 **90+ 个 Telegram 公开频道**、**48 条官方 XML/Atom RSS**、**23 个 NewsNow 聚合热榜接口**、**30+ 个 X (Twitter) 头部突发账号**及多个官方公开 JSON 接口进行了逐一在线连通性探活、日均推送量（噪音度）统计，并用当日两起全球级突发大事件（**沃伦·巴菲特逝世**、**迈克尔·凯恩逝世**）及**黄仁勋国会听证会**做了精确到秒的跨源实证比对。
>
> **编写目的**：让后续接手的人或 Agent 无需再从零摸索、不必重复自建脆弱爬虫，也避免订阅网上过时文章里已经停更、假冒或严重滞后的“幽灵渠道”；按本文档即可直接查表配源，支撑**多行业垂直内容账号**的极速、高爆、高质量内容生产。

---

## 一、核心认知与选源第一性原理（AI 过滤范式 vs 人工阅读范式）

绝大多数网上的“新闻源推荐”是为**人眼盯手机通知**写的——怕刷屏、怕被震烦、只推少数精编渠道。但本项目的核心前提是：**后端有 AI 做过滤、去重、聚类、评级与分流路由，且需要服务多个不同行业的垂直内容账号。**

在这个前提下，选源逻辑必须彻底反转：

| 对比维度 | 传统「人工盯手机」思路 | 本项目「AI 过滤 + 多垂直矩阵」思路 |
| :--- | :--- | :--- |
| **核心痛点** | 怕吵、怕消息太多看不过来 | **不怕信息多（AI 几秒消化几千条），只怕不够火、不够快、漏大新闻、事实不准** |
| **高频全量流态度** | 避之不及，当成“刷屏垃圾” | **黄金原材料！** 越是全量一线电报，首报越快且后续增量细节越丰富 |
| **精选/降噪版渠道态度** | 当成主力开响铃 | **仅作辅助/热榜权重参考**，绝不能只依赖低频精选号（实测漏报、慢半拍极严重） |
| **垂直领域覆盖** | 只盯自己熟悉的 1~2 个圈子 | **必须覆盖全人类主流高流量赛道**（综合/财经/科技AI/加密/影视娱乐/体育/游戏/科学/汽车） |
| **真伪控制手段** | 靠等大媒体发通稿（必然慢） | **多源交叉验证 + 预测市场赔率验证 + AI 置信度分级** |

### 四条实证铁律（避免走弯路）

1. **用别人永久维护好的现成渠道，不做重型单站爬虫**：优先接入官方标准 XML RSS、Telegram 公开频道预览流（`t.me/s/<handle>`）、开源统一热榜接口（NewsNow）和官方公开 JSON 流，零登录门槛、维护成本趋近于零。
2. **绝不为了“降噪”而阉割一手全量火线源**：
   - 2026-12-02 实测铁证：华尔街见闻官方全量流（`score=1`，约 `555 条/天`）在 `23:03:04 UTC` 首报巴菲特逝世，比它自己加红后的 `score=2`（`23:04:12`）快 **68 秒**，比同步到 Telegram 的精选版 `@FinanceNewsDaily`（`23:05:05`）快 **2 分钟**；更重要的是，随后独家的**比尔·盖茨悼念全文**和**奥巴马几周前在奥马哈与巴菲特共进午餐的细节**全部只出现在 `score=1` 全量流中——过滤版直接把这些高价值写稿弹药丢掉了。
   - 同理，黄仁勋抵达国会山听证会，`@financialjuice`（约 `219 条/天`）全网 TG 第一快；`@jin10data`（约 `1,279 条/天`）、`@theblockbeats`（约 `558 条/天`）、`IT之家 RSS`（约 `451 条/天`）虽然高产，但对 AI 而言毫无压力且信息增量极大。
3. **财经/科技源绝对覆盖不了跨界全民大事件**：
   - 2026-12-02 实测「93 岁奥斯卡影帝迈克尔·凯恩逝世」：此前口碑极佳的 10 个财经/科技/时政 TG 频道（含 `@EQNtradfi`、`@BWEnews`、`@watcherguru`、`@zaihuapd`、`@xhqcankao`、`@worldnews`、`@disclosetv`、`@insiderpaper`、`@jin10data`、`@zaobaosg`）**全部 0 报道（100% 漏报）**，`@tnews365` 滞后 **+7.4 小时**，`@FinanceNewsDaily` 滞后 **+8.5 小时**；而 X `@BBCBreaking`、X `@AP`、BBC Top RSS、TG `@France24_en`、Google News 娱乐榜及中文知乎/百度/B站热榜则精准命中。做多垂直账号，必须打破财经科技茧房。
4. **吃透「三波接力」模型，一条超级大新闻喂饱多个垂直号**：
   - **第 1 波（`0 ~ 10 分钟` · 拼首报速度）**：电报快讯线与国际通讯社抢发事实骨架（如 `@EQNtradfi`、华尔街见闻全量、`@BBCBreaking`、`@WatcherGuru`）。
   - **第 2 波（`15 ~ 90 分钟` · 拼垂直独家切角）**：各垂直媒体切出专属爆款视角（例如巴菲特逝世后，`9to5Mac`/`MacRumors` 切出库克悼念“苹果最难时只有他相信”，`Techmeme` 切出从抗拒科技股到重仓苹果，`HollywoodReporter`/`Deadline` 切出家族声明，`IT之家` 切出奥马哈牛排馆食客点其常吃套餐缅怀，`NYT` 切出为什么他建议普通人买指数基金）。
   - **第 3 波（`1 ~ 4 小时` · 拼大众社交共鸣）**：中文全网热榜（微博/抖音/百度/知乎/B站）发酵出极具本土传播力的情绪标题与话题（如“巴菲特三个孩子都没走父亲的路”、“1600亿美元遗产分配曝光”、“蝙蝠侠再也没有管家了”），这是纯英文通讯社永远不会提供的高价值爆款视角。

### 五个实测踩实的技术暗坑（工程接线必看）

1. **X (Twitter) 免登时间线有严重“热帖乱序”坑**：2026-12-02 实测通过免登接口拉取 X 大号，超过半数账号（`@DeItaone`、`@BNONews`、`@CNBCnow`、`@Reuters`、`@PopBase`、`@PopCrave`、`@unusual_whales`、`@BWEnews`、`@tier10k`）返回的最近 20~25 条是按历史互动排序的 **2024~2025 年旧帖**，并非最新实时流；仅 `@AP`、`@BBCBreaking`、`@KobeissiLetter`、`@WatcherGuru`、`@TMZ` 返回了当日实时帖。因此**不能把免登抓 X 个人主页当成唯一实时主力**，实时流水线应优先走 Telegram 公开频道、官方 RSS、NewsNow 和官方 JSON API（X 监控应使用登录态私有列表或已验证有效的实时源）。
2. **Reddit 无登录高频拉取易触发 `403 / 429`**：实测 `r/news`、`r/worldnews` 等搜索 JSON 与高频 `.rss` 连续请求易撞 `403/429`，需走低频合规抓取或优先由现成聚合流兜底。
3. **西方大媒体 RSS 的 `<pubDate>` 常反映“最后修订时间”**：如 BBC、NYT、CNBC 等大型媒体在突发时常持续更新同一篇长稿并刷新 `<pubDate>`，因此用 RSS `<pubDate>` 判定新闻绝对首发时间会比其 X/突发弹窗显得偏晚。
4. **Polymarket 网页端在部分代理节点返回 `HTTP 451`（地区合规限制）**：但它的公开市场事件 JSON 接口 `gamma-api.polymarket.com` 与 X `@Polymarket` 均实测可用。
5. **当前最稳的四大免登、严格按时间倒序、零反爬现成管子**：
   - Telegram 公开预览页：`https://t.me/s/<channel>`（可直拉最新消息流与精确到秒的 UTC 时间戳）
   - 标准官方 XML / Atom RSS
   - 华尔街见闻官方 7×24 JSON 接口（`api-one-wscn.awtmt.com`）
   - NewsNow 开源统一热榜 JSON 接口（`newsnow.busiyi.world/api/s?id=<source_id>`）+ TreeNews 公开 JSON API（`news.treeofalpha.com/api/news`）

---

## 二、四大「跨一切领域」现成总雷达（防未知爆点漏网）

这 4 个渠道不限行业，负责帮 AI 兜底捕捉“不在任何固定预设清单里的突发大事件”。

### 1. Google News 多分区官方 RSS（`2026-12-02` 实测 `10/10` 全部 `200 OK`）
- **核心特征**：依托谷歌全球新闻聚类引擎，自动把数万家媒体正在共振爆发的头条按领域与国家聚合出来。每个分区返回 `26 ~ 70` 条当前最热实时聚类新闻，覆盖极全且无需自己维护域名列表。
- **实测可用地址清单**：
  - 美版全领域头条：`https://news.google.com/rss?hl=en-US&gl=US&ceid=US:en`（实测 `38` 条，`~72/天`）
  - 国际新闻 (`WORLD`)：`https://news.google.com/rss/headlines/section/topic/WORLD?hl=en-US&gl=US&ceid=US:en`（实测 `57` 条，`~34/天`）
  - 商业财经 (`BUSINESS`)：`https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=en-US&gl=US&ceid=US:en`（实测 `52` 条）
  - 科技 (`TECHNOLOGY`)：`https://news.google.com/rss/headlines/section/topic/TECHNOLOGY?hl=en-US&gl=US&ceid=US:en`（实测 `67` 条）
  - 娱乐 (`ENTERTAINMENT`)：`https://news.google.com/rss/headlines/section/topic/ENTERTAINMENT?hl=en-US&gl=US&ceid=US:en`（实测 `52` 条，`~39/天`）
  - 体育 (`SPORTS`)：`https://news.google.com/rss/headlines/section/topic/SPORTS?hl=en-US&gl=US&ceid=US:en`（实测 `60` 条）
  - 科学 (`SCIENCE`)：`https://news.google.com/rss/headlines/section/topic/SCIENCE?hl=en-US&gl=US&ceid=US:en`（实测 `67` 条）
  - 健康医药 (`HEALTH`)：`https://news.google.com/rss/headlines/section/topic/HEALTH?hl=en-US&gl=US&ceid=US:en`（实测 `70` 条）
  - 简体中文头条：`https://news.google.com/rss?hl=zh-CN&gl=CN&ceid=CN:zh-Hans`（实测 `26` 条，`~108/天`）
  - 日本头条：`https://news.google.com/rss?hl=ja&gl=JP&ceid=JP:ja`（实测 `30` 条）
- **缺点/注意**：链接为 Google 重定向跳转链接，且速度慢于一级电报，适合做**全领域查漏补缺与热门聚类权重信号**。

### 2. Google Trends 实时飙升热词 RSS（`2026-12-02` 实测 `200 OK`）
- **地址**：`https://trends.google.com/trending/rss?geo=US`（`geo` 可切换 `GB` / `JP` / `TW` / `KR` 等）
- **核心特征**：直接反映普通人类搜索量突增的实时事件（实测单次返回最近 10 个飙升词，更新极频），适合捕捉突发名人事件、体育爆冷、社会灾难与黑天鹅热词。
- **缺点/注意**：条目标题仅为搜索关键词短语（如 `gsw`、`rockets`），**必须交由 AI 结合其他新闻源或定向搜索补全上下文**，不可裸用。

### 3. NewsNow 开源统一热榜 JSON 接口（`2026-12-02` 实测 `22/23` 正常）
- **网页版**：`https://newsnow.busiyi.world/`（GitHub 开源：`ourongxing/newsnow`）
- **统一 JSON 接口**：`https://newsnow.busiyi.world/api/s?id=<source_id>`
- **核心特征**：一个标准化 JSON 接口直接打通国内与科技圈绝大多数实时热榜与快讯流，**完美解决外媒快讯没有中文大众情绪和本土切角的问题**。
- **2026-12-02 逐一实测可用的 22 个 `source_id`**：

| 分类 | 实测可用 `id`（均返回 `HTTP 200`） | 单次条数 | 实际特点与今日命中验证 |
| :--- | :--- | :---: | :--- |
| **中文大众社交热搜** | `weibo` | 30 | 国民级泛娱乐/社会/财经大众热议风向标（今日巴菲特命中 7 条、黄仁勋 1 条） |
| | `douyin` | 30 | 短视频爆款选题风向标（今日命中巴菲特 `#6`） |
| | `baidu` | 30 | 大众检索爆点极全（今日命中巴菲特 9 条、凯恩 2 条含 `#17 蝙蝠侠再也没有管家了`、黄仁勋 2 条） |
| | `toutiao` | 30 | 泛资讯大众切角多（今日命中巴菲特 8 条、黄仁勋 3 条） |
| | `zhihu` | 20 | 深度观点与情绪讨论风向标（今日命中巴菲特 `#6`、凯恩 `#14`） |
| | `bilibili-hot-search` | 30 | 年轻群体/ACG/泛知识热榜（今日命中巴菲特 `#4/#6`、凯恩 `#10`） |
| **垂直社区/新闻门户** | `thepaper`（澎湃新闻） | 20 | 国内严肃社会与时政热榜（今日命中巴菲特 `#8`） |
| | `ifeng`（凤凰网） | 12 | 国际/商业热点聚合（今日 `#1` 黄仁勋国会质询、`#6` 巴菲特） |
| | `hupu`（虎扑） | 20 | 体育/直男社会热点热榜 |
| | `douban`（豆瓣） | 20 | 影视文艺与社会文化热议榜 |
| **国内财经快讯/热榜** | `cls-telegraph`（财联社电报） | 30 | **绕过财联社旧 API 404 的最省事现成入口**，A 股与国内部委政策极速电报 |
| | `cls-hot`（财联社热门） | 13 | 编辑筛选后的高热财经汇总（今日 `#1` 黄仁勋、`#3` 巴菲特） |
| | `wallstreetcn-quick`（见闻快讯） | 30 | 华尔街见闻实时快讯镜像 |
| | `wallstreetcn-hot`（见闻热榜） | 10 | 见闻最热文章榜（今日 `#1` 巴菲特、`#2` 美股与英伟达） |
| | `jin10`（金十） | 27 | 金十重点资讯汇总 |
| | `gelonghui`（格隆汇） | 15 | 港美A股板块异动与投研快讯 |
| | `fastbull-express`（快懂财经） | 30 | 外汇与宏观快讯补充 |
| **科技与开发者** | `ithome`（IT之家热榜） | 30 | 消费电子、汽车、AI 热门榜 |
| | `hackernews`（HN） | 29 | 英文极客社区热榜（今日命中巴菲特 `#5`、凯恩 `#15`） |
| | `github-trending-today` | 16 | 开源项目与 AI 工具爆款每日趋势 |
| | `sspai`（少数派） | 30 | 效率工具与数码生活方式热文 |
| | `v2ex` | 30 | 中文程序员社区热议 |

> 注：实测仅 `36kr-quick` 返回 `HTTP 500` 异常，其余 22 个均稳定返回。

### 4. Polymarket 预测市场（热度雷达 + 假新闻验真器）
- **可用接口**：`https://gamma-api.polymarket.com/events?limit=20&active=true&closed=false&order=volume24hr&ascending=false`（`2026-12-02` 实测 `200 OK`）+ X [`@Polymarket`](https://x.com/Polymarket)（`210 万` 粉）
- **核心特征**：**真金白银下注出来的全球焦点风向标**，兼任极佳的**防假新闻过滤器**——当网上流传爆炸性传闻时，若真金白银赔率瞬间剧烈波动，大概率确有其事或市场高度认真；若赔率纹丝不动，则多为标题党炒作或旧闻翻炒。
- **注意**：`https://polymarket.com/breaking` 网页端在部分地区代理节点会报 `HTTP 451`，AI 采集请直接走 `gamma-api.polymarket.com`。

---

## 三、九大垂直赛道现成信息源全量详档（2026-12-02 实测可用）

以下所有渠道均经当日在线实测确认处于活跃状态，并按真实特性标明了**订阅/粉丝量、实测日均量、核心长板与已知盲区**。

### 赛道 1：全球综合突发、国际政经与地缘冲突

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **BBC Breaking News** | X `@BBCBreaking` | `50.16M` 粉 | EN | **全球跨界权威突发天花板**。今日实测 `17:23:09 UTC` 全网第一速报迈克尔·凯恩逝世，巴菲特逝世亦在 `23:22` 跟进；事实核实极严，基本零假新闻。 |
| **BBC Top / World RSS** | `feeds.bbci.co.uk/news/rss.xml`<br>`feeds.bbci.co.uk/news/world/rss.xml` | Top `33`条/`~75/d`<br>World `25`条/`~30/d` | EN | 免登稳定 `200 OK`，新闻骨架完整、全球视角广（政治/灾难/文化/人物）。注意 `<pubDate>` 随更新刷新。 |
| **Associated Press (AP)** | X `@AP` | `16.52M` 粉 | EN | 通讯社权威基石，今日实测同时精准快速覆盖凯恩与巴菲特两条突发；文风克制准确。 |
| **NYT HomePage RSS** | `rss.nytimes.com/services/xml/rss/nyt/HomePage.xml` | `21`条 / `~81/d` | EN | 美国主流议程设置中心，今日巴菲特（3 篇含指数基金深度角度）、凯恩（2 篇）、黄仁勋均有高质量覆盖。 |
| **Al Jazeera All RSS** | `www.aljazeera.com/xml/rss/all.xml` | `25`条 / `~94/d` | EN | 中东、全球南方与国际突发极快（今日巴菲特 RSS 线 `23:17:07 UTC` 最早发出完整英文报道）。 |
| **NPR News RSS** | `feeds.npr.org/1001/rss.xml` | `10`条 / `~17/d` | EN | 精选美国及国际重大公共事件（今日巴菲特 `23:20`、凯恩 `19:23` 均在列），少而精。 |
| **FRANCE 24 English** | TG [`@France24_en`](https://t.me/France24_en) | `28.1K` 订阅 | EN | **欧洲/全球泛突发重要 TG 补位**。今日实测 TG 圈最早报出迈克尔·凯恩逝世（`18:04:30 UTC`），补全纯美式/财经 TG 频道盲区。 |
| **竹新社** | TG [`@tnews365`](https://t.me/tnews365) | `168K` 订阅 / `~7.7/d` | ZH | **中文严肃国际新闻天花板**。7×24 人工编译主流外媒（BBC/路透/CNBC），无广告无煽动；巴菲特逝世 `+9.6m` 发出极准；**局限**：人肉精编导致非财经文化类可能滞后数小时（凯恩滞后 `7.4h`），且单条极简。 |
| **联合早报** | TG [`@zaobaosg`](https://t.me/zaobaosg) | `46.6K` 订阅 / `~18.3/d` | ZH | 亚太与国际华文权威确认源（今日巴菲特 `+40.5m`，黄仁勋听证亦有完整报道）；适合做中文权威复核，不适合拼第一分钟。 |
| **Disclose.tv** | TG [`@disclosetv`](https://t.me/disclosetv) / X `@Disclosetv` | `315K` 订阅 / `~39.8/d` | EN | 欧美政治、文化、社会热点反应敏锐，互动传播力强；**注意**：曾出现转载未经证实传闻的争议，重大地缘事件须交叉核实。 |
| **Insider Paper** | TG [`@insiderpaper`](https://t.me/insiderpaper) | `108K` 订阅 / `~44.2/d` | EN | 欧美突发快讯聚合（今日巴菲特 `+18.2m`，黄仁勋国会到达 `+5m`），信息量大、口语化。 |
| **Clash Report** | TG [`@clashreport`](https://t.me/clashreport) | `110K` 订阅 / `~128.8/d` | EN | 地缘冲突、中东/俄乌与美国政坛突发极快（今日黄仁勋国会山仅比第一快慢 2 分钟，巴菲特 `+18.9m`）；**注意**：偏冲突与地缘视角，需防单边情绪化素材。 |
| **BRICS News** | TG [`@bricsnews`](https://t.me/bricsnews) | `153K` 订阅 / `~13.9/d` | EN | 新兴市场、金砖国家、外交通商与去美元化动态。 |
| **World News** | TG [`@worldnews`](https://t.me/worldnews) | `33.8K` 订阅 / `~26.2/d` | EN | **实测局限大**：虽挂名 World News，但内容高度偏向中东/军事冲突，今日巴菲特与凯恩两条世纪级大新闻**均漏报**，仅适合地缘板块补充。 |
| **Liveuamap / OSINTdefender** | TG [`@liveuamap`](https://t.me/liveuamap) (`6.4K`, `~18/d`)<br>TG [`@osintdefender`](https://t.me/osintdefender) (`7K`, `~6/d`) | — | EN | 纯军事与战场态势开源情报源（防务账号专用，日常大众号无需接入）。 |

---

### 赛道 2：全球宏观、华尔街、美股与国内财经政策

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **方程式财经 EQN TradFi** | TG [`@EQNtradfi`](https://t.me/EQNtradfi) | `13K` 订阅 / `~12.2/d` | 中英双语 | **今日实测综合速度与质量双料第一**。直连一级外媒电报，中英双语+关联标的代码+自带「AI 信息总览」动态追加背景与盘后股价波动；巴菲特逝世 `23:01:11 UTC` 全网第一，黄仁勋听证会亦实时推国会议员现场原话。 |
| **方程式新闻 EquationNews** | TG [`@BWEnews`](https://t.me/BWEnews)（同 `@EquationNews`） | `73.5K` 订阅 / `~1.5/d` | 中英双语 | 同团队核弹级综合通道，**只推全局最重磅事件 + 关键加密/传统金融备案**（巴菲特逝世 `23:01:53 UTC` 全网第二，昨日富达注册 HYPE ETF 文件首发）；同团队另提供 [`@EquationNewsBot`](https://t.me/EquationNewsBot)。 |
| **华尔街见闻官方全量 7×24 API** | `https://api-one-wscn.awtmt.com/apiv1/content/lives?channel=global-channel&client=pc&limit=50` | `~555/d`（其中 `score>=2` 约 `~67/d`） | ZH | **中文财经绝对第一快 + 后续弹药最丰富**。实测巴菲特 `score=1` 在 `23:03:04 UTC` 首发，`score=2` 在 `23:04:12`，且 `score=1` 持续独家补充比尔·盖茨与奥巴马悼念细节。**强烈建议 AI 直接拉全量接口（含 `score=1`），用 `score` 字段作加权而非丢弃 `score=1`。** |
| **华尔街见闻-财经时讯** | TG [`@FinanceNewsDaily`](https://t.me/FinanceNewsDaily) | `60.1K` 订阅 / `~26.9/d` | ZH | 见闻精选 TG 版，比官网全量 API 慢约 2 分钟且会漏部分 `score=1` 细节，适合作为 TG 备用通道。 |
| **FinancialJuice** | TG [`@financialjuice`](https://t.me/financialjuice) | `8.95K` 订阅 / `~218.5/d` | EN | 华尔街交易员高频快讯线。今日黄仁勋抵达国会山全网第一快，巴菲特 `+6.2m`；内容为超短纯电报格式，几乎无背景解释，最适合给 AI 当“第一时间发令枪”。 |
| **金十数据系列** | TG [`@jin10light`](https://t.me/jin10light) (`22.6K`, `~609/d`)<br>TG [`@jin10data`](https://t.me/jin10data) (`11.6K`, `~1,279/d`)<br>TG [`@jin10shandian`](https://t.me/jin10shandian) (`1.51K`, `~608/d`) | `608 ~ 1,279/d` | ZH | 外汇、黄金、宏观经济数据、国内黄金饰品报价及海内外宏观快讯极全；今日巴菲特 `+6.3m` 首发并全天跟进 13~14 条。高频高噪是人工噩梦，却是 AI 极佳的中文全量弹药库。 |
| **Watcher Guru** | TG [`@watcherguru`](https://t.me/watcherguru)<br>X `@WatcherGuru` | `640K` 订阅 / `~30.6/d`<br>`4.93M` 粉 | EN | **天然“社媒爆款体”快讯王**。用 `BREAKING:`/`JUST IN:` 提炼极具传播力的冲突与数字对比，且 X 端常配高质感新闻图片；今日巴菲特 `+4.0m` 极快（注意：偏美股宏观、加密与头部人物，纯粹非金融娱乐不报）。 |
| **The Kobeissi Letter** | X `@KobeissiLetter` | `2.80M` 粉 | EN | 巴菲特逝世 `+3.6m` 极速命中；擅长把枯燥宏观与财报数据写成高传播长推和图表对比，极适合学习爆款叙事结构。 |
| **财联社（电报/VIP）** | NewsNow `cls-telegraph` / `cls-hot`<br>TG [`@clsvip`](https://t.me/clsvip) (`41.3K`, `~36.4/d`) | `~36+/d` | ZH | A 股、国内政策面、部委动向、题材涨停催化国内第一源；`@clsvip` 含盘中宝、风口研报等深度题材线索（原 `cls.cn/nodeapi/telegraphList` 已 404，统一改走 NewsNow `cls-telegraph`）。 |
| **方程式美股重大异动** | TG [`@eqn_tradfi_bigmoves`](https://t.me/eqn_tradfi_bigmoves) | `4.33K` 订阅 / `~3.5/d` | 中英双语 | 专门监控美股盘前/盘中/盘后短时 `±8%~20%` 巨幅异动与成交额，天然触发“为什么这只明星股突然暴涨/暴跌”选题。 |
| **CNBC / MarketWatch RSS** | CNBC Top: `search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114`<br>CNBC Breaking: `...id=10000664`<br>MarketWatch: `feeds.content.dowjones.io/public/rss/mw_topstories` | CNBC `~51/d`<br>MW `~41/d` | EN | 主流华尔街机构权威报道，覆盖财报、利率、美股、商业人物完整背景，适合给 AI 提供深度事实依据。 |

---

### 赛道 3：科技、AI、芯片与消费电子

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **Techmeme RSS** | `https://www.techmeme.com/feed.xml` | `15`条 / `~57/d` | EN | **全球科技与硅谷第一人工编辑头条**。不靠刷量，只把真正改变行业的大事连同首发来源、跟进媒体汇总在一条条目里，今日覆盖黄仁勋听证 3 条与巴菲特重仓苹果历史复盘。 |
| **IT之家官方 RSS / TG** | RSS `https://www.ithome.com/rss/`<br>TG [`@ithome_rss`](https://t.me/ithome_rss) | `60`条 / `~451/d` | ZH | **今日重大惊喜黑马！** 中文科技、AI、芯片、新能源车、游戏（今日《GTA 6》设计副总裁专访）甚至破圈大新闻（巴菲特 `+14.9m` 首发并跟进 7 条，含“奥马哈牛排馆食客点其常吃套餐”烟火气爆款角）全线覆盖，451/天高频极其喂饱 AI。 |
| **在花科技圈** | TG [`@zaihuapd`](https://t.me/zaihuapd) | `292K` 订阅 / `~22.5/d` | ZH | 对 AI 大模型动态（今日实时抓到 OpenAI GPT-6 Cyber、亚马逊开源模型 Ergo、Claude Apple Watch）与全球互联网奇闻极敏锐；**局限**：偏科技与趣闻精选，**今日漏报巴菲特逝世本身及迈克尔·凯恩逝世**，不可当全能突发底座。 |
| **风向旗参考快讯** | TG [`@xhqcankao`](https://t.me/xhqcankao) | `170K` 订阅 / `~24.3/d` | ZH | 科技商业深度快讯质量极高（今日同步抓到 Outlook 故障损失 5 亿美元、亚马逊新芯片/模型、英伟达董事会改组传闻），适合作为科技商业号深度补料。 |
| **蓝点网订阅频道** | TG [`@landiansub`](https://t.me/landiansub) | `48K` 订阅 / `~16.5~19.8/d` | ZH | 软件更新、网络安全（美商务部封禁 RETN）、AI 工具一手实测与漏洞动态极准（今日首发 Claude Apple Watch 版实况）。 |
| **Hacker News Feed** | TG [`@hacker_news_feed`](https://t.me/hacker_news_feed)<br>RSS `https://hnrss.org/frontpage?points=150` | `30.9K` 订阅 / `~54.7/d` | EN | 只在极客社区短时间获得高赞（150~200+ 分）后触发，天然附带“开发者群体是否真正买账”的共识验证；今日巴菲特（20 分钟破 205 分）与凯恩（43 分钟破 155 分）均迅速命中。 |
| **欧美一线科技媒体 RSS** | TechCrunch (`techcrunch.com/feed/`, `~45/d`)<br>The Verge (`theverge.com/rss/index.xml`, `~59/d`)<br>Ars Technica (`feeds.arstechnica.com/arstechnica/index`, `~14/d`)<br>9to5Mac (`9to5mac.com/feed/`, `~42/d`)<br>MacRumors (`feeds.macrumors.com/MacRumors-All`, `~31/d`) | 合计 `~191/d` | EN | 分别覆盖创投/AI 独家时间线、消费科技、深度硬核技术与苹果生态（9to5Mac 与 MacRumors 今日在巴菲特逝世 1 小时内率先切出库克与 John Ternus 悼念角）。 |
| **X AI 偷跑与精选** | `@testingcatalog` (`86.6K`粉)<br>`@btibor91` (`41.3K`粉)<br>`@OpenAI` / `@AnthropicAI` / `@GoogleDeepMind` | — | EN | AI 模型未官宣前的功能泄露、Web 代码逆向发现与实验室官方一手发布。 |
| **AI Copilot / Newlearner / Solidot / 少数派** | TG `@AI_Copilot_Channel` (`12.1K`, `~1/d`)<br>TG `@NewlearnerChannel` (`68.6K`, `~3/d`)<br>TG `@solidot` (`49.4K`, `~14/d`)<br>TG `@sspai` (`39.6K`, `~1.5/d`) | — | ZH | 极客早报、AI 工具链更新（如今日 Antigravity 服务条款更新）、科研趣闻与软硬件评测。 |

---

### 赛道 4：加密货币与 Web3

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **TreeNews 公开 API** | `https://news.treeofalpha.com/api/news?limit=50` | 实时 JSON | EN | **加密交易圈行业速度标杆**。直接聚合 X 一线链上侦探（Lookonchain 等）、博客与公告；注：同名 TG `@treenewsfeed` 几乎停更，AI 请直接拉此 API。 |
| **方程式加密异动 & BWEnews** | TG [`@BWEnews`](https://t.me/BWEnews) (`73.5K`)<br>TG [`@eqn_bigmoves`](https://t.me/eqn_bigmoves) (`10.5K`, `~6.5/d`) | — | 中英双语 | 交易所上新（含韩所 Bithumb/Upbit 秒级上币与市值自动匹配）与主流/山寨合约短时爆拉爆砸提醒。 |
| **中文四大加密高频快讯** | TG [`@theblockbeats`](https://t.me/theblockbeats) (`38.4K`, `~558/d`)<br>TG [`@ChannelPANews`](https://t.me/ChannelPANews) (`23.6K`, `~250/d`)<br>TG [`@foresightnews`](https://t.me/foresightnews) (`18.7K`, `~246/d`)<br>TG [`@Odaily_News`](https://t.me/Odaily_News) (`18.6K`, `~207/d`)<br>TG [`@TechFlowDaily`](https://t.me/TechFlowDaily) (`18.9K`, `~197/d`) | 合计 `~1,458/d` | ZH | 此前人看怕吵，但给 AI 喂料极其好用：今日巴菲特逝世 `@TechFlowDaily` (`+5.9m`) 全天追踪 11 条、`@theblockbeats` 全天追踪 **19 条**（还同步跟进了黄仁勋听证会、美股动向等跨界热点）。 |
| **吴说区块链 / 币安官方** | TG [`@wublockchainenglish`](https://t.me/wublockchainenglish) (`205K`, `~10/d`)<br>TG [`@binance_announcements`](https://t.me/binance_announcements) (`3.11M`, `~3.7/d`) | — | EN | 权威行业数据梳理（TVL 变化、交易所运维公告）与币安官方一手公告（中文加密请配合 X `@WuBlockchain`）。 |

---

### 赛道 5：娱乐、影视、明星与欧美流行文化（高流量蓝海）

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **TMZ** | X `@TMZ`（注：RSS 已 403 封锁） | `9.01M` 粉 | EN | **全球明星突发/丑闻/死讯狗仔第一快**。实测今日仍可实时拉取最新推文（`23:47:53 UTC` 报巴菲特并附遗产去向独家切角）。 |
| **Variety RSS** | `https://variety.com/feed/` | `10`条 / `~80/d` | EN | 好莱坞影视行业第一权威快讯（票房、选角、流媒体、艺人动态），高频稳定 `200 OK`。 |
| **Deadline RSS** | `https://deadline.com/feed/` | `12`条 / `~53/d` | EN | 影视圈独家爆料与幕后专栏极强（今日同时命中凯恩专栏追忆 2 篇 + 巴菲特 + MLB 劳资谈判）。 |
| **The Hollywood Reporter RSS** | `https://www.hollywoodreporter.com/feed/` | `10`条 / `~49/d` | EN | 与 Variety/Deadline 齐名（今日 23:42 率先发巴菲特家族声明）。 |
| **Google News 娱乐分区 RSS** | `https://news.google.com/rss/headlines/section/topic/ENTERTAINMENT?hl=en-US&gl=US&ceid=US:en` | `52`条 / `~39/d` | EN | 聚合全网最火娱乐头条（今日精准置顶凯恩逝世 BBC 报道）。 |
| **X 流行文化矩阵** | `@PopCrave` (`7.89M`)、`@PopBase` (`7.48M`)、`@DiscussingFilm` (`3.29M`)、`@Dexerto` (`1.46M`)、`@CultureCrave` (`1.13M`) | — | EN | 全球欧美音乐、影视预告、网红热梗传播速度最快的一手大号（须通过登录态私有列表或已登录采集拉取，免登时间线会乱序）。 |
| **中文大众娱乐热榜** | NewsNow `weibo` / `douyin` / `douban` / `bilibili-hot-search` / `baidu` | 每日数百热搜词 | ZH | 国内明星、综艺、影视舆论风向标（今日百度切出 `“蝙蝠侠再也没有管家了”` 爆款情绪点）。 |

---

### 赛道 6：体育（足球 / NBA / NFL / F1）

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **BBC Sport RSS** | `https://feeds.bbci.co.uk/sport/rss.xml` | `61`条 / `~74/d` | EN | 英超、欧冠、国际综合体育最稳免登全量 RSS。 |
| **Sky Sports RSS** | `https://www.skysports.com/rss/12040` | `20`条 / `~52/d` | EN | 欧洲足坛、转会、英格兰赛事与 F1 极快。 |
| **Motorsport F1 RSS** | `https://www.motorsport.com/rss/f1/news/` | `50`条 / `~10/d` | EN | 全球 F1 赛车权威实时新闻流。 |
| **Google News 体育分区 RSS** | `https://news.google.com/rss/headlines/section/topic/SPORTS?hl=en-US&gl=US&ceid=US:en` | `60`条实时 | EN | 自动补全 NBA/NFL/NCAA/MLB（弥补 ESPN RSS `202` 反爬缺口）。 |
| **Fabrizio Romano** | TG [`@fabrizioromano`](https://t.me/fabrizioromano) | `16.7K` 订阅 | EN | 全球足球转会“Here we go!”一手权威，今日实测活跃。 |
| **X 体育顶流源** | `@espn` (`58.34M`)、`@BleacherReport` (`20.69M`)、`@F1` (`12.86M`)、`@AdamSchefter` (`11.88M`) | — | EN | 适合放进 X 私有列表盯 NBA/NFL/F1 即时切片视频与战报（`@FabrizioRomano` 与 `@ShamsCharania` 请在登录态下直接查关注，免登详情易受限）。 |
| **中文体育社区** | NewsNow `hupu`（虎扑） | 20 | ZH | 国内篮球/足球球迷情绪与热梗风向标。 |

---

### 赛道 7：游戏、电竞与二次元

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **IGN All RSS** | `https://feeds.feedburner.com/ign/all` | `20`条 / `~93/d` | EN | 全球最大游戏/影视跨界娱乐门户（注意 FeedBurner 稳定 `200 OK`，不要用 `ign.com/rss` 主站 HTML 入口）。 |
| **PC Gamer RSS** | `https://www.pcgamer.com/rss/` | `50`条 / `~25/d` | EN | PC 游戏、Steam 爆款与硬件生态（今日命中黄仁勋/AI 相关游戏硬件话题）。 |
| **Gematsu RSS** | `https://www.gematsu.com/feed` | `20`条 / `~23/d` | EN | 日系主机、Switch/PS、二次元游戏全球最快英文新闻站。 |
| **Eurogamer / VGC News RSS** | `www.eurogamer.net/feed` (`~15/d`)<br>`www.videogameschronicle.com/feed/` (`~13/d`) | 合计 `~28/d` | EN | 欧洲大作爆料与深度前瞻（今日同步抓到《怪物猎人：荒野》新资料片与《GTA 6》动向）。 |
| **IT之家 RSS / NewsNow `bilibili-hot-search`** | `ithome.com/rss/` + `bilibili-hot-search` | — | ZH | 国内玩家热议与单机/手游实机爆点（今日 IT之家第一时间跟进《GTA 6》地图细节）。 |
| **X 游戏大号** | `@IGN` (`10.37M`)、`@geoffkeighley` (`4.02M`)、`@Wario64` (`1.69M`)、`@VGC_News` (`417K`)、`@gematsu` (`107K`) | — | EN | 游戏展发布会、TGA 官宣与突发泄露第一现场。 |

---

### 赛道 8：科学、太空与医药生物科技（天然高传播科普爆款库）

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **Phys.org RSS** | `https://phys.org/rss-feed/` | `30`条 / `~84/d` | EN | 物理、材料、前沿工程、气候与 AI 科研成果日更极稳。 |
| **ScienceDaily RSS** | `https://www.sciencedaily.com/rss/all.xml` | `60`条 / `~14/d` | EN | 全球高校重磅论文通俗化摘要（今日“高脂高糖饮食下燃脂新药”极易出科普爆款）。 |
| **Space.com RSS** | `https://www.space.com/feeds/all` | `50`条 / `~13/d` | EN | 航天发射、天文发现与科幻影视跨界热点。 |
| **STAT News RSS** | `https://www.statnews.com/feed/` | `20`条 / `~11/d` | EN | 全球生物医药、FDA 审批、新药突破与公共卫生第一线权威（今日报道登革热激增）。 |
| **Google News Science & Health RSS** | `topic/SCIENCE` (`67`条) + `topic/HEALTH` (`70`条) | 合计 `137` 条实时 | EN | 极佳的大众科普选题池（今日抓到 Cygnus XL 货运飞船对接空间站、美国首例先天麻疹婴儿死亡）。 |
| **X 科学航天官方号** | `@NASA` (`92.03M`)、`@SpaceX` (`41.87M`)、`@nature` (`2.75M`)、`@statnews` (`165.6K`) | — | EN | 一手发射视频、太空实拍大图与顶刊突破。 |

---

### 赛道 9：汽车与新能源

| 来源 | 载体/入口 | 规模 & 日均量 | 语言 | 特征、长板与局限（避坑说明） |
| :--- | :--- | :---: | :---: | :--- |
| **Electrek RSS** | `https://electrek.co/feed/` | `150`条 / `~11/d` | EN | 全球电动车、特斯拉、储能与出海中国电车动态（今日报道奔驰国产纯电新款 C 级曝光）。 |
| **Carscoops RSS** | `https://www.carscoops.com/feed/` | `20`条 / `~13/d` | EN | 全球新车谍照、超跑、召回与车圈大事件。 |
| **InsideEVs RSS** | `https://insideevs.com/rss/news/all/` | `20`条 / `~4/d` | EN | 欧美电动车市场政策与新车停产动态（今日报道奥迪砍掉美区最便宜 EV）。 |
| **IT之家 RSS + X `@SawyerMerritt`** | `ithome.com/rss/` + `@SawyerMerritt` (`1.16M`) | — | ZH / EN | 国内新势力（小米/华为/比亚迪）看 IT之家 RSS，特斯拉一手动态看 `@SawyerMerritt`。 |

---

## 四、2026-12-02 实证评测档案（以当日最劲爆新闻验货）

用同一天真实发生的 **2 条不同赛道核弹大事件** 与 **1 条科技政经热点**，把所有渠道拉到同一条起跑线上，用实测时间与内容质量说话。

### 基准 1（主检验·当日全球第一核弹）：沃伦·巴菲特逝世（享年 96 岁）
- **发令枪 `T0`**：`2026-12-01 23:01:11 UTC`（北京时间 `2026-12-02 07:01:11`，伯克希尔·哈撒韦官宣时刻）

| 评级 | 信息源 | 是否命中 | 精确首报时间 (UTC / 北京) | 相对 `T0` 延迟 | 实测报道原文特征与质量评判 |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **S+** | TG [`@EQNtradfi`](https://t.me/EQNtradfi) | ✅ | `23:01:11` / **07:01:11** | **`+0.0m`** | 中英双语官方通告 + `#BRK` + **AI 实时更新背景卡（盘后 B 类股一度跌逾 2% 收窄至 1%、1965 年接掌背景）**。速度、质量、信息完整度全满分。 |
| **S+** | TG [`@BWEnews`](https://t.me/BWEnews) | ✅ | `23:01:53` / **07:01:53** | `+0.7m` | 英文+中文双语官宣与同源 AI 背景卡，核弹级事件零失手。 |
| **S** | **华尔街见闻全量 API (`score=1`)** | ✅ | `23:03:04` / **07:03:04** | `+1.9m` | 完整伯克希尔董事会声明中文译文；1 分钟后升 `score=2`；随后 `score=1` 独家追加**比尔·盖茨哀悼与奥巴马奥马哈午餐细节**。完胜所有二手精选版。 |
| **S** | X `@KobeissiLetter` | ✅ | `23:04:44` / **07:04:44** | `+3.6m` | 情绪饱满 + 随后连发 4 条历史数据梳理，直接给出爆款模板。 |
| **S** | TG [`@FinanceNewsDaily`](https://t.me/FinanceNewsDaily) | ✅ | `23:05:05` / **07:05:05** | `+3.9m` | 见闻精选 TG 版，完整译文；但慢全量 API 2 分钟且缺部分 `score=1` 细节。 |
| **S** | X `@WatcherGuru` / TG [`@watcherguru`](https://t.me/watcherguru) | ✅ | `23:05:09` / `23:05:14` | `+4.0m` | `BREAKING` 一句话爆款体 + X 端附肖像图 + 后续“1800 万美元至今增长对比”“戴蒙致敬”，极其适合做社媒卡片。 |
| **A** | TG [`@TechFlowDaily`](https://t.me/TechFlowDaily) | ✅ | `23:07:04` / **07:07:04** | `+5.9m` | 首报即补出“将在下一次年度股东大会缅怀他”，全天跟进 **11 条**。高频但弹药足。 |
| **A** | TG [`@financialjuice`](https://t.me/financialjuice) | ✅ | `23:07:21` / **07:07:21** | `+6.2m` | 极简一句直出，无背景展开，典型交易员发令枪。 |
| **A** | TG [`@jin10light`](https://t.me/jin10light) / [`@jin10data`](https://t.me/jin10data) | ✅ | `23:07:31` / `23:08:18` | `+6.3 ~ 7.1m` | 首报完整且全天跟进 **13~14 条**（盖茨、达利欧、市场反应），AI 喂料极香。 |
| **A** | TG [`@tnews365`](https://t.me/tnews365)（竹新社） | ✅ | `23:10:45` / **07:10:45** | `+9.6m` | 极简客观一句（注来源 CNBC），无后续深挖细节。 |
| **A** | **IT之家 RSS / TG `@ithome_rss`** | ✅ | `23:16:08` / **07:16:08** | `+14.9m` | 15 分钟跟上且后续发 **7 条**，挖出“奥马哈老牌牛排馆食客点其常吃套餐缅怀”这种绝佳人文切角。 |
| **A** | **Al Jazeera RSS** / **NPR RSS** | ✅ | `23:17:07` / `23:20:45` | `+15.9 ~ 19.6m` | 二十分钟内出完整标准英文新闻长稿，事实扎实。 |
| **B** | TG `@insiderpaper` / `@clashreport` / X `@BBCBreaking` / TreeNews API / X `@AP` | ✅ | `23:19:22` ~ `23:28:28` | `+18.2 ~ 27.3m` | BBC/AP 权威确认；TreeNews 抓取 Cointelegraph (`23:23:47`)；`@insiderpaper`/`@clashreport` 英文社媒速报。 |
| **B** | `@ChannelPANews` / `@hacker_news_feed` / `@theblockbeats` / `@Odaily_News` | ✅ | `23:29:49` ~ `23:53:12` | `+28.6 ~ 52.0m` | HN 20 分钟冲破 205 分推爆；BlockBeats 全天跟进 **19 条**角度极丰富。 |
| **B** | **垂直媒体切角波**（HollywoodReporter / `@TMZ` / Deadline / 9to5Mac / Techmeme / MacRumors / NYT / CNBC / MarketWatch） | ✅ | `23:42` ~ `01:29` | 属**垂直深切角** | HollywoodReporter 挖出霍华德·巴菲特声明；9to5Mac/MacRumors 切出库克悼念苹果往事；Techmeme 切出 10 亿美元押注苹果；NYT 切出“为何绝大多数人该买指数基金”。 |
| **B** | **NewsNow 中文大众热榜波**（微博 7 条/百度 9 条/头条 8 条/B站 2 条/知乎/抖音/澎湃/凤凰/见闻热榜/财联社热榜） | ✅ | 盘前至上午全网霸榜 | 属**大众发酵波** | 贡献外媒完全没有的中文爆款选题：“三个孩子都没走父亲的路”、“1600亿美元遗产分配曝光”、“与四位华人买家共进午餐”、“前一周还在吃雪糕谈生意”。 |
| **C** | `@zaobaosg` (`+40.5m`) / `@France24_en` (`+44.0m`) / `@xhqcankao` (`+46.0m`) / `@disclosetv` (`+54.4m`) / `@foresightnews` (`+90.0m`) / `@wublockchainenglish` (`+99.2m`) / `@landiansub` (`+194.2m`) / **`@lutouzhongwen_rss` (`+262.1m`)** | ✅ | `23:41` ~ `03:23` | `+40.5 ~ +262.1m` | 偏慢；尤其 `@lutouzhongwen_rss` 延迟超 4 小时，**禁止当作极速源**。 |
| **❌** | **`@zaihuapd`（在花科技圈）**、**`@worldnews`** | **❌** | — | **漏报** | `@zaihuapd` 仅在 `23:16:32` 发了一篇旧的《95岁巴菲特发布“谢幕信”》，**漏报逝世本身**；`@worldnews` 完全零报道。 |

### 基准 2（非金融跨界照妖镜）：93 岁奥斯卡影帝迈克尔·凯恩逝世
- **发令枪 `T0`**：`2026-12-01 17:23:09 UTC`（北京时间 `2026-12-02 01:23:09`）

| 评级 | 信息源 | 是否命中 | 精确时间 (UTC / 北京) | 相对 `T0` 延迟 | 实证结论 |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **🥇** | **X `@BBCBreaking`** | ✅ | `17:23:09` / **01:23:09** | **`+0.0m`** | 全网绝对第一，领先中文 TG 频道 **7 小时以上**。 |
| **🥈** | **X `@AP`** | ✅ | `17:38:27` / **01:38:27** | `+15.3m` | 权威通讯社快速确认，完整交代《阿尔菲》至《蝙蝠侠》阿福生涯。 |
| **🥉** | **BBC Top RSS** & TG [`@France24_en`](https://t.me/France24_en) | ✅ | `18:04:14` / `18:04:30` | `+41m` | 40 分钟左右即进入常规英文新闻与图集播报，TG 圈独苗。 |
| **A** | TG `@hacker_news_feed` / **NPR RSS** / **CNBC RSS** / **NYT RSS** / **Deadline RSS** / **Google News Ent RSS** | ✅ | `18:40` ~ `03:55` | 持续接力 | HN 43 分钟破 155 分；Deadline 连发两篇好莱坞圈内人深度专栏；Google News 娱乐头条置顶。 |
| **B** | **NewsNow 中文热榜**（百度 `#17` / B站 `#10` / 知乎 `#14`） | ✅ | 上午持续上榜 | 大众发酵 | 百度切出极具共鸣的爆款标题：**`“蝙蝠侠再也没有管家了”`**。 |
| **⚠️** | TG `@tnews365` / `@FinanceNewsDaily` | ✅ 极慢 | `00:47:54` / `01:54:29` | **`+7.4h` / `+8.5h`** | 跨界影视文化大事件在中文 TG 精选频道严重滞后。 |
| **❌** | **`@EQNtradfi`、`@BWEnews`、`@watcherguru`、`@zaihuapd`、`@xhqcankao`、`@worldnews`、`@disclosetv`、`@insiderpaper`、`@jin10data`、`@zaobaosg`** | **❌** | — | **100% 漏报** | **10 个上一轮主推的 TG 频道全军覆没**，铁证说明多垂直账号不可只靠财经+科技频道。 |

### 基准 3（政经科技交叉实测）：黄仁勋美国国会 12 小时闭门听证会（`2026-12-01 ~ 12-02`）
- **第一波现场抵达**：TG `@financialjuice`（`12-01 13:37:01 UTC` 全网最早）→ `@clashreport`（`13:39:10`）→ `@insiderpaper`（`13:42:12`）→ `@watcherguru`（`14:04:01`）。
- **第二波深度原话与细节**：TG `@EQNtradfi` 实时追踪国会议员质询原话（`01:56 ~ 02:37 UTC`，含闭门谈话与出口管制许可细节）；`@zaihuapd`（`15:53`）抓开场致歉陈述；`Techmeme` / `TechCrunch` / `BBC` / `NYT` 补齐完整时间线与治理争议。
- **第三波视觉/爆款图文切片**：`12-02 03:48 UTC` `@theblockbeats` 与 `@jin10light`/`@jin10shandian` 同步发出“听证会现场照曝光：穿西装大衣现身国会山，复职至今再没穿过黑皮衣”；国内 NewsNow 榜 `ifeng` `#1`、`cls-hot` `#1`、`wallstreetcn-hot` `#2`、`baidu` `#8`、`ithome` `#13` 同步多角度刷屏。

---

## 五、2026-12-02 实测避坑黑名单（避免后人踩坑）

以下渠道网上攻略常有提及，但**2026-12-02 实测已确认不可用或有硬伤**，切勿直接盲接：

### 1. 已停更 / 废弃 / 极低频僵尸 Telegram 频道
- **国内财经假同名/废弃**：`@cailianshe`（2022-10 已停更）、`@wallstreetcn`（已不存在）
- **国际综合废弃**：`@spectatorindex`（2022-03 已停更）、`@bnonews`（2026-02 后基本停更，请看 X `@BNONews`）、`@bnodesk`（不可访问）、`@bloomberg`（2026-09 停更）、`@breaking911`（2026-09 停更）、`@faytuks`（2026-09 停更且变为波斯语账号）、`@bbcnews` / `@reuters` / `@bbcbreaking` / `@apnews` / `@cnbci`（2025-12 停更）/ `@SkyNews`（2025-06 停更）/ `@nytimes` / `@washingtonpost` / `@theeconomist`
- **金融/加密废弃**：`@kobeissiletter`（2024-05 已停更，请看 X `@KobeissiLetter`）、`@treenewsfeed`（基本停摆，请直连 `news.treeofalpha.com/api/news`）、`@whale_alert`（2020 已停更）、`@dbnews`（2017 废弃设计号，非 DB News）、`@tier10k` / `@financialviz` / `@firstsquawk` / `@zerohedge` / `@unusual_whales` / `@wublockchain`（中文 TG 不可访问，英文请用 `@wublockchainenglish`）
- **科技/媒体废弃**：`@techmeme`（2024 僵尸占位号，请用官方 RSS `techmeme.com/feed.xml`）、`@GeekScope` / `@osinttechnical` / `@jiqizhixin` / `@therundownai` / `@ifanr` / `@geekbb` / `@ftchinese` / `@rfi_chinese`

### 2. 假号、博彩广告污染与低质灌水号
- `@News_Of_Alpha`（TG 频道已沦为垃圾交易群广告）
- `@espn`（TG 频道实际为 `@dope 🎲` 博彩号，**非 ESPN 官方**）
- `@warmonitors`（实测正文夹带非 KYC 加密货币赌场广告）
- `@inside1024`（虽有 `107K` 订阅，但混杂大量低俗擦边灌水贴，信噪比差）

### 3. 实测失效 / 反爬封锁 / 报错的 RSS 与 Web 接口
- `HTTP 403` 反爬拦截：Guardian World RSS、TMZ RSS、VideoCardz RSS、AnimeNewsNetwork RSS、Ground News 网页端
- `HTTP 404` 接口失效：Yahoo Finance RSS、财联社旧版 `nodeapi/telegraphList`
- `HTTP 202` 挑战拦截：ESPN RSS（Top News / NBA）
- 格式/超时故障：36氪官方 `/feed`（XML ParseError）及 NewsNow `36kr-quick`（`HTTP 500`）、虎嗅 `/rss/0.xml`（ReadTimeout）
- 区域合规限制：Polymarket 网页端 `/breaking`（部分节点报 `HTTP 451`，改用 `gamma-api.polymarket.com`）

### 4. 严重滞后或需二次核实的频道
- `@lutouzhongwen_rss`：实测巴菲特逝世比首发慢 **262 分钟（4.4 小时）**，绝对不能当作即时突发源。
- `@disclosetv` / `@insiderpaper` / 各类冲突 OSINT：速度较快但偶有未经证实传闻或夸张转述，重大突发必须等 `@EQNtradfi` / `@BBCBreaking` / `@AP` / 华尔街见闻 / Polymarket 交叉确认后才可定调发布。
- `@zaihuapd` / `@worldnews`：各自偏科严重（分别漏报巴菲特与凯恩），只能做特定垂直切片补充，绝不可充当全盘底座。

---

## 六、后续监控与内容生产落地指南（按垂直账号类型查表配源 + AI 过滤路由）

### 1. 按垂直账号类型直接查表配源

| 你要运营的垂直账号类型 | 必接主源（抢第 1 秒速度 + 全量喂 AI） | 必接补料源（第 2/3 波深度切角 + 中文爆款角度） | 核实兜底源 |
| :--- | :--- | :--- | :--- |
| **综合泛热点 / 国际大事件号** | TG `@EQNtradfi` + TG `@BWEnews` + X `@BBCBreaking` + X `@AP` + TG `@France24_en` + TG `@tnews365` | Google News (`US-TOP`, `WORLD`, `ZH-TOP`) + Google Trends + NewsNow (`weibo`, `baidu`, `toutiao`, `douyin`, `thepaper`) | BBC Top/World RSS + NYT + Al Jazeera + Polymarket API |
| **全球宏观 / 美股 / A股财经号** | 华尔街见闻全量 JSON (`score=1` 全接) + TG `@EQNtradfi` + TG `@financialjuice` + TG `@jin10light`/`@jin10data` + NewsNow `cls-telegraph` | TG `@eqn_tradfi_bigmoves` + TG `@clsvip` + X `@KobeissiLetter` + X `@WatcherGuru` + NewsNow (`wallstreetcn-hot`, `cls-hot`, `gelonghui`) | CNBC / MarketWatch RSS + Polymarket API |
| **加密货币 / Web3 号** | TreeNews API + TG `@BWEnews` + TG `@eqn_bigmoves` + TG `@theblockbeats` + TG `@TechFlowDaily` | TG `@ChannelPANews` + TG `@Odaily_News` + TG `@foresightnews` + TG `@wublockchainenglish` + TG `@binance_announcements` | 配合金融宏观主源（防宏观联动事件漏掉） |
| **AI / 科技 / 消费电子号** | **IT之家 RSS** (`451/d`) + **Techmeme RSS** + TG `@zaihuapd` + TG `@xhqcankao` + TG `@landiansub` | TechCrunch + The Verge + Ars Technica + 9to5Mac + MacRumors + TG `@hacker_news_feed` + NewsNow (`github-trending-today`, `ithome`) | X `@testingcatalog` / `@OpenAI` / `@AnthropicAI` / `@GoogleDeepMind` |
| **娱乐 / 影视 / 明星吃瓜号** | X `@TMZ` + **Variety RSS** + **Deadline RSS** + **HollywoodReporter RSS** + X `@BBCBreaking` | Google News `ENTERTAINMENT` + NewsNow (`weibo`, `douyin`, `douban`, `baidu`, `bilibili-hot-search`) | 登录态 X 列表（`@PopBase`, `@PopCrave`, `@DiscussingFilm`, `@Dexerto`） |
| **体育号** | **BBC Sport RSS** + **Sky Sports RSS** + **Motorsport F1 RSS** + Google News `SPORTS` + TG `@fabrizioromano` | NewsNow `hupu` + `douyin` | 登录态 X 列表（`@espn`, `@BleacherReport`, `@AdamSchefter`, `@F1`） |
| **游戏 / 电竞 / 二次元号** | **IGN All RSS** + **PC Gamer RSS** + **Gematsu RSS** + **Eurogamer RSS** + **VGC RSS** | **IT之家 RSS**（游戏板块）+ NewsNow `bilibili-hot-search` | X `@IGN` / `@geoffkeighley` / `@Wario64` / `@VGC_News` |
| **科学 / 太空 / 医药科普号** | **Phys.org RSS** + **ScienceDaily RSS** + **Space.com RSS** + **STAT News RSS** | Google News `SCIENCE` + `HEALTH` + NewsNow `zhihu` / `bilibili-hot-search` | X `@NASA` / `@SpaceX` / `@nature` |
| **汽车 / 新能源号** | **Electrek RSS** + **Carscoops RSS** + **InsideEVs RSS** + **IT之家 RSS** | NewsNow (`weibo`, `baidu`, `ithome`) | X `@SawyerMerritt` |

### 2. AI 过滤与分发流水线设计规范（把“量大”转化为绝对优势）

后续自动化脚本或内容团队在消费上述全量源时，建议遵循以下 4 步处理链路：

1. **实时入窗去重与事件聚类（Event Clustering）**：
   - 将所有高频流统一归一化为 `(source, publish_time_utc, title, body, url, media)`，按语义相似度合并同一事件的多源报道，保留最早时间戳 `T0` 与全量增量素材包。
2. **多源置信度分级（P0 / P1 / P2）**：
   - **`P0` 核弹立即触发**：`5~15 分钟`内被 `>= 2` 个不同体系信源同时命中，或命中高可信首发源（`@EQNtradfi` / `@BWEnews` / `@BBCBreaking` / `@AP` / 华尔街见闻 `score>=2` / Polymarket 赔率异动），立刻推入创作。
   - **`P1` 高潜观察**：仅单个社媒快讯号发出（如 `@disclosetv`、`@insiderpaper` 或单一传闻），暂标 `待确认`，等待 5~10 分钟观察是否有第二独立源跟进后再决策，避免假新闻翻车。
   - **`P2` 垂直长尾爆点**：垂直高热源（如 ScienceDaily 突破论文、9to5Mac 实测、Electrek 新车谍照、IT之家趣味热闻）虽不一定会跨全网屠榜，但在对应垂直账号下转化极高，直接按行业标签路由。
3. **「一鱼多吃」垂直切角路由（One Event → N Vertical Angles）**：
   - 面对 P0 级超级新闻，AI 不应给所有号发同一篇通稿，而是从第 2、3 波源里自动拆出垂直切角：例如同一条“巴菲特逝世”，**财经号**写遗产配置与市场反应（见闻/`@EQNtradfi`）、**科技数码号**写库克与苹果往事（`9to5Mac`/`Techmeme`）、**大众生活号**写三个孩子与牛排馆故事（微博/百度/`IT之家`）。
4. **与本仓库现有架构的衔接说明（已落地）**：
   - 已在 [`platforms/harvesters/`](./platforms/harvesters/) 落地 6 个标准化免登适配器（`rss_harvester.py`、`telegram_harvester.py`、`wallstreetcn_harvester.py`、`newsnow_harvester.py`、`polymarket_harvester.py`、`treenews_harvester.py`），统一注册于 `HARVESTER_REGISTRY`，输出完全一致的通用帖子 Schema 并幂等写入 `harvested_social_posts`（[`CORE_MODULE_RULES.md`](./CORE_MODULE_RULES.md) 免登优先与零业务过滤入库红线）；
   - 所有具体 RSS/TG/NewsNow/见闻 订阅源统一托管在 [`config/news_sources.json`](./config/news_sources.json)（含各自 `"enabled"` 开关与推荐 `"interval_seconds"` 周期），统一采集与分源自适应调度入口见 [`platforms/harvester_runner.py`](./platforms/harvester_runner.py)（支持 `--show-schedule`、`--daemon --group all` 全源分频监控、`--daemon --sources ... --schedule ...` 自由组合自定义频率，并内置防封最低间隔保护），可直接对接 [`content_pipeline/`](./content_pipeline/) 与 [`app/harvest_viewer.py`](./app/harvest_viewer.py) 消费与浏览；
   - **2026-12-03 扩容实证更新**：已将本文档中全部经实测具备实时性与完整正文的可用信源正式接入定时配置——RSS 增至 **`49` 路**（新增 `cnbc_breaking` 与 `US/GB/JP/TW/KR` 5 区 Google Trends `<ht:news_item>` 关联新闻与原文提取）、Telegram 增至 **`35` 路**（新增 `@binance_announcements`/`@clsvip`/`@jin10data`/`@bricsnews`/`@solidot`/`@NewlearnerChannel`/`@AI_Copilot_Channel`/`@worldnews`/`@liveuamap`/`@osintdefender`）、华尔街见闻增至 **`2` 路**（新增 `a-stock-channel`）、NewsNow 增至 **`25` 路**（新增实测可补全长文的 `cls-depth`/`wallstreetcn-news`/`tencent-hot`）、X 免登实时大 V 池扩至 **`25` 位**（新增 13 位经实测返回实时流的跨界大 V）；同时将免登返回 2025 年旧帖的 `14` 个 X 账号、外链为空的 `9` 个 NewsNow 榜、401 受限的知乎直连 API 与重度重合的见闻/TG 分流记入拒接清单。
