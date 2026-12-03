# `promotion` — 真人节奏自动化引流与推广工作台

> **模块官方定性（必读）**：  
> 本目录是独立部署在 `ai_content_pipeline` 内的**通用、高内聚、可插拔推广与获客工作台**，**不绑定于某一个特定导购网站或外部项目**。  
> 核心规律始终是：**「选出真正好用的候选标的 → 用公共拉取能力搜需求帖 → AI 生成客观安全真人回复 → 多账号隔离发送 + 观测者风控保护 + 第三方独立验存」**。实体好物、AI 会员/虚拟服务、课程工具均可按同一数据结构统一录入和推广。

---

## 一、模块分工与解耦结构（改顶部配置直接运行）

四个核心步骤相互彻底正交解耦，分别通过独立状态集合协作，全部无需命令行参数，直接修改对应文件顶部的配置区即可运行：

1. **模块一：待推广选品台（[select_items.py](./select_items.py) / [item_manager.py](./item_manager.py)）**  
   - 统一录入与启用/停用实体商品或虚拟服务，支持卖点详情、搜索关键词与本地配图自动归档到 `promotion/data/item_images/`，写入本机 MongoDB 独立集合 `promo_items`。
2. **模块二：定向内容拉取（[collect_posts.py](./collect_posts.py)）**  
   - 读取启用中推广标的的 `keywords`，直接复用主仓库统一拉取调度入口 [harvester_runner.py](../platforms/harvester_runner.py) 与小红书拉取适配器 [xiaohongshu_harvester.py](../platforms/harvesters/xiaohongshu_harvester.py)。
   - 拉回来的帖子标题、正文、作者、赞藏评、真实发布时间、IP 属地与评论楼层，按统一格式存入本仓库公共帖子表 `harvested_social_posts`。
3. **模块三：AI 评论生成与合规门禁（[generate_replies.py](./generate_replies.py) / [safety_gate.py](./safety_gate.py)）**  
   - 对公共帖子表 `harvested_social_posts` **严格只读**，过滤商业带货主帖，优先挑选评论区正在问价或求助的楼层。
   - 先做零成本关键词初筛，再复用主仓库统一大模型网关生成大白话分享草稿，强制通过安全违禁词门禁后写入独立评论台账 `promo_replies`（扫描游标记在 `promo_post_scans`）。
4. **模块四：多账号发送 + 观测者护航 + 第三方验存（[dispatch_and_verify.py](./dispatch_and_verify.py) / [observer.py](./observer.py) / [platform_actions.py](./platform_actions.py)）**  
   - **发送前**：观测者检查每小时/每天限额、最小发评间隔、未验存积压数与账号健康度。
   - **发送中**：多账号隔离故障域，用 MongoDB 原子抢占锁防重复回复同一目标；复用底层浏览器动作引擎 [xhs_actions.py](../platforms/xhs_actions.py)（原生直连、不走系统代理）。
   - **发送后**：第三方独立验存强制要求“观察视角目录 != 发评账号目录”，确认评论真正公开可见而非被暗吞；一旦触发风控、掉线或连续暗吞，立即熔断并暂停对应单号，其余健康号照常运行。

---

## 二、数据集合与会话目录约定

- **MongoDB 数据库**：直接复用本机已有配置（`crawler_data`），与公共帖子库 `harvested_social_posts` 物理隔离，推广工作台独享以下 5 张集合（均由 [store.py](./store.py) 统一维护）：
  - `promo_items`：待推广商品/服务选品库
  - `promo_post_scans`：原帖扫描游标与增量重扫记录
  - `promo_replies`：生成草稿、审核态、原子抢占锁、发送结果与第三方验存状态
  - `promo_accounts`：各账号配额与健康熔断态
  - `promo_observer_logs`：观测者动作、告警与买家追问记录
- **浏览器登录会话目录**：统一存放在仓库根目录 `browser_sessions/` 下（已被 `.gitignore` 忽略），由使用者自行命名保存；其中专用拉取号目录已在 `config/config.json` 中通过 `xhs_pull_browser_session_dir` 配置指向 `./browser_sessions/xhs_pull`。

---

## 三、开发与运营必须死守的安全与合规底线

1. **只传“纯真人客观算价分享”，绝不发硬广**：  
   - 严禁在公域评论区出现“私信我 / 看主页 / 加微信 / 发链接 / 搜公众号”等触发语义吞评与封号的违禁词（由 [safety_gate.py](./safety_gate.py) 硬拦截）。
2. **严守个体户零资金交易与真实表达底线**：  
   - 所有对外文案与 AI 生成内容**严禁出现“返现 / 现金补贴 / 自动提现 / 秒到账 / 防失联 / 推手赚钱”等违规或虚构资金承诺**；只如实讲清实付算价、使用门槛与真实缺点。
3. **只读消费公共帖子库，职责彻底隔离**：  
   - `promotion` 模块绝不修改 `harvested_social_posts` 原帖结构或向原帖集合写回工作流状态；所有平台浏览器操作统一下沉到 `platforms/` 对应动作层，调度、观测者与门禁保持平台无关。

---

## 四、同目录参考文档

- [全平台窄缝通路与避坑审核结论.md](./全平台窄缝通路与避坑审核结论.md)：前期全部推广途径与平台的红线排雷总结（明确哪些硬刚做法必封/必踢，哪些细缝通路真实可用）。
