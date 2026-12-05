# `promotion` — 常驻串行独立推广工作台

> **极简正交架构**：全部启用账号后台常驻独立 Chrome 会话（空闲等待自动切换空白页释放 SPA 内存），通过单线程固定间隔串行调度独立运行 3 个互不耦合的微流程（仅读写专属 `promo_items` 与 `promo_posts` 两张表，1 分钟巡检一次，单号日限 24 条；可通过 `can_comment: False` 将账号设为专职他号抽检）：
> - **微流程 1（`browse_comment` / 搜看评，固定每小时 1 轮）**：轮换搜索 1 个关键词 → [card_screen.md](../prompt/promotion/card_screen.md) 挑出前 N 篇卡片 → 在搜索页直接点击卡片弹原装详情窗 + 滚轮看前排评论 → [reply_post_and_comments.md](../prompt/promotion/reply_post_and_comments.md) 当场决定评主帖或回复眼前指定评论（每轮至多 1 条）
> - **微流程 2（`reply_followup` / 通知追问，固定每小时 1 轮）**：点击左侧「通知 → 评论和@」→ 发现网友对自己的新追问 → [reply_followup.md](../prompt/promotion/reply_followup.md) 严格匹配追问预制回复母句池并当场行内回复（每轮至多 1 条；未匹配或含网址强制跳过）
> - **微流程 3（`verify_others` / 抽检他号，固定每 2 小时 1 轮）**：抽检其他账号发出已满 30 分钟且尚未查验的评论（每条一生只查 1 次，最多翻扫 100 条公开评论，连续折叠自动暂停发评）

---

## 直接在代码里点击运行（无需命令行）

1. **录入选品**：修改 `promotion/select_items.py` 顶部 `ACTION = "save"` 与 `ITEM_FORM`，直接运行文件；
2. **启动推广工作台**：直接运行 `promotion/runner.py`——顶部【运行配置区】默认已设为 `RUN_MODE = "daemon"`、`HEADLESS = False`（推荐把 Chrome 放在 Windows 虚拟桌面 2 常驻，零抢焦点）。
   - 单次执行一轮：`RUN_MODE = "once"`（可配 `DRY_RUN = True` 预演不真实发送）；
   - 立即做一次他号抽检：`RUN_MODE = "spot_check"`；
   - 只看运行总览：`RUN_MODE = "status"`；
   - 扫码登录/过验证并解除冷却：`RUN_MODE = "login"`、`TARGET_ACCOUNT = "xhs_post_1"`（或 `"xhs_pull"`）。
