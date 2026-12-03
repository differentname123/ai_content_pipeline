# `promotion` — 极简并行 2 表独立推广工作台

> **4 个彻底解耦的并行任务**（零擅自限制与前置过滤、每批 20 篇全量初筛、全链路判断留因、领即不可逆零重发）：
> - **`collect`（搜帖）**：按 `promo_items.keywords` 搜帖，不截断已从接口拉回的评论，公共库合并上限提升至 500 条并优先保护新评
> - **`patrol`（巡逻）**：按时间排序全量巡逻近 24 小时及未首查评论，客观保存全部楼中楼子回复（含我方自己的回复），并把拉回的新评论与最新详情同步更新回公共原帖库
> - **`generate`（生成）**：彻底拆为两条独立分支全量执行（提示词框架后续可按需自由重写）——
>   - 分支 A（原帖与路人评论，含新增评论 ≥ 5 条增量重算）：每批 20 篇调 [batch_screen.md](../prompt/promotion/batch_screen.md) 初筛，过筛后再单帖调 [reply_post_and_comments.md](../prompt/promotion/reply_post_and_comments.md) 精写，全部过与不过原因均落库；
>   - 分支 B（追问回复）：读取巡逻客观存下的楼中楼对话全集、原关联标的（无论启停）与当前全部可用标的清单，独立调 [reply_followup.md](../prompt/promotion/reply_followup.md) 判断并锁定原发评账号。
> - **`dispatch`（发送）**：先查账号资格（停用或连续折叠跳过）→ 按先专用后通用原子领取 → 领即不可逆锁定，失败或断电绝不退回重发

---

## 直接在代码里点击运行（无需命令行）

1. **录入选品**：修改 `promotion/select_items.py` 顶部 `ACTION = "save"` 与 `ITEM_FORM`，直接运行文件；
2. **启动推广任务**：直接运行 `promotion/runner.py`——顶部【运行配置区】默认已设为 `RUN_MODE = "once"`、`RUN_TASKS = ["collect", "patrol", "generate"]`（自动运行搜帖、巡逻、生成三个任务，不发评）。
   - 需要后台持续循环跑：把顶部 `RUN_MODE` 改成 `"daemon"`；
   - 需要开放自动发评：把 `"dispatch"` 加进 `RUN_TASKS`；
   - 需要检查或扫码登录账号：把 `RUN_MODE` 改成 `"check_account"` 或 `"login"`。
