# `promotion` — 极简并行 2 表独立推广工作台

> **4 个彻底解耦的并行任务**（各自从数据库拉取自己关心的数据独立运行，通过原子更新协作）：
> - **`collect`（搜帖）**：读取上游在选品表 `promo_items.keywords` 填好的关键词，搜帖存入只读公共原帖库 `harvested_social_posts`
> - **`patrol`（巡逻）**：独立观察号查已发评论是否被折叠，并把回复我方评论的新网友追问写入 `promo_posts.incoming_comments`
> - **`generate`（生成）**：读取外部抽象提示词 [reply_generation.md](../prompt/promotion/reply_generation.md)，一帖一次调用大模型统判主帖与所有未处理评论（统一为 `post` 与 `comment` 两类）
> - **`dispatch`（发送）**：发评号轮转发送 `ready` 评论（连续折叠达到阈值自动跳过暂停该账号）

---

## 一、极简文件结构（6 个核心模块 + 1 个外部提示词）

- `promotion/config.py`：显式集中配置（观察号/发评账号、周期、单批数量、截断保护、连续折叠阈值、超时回收）
- `promotion/safety_gate.py`：确定性公域引流/违规黑话门禁（无任何字数限制）
- `promotion/store.py`：`promo_items` + `promo_posts` 两表原子读写仓储
- `promotion/workers.py`：4 个并行独立任务的扁平实现（`collect_posts`、`patrol_comments`、`generate_replies`、`dispatch_replies`）
- `promotion/select_items.py`：待推广选品库管理命令行
- `promotion/runner.py`：统一总览、单次运行、并行守护与扫码登录入口
- `prompt/promotion/reply_generation.md`：纯抽象原则的外部提示词模板

---

## 二、常用操作速查

```bash
# 1. 查看中文运行总览（默认安全只读）
python promotion/runner.py

# 2. 录入或启停商品（在 select_items.py 填好含 keywords 的选品表单）
python promotion/select_items.py --action save
python promotion/select_items.py --action list

# 3. 扫码登录观察号或发评号
python promotion/runner.py --login xhs_post_1
python promotion/runner.py --check-account

# 4. 并行启动全部 4 个独立任务（或只启其中某几个）
python promotion/runner.py --daemon
python promotion/runner.py --daemon --tasks collect,generate

# 5. 单次调试某一个或全部模块
python promotion/runner.py --once --dry-run
python promotion/runner.py --once --tasks generate
```
