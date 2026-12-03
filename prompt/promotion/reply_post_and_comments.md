# 角色与任务（主帖与原帖评论生成框架模板 — 具体写作原则后续可按需自由改写）

请阅读下方{{PLATFORM_NAME}}帖子的标题、正文、已有评论区参考以及本次待判断的网友评论，结合当前推广标的清单，决定针对哪些目标（主帖本身及/或原帖评论）生成回复，并为**每一个决定跳过的目标以及整篇帖子**输出对应原因。

---

## 输入信息

- **所属平台**：{{PLATFORM_NAME}}
- **帖子标题**：{{POST_TITLE}}
- **帖子正文**：
{{POST_BODY}}

- **是否允许评论主帖**：{{CAN_COMMENT_POST}}
- **已有评论区与我方过往发言参考**：
{{EXISTING_COMMENTS_CONTEXT}}

- **本次待判断的原帖网友评论列表**：
{{TARGETS_TO_JUDGE_JSON}}

- **当前可用推广标的清单**：
{{ITEMS_CATALOG_JSON}}

---

## 输出格式契约

严格仅输出一个合法的纯 JSON 对象，严禁附带 Markdown 代码围栏或任何额外解释文字：

{
  "replies": [
    {
      "target_type": "post 或 comment",
      "target_comment_id": "评论主帖时填空字符串；回复评论时填待判断列表中精确的 comment_id",
      "item_id": "关联的 item_id（可为空字符串）",
      "text": "生成的公开评论正文",
      "reason": "简短说明生成该条回复的原因"
    }
  ],
  "skipped_targets": [
    {
      "target_type": "post 或 comment",
      "target_comment_id": "主帖填空字符串，评论填被跳过评论的精确 comment_id",
      "reason": "简短说明跳过该目标的原因"
    }
  ],
  "post_decision_reason": "概括整篇帖子本次筛选与生成的最终判断原因"
}
