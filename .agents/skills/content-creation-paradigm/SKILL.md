---
name: content-creation-paradigm
description: >-
  Use whenever designing a new content skill, writing or refining content-generation
  prompts, calibrating taste/quality judges, running blind A/B evaluations, or doing
  autonomous creative iteration. Forces reading CONTENT_CREATION_GUIDE.md first and
  checking its closed-loop paradigm before taking action.
---

# 内容创作与审美迭代强制前置检查

凡涉及新内容流程设计、内容提示词打磨、裁判尺子校准、盲测评估或自主创作迭代，**动手前必须先执行两步**：

1. **先通读唯一真源**：用 `read_file` 完整阅读 [`CONTENT_CREATION_GUIDE.md`](../../../CONTENT_CREATION_GUIDE.md)（涉及 `skills/` 目录时同步读 [`skills/README.md`](../../../skills/README.md)），一切细则以真源为准，不凭记忆发挥。
2. **动手前在方案中显式核对 4 件事**：
   - **真问题归因**：本次改动是否来自“零背景冷读截停 / 绝对标准抽检与跨写手同质化检查 / 人机分歧尸检 / 单变量删减或边界破坏验证”之一（而非拍脑袋加规则）？输入载体与素材信息量是否过关？
   - **架构边界**：是否坚持“公共内容生成跨平台中立、末端分发层再做平台筛选与微调”？写手设计是否遵循极简抽象底座 + 风格分明的多写手池（允许单写手风格稳定、靠不同写手拉开多样性；纯抽象「动作 + 边界」、避免前置思考字段污染正文语感）？
   - **裁判与隔离**：校准标签是否 100% 来自决策者盲选？盲评是否满足“同素材对决 + 冷读优先 + 正反互换 + 保留差不多/都不行出口”，并在全新空白隔离上下文锁定固定模型档位（禁用 `inherit`）？规则改动是否配单变量正反边界探针与外样本终审？
   - **先对齐再跑批**：多轮自主迭代前，是否已向决策者明确汇报前提、判断标准与计划并获批准？
