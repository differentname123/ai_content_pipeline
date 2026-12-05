# -*- coding: utf-8 -*-
"""Skill #1 (荒诞奇观与极限反差锚定法 v1.0) 独立端到端运行脚本。

严格正交隔离：不修改 `platforms/` 与 `content_pipeline/` 稳态底座；
复用仓库单一真源数据库与模型网关入口，全流程自动落盘至 `runs/`。
"""

import argparse
import json
import re
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

SKILL_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SKILL_DIR.parent.parent
RUNS_DIR = SKILL_DIR / "runs"

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.ai_api.model_api import generate_content
from common.mongo_db.mongo_base import gen_db_object
from common.post_utils import strip_inline_media_placeholders

NOISE_LINE_PREFIXES = (
    "Read full article",
    "Comments",
    "To display this content from YouTube",
    "One of your browser extensions seems to be blocking",
    "Enable JavaScript",
)

PRE_GATE_MODEL = "gemini-aistudio-api-key-3-flash-preview"
PRE_GATE_FALLBACKS = ["gemini-aistudio-3-flash-preview"]

WRITER_MODEL = "gemini-aistudio-4-hydrogen"
WRITER_FALLBACKS = ["gemini-aistudio-api-key-4-hydrogen", "gemini-web-3.8-flash-thinking-max"]

JUDGE_PRIMARY_MODEL = "gpt-5.6-max"
JUDGE_EXPLICIT_FALLBACK_MODEL = "gemini-web-3.1-pro-thinking-max"

PRE_GATE_V1 = """你是【高反差事实与荒诞错位】专精技能的前置准入裁判。
唯一职责：严守入口，只放行同时满足以下全部原则的极少数高张力原始原料；宁可返回 0 条，绝不放宽凑数。

准入原则（必须同时满足）：
1. **核心错位强烈**：事件存在违背直觉的鲜明反差（如预期与现实严重背离、微小代价撬动巨大后果、行为逻辑与结局荒谬反转、或个体遭遇与庞大体系剧烈碰撞）。
2. **正文自带超越标题的实质纹理**：素材正文必须包含至少两到三个互不重复的具体过程节点（如反常现场细节、关键原话、时间差、准确数字刻度或荒诞结局），**严禁放行三两句话复述标题的空壳短讯，也严禁放行仅靠一两句转述旧闻加网友盖楼评论凑字数的二手论坛讨论帖**。
3. **跨圈层瞬时可读**：不依赖晦涩专业行话，普通聪明读者几秒内即可直觉感受到其中的荒诞、爽感或冲击力。
4. **事实出处清晰**：核心动作、数字与结果有明确事实依据，非模糊传闻、纯情绪口水或常规科普问答。

明确拦截：
- 符合常规预期的日常动态、例行财报/政策科普问答或普通赛事/行情播报；
- 去掉标题后正文仅剩两三句概括、缺乏具体场景与行为细节的单薄短讯；
- 仅有简短传闻转述、靠大量网友评论堆砌字数的社区讨论帖；
- 离开外部视频或图片后文字本身缺乏独立冲突链条的帖子；
- 事实高度存疑的八卦或纯情绪宣泄。

请审查以下 {n} 条素材，输出严格JSON：
{{
  "passed": [
    {{"id": 编号, "contrast_axis": "一句话点出核心反差轴", "story_nodes": "简述正文超越标题的实质节点", "source_type": "primary_report 或 kol_micropost", "confidence": "high或medium"}}
  ],
  "borderline_rejected": [
    {{"id": 编号, "why_rejected": "触犯哪条准入原则"}}
  ]
}}

候选素材列表：
{cards}"""

GEN_V1 = """你是一位极擅长用极简短文引爆真实奇闻与硬核反差的中文原创作者，正在运用【高反差事实与荒诞错位】技法创作。

核心创作原则（严格遵循）：
1. **你是矿工，不是新闻压缩机**：绝不要试图概括全文、报完所有国家名单、机构全称、配角或次要条款。把原始素材当矿场，只挖出最能剧烈碰撞的 **2～3 颗核心事实、数字刻度或辛辣原话**，其余打断节奏的细枝末节统统狠心删掉。
2. **剿灭翻译腔，保留原文最刺眼的锋芒**：严禁把多层修饰塞进超过 15 字的“……的……的”超长定语里，必须彻底拆成干脆利落的口语短句，分成 **2～3 个短自然段**（每段 1～2 句），让转折像一拍拍递进的重拳打出来。原文里最具冲击力的原话、奇葩动作或具体细节必须原汁原味留住，绝不稀释成模糊平淡的官样概括。
3. **前钩后炸，高潮落地立刻闭嘴**：第一句直接把最反直觉的动作、数字或原话甩到读者脸上；结尾必须停在这件事最荒诞、最反讽或最让人倒吸凉气的真实高潮瞬间，落定即停笔——绝不虎头蛇尾（把炸点放开头、后半段滑坡成条款说明书），也绝不在结尾补写旁白、总结、金句或反问。
4. **守死证据边界**：所有动作、原话、数字与因果必须有原文明确支撑——严禁脑补当事人动机或心理；严禁把原文带限定语的推测、调查或技术配置升级成已坐实的罪名、必然结果或确定日期；严禁把并列事件硬拧成未证实因果链；严禁为了简短删掉会改变性质的关键限定条件（如法定替代选项、适用门槛或未证实声明）；严禁跨案例拼贴。
5. **短而狠**：严格控制在 100～210 字，字字有信息量，绝不注水。

请基于以下完整原始素材，一次性写出 **2 个截然不同结构切口的成品版本**（都必须达到“放进真实信息流让人一秒停滑、忍不住转发或吐槽”的绝对优秀水准，绝不交差写新闻摘要）。
只输出严格JSON：
{{"drafts": [{{"id": 1, "angle": "结构切口", "text": "成品正文（保留自然分段换行）"}}, {{"id": 2, "angle": "结构切口", "text": "成品正文（保留自然分段换行）"}}]}}

完整原始素材：
{source_text}"""

POST_GATE_V1 = """你是【高反差事实与荒诞错位】专精技能的独立终审主编。
你的职责是做**客观、冷静、高区分度的绝对标准裁决**：绝不对平庸资讯、弱反差素材或事实硬伤放水，但也绝不把“克制白描、靠高反差真实事实本身引爆”的顶级短成品误判为“新闻压缩”。

请对照【完整原始素材】，从四个相互独立的维度逐项审查以下 2 篇待终审成品：

1. **fact_ok（事实底线，布尔值）**：
   - 核对核心数字、主体归属、关键原话与因果链是否忠于完整原始素材。
   - 凡出现实质性造谣、张冠李戴、凭空脑补动机、删掉改变性质的关键限定条件、或把未坐实的推测/调查/技术配置升级成定罪或必然结论，必须判 `false`；
   - 允许流畅准确的中文大白话意译与合乎常识的简明概括，不做律师式吹毛求疵。

2. **voice_clean（活人语感与零旁白，布尔值）**：
   - 像聪明真人随手讲了一件离谱真事：去公文导语、去新闻播报腔、去冗长翻译腔定语、去廉价营销号套话；
   - 不强求花哨辞藻，**克制干脆、在高潮事实落地处立刻停笔**恰是本技法的顶级语感；
   - 凡出现“引发热议/值得深思”类套话、作者结尾硬点评/强行抖包袱/升华，或把政策条款/背景堆成枯燥说明书，一律判 `false`。

3. **contrast_punch（反差冲击与成稿张力，1.0～10.0分）**：
   - 评估事件本身的荒诞/错位硬度，以及成稿的首句抓力与结尾高潮落点：
     - `<= 7.5`：普通新闻播报、常规政策科普、日常苦情账本，或把好素材写平了、结尾滑坡成枯燥条款；
     - `7.6～8.4`：有反差、通顺干净，但主线不够聚焦、高潮张力尚未彻底打穿，还差临门一脚；
     - `>= 8.5`：事件反差本身极硬，开头一秒拽住眼球，中段干净推进，结尾精准停在最荒诞/最反讽/最震撼的真实高潮上（无需作者加戏，事实本身就让人笑出声、倒吸凉气或立刻想转给朋友）。

4. **share_trigger（真实传播冲动，布尔值）**：
   - 站在没耐心的真实信息流读者视角：刷到这条时，你会不会真的停下来看完，并产生“卧槽这也能发生？”的转发或进评论区吐槽冲动？（仅因“信息有用/值得了解”不算 `true`。）

放行硬规则：
- 唯有同时满足 `fact_ok == true` 且 `voice_clean == true` 且 `share_trigger == true` 且 `contrast_punch >= 8.5`，才准判 `PUBLISH_BEST`（选出最强的 1 篇）；其余一律判 `KILL_ALL`。

只输出严格JSON：
{{
  "decision": "PUBLISH_BEST 或 KILL_ALL",
  "best_id": 1,
  "scores": {{
    "1": {{"contrast_punch": 0.0, "fact_ok": true, "voice_clean": true, "share_trigger": true, "fact_issues": "无或具体硬伤", "verdict": "一句客观直白的判断依据"}},
    "2": {{"contrast_punch": 0.0, "fact_ok": true, "voice_clean": true, "share_trigger": true, "fact_issues": "无或具体硬伤", "verdict": "一句客观直白的判断依据"}}
  }}
}}

完整原始素材（与写作端100%同源未截断）：
{source_text}

待终审成品：
{drafts}"""


def extract_clean_body(doc: dict, cap: int = 4000) -> str:
    """提取去重净洗后的正文，消除 RSS/Telegram 外链帖前导重复与抓取噪点。"""
    content = doc.get("content") or {}
    if isinstance(content, dict):
        title = (content.get("title") or "").strip()
        raw = strip_inline_media_placeholders(content.get("text_content") or "").strip()
    else:
        title = (doc.get("title") or "").strip()
        raw = strip_inline_media_placeholders(str(content)).strip()

    marker = "【原帖关联外链全文"
    if marker in raw:
        after = raw[raw.find(marker):]
        nl = after.find("\n")
        linked_body = after[nl + 1 :].strip() if nl != -1 else after.strip()
        if len(linked_body) >= 300:
            raw = linked_body

    lines = []
    for ln in raw.splitlines():
        s = ln.strip()
        if not s:
            lines.append("")
            continue
        if any(s.startswith(prefix) for prefix in NOISE_LINE_PREFIXES):
            continue
        if s.startswith("👉") and "Read more:" in s:
            continue
        lines.append(s)

    cleaned = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()
    if title and not cleaned.lower().startswith(title[:30].lower()):
        full = f"{title}\n{cleaned}".strip()
    else:
        full = cleaned or title
    return full[:cap]


def build_pre_gate_excerpt(doc: dict, head_len: int = 650, tail_len: int = 300) -> tuple[str, int]:
    """为前置准入构建首中双窗摘录，防止埋在正文后半段的核心冲突被截断盲杀。"""
    full = extract_clean_body(doc, cap=20000)
    total_len = len(full)
    if total_len <= head_len + tail_len + 80:
        return full, total_len
    mid_start = min(max(head_len, int(total_len * 0.45)), total_len - tail_len)
    excerpt = full[:head_len].rstrip() + "\n[...中段摘录...]\n" + full[mid_start : mid_start + tail_len].strip()
    return excerpt, total_len


def parse_json_loose(raw_text: str) -> dict:
    """容错解析模型输出中的 JSON 块，失败返回空字典（由下游 Fail-Closed 处理）。"""
    if not raw_text:
        return {}
    cleaned = re.sub(r"^<escape>|</escape>$", "", raw_text.strip()).strip()
    match = re.search(r"\{[\s\S]*\}", cleaned)
    if not match:
        return {}
    try:
        parsed = json.loads(match.group(0))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def load_history_post_ids(runs_dir: Path) -> set[str]:
    """读取历史运行记录中已处理过的 post_id，避免重复选题。"""
    seen: set[str] = set()
    if not runs_dir.exists():
        return seen
    for path in runs_dir.glob("run_*.json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        for item in data.get("cases") or []:
            if item.get("post_id"):
                seen.add(str(item["post_id"]))
    return seen


def _get_sub_source(doc: dict) -> str:
    meta = doc.get("metadata") or {}
    return str(
        meta.get("sub_source")
        or meta.get("channel")
        or meta.get("feed_id")
        or meta.get("subreddit")
        or doc.get("source")
        or "default"
    )


def sample_balanced_pool(
    hours: int,
    pool_size: int,
    min_len: int,
    exclude_ids: set[str],
    fetch_limit: int = 12000,
) -> tuple[list[dict], dict[str, int]]:
    """第一层：平台大类优先、类内子源轮询的跨平台均衡采样。"""
    col = gen_db_object().get_collection("harvested_social_posts")
    since_ts = int(time.time()) - max(1, hours) * 3600
    raw_docs = list(
        col.find(
            {"publish_time": {"$gte": since_ts}},
            {"post_id": 1, "source": 1, "content": 1, "metadata": 1, "publish_time": 1},
        )
        .sort("publish_time", -1)
        .limit(fetch_limit)
    )

    by_platform_sub: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    seen_norm: set[str] = set()

    for doc in raw_docs:
        pid = str(doc.get("post_id") or "")
        if not pid or pid in exclude_ids:
            continue
        body = extract_clean_body(doc, cap=4000)
        if len(body) < min_len:
            continue
        norm = re.sub(r"\W+", "", body[:90].lower())[:26]
        if len(norm) < 5 or norm in seen_norm:
            continue
        seen_norm.add(norm)
        by_platform_sub[str(doc.get("source") or "unknown")][_get_sub_source(doc)].append(doc)

    platform_queues: dict[str, list[dict]] = {}
    for src, sub_map in by_platform_sub.items():
        queue: list[dict] = []
        sub_keys = sorted(sub_map.keys())
        idx = 0
        while True:
            added = False
            for sk in sub_keys:
                if idx < len(sub_map[sk]):
                    queue.append(sub_map[sk][idx])
                    added = True
            if not added:
                break
            idx += 1
        platform_queues[src] = queue

    pool: list[dict] = []
    mix: dict[str, int] = defaultdict(int)
    platforms = sorted(platform_queues.keys())
    pi = 0
    while len(pool) < pool_size:
        added = False
        for src in platforms:
            if pi < len(platform_queues[src]) and len(pool) < pool_size:
                picked = platform_queues[src][pi]
                pool.append(picked)
                mix[str(picked.get("source") or "unknown")] += 1
                added = True
        if not added:
            break
        pi += 1

    return pool, dict(mix)


def judge_cross_family(src_text: str, drafts_raw: str) -> tuple[str, str | None, float, str]:
    """第四层：跨家族终审调用，禁止静默降级，异常显式标记。"""
    prompt = POST_GATE_V1.format(source_text=src_text, drafts=drafts_raw)
    t0 = time.perf_counter()

    r1 = generate_content(
        prompt,
        model=JUDGE_PRIMARY_MODEL,
        fallback_model_list=[],
        max_retries_per_model=1,
        timeout=80,
    )
    if r1["status"].startswith("✅") and (r1.get("content") or "").strip():
        return "OK_GPT5.6", r1["metrics"].get("model_used"), round(time.perf_counter() - t0, 2), r1["content"]

    r2 = generate_content(
        prompt,
        model=JUDGE_EXPLICIT_FALLBACK_MODEL,
        fallback_model_list=[],
        max_retries_per_model=1,
        timeout=110,
    )
    if r2["status"].startswith("✅") and (r2.get("content") or "").strip():
        return "FALLBACK_EXPLICIT_PRO3.1", r2["metrics"].get("model_used"), round(time.perf_counter() - t0, 2), r2["content"]

    err = {
        "primary_error": r1.get("error_history"),
        "fallback_error": r2.get("error_history"),
    }
    return "JUDGE_UNAVAILABLE", None, round(time.perf_counter() - t0, 2), json.dumps(err, ensure_ascii=False)


def evaluate_publish_gate(judge_status: str, judge_raw: str, drafts_raw: str) -> dict:
    """确定性双保险 Fail-Closed 门禁：llm_decision 与四维子项必须同时达标。"""
    if judge_status == "JUDGE_UNAVAILABLE":
        return {
            "decision": "KILL_ALL",
            "llm_decision": None,
            "decision_conflict": False,
            "best_id": None,
            "best_punch": -1.0,
            "best_text": "",
            "best_angle": "",
            "best_scores": {},
            "all_scores": {},
        }

    judge_obj = parse_json_loose(judge_raw)
    llm_decision = str(judge_obj.get("decision") or "").strip()
    scores = judge_obj.get("scores") or {}

    draft_map: dict[str, dict] = {}
    for item in (parse_json_loose(drafts_raw).get("drafts") or []):
        draft_map[str(item.get("id"))] = item

    sub_pass_candidates: list[tuple[float, str, dict]] = []
    any_best_id, any_best_cp, any_best_info = None, -1.0, {}

    for draft_id, info in scores.items():
        if not isinstance(info, dict):
            continue
        try:
            cp = float(info.get("contrast_punch") or 0.0)
        except (TypeError, ValueError):
            cp = 0.0
        if cp > any_best_cp:
            any_best_cp = cp
            any_best_id = str(draft_id)
            any_best_info = info

        if (
            info.get("fact_ok") is True
            and info.get("voice_clean") is True
            and info.get("share_trigger") is True
            and cp >= 8.5
        ):
            sub_pass_candidates.append((cp, str(draft_id), info))

    sub_pass_candidates.sort(key=lambda x: x[0], reverse=True)
    sub_fields_pass = len(sub_pass_candidates) > 0
    decision_conflict = sub_fields_pass and (llm_decision != "PUBLISH_BEST")

    if llm_decision == "PUBLISH_BEST" and sub_fields_pass:
        _, chosen_id, chosen_info = sub_pass_candidates[0]
        final_decision = "PUBLISH_BEST"
        chosen_cp = float(chosen_info.get("contrast_punch") or 0.0)
    else:
        chosen_id = sub_pass_candidates[0][1] if sub_fields_pass else any_best_id
        chosen_info = sub_pass_candidates[0][2] if sub_fields_pass else any_best_info
        chosen_cp = sub_pass_candidates[0][0] if sub_fields_pass else any_best_cp
        final_decision = "KILL_ALL"

    chosen_draft = draft_map.get(str(chosen_id)) or {}
    return {
        "decision": final_decision,
        "llm_decision": llm_decision or None,
        "decision_conflict": decision_conflict,
        "best_id": chosen_id,
        "best_punch": chosen_cp,
        "best_text": chosen_draft.get("text") or "",
        "best_angle": chosen_draft.get("angle") or "",
        "best_scores": chosen_info,
        "all_scores": scores,
    }


def _format_run_markdown(trace: dict) -> str:
    lines = [
        f"# Skill #1 运行报告（`{trace['run_id']}`）",
        "",
        f"- **运行时间**: {trace['timestamp']}",
        f"- **模式**: `{'DRY_RUN' if trace['dry_run'] else 'FULL_E2E'}` | **回溯窗口**: `{trace['params']['hours']}h` | **仅一手长文 (`--primary-only`)**: `{trace['params']['primary_only']}`",
        f"- **漏斗统计**: 均衡采样 `{trace['pool_size']}` 条 -> Pre-Gate 通过 `{trace['pre_gate']['passed_count']}` 条 -> 送审 `{len(trace['cases'])}` 条 -> **最终放行 `{len(trace['published'])}` 篇**",
        f"- **平台分布**: `{json.dumps(trace['pool_mix'], ensure_ascii=False)}`",
        "",
        "## 一、最终放行成品 (`PUBLISH_BEST`)",
        "",
    ]
    if not trace["published"]:
        lines.append("本批次未产生同时满足四维标准与零冲突 Fail-Closed 门禁的成品（`0` 放行，宁缺毋滥）。")
    else:
        for idx, item in enumerate(trace["published"], 1):
            lines.extend([
                f"### {idx}. [{item['source']}] `{item['post_id']}` | `punch={item['best_punch']}` | 裁判 `{item['judge_status']}`",
                f"- 原文标题头: {item['title_head']}",
                f"- 反差轴: {item['contrast_axis']}",
                f"- 裁判评语: {item['best_scores'].get('verdict')}",
                "",
                "```text",
                item["best_text"],
                "```",
                "",
            ])

    lines.extend(["## 二、全部送审明细（含拦截与冲突记录）", ""])
    for case in trace["cases"]:
        gate = case.get("gate") or {}
        bs = gate.get("best_scores") or {}
        lines.append(
            f"- **{gate.get('decision')}** (`llm={gate.get('llm_decision')}`, conflict=`{gate.get('decision_conflict')}`) | "
            f"[{case['source']}] `{case['post_id']}` | punch=`{gate.get('best_punch')}` | "
            f"fact=`{bs.get('fact_ok')}` voice=`{bs.get('voice_clean')}` share=`{bs.get('share_trigger')}` | "
            f"原因: {bs.get('verdict') or case.get('error') or '-'}"
        )
    return "\n".join(lines) + "\n"


def save_run_outputs(trace: dict) -> tuple[Path, Path]:
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = RUNS_DIR / f"{trace['run_id']}.json"
    md_path = RUNS_DIR / f"{trace['run_id']}.md"
    json_path.write_text(json.dumps(trace, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(_format_run_markdown(trace), encoding="utf-8")
    return json_path, md_path


def run_pipeline(args: argparse.Namespace) -> dict:
    run_id = datetime.now().strftime("run_%Y%m%d_%H%M%S")
    exclude_ids = load_history_post_ids(RUNS_DIR) if args.exclude_history else set()
    pool, mix = sample_balanced_pool(
        hours=args.hours,
        pool_size=args.pool_size,
        min_len=args.min_len,
        exclude_ids=exclude_ids,
    )

    trace: dict = {
        "run_id": run_id,
        "skill": "skill_01_high_contrast_v1.0",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "dry_run": bool(args.dry_run),
        "params": {
            "hours": args.hours,
            "pool_size": args.pool_size,
            "min_len": args.min_len,
            "max_generate": args.max_generate,
            "primary_only": bool(args.primary_only),
            "exclude_history": bool(args.exclude_history),
        },
        "excluded_history_count": len(exclude_ids),
        "pool_size": len(pool),
        "pool_mix": mix,
        "sampled_post_ids": [str(d.get("post_id")) for d in pool],
        "pre_gate": {"model": None, "time": 0.0, "passed_count": 0, "selected_count": 0, "raw": ""},
        "cases": [],
        "published": [],
    }

    if args.dry_run or not pool:
        trace["sample_previews"] = [
            {
                "post_id": d.get("post_id"),
                "source": d.get("source"),
                "clean_len": len(extract_clean_body(d, cap=4000)),
                "head": extract_clean_body(d, cap=120).splitlines()[0] if extract_clean_body(d, cap=120) else "",
            }
            for d in pool[:10]
        ]
        save_run_outputs(trace)
        return trace

    cards = []
    for idx, doc in enumerate(pool, 1):
        excerpt, total_len = build_pre_gate_excerpt(doc)
        cards.append(f"[{idx}] ({doc.get('source')}, 正文总长{total_len}字)\n{excerpt}")

    t0 = time.perf_counter()
    r_pg = generate_content(
        PRE_GATE_V1.format(n=len(cards), cards="\n\n---\n".join(cards)),
        model=PRE_GATE_MODEL,
        fallback_model_list=PRE_GATE_FALLBACKS,
        max_retries_per_model=2,
        timeout=90,
    )
    pg_time = round(time.perf_counter() - t0, 2)
    pg_raw = r_pg.get("content") or ""
    pg_obj = parse_json_loose(pg_raw)
    passed_items = pg_obj.get("passed") or []

    if args.primary_only:
        candidates = [it for it in passed_items if it.get("source_type") == "primary_report"]
    else:
        candidates = sorted(
            passed_items,
            key=lambda x: (
                0 if x.get("source_type") == "primary_report" else 1,
                0 if x.get("confidence") == "high" else 1,
            ),
        )

    trace["pre_gate"] = {
        "model": r_pg["metrics"].get("model_used"),
        "status": r_pg.get("status"),
        "time": pg_time,
        "passed_count": len(passed_items),
        "selected_count": min(len(candidates), args.max_generate),
        "parsed": pg_obj,
        "raw": pg_raw,
    }
    save_run_outputs(trace)

    for item in candidates[: args.max_generate]:
        idx = int(item.get("id") or 0)
        if not (1 <= idx <= len(pool)):
            continue
        doc = pool[idx - 1]
        src_text = extract_clean_body(doc, cap=4000)
        title_head = (src_text.splitlines()[0][:60] if src_text else "")

        tw0 = time.perf_counter()
        rw = generate_content(
            GEN_V1.format(source_text=src_text),
            model=WRITER_MODEL,
            fallback_model_list=WRITER_FALLBACKS,
            max_retries_per_model=2,
            timeout=110,
        )
        wt = round(time.perf_counter() - tw0, 2)
        drafts_raw = rw.get("content") or ""

        if not (rw["status"].startswith("✅") and drafts_raw.strip()):
            trace["cases"].append({
                "post_id": doc.get("post_id"),
                "source": doc.get("source"),
                "title_head": title_head,
                "source_type": item.get("source_type"),
                "contrast_axis": item.get("contrast_axis"),
                "writer_status": rw.get("status"),
                "writer_model": rw["metrics"].get("model_used"),
                "writer_time": wt,
                "error": rw.get("error_history"),
                "gate": {"decision": "WRITER_FAILED"},
            })
            save_run_outputs(trace)
            continue

        j_status, j_model, jt, j_raw = judge_cross_family(src_text, drafts_raw)
        gate = evaluate_publish_gate(j_status, j_raw, drafts_raw)

        case_rec = {
            "post_id": doc.get("post_id"),
            "source": doc.get("source"),
            "title_head": title_head,
            "source_type": item.get("source_type"),
            "contrast_axis": item.get("contrast_axis"),
            "source_len": len(src_text),
            "writer_model": rw["metrics"].get("model_used"),
            "writer_time": wt,
            "drafts_raw": drafts_raw,
            "judge_status": j_status,
            "judge_model": j_model,
            "judge_time": jt,
            "judge_raw": j_raw,
            "gate": gate,
        }
        trace["cases"].append(case_rec)
        if gate["decision"] == "PUBLISH_BEST":
            trace["published"].append({
                "post_id": doc.get("post_id"),
                "source": doc.get("source"),
                "title_head": title_head,
                "source_type": item.get("source_type"),
                "contrast_axis": item.get("contrast_axis"),
                "judge_status": j_status,
                "best_punch": gate["best_punch"],
                "best_angle": gate["best_angle"],
                "best_text": gate["best_text"],
                "best_scores": gate["best_scores"],
            })
        save_run_outputs(trace)

    return trace


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="运行 Skill #1（荒诞奇观与极限反差锚定法 v1.0）")
    parser.add_argument("--hours", type=int, default=48, help="从 MongoDB 回溯抓取的小时窗口（默认 48）")
    parser.add_argument("--pool-size", type=int, default=80, help="跨平台均衡采样数量（默认 80）")
    parser.add_argument("--min-len", type=int, default=260, help="清洗后正文最低字数门槛（默认 260）")
    parser.add_argument("--max-generate", type=int, default=6, help="每轮最多送审生成条目数（默认 6）")
    parser.add_argument("--primary-only", action="store_true", help="仅处理 source_type=primary_report 的一手长文")
    parser.add_argument(
        "--exclude-history",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="是否自动跳过 runs/ 目录历史已处理过的 post_id（默认开启，可用 --no-exclude-history 关闭）",
    )
    parser.add_argument("--dry-run", action="store_true", help="仅执行第一层均衡采样与净洗检验，不调用任何大模型")
    return parser


def main() -> int:
    args = build_arg_parser().parse_args()
    trace = run_pipeline(args)
    json_path, md_path = save_run_outputs(trace)
    print(
        f"[Skill #1 v1.0] run_id={trace['run_id']} | sampled={trace['pool_size']} "
        f"| pre_gate={trace['pre_gate']['passed_count']} | tested={len(trace['cases'])} "
        f"| published={len(trace['published'])}"
    )
    print(f"Trace JSON: {json_path}")
    print(f"Report MD : {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
