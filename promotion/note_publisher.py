# -*- coding: utf-8 -*-
"""
小红书定时原创图文生成与自动发布守护模块 (`promotion/note_publisher.py`)
======================================================================
每轮自动生成并错峰发布 2 篇强共鸣原创图文（1 篇拼团单图真截图线 + 1 篇好货 3 图干货轮播线）：
- 文案切口、视觉主题配色、纸纹底纹、尾页卡样式、截图参数均跨轮轮换，彻底防同图/洗稿查重；
- 内置确定性红线门禁（拦截违禁词、跨模态词、Emoji、超长标题、高重复标题）与 24h 风控熔断保护；
- 复用 `common.llm_gateway.call_llm_json`、`common.daemon.run_daemon_loop` 与 `platforms.xhs_actions`。
"""
import argparse
from datetime import datetime
import json
from pathlib import Path
import random
import re
import shutil
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.common_utils import DEFAULT_LOG_DIR, DEFAULT_SESSION_ROOT, setup_logger
from common.daemon import compute_jittered_interval, interruptible_sleep, run_daemon_loop
from common.llm_gateway import call_llm_json, render_prompt_template
from platforms.xhs_actions import XhsBrowserSession, open_xhs_persistent_page
from promotion.config import ACCOUNTS

# ==============================================================================
# 【运行配置区】直接修改下方变量后在 IDE 运行本文件即可，或通过命令行参数覆盖
# ==============================================================================

RUN_MODE = "daemon"          # 可选: "daemon" (定时循环) | "once" (立即跑1轮) | "dry_run" (仅生成与制图，不真发)
TARGET_ACCOUNT = "xhs_post_2"

# 注意：按 XIAOHONGSHU_OPERATIONS.md 实证，新号 24h 发 8 篇（每 6 小时 2 篇）存在较高风控/静默挂起风险，
# 建议先观察首日状态；如需降频稳态运营，可将此处改为 12.0 或 24.0
INTERVAL_HOURS = 6.0
JITTER_RATIO = 0.04          # 约 ±15 分钟自然随机抖动，防固定整点指纹
POSTS_PER_ROUND = 2          # 每轮产出并发布篇数（2 = 1篇拼团 + 1篇好货商品）
GAP_BETWEEN_POSTS_SEC = 480  # 同轮两篇之间错峰间隔秒数（默认 8 分钟，防短时连发静默挂起）

# 尾页白话路径档位：
# - "direct" : 平时聊天软件的「订阅 / 看文章」里（健康号首选，直白度最高）
# - "strict" : 平时看文章的地方（敏感期/防连坐最稳妥档位）
TAIL_CARD_SAFE_MODE = "direct"

# 浏览器运行模式：
# - True（推荐，默认）：纯后台静默无头模式（--headless=new），从启动到每 6h/12h 运行全程 0 弹窗、0 抢焦点，空闲自动释放锁
# - False           ：常驻单实例桌面 Chrome（仅启动时打开 1 次窗口，最小化/放虚拟桌面 2 后永不再弹出抢焦点）
HEADLESS = True
DELAY_FIRST_ROUND = False    # True=启动后先等待 1 个周期再发首轮（刚手工发完帖子时建议开启）
ENABLE_PREFLIGHT_GUARD = True
LLM_MODEL_GROUP = "medium"   # 统一走 model=None + preset_model_group 容灾路由
RISK_COOLDOWN_SEC = 24 * 3600

# ==============================================================================

PROMPT_REL_PATH = "promotion/generate_xhs_note.md"
SOURCE_OA_IMAGE = _PROJECT_ROOT / "docs" / "xhs_operations" / "source" / "oa_raw_source.jpg"
STATE_FILE_PATH = DEFAULT_LOG_DIR / "xhs_note_publisher_state.json"
MEDIA_ROOT_DIR = DEFAULT_LOG_DIR / "xhs_auto_notes_media"
FORENSICS_DIR = DEFAULT_LOG_DIR / "forensics"
MAX_HISTORY_RECORDS = 200
MAX_MEDIA_ROUNDS = 60
MAX_FORENSICS_FILES = 10

W, H = 1080, 1440
FONT_BOLD = r"C:\Windows\Fonts\msyhbd.ttc"
FONT_REG = r"C:\Windows\Fonts\msyh.ttc"
FONT_KAI = r"C:\Windows\Fonts\simkai.ttf"

# 12 个拼团生活痛点切口（轮换使用，防文案同质化）
GROUP_ANGLES: Tuple[str, ...] = (
    "买抽纸/洗衣液凑三人团总卡在最后一人，发家族群长辈点半天怕麻烦、发同事群欠人情",
    "半夜或加班回家下单三人团，挂到超时自动退款导致白等一场，还得原价重买",
    "算清拼团“伪优惠”陷阱：有些标多人团折算单抽/单斤比日常装还贵，先算单位价再跟团",
    "独居租房买日用刚需，一人用不了大箱生鲜但抽纸垃圾袋很适合凑单，卡一人时怎么体面搞定",
    "家里有娃/养宠家庭高频消耗湿巾、棉柔巾和垃圾袋，经常需要快速凑三人团不想挨个求人",
    "社恐上班族不想在微信群或朋友圈发“帮我点一下”链接，自己默默把差一人拼齐的小办法",
    "宿舍学生党/合租室友平时各自下单卫生纸、洗洁精，遇到多人团差一人的低打扰凑单习惯",
    "周末大扫除前集中补货厨房纸、除菌液和抹布，开团时间选对午休晚饭后比半夜稳得多",
    "父母帮买日用品总因为凑不齐三人团原价付款，帮家里整理一个不求人的极简留存方式",
    "每次还差一人就超时的时候心态最炸，对比“干等超时”与“用固定互拼记录”的省心差距",
    "拒绝冲动为了凑单硬买不需要的零食，只把抽纸、卷纸、洗衣液这类铁定用完的刚需拿去拼团",
    "月底盘点生活开销发现光靠改掉“差一人就原价买”的习惯，一年日用能省下好几顿饭钱",
)

# 12 个好货核价与避坑切口（轮换使用，防文案同质化）
DEALS_ANGLES: Tuple[str, ...] = (
    "打开历史订单直接“再来一单”的隐形亏法：半年拉账对比同款抽纸差价高达两三成",
    "大桶洗衣液配“送两袋小样”套路拆解：总价除以总斤数反比单买大瓶补充装还贵",
    "抽纸规格暗缩水实录：外观一样却从100抽变75抽、纸幅窄一圈，买前五秒算单抽单价",
    "“用完见底才救急下单”最容易挨宰：家里余量剩三分之一时提前一周对照日常价",
    "垃圾袋按“卷数”买最容易踩雷：同样100只薄如蝉翼一提就漏，对比单只克重与加厚款",
    "零食水饮“多件多折”迷魂阵：算清每100g/每500ml单价，很多组合装反比单买平时价更贵",
    "厨房纸、洗洁精、柔顺剂这类保质期长的家清用品，认准真好价一次囤1到2个月最稳",
    "洗发水沐浴露小规格旅行装与正装补充装对比，看成分表和净含量再对照平时价位下手",
    "湿巾和棉柔巾的“大包低价”错觉：对比克重、含水率与尺寸大小，不被低总价迷惑",
    "外卖顺手带纸巾和日常提前核价补货的半年账单对比，小钱攒起来也是一笔大开销",
    "电商大促凑满减反买了一堆闲置品：不如平时只看刚需日常真好价，缺啥核啥不乱买",
    "独居一平米储物柜的理性囤货法：不占地方、不囤临期品，只盯高频刚需的真实好价区间",
)

# 6 套独立莫兰迪 / 杂志风配色方案
VISUAL_THEMES: Tuple[Dict[str, Tuple[int, int, int]], ...] = (
    {
        "name": "sage_terracotta",
        "bg": (242, 246, 244),
        "bg_pattern": (228, 236, 232),
        "card_bg": (251, 252, 250),
        "card_border": (208, 220, 214),
        "primary": (46, 94, 78),
        "accent": (198, 72, 46),
        "text_dark": (34, 42, 39),
        "text_muted": (108, 118, 113),
        "tint_a": (238, 245, 241),
        "tint_b": (252, 243, 238),
        "tint_c": (241, 244, 248),
        "pill_bg": (46, 94, 78),
        "pill_fg": (250, 250, 246),
        "tape": (138, 184, 162),
    },
    {
        "name": "oat_espresso",
        "bg": (247, 243, 236),
        "bg_pattern": (234, 227, 216),
        "card_bg": (253, 251, 246),
        "card_border": (222, 213, 199),
        "primary": (126, 79, 52),
        "accent": (196, 82, 50),
        "text_dark": (48, 40, 35),
        "text_muted": (122, 112, 104),
        "tint_a": (249, 244, 236),
        "tint_b": (244, 246, 241),
        "tint_c": (248, 241, 238),
        "pill_bg": (126, 79, 52),
        "pill_fg": (252, 249, 244),
        "tape": (205, 174, 140),
    },
    {
        "name": "slate_amber",
        "bg": (241, 244, 248),
        "bg_pattern": (226, 232, 240),
        "card_bg": (251, 252, 254),
        "card_border": (207, 216, 228),
        "primary": (52, 82, 116),
        "accent": (202, 96, 44),
        "text_dark": (33, 40, 50),
        "text_muted": (105, 114, 126),
        "tint_a": (238, 243, 249),
        "tint_b": (252, 244, 237),
        "tint_c": (240, 246, 243),
        "pill_bg": (52, 82, 116),
        "pill_fg": (250, 252, 254),
        "tape": (152, 178, 206),
    },
    {
        "name": "olive_clay",
        "bg": (244, 245, 238),
        "bg_pattern": (229, 231, 219),
        "card_bg": (252, 252, 247),
        "card_border": (214, 217, 200),
        "primary": (84, 102, 58),
        "accent": (188, 78, 52),
        "text_dark": (40, 44, 34),
        "text_muted": (114, 118, 106),
        "tint_a": (242, 245, 234),
        "tint_b": (251, 242, 236),
        "tint_c": (239, 243, 244),
        "pill_bg": (84, 102, 58),
        "pill_fg": (251, 252, 247),
        "tape": (169, 184, 142),
    },
    {
        "name": "rosewood_cream",
        "bg": (248, 242, 241),
        "bg_pattern": (235, 224, 222),
        "card_bg": (254, 251, 250),
        "card_border": (226, 212, 210),
        "primary": (122, 66, 72),
        "accent": (196, 72, 54),
        "text_dark": (48, 38, 40),
        "text_muted": (124, 110, 112),
        "tint_a": (250, 241, 240),
        "tint_b": (242, 245, 241),
        "tint_c": (248, 244, 236),
        "pill_bg": (122, 66, 72),
        "pill_fg": (254, 251, 250),
        "tape": (208, 166, 168),
    },
    {
        "name": "teal_sand",
        "bg": (239, 246, 246),
        "bg_pattern": (222, 235, 235),
        "card_bg": (250, 253, 253),
        "card_border": (202, 220, 220),
        "primary": (38, 102, 106),
        "accent": (204, 88, 48),
        "text_dark": (30, 44, 46),
        "text_muted": (100, 118, 119),
        "tint_a": (235, 245, 245),
        "tint_b": (252, 243, 236),
        "tint_c": (241, 244, 248),
        "pill_bg": (38, 102, 106),
        "pill_fg": (250, 253, 253),
        "tape": (136, 190, 192),
    },
)

BG_PATTERNS: Tuple[str, ...] = ("grid", "dots", "lines", "clean")
TAIL_STYLES: Tuple[str, ...] = ("binder_holes", "top_tape", "notebook_margin", "clean_card")

# 全局绝对禁用词正则
_GLOBAL_FORBIDDEN_RE = re.compile(
    r"(?:微信|威信|微芯|薇信|绿泡泡|绿色软件|v信|加\s*v(?![a-z0-9])|加微|"
    r"(?<![a-z0-9])(?:vx|wx|pdd|yyds)(?![a-z0-9])|"
    r"公众号|公重号|宫中号|公粽号|订阅号|拼多多|小红书引流|"
    r"搜|顶部找|蹲低价|低价|神价|薅羊毛|福利红包|专属优惠|返现|提现|"
    r"私信我|加我|点击链接|https?://|www\.|家人们谁懂|绝绝子|宝藏神器)",
    re.IGNORECASE,
)

# 拼团单图（真微信截图路线）额外跨模态隔离禁用词
_GROUP_CROSS_MODAL_RE = re.compile(
    r"(?:聊天软件|订阅|看文章|好价商品|红圈|点进去|怎么找|看图|找这四个字|找上面|找到图上)"
)


def _get_logger():
    return setup_logger(app_name="xhs_note_publisher")


def _contains_emoji(text: str) -> bool:
    for ch in text:
        cp = ord(ch)
        if cp > 0xFFFF:
            return True
        if 0x2600 <= cp <= 0x27BF or cp == 0xFE0F:
            return True
    return False


def _char_jaccard(a: str, b: str) -> float:
    sa = {ch for ch in str(a or "").strip() if not ch.isspace()}
    sb = {ch for ch in str(b or "").strip() if not ch.isspace()}
    if not sa or not sb:
        return 0.0
    return len(sa & sb) / len(sa | sb)


def validate_generated_note(
    data: Any,
    track: str,
    recent_titles: Sequence[str] = (),
) -> Tuple[bool, str]:
    """
    确定性硬红线门禁：校验结构完整性、标题长度/去重、全局违禁词、跨模态隔离词与无 Emoji 约束。
    """
    if not isinstance(data, dict):
        return False, "输出必须是 JSON 对象"

    title = str(data.get("title") or "").strip()
    body = str(data.get("body") or "").strip()
    tags = data.get("tags")

    if not title or len(title) > 20:
        return False, f"title 长度必须在 1~20 字之间，当前={len(title)}"
    if len(body) < 80:
        return False, f"body 内容过短（当前 {len(body)} 字），需要有真实场景细节与共鸣"
    if not isinstance(tags, list) or not (3 <= len(tags) <= 6):
        return False, "tags 必须是包含 3~6 个词的数组"

    for old_t in list(recent_titles)[-30:]:
        if _char_jaccard(title, old_t) >= 0.65:
            return False, f"title「{title}」与历史标题「{old_t}」过于相似，请换角度重写"

    image_texts: List[str] = []
    all_texts: List[str] = [title, body] + [str(t or "") for t in tags]

    if track == "group_oa":
        req_keys = ("card_pill", "card_title_l1", "card_title_l2", "card_sub", "card_foot1", "card_foot2")
        for k in req_keys:
            val = str(data.get(k) or "").strip()
            if not val:
                return False, f"缺少必填字段: {k}"
            image_texts.append(val)
            all_texts.append(val)
    elif track == "deals_carousel":
        for k in ("s1_pill", "s1_h1", "s1_h2", "s1_sub", "s2_pill", "s2_h1", "s2_h2", "s3_title", "s3_benefit", "s3_note"):
            val = str(data.get(k) or "").strip()
            if not val:
                return False, f"缺少必填字段: {k}"
            image_texts.append(val)
            all_texts.append(val)
        s1_cards = data.get("s1_cards")
        if not isinstance(s1_cards, list) or len(s1_cards) != 3:
            return False, "s1_cards 必须是包含 3 个对象的数组"
        for idx, card in enumerate(s1_cards):
            if not isinstance(card, dict) or not str(card.get("title") or "").strip() or not str(card.get("body") or "").strip():
                return False, f"s1_cards[{idx}] 缺少 title 或 body"
            image_texts.extend([str(card["title"]), str(card["body"])])
            all_texts.extend([str(card["title"]), str(card["body"])])
        s2_items = data.get("s2_items")
        if not isinstance(s2_items, list) or len(s2_items) != 4:
            return False, "s2_items 必须是包含 4 个对象的数组"
        for idx, item in enumerate(s2_items):
            if not isinstance(item, dict) or not str(item.get("title") or "").strip() or not str(item.get("body") or "").strip():
                return False, f"s2_items[{idx}] 缺少 title 或 body"
            image_texts.extend([str(item["title"]), str(item["body"])])
            all_texts.extend([str(item["title"]), str(item["body"])])
    else:
        return False, f"未知 track: {track}"

    for txt in image_texts:
        if _contains_emoji(txt):
            return False, f"配图文案禁止包含 Emoji 字符（防乱码）: {txt[:30]}"

    joined = "\n".join(all_texts)
    m_global = _GLOBAL_FORBIDDEN_RE.search(joined)
    if m_global:
        return False, f"命中小红书全局禁用词「{m_global.group(0)}」，请彻底移除或改写"

    if track == "group_oa":
        m_cross = _GROUP_CROSS_MODAL_RE.search(joined)
        if m_cross:
            return False, f"group_oa 路线命中跨模态关联禁用词「{m_cross.group(0)}」"
    else:
        # 好货线图内严禁祈使句“点进去/打开”
        for txt in image_texts:
            if "点进去" in txt or "打开每天" in txt or "打开聊天" in txt:
                return False, f"配图严禁祈使引导词: {txt[:30]}"

    return True, ""


def _build_track_rules(track: str) -> str:
    if track == "group_oa":
        return (
            "- 本路线为【真实微信单气泡截图直给流】：图内会直接嵌入裁净的原生对话上半截截图，用户0.5秒一眼看懂。\n"
            "- **绝对跨模态隔离红线**：标题、正文、标签与封面附加文字中，**严禁出现**以下任意词语：\n"
            "  `聊天软件`、`订阅`、`看文章`、`好价商品`、`红圈`、`点进去`、`怎么找`、`看图`、`找这四个字`、`找上面`、`找到图上`。\n"
            "- 只能用100%纯中性生活分享口吻（例如「平时凑多人团不想麻烦熟人时常用的方式」「存一张自己平时用的页面记录，免得过阵子忘了」）。"
        )
    return (
        "- 本路线为【高质量3图干货轮播 + 尾页无绿泡直白卡】：前2页写扎实、可落地的日用品核价与避坑干货。\n"
        "- 第3页尾图中的路径句（`平时聊天软件的「订阅 / 看文章」里` / `「好价商品」`）由代码锁定生成；你只需输出贴合主题的 `s3_title`、`s3_benefit`、`s3_note`，"
        "且这3个字段严禁出现「点进去」「打开」等祈使词，正文末尾轻带一句“自用核价备忘放尾页”即可，正文不再复述路径词。"
    )


def generate_note_payload(
    track: str,
    angle: str,
    recent_titles: Sequence[str],
    *,
    date_label: str = "",
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    preset_model_group: str = LLM_MODEL_GROUP,
) -> Optional[Dict[str, Any]]:
    """调用大模型生成并校验单篇原创笔记数据。"""
    now_dt = datetime.now()
    eff_date = date_label or f"{now_dt.year}年{now_dt.month:02d}月"
    prompt, prompt_meta = render_prompt_template(
        PROMPT_REL_PATH,
        {
            "CURRENT_DATE_LABEL": eff_date,
            "TRACK_TYPE": track,
            "ANGLE_DESC": angle,
            "TRACK_RULES": _build_track_rules(track),
            "RECENT_TITLES_JSON": json.dumps(list(recent_titles)[-20:], ensure_ascii=False),
        },
    )

    if llm_fn is not None:
        raw = llm_fn(prompt, prompt_meta)
        ok, err = validate_generated_note(raw, track, recent_titles)
        if not ok:
            _get_logger().warning(f"⚠️ [生成门禁未通过/{track}] {err}")
            return None
        return raw

    data, trace = call_llm_json(
        prompt,
        prompt_meta=prompt_meta,
        model=None,
        preset_model_group=preset_model_group,
        expected_type=dict,
        validator=lambda obj: validate_generated_note(obj, track, recent_titles),
        schema_retries=3,
        timeout=300,
        task_label=f"xhs_auto_note_{track}",
    )
    if not isinstance(data, dict):
        _get_logger().error(f"❌ [内容生成失败/{track}] model={trace.get('model_used')} errors={trace.get('errors')}")
        return None
    return data


# ==============================================================================
# 防查重 Pillow 制图引擎（6 主题 × 4 底纹 × 4 尾页样式 × 纸纹噪点）
# ==============================================================================

def _load_font(path: str, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(path, size)


def _add_paper_grain(img: Image.Image, seed: int, strength: int = 4) -> Image.Image:
    rng = random.Random(seed)
    base = img.convert("RGB")
    sw, sh = base.width // 2, base.height // 2
    small = Image.new("RGB", (sw, sh))
    px = [(128 + d, 128 + d, 128 + d) for d in (rng.randint(-strength, strength) for _ in range(sw * sh))]
    small.putdata(px)
    noise = small.resize(base.size, Image.Resampling.BILINEAR)
    mid = Image.new("RGB", base.size, (128, 128, 128))
    out = ImageChops.add(base, ImageChops.subtract(noise, mid))
    out = ImageChops.subtract(out, ImageChops.subtract(mid, noise))
    return out


def _create_patterned_bg(theme: Dict[str, Tuple[int, int, int]], pattern: str) -> Image.Image:
    bg = theme["bg"]
    pat_c = theme["bg_pattern"]
    im = Image.new("RGB", (W, H), bg)
    d = ImageDraw.Draw(im)
    if pattern == "grid":
        for x in range(0, W, 44):
            d.line([(x, 0), (x, H)], fill=pat_c, width=1)
        for y in range(0, H, 44):
            d.line([(0, y), (W, y)], fill=pat_c, width=1)
    elif pattern == "dots":
        for y in range(20, H, 38):
            for x in range(20, W, 38):
                d.ellipse((x - 1, y - 1, x + 1, y + 1), fill=pat_c)
    elif pattern == "lines":
        for y in range(60, H, 54):
            d.line([(0, y), (W, y)], fill=pat_c, width=1)
    return im


def _wrap_text(draw: ImageDraw.ImageDraw, text: str, font: ImageFont.FreeTypeFont, max_w: int) -> List[str]:
    no_lead_punct = set("，。！？、；：」』）】》,.!?;:)")
    lines: List[str] = []
    for para in str(text or "").split("\n"):
        if not para:
            lines.append("")
            continue
        cur = ""
        for ch in para:
            cand = cur + ch
            tb = draw.textbbox((0, 0), cand, font=font)
            if tb[2] - tb[0] <= max_w or not cur:
                cur = cand
            elif ch in no_lead_punct and len(cur) >= 2:
                # 避免句末标点孤零零落到下一行行首
                lines.append(cur[:-1])
                cur = cur[-1] + ch
            else:
                lines.append(cur)
                cur = ch
        if cur:
            lines.append(cur)
    return lines


def _draw_wrapped(
    draw: ImageDraw.ImageDraw,
    xy: Tuple[int, int],
    text: str,
    font: ImageFont.FreeTypeFont,
    fill: Tuple[int, int, int],
    max_w: int,
    line_gap: int = 12,
) -> int:
    x, y = xy
    for line in _wrap_text(draw, text, font, max_w):
        if line == "":
            y += font.size // 2
            continue
        draw.text((x, y), line, font=font, fill=fill)
        tb = draw.textbbox((x, y), line, font=font)
        y = tb[3] + line_gap
    return y


def _draw_pill(
    draw: ImageDraw.ImageDraw,
    xy: Tuple[int, int],
    text: str,
    font: ImageFont.FreeTypeFont,
    bg: Tuple[int, int, int],
    fg: Tuple[int, int, int],
    pad_x: int = 24,
    pad_y: int = 11,
) -> Tuple[int, int, int, int]:
    x, y = xy
    tb = draw.textbbox((0, 0), text, font=font)
    tw, th = tb[2] - tb[0], tb[3] - tb[1]
    box = (x, y, x + tw + pad_x * 2, y + th + pad_y * 2)
    draw.rounded_rectangle(box, radius=(box[3] - box[1]) // 2, fill=bg)
    draw.text((x + pad_x - tb[0], y + pad_y - tb[1]), text, font=font, fill=fg)
    return box


def build_clean_oa_crop(extra_bottom_pad: int = 26) -> Image.Image:
    """从真实公众号原图裁剪单气泡纯净上半截（严格擦净蓝字入口并裁掉菜单栏与状态栏）。"""
    if not SOURCE_OA_IMAGE.is_file():
        raise FileNotFoundError(f"公众号母版截图不存在: {SOURCE_OA_IMAGE}")
    src = Image.open(SOURCE_OA_IMAGE).convert("RGB")
    header = src.crop((0, 52, src.width, 113))
    body = src.crop((0, 276, src.width, 524))

    bd = ImageDraw.Draw(body)
    bd.rectangle((82, 180, 392, 214), fill=(255, 255, 255))

    top_part = body.crop((0, 0, body.width, 148))
    bot_part = body.crop((0, 192, body.width, body.height))
    compact_body = Image.new("RGB", (body.width, top_part.height + bot_part.height), (237, 237, 237))
    compact_body.paste(top_part, (0, 0))
    compact_body.paste(bot_part, (0, top_part.height))

    out = Image.new("RGB", (src.width, header.height + 1 + compact_body.height + max(16, extra_bottom_pad)), (237, 237, 237))
    out.paste(header, (0, 0))
    ImageDraw.Draw(out).line([(0, header.height), (src.width, header.height)], fill=(220, 220, 220), width=1)
    out.paste(compact_body, (0, header.height + 1))
    return out


def render_group_note_image(
    note_data: Dict[str, Any],
    out_dir: Path,
    *,
    theme: Dict[str, Tuple[int, int, int]],
    pattern: str,
    seed: int,
) -> List[Path]:
    rng = random.Random(seed)
    im = _create_patterned_bg(theme, pattern)
    d = ImageDraw.Draw(im)
    d.rounded_rectangle((44, 44, W - 44, H - 44), radius=34, fill=theme["card_bg"], outline=theme["card_border"], width=3)

    f_pill = _load_font(FONT_BOLD, 27)
    f_h1 = _load_font(FONT_BOLD, 54)
    f_h2 = _load_font(FONT_BOLD, 52)
    f_sub = _load_font(FONT_REG, 29)
    f_foot1 = _load_font(FONT_BOLD, 30)
    f_foot2 = _load_font(FONT_REG, 26)

    _draw_pill(d, (88, 88), str(note_data["card_pill"]), f_pill, bg=theme["tint_a"], fg=theme["primary"])
    d.text((W - 210, 96), "自用留存", font=f_sub, fill=theme["text_muted"])

    t1 = str(note_data["card_title_l1"])
    t2 = str(note_data["card_title_l2"])
    tb1 = d.textbbox((0, 0), t1, font=f_h1)
    tb2 = d.textbbox((0, 0), t2, font=f_h2)
    d.text(((W - (tb1[2] - tb1[0])) // 2, 186), t1, font=f_h1, fill=theme["text_dark"])
    d.text(((W - (tb2[2] - tb2[0])) // 2, 264), t2, font=f_h2, fill=theme["accent"])

    sub = str(note_data["card_sub"])
    sb = d.textbbox((0, 0), sub, font=f_sub)
    d.text(((W - (sb[2] - sb[0])) // 2, 346), sub, font=f_sub, fill=theme["text_muted"])

    oa_crop = build_clean_oa_crop(extra_bottom_pad=rng.randint(20, 36))
    target_w = rng.randint(862, 896)
    target_h = int(round(oa_crop.height * (target_w / oa_crop.width)))
    oa_resized = oa_crop.resize((target_w, target_h), Image.Resampling.LANCZOS)

    paste_x = (W - target_w) // 2
    paste_y = 432
    shadow = Image.new("RGBA", (target_w + 32, target_h + 32), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle((16, 18, 16 + target_w, 18 + target_h), radius=28, fill=(28, 42, 38, 34))
    shadow = shadow.filter(ImageFilter.GaussianBlur(10))
    base_rgba = im.convert("RGBA")
    base_rgba.alpha_composite(shadow, (paste_x - 16, paste_y - 12))

    mask = Image.new("L", oa_resized.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, target_w, target_h), radius=28, fill=255)
    patch_rgba = oa_resized.convert("RGBA")
    patch_rgba.putalpha(mask)
    base_rgba.alpha_composite(patch_rgba, (paste_x, paste_y))
    ImageDraw.Draw(base_rgba).rounded_rectangle(
        (paste_x, paste_y, paste_x + target_w, paste_y + target_h),
        radius=28,
        outline=theme["card_border"] + (255,),
        width=3,
    )

    tape_w, tape_h = 220, 44
    tape = Image.new("RGBA", (tape_w, tape_h), (0, 0, 0, 0))
    ImageDraw.Draw(tape).rectangle((0, 0, tape_w, tape_h), fill=theme["tape"] + (185,))
    tape = tape.rotate(rng.uniform(-3.0, 3.0), resample=Image.Resampling.BICUBIC, expand=True)
    base_rgba.alpha_composite(tape, (paste_x + (target_w - tape.width) // 2, paste_y - tape.height // 2 + 2))
    im = base_rgba.convert("RGB")

    d = ImageDraw.Draw(im)
    foot_y = paste_y + target_h + 68
    f1 = str(note_data["card_foot1"])
    f2 = str(note_data["card_foot2"])
    fb1 = d.textbbox((0, 0), f1, font=f_foot1)
    fb2 = d.textbbox((0, 0), f2, font=f_foot2)
    d.text(((W - (fb1[2] - fb1[0])) // 2, foot_y), f1, font=f_foot1, fill=theme["primary"])
    d.text(((W - (fb2[2] - fb2[0])) // 2, foot_y + 52), f2, font=f_foot2, fill=theme["text_muted"])

    final_im = _add_paper_grain(im, seed=seed, strength=4)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "group_oa.png"
    final_im.save(out_path, format="PNG")
    return [out_path]


def _draw_deals_header(
    d: ImageDraw.ImageDraw,
    theme: Dict[str, Tuple[int, int, int]],
    pill_text: str,
    page_tag: str,
    h1: str,
    h2: str,
    subtitle: Optional[str] = None,
) -> int:
    f_pill = _load_font(FONT_BOLD, 27)
    f_page = _load_font(FONT_BOLD, 30)
    f_title = _load_font(FONT_BOLD, 54)
    f_sub = _load_font(FONT_REG, 28)

    _draw_pill(d, (88, 92), pill_text, f_pill, bg=theme["pill_bg"], fg=theme["pill_fg"])
    pb = d.textbbox((0, 0), page_tag, font=f_page)
    d.text((W - 92 - (pb[2] - pb[0]), 104), page_tag, font=f_page, fill=theme["primary"])

    d.text((88, 184), h1, font=f_title, fill=theme["text_dark"])
    d.text((88, 256), h2, font=f_title, fill=theme["accent"])

    cur_y = 338
    if subtitle:
        cur_y = _draw_wrapped(d, (88, cur_y), subtitle, f_sub, theme["text_muted"], W - 176, line_gap=10)
        cur_y += 12
    d.line([(88, cur_y), (W - 88, cur_y)], fill=theme["primary"], width=3)
    return cur_y + 32


def render_deals_carousel_images(
    note_data: Dict[str, Any],
    out_dir: Path,
    *,
    theme: Dict[str, Tuple[int, int, int]],
    pattern: str,
    tail_style: str,
    safe_mode: str,
    seed: int,
    date_label: str,
) -> List[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    paths: List[Path] = []

    # --- 第 1 页：强共鸣避坑封面 ---
    im1 = _create_patterned_bg(theme, pattern)
    d1 = ImageDraw.Draw(im1)
    d1.rounded_rectangle((46, 46, W - 46, H - 46), radius=34, fill=theme["card_bg"], outline=theme["card_border"], width=3)
    y = _draw_deals_header(
        d1,
        theme,
        str(note_data["s1_pill"]),
        "01 / 03",
        str(note_data["s1_h1"]),
        str(note_data["s1_h2"]),
        str(note_data["s1_sub"]),
    )
    f_ct = _load_font(FONT_BOLD, 33)
    f_cb = _load_font(FONT_REG, 28)
    f_foot = _load_font(FONT_BOLD, 27)
    tints = (
        (theme["tint_a"], theme["primary"]),
        (theme["tint_b"], theme["accent"]),
        (theme["tint_c"], theme["primary"]),
    )
    for idx, card in enumerate(note_data["s1_cards"]):
        bg_c, acc_c = tints[idx % 3]
        lines = _wrap_text(d1, str(card["body"]), f_cb, W - 244)
        card_h = 102 + len(lines) * 40 + 22
        d1.rounded_rectangle((88, y, W - 88, y + card_h), radius=24, fill=bg_c)
        d1.rounded_rectangle((88, y + 22, 98, y + card_h - 22), radius=5, fill=acc_c)
        d1.text((124, y + 26), str(card["title"]), font=f_ct, fill=acc_c)
        _draw_wrapped(d1, (124, y + 82), str(card["body"]), f_cb, theme["text_dark"], W - 244, line_gap=11)
        y += card_h + 26
    foot1 = "左滑看第 2 页核价清单与第 3 页自用备忘  ->"
    fb1 = d1.textbbox((0, 0), foot1, font=f_foot)
    d1.text(((W - (fb1[2] - fb1[0])) // 2, H - 116), foot1, font=f_foot, fill=theme["text_muted"])
    p1 = out_dir / "deals_s1.png"
    _add_paper_grain(im1, seed=seed + 1, strength=4).save(p1, format="PNG")
    paths.append(p1)

    # --- 第 2 页：分类核价清单 ---
    im2 = _create_patterned_bg(theme, pattern)
    d2 = ImageDraw.Draw(im2)
    d2.rounded_rectangle((46, 46, W - 46, H - 46), radius=34, fill=theme["card_bg"], outline=theme["card_border"], width=3)
    y2 = _draw_deals_header(
        d2,
        theme,
        str(note_data["s2_pill"]),
        "02 / 03",
        str(note_data["s2_h1"]),
        str(note_data["s2_h2"]),
        None,
    )
    f_it = _load_font(FONT_BOLD, 31)
    f_ib = _load_font(FONT_REG, 26)
    for idx, item in enumerate(note_data["s2_items"]):
        lines = _wrap_text(d2, str(item["body"]), f_ib, W - 240)
        card_h = 88 + len(lines) * 37 + 18
        bg_c = theme["tint_a"] if idx % 2 == 0 else theme["tint_b"] if idx == 3 else theme["card_bg"]
        d2.rounded_rectangle((88, y2, W - 88, y2 + card_h), radius=22, fill=bg_c, outline=theme["card_border"], width=2)
        d2.text((120, y2 + 22), str(item["title"]), font=f_it, fill=theme["primary"] if idx < 3 else theme["accent"])
        _draw_wrapped(d2, (120, y2 + 72), str(item["body"]), f_ib, theme["text_dark"], W - 240, line_gap=10)
        y2 += card_h + 20
    foot2 = "左滑最后一页，存一张自用核价备忘  ->"
    fb2 = d2.textbbox((0, 0), foot2, font=f_foot)
    d2.text(((W - (fb2[2] - fb2[0])) // 2, H - 116), foot2, font=f_foot, fill=theme["text_muted"])
    p2 = out_dir / "deals_s2.png"
    _add_paper_grain(im2, seed=seed + 2, strength=4).save(p2, format="PNG")
    paths.append(p2)

    # --- 第 3 页：尾页无绿泡直白白话卡（样式轮换防模板查重） ---
    im3 = _create_patterned_bg(theme, pattern)
    d3 = ImageDraw.Draw(im3)
    card_l, card_t, card_r, card_b = 78, 88, W - 78, H - 88
    d3.rounded_rectangle((card_l + 10, card_t + 12, card_r + 10, card_b + 12), radius=34, fill=theme["bg_pattern"])
    d3.rounded_rectangle((card_l, card_t, card_r, card_b), radius=34, fill=theme["card_bg"], outline=theme["card_border"], width=3)

    if tail_style == "binder_holes":
        for i in range(6):
            hx = card_l + 120 + i * 136
            hy = card_t + 54
            d3.ellipse((hx - 17, hy - 19, hx + 17, hy + 15), fill=theme["bg_pattern"])
            d3.ellipse((hx - 15, hy - 15, hx + 15, hy + 15), fill=theme["bg"], outline=theme["card_border"], width=2)
    elif tail_style == "notebook_margin":
        d3.line([(card_l + 56, card_t + 36), (card_l + 56, card_b - 36)], fill=theme["card_border"], width=3)
    elif tail_style == "top_tape":
        rgba3 = im3.convert("RGBA")
        tape = Image.new("RGBA", (240, 48), (0, 0, 0, 0))
        ImageDraw.Draw(tape).rectangle((0, 0, 240, 48), fill=theme["tape"] + (190,))
        tape = tape.rotate(-2.0, resample=Image.Resampling.BICUBIC, expand=True)
        rgba3.alpha_composite(tape, ((W - tape.width) // 2, card_t - tape.height // 2))
        im3 = rgba3.convert("RGB")
        d3 = ImageDraw.Draw(im3)

    f_top_l = _load_font(FONT_BOLD, 30)
    f_top_r = _load_font(FONT_BOLD, 28)
    f_title = _load_font(FONT_KAI, 50)
    f_green = _load_font(FONT_BOLD, 42)
    f_mid = _load_font(FONT_REG, 38)
    f_hero = _load_font(FONT_BOLD, 76)
    f_blue = _load_font(FONT_BOLD, 34)
    f_note = _load_font(FONT_REG, 28)
    f_stamp = _load_font(FONT_KAI, 27)

    d3.text((card_l + 82, card_t + 122), "日用核价  ·  自用备忘", font=f_top_l, fill=theme["primary"])
    rb = d3.textbbox((0, 0), "03 / 03", font=f_top_r)
    d3.text((card_r - 72 - (rb[2] - rb[0]), card_t + 124), "03 / 03", font=f_top_r, fill=theme["text_muted"])
    d3.line([(card_l + 82, card_t + 186), (card_r - 72, card_t + 186)], fill=theme["card_border"], width=2)

    for ly in range(card_t + 260, card_b - 130, 88):
        d3.line([(card_l + 78, ly), (card_r - 68, ly)], fill=theme["bg"], width=2)

    def _center(txt: str, y_pos: int, fnt: ImageFont.FreeTypeFont, color: Tuple[int, int, int]) -> None:
        tb = d3.textbbox((0, 0), txt, font=fnt)
        d3.text(((W - (tb[2] - tb[0])) // 2, y_pos), txt, font=fnt, fill=color)

    path_line = "平时聊天软件的「订阅 / 看文章」里" if safe_mode == "direct" else "平时看文章的地方"
    _center(str(note_data["s3_title"]), 360, f_title, theme["text_dark"])
    _center(path_line, 495, f_green, (30, 122, 76))
    _center("找下面这四个字", 590, f_mid, theme["text_dark"])

    hl_box = (card_l + 116, 686, card_r - 116, 858)
    d3.rounded_rectangle(hl_box, radius=26, fill=theme["tint_b"], outline=theme["accent"], width=3)
    hero_txt = "「 好 价 商 品 」"
    hb = d3.textbbox((0, 0), hero_txt, font=f_hero)
    d3.text(
        ((W - (hb[2] - hb[0])) // 2 - hb[0], (hl_box[1] + hl_box[3] - (hb[3] - hb[1])) // 2 - hb[1]),
        hero_txt,
        font=f_hero,
        fill=(198, 61, 39),
    )

    _center(str(note_data["s3_benefit"]), 936, f_blue, (42, 86, 122))
    _center(str(note_data["s3_note"]), 1076, f_note, theme["text_muted"])

    stamp_txt = f"{date_label} 自用留存"
    sb = d3.textbbox((0, 0), stamp_txt, font=f_stamp)
    sw, sh = sb[2] - sb[0] + 34, sb[3] - sb[1] + 22
    sx, sy = card_r - 78 - sw, card_b - 92 - sh
    d3.rounded_rectangle((sx, sy, sx + sw, sy + sh), radius=10, outline=theme["card_border"], width=2)
    d3.text((sx + 17 - sb[0], sy + 11 - sb[1]), stamp_txt, font=f_stamp, fill=theme["text_muted"])

    p3 = out_dir / "deals_s3.png"
    _add_paper_grain(im3, seed=seed + 3, strength=4).save(p3, format="PNG")
    paths.append(p3)
    return paths


# ==============================================================================
# 小红书发布与前检引擎（复现实证验证过的 Shadow DOM + PUT ros-upload 逻辑）
# ==============================================================================

def _has_captcha_or_risk(page: Any) -> str:
    try:
        text = page.evaluate("() => (document.body && document.body.innerText) || ''") or ""
    except Exception:
        return ""
    for kw in ("安全验证", "请完成验证", "滑块验证", "账号异常", "禁止发笔记", "违反社区规范", "登录已过期", "扫码登录"):
        if kw in text:
            return kw
    return ""


def _read_toasts(page: Any) -> List[str]:
    try:
        items = page.evaluate(
            """() => {
              const els = document.querySelectorAll('.d-toast, [class*="toast"], [class*="message"], [class*="modal"], .d-modal');
              const res = [];
              for (const el of els) {
                const r = el.getBoundingClientRect();
                const st = window.getComputedStyle(el);
                if (r.width > 0 && r.height > 0 && st.display !== 'none' && st.visibility !== 'hidden') {
                  const t = (el.innerText || '').replace(/\\s+/g, ' ').trim();
                  if (t && !res.includes(t)) res.push(t.slice(0, 200));
                }
              }
              return res;
            }"""
        )
        return items or []
    except Exception:
        return []


def _save_publish_forensics(page: Any, tag: str) -> str:
    """保存发布失败现场截图到有界目录 `logs/forensics`，并自动清理旧文件。"""
    try:
        FORENSICS_DIR.mkdir(parents=True, exist_ok=True)
        safe_tag = re.sub(r"[^a-zA-Z0-9_-]+", "_", str(tag or "fail")).strip("_") or "fail"
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = FORENSICS_DIR / f"xhs_pub_fail_{stamp}_{safe_tag}.png"
        page.screenshot(path=str(out_path), full_page=False)
        files = sorted(FORENSICS_DIR.glob("xhs_pub_fail_*.png"), key=lambda p: p.stat().st_mtime)
        while len(files) > MAX_FORENSICS_FILES:
            victim = files.pop(0)
            victim.unlink(missing_ok=True)
        return str(out_path)
    except Exception:
        return ""


def _evaluate_main_world(page: Any, expression: str, arg: Any = None) -> Any:
    """跨 Patchright / Playwright 执行主世界 JS，必要时自动回退标准 evaluate 调用。"""
    try:
        return page.evaluate(expression, arg, isolated_context=False)
    except TypeError:
        if arg is None:
            return page.evaluate(expression)
        return page.evaluate(expression, arg)


def _rect_valid(rect: Any) -> Optional[Dict[str, float]]:
    if not isinstance(rect, dict):
        return None
    try:
        x = float(rect.get("x", 0.0))
        y = float(rect.get("y", 0.0))
        w = float(rect.get("width", 0.0))
        h = float(rect.get("height", 0.0))
    except (TypeError, ValueError):
        return None
    if w <= 0.0 or h <= 0.0:
        return None
    return {"x": x, "y": y, "width": w, "height": h}


def _locate_xhs_publish_button(page: Any) -> Tuple[Optional[Dict[str, float]], Optional[Any], str]:
    """
    三层定位小红书创作端发布按钮：
    1) ARIA 角色穿透（Patchright 隔离世界原生支持，严格约束在 xhs-publish-btn 宿主框内）
    2) 主世界 `_sr` / `shadowRoot` 穿透（Patchright isolated_context=False & Playwright）
    3) 普通 DOM `<button>` 兜底
    """
    host_box: Optional[Dict[str, float]] = None
    try:
        xhs_pub = page.locator("xhs-publish-btn").first
        if xhs_pub.count() > 0:
            try:
                xhs_pub.scroll_into_view_if_needed()
                page.wait_for_timeout(300)
            except Exception:
                pass
            host_box = _rect_valid(xhs_pub.bounding_box())
    except Exception:
        host_box = None

    if hasattr(page, "get_by_role"):
        try:
            role_btns = page.get_by_role("button", name="发布", exact=True)
            cnt = min(int(role_btns.count()), 5)
            for idx in range(cnt):
                cand = role_btns.nth(idx)
                box = _rect_valid(cand.bounding_box())
                if not box:
                    continue
                if host_box is not None:
                    cx = box["x"] + box["width"] / 2.0
                    cy = box["y"] + box["height"] / 2.0
                    if not (
                        host_box["x"] - 4.0 <= cx <= host_box["x"] + host_box["width"] + 4.0
                        and host_box["y"] - 4.0 <= cy <= host_box["y"] + host_box["height"] + 4.0
                    ):
                        continue
                return box, cand, "aria_role"
        except Exception:
            pass

    try:
        shadow_rect = _evaluate_main_world(
            page,
            """() => {
              for (const el of document.querySelectorAll('xhs-publish-btn')) {
                const sr = el._sr || el.shadowRoot;
                if (!sr) continue;
                let b = sr.querySelector('button.ce-btn.bg-red');
                if (!b) {
                  for (const cand of sr.querySelectorAll('button')) {
                    if ((cand.innerText || '').trim() === '发布') {
                      b = cand;
                      break;
                    }
                  }
                }
                if (!b) continue;
                const r = b.getBoundingClientRect();
                if (r && r.width > 0 && r.height > 0) {
                  return {x: r.x, y: r.y, width: r.width, height: r.height};
                }
              }
              return null;
            }""",
        )
        valid_shadow = _rect_valid(shadow_rect)
        if valid_shadow:
            return valid_shadow, None, "shadow_sr_main_world"
    except Exception:
        pass

    try:
        pub_btn = page.locator("button").filter(has_text="发布").filter(has_not_text="暂存").first
        if pub_btn.count() > 0:
            try:
                pub_btn.scroll_into_view_if_needed()
            except Exception:
                pass
            box = _rect_valid(pub_btn.bounding_box())
            return box, pub_btn, "dom_button"
    except Exception:
        pass

    return None, None, ""


def _check_preflight_on_page(page: Any) -> Dict[str, Any]:
    """在指定页面执行后台最近 2 篇状态只读检查（不抢焦点、清理监听器）。"""
    posted_payloads: List[Dict[str, Any]] = []

    def on_resp(resp):
        if "/api/galaxy/v2/creator/note/user/posted" in (resp.url or ""):
            try:
                posted_payloads.append(resp.json())
            except Exception:
                pass

    page.on("response", on_resp)
    try:
        page.goto("https://creator.xiaohongshu.com/new/note-manager", wait_until="domcontentloaded", timeout=30000)
        deadline = time.monotonic() + 18.0
        while time.monotonic() < deadline and not posted_payloads:
            page.wait_for_timeout(700)
        risk = _has_captcha_or_risk(page)
        if risk:
            return {"ok": False, "risk_blocked": True, "reason": f"进入笔记管理页触发风控/掉线: {risk}"}
    finally:
        try:
            page.remove_listener("response", on_resp)
        except Exception:
            pass

    if not posted_payloads:
        return {"ok": True, "notes_checked": 0, "reason": "未捕获后台列表，默认放行"}

    notes = (posted_payloads[-1].get("data") or {}).get("notes") or []
    recent = notes[:2]
    if len(recent) >= 2:
        if all(n.get("tab_status") == 3 for n in recent):
            return {"ok": False, "risk_blocked": True, "reason": "最近连续 2 篇笔记均处于限流状态(tab_status=3)"}
        if all(n.get("visible_time") is None and n.get("ref_tip") == 2 for n in recent):
            return {"ok": False, "risk_blocked": True, "reason": "最近连续 2 篇笔记处于静默挂起态(visible_time=None, ref_tip=2)"}
    return {"ok": True, "notes_checked": len(notes), "reason": "账号最近发布状态健康"}


def check_preflight_health(
    user_data_dir: str,
    *,
    headless: bool = True,
    session: Optional[XhsBrowserSession] = None,
) -> Dict[str, Any]:
    """轻量检查后台最近 2 篇状态：支持复用常驻 session 或按需启动无头会话。"""
    if session is not None:
        page = session.ensure_alive()
        return _check_preflight_on_page(page)
    with open_xhs_persistent_page(user_data_dir, headless=headless) as (_ctx, page):
        return _check_preflight_on_page(page)


def _publish_note_on_page(
    page: Any,
    title: str,
    body_with_tags: str,
    img_strs: Sequence[str],
) -> Dict[str, Any]:
    """在指定页面发布单篇图文笔记（支持复用常驻页或临时页，退出前卸载监听器）。"""
    ros_uploaded: List[str] = []
    post_click_requests: List[Dict[str, Any]] = []
    publish_clicked = [False]

    def on_resp(resp):
        url = resp.url or ""
        method = resp.request.method
        if method == "PUT" and "ros-upload" in url and "/spectrum/" in url and resp.status == 200:
            if url not in ros_uploaded:
                ros_uploaded.append(url)
        if publish_clicked[0] and method == "POST" and "xiaohongshu.com" in url:
            entry: Dict[str, Any] = {"url": url, "status": resp.status}
            try:
                entry["body"] = resp.json()
            except Exception:
                pass
            post_click_requests.append(entry)

    page.on("response", on_resp)
    try:
        page.goto("https://creator.xiaohongshu.com/publish/publish?from=menu&target=image", wait_until="domcontentloaded", timeout=30000)
        try:
            page.wait_for_selector('input.upload-input[type="file"], input[type="file"]', state="attached", timeout=25000)
        except Exception:
            pass
        page.wait_for_timeout(1200)

        risk = _has_captcha_or_risk(page)
        if risk:
            return {"ok": False, "risk_blocked": True, "error": f"进入发布页触发风控/掉线: {risk}"}

        tab_loc = page.locator(".creator-tab", has_text="上传图文").first
        if tab_loc.count() > 0:
            try:
                tab_loc.click(timeout=5000)
                page.wait_for_timeout(600)
            except Exception:
                pass

        file_input = page.locator('input.upload-input[type="file"], input[type="file"]').first
        if file_input.count() == 0:
            shot = _save_publish_forensics(page, "no_file_input")
            return {"ok": False, "risk_blocked": False, "error": "未找到文件上传 input" + (f" (现场截图: {shot})" if shot else "")}

        file_input.set_input_files(list(img_strs))
        deadline = time.monotonic() + 65.0
        title_visible = False
        while time.monotonic() < deadline:
            st = page.evaluate(
                """() => {
                  const t = document.querySelector('input[placeholder*="填写标题"], input.d-text');
                  const sp = Array.from(document.querySelectorAll('[class*="loading"], [class*="spinner"], [class*="progress"], .d-spinner'))
                    .filter(el => {
                      const r = el.getBoundingClientRect();
                      const css = window.getComputedStyle(el);
                      return r.width > 0 && r.height > 0 && css.display !== 'none' && css.visibility !== 'hidden';
                    });
                  return {titleVisible: !!(t && t.offsetParent !== null), spinners: sp.length};
                }"""
            )
            title_visible = bool(st.get("titleVisible"))
            if title_visible and len(ros_uploaded) >= len(img_strs) and st.get("spinners", 0) == 0:
                break
            page.wait_for_timeout(800)
        page.wait_for_timeout(2500)
        if not title_visible:
            shot = _save_publish_forensics(page, "upload_timeout")
            return {"ok": False, "risk_blocked": False, "error": "图片上传超时，标题栏未出现" + (f" (现场截图: {shot})" if shot else "")}

        guide_btn = page.locator("button.feature-guide__btn, .feature-guide__close").first
        if guide_btn.count() > 0:
            try:
                if guide_btn.is_visible():
                    guide_btn.click(timeout=3000)
                    page.wait_for_timeout(400)
            except Exception:
                pass

        title_input = page.locator('input[placeholder*="填写标题"], input.d-text').first
        title_input.click()
        title_input.fill(title)
        page.wait_for_timeout(400)

        editor = page.locator('.ql-editor, [contenteditable="true"]').first
        if editor.count() == 0:
            shot = _save_publish_forensics(page, "no_editor")
            return {"ok": False, "risk_blocked": False, "error": "未找到正文编辑器" + (f" (现场截图: {shot})" if shot else "")}
        editor.click()
        page.keyboard.press("Control+A")
        page.keyboard.press("Backspace")
        lines = body_with_tags.split("\n")
        for idx, line in enumerate(lines):
            if line:
                editor.type(line, delay=6)
            if idx < len(lines) - 1:
                page.keyboard.press("Enter")
        page.wait_for_timeout(500)
        page.keyboard.press("Escape")
        page.wait_for_timeout(500)

        ready_deadline = time.monotonic() + 5.0
        while time.monotonic() < ready_deadline:
            try:
                disabled_attr = page.evaluate("() => document.querySelector('xhs-publish-btn')?.getAttribute('submit-disabled')")
            except Exception:
                disabled_attr = None
            if disabled_attr != "true":
                break
            page.wait_for_timeout(300)

        rect, fallback_loc, _loc_method = _locate_xhs_publish_button(page)
        if not rect and fallback_loc is None:
            shot = _save_publish_forensics(page, "no_publish_btn")
            return {"ok": False, "risk_blocked": False, "error": "xhs-publish-btn 内未定位到发布按钮" + (f" (现场截图: {shot})" if shot else "")}

        publish_clicked[0] = True
        if rect:
            page.mouse.move(rect["x"] + rect["width"] / 2.0, rect["y"] + rect["height"] / 2.0, steps=8)
            page.wait_for_timeout(200)
            page.mouse.click(rect["x"] + rect["width"] / 2.0, rect["y"] + rect["height"] / 2.0)
            page.wait_for_timeout(2500)
            loading_attr = page.evaluate("() => document.querySelector('xhs-publish-btn')?.getAttribute('submit-loading')")
            if not post_click_requests and "/publish/publish" in page.url and loading_attr != "true":
                if fallback_loc is not None:
                    try:
                        fallback_loc.click(timeout=3000)
                    except Exception:
                        _evaluate_main_world(
                            page,
                            "() => { for (const el of document.querySelectorAll('xhs-publish-btn')) { const b = (el._sr || el.shadowRoot)?.querySelector('button.ce-btn.bg-red'); if (b) { b.click(); return true; } } return false; }",
                        )
                else:
                    _evaluate_main_world(
                        page,
                        "() => { for (const el of document.querySelectorAll('xhs-publish-btn')) { const b = (el._sr || el.shadowRoot)?.querySelector('button.ce-btn.bg-red'); if (b) { b.click(); return true; } } return false; }",
                    )
        else:
            fallback_loc.scroll_into_view_if_needed()
            fallback_loc.click(timeout=5000)

        toasts: List[str] = []
        for wait_ms in (1200, 1800):
            page.wait_for_timeout(wait_ms)
            for t in _read_toasts(page):
                if t not in toasts:
                    toasts.append(t)

        nav_deadline = time.monotonic() + 17.0
        while time.monotonic() < nav_deadline:
            body_now = page.evaluate("() => (document.body && document.body.innerText) || ''") or ""
            if "/publish/publish" not in page.url or "发布成功" in body_now:
                break
            page.wait_for_timeout(800)

        risk_after = _has_captcha_or_risk(page)
        note_id = ""
        api_ok = False
        for req in post_click_requests:
            b = req.get("body")
            if req.get("status") == 200 and isinstance(b, dict) and "/web_api/sns/v2/note" in (req.get("url") or ""):
                if b.get("success") is True or b.get("result") == 0:
                    api_ok = True
                    note_id = str((b.get("data") or {}).get("id") or "")

        blocking_toast = any(kw in t for t in toasts for kw in ("未绑定手机号", "禁止发笔记", "违规", "限制", "验证"))
        risk_blocked = bool(risk_after) or blocking_toast
        ok = (not risk_blocked) and (api_ok or "/publish/publish" not in page.url)

        return {
            "ok": ok,
            "note_id": note_id,
            "risk_blocked": risk_blocked,
            "toasts": toasts,
            "final_url": page.url,
            "error": (risk_after or ("; ".join(toasts) if toasts else "") or ("" if ok else "提交未成功")),
        }
    finally:
        try:
            page.remove_listener("response", on_resp)
        except Exception:
            pass


def publish_note_to_xhs(
    user_data_dir: str,
    title: str,
    body_with_tags: str,
    image_paths: Sequence[Path],
    *,
    headless: bool = HEADLESS,
    session: Optional[XhsBrowserSession] = None,
) -> Dict[str, Any]:
    """通过小红书创作服务平台发布单篇图文笔记（支持复用常驻 session 或临时无头会话）。"""
    img_strs = [str(Path(p).resolve()) for p in image_paths]
    if session is not None:
        page = session.ensure_alive()
        return _publish_note_on_page(page, title, body_with_tags, img_strs)
    with open_xhs_persistent_page(user_data_dir, headless=headless) as (_ctx, page):
        return _publish_note_on_page(page, title, body_with_tags, img_strs)


# ==============================================================================
# 有界状态持久化 & 轮换器
# ==============================================================================

class NotePublisherState:
    def __init__(self, path: Path = STATE_FILE_PATH) -> None:
        self.path = Path(path)
        self.data: Dict[str, Any] = {
            "round_count": 0,
            "cursors": {"group_oa": 0, "deals_carousel": 0, "theme": 0, "pattern": 0, "tail": 0},
            "cooldown_until": 0,
            "cooldown_reason": "",
            "history": [],
        }
        self._load()

    def _load(self) -> None:
        if not self.path.is_file():
            return
        try:
            loaded = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                self.data.update(loaded)
        except Exception:
            pass

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        hist = list(self.data.get("history") or [])
        if len(hist) > MAX_HISTORY_RECORDS:
            self.data["history"] = hist[-MAX_HISTORY_RECORDS:]
        self.path.write_text(json.dumps(self.data, ensure_ascii=False, indent=2), encoding="utf-8")

    def recent_titles(self) -> List[str]:
        return [str(item.get("title") or "") for item in (self.data.get("history") or []) if item.get("title")]

    def next_variants(self, track: str) -> Dict[str, Any]:
        cursors = self.data.setdefault("cursors", {})
        if track == "group_oa":
            ang_idx = int(cursors.get("group_oa", 0))
            cursors["group_oa"] = (ang_idx + 1) % len(GROUP_ANGLES)
            angle = GROUP_ANGLES[ang_idx % len(GROUP_ANGLES)]
        else:
            ang_idx = int(cursors.get("deals_carousel", 0))
            cursors["deals_carousel"] = (ang_idx + 1) % len(DEALS_ANGLES)
            angle = DEALS_ANGLES[ang_idx % len(DEALS_ANGLES)]

        t_idx = int(cursors.get("theme", 0))
        p_idx = int(cursors.get("pattern", 0))
        tail_idx = int(cursors.get("tail", 0))
        cursors["theme"] = (t_idx + 1) % len(VISUAL_THEMES)
        cursors["pattern"] = (p_idx + 1) % len(BG_PATTERNS)
        cursors["tail"] = (tail_idx + 1) % len(TAIL_STYLES)

        return {
            "angle": angle,
            "theme": VISUAL_THEMES[t_idx % len(VISUAL_THEMES)],
            "pattern": BG_PATTERNS[p_idx % len(BG_PATTERNS)],
            "tail_style": TAIL_STYLES[tail_idx % len(TAIL_STYLES)],
        }

    def record_post(self, entry: Dict[str, Any]) -> None:
        self.data.setdefault("history", []).append(entry)
        self.save()

    def set_cooldown(self, cooldown_sec: int, reason: str, now_ts: Optional[int] = None) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        self.data["cooldown_until"] = now + max(60, int(cooldown_sec))
        self.data["cooldown_reason"] = str(reason or "触发风控保护")
        self.save()


def _prune_old_media_dirs(media_root: Path = MEDIA_ROOT_DIR, keep_latest: int = MAX_MEDIA_ROUNDS) -> None:
    if not media_root.is_dir():
        return
    dirs = sorted([p for p in media_root.iterdir() if p.is_dir()], key=lambda p: p.stat().st_mtime)
    while len(dirs) > keep_latest:
        victim = dirs.pop(0)
        shutil.rmtree(victim, ignore_errors=True)


def _resolve_user_data_dir(account_id: str) -> str:
    for acc in ACCOUNTS:
        if acc.get("account_id") == account_id and acc.get("user_data_dir"):
            return str(acc["user_data_dir"])
    return str(DEFAULT_SESSION_ROOT / account_id)


def _format_body_with_tags(body: str, tags: Sequence[str]) -> str:
    clean_tags = ["#" + str(t).strip().lstrip("#") for t in tags if str(t).strip()]
    if not clean_tags:
        return body.strip()
    return f"{body.strip()}\n\n{' '.join(clean_tags)}"


def run_one_round(
    *,
    account_id: str = TARGET_ACCOUNT,
    user_data_dir: Optional[str] = None,
    posts_per_round: int = POSTS_PER_ROUND,
    gap_sec: float = float(GAP_BETWEEN_POSTS_SEC),
    safe_mode: str = TAIL_CARD_SAFE_MODE,
    headless: bool = HEADLESS,
    dry_run: bool = False,
    enable_preflight: bool = ENABLE_PREFLIGHT_GUARD,
    cooldown_sec: int = RISK_COOLDOWN_SEC,
    state: Optional[NotePublisherState] = None,
    media_root: Path = MEDIA_ROOT_DIR,
    session: Optional[Any] = None,
    llm_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    preflight_fn: Optional[Callable[[str], Dict[str, Any]]] = None,
    publish_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    sleep_fn: Callable[[float], Any] = time.sleep,
    clock_fn: Callable[[], float] = time.time,
) -> Dict[str, Any]:
    """执行单轮原创发帖（默认顺序发布 1 篇拼团 + 1 篇好货商品）。"""
    logger = _get_logger()
    eff_state = state or NotePublisherState()
    eff_dir = user_data_dir or _resolve_user_data_dir(account_id)
    now = int(clock_fn())

    cd_until = int(eff_state.data.get("cooldown_until") or 0)
    if cd_until > now and not dry_run:
        remain = cd_until - now
        logger.warning(f"⏸ [自动发帖|{account_id}] 处于风控熔断冷却中（剩余 {remain // 60} 分钟）：{eff_state.data.get('cooldown_reason')}")
        return {"ok": True, "skipped": True, "reason": "cooldown", "next_sleep_seconds": remain, "results": []}

    try:
        if enable_preflight and not dry_run:
            chk = (
                preflight_fn(eff_dir)
                if preflight_fn is not None
                else check_preflight_health(eff_dir, headless=headless, session=session)
            )
            if not chk.get("ok"):
                reason = str(chk.get("reason") or "前置健康检查未通过")
                logger.error(f"🛑 [自动发帖|{account_id}] 前置检查触发熔断冷却 {cooldown_sec // 3600}h：{reason}")
                eff_state.set_cooldown(cooldown_sec, reason, now_ts=now)
                return {"ok": False, "risk_blocked": True, "reason": reason, "next_sleep_seconds": cooldown_sec, "results": []}

        eff_state.data["round_count"] = int(eff_state.data.get("round_count") or 0) + 1
        round_id = eff_state.data["round_count"]
        tracks_cycle = ("group_oa", "deals_carousel")
        tracks = [tracks_cycle[i % 2] for i in range(max(1, int(posts_per_round)))]

        now_dt = datetime.fromtimestamp(now)
        date_label = f"{now_dt.year}·{now_dt.month:02d}"
        stamp_prefix = now_dt.strftime("%Y%m%d_%H%M%S")
        results: List[Dict[str, Any]] = []

        for idx, track in enumerate(tracks):
            if idx > 0 and not dry_run and gap_sec > 0 and any(r.get("ok") for r in results):
                logger.info(f"⏳ [自动发帖|{account_id}] 错峰等待 {int(gap_sec)} 秒后再发本轮第 {idx + 1} 篇...")
                sleep_fn(float(gap_sec))

            variants = eff_state.next_variants(track)
            recent = eff_state.recent_titles()
            note_data = generate_note_payload(
                track,
                variants["angle"],
                recent,
                date_label=f"{now_dt.year}年{now_dt.month:02d}月",
                llm_fn=llm_fn,
            )
            if not note_data:
                results.append({"ok": False, "track": track, "error": "内容生成或红线门禁未通过"})
                eff_state.save()
                continue

            out_dir = Path(media_root) / f"{stamp_prefix}_r{round_id}_{idx + 1}_{track}"
            seed = int(now) + round_id * 100 + idx
            if track == "group_oa":
                img_paths = render_group_note_image(
                    note_data,
                    out_dir,
                    theme=variants["theme"],
                    pattern=variants["pattern"],
                    seed=seed,
                )
            else:
                img_paths = render_deals_carousel_images(
                    note_data,
                    out_dir,
                    theme=variants["theme"],
                    pattern=variants["pattern"],
                    tail_style=variants["tail_style"],
                    safe_mode=safe_mode,
                    seed=seed,
                    date_label=date_label,
                )

            title = str(note_data["title"]).strip()
            body_full = _format_body_with_tags(str(note_data["body"]), note_data.get("tags") or [])

            if dry_run:
                logger.info(f"🧪 [预演|{track}] 标题=《{title}》 | 主题={variants['theme']['name']} | 图={len(img_paths)}张 -> {out_dir}")
                results.append(
                    {
                        "ok": True,
                        "dry_run": True,
                        "track": track,
                        "title": title,
                        "theme": variants["theme"]["name"],
                        "images": [str(p) for p in img_paths],
                    }
                )
                eff_state.save()
                continue

            if publish_fn is not None:
                pub_res = publish_fn(
                    eff_dir,
                    title,
                    body_full,
                    img_paths,
                    headless=headless,
                    session=session,
                )
            else:
                pub_res = publish_note_to_xhs(
                    eff_dir,
                    title,
                    body_full,
                    img_paths,
                    headless=headless,
                    session=session,
                )
            entry = {
                "round": round_id,
                "track": track,
                "title": title,
                "theme": variants["theme"]["name"],
                "pattern": variants["pattern"],
                "images": [str(p) for p in img_paths],
                "ok": bool(pub_res.get("ok")),
                "note_id": str(pub_res.get("note_id") or ""),
                "error": str(pub_res.get("error") or ""),
                "ts": int(clock_fn()),
            }
            eff_state.record_post(entry)
            results.append(entry)

            if pub_res.get("risk_blocked"):
                reason = str(pub_res.get("error") or "发布触发风控拦截")
                logger.error(f"🛑 [自动发帖|{account_id}] 发布命中风控，立即熔断冷却 {cooldown_sec // 3600}h：{reason}")
                eff_state.set_cooldown(cooldown_sec, reason, now_ts=int(clock_fn()))
                return {"ok": False, "risk_blocked": True, "reason": reason, "next_sleep_seconds": cooldown_sec, "results": results}

            if pub_res.get("ok"):
                logger.info(f"✅ [自动发帖|{account_id}] 发布成功 [{track}] 《{title}》 (id={entry['note_id'] or '-'})")
            else:
                logger.warning(f"⚠️ [自动发帖|{account_id}] 发布失败 [{track}] 《{title}》: {entry['error']}")

        _prune_old_media_dirs(Path(media_root), keep_latest=MAX_MEDIA_ROUNDS)
        eff_state.save()
        return {"ok": any(r.get("ok") for r in results), "round": round_id, "results": results}
    finally:
        if session is not None and hasattr(session, "release_idle_memory"):
            try:
                session.release_idle_memory()
            except Exception:
                pass


def run_publisher_daemon(
    *,
    account_id: str = TARGET_ACCOUNT,
    interval_hours: float = INTERVAL_HOURS,
    jitter_ratio: float = JITTER_RATIO,
    delay_first_round: bool = DELAY_FIRST_ROUND,
    dry_run: bool = False,
    headless: bool = HEADLESS,
    max_rounds: int = 0,
    stop_event: Optional[threading.Event] = None,
    state: Optional[NotePublisherState] = None,
) -> int:
    """启动每 N 小时自动原创发帖守护循环（headless=True 全程零弹窗；headless=False 常驻单实例复用不抢焦点）。"""
    logger = _get_logger()
    interval_sec = max(60.0, float(interval_hours) * 3600.0)
    eff_stop = stop_event or threading.Event()
    mode_desc = "纯后台静默无头" if headless else "常驻单实例桌面窗口(不抢焦点)"
    logger.info(
        f"🚀 [小红书定时原创发帖守护] 启动 | 账号={account_id} | 模式={mode_desc} | 周期={interval_hours}小时(±{int(jitter_ratio * 100)}%) "
        f"| 每轮={POSTS_PER_ROUND}篇(1拼团+1好货) | 首轮延迟={'是' if delay_first_round else '否'} | 预演={dry_run}"
    )

    persistent_session: Optional[XhsBrowserSession] = None
    if not headless and not dry_run:
        persistent_session = XhsBrowserSession(_resolve_user_data_dir(account_id), headless=False)
        persistent_session.start()
        if delay_first_round:
            persistent_session.release_idle_memory()

    try:
        if delay_first_round:
            first_wait = compute_jittered_interval(interval_sec, jitter_ratio=jitter_ratio)
            logger.info(f"💤 [定时守护] 已启用首轮延迟，将在约 {first_wait / 3600:.2f} 小时后执行第 1 轮自动发帖...")
            if not interruptible_sleep(first_wait, stop_event=eff_stop, step=1.0):
                return 0

        return run_daemon_loop(
            lambda _round_idx: run_one_round(
                account_id=account_id,
                headless=headless,
                dry_run=dry_run,
                state=state,
                session=persistent_session,
                sleep_fn=lambda sec: interruptible_sleep(sec, stop_event=eff_stop, step=1.0),
            ),
            interval_seconds=interval_sec,
            jitter_ratio=jitter_ratio,
            name="xhs_note_publisher",
            logger_obj=logger,
            max_rounds=max_rounds,
            stop_event=eff_stop,
            error_backoff_seconds=1800.0,
        )
    finally:
        if persistent_session is not None:
            try:
                persistent_session.close()
            except Exception:
                pass


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="小红书每 6 小时自动原创发帖守护台")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--daemon", action="store_true", help="启动每 N 小时定时自动发帖循环")
    mode.add_argument("--once", action="store_true", help="立即执行 1 轮后退出")
    parser.add_argument("--dry-run", action="store_true", help="仅生成文案和图片，不真实发布")
    parser.add_argument("--delay-first", action="store_true", help="守护模式下先等待 1 个周期再发首轮")
    parser.add_argument("--account", default=TARGET_ACCOUNT, help="目标账号 account_id")
    parser.add_argument("--interval-hours", type=float, default=INTERVAL_HOURS, help="触发周期（小时）")
    vis = parser.add_mutually_exclusive_group()
    vis.add_argument("--headless", action="store_true", help="纯后台静默无头模式（默认，0弹窗0抢焦点）")
    vis.add_argument("--headed", action="store_true", help="常驻单实例有界面模式（仅启动开1次窗）")
    args = parser.parse_args(argv)

    if args.once:
        eff_mode = "once"
    elif args.daemon:
        eff_mode = "daemon"
    else:
        eff_mode = str(RUN_MODE or "daemon").strip().lower()

    eff_dry = bool(args.dry_run or eff_mode == "dry_run")
    if args.headed:
        eff_headless = False
    elif args.headless:
        eff_headless = True
    else:
        eff_headless = bool(HEADLESS)
    eff_delay = bool(args.delay_first or DELAY_FIRST_ROUND)

    if eff_mode in ("once", "dry_run"):
        res = run_one_round(
            account_id=args.account,
            dry_run=eff_dry,
            headless=eff_headless,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    run_publisher_daemon(
        account_id=args.account,
        interval_hours=args.interval_hours,
        delay_first_round=eff_delay,
        dry_run=eff_dry,
        headless=eff_headless,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
