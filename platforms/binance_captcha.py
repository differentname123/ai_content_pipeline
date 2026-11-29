# -*- coding: utf-8 -*-
"""
AWS WAF (Amazon Captcha) 九宫格选图自动求解模块。

背景：币安广场在风控拦截或会话刷新时下发 AWS WAF CAPTCHA（`#captcha-container` /
`#root.amzn-captcha-root`），已知形态为「开始页 → 3×3 选图 → 确认」：
- 开始页：`#amzn-captcha-verify-button`（文案「开始 / Start」）；
- 选图页：题目在 `#amzn-grid-instructions`，九图画在单个 `<canvas 320×320>` 上，
  透明覆盖层为 9 个 `.amzn-grid-cell` 按钮（`aria-label="图像 N"`，N 从左到右、从上到下 1~9）；
- 确认按钮在选图态为 `#amzn-btn-verify-internal`（文案「确认 / Confirm」），失败提交后会短暂进入「正在加载」禁用态；
- 求解成功后平台侧下发凭证并 `window.location.reload(true)` 回到广场。

本模块职责边界：只识别并求解上述已知形态的验证组件；检测不到组件、模型不可用或多次求解失败时，
一律显式返回 False，交回上层按既有 WAF 退避链路处理，不在此模块内死磕硬撞。
"""
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

from common.common_utils import DEFAULT_FORENSICS_DIR, setup_logger
from common.llm_gateway import call_llm_json

logger = setup_logger(app_name="binance_captcha")

# -----------------------------------------------------------------------------
# 选择器与运行参数（选择器均来自线上实证 DOM，见 logs/forensics/captcha_probe_*.json）
# -----------------------------------------------------------------------------
ROOT_SEL = "#root.amzn-captcha-root"
INTRO_BUTTON_SEL = "#amzn-captcha-verify-button"
VERIFY_BUTTON_SEL = "#amzn-btn-verify-internal"
CELL_SEL = ".amzn-grid-cell"
INSTRUCTION_SEL = "#amzn-grid-instructions"
REFRESH_SEL = "#amzn-btn-refresh-internal"
ALERT_SEL = '[role="alert"]'

CONFIRM_TEXT_RE = re.compile(r"^(确认|Confirm|OK|Submit|Done)$", re.IGNORECASE)
INTRO_TEXT_RE = re.compile(r"^(开始|Start|Continue|Verify)$", re.IGNORECASE)
LOADING_TEXT_RE = re.compile(r"(正在加载|加载中|提交中|Loading|Submitting|Please wait)", re.IGNORECASE)

GRID_WAIT_MS = 8000
OUTCOME_WAIT_MS = 9000
ROUND_GAP_MS = 1200
MAX_CELLS = 9

# 题目文案可能是「选择全部 床 / Select all images with beds」；目标类别以 <em> 加粗词为准。
_CATEGORY_EM_RE = re.compile(r"<em[^>]*>(.*?)</em>", re.IGNORECASE | re.DOTALL)
_TAG_STRIP_RE = re.compile(r"<[^>]+>")


# -----------------------------------------------------------------------------
# 基础状态探测
# -----------------------------------------------------------------------------
def _root_locator(page):
    return page.locator(ROOT_SEL).first


def _root_visible(page) -> bool:
    try:
        root = _root_locator(page)
        return root.count() > 0 and root.is_visible(timeout=600)
    except Exception:
        return False


def is_captcha_present(page) -> bool:
    """探测页面是否出现可识别的 AWS WAF 验证组件（开始页或九宫格选图页）。"""
    try:
        if _root_visible(page):
            return True
        body_hint = page.evaluate("() => document.body ? (document.body.innerText || '').slice(0, 400) : ''") or ""
        low_hint = body_hint.lower()
        return any(
            hint in body_hint or hint in low_hint
            for hint in (
                "我们需要确认您是人类",
                "请完成安全检查",
                "confirm you are human",
                "select all images",
            )
        )
    except Exception:
        return False


def _read_instruction(page) -> Dict[str, str]:
    """读取验证指令，返回 {raw, category}；category 优先取加粗 <em> 目标词。"""
    raw_text, category = "", ""
    try:
        instr = page.locator(INSTRUCTION_SEL).first
        if instr.count():
            raw_text = (instr.inner_text() or "").strip()
            html = instr.evaluate("el => el.innerHTML") or ""
            m = _CATEGORY_EM_RE.search(html)
            if m:
                category = _TAG_STRIP_RE.sub("", m.group(1)).strip()
    except Exception as e:
        logger.warning(f"[验证码/指令] 读取题目失败: {str(e)[:120]}")
    if not category:
        # 兜底：去掉「选择全部 / Select all images with」等模板词后的剩余文本
        category = re.sub(r"(选择全部|选择所有|Select all images? with|Select all|with)", "", raw_text, flags=re.IGNORECASE).strip()
    return {"raw": raw_text, "category": category or raw_text}


def _grid_cells(page):
    return page.locator(CELL_SEL)


def _wait_grid_ready(page, timeout_ms: int = GRID_WAIT_MS) -> bool:
    """等待九宫格 9 个格子渲染完成。"""
    end = time.monotonic() + timeout_ms / 1000.0
    while time.monotonic() < end:
        try:
            cells = _grid_cells(page)
            if cells.count() == MAX_CELLS and cells.first.is_visible(timeout=300):
                return True
        except Exception:
            pass
        page.wait_for_timeout(300)
    return False


def _intro_button(page):
    return page.locator(f"{INTRO_BUTTON_SEL}, {VERIFY_BUTTON_SEL}").first


def _locate_confirm_button(page):
    """等待确认按钮退出加载态并可见可点；返回 locator，超时返回 None。"""
    end = time.monotonic() + 5.0
    confirm_sels = (VERIFY_BUTTON_SEL, INTRO_BUTTON_SEL, f"{ROOT_SEL} button.btn-primary")
    while time.monotonic() < end:
        for sel in confirm_sels:
            loc = page.locator(sel).first
            try:
                if not loc.count():
                    continue
                box = loc.bounding_box()
                if not box or box["width"] < 5 or box["height"] < 5:
                    continue
                txt = (loc.inner_text() or "").strip()
                if LOADING_TEXT_RE.search(txt):
                    continue
                if not CONFIRM_TEXT_RE.search(txt):
                    continue
                if loc.is_disabled():
                    continue
                return loc
            except Exception:
                continue
        page.wait_for_timeout(300)
    return None


def _is_intro_stage(page) -> bool:
    """开始页：存在「开始」按钮且九宫格尚未出现。"""
    try:
        btn = _intro_button(page)
        if btn.count() and btn.is_visible(timeout=400):
            txt = (btn.inner_text() or "").strip()
            if INTRO_TEXT_RE.search(txt) or _grid_cells(page).count() == 0:
                return True
    except Exception:
        pass
    return False


# -----------------------------------------------------------------------------
# 截图与编号标注
# -----------------------------------------------------------------------------
def _column_blank_ratio(img, col_index: int) -> float:
    """统计指定列（0/1/2）近白像素占比，用于判断该列图片是否已绘制完成。"""
    g = img.convert("L")
    w, h = g.size
    px = g.load()
    x0 = int(w * col_index / 3)
    x1 = int(w * (col_index + 1) / 3)
    total = white = 0
    for y in range(0, h, 3):
        for x in range(x0, x1, 3):
            total += 1
            if px[x, y] > 245:
                white += 1
    return white / total if total else 1.0


def _grid_group_box(page) -> Optional[Dict[str, float]]:
    """返回 9 个格子合并后的 CSS 像素边界框；拿不到返回 None。"""
    try:
        box = page.evaluate(
            """
            () => {
                const cells = [...document.querySelectorAll('.amzn-grid-cell')];
                if (!cells.length) return null;
                const rs = cells.map(c => c.getBoundingClientRect());
                const x = Math.min(...rs.map(b => b.x));
                const y = Math.min(...rs.map(b => b.y));
                const w = Math.max(...rs.map(b => b.x + b.width)) - x;
                const h = Math.max(...rs.map(b => b.y + b.height)) - y;
                return {x, y, width: w, height: h};
            }
            """
        )
        if box and box.get("width", 0) > 50 and box.get("height", 0) > 50:
            return box
    except Exception:
        pass
    return None


def _read_canvas_pil(page):
    """直接从 canvas 后备存储导出 PNG（getImageData/toDataURL 未被跨域污染），绕开截图坐标/DPR/滚动偏移。"""
    try:
        import base64
        import io
        from PIL import Image

        canvas = page.locator("#root canvas").first
        if not canvas.count():
            return None
        data_url = canvas.evaluate("el => el.toDataURL('image/png')")
        if not data_url or "," not in data_url:
            return None
        raw = base64.b64decode(data_url.split(",", 1)[1])
        return Image.open(io.BytesIO(raw)).convert("RGB")
    except Exception as e:
        logger.debug(f"[验证码/截图] canvas 像素读取失败: {str(e)[:120]}")
        return None


def _capture_grid_image(page, max_recapture: int = 3) -> Optional[str]:
    """
    取九宫格图像并叠加 1~9 角标后落盘取证，返回标注图路径；失败返回 None。
    优先直接读 canvas 后备存储像素（规避合成截图的坐标/DPR/滚动偏移导致丢列）；
    后备存储读取失败时回退页面区域截图。题目图片异步绘制，读入后校验各列非白占比，
    右列仍空白则等待重读，避免把残缺题目交给模型。
    """
    from PIL import Image, ImageDraw, ImageFont

    shot_path = DEFAULT_FORENSICS_DIR / f"captcha_grid_{int(time.time() * 1000)}.png"
    source: Optional[Image.Image] = None

    for attempt in range(1, max_recapture + 1):
        source = _read_canvas_pil(page)
        if source is not None:
            right_blank = _column_blank_ratio(source, 2)
            mid_blank = _column_blank_ratio(source, 1)
            if right_blank < 0.9 and mid_blank < 0.9:
                break
            logger.warning(
                f"[验证码/截图] 第 {attempt} 次读取画布存在未画满的列（中列空白 {mid_blank:.2f} / 右列空白 {right_blank:.2f}），等待重读"
            )
        else:
            # 兜底：按格子合并框从合成页面裁剪
            group_box = _grid_group_box(page)
            try:
                if group_box:
                    page.screenshot(clip=group_box, path=str(shot_path))
                else:
                    page.screenshot(path=str(shot_path))
                source = Image.open(shot_path).convert("RGB")
                break
            except Exception as e:
                logger.error(f"[验证码/截图] 兜底区域截图失败: {str(e)[:120]}")
                return None
        page.wait_for_timeout(1000)

    if source is None:
        logger.warning("[验证码/截图] 多次读取仍无有效画布图像，按现有结果继续")
        return None

    try:
        source.save(shot_path, format="PNG")
        # 放大 2 倍保证小图角标与主体细节对视觉模型足够清晰
        scale = 2
        img = source.resize((source.width * scale, source.height * scale), Image.Resampling.LANCZOS)
        draw = ImageDraw.Draw(img)
        try:
            font = ImageFont.truetype("arial.ttf", 22)
        except Exception:
            font = ImageFont.load_default()
        cw, ch = img.width / 3.0, img.height / 3.0
        for n in range(1, MAX_CELLS + 1):
            col, row = (n - 1) % 3, (n - 1) // 3
            cx, cy = col * cw + 16, row * ch + 16
            r = 15
            draw.ellipse((cx - r, cy - r, cx + r, cy + r), fill=(220, 40, 40))
            text = str(n)
            bbox = draw.textbbox((0, 0), text, font=font)
            tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
            draw.text((cx - tw / 2, cy - th / 2 - bbox[1]), text, fill=(255, 255, 255), font=font)
        annotated = DEFAULT_FORENSICS_DIR / f"captcha_grid_annot_{int(time.time() * 1000)}.png"
        img.save(annotated, format="PNG")
        logger.info(f"[验证码/截图] 九宫格已落盘取证 | 原图: <{shot_path.name}> | 标注图: <{annotated.name}>")
        return str(annotated)
    except Exception as e:
        logger.warning(f"[验证码/截图] 编号标注失败，直接使用原始截图: {str(e)[:120]}")
        source.save(shot_path, format="PNG")
        return str(shot_path)


# -----------------------------------------------------------------------------
# 视觉模型选格
# -----------------------------------------------------------------------------
def _validate_selection(data: Any) -> Optional[str]:
    """校验模型返回：selected 必须为 1~9 的整数列表（允许空列表表示无一符合）。"""
    if not isinstance(data, dict):
        return "返回必须是 JSON 对象"
    raw = data.get("selected", [])
    if not isinstance(raw, list):
        return "selected 字段必须是列表"
    for item in raw:
        if not isinstance(item, int) or isinstance(item, bool) or not (1 <= item <= MAX_CELLS):
            return f"selected 中存在非法编号: {item!r}（必须为 1~9 整数）"
    return None


def _ask_model_for_cells(instruction: Dict[str, str], image_path: str) -> Optional[List[int]]:
    """调用视觉模型按指令选出目标格子编号；失败/无合法结果返回 None。"""
    category = instruction.get("category") or instruction.get("raw") or ""
    prompt = (
        "这是一张 3×3 人机验证九宫格截图，格子按从左到右、从上到下编号 1~9（左上角红色角标即编号）。\n"
        f"本次验证要求选出包含目标类别的格子，目标类别：「{category}」。\n"
        "判定原则：\n"
        "1. 画面主体明确属于该类别才选中，人物佩戴/手持的该类别物品也算；仅边缘沾边、背景隐约出现或语义不清的格子不要选；\n"
        "2. 邻近类别不要混选：例如包/箱/袋、家具、衣物、鞋帽配饰等与目标类别不同的物品，即使外形相近也不选；\n"
        "3. 同一类别可能有多格符合，应全部选出；若九宫格中没有任何格子符合，返回空列表；\n"
        "4. 不要被角标数字本身干扰，编号仅用于定位。\n"
        "仅输出纯 JSON：{\"selected\": [编号, ...]}，不要输出任何解释、后缀或代码围栏。"
    )
    parsed, trace = call_llm_json(
        prompt=prompt,
        file_paths=[image_path],
        timeout=120,
        preset_model_group="medium",
        validator=_validate_selection,
        expected_type=dict,
        schema_retries=2,
        task_label="captcha",
    )
    if not trace.get("ok") or not isinstance(parsed, dict):
        logger.error(
            f"[验证码/模型] 视觉模型未能给出合法选格结果 | 模型: {trace.get('model_used')} "
            f"| 错误: {str(trace.get('error'))[:160]}"
        )
        return None

    selected = sorted({int(x) for x in parsed.get("selected", [])})
    logger.info(f"[验证码/模型] 模型选格结果: 【{selected}】 | 目标类别: 【{category}】 | 模型: {trace.get('model_used')}")
    return selected


# -----------------------------------------------------------------------------
# 页面动作
# -----------------------------------------------------------------------------
def _cell_by_number(page, number: int):
    return page.locator(f'{CELL_SEL}[aria-label="图像 {number}"]').first


def _read_checked_numbers(page) -> set:
    """读取当前处于选中态的格子编号集合。"""
    checked: set = set()
    cells = _grid_cells(page)
    for i in range(min(cells.count(), MAX_CELLS)):
        try:
            if (cells.nth(i).get_attribute("aria-checked") or "").lower() == "true":
                checked.add(i + 1)
        except Exception:
            pass
    return checked


def _toggle_cell(page, number: int, want_checked: bool) -> bool:
    """把单个格子设置到目标选中态；复选框行为：状态不符才点击。返回最终是否符合。"""
    cell = _cell_by_number(page, number)
    try:
        if cell.count() == 0:
            cell = _grid_cells(page).nth(number - 1)
        cell.wait_for(state="visible", timeout=3000)
        current = (cell.get_attribute("aria-checked") or "").lower() == "true"
        if current == want_checked:
            return True
        cell.click(timeout=3000)
        page.wait_for_timeout(180)
        current = (cell.get_attribute("aria-checked") or "").lower() == "true"
        if current != want_checked:
            cell.click(timeout=2000, force=True)
            page.wait_for_timeout(180)
            current = (cell.get_attribute("aria-checked") or "").lower() == "true"
        if current != want_checked:
            logger.warning(f"[验证码/选格] 格子 {number} 状态对账失败（期望: {want_checked}）")
            return False
        return True
    except Exception as e:
        logger.warning(f"[验证码/选格] 格子 {number} 点击异常: {str(e)[:120]}")
        return False


def _sync_cell_selection(page, target_numbers: List[int]) -> bool:
    """
    按模型目标集合对账选中态：目标集合内未选中的点选，集合外仍残留选中的反选。
    复选框重复点击会反选，因此必须先读当前状态再决定是否点击。
    返回最终选中集合是否与目标一致。
    """
    target = {n for n in target_numbers if 1 <= n <= MAX_CELLS}
    current = _read_checked_numbers(page)
    if not target:
        logger.info("[验证码/选格] 模型判定无符合目标的格子，将清掉所有残留选中态")
    elif current:
        logger.info(f"[验证码/选格] 对账前残留选中: {sorted(current)} | 目标: {sorted(target)}")

    ok_all = True
    for n in range(1, MAX_CELLS + 1):
        want = n in target
        if not _toggle_cell(page, n, want):
            ok_all = False

    final = _read_checked_numbers(page)
    if final != target:
        logger.warning(f"[验证码/选格] 对账后选中不一致 | 目标: {sorted(target)} | 实际: {sorted(final)}")
        ok_all = False
    else:
        logger.info(f"[验证码/选格] 选中态对账完成: {sorted(final)}")
    return ok_all


def _click_confirm(page) -> bool:
    """点击确认按钮（选图态 id 为 amzn-btn-verify-internal，按 id/主按钮类/文案多重兜底）。"""
    btn = _locate_confirm_button(page)
    if btn is None:
        logger.error("[验证码/提交] 未找到可点击的确认按钮（可能仍处于加载态）")
        return False
    try:
        btn.click(timeout=3000)
        logger.info("[验证码/提交] 已点击确认按钮")
        return True
    except Exception as e:
        logger.error(f"[验证码/提交] 确认按钮点击异常: {str(e)[:120]}")
        return False


def _alert_text(page) -> str:
    try:
        alert = page.locator(f"{ROOT_SEL} {ALERT_SEL}").first
        if alert.count() and alert.is_visible(timeout=300):
            return (alert.inner_text() or "").strip()
    except Exception:
        pass
    return ""


def _wait_outcome(page, timeout_ms: int = OUTCOME_WAIT_MS) -> str:
    """
    等待本轮提交结果，返回：
    - "passed"：验证组件已消失（页面已放行/重载）；
    - "failed"：出现错误提示或题目已刷新成新一局；
    - "pending"：超时仍停留在原验证态（按失败处理，交由上层重试）。
    """
    start_instruction = _read_instruction(page).get("raw", "")
    end = time.monotonic() + timeout_ms / 1000.0
    while time.monotonic() < end:
        page.wait_for_timeout(300)
        try:
            if not _root_visible(page):
                return "passed"
        except Exception:
            return "passed"

        alert = _alert_text(page)
        if alert:
            logger.warning(f"[验证码/结果] 验证报错提示: 【{alert[:120]}】")
            return "failed"

        # 题目刷新：指令文本变化或 9 格全部回到未选中态且 canvas 重新渲染
        cur_instruction = _read_instruction(page).get("raw", "")
        cells = _grid_cells(page)
        all_unchecked = True
        for i in range(min(cells.count(), MAX_CELLS)):
            if (cells.nth(i).get_attribute("aria-checked") or "").lower() == "true":
                all_unchecked = False
                break
        if cur_instruction and cur_instruction != start_instruction and all_unchecked:
            logger.info("[验证码/结果] 题目已刷新为新一局，判定上一轮未通过")
            return "failed"

    logger.warning("[验证码/结果] 等待结果超时，验证组件仍在")
    return "pending"


# -----------------------------------------------------------------------------
# 单局求解与主入口
# -----------------------------------------------------------------------------
def _start_intro_if_needed(page) -> bool:
    """若处于开始页，点击「开始」加载九宫格；返回九宫格是否就绪。"""
    if not _is_intro_stage(page):
        return _wait_grid_ready(page)
    try:
        btn = _intro_button(page)
        logger.info("[验证码/流程] 检测到开始页，点击「开始」加载验证题目")
        btn.click(timeout=4000)
        page.wait_for_timeout(1500)
    except Exception as e:
        logger.warning(f"[验证码/流程] 点击开始按钮失败: {str(e)[:120]}")
    return _wait_grid_ready(page)


def _refresh_puzzle(page) -> None:
    """点击刷新图标换一局新题；并等待题目指令变化，失败则静默等待题目自动刷新。"""
    prev_instruction = _read_instruction(page).get("raw", "")
    try:
        refresh = page.locator(REFRESH_SEL).first
        if refresh.count() and refresh.is_visible(timeout=600):
            refresh.click(timeout=2000)
    except Exception as e:
        logger.debug(f"[验证码/流程] 刷新题目按钮不可用: {str(e)[:100]}")

    # 等待题目真正刷新（指令文本或格子选中态复位），最多等 4s
    end = time.monotonic() + 4.0
    while time.monotonic() < end:
        page.wait_for_timeout(300)
        cur_instruction = _read_instruction(page).get("raw", "")
        if cur_instruction and cur_instruction != prev_instruction:
            return
        if not _read_checked_numbers(page):
            return
    logger.debug("[验证码/流程] 未观察到题目刷新，按当前题目继续对账求解")


def _solve_one_round(page) -> str:
    """求解单局：开始 → 读图 → 模型选格 → 点击 → 确认 → 等结果。返回 outcome。"""
    if not _start_intro_if_needed(page):
        logger.error("[验证码/流程] 九宫格未在预期时间内渲染，本轮无法求解")
        return "failed"

    instruction = _read_instruction(page)
    logger.info(f"[验证码/流程] 当前题目: 【{instruction.get('raw') or instruction.get('category')}】")

    image_path = _capture_grid_image(page)
    if not image_path:
        return "failed"

    selected = _ask_model_for_cells(instruction, image_path)
    if selected is None:
        return "failed"

    _sync_cell_selection(page, selected)
    page.wait_for_timeout(300)
    if not _click_confirm(page):
        return "failed"

    return _wait_outcome(page)


def solve_binance_captcha(page, max_attempts: int = 3) -> bool:
    """
    主入口：在已打开的 Playwright page 上求解 AWS WAF 九宫格验证。

    :param page: Playwright Page
    :param max_attempts: 单局失败后的最大重试次数（含首局），默认 3
    :return: True 表示验证组件已消失、页面放行；False 表示求解失败，交回上层退避
    """
    if not is_captcha_present(page):
        return True

    logger.info(f"[验证码/流程] 检测到 AWS WAF 人机验证，启动自动求解 | 最大重试: 【{max_attempts}】次")
    for attempt in range(1, max(1, max_attempts) + 1):
        logger.info(f"[验证码/流程] 第 {attempt}/{max_attempts} 轮求解开始")
        try:
            outcome = _solve_one_round(page)
        except PlaywrightTimeoutError as e:
            logger.warning(f"[验证码/流程] 第 {attempt} 轮页面超时: {str(e)[:120]}")
            outcome = "pending"
        except Exception as e:
            logger.error(f"[验证码/流程] 第 {attempt} 轮求解异常: {type(e).__name__}: {str(e)[:160]}")
            outcome = "pending"

        if outcome == "passed":
            page.wait_for_timeout(1000)
            if not is_captcha_present(page):
                logger.info(f"[验证码/流程] ✅ 第 {attempt} 轮验证通过，页面已放行")
                return True
            logger.warning("[验证码/流程] 提交后组件短暂残留，继续观察...")
            page.wait_for_timeout(1500)
            if not is_captcha_present(page):
                return True

        if attempt < max_attempts:
            logger.info(f"[验证码/流程] 第 {attempt} 轮未通过，刷新题目后重试")
            _refresh_puzzle(page)
            page.wait_for_timeout(ROUND_GAP_MS)

    logger.error(f"[验证码/流程] ❌ {max_attempts} 轮求解均未通过，交回上层按 WAF 退避处理")
    return False
