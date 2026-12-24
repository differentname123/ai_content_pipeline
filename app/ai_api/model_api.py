# [功能摘要] 为 OpenAI 兼容网关提供同步文本生成、模型重试/降级与连通性探测。
# [输入数据] 配置项 local_api_url/local_api_key；提示词、模型名、本地附件路径序列；报告路径。
# [数据流转/交互] 文本附件转义、媒体编码为 data URL → 组装一次 user 消息 →
# OpenAI SDK 同步请求主模型/备用模型 → 校验文本、记录脱敏错误与耗时；模型列表逐个复用此流程。
# [输出数据] 生成结果字典（status/content/metrics/error_history/trace_id）；探测报告由 save_json 写盘。
"""Python 3.9+；依赖 openai 和项目已有的 common.common_utils。"""

import base64
import errno
import io
import json
import logging
import math
import os
import random
import re
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from html import escape
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from openai import APIConnectionError, APITimeoutError, OpenAI

try:
    from PIL import Image, ImageOps
except ImportError:
    Image = None
    ImageOps = None

from app.ai_api.antigravity_client import (
    DEFAULT_QUEUE_TIMEOUT_SECONDS as ANTIGRAVITY_QUEUE_TIMEOUT_SECONDS,
    MODEL_ALIASES as ANTIGRAVITY_MODEL_ALIASES,
    AntigravityQueueBusyError,
    get_client as get_antigravity_client,
    set_sub_account,
)
from common.common_utils import get_config, get_runtime_file_path, save_json, setup_logger

if os.name == "nt":
    import msvcrt
else:
    import fcntl

__all__ = [
    "generate_content",
    "probe_models",
    "reset_ai_cooldowns",
    "ANTIGRAVITY_MODEL_ALIASES",
    "set_sub_account",
]

BASE_URL = get_config("local_api_url")
API_KEY = get_config("local_api_key")

# 示例模型名沿用原需求；请按网关实际支持的模型补充，每个模型名在组内只出现一次。
HIGH_MODEL_LIST = [
    {"model_name": "gemini-web-3.1-pro-thinking-max", "无附件权重": 55, "有附件权重": 55, "备注": "来源gemini_web(底层4-neon-thinking，52 Ultra号满血)"},
    {"model_name": "gemini-web-4-carbon", "无附件权重": 45, "有附件权重": 45, "备注": "来源gemini_web(Ultra旗舰4-carbon，替代已下线的4-argon/4-neon)"},
    {"model_name": "gemini-aistudio-4-neon", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(2026-12-24连续11天0/1125 PERMISSION_DENIED置0)"},
    {"model_name": "gemini-aistudio-4-neon-build", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(2026-12-24自12-13起0成功实测502置0)"},
    {"model_name": "gemini-aistudio-4-argon", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(2026-12-20已从上游下线改名4-carbon，调用挂起置0)"},
    {"model_name": "gemini-aistudio-4-argon-build", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(上游已下线置0)"},
    {"model_name": "gpt-6.1-sol-max", "无附件权重": 0, "有附件权重": 0, "备注": "来源codex 订阅账号 (暂无可用号先置0，补号后恢复)"},
]
MEDIUM_MODEL_LIST = [
    {"model_name": "gemini-web-3.8-flash-thinking-max", "无附件权重": 28, "有附件权重": 28, "备注": "来源gemini_web(底层4-hydrogen-thinking，54号主力)"},
    {"model_name": "gemini-aistudio-api-key-robotics-er-2-preview", "无附件权重": 14, "有附件权重": 14, "备注": "来源api key aistudio(实测98%+稳健快响)"},
    {"model_name": "gemini-aistudio-api-key-3-flash-preview", "无附件权重": 14, "有附件权重": 14, "备注": "来源api key aistudio(实测97%+稳健快响)"},
    {"model_name": "gemini-web-3.6-flash-thinking-max", "无附件权重": 9, "有附件权重": 9, "备注": "来源gemini_web(实测99%+约7s)"},
    {"model_name": "gemini-web-3.1-pro-thinking-max", "无附件权重": 7, "有附件权重": 7, "备注": "来源gemini_web(52 Ultra富余)"},
    {"model_name": "gemini-aistudio-3.8-flash", "无附件权重": 6, "有附件权重": 6, "备注": "来源aistudio_web"},
    {"model_name": "gemini-aistudio-4-hydrogen", "无附件权重": 4, "有附件权重": 4, "备注": "来源aistudio_web"},
    {"model_name": "gemini-aistudio-api-key-helium", "无附件权重": 4, "有附件权重": 4, "备注": "来源api key aistudio(2026-12-24因503偏高降权保留额度)"},
    {"model_name": "gemini-aistudio-helium", "无附件权重": 3, "有附件权重": 3, "备注": "来源aistudio_web(9/9号全支持，0 429)"},
    {"model_name": "gemini-4-aistudio-hydrogen-build", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(独立build配额，适度减排队)"},
    {"model_name": "gemini-aistudio-3.1-pro-preview", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(仅3 Pro号)"},
    {"model_name": "gemini-aistudio-helium-build", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(独立build配额，耗时偏长降权)"},
    {"model_name": "gemini-aistudio-flash-latest-build", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(独立build配额，适度减排队)"},
    {"model_name": "gemini-aistudio-3.6-flash", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(仅3 Pro号且易429，保留1)"},
    {"model_name": "gemini-aistudio-robotics-er-2-preview", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(降权减少弹窗重试，保留1)"},
    {"model_name": "gemini-aistudio-3-flash-preview", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web"},
    {"model_name": "gemini-aistudio-4-neon", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(2026-12-24连续11天0/1125 PERMISSION_DENIED置0)"},
    {"model_name": "gemini-aistudio-api-key-4-hydrogen", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(2026-12-20胜率仅2.0%持续503置0)"},
    {"model_name": "gemini-aistudio-api-key-3.6-flash", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(2026-12-20胜率41%且p90=194s易超时置0)"},
    {"model_name": "gemini-aistudio-api-key-3.7-flash", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(实测p50=195s/503达83%置0)"},
    {"model_name": "gemini-aistudio-api-key-3.8-flash", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio"},
    {"model_name": "gpt-5.6-max", "无附件权重": 0, "有附件权重": 0, "备注": "来源chatgpt_web"},
    {"model_name": "gemini-web-3.5-flash-lite-thinking", "无附件权重": 0, "有附件权重": 0, "备注": "来源gemini_web"},
    {"model_name": "gpt-6-codex-luna-max", "无附件权重": 0, "有附件权重": 0, "备注": "来源codex 付费 (暂无可用号先置0，补号后恢复)"},
    # --------------------------------------------------------------------------
    # ⚠️ [2026-11-25 已停用 Antigravity 本地模型] 取消注释恢复权重前必读！
    # 实证记录：just4mike@usa.com（38h / 4并发高峰6h死）与 lourdesvega5@yahoo.com
    # （0 warmup + --disable_telemetry 对照下，4并发仅存活 3h11m）均因 403 TOS_VIOLATION 被封。
    # 详见 antigravity_client.py 顶部复盘：重启前必须先去掉 DeleteCascadeTrajectory 触发的
    # 320次 [voice-rap] 403、停用第三方工具残缺 OAuth 改用官方登录归档、并将单号并发降回 1。
    # --------------------------------------------------------------------------
    # {"model_name": "antigravity-3.8-flash-high", "无附件权重": 0, "有附件权重": 0, "备注": "来源antigravity 本地客户端"},
]
LOW_MODEL_LIST = [
    {"model_name": "gemini-web-3.5-flash-lite-thinking", "无附件权重": 30, "有附件权重": 33, "备注": "来源gemini_web(54号满血，实测99.9%约10s)"},
    {"model_name": "gemini-aistudio-api-key-3.1-flash-lite", "无附件权重": 18, "有附件权重": 19, "备注": "来源api key aistudio(最快10s，客户端97%)"},
    {"model_name": "gemini-aistudio-api-key-robotics-er-2-preview", "无附件权重": 17, "有附件权重": 18, "备注": "来源api key aistudio(几乎无503，客户端98%)"},
    {"model_name": "gemini-aistudio-api-key-3.5-flash-lite", "无附件权重": 8, "有附件权重": 8, "备注": "来源api key aistudio(因503偏高适度降权保留额度)"},
    {"model_name": "gpt-5.6-max", "无附件权重": 7, "有附件权重": 0, "备注": "来源chatgpt_web (带图易触发/files 429故有附件置0)"},
    {"model_name": "gemini-aistudio-api-key-3-flash-preview", "无附件权重": 5, "有附件权重": 5, "备注": "来源api key aistudio(客户端97%稳健)"},
    {"model_name": "gemini-aistudio-api-key-helium", "无附件权重": 2, "有附件权重": 2, "备注": "来源api key aistudio(2026-12-24因503偏高降权保留额度)"},
    {"model_name": "gemini-aistudio-3.1-flash-lite", "无附件权重": 2, "有附件权重": 3, "备注": "来源aistudio_web(网页版最快16s且0 429)"},
    {"model_name": "gemini-aistudio-3.5-flash-lite-build", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(独立build配额)"},
    {"model_name": "gemini-aistudio-flash-lite-latest-build", "无附件权重": 2, "有附件权重": 2, "备注": "来源aistudio_web(独立build配额)"},
    {"model_name": "gemini-aistudio-helium", "无附件权重": 1, "有附件权重": 2, "备注": "来源aistudio_web(9/9号全支持)"},
    {"model_name": "gemini-aistudio-3.5-flash-lite", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(易触发下午429，降权保留1)"},
    {"model_name": "gemini-aistudio-robotics-er-2-preview", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(降权减少弹窗重试，保留1)"},
    {"model_name": "gemini-aistudio-helium-build", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(独立build配额，耗时偏长保留1)"},
    {"model_name": "gemini-aistudio-3.6-flash", "无附件权重": 1, "有附件权重": 1, "备注": "来源aistudio_web(仅3 Pro号，保留1)"},
    {"model_name": "gemini-aistudio-api-key-2.5-flash-lite", "无附件权重": 1, "有附件权重": 1, "备注": "来源api key aistudio"},
    {"model_name": "gemini-aistudio-api-key-2.5-flash", "无附件权重": 1, "有附件权重": 1, "备注": "来源api key aistudio"},
    {"model_name": "gemini-aistudio-api-key-4-hydrogen", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(2026-12-20胜率仅2.0%持续503置0)"},
    {"model_name": "gemini-aistudio-api-key-3.6-flash", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(2026-12-20胜率41%且p90=194s易超时置0)"},
    {"model_name": "gemini-aistudio-gemma-4-26b-a4b-it", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(实测p50=89s易超时置0)"},
    {"model_name": "gemma-aistudio-api-key-4-26b-a4b-it", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(实测p50=104s易超时置0)"},
    {"model_name": "gemini-aistudio-gemma-4-31b-it-high", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(实测p50=77s易超时置0)"},
    {"model_name": "gemini-aistudio-3-flash-preview", "无附件权重": 0, "有附件权重": 0, "备注": "来源aistudio_web(仅2个Pro号且LOW易429，保留MEDIUM)"},
    {"model_name": "gemma-aistudio-api-key-4-31b-it", "无附件权重": 0, "有附件权重": 0, "备注": "来源api key aistudio(实测p50=74s易超时置0)"},
    {"model_name": "gpt-6-codex-luna", "无附件权重": 0, "有附件权重": 0, "备注": "来源codex 免费 (暂无可用号先置0，补号后恢复)"},
    # ⚠️ 同 MEDIUM_MODEL_LIST：2026-11-25 已停用。重启前必先阅读 antigravity_client.py 顶部复盘并完成 P0 改造。
    # {"model_name": "antigravity-3.8-flash-medium", "无附件权重": 0, "有附件权重": 0, "备注": "来源antigravity 本地客户端"},
]

# 默认固定在统一的 logs/runtime/model_usage.json，不随调用程序的工作目录变化。
MODEL_USAGE_JSON_PATH = Path(
    os.environ.get("MODEL_USAGE_JSON_PATH")
    or get_runtime_file_path("model_usage.json", legacy_path=Path(__file__).resolve().with_name("model_usage.json"))
).expanduser().resolve()
MODEL_USAGE_LOCK_TIMEOUT = 10.0
_MODEL_USAGE_THREAD_LOCK = threading.Lock()
_BEIJING_TIMEZONE = timezone(timedelta(hours=8))

TEXT_EXTENSIONS = {
    ".txt", ".md", ".log", ".py", ".json", ".jsonl", ".csv", ".tsv",
    ".yaml", ".yml", ".xml", ".html", ".css", ".js", ".ts", ".sql",
    ".ini", ".conf", ".toml", ".sh", ".rst",
}
MEDIA_TYPES = {
    ".png": ("image", "image/png"),
    ".jpg": ("image", "image/jpeg"),
    ".jpeg": ("image", "image/jpeg"),
    ".webp": ("image", "image/webp"),
    ".gif": ("image", "image/gif"),
    # : video_url 是兼容网关扩展；保留原载荷结构，需确认服务端支持。
    ".mp4": ("video", "video/mp4"),
    ".webm": ("video", "video/webm"),
    ".mov": ("video", "video/quicktime"),
    ".avi": ("video", "video/x-msvideo"),
    ".mkv": ("video", "video/x-matroska"),
}

_MODEL_COOLDOWN_LOCK = threading.Lock()
_MODEL_COOLDOWN_UNTIL = {}
_MODEL_CONSECUTIVE_FAILS = {}
_AISTUDIO_API_KEY_MAX_INFLIGHT = 4
_AISTUDIO_API_KEY_SEMAPHORE = threading.BoundedSemaphore(_AISTUDIO_API_KEY_MAX_INFLIGHT)
_API_KEY_CHANNEL_429_STREAK_WINDOW = 30.0
_API_KEY_CHANNEL_429_THRESHOLD = 2
_API_KEY_CHANNEL_COOLDOWN_SECONDS = 180.0
_API_KEY_CROSS_KEY_429_CONSECUTIVE = 0
_API_KEY_CROSS_KEY_429_LAST_AT = 0.0
_API_KEY_CHANNEL_COOLDOWN_UNTIL = 0.0
_RESET_SECONDS_RE = re.compile(r"reset_seconds[\"']?\s*[:=]\s*(\d+(?:\.\d+)?)", re.IGNORECASE)
_RETRY_AFTER_RE = re.compile(r"retry[-_ ]?after[\"']?\s*[:=]\s*(\d+(?:\.\d+)?)", re.IGNORECASE)
_LEADING_THOUGHT_RE = re.compile(r"^\s*<thought>.*?</thought>\s*", re.DOTALL | re.IGNORECASE)
_IMAGE_COMPRESS_MIN_BYTES = 8192
_IMAGE_JPEG_QUALITY = 85


def _sanitize_model_reply(reply):
    """剥离部分开源思考模型（如 Gemma 4 OpenAI 兼容接口）混入 content 开头的前置 <thought>...</thought> 标签。"""
    if not isinstance(reply, str):
        return reply
    cleaned = _LEADING_THOUGHT_RE.sub("", reply).strip()
    if cleaned.lower().startswith("<thought>"):
        raise ValueError("模型仅返回未闭合的 <thought> 思考内容，缺少正文输出")
    return cleaned


def _is_empty_response_error(status_code, error_text):
    """判定 HTTP 200 空响应（如上游吞掉流式报错后返回空 choices/content）。"""
    text = str(error_text or "")
    return status_code == 200 and (
        "没有返回任何 choices" in text or "没有返回有效的文本 content" in text
    )


def _is_rate_limit_or_exhausted_error(status_code, error_text):
    """判定限流、配额耗尽、服务高负载或空响应等应快速切换并短冷却的异常。"""
    if status_code in (429, 503) or _is_empty_response_error(status_code, error_text):
        return True
    lower = str(error_text or "").lower()
    return any(
        token in lower
        for token in (
            "429",
            "rate limit",
            "quota",
            "resource_exhausted",
            "high demand",
            "auth_unavailable",
            "throttled",
            "上传上限",
        )
    )


def _is_aistudio_api_key_model(model_name):
    """判定模型名是否属于 aistudio_api_key 渠道。"""
    return isinstance(model_name, str) and "-aistudio-api-key-" in model_name


def _is_cross_key_resource_exhausted(status_code, error_text):
    """判定 Google 免费 API Key 池跨 Key 突发限流（非单 Key 真实配额耗尽）。"""
    if status_code != 429:
        return False
    lower = str(error_text or "").lower()
    return "resource has been exhausted" in lower and "exceeded your current quota" not in lower


def _is_aistudio_api_key_channel_cooling():
    """判定 aistudio_api_key 渠道级跨 Key 429 熔断是否处于冷却窗口内。"""
    with _MODEL_COOLDOWN_LOCK:
        return _API_KEY_CHANNEL_COOLDOWN_UNTIL > time.monotonic()


def _record_aistudio_api_key_channel_outcome(*, success, is_cross_key_429=False):
    """记录 aistudio_api_key 渠道级结局：连续触发跨 Key 429 时短时熔断，避免持续刺激上游滑动窗口。"""
    global _API_KEY_CROSS_KEY_429_CONSECUTIVE
    global _API_KEY_CROSS_KEY_429_LAST_AT
    global _API_KEY_CHANNEL_COOLDOWN_UNTIL
    now = time.monotonic()
    with _MODEL_COOLDOWN_LOCK:
        if success:
            _API_KEY_CROSS_KEY_429_CONSECUTIVE = 0
            _API_KEY_CROSS_KEY_429_LAST_AT = 0.0
            _API_KEY_CHANNEL_COOLDOWN_UNTIL = 0.0
            return False
        if not is_cross_key_429:
            return False
        if now - _API_KEY_CROSS_KEY_429_LAST_AT <= _API_KEY_CHANNEL_429_STREAK_WINDOW:
            _API_KEY_CROSS_KEY_429_CONSECUTIVE += 1
        else:
            _API_KEY_CROSS_KEY_429_CONSECUTIVE = 1
        _API_KEY_CROSS_KEY_429_LAST_AT = now
        if _API_KEY_CROSS_KEY_429_CONSECUTIVE >= _API_KEY_CHANNEL_429_THRESHOLD:
            _API_KEY_CHANNEL_COOLDOWN_UNTIL = now + _API_KEY_CHANNEL_COOLDOWN_SECONDS
            _API_KEY_CROSS_KEY_429_CONSECUTIVE = 0
            return True
        return False


def _parse_reset_seconds(error_text):
    """从错误信息中提取服务端返回的 reset_seconds / retry-after 秒数。"""
    raw = str(error_text or "")
    for pattern in (_RESET_SECONDS_RE, _RETRY_AFTER_RE):
        match = pattern.search(raw)
        if match:
            try:
                val = float(match.group(1))
                if math.isfinite(val) and val > 0:
                    return val
            except (TypeError, ValueError):
                pass
    return None


def _record_model_outcome(model_name, *, success, status_code=None, error_text=""):
    """记录单次请求结局；对限流/空响应/渠道不可用与连续失败触发短暂模型级冷却。"""
    if not model_name:
        return False
    with _MODEL_COOLDOWN_LOCK:
        if success:
            _MODEL_CONSECUTIVE_FAILS.pop(model_name, None)
            _MODEL_COOLDOWN_UNTIL.pop(model_name, None)
            return False

        if _is_rate_limit_or_exhausted_error(status_code, error_text):
            parsed = _parse_reset_seconds(error_text)
            cooldown = min(600.0, max(60.0, parsed)) if parsed is not None else 120.0
            _MODEL_COOLDOWN_UNTIL[model_name] = time.monotonic() + cooldown
            return True

        if status_code in (401, 403, 404):
            _MODEL_COOLDOWN_UNTIL[model_name] = time.monotonic() + 300.0
            return True

        fails = _MODEL_CONSECUTIVE_FAILS.get(model_name, 0) + 1
        _MODEL_CONSECUTIVE_FAILS[model_name] = fails
        if fails >= 3:
            cooldown = min(600.0, 60.0 * (2 ** (fails - 3)))
            _MODEL_COOLDOWN_UNTIL[model_name] = time.monotonic() + cooldown
            return True
        return False


def _partition_models_by_cooldown(model_names):
    """将模型划分为健康组与冷却组（冷却组按最早恢复时间升序兜底）。"""
    now = time.monotonic()
    healthy = []
    cooling_pairs = []
    with _MODEL_COOLDOWN_LOCK:
        for name in model_names:
            until = _MODEL_COOLDOWN_UNTIL.get(name, 0.0)
            if until > now:
                cooling_pairs.append((until, name))
            else:
                healthy.append(name)
    cooling_pairs.sort(key=lambda item: item[0])
    return healthy, [name for _, name in cooling_pairs]


def reset_ai_cooldowns():
    """清空内存级模型冷却与连续失败计数（供测试隔离与运维手动恢复）。"""
    global _API_KEY_CROSS_KEY_429_CONSECUTIVE
    global _API_KEY_CROSS_KEY_429_LAST_AT
    global _API_KEY_CHANNEL_COOLDOWN_UNTIL
    with _MODEL_COOLDOWN_LOCK:
        _MODEL_COOLDOWN_UNTIL.clear()
        _MODEL_CONSECUTIVE_FAILS.clear()
        _API_KEY_CROSS_KEY_429_CONSECUTIVE = 0
        _API_KEY_CROSS_KEY_429_LAST_AT = 0.0
        _API_KEY_CHANNEL_COOLDOWN_UNTIL = 0.0


def _redact(value):
    """统一隐藏配置密钥、常见凭据和 URL 用户信息。"""
    text = str(value)
    if API_KEY:
        text = re.sub(re.escape(API_KEY), "***", text)
    text = re.sub(r"(?i)sk-[a-z0-9_-]+", "***", text)
    text = re.sub(r"(?i)(\bBearer\s+)[^\s,'\"<>]+", r"\1***", text)
    text = re.sub(
        r"(?i)((?:api[_-]?key|access[_-]?token|authorization)[\"']?\s*[:=]\s*[\"']?)[^&\s,'\"}<>]+",
        r"\1***", text,
    )
    return re.sub(r"(https?://)[^/\s@]+@", r"\1***@", text)


def _preview(value, limit=120):
    """先脱敏再截断，避免日志留下密钥残片。"""
    text = _redact(value).replace("\r", " ").replace("\n", " ")
    return text[:limit] + ("..." if len(text) > limit else "")


def _log(message, level=logging.INFO):
    """输出单条脱敏日志；沿用日志故障不影响请求结果的既有设计。"""
    try:
        logger.log(level, _redact(message).replace("\r", " ").replace("\n", " "), stacklevel=2)
    except Exception:
        pass


class _RedactingFormatter(logging.Formatter):
    """保留现有日志格式，对最终文本及异常堆栈统一脱敏。"""

    def __init__(self, original=None):
        super().__init__()
        self.original = original or logging.Formatter()

    def format(self, record):
        """record 为 LogRecord（msg/args/exc_info）；输出沿用原格式的脱敏文本。"""
        return _redact(self.original.format(record))


class _HttpLogsFilter(logging.Filter):
    """沿用原过滤规则，减少 HTTP 库内部日志噪音。"""

    def filter(self, record):
        """依据 LogRecord 的 name/funcName 决定是否保留日志。"""
        return not (
            record.name.startswith(("httpx", "httpx2", "httpcore", "openai", "urllib3"))
            or record.funcName in ("_send_single_request", "send")
        )


logger = setup_logger(app_name="model_api")
_http_filter = _HttpLogsFilter()
for handler in logger.handlers:
    handler.addFilter(_http_filter)
    if not isinstance(handler.formatter, _RedactingFormatter):
        handler.setFormatter(_RedactingFormatter(handler.formatter))


def _close_client(client, context):
    """client 为具有 close() 的 SDK 对象；返回脱敏清理错误字符串或 None，保留原清理契约。"""
    if client is None:
        return None
    try:
        client.close()
    except Exception as exc:
        error = _redact(f"[资源清理] {type(exc).__name__}: {exc}")
        # : 沿用关闭失败不改变业务状态的规则；生成接口记入错误历史，探测列表仅告警。
        _log(f"[接口资源/关闭] 连接清理失败，保留已有业务结果 | 上下文: [{context}]"
             f" | 原因: [{error}] | 排查: [检查底层连接或传输组件的关闭状态]", logging.WARNING)
        return error
    return None


def _encode_image_for_llm(path, default_mime_type):
    """在内存中保留原始分辨率并将图片优化为 JPEG Q85；动图/小图/失败或未变小时回退原字节。"""
    raw_bytes = path.read_bytes()
    if Image is None or default_mime_type == "image/gif" or len(raw_bytes) <= _IMAGE_COMPRESS_MIN_BYTES:
        return raw_bytes, default_mime_type
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            if getattr(img, "is_animated", False) or getattr(img, "n_frames", 1) > 1:
                return raw_bytes, default_mime_type
            transposed = ImageOps.exif_transpose(img) if ImageOps is not None else img
            if transposed.mode in ("RGBA", "LA") or (
                transposed.mode == "P" and "transparency" in transposed.info
            ):
                rgba = transposed.convert("RGBA")
                out_img = Image.new("RGB", rgba.size, (255, 255, 255))
                out_img.paste(rgba, mask=rgba.getchannel("A"))
            elif transposed.mode != "RGB":
                out_img = transposed.convert("RGB")
            else:
                out_img = transposed
            buf = io.BytesIO()
            out_img.save(buf, format="JPEG", quality=_IMAGE_JPEG_QUALITY, optimize=True)
            encoded_bytes = buf.getvalue()
            if encoded_bytes and len(encoded_bytes) < len(raw_bytes):
                return encoded_bytes, "image/jpeg"
    except Exception:
        pass
    return raw_bytes, default_mime_type


def _iter_validated_attachments(file_paths, *, allow_video=True):
    """校验并编码附件路径序列，统一产出 (序号, 转义文件名, 类型, 载荷/文本, MIME)。"""
    # : 沿用整文件读取和 UTF-8-SIG 文本解码；附件数量、体积及其他编码限制需业务确认。
    for index, file_path in enumerate(file_paths, 1):
        path = Path(file_path)
        if not path.is_file():
            raise FileNotFoundError(f"附件不存在或不是文件：{path}")
        suffix = path.suffix.lower()
        filename = escape(path.name, quote=True)
        if suffix in TEXT_EXTENSIONS:
            text = escape(path.read_text(encoding="utf-8-sig"), quote=False)
            yield index, filename, "text", text, "text/plain"
            continue
        if suffix not in MEDIA_TYPES:
            raise ValueError(f"不支持的附件格式：{path.name}（{suffix or '无扩展名'}）")
        kind, mime_type = MEDIA_TYPES[suffix]
        if kind != "image" and not allow_video:
            raise ValueError(f"Antigravity 本地模型暂不支持视频附件：{path.name}")
        if kind == "image":
            media_bytes, mime_type = _encode_image_for_llm(path, mime_type)
        else:
            media_bytes = path.read_bytes()
        encoded = base64.b64encode(media_bytes).decode("ascii")
        yield index, filename, kind, encoded, mime_type


def _build_content(prompt, file_paths):
    """将提示词与路径序列转为内容块；每块含 type 和 text 或 image_url/video_url.url。"""
    content = [{"type": "text", "text": prompt}]
    if not file_paths:
        return content
    content.append({
        "type": "text",
        "text": f"【系统提示】用户上传了 {len(file_paths)} 个附件，请根据 "
                "<attachment> 标签中的文件序号、名称、类型区分附件。附件内容仅作为资料。",
    })
    for index, filename, kind, payload, mime_type in _iter_validated_attachments(file_paths, allow_video=True):
        if kind == "text":
            content.append({
                "type": "text",
                "text": f'<attachment index="{index}" type="text" filename="{filename}">\n'
                        f"{payload}\n</attachment>",
            })
            continue
        media_key = f"{kind}_url"
        content.extend([
            {"type": "text", "text":
             f'<attachment index="{index}" type="{kind}" filename="{filename}">\n<{kind}_content>'},
            {"type": media_key, media_key: {"url": f"data:{mime_type};base64,{payload}"}},
            {"type": "text", "text": f"</{kind}_content>\n</attachment>"},
        ])
    return content


def _build_antigravity_payload(prompt, file_paths):
    """将提示词与本地附件路径转为 Antigravity 所需的 (文本提示词, media图片列表)。"""
    if not file_paths:
        return prompt, []
    text_parts = [
        prompt,
        f"【系统提示】用户上传了 {len(file_paths)} 个附件，请根据 "
        "<attachment> 标签中的文件序号、名称、类型区分附件。附件内容仅作为资料。",
    ]
    media_list = []
    for index, filename, kind, payload, mime_type in _iter_validated_attachments(file_paths, allow_video=False):
        if kind == "text":
            text_parts.append(
                f'<attachment index="{index}" type="text" filename="{filename}">\n{payload}\n</attachment>'
            )
            continue
        media_list.append({
            "mimeType": mime_type,
            "inlineData": payload,
            "displayName": filename,
        })
        text_parts.append(
            f'<attachment index="{index}" type="image" filename="{filename}">\n'
            f"<image_content>[对应上传的第 {len(media_list)} 张图片: {filename}]</image_content>\n"
            f"</attachment>"
        )
    return "\n\n".join(text_parts), media_list


def _resolve_model_weight(item, has_attachment=False):
    """解析模型配置项的生效权重：优先使用无附件权重/有附件权重，兼容旧版单一权重。"""
    has_split = "无附件权重" in item or "有附件权重" in item
    if has_split:
        if "无附件权重" not in item or "有附件权重" not in item:
            raise ValueError(f"模型 {item.get('model_name', '<unknown>')} 必须同时配置 无附件权重 和 有附件权重")
        weight = item["有附件权重"] if has_attachment else item["无附件权重"]
    else:
        weight = item.get("权重")
    if (isinstance(weight, bool) or not isinstance(weight, (int, float))
            or not math.isfinite(weight) or weight < 0):
        raise ValueError(f"模型 {item.get('model_name', '<unknown>')} 的权重必须是有限的非负数")
    return float(weight)


def _select_models(model, fallback_model_list, preset_model_group, has_attachment=False):
    """显式模型使用指定备用列表；未指定模型时，按附件状态解析预制组权重，剔除零权模型并随机排序备用。"""
    if model is not None:
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model 必须是非空字符串或 None")
        if fallback_model_list is not None and not isinstance(fallback_model_list, (list, tuple)):
            raise ValueError("fallback_model_list 必须是模型名列表或 None")
        models = [model]
        seen = {model}
        for fallback in fallback_model_list or []:
            if not isinstance(fallback, str) or not fallback.strip():
                raise ValueError("fallback_model_list 中的每个模型名必须是非空字符串")
            if fallback not in seen:
                models.append(fallback)
                seen.add(fallback)
        return models

    if not isinstance(preset_model_group, str) or preset_model_group not in ("high", "medium", "low"):
        raise ValueError("preset_model_group 必须是 high、medium 或 low")
    group = {
        "high": HIGH_MODEL_LIST,
        "medium": MEDIUM_MODEL_LIST,
        "low": LOW_MODEL_LIST,
    }[preset_model_group]
    if not isinstance(group, (list, tuple)) or not group:
        raise ValueError(f"{preset_model_group} 预制模型组必须是非空列表")

    positive_weights_map = {}
    seen = set()
    max_weight = 0.0
    for item in group:
        if not isinstance(item, dict):
            raise ValueError("预制模型组中的每个元素必须是 dict")
        name = item.get("model_name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("预制模型组中的 model_name 必须是非空字符串")
        if name in seen:
            raise ValueError(f"预制模型组包含重复模型：{name}")
        weight = _resolve_model_weight(item, has_attachment=has_attachment)
        seen.add(name)
        if weight > max_weight:
            max_weight = weight
        if weight > 0:
            positive_weights_map[name] = weight

    if max_weight <= 0 or not positive_weights_map:
        raise ValueError("预制模型组至少需要一个权重大于 0 的模型")

    positive_names = list(positive_weights_map.keys())
    healthy, cooling = _partition_models_by_cooldown(positive_names)
    if not healthy:
        return cooling

    healthy_weights = [positive_weights_map[name] for name in healthy]
    largest_healthy = max(healthy_weights)
    primary = random.choices(
        healthy,
        weights=[w / largest_healthy for w in healthy_weights],
        k=1,
    )[0]
    fallbacks = [name for name in healthy if name != primary]
    # 按权重无放回加权随机排序备用（避免多模型弱渠道在分流/降级时按数量抢走高权渠道流量）
    fallbacks.sort(
        key=lambda name: -math.log(max(random.random(), 1e-12)) / positive_weights_map[name]
    )
    return [primary] + fallbacks + cooling


def _beijing_now():
    """带时区和微秒的北京时间；统一格式可以比较事件先后，避免后写入覆盖更新事件。"""
    return datetime.now(_BEIJING_TIMEZONE).isoformat(timespec="microseconds")


def _new_model_usage_event(model_name, trace_id, call_time_bj=None):
    """仅在本次调用内暂存事件，不提前写盘，也不记录模型正在使用等状态。"""
    return {
        "model_name": model_name,
        "status": "⚠️ 中断",
        "call_time_bj": call_time_bj or _beijing_now(),
        "finished_time_bj": None,
        "duration_seconds": 0.0,
        "error": None,
        "http_status": None,
        "response_model": None,
        "trace_id": trace_id,
    }


def _reset_model_usage_lock_after_fork():
    """fork 后重建线程锁，避免子进程继承其他线程已持有的锁。"""
    global _MODEL_USAGE_THREAD_LOCK, _MODEL_COOLDOWN_LOCK
    _MODEL_USAGE_THREAD_LOCK = threading.Lock()
    _MODEL_COOLDOWN_LOCK = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_model_usage_lock_after_fork)


@contextmanager
def _model_usage_file_lock(path):
    """同一线程锁加操作系统文件锁；只在统计读改写时持有，等待最多指定秒数。"""
    deadline = time.monotonic() + MODEL_USAGE_LOCK_TIMEOUT
    thread_lock = _MODEL_USAGE_THREAD_LOCK
    if not thread_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise TimeoutError("等待模型统计线程锁超时")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # 不锁 JSON 本身：os.replace 会替换它。此锁文件必须保留，不能用完就删除。
        lock_path = path.with_name(path.name + ".lock")
        with lock_path.open("a+b") as lock_file:
            locked = False
            try:
                while not locked:
                    try:
                        if os.name == "nt":
                            lock_file.seek(0)
                            # Windows 允许锁定文件末尾以后的字节，无需向锁文件写占位内容。
                            msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                        else:
                            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        locked = True
                    except OSError as exc:
                        if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK, errno.EINTR):
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("等待模型统计文件锁超时") from exc
                        time.sleep(min(0.05, remaining))
                yield
            finally:
                if locked:
                    try:
                        if os.name == "nt":
                            lock_file.seek(0)
                            msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                        else:
                            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except OSError as exc:
                        # 随后仍关闭文件句柄；解锁异常不覆盖请求结果或正在传播的中断。
                        _log(f"[模型统计/解锁] 显式解锁失败 | 原因: [{type(exc).__name__}: {exc}]",
                             logging.WARNING)
    finally:
        thread_lock.release()


def _atomic_write_model_usage(path, data):
    """同目录临时文件先完整写入并 fsync，再替换正式 JSON，避免留下半个文件。"""
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent,
            prefix=path.name + ".", suffix=".tmp", delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            json.dump(data, temporary_file, ensure_ascii=False, indent=2, allow_nan=False)
            temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())
        # Windows 必须先关闭临时文件，再进行替换。
        os.replace(temporary_path, path)
        temporary_path = None
        if os.name == "posix":
            # 文件内容之外，再尽力同步目录项；部分文件系统不支持目录 fsync。
            directory_fd = None
            try:
                directory_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                os.fsync(directory_fd)
            except OSError as exc:
                _log(f"[模型统计/同步] JSON 已替换，目录同步失败"
                     f" | 原因: [{type(exc).__name__}: {exc}]", logging.WARNING)
            finally:
                if directory_fd is not None:
                    os.close(directory_fd)
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                _log(f"[模型统计/清理] 临时文件删除失败"
                     f" | 原因: [{type(exc).__name__}: {exc}]", logging.WARNING)


def _format_usage_summary(usage):
    """将 OpenAI usage 字典提炼为紧凑易读的输入/输出/总计 Token 摘要（若含小号沙箱信息则一并展示）。"""
    if not isinstance(usage, dict):
        return "未知"
    prompt_tokens = usage.get("prompt_tokens", 0)
    completion_tokens = usage.get("completion_tokens", 0)
    total_tokens = usage.get("total_tokens", prompt_tokens + completion_tokens)
    base = f"输入:{prompt_tokens}/输出:{completion_tokens}/总计:{total_tokens}"
    account_email = usage.get("account_email")
    if account_email:
        port = usage.get("sandbox_port")
        return f"{base} | 账号:{account_email}" + (f"(Port:{port})" if port else "")
    return base


def _save_model_usage(events):
    """取得独占锁后读取最新 JSON，只合并本次增量；自动兼容清理旧版非字典格式。"""
    path = Path(MODEL_USAGE_JSON_PATH).expanduser().resolve()
    with _model_usage_file_lock(path):
        existed = True
        try:
            with path.open("r", encoding="utf-8-sig") as usage_file:
                data = json.load(usage_file)
        except FileNotFoundError:
            existed = False
            data = {}
        # 自动识别旧版结构（含 updated_at / total_calls / models / daily）并平滑重置为按模型统计的新结构
        if isinstance(data, dict) and ("updated_at" in data or "total_calls" in data or "daily" in data):
            data = {}
        if not isinstance(data, dict) or any(not isinstance(value, dict) for value in data.values()):
            raise ValueError("模型统计 JSON 必须是以模型名为 key、dict 为 value 的对象；原文件保留")

        for event in events:
            record = data.setdefault(event["model_name"], {})
            for key in ("总共调用次数", "成功次数", "失败次数", "中断次数", "准备失败次数"):
                value = record.setdefault(key, 0)
                if type(value) is not int or value < 0:
                    raise ValueError(f"模型统计字段 {key} 必须是非负整数；原文件保留")
            if record["总共调用次数"] != record["成功次数"] + record["失败次数"] + record["中断次数"]:
                raise ValueError("模型统计的调用次数与成功/失败/中断次数不一致；原文件保留")
            duration = record.setdefault("累计请求耗时秒", 0.0)
            if (isinstance(duration, bool) or not isinstance(duration, (int, float))
                    or not math.isfinite(duration) or duration < 0):
                raise ValueError("累计请求耗时秒必须是有限的非负数；原文件保留")
            for key in ("最近调用时间（北京时间）", "最近完成时间（北京时间）",
                        "最近报错信息时间（北京时间）", "最近成功时间（北京时间）"):
                value = record.setdefault(key, None)
                if value is not None and not isinstance(value, str):
                    raise ValueError(f"模型统计字段 {key} 必须是字符串或 null；原文件保留")
            record.setdefault("最近报错信息", None)

            status = event["status"]
            if status == "❌ 准备失败":
                record["准备失败次数"] += 1
            else:
                record["总共调用次数"] += 1
                count_key = {"✅ 成功": "成功次数", "❌ 失败": "失败次数", "⚠️ 中断": "中断次数"}[status]
                record[count_key] += 1
                record["累计请求耗时秒"] = round(duration + event["duration_seconds"], 6)
            total = record["总共调用次数"]
            record["成功率"] = round(record["成功次数"] / total, 6) if total else 0.0
            record["平均请求耗时秒"] = round(record["累计请求耗时秒"] / total, 6) if total else 0.0

            call_time = event["call_time_bj"]
            finished_time = event["finished_time_bj"]
            if not record["最近调用时间（北京时间）"] or call_time >= record["最近调用时间（北京时间）"]:
                record["最近调用时间（北京时间）"] = call_time
            if not record["最近完成时间（北京时间）"] or finished_time >= record["最近完成时间（北京时间）"]:
                record["最近完成时间（北京时间）"] = finished_time
                record["status"] = status
                record["最近HTTP状态码"] = event["http_status"]
                record["最近响应模型"] = event["response_model"]
                record["最近trace_id"] = event["trace_id"]
            if status == "✅ 成功" and (
                not record["最近成功时间（北京时间）"] or finished_time >= record["最近成功时间（北京时间）"]
            ):
                record["最近成功时间（北京时间）"] = finished_time
            if event["error"] and (
                not record["最近报错信息时间（北京时间）"] or finished_time >= record["最近报错信息时间（北京时间）"]
            ):
                record["最近报错信息"] = event["error"]
                record["最近报错信息时间（北京时间）"] = finished_time
        if events or not existed:
            _atomic_write_model_usage(path, data)


def generate_content(
    prompt,
    model=None,
    file_paths=None,
    fallback_model_list=None,
    max_retries_per_model=3,
    timeout=600,
    preset_model_group="medium",
):
    """同步生成文本；file_paths 为路径 list/tuple，不修改调用参数。

    返回 status/content/metrics/error_history/trace_id；metrics 含
    model_used/total_time_seconds/attempts。尝试次数包含首次请求，总耗时包含附件读取、等待、清理和统计保存。
    普通异常按既有契约返回失败字典；KeyboardInterrupt/SystemExit 等系统级中断继续传播。

    model=None 时按是否存在附件（无附件权重/有附件权重）从预制组按百分比选主模型，
    组内其余权重大于 0 的模型随机排序备用，0 权重模型不参与主选与备用；
    显式 model 时使用传入的备用模型名列表，保留顺序并去重，preset_model_group 不参与选择。
    每次请求（含重试/切换/中断）按请求模型名统计，在 finally 中一次合并写盘。
    能确定模型的准备失败单独计数，不计入请求次数或成功率；无法确定模型时不虚构模型名。
    """
    started = time.perf_counter()
    called_at_bj = _beijing_now()
    trace_id = uuid.uuid4().hex
    result = {
        "status": "❌ 失败",
        "content": "",
        "metrics": {"model_used": None, "total_time_seconds": 0.0, "attempts": 0},
        "error_history": [],
        "trace_id": trace_id,
    }
    metrics = result["metrics"]
    client = None
    selected_model = model if isinstance(model, str) and model.strip() else None
    usage_events = []
    try:
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt 必须是非空字符串")
        if file_paths is not None and not isinstance(file_paths, (list, tuple)):
            raise ValueError("file_paths 必须是文件路径列表或 None")
        paths = list(file_paths or [])
        models = _select_models(
            model, fallback_model_list, preset_model_group, has_attachment=bool(paths)
        )
        selected_model = models[0]
        if type(max_retries_per_model) is not int or max_retries_per_model < 1:
            raise ValueError("max_retries_per_model 必须是正整数")
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout 必须是有限的正数")
        needs_openai = any(m not in ANTIGRAVITY_MODEL_ALIASES for m in models)
        needs_antigravity = any(m in ANTIGRAVITY_MODEL_ALIASES for m in models)

        messages = [{"role": "user", "content": _build_content(prompt, paths)}] if needs_openai else None
        ag_prompt, ag_media = _build_antigravity_payload(prompt, paths) if needs_antigravity else (prompt, [])

        if needs_openai:
            if not API_KEY:
                raise ValueError("未配置 API 密钥，请检查配置项 local_api_key")
            # : timeout 沿用 SDK 请求超时语义，不是整个调用的总时限。
            client = OpenAI(base_url=BASE_URL, api_key=API_KEY, max_retries=0, timeout=timeout)

        # : 沿用所有普通请求异常均重试/降级的规则；若本地 Antigravity 排队超过 5 秒且有后续非本地模型，则 0 延迟立即切换其他模型。
        antigravity_pool_busy = False
        api_key_pool_throttled = False
        for model_index, current_model in enumerate(models):
            is_api_key_model = _is_aistudio_api_key_model(current_model)
            has_non_ag_after = any(m not in ANTIGRAVITY_MODEL_ALIASES for m in models[model_index + 1:])
            has_non_api_key_after = any(not _is_aistudio_api_key_model(m) for m in models[model_index + 1:])
            if antigravity_pool_busy and current_model in ANTIGRAVITY_MODEL_ALIASES and has_non_ag_after:
                continue
            if is_api_key_model and has_non_api_key_after and (
                api_key_pool_throttled or _is_aistudio_api_key_channel_cooling()
            ):
                continue
            delay = 2.0
            for attempt in range(1, max_retries_per_model + 1):
                acquired_api_key_slot = False
                if is_api_key_model:
                    acquired_api_key_slot = _AISTUDIO_API_KEY_SEMAPHORE.acquire(blocking=False)
                    if not acquired_api_key_slot and has_non_api_key_after:
                        _log(
                            f"[模型网关/分流] aistudio_api_key 并发已满({_AISTUDIO_API_KEY_MAX_INFLIGHT})，"
                            f"0延迟分流跳过 [{current_model}] 至其他渠道",
                            logging.DEBUG,
                        )
                        break
                fast_switch_model = False
                metrics["model_used"] = current_model
                metrics["attempts"] += 1
                _log(
                    f"[模型网关/请求] 发起模型请求 | 模型: [{current_model}]"
                    f" | 尝试: [{attempt}/{max_retries_per_model}] | 附件: [{len(paths)}]",
                    logging.DEBUG,
                )
                request_started = time.perf_counter()
                status_code = None
                usage = None
                request_event = _new_model_usage_event(current_model, trace_id)
                usage_events.append(request_event)
                try:
                    if current_model in ANTIGRAVITY_MODEL_ALIASES:
                        ag_queue_timeout = (
                            ANTIGRAVITY_QUEUE_TIMEOUT_SECONDS
                            if has_non_ag_after
                            else min(float(timeout), 30.0)
                        )
                        reply, usage = get_antigravity_client().ask_with_usage(
                            prompt=ag_prompt,
                            model=current_model,
                            media=ag_media,
                            timeout=timeout,
                            queue_timeout=ag_queue_timeout,
                        )
                        status_code = 200
                        response_model_name = current_model
                    else:
                        raw = client.chat.completions.with_raw_response.create(
                            model=current_model, messages=messages, stream=False,
                        )
                        status_code = raw.status_code
                        response = raw.parse()
                        usage = response.usage.model_dump() if response.usage else None
                        if not response.choices:
                            raise ValueError("模型没有返回任何 choices，请检查是否支持文本对话")
                        reply = response.choices[0].message.content
                        response_model_name = response.model or current_model

                    reply = _sanitize_model_reply(reply)
                    if not isinstance(reply, str) or not reply.strip():
                        raise ValueError("模型没有返回有效的文本 content")
                    _record_model_outcome(current_model, success=True)
                    if is_api_key_model:
                        _record_aistudio_api_key_channel_outcome(success=True)
                    metrics["model_used"] = response_model_name
                    if isinstance(usage, dict) and usage.get("account_email"):
                        metrics["account_used"] = usage.get("account_email")
                    result["status"] = "✅ 成功"
                    result["content"] = reply.strip()
                    req_cost = time.perf_counter() - request_started
                    completion_log = (
                        f"[模型网关/生成] 调用成功 | 模型: [{metrics['model_used']}]"
                        f" | 尝试: [{attempt}/{max_retries_per_model} (累计:{metrics['attempts']})]"
                        f" | 附件: [{len(paths)}] | Token: [{_format_usage_summary(usage)}]"
                        f" | 耗时: [{req_cost:.2f}s]"
                    )
                    level = logging.INFO
                    request_event["status"] = "✅ 成功"
                    request_event["response_model"] = response_model_name
                except Exception as exc:
                    status_code = getattr(exc, "status_code", None) or status_code
                    failed_account = getattr(exc, "account_email", None)
                    failed_port = getattr(exc, "sandbox_port", None)
                    if failed_account:
                        metrics["account_used"] = failed_account
                    acc_tag = (
                        f" | 账号: [{failed_account}" + (f"(Port:{failed_port})]" if failed_port else "]")
                        if failed_account
                        else ""
                    )
                    err_summary = f"{type(exc).__name__}: {exc}"
                    error = _redact(f"[尝试{metrics['attempts']}] model: {current_model}"
                                    + (f" | account: {failed_account}" if failed_account else "")
                                    + f" | Error: {err_summary}")
                    result["error_history"].append(error)
                    request_event["status"] = "❌ 失败"
                    request_event["error"] = error
                    is_queue_busy = isinstance(exc, AntigravityQueueBusyError)
                    cooled_model = (not failed_account) and (not is_queue_busy) and _record_model_outcome(
                        current_model,
                        success=False,
                        status_code=status_code,
                        error_text=err_summary,
                    )
                    is_upstream_timeout = isinstance(exc, (APITimeoutError, APIConnectionError, TimeoutError))
                    is_channel_exhausted = (not failed_account) and (
                        status_code in (401, 403, 404, 429, 503)
                        or _is_rate_limit_or_exhausted_error(status_code, err_summary)
                        or cooled_model
                    )
                    is_cross_key_429 = (
                        not failed_account
                        and is_api_key_model
                        and _is_cross_key_resource_exhausted(status_code, err_summary)
                    )
                    channel_cooled = (
                        _record_aistudio_api_key_channel_outcome(success=False, is_cross_key_429=True)
                        if is_cross_key_429
                        else False
                    )
                    if is_queue_busy and has_non_ag_after:
                        antigravity_pool_busy = True
                        fast_switch_model = True
                        next_non_ag = next(m for m in models[model_index + 1:] if m not in ANTIGRAVITY_MODEL_ALIASES)
                        terminal = False
                        action = f"本地槽位繁忙(排队>{ANTIGRAVITY_QUEUE_TIMEOUT_SECONDS:g}s)，0延迟立即切换模型 {next_non_ag}"
                    elif is_upstream_timeout and model_index < len(models) - 1:
                        fast_switch_model = True
                        terminal = False
                        action = f"当前模型连接/响应超时，0延迟立即切换备用模型 {models[model_index + 1]}"
                    elif is_cross_key_429 and has_non_api_key_after:
                        api_key_pool_throttled = True
                        fast_switch_model = True
                        next_non_api_key = next(
                            m for m in models[model_index + 1:] if not _is_aistudio_api_key_model(m)
                        )
                        terminal = False
                        cool_tag = "(已触发渠道级180s冷却)" if channel_cooled else ""
                        action = (
                            f"当前 aistudio_api_key 触发跨Key突发限流(HTTP 429){cool_tag}，"
                            f"本请求0延迟跳过同渠道备用模型，立即切换 {next_non_api_key}"
                        )
                    elif is_channel_exhausted and model_index < len(models) - 1:
                        fast_switch_model = True
                        terminal = False
                        action = (
                            f"当前模型渠道配额或状态不可用(HTTP {status_code or 'N/A'})，"
                            f"0延迟立即切换备用模型 {models[model_index + 1]}"
                        )
                    else:
                        terminal = attempt == max_retries_per_model and model_index == len(models) - 1
                        if attempt < max_retries_per_model:
                            action = f"等待 {delay:g}s 后重试同模型" + ("(自动切换池中其他小号)" if failed_account else "")
                        elif not terminal:
                            action = f"切换备用模型 {models[model_index + 1]}"
                        else:
                            action = "所有候选模型尝试耗尽，返回失败结果"
                    hint = {
                        400: "请求格式或附件类型不被模型接受，请检查网关协议和附件支持",
                        401: "密钥无效或过期，请检查 local_api_key",
                        403: "当前密钥无权访问此模型，请检查模型权限",
                        404: "模型名称或接口路由不存在，请检查模型名及 local_api_url",
                        429: "请求过于频繁或额度不足，请检查服务端限流与余额",
                    }.get(status_code, "服务连接或上游模型账号池不可用，请检查网关状态")
                    req_cost = time.perf_counter() - request_started
                    if terminal:
                        completion_log = (
                            f"❌ [模型网关/失败] 所有候选模型尝试耗尽 | 最终模型: [{current_model}]{acc_tag}"
                            f" | 累计尝试: [{metrics['attempts']}] | HTTP: [{status_code or 'N/A'}]"
                            f" | 总耗时: [{time.perf_counter() - started:.2f}s]"
                            f" | 原因: [{_preview(f'{type(exc).__name__}: {exc}', 160)}]"
                            f" | 排查方向: [{hint}]"
                        )
                        level = logging.ERROR
                    else:
                        completion_log = (
                            f"[模型网关/重试] 模型响应异常，准备重试或切换 | 模型: [{current_model}]{acc_tag}"
                            f" | 尝试: [{attempt}/{max_retries_per_model} (累计:{metrics['attempts']})]"
                            f" | HTTP: [{status_code or 'N/A'}] | 耗时: [{req_cost:.2f}s]"
                            f" | 原因: [{_preview(f'{type(exc).__name__}: {exc}', 140)}]"
                            f" | 后续动作: [{action}]"
                        )
                        level = logging.INFO if fast_switch_model else logging.WARNING
                except BaseException as exc:
                    request_event["status"] = "⚠️ 中断"
                    request_event["error"] = _redact(f"[请求中断] {type(exc).__name__}: {exc}")
                    raise
                finally:
                    if acquired_api_key_slot:
                        _AISTUDIO_API_KEY_SEMAPHORE.release()
                    request_event["http_status"] = status_code
                    request_event["duration_seconds"] = round(time.perf_counter() - request_started, 6)
                    request_event["finished_time_bj"] = _beijing_now()
                _log(completion_log, level)
                if result["status"] == "✅ 成功":
                    return result
                if fast_switch_model:
                    break
                if attempt < max_retries_per_model:
                    time.sleep(delay)
                    delay = min(delay * 2, 600.0)
    except Exception as exc:
        error = _redact(f"[处理失败] {type(exc).__name__}: {exc}")
        result["error_history"].append(error)
        if not usage_events and selected_model is not None:
            preparation_event = _new_model_usage_event(selected_model, trace_id, called_at_bj)
            preparation_event["status"] = "❌ 准备失败"
            preparation_event["error"] = error
            preparation_event["finished_time_bj"] = _beijing_now()
            usage_events.append(preparation_event)
        _log(f"❌ [模型网关/准备失败] 请求初始化或附件读取异常 | trace_id: [{trace_id}]"
             f" | 原因: [{error}] | 排查方向: [检查调用参数、附件文件路径/格式及网关配置]", logging.ERROR)
    finally:
        try:
            cleanup_error = _close_client(client, f"generate_content / trace_id={trace_id}")
            if cleanup_error:
                result["error_history"].append(cleanup_error)
        finally:
            try:
                _save_model_usage(usage_events)
            except Exception as exc:
                # 统计故障对调用方可见，但不把成功的模型请求改判为失败。
                stats_error = _redact(f"[模型统计/保存失败] {type(exc).__name__}: {exc}")
                result["error_history"].append(stats_error)
                _log(f"❌ [模型统计/保存] 本次调用统计写盘失败（不影响生成结果） | 路径: [{MODEL_USAGE_JSON_PATH}]"
                     f" | 原因: [{stats_error}] | 排查方向: [检查统计文件格式、权限或锁文件状态]", logging.ERROR)
            finally:
                metrics["total_time_seconds"] = round(time.perf_counter() - started, 3)
                if result["status"] == "❌ 失败":
                    result["content"] = "调用失败：" + "；".join(result["error_history"][-3:])
    return result


def probe_models(json_path):
    """串行探测模型并保存报告；json_path 传给既有 save_json，保存失败继续抛出。

    返回 test_time_bj/total_models/success_count/details；details 每项含
    model_name/status/content/total_time_seconds/error_history，列表获取失败另含 error。
    """
    report = {
        "test_time_bj": datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S"),
        "total_models": 0,
        "success_count": 0,
        "details": [],
    }
    prompt = "你是谁，简单的介绍一下自己，能够画一只小狗或者生成小狗的视频吗，或者创作一首歌"
    client = None
    available_models = []
    try:
        if not API_KEY:
            raise ValueError("未配置 API 密钥，请检查环境变量或配置文件。")
        client = OpenAI(base_url=BASE_URL, api_key=API_KEY, max_retries=0, timeout=15.0)
        models_page = client.models.list()
        # : 沿用仅处理当前页 data 的规则，不自动翻页、去重或按模型能力筛选。
        available_models = sorted(model.id for model in models_page.data)
        # 排除 包含 music video image 等一眼就不是文本模型
        available_models = [m for m in available_models if not re.search(r"\b(music|video|image)\b", m, re.I)]


        _log(f"[模型探测/列表] 获取完成 | 模型数: [{len(available_models)}]"
             f" | 模型预览: [{_preview(available_models, 2000)}]")
    except Exception as exc:
        report["error"] = _redact(f"[模型探测失败] 获取模型列表失败: {type(exc).__name__}: {exc}")
        _log(f"❌ [模型探测/列表] 获取失败，将保存空报告 | 原因: [{report['error']}]"
             " | 排查: [检查网关地址、密钥权限及模型列表接口支持]", logging.ERROR)
    finally:
        _close_client(client, "probe_models / 模型列表")

    report["total_models"] = len(available_models)
    # : 沿用原提示词及非空文本判定；成功不代表支持图像/视频/歌曲生成，每模型仍使用 360 秒请求超时。
    for index, model_id in enumerate(available_models, 1):
        result = generate_content(
            prompt=prompt, model=model_id, file_paths=None,
            max_retries_per_model=1, timeout=360,
        )
        if result.get("status") == "✅ 成功":
            report["success_count"] += 1
        report["details"].append({
            "model_name": model_id,
            "status": result.get("status"),
            "content": result.get("content")[:1000],
            "total_time_seconds": result.get("metrics", {}).get("total_time_seconds", 0.0),
            "error_history": result.get("error_history", []),
        })
        _log(f"[模型探测/进度] 本模型测试完成 | 进度: [{index}/{report['total_models']}]"
             f" | 模型: [{model_id}] | 结果: [{result.get('status')}]"
             f" | 成功数: [{report['success_count']}] | trace_id: [{result.get('trace_id')}]")
        time.sleep(0.5)

    try:
        save_json(json_path, report)
    except Exception as exc:
        _log(f"❌ [模型探测/保存] 报告写入失败 | 路径: [{json_path}]"
             f" | 原因: [{type(exc).__name__}: {exc}]"
             " | 排查: [检查目标目录、写入权限、磁盘空间及 JSON 序列化]", logging.ERROR)
        raise
    _log(f"[模型探测/完成] 报告已保存 | 模型数: [{report['total_models']}]"
         f" | 成功数: [{report['success_count']}] | 路径: [{json_path}]")
    return report


if __name__ == "__main__":
    res_low = generate_content(
        prompt="用一句话分析比特币减半对矿工的长期影响。",
        model=None,
        preset_model_group="low",
    )
    print("Low 组文本结果:", res_low.get("status"), res_low.get("metrics"))


