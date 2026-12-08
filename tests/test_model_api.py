# -*- coding: utf-8 -*-
"""Model gateway unit tests: fast-switch on empty HTTP 200 / throttled 502, cooldown ordering, and lossless-resolution image encoding."""
import base64
import io
import random
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from PIL import Image, ImageChops, ImageDraw

from app.ai_api import model_api


def _make_fake_openai_factory(handler):
    calls = []

    class FakeHttpError(Exception):
        def __init__(self, msg, status_code=None):
            super().__init__(msg)
            self.status_code = status_code

    class FakeCompletions:
        def create(self, **kwargs):
            calls.append(dict(kwargs))
            outcome = handler(kwargs)
            if isinstance(outcome, Exception):
                raise outcome
            model_used, choices_content = outcome
            if choices_content is None:
                choices = []
            else:
                choices = [SimpleNamespace(message=SimpleNamespace(content=choices_content))]
            resp_obj = SimpleNamespace(
                choices=choices,
                model=model_used,
                usage=SimpleNamespace(
                    model_dump=lambda: {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
                ),
            )
            return SimpleNamespace(status_code=200, parse=lambda: resp_obj)

    class FakeClient:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.chat = SimpleNamespace(
                completions=SimpleNamespace(with_raw_response=FakeCompletions())
            )

        def close(self):
            pass

    return FakeClient, FakeHttpError, calls


def _save_noisy_png(path: Path, size, *, mode: str = "RGB") -> int:
    base = Image.effect_noise(size, 16.0)
    grad = Image.linear_gradient("L").resize(size)
    r = ImageChops.blend(base, grad, 0.7)
    g = ImageChops.blend(base, grad.transpose(Image.FLIP_TOP_BOTTOM), 0.7)
    if mode == "RGBA":
        alpha = Image.new("L", size, 255)
        alpha.paste(0, (0, 0, size[0], 60))
        img = Image.merge("RGBA", (r, g, grad, alpha))
    else:
        img = Image.merge("RGB", (r, g, grad))
    img.save(path, format="PNG")
    return path.stat().st_size


class TestModelApi(unittest.TestCase):
    def setUp(self):
        model_api.reset_ai_cooldowns()
        self._tmp = tempfile.TemporaryDirectory()
        self._usage_path = Path(self._tmp.name) / "model_usage.json"

    def tearDown(self):
        model_api.reset_ai_cooldowns()
        self._tmp.cleanup()

    def test_model_lists_remain_intact(self):
        for group in (model_api.HIGH_MODEL_LIST, model_api.MEDIUM_MODEL_LIST, model_api.LOW_MODEL_LIST):
            self.assertGreater(len(group), 0)
            for entry in group:
                self.assertIn("无附件权重", entry)
                self.assertIn("有附件权重", entry)
            self.assertEqual(sum(m["无附件权重"] for m in group), 100)
            self.assertEqual(sum(m["有附件权重"] for m in group), 100)

        low_by_name = {m["model_name"]: m for m in model_api.LOW_MODEL_LIST}
        med_by_name = {m["model_name"]: m for m in model_api.MEDIUM_MODEL_LIST}
        high_by_name = {m["model_name"]: m for m in model_api.HIGH_MODEL_LIST}
        self.assertGreater(low_by_name["gpt-5.6-max"]["无附件权重"], 0)
        self.assertEqual(low_by_name["gpt-5.6-max"]["有附件权重"], 0)
        self.assertEqual(high_by_name["gpt-6.1-sol-max"]["无附件权重"], 0)
        self.assertEqual(high_by_name["gpt-6.1-sol-max"]["有附件权重"], 0)
        self.assertEqual(med_by_name["gpt-6-codex-luna-max"]["无附件权重"], 0)
        self.assertEqual(med_by_name["gpt-6-codex-luna-max"]["有附件权重"], 0)
        self.assertEqual(low_by_name["gpt-6-codex-luna"]["无附件权重"], 0)
        self.assertEqual(low_by_name["gpt-6-codex-luna"]["有附件权重"], 0)

    def test_attachment_aware_weights_and_zero_weight_exclusion(self):
        no_att = model_api._select_models(None, None, "low", has_attachment=False)
        with_att = model_api._select_models(None, None, "low", has_attachment=True)
        self.assertIn("gpt-5.6-max", no_att)
        self.assertNotIn("gpt-5.6-max", with_att)
        self.assertNotIn("gpt-6-codex-luna", no_att)
        self.assertNotIn("gpt-6-codex-luna", with_att)

        tmp = Path(self._tmp.name)
        tiny_path = tmp / "tiny_att.png"
        Image.new("RGB", (8, 8), (10, 20, 30)).save(tiny_path, format="PNG")
        split_models = [
            {"model_name": "text-only-model", "无附件权重": 100, "有附件权重": 0},
            {"model_name": "vision-only-model", "无附件权重": 0, "有附件权重": 100},
        ]
        FakeClient, _, calls = _make_fake_openai_factory(lambda kw: (kw["model"], "ok"))
        with patch.object(model_api, "LOW_MODEL_LIST", split_models), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeClient):
            res_text = model_api.generate_content("no attach", preset_model_group="low")
            self.assertEqual(res_text["metrics"]["model_used"], "text-only-model")
            res_att = model_api.generate_content("with attach", file_paths=[str(tiny_path)], preset_model_group="low")
            self.assertEqual(res_att["metrics"]["model_used"], "vision-only-model")
            self.assertEqual([c["model"] for c in calls], ["text-only-model", "vision-only-model"])

        incomplete_group = [{"model_name": "bad-entry", "无附件权重": 100}]
        with patch.object(model_api, "LOW_MODEL_LIST", incomplete_group):
            with self.assertRaises(ValueError):
                model_api._select_models(None, None, "low", has_attachment=False)

    def test_http_200_empty_choices_and_empty_content_fast_switch_and_cool(self):
        test_models = [
            {"model_name": "empty-model", "权重": 100},
            {"model_name": "healthy-model", "权重": 1},
        ]

        for empty_payload in (None, "   "):
            model_api.reset_ai_cooldowns()

            def _handler(kw, payload=empty_payload):
                if kw["model"] == "empty-model":
                    return (kw["model"], payload)
                return (kw["model"], '{"ok": true}')

            FakeClient, _, calls = _make_fake_openai_factory(_handler)
            with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
                 patch.object(model_api, "API_KEY", "sk-test-key"), \
                 patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
                 patch.object(model_api, "OpenAI", FakeClient), \
                 patch.object(model_api.time, "sleep", return_value=None), \
                 patch.object(model_api.random, "choices", side_effect=lambda pop, **_: [pop[0]]):
                res1 = model_api.generate_content("hello 1", preset_model_group="low", max_retries_per_model=3)
                self.assertEqual(res1["status"], "✅ 成功")
                self.assertEqual(res1["metrics"]["model_used"], "healthy-model")
                self.assertEqual([c["model"] for c in calls], ["empty-model", "healthy-model"])

                calls.clear()
                ordered = model_api._select_models(None, None, "low")
                self.assertEqual(ordered, ["healthy-model", "empty-model"])

                res2 = model_api.generate_content("hello 2", preset_model_group="low", max_retries_per_model=3)
                self.assertEqual(res2["status"], "✅ 成功")
                self.assertEqual([c["model"] for c in calls], ["healthy-model"])

    def test_http_502_throttled_fast_switch_all_cooling_and_success_reset(self):
        test_models = [
            {"model_name": "throttled-model", "权重": 100},
            {"model_name": "backup-model", "权重": 1},
            {"model_name": "zero-weight-backup", "权重": 0},
        ]
        FakeClient, FakeHttpError, calls = _make_fake_openai_factory(
            lambda kw: (
                FakeHttpError("HTTP 502: 上游429上传上限 throttled", status_code=502)
                if kw["model"] == "throttled-model"
                else (kw["model"], "ok")
            )
        )

        with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeClient), \
             patch.object(model_api.time, "sleep", return_value=None), \
             patch.object(model_api.random, "choices", side_effect=lambda pop, **_: [pop[0]]):
            res1 = model_api.generate_content("check 502", preset_model_group="low", max_retries_per_model=3)
            self.assertEqual(res1["status"], "✅ 成功")
            self.assertEqual(calls[0]["model"], "throttled-model")
            self.assertEqual(len([c for c in calls if c["model"] == "throttled-model"]), 1)

            # 0-weight model must be excluded from both fallback and cooling tail
            selected = model_api._select_models(None, None, "low")
            self.assertEqual(set(selected), {"throttled-model", "backup-model"})
            self.assertEqual(selected[-1], "throttled-model")

            # Even when every active model cools down, earliest-expiring remains selectable as fallback
            model_api._record_model_outcome("backup-model", success=False, status_code=429, error_text="reset_seconds: 90")
            all_cooling = model_api._select_models(None, None, "low")
            self.assertEqual(len(all_cooling), 2)
            self.assertEqual(all_cooling[0], "backup-model")

        # Success clears cooldown immediately
        FakeSuccessClient, _, _ = _make_fake_openai_factory(lambda kw: (kw["model"], "recovered"))
        with patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeSuccessClient):
            res_rec = model_api.generate_content("recover", model="throttled-model", max_retries_per_model=1)
            self.assertEqual(res_rec["status"], "✅ 成功")
            with model_api._MODEL_COOLDOWN_LOCK:
                self.assertNotIn("throttled-model", model_api._MODEL_COOLDOWN_UNTIL)

    def test_encode_image_for_llm_preserves_dimensions_and_edge_cases(self):
        tmp = Path(self._tmp.name)

        # 1. Tall screenshot PNG -> JPEG Q85 with identical dimensions, smaller size, disk untouched
        tall_path = tmp / "tall_chart.png"
        raw_tall_size = _save_noisy_png(tall_path, (800, 2400), mode="RGB")
        self.assertGreater(raw_tall_size, model_api._IMAGE_COMPRESS_MIN_BYTES)
        orig_bytes = tall_path.read_bytes()

        enc_bytes, enc_mime = model_api._encode_image_for_llm(tall_path, "image/png")
        self.assertEqual(enc_mime, "image/jpeg")
        self.assertLess(len(enc_bytes), raw_tall_size)
        with Image.open(io.BytesIO(enc_bytes)) as decoded:
            self.assertEqual(decoded.size, (800, 2400))
            self.assertEqual(decoded.format, "JPEG")
        self.assertEqual(tall_path.read_bytes(), orig_bytes)

        blocks = model_api._build_content("inspect chart", [str(tall_path)])
        img_block = next(b for b in blocks if b.get("type") == "image_url")
        data_url = img_block["image_url"]["url"]
        self.assertTrue(data_url.startswith("data:image/jpeg;base64,"))
        self.assertEqual(base64.b64decode(data_url.split(",", 1)[1]), enc_bytes)

        # 2. RGBA PNG with transparency -> clean RGB JPEG without exception or black-on-transparent
        rgba_path = tmp / "transparent_chart.png"
        _save_noisy_png(rgba_path, (800, 1200), mode="RGBA")
        rgba_bytes, rgba_mime = model_api._encode_image_for_llm(rgba_path, "image/png")
        self.assertEqual(rgba_mime, "image/jpeg")
        with Image.open(io.BytesIO(rgba_bytes)) as decoded_rgba:
            self.assertEqual(decoded_rgba.size, (800, 1200))
            self.assertEqual(decoded_rgba.mode, "RGB")
            px = decoded_rgba.getpixel((10, 10))
            self.assertTrue(all(ch >= 245 for ch in px))

        # 3. Animated GIF (> 8192 bytes) -> preserved untouched as image/gif
        gif_path = tmp / "anim.gif"
        rng = random.Random(7)
        frames = []
        for f_idx in range(2):
            frame = Image.new("RGB", (256, 256), (255, 255, 255))
            d = ImageDraw.Draw(frame)
            for y in range(0, 256, 4):
                d.line([(0, y), (255, (y + f_idx * 20) % 256)], fill=(rng.randint(0, 255), rng.randint(0, 255), rng.randint(0, 255)))
            frames.append(frame)
        frames[0].save(gif_path, format="GIF", save_all=True, append_images=frames[1:], duration=100, loop=0)
        gif_raw = gif_path.read_bytes()
        self.assertGreater(len(gif_raw), model_api._IMAGE_COMPRESS_MIN_BYTES)
        gif_out, gif_mime = model_api._encode_image_for_llm(gif_path, "image/gif")
        self.assertEqual(gif_mime, "image/gif")
        self.assertEqual(gif_out, gif_raw)

        # 4. Tiny PNG (<= 8192 bytes) -> preserved untouched
        tiny_path = tmp / "tiny.png"
        Image.new("RGB", (16, 16), (10, 20, 30)).save(tiny_path, format="PNG")
        tiny_raw = tiny_path.read_bytes()
        self.assertLessEqual(len(tiny_raw), model_api._IMAGE_COMPRESS_MIN_BYTES)
        tiny_out, tiny_mime = model_api._encode_image_for_llm(tiny_path, "image/png")
        self.assertEqual(tiny_mime, "image/png")
        self.assertEqual(tiny_out, tiny_raw)

    def test_antigravity_dispatch_and_queue_busy_fast_switch(self):
        tmp = Path(self._tmp.name)
        tiny_path = tmp / "tiny.png"
        Image.new("RGB", (16, 16), (10, 20, 30)).save(tiny_path, format="PNG")

        ag_calls = []

        class FakeAgClient:
            def ask_with_usage(self, **kwargs):
                ag_calls.append(dict(kwargs))
                return "ok-from-ag", {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                    "account_email": "mock-sub@example.com",
                    "sandbox_port": 12345,
                }

        with patch.object(model_api, "get_antigravity_client", return_value=FakeAgClient()), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path):
            res_ag = model_api.generate_content(
                "describe image",
                model="antigravity-3.8-flash-high",
                file_paths=[str(tiny_path)],
                max_retries_per_model=1,
            )
            self.assertEqual(res_ag["status"], "✅ 成功")
            self.assertEqual(res_ag["content"], "ok-from-ag")
            self.assertEqual(res_ag["metrics"]["account_used"], "mock-sub@example.com")
            self.assertEqual(len(ag_calls), 1)
            self.assertEqual(len(ag_calls[0]["media"]), 1)
            self.assertEqual(ag_calls[0]["media"][0]["mimeType"], "image/png")

        busy_calls = []

        class BusyAgClient:
            def ask_with_usage(self, **kwargs):
                busy_calls.append(kwargs["model"])
                raise model_api.AntigravityQueueBusyError("busy")

        FakeClient, _, openai_calls = _make_fake_openai_factory(lambda kw: (kw["model"], "fallback-ok"))
        with patch.object(model_api, "get_antigravity_client", return_value=BusyAgClient()), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeClient), \
             patch.object(model_api.time, "sleep", return_value=None):
            res_fb = model_api.generate_content(
                "hello fallback",
                model="antigravity-3.8-flash-high",
                fallback_model_list=["antigravity-argon-high", "healthy-model"],
                max_retries_per_model=3,
            )
            self.assertEqual(res_fb["status"], "✅ 成功")
            self.assertEqual(res_fb["content"], "fallback-ok")
            self.assertEqual(busy_calls, ["antigravity-3.8-flash-high"])
            self.assertEqual([c["model"] for c in openai_calls], ["healthy-model"])
            with model_api._MODEL_COOLDOWN_LOCK:
                self.assertNotIn("antigravity-3.8-flash-high", model_api._MODEL_COOLDOWN_UNTIL)

    def test_antigravity_fatal_error_classification_and_cross_process_quarantine(self):
        import json
        from app.ai_api import antigravity_client as ag

        for msg in (
            'HTTP 500: {"reason": "TOS_VIOLATION"}',
            "This service has been disabled in this account",
            "VALIDATION_REQUIRED",
            "Please verify your account",
            "error 3501 license missing",
            "Missing license #3501",
            "invalid_grant: Token has been expired or revoked",
            "PERMISSION_DENIED (code 403): blocked",
        ):
            self.assertTrue(ag._is_fatal_account_error(RuntimeError(msg)), msg)

        for transient in (
            "调用本地 Antigravity LanguageServer (WaitForConversationFullyIdle) 响应超时 (120.0s)",
            'HTTP 500: {"code":"internal","message":"internal: AgentState for abc"}',
            "429 RESOURCE_EXHAUSTED",
        ):
            self.assertFalse(ag._is_fatal_account_error(RuntimeError(transient)), transient)

        tmp = Path(self._tmp.name)
        lock_dir = tmp / "locks"
        sb_root = tmp / "sandboxes"
        sb_dir = sb_root / "mock_sub_at_example.com"
        tok_file = sb_dir / ".gemini" / "jetski-standalone-oauth-token"
        tok_file.parent.mkdir(parents=True, exist_ok=True)
        tok_file.write_text(json.dumps({"token": {"refresh_token": "tok_v1_0123456789abcd"}}), encoding="utf-8")

        rpc_calls = []

        def _fake_post_rpc(worker_self, method, payload, retry_discovery=True, timeout=None):
            rpc_calls.append(method)
            if method == "StartCascade":
                return {"cascadeId": "cid-1"}
            if method == "WaitForConversationFullyIdle":
                raise RuntimeError("PERMISSION_DENIED (code 403): This service has been disabled for violation of Terms of Service.")
            return {}

        with patch.object(ag, "GLOBAL_LOCK_DIR", lock_dir), \
             patch.object(ag, "SANDBOX_ROOT_DIR", sb_root), \
             patch.object(ag, "sync_all_known_accounts_to_sandboxes", return_value={"mock_sub@example.com": sb_dir}), \
             patch.object(ag.AntigravityClient, "_post_rpc_inner", new=_fake_post_rpc), \
             patch.object(ag.AntigravityClient, "_wait_for_stagger_slot", return_value=None):
            pool1 = ag.AntigravityPoolClient(account_pool=["mock_sub@example.com"])
            with self.assertRaises(RuntimeError):
                pool1.ask_with_usage("hello", model="antigravity-3.8-flash-high")
            self.assertEqual(rpc_calls.count("StartCascade"), 1)

            q_file = lock_dir / "ag_quarantine_mock_sub_at_example.com.json"
            self.assertTrue(q_file.exists())

            # Fresh pool instance (simulating separate process) must reject in 0ms with 0 RPC calls
            rpc_calls.clear()
            pool2 = ag.AntigravityPoolClient(account_pool=["mock_sub@example.com"])
            with self.assertRaises(ag.AntigravityQueueBusyError):
                pool2.ask_with_usage("hello again", model="antigravity-3.8-flash-high")
            self.assertEqual(rpc_calls, [])

            # Direct AntigravityClient pre-acquired slot check must not leak semaphore
            direct = pool2._get_worker("mock_sub@example.com")
            pre_fd = direct.try_claim_idle_slot()
            self.assertIsNotNone(pre_fd)
            with self.assertRaises(ag.AntigravityQueueBusyError):
                direct.ask_with_usage("direct", _pre_acquired_fd=pre_fd)
            # All 4 slots must remain acquirable (none leaked)
            fds = [direct.try_claim_idle_slot() for _ in range(direct._max_concurrency)]
            self.assertTrue(all(fd is not None for fd in fds))
            for fd in fds:
                direct._unlock_fd(fd)
                import os
                os.close(fd)
                direct._concurrency_sem.release()

            # get_pool_status must report quarantined without calling GetUserStatus
            rows = pool2.get_pool_status()
            self.assertEqual(len(rows), 1)
            self.assertIn("已熔断隔离", rows[0]["status"])

            # Replacing refresh_token must auto-clear quarantine
            tok_file.write_text(json.dumps({"token": {"refresh_token": "tok_v2_newtoken9999"}}), encoding="utf-8")
            self.assertIsNone(direct.is_quarantined())
            self.assertFalse(q_file.exists())

    def test_antigravity_stagger_before_send_and_disable_telemetry_flag(self):
        from app.ai_api import antigravity_client as ag

        tmp = Path(self._tmp.name)
        lock_dir = tmp / "locks2"
        sb_root = tmp / "sandboxes2"
        sb_dir = sb_root / "stagger_at_example.com"
        sb_dir.mkdir(parents=True, exist_ok=True)

        call_order = []

        def _fake_stagger(client_self):
            call_order.append("stagger")

        def _fake_post_rpc(client_self, method, payload, retry_discovery=True, timeout=None):
            call_order.append(method)
            if method == "StartCascade":
                return {"cascadeId": "cid-stagger"}
            if method == "WaitForConversationFullyIdle":
                return {"timedOut": False}
            if method == "GetCascadeTrajectory":
                return {
                    "trajectory": {
                        "steps": [
                            {
                                "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                                "plannerResponse": {"response": "ok"},
                                "metadata": {"modelUsage": {"inputTokens": 2, "outputTokens": 1}},
                            }
                        ]
                    }
                }
            return {}

        with patch.object(ag, "GLOBAL_LOCK_DIR", lock_dir), \
             patch.object(ag, "SANDBOX_ROOT_DIR", sb_root), \
             patch.object(ag.AntigravityClient, "_wait_for_stagger_slot", new=_fake_stagger), \
             patch.object(ag.AntigravityClient, "_post_rpc_inner", new=_fake_post_rpc):
            client = ag.AntigravityClient(sub_account_email="stagger@example.com")
            reply, _ = client.ask_with_usage("test order", model="antigravity-3.8-flash-high")
            self.assertEqual(reply, "ok")
            self.assertGreater(call_order.index("stagger"), call_order.index("StartCascade"))
            self.assertLess(call_order.index("stagger"), call_order.index("SendUserCascadeMessage"))
            self.assertEqual(call_order.index("stagger") + 1, call_order.index("SendUserCascadeMessage"))

        # Verify --disable_telemetry passed when starting language_server.exe
        fake_ls = tmp / "language_server.exe"
        fake_ls.write_bytes(b"")
        spawned_args = []

        class FakeProc:
            pid = 4242

            def poll(self):
                return None

        def _fake_popen(args, **kwargs):
            spawned_args.append(list(args))
            (sb_dir / "language_server_sandbox.log").write_text(
                "Language server listening on random port at 55555 for HTTP\nAuth succeeded\n",
                encoding="utf-8",
            )
            return FakeProc()

        with patch.object(ag, "DEFAULT_LS_BIN", fake_ls), \
             patch.object(ag.AntigravityClient, "_detect_ide_version", return_value="2.34.0"), \
             patch.object(ag.subprocess, "Popen", side_effect=_fake_popen), \
             patch.object(ag.AntigravityClient, "_verify_and_bind_connection", return_value=(55555, "tok")):
            client = ag.AntigravityClient(sub_account_email="stagger@example.com")
            port, _ = client._start_sandbox_or_headless_server(sandbox_dir=sb_dir)
            self.assertEqual(port, 55555)
            self.assertEqual(len(spawned_args), 1)
            self.assertIn("--disable_telemetry", spawned_args[0])

    def test_sanitize_leading_thought_tags_and_fallback_on_unclosed(self):
        self.assertEqual(
            model_api._sanitize_model_reply("<thought>思考过程\n</thought>\n{\"ok\": 1}"),
            "{\"ok\": 1}",
        )
        self.assertEqual(model_api._sanitize_model_reply("{\"ok\": 2}"), "{\"ok\": 2}")

        FakeClient, _, calls = _make_fake_openai_factory(
            lambda kw: (
                (kw["model"], "<thought>think</thought>\n{\"ok\": 1}")
                if kw["model"] == "gemma-aistudio-api-key-4-26b-a4b-it"
                else (kw["model"], "<thought>unclosed")
            )
        )
        with patch.object(model_api, "OpenAI", FakeClient):
            res_ok = model_api.generate_content(
                "json",
                model="gemma-aistudio-api-key-4-26b-a4b-it",
                fallback_model_list=["gemini-aistudio-api-key-3.5-flash-lite"],
            )
        self.assertEqual(res_ok["status"], "✅ 成功")
        self.assertEqual(res_ok["content"], "{\"ok\": 1}")

        FakeClientUnclosed, _, calls_unclosed = _make_fake_openai_factory(
            lambda kw: (
                (kw["model"], "<thought>still thinking...")
                if kw["model"] == "first-thought-only"
                else (kw["model"], "{\"ok\": 3}")
            )
        )
        with patch.object(model_api, "OpenAI", FakeClientUnclosed):
            res_fb = model_api.generate_content(
                "json",
                model="first-thought-only",
                fallback_model_list=["second-clean"],
                max_retries_per_model=1,
            )
        self.assertEqual(res_fb["status"], "✅ 成功")
        self.assertEqual(res_fb["content"], "{\"ok\": 3}")
        self.assertEqual([c["model"] for c in calls_unclosed], ["first-thought-only", "second-clean"])

    def test_cross_key_429_skips_same_channel_aistudio_api_key_models(self):
        test_models = [
            {"model_name": "gemini-aistudio-api-key-3.1-flash-lite", "无附件权重": 50, "有附件权重": 50},
            {"model_name": "gemini-aistudio-api-key-3.5-flash-lite", "无附件权重": 30, "有附件权重": 30},
            {"model_name": "gemini-web-3.5-flash-lite-thinking", "无附件权重": 20, "有附件权重": 20},
        ]

        FakeGeneric429Client, FakeHttpError, calls_generic = _make_fake_openai_factory(
            lambda kw: (
                FakeHttpError("Resource has been exhausted (e.g. check quota).", status_code=429)
                if kw["model"] == "gemini-aistudio-api-key-3.1-flash-lite"
                else (kw["model"], '{"ok": true}')
            )
        )
        with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeGeneric429Client), \
             patch.object(model_api.time, "sleep", return_value=None), \
             patch.object(
                 model_api,
                 "_select_models",
                 return_value=[m["model_name"] for m in test_models],
             ):
            res_generic = model_api.generate_content("check cross-key 429", preset_model_group="low")
        self.assertEqual(res_generic["status"], "✅ 成功")
        self.assertEqual(
            [c["model"] for c in calls_generic],
            ["gemini-aistudio-api-key-3.1-flash-lite", "gemini-web-3.5-flash-lite-thinking"],
        )

        model_api.reset_ai_cooldowns()
        FakeQuota429Client, FakeQuotaErr, calls_quota = _make_fake_openai_factory(
            lambda kw: (
                FakeQuotaErr("You exceeded your current quota, please check your plan.", status_code=429)
                if kw["model"] == "gemini-aistudio-api-key-3.1-flash-lite"
                else (kw["model"], '{"ok": true}')
            )
        )
        with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeQuota429Client), \
             patch.object(model_api.time, "sleep", return_value=None), \
             patch.object(
                 model_api,
                 "_select_models",
                 return_value=[m["model_name"] for m in test_models],
             ):
            res_quota = model_api.generate_content("check per-key quota 429", preset_model_group="low")
        self.assertEqual(res_quota["status"], "✅ 成功")
        self.assertEqual(
            [c["model"] for c in calls_quota],
            ["gemini-aistudio-api-key-3.1-flash-lite", "gemini-aistudio-api-key-3.5-flash-lite"],
        )

    def test_cross_key_429_circuit_breaker_opens_after_two_consecutive_and_resets(self):
        test_models = [
            {"model_name": "gemini-aistudio-api-key-3.1-flash-lite", "无附件权重": 50, "有附件权重": 50},
            {"model_name": "gemini-aistudio-api-key-3.5-flash-lite", "无附件权重": 30, "有附件权重": 30},
            {"model_name": "gemini-web-3.5-flash-lite-thinking", "无附件权重": 20, "有附件权重": 20},
        ]

        state = {"fail_api_key": True}

        def _handler(kw):
            if state["fail_api_key"] and kw["model"].startswith("gemini-aistudio-api-key-"):
                return FakeHttpError("Resource has been exhausted (e.g. check quota).", status_code=429)
            return (kw["model"], '{"ok": true}')

        FakeClient, FakeHttpError, calls = _make_fake_openai_factory(_handler)
        with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
             patch.object(model_api, "API_KEY", "sk-test-key"), \
             patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
             patch.object(model_api, "OpenAI", FakeClient), \
             patch.object(model_api.time, "sleep", return_value=None), \
             patch.object(
                 model_api,
                 "_select_models",
                 side_effect=lambda m, fb, g, **kw: [m] if m else [x["model_name"] for x in test_models],
             ):
            r1 = model_api.generate_content("req 1", preset_model_group="low")
            self.assertEqual(r1["status"], "✅ 成功")
            self.assertFalse(model_api._is_aistudio_api_key_channel_cooling())

            r2 = model_api.generate_content("req 2", preset_model_group="low")
            self.assertEqual(r2["status"], "✅ 成功")
            self.assertTrue(model_api._is_aistudio_api_key_channel_cooling())

            calls.clear()
            r3 = model_api.generate_content("req 3", preset_model_group="low")
            self.assertEqual(r3["status"], "✅ 成功")
            self.assertEqual([c["model"] for c in calls], ["gemini-web-3.5-flash-lite-thinking"])

            state["fail_api_key"] = False
            calls.clear()
            probe = model_api.generate_content("probe", model="gemini-aistudio-api-key-3.1-flash-lite")
            self.assertEqual(probe["status"], "✅ 成功")
            self.assertEqual([c["model"] for c in calls], ["gemini-aistudio-api-key-3.1-flash-lite"])
            self.assertFalse(model_api._is_aistudio_api_key_channel_cooling())

    def test_aistudio_api_key_bulkhead_overflow_routes_to_non_api_key(self):
        test_models = [
            {"model_name": "gemini-aistudio-api-key-3.1-flash-lite", "无附件权重": 50, "有附件权重": 50},
            {"model_name": "gemini-aistudio-api-key-3.5-flash-lite", "无附件权重": 30, "有附件权重": 30},
            {"model_name": "gemini-web-3.5-flash-lite-thinking", "无附件权重": 20, "有附件权重": 20},
        ]
        FakeClient, _, calls = _make_fake_openai_factory(lambda kw: (kw["model"], '{"ok": true}'))

        held = 0
        try:
            while model_api._AISTUDIO_API_KEY_SEMAPHORE.acquire(blocking=False):
                held += 1
            self.assertEqual(held, model_api._AISTUDIO_API_KEY_MAX_INFLIGHT)

            with patch.object(model_api, "LOW_MODEL_LIST", test_models), \
                 patch.object(model_api, "API_KEY", "sk-test-key"), \
                 patch.object(model_api, "MODEL_USAGE_JSON_PATH", self._usage_path), \
                 patch.object(model_api, "OpenAI", FakeClient), \
                 patch.object(model_api.time, "sleep", return_value=None), \
                 patch.object(
                     model_api,
                     "_select_models",
                     return_value=[x["model_name"] for x in test_models],
                 ):
                res = model_api.generate_content("overflow check", preset_model_group="low")
            self.assertEqual(res["status"], "✅ 成功")
            self.assertEqual([c["model"] for c in calls], ["gemini-web-3.5-flash-lite-thinking"])
            self.assertEqual(res["metrics"]["attempts"], 1)
        finally:
            for _ in range(held):
                model_api._AISTUDIO_API_KEY_SEMAPHORE.release()


if __name__ == "__main__":
    unittest.main()
