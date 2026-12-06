# -*- coding: utf-8 -*-
"""小红书每 6 小时定时原创图文生成与防查重发布守护单元测试。"""
import hashlib
from pathlib import Path
import tempfile
import unittest

from PIL import Image

from promotion.note_publisher import (
    BG_PATTERNS,
    HEADLESS,
    TAIL_STYLES,
    VISUAL_THEMES,
    NotePublisherState,
    _evaluate_main_world,
    _locate_xhs_publish_button,
    render_deals_carousel_images,
    render_group_note_image,
    run_one_round,
    validate_generated_note,
)


def _sample_group_payload(title: str = "凑三人团老差一人，真不想再发群求人了") -> dict:
    return {
        "title": title,
        "body": (
            "每次买抽纸和洗衣液凑三人团，前面两个人几分钟就齐了，偏偏死活卡在最后一人。"
            "发家族群长辈点半天还怕人家误会，发同事群又不好意思老麻烦别人。"
            "我自己平时都是卡单时直接用存下来的小办法互拼，几分钟凑齐也不欠人情。\n\n"
            "只挑家里肯定用得完的刚需日用品，算清每百抽和每斤单价再跟团，存一张自己用的记录免得忘了。"
        ),
        "tags": ["三人团", "多人团", "日用囤货", "省钱小习惯"],
        "card_pill": "日用凑单备忘 · 2026.12",
        "card_title_l1": "凑三人团老差最后一人？",
        "card_title_l2": "真不用再发家族群求人了",
        "card_sub": "自己买抽纸洗衣液卡单时常用的方式",
        "card_foot1": "平时囤抽纸洗衣液凑多人团自用留存",
        "card_foot2": "记一下省得下次翻半天 · 居家记录",
    }


def _sample_deals_payload(title: str = "买抽纸洗衣液老买贵？算完这笔账气笑了") -> dict:
    return {
        "title": title,
        "body": (
            "以前买抽纸洗衣液总直接点再来一单，前几天把半年账单拉出来算了笔账才发现多花好几百。"
            "同一款抽纸不同时间差价近三成，送小样套组折算单斤反比补充装更贵。"
            "现在每次下单前先算单位价，余量剩三分之一就提前核一眼日常价位，自用核价备忘放在尾页。"
        ),
        "tags": ["日用品囤货", "省钱攻略", "居家好物", "消费避坑"],
        "s1_pill": "居家省钱实测 · 2026.12",
        "s1_h1": "买抽纸洗衣液多花冤枉钱",
        "s1_h2": "原来全栽在这 3 个小坑里",
        "s1_sub": "算完半年账才发现平时随手点再来一单亏了多少",
        "s1_cards": [
            {"title": "暗坑 01 · 抽纸看包数不看抽数", "body": "100抽大码缩水成75抽小码，看似少3块钱实际折算每抽贵了将近三成。"},
            {"title": "暗坑 02 · 送小样套组反而更贵", "body": "大桶配两袋小样看起来热闹，总价除以总斤数经常比单买大瓶补充装还贵。"},
            {"title": "暗坑 03 · 见底才买被迫原价急救", "body": "家里还剩三分之一就提前一周看日常价，平时留一个顺手核价的地方（见第3页）。"},
        ],
        "s2_pill": "消耗品核价清单",
        "s2_h1": "4 类高频日用品",
        "s2_h2": "买前花五秒照着核一眼",
        "s2_items": [
            {"title": "1. 纸品类（抽纸/卷纸）", "body": "认准原生木浆与单张尺寸，总价除以总抽数算每百抽单价，遇好价囤1到2个月。"},
            {"title": "2. 家清类（洗衣液/垃圾袋）", "body": "洗衣液算每斤均价与活性物标注，垃圾袋看单只克重与加厚说明。"},
            {"title": "3. 零食水饮（无糖茶/坚果）", "body": "先看净含量和生产日期，很多多件多折折算每百克并不比单瓶便宜。"},
            {"title": "4. 懒人省心核价习惯", "body": "懒得切几个地方来回翻着比价，第3页整理了我平时核日常价的自用备忘。"},
        ],
        "s3_title": "日用囤货查价自用记录",
        "s3_benefit": "抽纸 / 洗衣液 / 零食日常好价都能顺手看",
        "s3_note": "买前核一眼日常价 · 存着省得临时找不到",
    }


def _file_md5(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


class TestXhsNotePublisher(unittest.TestCase):
    def test_validate_generated_note_rules(self) -> None:
        ok, err = validate_generated_note(_sample_group_payload(), "group_oa", [])
        self.assertTrue(ok, err)

        ok2, err2 = validate_generated_note(_sample_deals_payload(), "deals_carousel", [])
        self.assertTrue(ok2, err2)

        # 拦截全局禁用词（绿泡泡/公众号/搜/低价）
        bad_global = _sample_deals_payload()
        bad_global["body"] += " 去绿泡泡看一眼"
        ok_bad, _ = validate_generated_note(bad_global, "deals_carousel", [])
        self.assertFalse(ok_bad)

        # 拦截 group_oa 跨模态引导词（聊天软件/看文章/好价商品）
        bad_cross = _sample_group_payload()
        bad_cross["body"] += " 去聊天软件看文章里找"
        ok_cross, _ = validate_generated_note(bad_cross, "group_oa", [])
        self.assertFalse(ok_cross)

        # 拦截标题超 20 字
        long_title = _sample_group_payload(title="这是一个绝对超过二十个字的小红书测试标题样本")
        ok_len, _ = validate_generated_note(long_title, "group_oa", [])
        self.assertFalse(ok_len)

        # 拦截非 BMP Emoji
        bad_emoji = _sample_group_payload()
        bad_emoji["card_pill"] = "省钱备忘🔥"
        ok_emj, _ = validate_generated_note(bad_emoji, "group_oa", [])
        self.assertFalse(ok_emj)

        # 拦截高相似度重复标题
        ok_dup, _ = validate_generated_note(
            _sample_group_payload("凑三人团老差一人，真不想再发群求人了"),
            "group_oa",
            ["凑三人团老差一人，真不想再发群求人了"],
        )
        self.assertFalse(ok_dup)

    def test_render_anti_dup_images_distinct_and_sized(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            g1 = render_group_note_image(
                _sample_group_payload(),
                root / "g1",
                theme=VISUAL_THEMES[0],
                pattern=BG_PATTERNS[0],
                seed=101,
            )
            g2 = render_group_note_image(
                _sample_group_payload(),
                root / "g2",
                theme=VISUAL_THEMES[1],
                pattern=BG_PATTERNS[1],
                seed=202,
            )
            self.assertEqual(len(g1), 1)
            with Image.open(g1[0]) as im_g1:
                self.assertEqual(im_g1.size, (1080, 1440))
            self.assertNotEqual(_file_md5(g1[0]), _file_md5(g2[0]))

            d1 = render_deals_carousel_images(
                _sample_deals_payload(),
                root / "d1",
                theme=VISUAL_THEMES[2],
                pattern=BG_PATTERNS[2],
                tail_style=TAIL_STYLES[0],
                safe_mode="direct",
                seed=303,
                date_label="2026·12",
            )
            d2 = render_deals_carousel_images(
                _sample_deals_payload(),
                root / "d2",
                theme=VISUAL_THEMES[3],
                pattern=BG_PATTERNS[3],
                tail_style=TAIL_STYLES[1],
                safe_mode="strict",
                seed=404,
                date_label="2026·12",
            )
            self.assertEqual(len(d1), 3)
            for p in d1 + d2:
                with Image.open(p) as im_d:
                    self.assertEqual(im_d.size, (1080, 1440))
            self.assertNotEqual(_file_md5(d1[2]), _file_md5(d2[2]))

    def test_run_one_round_success_and_risk_cooldown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_path = root / "state.json"
            media_root = root / "media"
            state = NotePublisherState(state_path)

            published_calls = []
            sleep_calls = []

            def fake_llm(prompt: str, _meta: dict) -> dict:
                if "- **内容路线**：`group_oa`" in prompt:
                    return _sample_group_payload()
                return _sample_deals_payload()

            def fake_pub(_dir: str, title: str, _body: str, imgs: list, **_kw) -> dict:
                published_calls.append((title, len(imgs)))
                return {"ok": True, "note_id": f"nid_{len(published_calls)}", "risk_blocked": False}

            res = run_one_round(
                account_id="xhs_post_2",
                user_data_dir=str(root / "sess"),
                gap_sec=480,
                dry_run=False,
                enable_preflight=True,
                state=state,
                media_root=media_root,
                llm_fn=fake_llm,
                preflight_fn=lambda _d: {"ok": True, "reason": "ok"},
                publish_fn=fake_pub,
                sleep_fn=lambda s: sleep_calls.append(s),
                clock_fn=lambda: 1796565000.0,
            )
            self.assertTrue(res["ok"])
            self.assertEqual(len(published_calls), 2)
            self.assertEqual(published_calls[0][1], 1)
            self.assertEqual(published_calls[1][1], 3)
            self.assertEqual(sleep_calls, [480.0])
            self.assertEqual(len(state.recent_titles()), 2)

            # 模拟命中风控熔断 -> 自动写入 24h 冷却，且下一轮直接跳过
            state2 = NotePublisherState(root / "state2.json")
            res_risk = run_one_round(
                account_id="xhs_post_2",
                user_data_dir=str(root / "sess"),
                gap_sec=0,
                dry_run=False,
                enable_preflight=True,
                cooldown_sec=86400,
                state=state2,
                media_root=media_root,
                llm_fn=fake_llm,
                preflight_fn=lambda _d: {"ok": False, "risk_blocked": True, "reason": "连续2篇限流"},
                publish_fn=fake_pub,
                clock_fn=lambda: 1796565000.0,
            )
            self.assertFalse(res_risk["ok"])
            self.assertTrue(res_risk["risk_blocked"])
            res_skip = run_one_round(
                account_id="xhs_post_2",
                user_data_dir=str(root / "sess"),
                dry_run=False,
                state=state2,
                media_root=media_root,
                clock_fn=lambda: 1796565100.0,
            )
            self.assertTrue(res_skip["skipped"])
            self.assertEqual(res_skip["reason"], "cooldown")

    def test_default_headless_and_persistent_session_reuse(self) -> None:
        self.assertTrue(HEADLESS)

        class _FakeSession:
            def __init__(self) -> None:
                self.released = 0

            def release_idle_memory(self) -> bool:
                self.released += 1
                return True

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = NotePublisherState(root / "state.json")
            fake_sess = _FakeSession()
            seen_sessions = []

            def fake_llm(prompt: str, _meta: dict) -> dict:
                if "- **内容路线**：`group_oa`" in prompt:
                    return _sample_group_payload("换个标题凑三人团不再求人")
                return _sample_deals_payload("换个标题算清日用单价少花钱")

            def fake_pub(_dir: str, _title: str, _body: str, _imgs: list, **kw) -> dict:
                seen_sessions.append(kw.get("session"))
                return {"ok": True, "note_id": "nid_s", "risk_blocked": False}

            res = run_one_round(
                account_id="xhs_post_2",
                user_data_dir=str(root / "sess"),
                gap_sec=0,
                headless=False,
                dry_run=False,
                enable_preflight=False,
                state=state,
                media_root=root / "media",
                session=fake_sess,
                llm_fn=fake_llm,
                publish_fn=fake_pub,
                clock_fn=lambda: 1796566000.0,
            )
            self.assertTrue(res["ok"])
            self.assertEqual(seen_sessions, [fake_sess, fake_sess])
            self.assertEqual(fake_sess.released, 1)

    def test_evaluate_main_world_fallback_and_publish_button_locator(self) -> None:
        class _PatchrightLikePage:
            def __init__(self) -> None:
                self.calls = []

            def evaluate(self, expr: str, arg=None, *, isolated_context: bool = True):
                self.calls.append((expr, arg, isolated_context))
                return "ok_main"

        p1 = _PatchrightLikePage()
        self.assertEqual(_evaluate_main_world(p1, "() => 1"), "ok_main")
        self.assertEqual(p1.calls[0][2], False)

        class _PlaywrightLikePage:
            def evaluate(self, expr: str, arg=None):
                return "ok_std" if arg is None else f"ok_std:{arg}"

        p2 = _PlaywrightLikePage()
        self.assertEqual(_evaluate_main_world(p2, "() => 1"), "ok_std")
        self.assertEqual(_evaluate_main_world(p2, "(x) => x", 42), "ok_std:42")

        class _FakeNode:
            def __init__(self, box=None, cnt=1) -> None:
                self._box = box
                self._cnt = cnt
                self.first = self

            def count(self) -> int:
                return self._cnt

            def nth(self, idx: int):
                return self._items[idx]

            def bounding_box(self):
                return self._box

            def scroll_into_view_if_needed(self) -> None:
                return None

        class _FakeRoleList:
            def __init__(self, items) -> None:
                self._items = items

            def count(self) -> int:
                return len(self._items)

            def nth(self, idx: int):
                return self._items[idx]

        # 场景1：Patchright 隔离世界（默认 evaluate 看不到 _sr，但 get_by_role 能穿透，且过滤宿主框外误匹配按钮）
        class _IsolatedWorldPage:
            def wait_for_timeout(self, _ms: int) -> None:
                return None

            def locator(self, selector: str):
                if selector == "xhs-publish-btn":
                    return _FakeNode({"x": 338, "y": 810, "width": 680, "height": 90}, cnt=1)
                return _FakeNode(None, cnt=0)

            def get_by_role(self, _role: str, **_kw):
                stray_btn = _FakeNode({"x": 20, "y": 20, "width": 80, "height": 30}, cnt=1)
                real_btn = _FakeNode({"x": 690, "y": 835, "width": 120, "height": 40}, cnt=1)
                return _FakeRoleList([stray_btn, real_btn])

            def evaluate(self, _expr: str, _arg=None, *, isolated_context: bool = True):
                return None if isolated_context else {"x": 690, "y": 835, "width": 120, "height": 40}

        rect, loc, method = _locate_xhs_publish_button(_IsolatedWorldPage())
        self.assertEqual(method, "aria_role")
        self.assertIsNotNone(loc)
        self.assertEqual(rect, {"x": 690.0, "y": 835.0, "width": 120.0, "height": 40.0})

        # 场景2：ARIA 未匹配时回退主世界 _sr 查询
        class _ShadowFallbackPage:
            def wait_for_timeout(self, _ms: int) -> None:
                return None

            def locator(self, selector: str):
                if selector == "xhs-publish-btn":
                    return _FakeNode({"x": 338, "y": 810, "width": 680, "height": 90}, cnt=1)
                return _FakeNode(None, cnt=0)

            def get_by_role(self, _role: str, **_kw):
                return _FakeRoleList([])

            def evaluate(self, _expr: str, _arg=None, *, isolated_context: bool = True):
                if not isolated_context:
                    return {"x": 690, "y": 835, "width": 120, "height": 40}
                return None

        rect2, loc2, method2 = _locate_xhs_publish_button(_ShadowFallbackPage())
        self.assertEqual(method2, "shadow_sr_main_world")
        self.assertIsNone(loc2)
        self.assertEqual(rect2, {"x": 690.0, "y": 835.0, "width": 120.0, "height": 40.0})

    def test_run_one_round_skips_stagger_sleep_when_first_post_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = NotePublisherState(root / "state.json")
            sleep_calls = []
            calls = [0]

            def fake_llm(prompt: str, _meta: dict) -> dict:
                if "- **内容路线**：`group_oa`" in prompt:
                    return _sample_group_payload("第一篇发失败不要白等八分钟")
                return _sample_deals_payload("第二篇紧接着正常补位发出")

            def fake_pub(_dir: str, _title: str, _body: str, _imgs: list, **_kw) -> dict:
                calls[0] += 1
                if calls[0] == 1:
                    return {"ok": False, "error": "模拟第1篇发布异常", "risk_blocked": False}
                return {"ok": True, "note_id": "nid_2", "risk_blocked": False}

            res = run_one_round(
                account_id="xhs_post_2",
                user_data_dir=str(root / "sess"),
                gap_sec=480,
                dry_run=False,
                enable_preflight=False,
                state=state,
                media_root=root / "media",
                llm_fn=fake_llm,
                publish_fn=fake_pub,
                sleep_fn=lambda s: sleep_calls.append(s),
                clock_fn=lambda: 1796566500.0,
            )
            self.assertTrue(res["ok"])
            self.assertEqual(calls[0], 2)
            self.assertEqual(sleep_calls, [])


if __name__ == "__main__":
    unittest.main()
