"""极速增强功能的单元测试（AES-256-GCM 保险库、多账号、智能紧限价、追补、高频捕捉、防插针、盘后边界）。"""
import asyncio
import json
import os
import stat
import tempfile
import time
import unittest
from decimal import Decimal

from aiohttp.test_utils import TestClient, TestServer

from helpers import make_pair

from hedgebot.app import App
from hedgebot.brokers import FILLED, HL, LT, PARTIAL, UNFILLED
from hedgebot.config import ConfigError, ProfileBook, Secrets, redact
from hedgebot.engine import HALTED, RUNNING, Engine
from hedgebot.vault import ensure_master_key, is_encrypted_envelope, load_encrypted_json, master_key_path
from hedgebot.web import Auth, WebPanel

from test_engine import EngineCase, FakeBroker

KEY1 = "11" * 32
KEY2 = "22" * 32
LTKEY1 = "ab" * 40
LTKEY2 = "cd" * 40
OWNER1 = "0x" + "aa" * 20
OWNER2 = "0x" + "bb" * 20


class VaultAndProfilesTest(unittest.TestCase):
    def test_aes_gcm_vault_roundtrip_and_legacy_migration(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "secrets.json")
            # 1. 写入旧版明文，首次读取自动原地加密
            legacy = {"hl_account": OWNER1, "hl_account_index": 0, "hl_api_key": KEY1,
                      "lt_account_index": 1, "lt_api_key_index": 2, "lt_api_key": LTKEY1}
            with open(path, "w", encoding="utf-8") as f:
                json.dump(legacy, f)
            loaded = Secrets.load(path)
            self.assertEqual(loaded.hl_api_key, KEY1)
            raw_after = json.load(open(path, encoding="utf-8"))
            self.assertTrue(is_encrypted_envelope(raw_after))
            self.assertNotIn(KEY1, open(path, encoding="utf-8").read())
            self.assertEqual(stat.S_IMODE(os.stat(master_key_path(path)).st_mode), 0o600)
            self.assertEqual(len(ensure_master_key(master_key_path(path))), 32)
            # 2. 密文篡改后自动拒解（认证失败返回空 dict，不崩）
            raw_after["ct"] = "00" + raw_after["ct"][2:]
            with open(path, "w", encoding="utf-8") as f:
                json.dump(raw_after, f)
            self.assertEqual(load_encrypted_json(path), {})

    def test_multi_account_profiles_and_global_redaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            book = ProfileBook(os.path.join(tmp, "profiles.json"), os.path.join(tmp, "secrets.json"))
            book.update_active({"hl_account": OWNER1, "hl_account_index": 1, "hl_api_key": KEY1,
                                "lt_account_index": 1, "lt_api_key_index": 2, "lt_api_key": LTKEY1},
                               name="主号A")
            pid2 = book.create("刷分号B", {"hl_account": OWNER2, "hl_account_index": 0, "hl_api_key": KEY2,
                                           "lt_account_index": 2, "lt_api_key_index": 3, "lt_api_key": LTKEY2},
                               activate=True)
            self.assertEqual(book.active_name, "刷分号B")
            self.assertEqual(book.active_secrets.hl_api_key, KEY2)
            msg = f"k1={KEY1} k2={KEY2} lt={LTKEY1}"
            scrubbed = redact(msg, book)
            self.assertNotIn(KEY1, scrubbed)
            self.assertNotIn(KEY2, scrubbed)
            self.assertNotIn(LTKEY1, scrubbed)
            reloaded = ProfileBook(os.path.join(tmp, "profiles.json"), os.path.join(tmp, "secrets.json"))
            self.assertEqual(len(reloaded.profiles), 2)
            self.assertEqual(reloaded.active_id, pid2)
            with self.assertRaises(ConfigError):
                reloaded.delete(pid2)
            reloaded.switch("default")
            reloaded.delete(pid2)
            self.assertEqual(len(reloaded.profiles), 1)


class EngineV2UpgradesTest(EngineCase):
    async def test_fresh_eval_mode_captures_asynchronous_updates(self):
        engine = await self.started(eval_mode="fresh", lag_guard=False)
        base = time.monotonic_ns()
        self.push_lt(100.00, 100.02, age_ms=5, recv_ns=base)
        # 晚到 50ms（在 sync 5ms 模式下会被丢弃，在 fresh 模式下立刻评估并成交）
        self.push_hl(100.20, 100.22, recv_ns=base + 50_000_000)
        await self.settle()
        self.assertEqual(len(engine.lots), 1)

    async def test_smart_tight_uses_excess_profit_buffer(self):
        engine = await self.started(live=True, hl=FakeBroker(HL), lt=FakeBroker(LT),
                                    tight=True, smart_tight=True, hl_tol_bp=0.0, profit_bp=1.0)
        self.stable_lt(100.00, 100.02)
        await self.signal(100.20, 100.22)
        limit = float(self.hl.orders[0]["limit"])
        self.assertLess(limit, 100.20)
        self.assertGreater(limit, 100.20 * (1 - 0.002))

    async def test_lt_chase_retry_rescues_partial_and_still_halts_if_chase_fails(self):
        hl = FakeBroker(HL, [(FILLED, 100.20)])
        lt = FakeBroker(LT, [UNFILLED, (FILLED, 100.03)])
        engine = await self.started(live=True, hl=hl, lt=lt, lt_chase_retry=True)
        self.stable_lt(100.00, 100.02)
        await self.signal(100.20, 100.22)
        self.assertEqual((engine.state, len(engine.lots), len(lt.orders), engine.counters["chases"]),
                         (RUNNING, 1, 2, 1))
        self.assertGreater(float(lt.orders[1]["limit"]), float(lt.orders[0]["limit"]))

        hl2 = FakeBroker(HL, [(FILLED, 100.20)])
        lt2 = FakeBroker(LT, [UNFILLED, UNFILLED])
        engine2 = await self.started(live=True, hl=hl2, lt=lt2, lt_chase_retry=True)
        self.stable_lt(100.00, 100.02)
        await self.signal(100.20, 100.22)
        self.assertEqual((engine2.state, len(lt2.orders)), (HALTED, 2))

    async def test_fast_move_guard_blocks_spike_opening(self):
        engine = await self.started(fast_move_bp=10.0)
        self.stable_lt(100.00, 100.02)
        await self.signal(100.00, 100.02)
        await self.signal(100.25, 100.27)
        self.assertEqual((engine.lots, engine.counters["fast_move"]), ([], 1))
        self.assertIn("剧烈跳变", engine.block_note)

    async def test_offhours_trading_bound_blocks_unfillable_arcus_order(self):
        engine = await self.started(eval_mode="fresh", lag_guard=False)
        engine.pairs["NVDA"].hl.lower_bound = Decimal("100.25")      # 卖单会被夹到 100.38 > 买一 100.20
        self.stable_lt(100.00, 100.02)
        await self.signal(100.20, 100.22)
        self.assertEqual(engine.lots, [])
        self.assertGreater(engine.counters["blocked"], 0)

    async def test_skip_warmup_reset_baseline_and_diagnostics(self):
        engine = await self.started(baseline_samples=100)
        engine.syms["NVDA"].basis.values.clear()
        for _ in range(6):
            engine.syms["NVDA"].basis.add(0.0)
        self.assertIn("采集基准样本", engine.opening_blocked())
        self.assertIn("已跳过预热", engine.skip_warmup())
        self.assertEqual(engine.opening_blocked(), "")
        self.assertIn("已清空", engine.reset_baseline())
        self.assertEqual(engine.syms["NVDA"].basis.count, 0)
        diag = engine.diagnostics()
        self.assertIn("tips", diag)
        self.assertIn("total_volume_usd", diag)

    async def test_alo_maker_open_adverse_cancel_partial_and_ioc_flatten(self):
        # 1. 纸面 ALO 挂单：Arcus 100.20 / 100.22，Lighter 100.00 / 100.02 -> 卖挂 100.21（内插 1 tick）
        engine = await self.started(arcus_order_mode="alo", eval_mode="fresh", lag_guard=False,
                                    maker_pricing="penny", maker_timeout_ms=1000, profit_bp=0.0)
        engine.pairs["NVDA"].fee_hl = Decimal("0")
        self.push_lt(100.00, 100.02)
        self.push_hl(100.20, 100.22)
        await asyncio.sleep(0.03)
        self.assertIsNotNone(engine.resting)
        self.assertEqual((engine.resting["side"], engine.resting["px"]), ("卖", "100.21"))
        # Arcus 买盘打到 100.21 -> 挂单成交，立即吃 Lighter 买单对冲，往返手续费 0！
        self.push_hl(100.21, 100.23)
        await self.settle()
        self.assertIsNone(engine.resting)
        self.assertEqual(len(engine.lots), 1)
        self.assertAlmostEqual(engine.lots[0].hl_px, 100.21)
        self.assertAlmostEqual(engine.lots[0].open_fee_usd, 0.0)

        # 2. 防逆向选择：挂单期间 Lighter 突然大涨到 100.30 -> <1ms 立刻撤掉 Arcus 卖单，不留单腿
        engine2 = await self.started(arcus_order_mode="alo", eval_mode="fresh", lag_guard=False,
                                     maker_pricing="penny", maker_timeout_ms=5000, maker_cancel_bp=0.5, profit_bp=1.0)
        engine2.pairs["NVDA"].fee_hl = Decimal("0")
        self.push_lt(100.00, 100.02)
        self.push_hl(100.20, 100.22)
        await asyncio.sleep(0.03)
        self.assertIsNotNone(engine2.resting)
        self.push_lt(100.30, 100.32)                    # Lighter 跑偏，对冲净利变大负
        await self.settle()
        self.assertIsNone(engine2.resting)
        self.assertEqual((engine2.lots, engine2.counters["maker_cancels"]), ([], 1))

        # 3. ALO 部分成交 0.2 -> Lighter 精确对冲 0.2；「立即全平」一律走 IOC（不走挂单）
        hl = FakeBroker(HL, [(PARTIAL, "0.2", 100.21), (FILLED, 100.02)])
        lt = FakeBroker(LT, [(FILLED, 100.02), (FILLED, 100.00)])
        engine3 = await self.started(live=True, hl=hl, lt=lt, arcus_order_mode="alo",
                                     eval_mode="fresh", lag_guard=False, profit_bp=0.0)
        self.push_lt(100.00, 100.02)
        self.push_hl(100.20, 100.22)
        await self.settle()
        self.assertTrue(hl.orders[0].get("maker"))
        self.assertEqual(lt.orders[0]["qty"], Decimal("0.2"))
        self.assertEqual(len(engine3.lots), 1)
        engine3.flatten()
        for _ in range(50):
            if not engine3.lots:
                break
            await asyncio.sleep(0.02)
        self.assertEqual(engine3.lots, [])
        self.assertFalse(hl.orders[1].get("maker"))     # 立即全平用的是 IOC，不是挂单


class WebV2EndpointsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.core = App(self.tmp.name, "/nonexistent/signer.so")
        self.addCleanup(self.core.store.close)
        self.auth = Auth(self.core.store.path("auth.json"))
        self.auth.set_password("strong pass 99")
        self.core.pairs = {"NVDA": make_pair("NVDA", market_id=15)}
        self.core.engine = Engine(self.core.pairs, self.core.store, self.core.settings)
        self.core.engine.settle_scale = 0.0
        self.core._use_paper()
        self.core.boot_error = ""
        self.panel = WebPanel(self.core, self.auth, "127.0.0.1", 0)
        self.client = TestClient(TestServer(self.panel.build()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def test_profile_and_events_endpoints(self):
        hdr = {"X-HB": "1"}
        r = await self.client.post("/api/login", json={"password": "strong pass 99"}, headers=hdr)
        self.assertEqual(r.status, 200)
        r = await self.client.post("/api/profiles/create", json={"name": "测试号2"}, headers=hdr)
        self.assertEqual(r.status, 200)
        pid = (await r.json())["id"]
        st = await (await self.client.get("/api/status")).json()
        self.assertEqual(st["active_profile_id"], pid)
        self.assertEqual(len(st["profiles"]), 2)
        self.assertTrue(st["encrypted_vault"])
        r = await self.client.post("/api/profiles/switch", json={"id": "default"}, headers=hdr)
        self.assertEqual(r.status, 200)
        r = await self.client.post("/api/profiles/delete", json={"id": pid}, headers=hdr)
        self.assertEqual(r.status, 200)
        r = await self.client.get("/api/events.jsonl")
        self.assertEqual(r.status, 200)


if __name__ == "__main__":
    unittest.main()
