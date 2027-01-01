import json
import os
import stat
import tempfile
import unittest

import helpers  # noqa: F401

from hedgebot import arcus_sign
from hedgebot.config import ConfigError, Secrets, Settings, eth_address_of, redact

KEY = "11" * 32
PUB = arcus_sign.public_of(KEY)
ETH_ADDR = eth_address_of(KEY)
OWNER = "0x" + "ab" * 20


class SettingsTest(unittest.TestCase):
    def test_defaults_are_paper_and_arcus_ready(self):
        s = Settings()
        self.assertEqual((s.mode, s.symbol, s.eval_mode, s.lag_guard, s.exec_mode, s.arcus_order_mode),
                         ("paper", "", "fresh", False, "hl_first", "alo"))
        self.assertEqual((s.profit_bp, s.order_usd, s.max_units, s.baseline_samples), (0.0, 50.0, 10, 200))
        self.assertEqual((s.maker_pricing, s.maker_timeout_ms, s.maker_cancel_bp), ("penny", 3000, 0.5))

    def test_validation(self):
        s = Settings()
        changes = s.validated({"profit_bp": "-2.5", "max_units": 30, "symbol": " nvda ", "lag_guard": 1,
                               "eval_mode": "sync", "arcus_order_mode": "ioc", "maker_pricing": "top",
                               "maker_timeout_ms": 2500, "maker_cancel_bp": 1.2, "nonsense": 1})
        self.assertEqual(changes, {"profit_bp": -2.5, "max_units": 30, "symbol": "NVDA", "lag_guard": True,
                                   "eval_mode": "sync", "arcus_order_mode": "ioc", "maker_pricing": "top",
                                   "maker_timeout_ms": 2500, "maker_cancel_bp": 1.2})
        s.apply(changes)
        self.assertEqual((s.profit_bp, s.max_units, s.symbol), (-2.5, 30, "NVDA"))
        for bad in ({"order_usd": 5}, {"max_units": 2.5}, {"max_units": 0}, {"profit_bp": "abc"}, {"mode": "real"},
                    {"exec_mode": "both"}, {"arcus_order_mode": "gtt"}, {"maker_pricing": "mid"},
                    {"maker_timeout_ms": 50}, {"maker_cancel_bp": -1},
                    {"symbol": "NV'DA<x>"}, {"fee_rebate_pct": 120}, {"sync_ms": float("nan")}):
            with self.assertRaises(ConfigError):
                s.validated(bad)

    def test_round_trip_and_one_bad_field_does_not_spoil_the_rest(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "settings.json")
            s = Settings()
            s.apply(s.validated({"symbol": "AAPL", "profit_bp": 0.5, "fee_rebate_pct": 20}))
            s.save(path)
            self.assertEqual(Settings.load(path).to_dict(), s.to_dict())
            raw = json.load(open(path))
            raw["order_usd"] = "garbage"
            json.dump(raw, open(path, "w"))
            loaded = Settings.load(path)
            self.assertEqual((loaded.order_usd, loaded.symbol, loaded.fee_rebate_pct), (50.0, "AAPL", 20.0))


class SecretsTest(unittest.TestCase):
    FORM = {"hl_account": OWNER.upper().replace("0X", "0x"), "hl_account_index": "2", "hl_api_key": "0x" + KEY,
            "lt_account_index": "0", "lt_api_key_index": "3", "lt_api_key": "ab" * 40}

    def test_form_is_validated_and_zero_indexes_are_real_values(self):
        s = Secrets().merged(self.FORM)
        self.assertTrue(s.complete)
        self.assertEqual((s.hl_account, s.hl_account_index, s.hl_api_key, s.lt_account_index, s.lt_api_key_index),
                         (OWNER, 2, KEY, 0, 3))
        self.assertFalse(Secrets().merged({"hl_account": OWNER}).complete)
        for bad in ({"hl_account": "0x1234"}, {"hl_account_index": 10}, {"hl_account_index": -1},
                    {"hl_account_index": "x"}, {"hl_api_key": "zz" * 32}, {"hl_api_key": "11" * 31},
                    {"lt_api_key_index": 255}, {"lt_account_index": "x"}, {"lt_api_key": "0x12"}):
            with self.assertRaises(ConfigError):
                Secrets().merged(bad)

    def test_empty_key_fields_keep_what_is_saved(self):
        s = Secrets().merged(self.FORM)
        again = s.merged({"hl_api_key": "", "lt_api_key": "  ", "lt_api_key_index": 4})
        self.assertEqual((again.hl_api_key, again.lt_api_key, again.lt_api_key_index), (KEY, "ab" * 40, 4))

    def test_main_wallet_key_is_refused(self):
        self.assertTrue(ETH_ADDR.startswith("0x"))
        with self.assertRaises(ConfigError) as caught:
            Secrets().merged({"hl_account": ETH_ADDR, "hl_api_key": KEY})
        self.assertIn("钱包自己的私钥", str(caught.exception))
        self.assertNotIn(KEY, str(caught.exception))

    def test_public_view_never_contains_a_key(self):
        s = Secrets().merged(self.FORM)
        text = json.dumps(s.public())
        self.assertNotIn(KEY, text)
        self.assertNotIn("ab" * 40, text)
        self.assertEqual(s.public()["hl_api_wallet"], PUB)           # 公钥（网页上的 API Key）不是私钥
        self.assertEqual(s.public()["hl_account_index"], 2)
        self.assertTrue(s.public()["hl_key_set"] and s.public()["lt_key_set"])
        self.assertEqual(redact(f"boom {KEY} / {('ab' * 40).upper()}", s), "boom *** / ***")

    def test_file_is_private_and_round_trips(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "secrets.json")
            s = Secrets().merged(self.FORM)
            s.save(path)
            self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
            self.assertEqual(Secrets.load(path), s)
            self.assertEqual(Secrets.load(os.path.join(tmp, "missing.json")), Secrets())


if __name__ == "__main__":
    unittest.main()
