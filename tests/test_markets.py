import unittest
from decimal import Decimal

from helpers import make_pair

from hedgebot import markets as M


NVDA_ROW = {
    "marketDisplayName": "NVDA-USD", "marketId": 28, "status": "ONLINE", "baseAsset": "NVDA", "quoteAsset": "USD",
    "tickSize": "0.01", "stepSize": "0.0000001",
    "tickTiers": [{"upToPrice": "5000", "tick": "0.01"}, {"upToPrice": "10000", "tick": "0.02"},
                  {"upToPrice": "20000", "tick": "0.05"}, {"tick": "0.5"}],
    "minOrderNotional": "5", "minOrderSize": "0.01", "maxOrderSize": "100000", "oraclePrice": "135.56",
    "markPrice": "135.58", "openInterest": "8660.1433604", "openInterestCapNotional": "16000000",
    "initialMarginFraction": "0.05", "offHoursInitialMarginFraction": "0.075", "isOutsideRth": False,
    "upperTradingBound": None, "lowerTradingBound": None, "type": "PERPETUAL", "category": "EQUITIES",
    "baseMakerFeePpm": 150, "baseTakerFeePpm": 450, "effectiveMakerFeePpm": 0, "effectiveTakerFeePpm": 225,
}


class ArcusMarketTest(unittest.TestCase):
    def test_parse_real_row(self):
        m = M.parse_arcus_market(NVDA_ROW)
        self.assertEqual((m.market_id, m.coin, m.base, m.category), (28, "NVDA-USD", "NVDA", "EQUITIES"))
        self.assertEqual(m.taker_fee, Decimal("0.000225"))          # 用实际费率 225ppm，不是基础档 450
        self.assertEqual(m.fee_label, "2.25bp")
        self.assertEqual((m.step_size, m.min_notional, m.min_size), (Decimal("0.0000001"), Decimal(5), Decimal("0.01")))
        self.assertEqual(m.max_leverage, 13)                         # 按盘后更高的保证金率 7.5% 算
        self.assertEqual(m.tick_tiers[-1], (None, Decimal("0.5")))
        self.assertIsNone(M.parse_arcus_market({**NVDA_ROW, "type": "SPOT"}))
        self.assertIsNone(M.parse_arcus_market({"marketDisplayName": "X"}))

    def test_tiered_price_rounding_never_makes_the_limit_worse(self):
        m = M.parse_arcus_market(NVDA_ROW)
        self.assertEqual(M.ar_price("135.567", m, True), Decimal("135.56"))
        self.assertEqual(M.ar_price("135.561", m, False), Decimal("135.57"))
        self.assertEqual(M.ar_price("6000.03", m, True), Decimal("6000.02"))    # 5000 以上 tick 0.02
        self.assertEqual(M.ar_price("6000.01", m, False), Decimal("6000.02"))
        self.assertEqual(M.ar_price("25000.3", m, True), Decimal("25000.0"))     # 20000 以上 tick 0.5
        for raw in ("135.5649", "4999.999", "5000.011", "9999.99", "19999.97"):
            self.assertLessEqual(M.ar_price(raw, m, True), Decimal(raw))
            self.assertGreaterEqual(M.ar_price(raw, m, False), Decimal(raw))
        self.assertEqual(M.ar_ticks(Decimal("6000.02"), m), 600002)               # 签名整数一律按顶层 tick
        self.assertEqual(M.ar_quanta(Decimal("0.3687"), m), 3687000)
        self.assertEqual(M.ar_size("0.36871234567", m), Decimal("0.3687123"))
        with self.assertRaises(ValueError):
            M.ar_price("0", m, True)
        with self.assertRaises(ValueError):
            M.ar_ticks(Decimal("1.005"), m)

    def test_offhours_bounds_clamp_limits_inside(self):
        m = M.parse_arcus_market({**NVDA_ROW, "upperTradingBound": "140", "lowerTradingBound": "130"})
        self.assertEqual(M.ar_clamp_bounds(Decimal("141"), m, True), Decimal("139.83"))   # 140 × (1 − 0.12%) 向下
        self.assertEqual(M.ar_clamp_bounds(Decimal("129"), m, False), Decimal("130.16"))  # 130 × (1 + 0.12%) 向上
        self.assertEqual(M.ar_clamp_bounds(Decimal("135"), m, True), Decimal("135"))
        free = M.parse_arcus_market(NVDA_ROW)
        self.assertEqual(M.ar_clamp_bounds(Decimal("999"), free, True), Decimal("999"))

    def test_refresh_updates_bounds_status_and_oi(self):
        pair = make_pair()
        pair.hl.market_id = 28
        pairs = {"NVDA": pair}
        self.assertEqual(M.refresh_arcus([NVDA_ROW], pairs), ({}, {}))
        no_trade, no_open = M.refresh_arcus([{**NVDA_ROW, "upperTradingBound": "150", "lowerTradingBound": "120"}], pairs)
        self.assertEqual((pair.hl.upper_bound, pair.hl.lower_bound), (Decimal(150), Decimal(120)))
        self.assertEqual(list(M.refresh_arcus([{**NVDA_ROW, "status": "OFFLINE"}], pairs)[0]), ["NVDA"])
        self.assertEqual(list(M.refresh_arcus([{**NVDA_ROW, "openInterest": "118000"}], pairs)[1]), ["NVDA"])
        self.assertEqual(list(M.refresh_arcus([], pairs)[0]), ["NVDA"])

    def test_common_step(self):
        self.assertEqual(M.common_step(Decimal("0.0000001"), Decimal("0.0001")), Decimal("0.0001"))
        self.assertEqual(M.common_step(Decimal("0.01"), Decimal("0.001")), Decimal("0.01"))
        self.assertIsNone(M.common_step(Decimal("0.03"), Decimal("0.02")))
        self.assertEqual(M.fmt_decimal(Decimal("0.3880")), "0.388")
        self.assertEqual(M.fmt_decimal(Decimal("1E+3")), "1000")

    def test_ar_maker_price_penny_top_and_bounds(self):
        m = M.parse_arcus_market(NVDA_ROW)
        # 1 tick 宽：penny 和 top 都贴买一 / 卖一，绝不穿过对手盘
        self.assertEqual(M.ar_maker_price((135.00, 135.01), m, True, "penny"), Decimal("135.00"))
        self.assertEqual(M.ar_maker_price((135.00, 135.01), m, False, "penny"), Decimal("135.01"))
        # >= 2 tick 宽：penny 内插 1 tick 抢第一顺位，top 严格贴买一 / 卖一
        self.assertEqual(M.ar_maker_price((135.00, 135.02), m, True, "penny"), Decimal("135.01"))
        self.assertEqual(M.ar_maker_price((135.00, 135.02), m, False, "penny"), Decimal("135.01"))
        self.assertEqual(M.ar_maker_price((135.00, 135.02), m, True, "top"), Decimal("135.00"))
        self.assertEqual(M.ar_maker_price((135.00, 135.02), m, False, "top"), Decimal("135.02"))
        # 盘后边界夹紧
        bounded = M.parse_arcus_market({**NVDA_ROW, "upperTradingBound": "135.10"})
        self.assertEqual(M.ar_maker_price((135.00, 135.05), bounded, True, "penny"), Decimal("134.93"))
        self.assertIsNone(M.ar_maker_price(None, m, True, "penny"))


class LighterRoundingTest(unittest.TestCase):
    def setUp(self):
        self.market = make_pair().lt     # 数量 4 位小数、价格 2 位小数

    def test_price_ticks(self):
        self.assertEqual(M.lt_price_ticks("129.357", self.market, True), (12935, Decimal("129.35")))
        self.assertEqual(M.lt_price_ticks("129.351", self.market, False), (12936, Decimal("129.36")))
        with self.assertRaises(ValueError):
            M.lt_price_ticks("0", self.market, True)
        with self.assertRaises(ValueError):
            M.lt_price_ticks("99999999999", self.market, True)     # 超出 uint32

    def test_base_amount(self):
        self.assertEqual(M.lt_base_amount("0.38889", self.market), (3888, Decimal("0.3888")))
        self.assertEqual(M.lt_base_amount("0.3888", self.market, exact=True), (3888, Decimal("0.3888")))
        with self.assertRaises(ValueError):
            M.lt_base_amount("0.38889", self.market, exact=True)   # 只减仓不能有零头
        with self.assertRaises(ValueError):
            M.lt_base_amount("0.00001", self.market)               # 灰尘

    def test_coarser_supported_decimals_win(self):
        market = make_pair().lt
        market.supported_size_decimals = 2
        self.assertEqual(M.lt_base_amount("0.3888", market), (3800, Decimal("0.38")))
        self.assertEqual(M.lt_qty_step(market), Decimal("0.01"))


class FeeTest(unittest.TestCase):
    def test_round_trip_fee_in_bp(self):
        pair = make_pair(fee_hl="0.000225", fee_lt="0")
        self.assertAlmostEqual(pair.fee_round_trip_bp, 4.5)


class PairingTest(unittest.TestCase):
    def _markets(self, hl_px=129.0, lt_px=129.0):
        pair = make_pair()
        pair.hl.mark_px, pair.lt.last_px = hl_px, lt_px
        return {"NVDA": pair.hl}, {"NVDA": pair.lt}

    def test_same_name_pairs_and_qty_step(self):
        hl, lt = self._markets()
        report = M.build_pairs(hl, lt, symbols=[], exclude=[], aliases={}, max_identity_diff_pct=1.5)
        self.assertEqual(list(report.pairs), ["NVDA"])
        self.assertEqual(report.pairs["NVDA"].qty_step, Decimal("0.001"))   # 两家里较粗的步长

    def test_same_name_but_different_price_is_not_the_same_asset(self):
        hl, lt = self._markets(hl_px=1241.1, lt_px=1307.77)
        report = M.build_pairs(hl, lt, symbols=[], exclude=[], aliases={}, max_identity_diff_pct=1.5)
        self.assertEqual(report.pairs, {})
        self.assertIn("NVDA", report.skipped)

    def test_odd_symbol_names_are_not_paired(self):
        # 合约名会拼进面板页面和文件名：交易所给出带引号 / 尖括号之类字符的名字时不配对
        pair = make_pair()
        evil = "NV'DA<x>"
        pair.hl.base = evil
        report = M.build_pairs({evil: pair.hl}, {evil.upper(): pair.lt}, symbols=[], exclude=[], aliases={},
                               max_identity_diff_pct=1.5)
        self.assertEqual(report.pairs, {})
        self.assertEqual(len(report.skipped), 1)

    def test_filters(self):
        hl, lt = self._markets()
        self.assertEqual(M.build_pairs(hl, lt, symbols=["AAPL"], exclude=[], aliases={},
                                       max_identity_diff_pct=1.5).skipped, {"AAPL": "两边没有同名的活跃永续"})
        self.assertIn("NVDA", M.build_pairs(hl, lt, symbols=[], exclude=["nvda"], aliases={},
                                            max_identity_diff_pct=1.5).skipped)
        hl["NVDA"].taker_fee = None
        self.assertIn("NVDA", M.build_pairs(hl, lt, symbols=[], exclude=[], aliases={},
                                            max_identity_diff_pct=1.5).skipped)

    def test_alias(self):
        hl, lt = self._markets()
        hl = {"OAI": hl["NVDA"]}
        lt = {"OPENAI": lt["NVDA"]}
        report = M.build_pairs(hl, lt, symbols=[], exclude=[], aliases={"OAI": "OPENAI"}, max_identity_diff_pct=1.5)
        self.assertEqual(list(report.pairs), ["OAI"])

    def test_common_qty_respects_both_minimums(self):
        pair = make_pair()
        self.assertEqual(pair.common_qty(50, 129.0), Decimal("0.387"))       # 50 / 129 = 0.3876 → 向下到 0.001
        self.assertIsNone(pair.common_qty(4, 129.0))                         # 0.031 < Lighter 最小 0.04
        self.assertIsNone(pair.common_qty(9, 129.0))                         # 名义不到 10 美元
        self.assertIsNone(pair.common_qty(0, 129.0))
        self.assertGreater(pair.min_order_usd(129.0), 10)


class LighterStatusTest(unittest.TestCase):
    def rows(self, **change):
        row = {"market_id": 15, "status": "active", "is_frozen": False, "open_interest": "41776",
               "open_interest_limit": "376648", "market_config": {"force_reduce_only": False}}
        row.update(change)
        return {"order_book_details": [row]}

    def test_orders_that_would_be_refused_are_known_in_advance(self):
        from helpers import make_pair
        from hedgebot.markets import lighter_market_blocks
        pairs = {"NVDA": make_pair("NVDA", market_id=15)}
        self.assertEqual(lighter_market_blocks(self.rows(), pairs), ({}, {}))
        no_trade, no_open = lighter_market_blocks(self.rows(status="inactive"), pairs)
        self.assertEqual((list(no_trade), no_open), (["NVDA"], {}))
        no_trade, no_open = lighter_market_blocks(self.rows(is_frozen=True), pairs)
        self.assertEqual(list(no_trade), ["NVDA"])
        no_trade, no_open = lighter_market_blocks(self.rows(market_config={"force_reduce_only": True}), pairs)
        self.assertEqual((no_trade, list(no_open)), ({}, ["NVDA"]))
        self.assertIn("只允许减仓", no_open["NVDA"])
        no_trade, no_open = lighter_market_blocks(self.rows(open_interest="370000"), pairs)       # 离上限不到 3%
        self.assertIn("上限", no_open["NVDA"])
        no_trade, no_open = lighter_market_blocks({"order_book_details": []}, pairs)               # 合约下架了
        self.assertEqual(list(no_trade), ["NVDA"])
        self.assertEqual(lighter_market_blocks({"code": 500}, pairs), ({}, {}))                    # 读不懂：不下结论


if __name__ == "__main__":
    unittest.main()
