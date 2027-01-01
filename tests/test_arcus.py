"""Arcus 签名（Ed25519 官方向量）、券商（WS 会话模式 + orders 推送 + REST 轮询兜底）与盘口增量流的测试。"""
import asyncio
import json
import unittest
from decimal import Decimal

from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

from helpers import make_pair

from hedgebot import arcus_sign as S
from hedgebot.arcus_broker import ArcusBroker, _OrderBook, classify_place, order_outcome, trust_push
from hedgebot.brokers import FILLED, HL, PARTIAL, REJECTED, UNFILLED, UNKNOWN, BrokerError, LegResult
from hedgebot.config import ArcusConfig
from hedgebot.feeds import ArcusFeed

RFC_SEED = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
RFC_PUB = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
RFC_SIG_EMPTY = ("e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
                 "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b")
ADDR = "0xAbCd000000000000000000000000000000000001"
SID = "d73fc50ddc9c5541eecd9c41071d1705"


class ArcusSignTest(unittest.TestCase):
    def test_rfc8032_vector_and_key_validation(self):
        signer = S.ArcusSigner(RFC_SEED)
        self.assertEqual(signer.public_hex, RFC_PUB)
        self.assertEqual(S.public_of("0x" + RFC_SEED.upper()), RFC_PUB)
        self.assertEqual(signer.sign(""), RFC_SIG_EMPTY)
        with self.assertRaises(ValueError):
            S.ArcusSigner("1234")
        with self.assertRaises(ValueError):
            S.ArcusSigner("zz" * 32)

    def test_scheme1_place_and_cancel_exact_payloads(self):
        # 上游 / 官方文档的逐字节向量
        msg = S.place_message(
            address=ADDR, account_index=3, client_id="arb-0123abcd", ct=1790661690814229079,
            good_til_us=1794117690814229, market_id=1, price_ticks=833775, qty_quanta=120000,
            reduce_only=False, is_buy=False,
        )
        self.assertEqual(
            msg,
            '{"ad":"0xabcd000000000000000000000000000000000001","ai":3,"c":"arb-0123abcd",'
            '"ct":1790661690814229079,"g":1794117690814229000,"m":1,"op":1,"p":833775,'
            '"q":120000,"r":0,"s":1,"t":2,"v":1}',
        )
        # 会话模式：sid 排在 s 和 t 之间，c 为空时省略
        msg_ws = S.place_message(
            address=ADDR, account_index=0, client_id="", ct=100, good_til_us=200,
            market_id=28, price_ticks=13556, qty_quanta=10000, reduce_only=True, is_buy=True, session_id=SID,
        )
        self.assertEqual(
            msg_ws,
            f'{{"ad":"{ADDR.lower()}","ai":0,"ct":100,"g":200000,"m":28,"op":1,"p":13556,'
            f'"q":10000,"r":1,"s":0,"sid":"{SID}","t":2,"v":1}}',
        )
        # 撤单（按 clientId / 按 orderId，含会话模式）
        self.assertEqual(
            S.cancel_message(address=ADDR, account_index=0, ct=9, market_id=28, client_id="c1", session_id=SID),
            f'{{"ad":"{ADDR.lower()}","ai":0,"c":"c1","ct":9,"m":28,"op":2,"sid":"{SID}","v":1}}',
        )
        self.assertEqual(
            S.cancel_message(address=ADDR, account_index=0, ct=9, market_id=28, order_id="a1b2"),
            f'{{"ad":"{ADDR.lower()}","ai":0,"ct":9,"id":"a1b2","m":28,"op":2,"v":1}}',
        )

    def test_scheme2_legacy_message_and_monotonic_clock(self):
        body = {"marketId": 1, "leverage": 3, "isolated": True, "address": "0xab", "accountIndex": 0,
                "nested": {"b": [1, {"d": 1, "c": 2}], "a": "x"}}
        self.assertEqual(
            S.legacy_message(7, "setLeverage", body),
            '7setLeverage{"accountIndex":0,"address":"0xab","isolated":true,"leverage":3,'
            '"marketId":1,"nested":{"a":"x","b":[1,{"c":2,"d":1}]}}',
        )
        self.assertTrue(S.legacy_message(7, "setLeverage", body, session_id=SID).startswith(SID + ":7setLeverage{"))
        clock = S.NanoClock()
        vals = [clock.next() for _ in range(50)]
        self.assertEqual(vals, sorted(set(vals)))


class ArcusClassifyTest(unittest.TestCase):
    def test_classify_place(self):
        self.assertEqual(classify_place(202, {"orderId": "abc", "status": "ACK"}), ("accepted", "abc"))
        self.assertEqual(classify_place(202, {"status": 202, "result": {"orderId": "ws1", "status": "ACK"}}),
                         ("accepted", "ws1"))
        self.assertEqual(classify_place(400, {"error": "bad tick"})[0], "refused")
        self.assertEqual(classify_place(401, {"error": "invalid order signature"})[0], "refused")
        self.assertEqual(classify_place(429, {"error": "rate limited"})[0], "refused")
        self.assertEqual(classify_place(502, {"error": {"errorType": "Transmission", "message": "not sent"}})[0],
                         "refused")
        self.assertEqual(classify_place(502, {"error": "upstream timeout"})[0], "unknown")
        self.assertEqual(classify_place(500, "err")[0], "unknown")
        self.assertEqual(classify_place(202, {})[0], "unknown")

    def test_order_outcome_and_trust_push(self):
        full = {"status": "FILLED", "originalSize": "0.5", "filledSize": "0.5", "remainingSize": "0",
                "avgFillPrice": "135.56"}
        self.assertEqual(order_outcome(full, Decimal("0.5")), (FILLED, Decimal("0.5"), 135.56, ""))
        self.assertTrue(trust_push(full))

        partial_filled = {**full, "filledSize": "0.2", "remainingSize": "0.3"}
        self.assertEqual(order_outcome(partial_filled, Decimal("0.5"))[:3], (PARTIAL, Decimal("0.2"), 135.56))
        self.assertFalse(trust_push(partial_filled))

        ioc_miss = {"status": "REJECTED", "rejectionReason": "IOC_CANCELED", "originalSize": "0.5",
                    "filledSize": "0", "remainingSize": "0.5"}
        self.assertEqual(order_outcome(ioc_miss, Decimal("0.5"))[0], UNFILLED)
        self.assertTrue(trust_push(ioc_miss))

        legacy_miss = {**ioc_miss, "rejectionReason": "COULD_NOT_FILL"}
        self.assertEqual(order_outcome(legacy_miss, Decimal("0.5"))[0], UNFILLED)
        self.assertTrue(trust_push(legacy_miss))

        cross_miss = {**ioc_miss, "rejectionReason": "POST_ONLY_WOULD_CROSS"}
        self.assertEqual(order_outcome(cross_miss, Decimal("0.5"))[0], UNFILLED)
        self.assertTrue(trust_push(cross_miss))

        cancel_zero = {"status": "CANCELED", "originalSize": "0.5", "filledSize": "0", "remainingSize": "0.5"}
        self.assertEqual(order_outcome(cancel_zero, Decimal("0.5"))[0], UNFILLED)
        self.assertTrue(trust_push(cancel_zero))
        self.assertFalse(trust_push({**cancel_zero, "cancelReason": "MODIFY_CANCELED"}))

        rejected = {**ioc_miss, "rejectionReason": "UNDERCOLLATERALIZED"}
        self.assertEqual(order_outcome(rejected, Decimal("0.5"))[0], REJECTED)
        self.assertFalse(trust_push(rejected))

        canceled_partial = {"status": "CANCELED", "originalSize": "0.5", "filledSize": "0.2",
                            "remainingSize": "0.3", "avgFillPrice": "135.5"}
        self.assertEqual(order_outcome(canceled_partial, Decimal("0.5"))[:3], (PARTIAL, Decimal("0.2"), 135.5))

        self.assertIsNone(order_outcome({"status": "OPEN", "originalSize": "0.5", "filledSize": "0"}, Decimal("0.5")))
        self.assertEqual(order_outcome({**full, "status": "LIQUIDATED"}, Decimal("0.5"))[0], UNKNOWN)
        self.assertEqual(order_outcome({**full, "tpslType": "STOP_LOSS"}, Decimal("0.5"))[0], UNKNOWN)
        self.assertEqual(order_outcome({"status": "FILLED", "originalSize": "0.5", "filledSize": "0.5"},
                                       Decimal("0.5"))[0], UNKNOWN)


class ArcusFeedTest(unittest.TestCase):
    def test_snapshot_contiguous_deltas_and_gap_resync(self):
        seen = []
        feed = ArcusFeed(["NVDA-USD"], lambda v, k: seen.append((v, k)))
        # 1. 初始订阅快照 seq=10
        frames = feed._handle(json.dumps({
            "type": "subscribed", "channel": "l2OrderbookUpdates", "id": "NVDA-USD",
            "contents": {"bids": [["135.0", "5"]], "asks": [["135.1", "4"]], "lastSequenceId": 10,
                         "timestamp": 1700000000000000},
        }), 1000)
        self.assertEqual(frames, [])
        self.assertEqual(feed.book("NVDA-USD").top(), (135.0, 135.1))
        self.assertEqual(len(seen), 1)

        # 2. 连续增量 seq=11：改买一、删旧买一
        frames = feed._handle(json.dumps({
            "type": "channel_data", "channel": "l2OrderbookUpdates", "id": "NVDA-USD",
            "contents": {"bids": [["135.0", "0"], ["135.05", "8"]], "asks": [], "lastSequenceId": 11,
                         "timestamp": 1700000000050000},
        }), 2000)
        self.assertEqual(frames, [])
        self.assertEqual(feed.book("NVDA-USD").top(), (135.05, 135.1))

        # 3. 断层：直接跳到 seq=15 -> 盘口作废、自动订阅 l2Orderbook 快照并缓存增量
        frames = feed._handle(json.dumps({
            "type": "channel_data", "channel": "l2OrderbookUpdates", "id": "NVDA-USD",
            "contents": {"bids": [["135.06", "3"]], "asks": [], "lastSequenceId": 15,
                         "timestamp": 1700000000100000},
        }), 3000)
        self.assertIsNone(feed.book("NVDA-USD"))
        self.assertEqual(feed.gaps, 1)
        self.assertEqual(len(frames), 1)
        self.assertEqual(json.loads(frames[0])["channel"], "l2Orderbook")

        # 4. 重建期间又来了 seq=16，先进缓存
        self.assertEqual(feed._handle(json.dumps({
            "type": "channel_data", "channel": "l2OrderbookUpdates", "id": "NVDA-USD",
            "contents": {"bids": [], "asks": [["135.09", "2"]], "lastSequenceId": 16,
                         "timestamp": 1700000000110000},
        }), 4000), [])

        # 5. 来了一份太旧的快照 seq=13（接不上缓存里的 15）：继续等
        self.assertEqual(feed._handle(json.dumps({
            "type": "channel_data", "channel": "l2Orderbook", "id": "NVDA-USD",
            "contents": {"bids": [["134.9", "1"]], "asks": [["135.2", "1"]], "lastSequenceId": 13},
        }), 5000), [])
        self.assertIsNone(feed.book("NVDA-USD"))

        # 6. 来了一份 seq=14 的快照：正好接上缓存里的 15 和 16 -> 立即重建并退订 l2Orderbook
        frames = feed._handle(json.dumps({
            "type": "channel_data", "channel": "l2Orderbook", "id": "NVDA-USD",
            "contents": {"bids": [["135.01", "5"]], "asks": [["135.1", "4"]], "lastSequenceId": 14,
                         "timestamp": 1700000000090000},
        }), 6000)
        self.assertEqual(len(frames), 1)
        self.assertEqual(json.loads(frames[0])["type"], "unsubscribe")
        self.assertEqual(feed.book("NVDA-USD").top(), (135.06, 135.09))
        self.assertEqual(feed.book("NVDA-USD").nonce, 16)


class ArcusBrokerFlowTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pair = make_pair("NVDA")
        self.pairs = {"NVDA": self.pair}
        self.state = {
            "leverage": 1, "isolated": False, "orders": {}, "fills": [], "positions": {},
            "mode": "ws_push_fill", "seen_ws": [], "seen_rest": [], "seen_cancels": [], "set_lev_calls": 0,
        }
        app = web.Application()
        app.add_routes([
            web.get("/v1/time", self._time),
            web.get("/v1/apiKeys", self._apikeys),
            web.get("/v1/account", self._account),
            web.post("/v1/cancelOrder", self._cancel),
            web.get("/v1/leverages", self._leverages),
            web.post("/v1/setLeverage", self._set_leverage),
            web.post("/v1/placeOrder", self._place_rest),
            web.get("/v1/order/{oid}", self._get_order),
            web.get("/v1/orders", self._get_orders),
            web.get("/v1/fills", self._get_fills),
            web.get("/v1/positions", self._get_positions),
            web.get("/v1/ws", self._ws),
        ])
        self.server = TestServer(app)
        await self.server.start_server()
        self.addAsyncCleanup(self.server.close)
        self.rest_url = f"http://127.0.0.1:{self.server.port}"
        self.ws_url = f"ws://127.0.0.1:{self.server.port}/v1/ws"

    async def _time(self, req):
        return web.json_response({"timeNs": 1798700000000000000})

    async def _apikeys(self, req):
        return web.json_response({"apiKeys": [{"apiKey": RFC_PUB, "status": "ACTIVE", "allSubaccounts": True}]})

    async def _account(self, req):
        return web.json_response({"freeCollateral": "420.5", "equity": "500.25"})

    async def _cancel(self, req):
        body = await req.json()
        self.state["seen_cancels"].append(("rest", body))
        oid = body.get("orderId")
        if oid and oid in self.state["orders"] and self.state["orders"][oid]["status"] in ("OPEN", "PARTIALLY_FILLED"):
            self.state["orders"][oid]["status"] = "CANCELED"
        return web.json_response({"status": "CANCEL_ACKNOWLEDGED"}, status=202)

    async def _leverages(self, req):
        return web.json_response({"leverages": [{"marketId": 28, "leverage": self.state["leverage"],
                                                 "isolated": self.state["isolated"]}]})

    async def _set_leverage(self, req):
        body = await req.json()
        self.state["set_lev_calls"] += 1
        self.state["leverage"] = body["leverage"]
        self.state["isolated"] = body["isolated"]
        return web.json_response({"status": "APPLIED"}, status=200)

    async def _place_rest(self, req):
        body = await req.json()
        self.state["seen_rest"].append(body)
        oid = f"rest{len(self.state['seen_rest'])}"
        mode = self.state["mode"]
        if mode == "rest_500_filled":
            self.state["orders"][oid] = {
                "orderId": oid, "clientId": body["clientId"], "marketId": 28, "side": body["orderSide"],
                "status": "FILLED", "originalSize": body["quantity"], "filledSize": body["quantity"],
                "remainingSize": "0", "avgFillPrice": "135.5",
            }
            return web.json_response({"error": "upstream timeout"}, status=500)
        if mode == "rest_ioc_miss":
            self.state["orders"][oid] = {
                "orderId": oid, "clientId": body["clientId"], "marketId": 28, "side": body["orderSide"],
                "status": "REJECTED", "rejectionReason": "IOC_CANCELED",
                "originalSize": body["quantity"], "filledSize": "0", "remainingSize": body["quantity"],
            }
            return web.json_response({"orderId": oid, "status": "ACK"}, status=202)
        self.state["orders"][oid] = {
            "orderId": oid, "clientId": body["clientId"], "marketId": 28, "side": body["orderSide"],
            "status": "FILLED", "originalSize": body["quantity"], "filledSize": body["quantity"],
            "remainingSize": "0", "avgFillPrice": "135.6",
        }
        return web.json_response({"orderId": oid, "status": "ACK"}, status=202)

    async def _get_order(self, req):
        row = self.state["orders"].get(req.match_info["oid"])
        return web.json_response(row) if row else web.json_response({"error": "not found"}, status=404)

    async def _get_orders(self, req):
        return web.json_response({"orders": list(self.state["orders"].values())})

    async def _get_fills(self, req):
        return web.json_response({"fills": self.state["fills"]})

    async def _get_positions(self, req):
        return web.json_response({"positions": self.state["positions"]})

    async def _ws(self, req):
        ws = web.WebSocketResponse()
        await ws.prepare(req)
        await ws.send_json({"type": "connected", "connection_id": "1", "session_id": SID, "session_mode": True})
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            data = json.loads(msg.data)
            if data.get("type") == "subscribe" and data.get("channel") == "orders":
                await ws.send_json({"type": "subscribed", "channel": "orders", "id": ADDR.lower(),
                                    "accountIndex": 0, "contents": []})
            elif data.get("type") == "post" and data["request"]["type"] == "cancelOrder":
                payload = data["request"]["payload"]
                self.state["seen_cancels"].append(("ws", payload))
                oid = payload.get("orderId") or ""
                await ws.send_json({"method": "cancelOrder", "id": data["id"], "status": 202,
                                    "result": {"orderId": oid, "status": "CANCEL_ACKNOWLEDGED"}})
                row = self.state["orders"].get(oid)
                if row is not None and row["status"] in ("OPEN", "PARTIALLY_FILLED"):
                    if self.state["mode"] == "maker_cancel_race_filled":
                        row["status"] = "FILLED"
                        row["filledSize"] = row["originalSize"]
                        row["remainingSize"] = "0"
                        row["avgFillPrice"] = row["price"]
                    else:
                        row["status"] = "CANCELED"
                    await ws.send_json({"type": "channel_data", "channel": "orders", "id": ADDR.lower(),
                                        "accountIndex": 0, "contents": dict(row)})
            elif data.get("type") == "post" and data["request"]["type"] == "placeOrder":
                payload = data["request"]["payload"]
                self.state["seen_ws"].append(data["request"])
                oid = f"wsord{len(self.state['seen_ws'])}"
                await ws.send_json({"method": "placeOrder", "id": data["id"], "status": 202,
                                    "result": {"orderId": oid, "status": "ACK"}})
                mode = self.state["mode"]
                if mode == "ws_push_fill":
                    await ws.send_json({
                        "type": "channel_data", "channel": "orders", "id": ADDR.lower(), "accountIndex": 0,
                        "contents": {"orderId": oid, "clientId": payload["clientId"], "marketId": 28,
                                     "side": payload["orderSide"], "status": "FILLED",
                                     "originalSize": payload["quantity"], "filledSize": payload["quantity"],
                                     "remainingSize": "0", "avgFillPrice": "135.55"},
                    })
                elif mode == "ws_push_miss":
                    await ws.send_json({
                        "type": "channel_data", "channel": "orders", "id": ADDR.lower(), "accountIndex": 0,
                        "contents": {"orderId": oid, "clientId": payload["clientId"], "marketId": 28,
                                     "side": payload["orderSide"], "status": "REJECTED",
                                     "rejectionReason": "IOC_CANCELED",
                                     "originalSize": payload["quantity"], "filledSize": "0",
                                     "remainingSize": payload["quantity"]},
                    })
                elif mode == "maker_cross_reject":
                    await ws.send_json({
                        "type": "channel_data", "channel": "orders", "id": ADDR.lower(), "accountIndex": 0,
                        "contents": {"orderId": oid, "clientId": payload["clientId"], "marketId": 28,
                                     "side": payload["orderSide"], "status": "REJECTED",
                                     "rejectionReason": "POST_ONLY_WOULD_CROSS",
                                     "originalSize": payload["quantity"], "filledSize": "0",
                                     "remainingSize": payload["quantity"]},
                    })
                elif mode in ("maker_rest_cancel", "maker_cancel_race_filled"):
                    row = {"orderId": oid, "clientId": payload["clientId"], "marketId": 28,
                           "side": payload["orderSide"], "status": "OPEN", "price": payload["price"],
                           "originalSize": payload["quantity"], "filledSize": "0",
                           "remainingSize": payload["quantity"]}
                    self.state["orders"][oid] = row
                    await ws.send_json({"type": "channel_data", "channel": "orders", "id": ADDR.lower(),
                                        "accountIndex": 0, "contents": dict(row)})
                elif mode == "maker_partial_then_cancel":
                    row = {"orderId": oid, "clientId": payload["clientId"], "marketId": 28,
                           "side": payload["orderSide"], "status": "PARTIALLY_FILLED", "price": payload["price"],
                           "originalSize": payload["quantity"], "filledSize": "0.2",
                           "remainingSize": "0.3", "avgFillPrice": payload["price"]}
                    self.state["orders"][oid] = row
                    await ws.send_json({"type": "channel_data", "channel": "orders", "id": ADDR.lower(),
                                        "accountIndex": 0, "contents": dict(row)})
        return ws

    async def test_ws_session_order_push_confirm_leverage_balance_positions_fees(self):
        cfg = ArcusConfig(address=ADDR, account_index=0, api_signing_key=RFC_SEED, use_ws_order=True)
        broker = ArcusBroker(cfg, self.pairs, rest_url=self.rest_url, ws_url=self.ws_url, keepalive_sec=0,
                             resolve_sec=2.0, poll_after_sec=0.1, poll_every_sec=0.05)
        await broker.start()
        self.addAsyncCleanup(broker.stop)
        for _ in range(30):
            if broker._ws and broker._ws.orders_ready:
                break
            await asyncio.sleep(0.02)
        self.assertTrue(broker._ws.orders_ready)

        # 设杠杆 + 读回确认，重复调用命中缓存不再请求
        await broker.prepare(self.pair, 3)
        await broker.prepare(self.pair, 3)
        self.assertEqual((self.state["leverage"], self.state["isolated"], self.state["set_lev_calls"]), (3, True, 1))

        # WS 会话模式下单 + orders 推送直接确认
        res = await broker.place_ioc(self.pair, False, Decimal("0.5"), Decimal("135.55"), False)
        self.assertEqual((res.status, res.filled_qty, res.avg_px, res.order_id),
                         (FILLED, Decimal("0.5"), 135.55, "wsord1"))
        self.assertEqual((broker.stats["ws_orders"], broker.stats["push_confirms"]), (1, 1))

        # WS 推送 IOC_CANCELED -> UNFILLED（不算拒单）
        self.state["mode"] = "ws_push_miss"
        miss = await broker.place_ioc(self.pair, True, Decimal("0.5"), Decimal("135.50"), False)
        self.assertEqual((miss.status, miss.filled_qty), (UNFILLED, Decimal(0)))

        # 余额 / 持仓 / 异步真实手续费回填
        bal = await broker.balance()
        self.assertEqual((bal["usdc_available"], bal["usdc_total"]), (420.5, 500.25))
        self.state["positions"] = {"28": {"marketId": 28, "size": "-0.5", "averageEntryPrice": "135.55"}}
        pos = await broker.positions()
        self.assertEqual((pos["NVDA"].qty, pos["NVDA"].entry_px), (Decimal("-0.5"), 135.55))
        self.state["fills"] = [{"orderId": "wsord1", "size": "0.5", "price": "135.55", "fee": "0.01525"}]
        await broker.actual_fees([res])
        self.assertAlmostEqual(res.fee_usd, 0.01525)

    async def test_rest_fallback_poll_and_unknown_recovery(self):
        cfg = ArcusConfig(address=ADDR, account_index=0, api_signing_key=RFC_SEED, use_ws_order=False)
        broker = ArcusBroker(cfg, self.pairs, rest_url=self.rest_url, ws_url=self.ws_url, keepalive_sec=0,
                             resolve_sec=2.0, poll_after_sec=0.02, poll_every_sec=0.02)
        await broker.start()
        self.addAsyncCleanup(broker.stop)
        self.state["mode"] = "rest_ioc_miss"
        r1 = await broker.place_ioc(self.pair, True, Decimal("0.5"), Decimal("135.6"), False)
        self.assertEqual((r1.status, broker.stats["rest_orders"], broker.stats["poll_confirms"]), (UNFILLED, 1, 1))

        # HTTP 500 不明 -> 只读查 /v1/orders 按 clientId 核实为真实成交
        self.state["mode"] = "rest_500_filled"
        r2 = await broker.place_ioc(self.pair, False, Decimal("0.5"), Decimal("135.5"), False)
        self.assertEqual((r2.status, r2.filled_qty, r2.avg_px), (FILLED, Decimal("0.5"), 135.5))

    async def test_pasted_public_key_is_caught_on_connect(self):
        cfg = ArcusConfig(address=ADDR, account_index=0, api_signing_key=RFC_PUB, use_ws_order=False)
        broker = ArcusBroker(cfg, self.pairs, rest_url=self.rest_url, ws_url=self.ws_url, keepalive_sec=0)
        with self.assertRaises(BrokerError) as caught:
            await broker.start()
        self.assertIn("填成了公钥", str(caught.exception))

    async def test_maker_alo_fill_cross_reject_cancel_partial_and_race(self):
        cfg = ArcusConfig(address=ADDR, account_index=0, api_signing_key=RFC_SEED, use_ws_order=True)
        broker = ArcusBroker(cfg, self.pairs, rest_url=self.rest_url, ws_url=self.ws_url, keepalive_sec=0,
                             resolve_sec=2.0, poll_after_sec=0.05, poll_every_sec=0.05)
        await broker.start()
        self.addAsyncCleanup(broker.stop)
        for _ in range(30):
            if broker._ws and broker._ws.orders_ready:
                break
            await asyncio.sleep(0.02)

        # 1. ALO 全成交（确认 payload 是 timeInForce=ALO）
        self.state["mode"] = "ws_push_fill"
        r1 = await broker.place_maker(self.pair, False, Decimal("0.5"), Decimal("135.55"), False, timeout_ms=1000)
        self.assertEqual((r1.status, r1.filled_qty, r1.avg_px), (FILLED, Decimal("0.5"), 135.55))
        self.assertEqual(self.state["seen_ws"][-1]["payload"]["timeInForce"], "ALO")

        # 2. ALO 会吃单被拒 (POST_ONLY_WOULD_CROSS) -> UNFILLED，不算硬拒单
        self.state["mode"] = "maker_cross_reject"
        r2 = await broker.place_maker(self.pair, True, Decimal("0.5"), Decimal("135.55"), False, timeout_ms=1000)
        self.assertEqual((r2.status, r2.filled_qty, broker.stats["maker_cross_rejects"]), (UNFILLED, Decimal(0), 1))

        # 3. 挂单期间由 wake_event 触发防逆向撤单 -> 立即发 WS cancelOrder 并确认 CANCELED
        self.state["mode"] = "maker_rest_cancel"
        wake = asyncio.Event()
        flag = {"cancel": ""}

        async def trigger_cancel():
            await asyncio.sleep(0.04)
            flag["cancel"] = "对冲净利降到 -0.8bp"
            wake.set()

        asyncio.create_task(trigger_cancel())
        r3 = await broker.place_maker(self.pair, False, Decimal("0.5"), Decimal("135.56"), False, timeout_ms=5000,
                                      should_cancel=lambda: flag["cancel"], wake_event=wake)
        self.assertEqual((r3.status, r3.filled_qty), (UNFILLED, Decimal(0)))
        self.assertIn("对冲净利降到 -0.8bp", r3.detail)
        self.assertEqual(self.state["seen_cancels"][-1][0], "ws")

        # 4. 部分成交推送 -> 不等超时，立刻撤剩余并按订单号核对返回 PARTIAL 0.2
        self.state["mode"] = "maker_partial_then_cancel"
        r4 = await broker.place_maker(self.pair, False, Decimal("0.5"), Decimal("135.56"), False, timeout_ms=5000)
        self.assertEqual((r4.status, r4.filled_qty, r4.avg_px), (PARTIAL, Decimal("0.2"), 135.56))

        # 5. 超时撤单时刚好先全部成交（竞态） -> 如实返回 FILLED，不漏对冲！
        self.state["mode"] = "maker_cancel_race_filled"
        r5 = await broker.place_maker(self.pair, False, Decimal("0.5"), Decimal("135.56"), False, timeout_ms=80)
        self.assertEqual((r5.status, r5.filled_qty), (FILLED, Decimal("0.5")))


if __name__ == "__main__":
    unittest.main()
