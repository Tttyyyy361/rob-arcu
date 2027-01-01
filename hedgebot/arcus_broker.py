"""Arcus 实盘下单（Ed25519 签名，WebSocket 会话模式优先，REST 兜底）。

快：
- 下单走常驻的 WebSocket 会话模式连接（`?session=1`，签名绑定连接，服务端少一次重放检查往返；不压缩），
  同一条连接上订阅自己的 `orders` 推送：撮合后约 15ms 推到，IOC 一般 60~100ms 内拿到结局。
  WS 正在重连时自动改走常驻热连接的 REST `POST /v1/placeOrder`（同一张单只会发一次）。
- 签名约 0.07ms；信号到发单之间不查任何东西。

稳（不留单腿、不猜结果）：
- `placeOrder` 通常回 202 ACK（异步）：一定等到这张单的终态。推送里看到「全部成交」或「IOC 一点没吃到」直接用；
  其它情况（部分成交 / 撤单 / 拒单）立刻按订单号 `GET /v1/order/{id}` 核对；推送没来就 250ms 起轮询，最多 8 秒。
  刚受理的订单查 404 是「还看不到」，不是「没提交」。
- IOC 一笔没吃到时交易所记成 `REJECTED` + `IOC_CANCELED`：按「没成交」处理，不算被拒。
- 结果不明（发出后断线 / 超时 / 5xx / 应答读不懂）绝不重发：按客户单号在订单历史里找；找不到就报「不明」，引擎会停机。
- 400 / 401 / 403 / 429 / 503、以及 502 + errorType=Transmission 都是「没进撮合」：明确没下单。
- 开仓前把合约设成 **逐仓 + 整数杠杆** 并读回确认（改杠杆权重 125，先读、不一致才改）。
- 连接时做一次签名自检：按一个从没用过的客户单号撤单（401 = 签名不对；202 / 404 = 签名被接受，不改变任何状态）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Tuple

import aiohttp
import websockets

from . import arcus_sign as S
from .brokers import FILLED, HL, PARTIAL, REJECTED, UNFILLED, UNKNOWN, Broker, BrokerError, LegResult, VenuePosition
from .config import ArcusConfig
from .markets import (ARCUS_REST_URL, ARCUS_WS_URL, Pair, ar_clamp_bounds, ar_price, ar_quanta, ar_size, ar_ticks,
                      fmt_decimal)

log = logging.getLogger("hedgebot.arcus")

GOOD_TIL_US = 40 * 86_400 * 1_000_000          # goodTilTime 对 IOC 也必填、且要在一个月之后：取 40 天
REFUSED_STATUSES = (400, 401, 403, 404, 409, 422, 429, 503)
LIVE = ("ACK", "PENDING", "OPEN", "PARTIALLY_FILLED", "CANCEL_ACKNOWLEDGED", "CANCEL_PENDING", "TRIGGERED", "UNTRIGGERED")


class _NotSent(Exception):
    """请求还没写出去就失败了：可以安全地改走别的通道。"""


def _clean(text: Any, limit: int = 240) -> str:
    return "".join(ch for ch in str(text) if ch.isprintable())[:limit]


def _dec(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    try:
        out = Decimal(str(value))
    except ArithmeticError:
        return None
    return out if out.is_finite() else None


def error_text(body: Any) -> str:
    """交易所的错误文本（error / message / errorType / rejectionReason）。"""
    if not isinstance(body, dict):
        return _clean(body, 160) if body else ""
    err = body.get("error")
    parts: List[str] = []
    if isinstance(err, dict):
        for key in ("message", "errorType", "type", "field"):
            if err.get(key):
                parts.append(str(err[key]))
    elif err:
        parts.append(str(err))
    for key in ("message", "errorType", "rejectReason", "rejectionReason", "code"):
        if body.get(key) and str(body[key]) not in parts:
            parts.append(str(body[key]))
    return _clean(" / ".join(parts), 200)


def _error_type(body: Any) -> str:
    if not isinstance(body, dict):
        return ""
    err = body.get("error")
    if isinstance(err, dict) and err.get("errorType"):
        return str(err["errorType"])
    return str(body.get("errorType") or "")


def classify_place(status: int, body: Any) -> Tuple[str, str]:
    """下单应答 → ('accepted', 订单号) | ('refused', 原因) | ('unknown', 原因)。"""
    if status in (200, 202):
        result = body.get("result") if isinstance(body, dict) and isinstance(body.get("result"), dict) else body
        oid = str((result or {}).get("orderId") or "") if isinstance(result, dict) else ""
        if oid:
            return "accepted", oid
        return "unknown", f"HTTP {status}，应答里没有订单号；这张单可能已经下了"
    if status == 502 and _error_type(body).lower() == "transmission":
        return "refused", f"订单没送到撮合引擎（{error_text(body)}），没有下单"
    if status in REFUSED_STATUSES:
        return "refused", f"HTTP {status}：交易所在处理前拒绝，没有下单（{error_text(body)}）"
    return "unknown", f"HTTP {status}（{error_text(body)}）；结果不明，这张单可能已经下了"


def order_outcome(row: Dict[str, Any], req_qty: Decimal) -> Optional[Tuple[str, Decimal, Optional[float], str]]:
    """订单行 → (结局, 成交量, 成交均价, 说明)；还活着（ACK / OPEN …）返回 None。"""
    if row.get("tpslType"):
        return UNKNOWN, Decimal(0), None, "订单是止盈止损单，需要人工核对"
    status = str(row.get("status") or "").upper()
    original = _dec(row.get("originalSize")) or req_qty
    filled = _dec(row.get("filledSize"))
    if filled is None:
        remaining = _dec(row.get("remainingSize"))
        filled = (original - remaining) if remaining is not None else Decimal(0)
    if filled < 0:
        return UNKNOWN, Decimal(0), None, "成交量为负，回包不可信"
    avg = _dec(row.get("avgFillPrice"))
    avg_f = float(avg) if avg is not None and avg > 0 else None
    reason = _clean(row.get("rejectionReason") or "", 80)
    if status in LIVE:
        return None
    if status in ("LIQUIDATED", "ADL"):
        return UNKNOWN, filled, avg_f, f"订单状态 {status}（强平 / 自动减仓），需要人工核对"
    if filled > 0 and avg_f is None:
        return UNKNOWN, filled, None, f"{status}，有成交但没给均价"
    if status == "FILLED":
        if filled >= original:
            return FILLED, filled, avg_f, ""
        return PARTIAL, filled, avg_f, "只成交了一部分，其余被 IOC 撤掉"
    if status in ("CANCELED", "MARGIN_CANCELED", "EXPIRED"):
        if filled > 0:
            return PARTIAL, filled, avg_f, f"只成交了一部分（{status}）"
        return UNFILLED, Decimal(0), None, "限价内没有对手盘" if status == "CANCELED" else status
    if status in ("REJECTED", "ERROR"):
        if reason in ("IOC_CANCELED", "COULD_NOT_FILL", "EXPIRED", "POST_ONLY_WOULD_CROSS"):
            if filled > 0:
                return PARTIAL, filled, avg_f, "只成交了一部分，其余被交易所撤掉"
            if reason == "POST_ONLY_WOULD_CROSS":
                return UNFILLED, Decimal(0), None, "挂单会吃单（POST_ONLY_WOULD_CROSS），已作废"
            return UNFILLED, Decimal(0), None, "限价内没有对手盘"
        if filled > 0:
            return PARTIAL, filled, avg_f, f"成交一部分后被拒（{reason or status}）"
        return REJECTED, Decimal(0), None, f"交易所拒单：{reason or _clean(row.get('error') or status)}"
    return UNKNOWN, filled, avg_f, f"不认识的订单状态 {status}，不猜结局"


def trust_push(row: Dict[str, Any]) -> bool:
    """推送里能直接用的终态：全部成交、IOC/ALO 零成交作废、或零成交撤单确认。部分成交仍按订单号核对。"""
    status = str(row.get("status") or "").upper()
    filled = _dec(row.get("filledSize"))
    original = _dec(row.get("originalSize"))
    if status == "FILLED":
        return filled is not None and original is not None and filled == original and bool(row.get("avgFillPrice"))
    if status == "REJECTED" and str(row.get("rejectionReason") or "") in (
            "IOC_CANCELED", "COULD_NOT_FILL", "POST_ONLY_WOULD_CROSS"):
        return filled is not None and filled == 0
    if status == "CANCELED" and str(row.get("cancelReason") or "") != "MODIFY_CANCELED":
        return filled is not None and filled == 0
    return False


@dataclass
class _OrderWaiter:
    event: asyncio.Event = field(default_factory=asyncio.Event)
    terminal: Optional[Dict[str, Any]] = None
    partial: Optional[Dict[str, Any]] = None


class _OrderBook:
    """等终态 / 部分成交的单：客户单号 → _OrderWaiter。推送来了就唤醒等待者。"""

    def __init__(self) -> None:
        self._waiters: Dict[str, _OrderWaiter] = {}
        self._by_oid: Dict[str, str] = {}
        self.pushes = 0

    def expect(self, client_id: str) -> _OrderWaiter:
        waiter = _OrderWaiter()
        self._waiters[client_id] = waiter
        return waiter

    def bind(self, client_id: str, order_id: str) -> None:
        if client_id in self._waiters and order_id:
            self._by_oid[order_id] = client_id

    def done(self, client_id: str) -> None:
        self._waiters.pop(client_id, None)
        for oid in [o for o, c in self._by_oid.items() if c == client_id]:
            self._by_oid.pop(oid, None)

    def on_row(self, row: Dict[str, Any]) -> None:
        if not isinstance(row, dict):
            return
        cid = str(row.get("clientId") or "")
        if cid not in self._waiters:
            cid = self._by_oid.get(str(row.get("orderId") or ""), "")
        waiter = self._waiters.get(cid) if cid else None
        if waiter is None:
            return
        self.pushes += 1
        status = str(row.get("status") or "").upper()
        if status not in LIVE:
            if waiter.terminal is None:
                waiter.terminal = row
            waiter.event.set()
            return
        filled = _dec(row.get("filledSize"))
        if filled is not None and filled > 0:
            waiter.partial = row
            waiter.event.set()


class _SessionWs:
    """常驻会话模式 WebSocket：下单 + 自己的 orders 推送。断线自动重连（新的 session_id）。"""

    ROTATE_SEC = 45 * 60

    def __init__(self, url: str, address: str, account_index: int, orders: _OrderBook):
        sep = "&" if "?" in url else "?"
        self.url = f"{url}{sep}session=1&compression=0"
        self.address = address.lower()
        self.account_index = account_index
        self.orders = orders
        self.session_id: Optional[str] = None
        self.connected = False
        self.orders_ready = False
        self.connects = 0
        self.last_error = ""
        self._ws: Any = None
        self._seq = 0
        self._pending: Dict[int, asyncio.Future] = {}
        self._task: Optional[asyncio.Task] = None
        self._stop = False
        self._opened_at = 0.0

    def start(self) -> None:
        self._stop = False
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:  # noqa: BLE001
                pass
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        self._fail_all(ConnectionError("WS 已关闭"))

    def _fail_all(self, exc: Exception) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._pending.clear()

    async def _loop(self) -> None:
        failures = 0
        while not self._stop:
            try:
                async with websockets.connect(self.url, ping_interval=2, ping_timeout=4, max_size=None,
                                              open_timeout=10, close_timeout=2, compression=None) as ws:
                    self._ws = ws
                    self._seq = 0
                    self._opened_at = time.monotonic()
                    hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
                    sid = hello.get("session_id") if isinstance(hello, dict) else None
                    if not (hello.get("session_mode") is True and isinstance(sid, str) and S.SESSION_ID.match(sid)):
                        raise RuntimeError(f"握手没拿到会话号：{_clean(hello, 120)}")
                    self.session_id = sid
                    self.connected = True
                    self.connects += 1
                    failures = 0
                    await ws.send(json.dumps({"type": "subscribe", "channel": "orders", "id": self.address,
                                              "accountIndex": self.account_index, "snapshot": False}))
                    log.info("Arcus WS 会话模式下单通道已连上")
                    while not self._stop:
                        try:
                            text = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            text = None
                        if text is not None:
                            self._handle(text)
                        if (time.monotonic() - self._opened_at > self.ROTATE_SEC and not self._pending):
                            break                       # 定期换一条连接（官方建议 30~60 分钟），趁手上没有在途请求
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001
                self.last_error = f"{type(error).__name__}: {error}"[:160]
                log.debug("Arcus WS 断开（下单自动改走 REST）：%s", self.last_error)
            finally:
                self.connected = False
                self.orders_ready = False
                self.session_id = None
                self._ws = None
                self._fail_all(TimeoutError("WS 在等应答时断开"))
            if self._stop:
                break
            await asyncio.sleep(min(10.0, 0.5 * (2 ** min(failures, 4))))
            failures += 1

    def _handle(self, text: Any) -> None:
        if isinstance(text, (bytes, bytearray)):
            text = text.decode("utf-8", "replace")
        try:
            msg = json.loads(text)
        except ValueError:
            return
        if not isinstance(msg, dict):
            return
        req_id = msg.get("id")
        if isinstance(req_id, int) and req_id in self._pending:
            fut = self._pending.pop(req_id)
            if not fut.done():
                fut.set_result(msg)
            return
        kind = msg.get("type")
        channel = msg.get("channel")
        if channel == "orders":
            acct_idx = msg.get("accountIndex")
            if acct_idx is not None and int(acct_idx) != self.account_index:
                return
            if kind == "subscribed":
                self.orders_ready = True
            contents = msg.get("contents")
            rows = contents if isinstance(contents, list) else \
                (contents.get("orders") if isinstance(contents, dict) and isinstance(contents.get("orders"), list)
                 else [contents])
            for row in rows or []:
                self.orders.on_row(row)
        elif kind == "error":
            self.last_error = _clean(msg.get("message"), 160)
            log.warning("Arcus WS 报错：%s", self.last_error)

    async def post(self, build: Any, timeout: float) -> Tuple[int, Any, float]:
        """build(session_id) -> (请求类型, payload, 时间戳, 签名)。签名和写出之间不让出事件循环。

        写出之前失败抛 _NotSent（可以安全改走 REST）；写出之后超时 / 断线抛 TimeoutError（结果不明）。
        """
        ws, sid = self._ws, self.session_id
        if not self.connected or ws is None or not sid:
            raise _NotSent("WS 没连上")
        started = time.perf_counter()
        kind, payload, ts, signature, api_key = build(sid)
        self._seq += 1
        req_id = self._seq
        frame = json.dumps({"type": "post", "id": req_id, "request": {
            "type": kind, "payload": payload, "apiKey": api_key, "timestamp": str(ts), "signature": signature}},
            separators=(",", ":"))
        fut = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        try:
            await ws.send(frame)
        except Exception as error:  # noqa: BLE001
            self._pending.pop(req_id, None)
            raise _NotSent(f"WS 写入失败：{type(error).__name__}") from error
        send_ms = (time.perf_counter() - started) * 1000
        try:
            msg = await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            self._pending.pop(req_id, None)
            raise TimeoutError("WS 应答超时")
        status = msg.get("status")
        return (int(status) if isinstance(status, (int, float)) else 502), msg, send_ms


class ArcusBroker(Broker):
    venue = HL
    live = True

    def __init__(self, cfg: ArcusConfig, pairs: Dict[str, Pair], *, rest_url: str = ARCUS_REST_URL,
                 ws_url: str = ARCUS_WS_URL, timeout_sec: float = 8.0, keepalive_sec: float = 20.0,
                 resolve_sec: float = 8.0, poll_after_sec: float = 0.25, poll_every_sec: float = 0.25):
        self.cfg = cfg
        self.pairs = pairs
        self.rest_url = rest_url.rstrip("/")
        self.ws_url = ws_url
        self.timeout_sec = timeout_sec
        self.timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self.keepalive_sec = keepalive_sec
        self.resolve_sec = resolve_sec
        self.poll_after_sec = poll_after_sec
        self.poll_every_sec = poll_every_sec
        self.address = (cfg.address or "").lower()
        self.account_index = int(cfg.account_index or 0)
        self.by_market = {p.hl.market_id: s for s, p in pairs.items()}
        self.signer: Optional[S.ArcusSigner] = None
        self.clock = S.NanoClock()
        self.clock_rtt_ms: Optional[float] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._order_session: Optional[aiohttp.ClientSession] = None
        self._orders = _OrderBook()
        self._ws: Optional[_SessionWs] = None
        self._prepared: Dict[str, int] = {}
        self._keepalive: Optional[asyncio.Task] = None
        self.stats = {"orders": 0, "ws_orders": 0, "rest_orders": 0, "push_confirms": 0, "poll_confirms": 0,
                      "maker_orders": 0, "maker_fills": 0, "maker_cancels": 0, "maker_cross_rejects": 0,
                      "unknown": 0, "last_error": ""}

    # ---------------------------------------------------------------- 连接
    async def start(self) -> None:
        if not self.cfg.complete:
            raise BrokerError("Arcus 账户地址 / API Signing Key 没填")
        if not S.ADDRESS.match(self.address):
            raise BrokerError("Arcus 账户地址要是 0x 开头的 42 位地址")
        try:
            self.signer = S.ArcusSigner(self.cfg.api_signing_key)
        except ValueError as error:
            raise BrokerError(str(error))
        self._session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=8, keepalive_timeout=75))
        self._order_session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=2, keepalive_timeout=75))
        try:
            await self._sync_clock()
            await self._check_key()
            await self._check_account()
            await self._self_test()
        except BaseException:
            await self.stop()
            raise
        if self.cfg.use_ws_order:
            self._ws = _SessionWs(self.ws_url, self.address, self.account_index, self._orders)
            self._ws.start()
        if self.keepalive_sec > 0:
            self._keepalive = asyncio.create_task(self._keep_warm())

    def set_ws_order_enabled(self, enabled: bool) -> None:
        self.cfg.use_ws_order = bool(enabled)
        if enabled and self.signer is not None:
            if self._ws is None:
                self._ws = _SessionWs(self.ws_url, self.address, self.account_index, self._orders)
            self._ws.start()
        elif not enabled and self._ws is not None:
            ws, self._ws = self._ws, None
            asyncio.ensure_future(ws.stop())

    async def stop(self) -> None:
        if self._keepalive:
            self._keepalive.cancel()
            self._keepalive = None
        if self._ws is not None:
            await self._ws.stop()
            self._ws = None
        for session in (self._session, self._order_session):
            if session:
                await session.close()
        self._session = self._order_session = None

    async def _get(self, path: str, params: Optional[Dict[str, str]] = None,
                   session: Optional[aiohttp.ClientSession] = None) -> Tuple[int, Any]:
        sess = session or self._session
        assert sess is not None
        async with sess.get(f"{self.rest_url}{path}", params=params, timeout=self.timeout) as resp:
            text = await resp.text()
            try:
                body = json.loads(text) if text else None
            except ValueError:
                body = text
            return resp.status, body

    def _acct(self, **extra: Any) -> Dict[str, str]:
        out = {"address": self.address, "accountIndex": str(self.account_index)}
        out.update({k: str(v) for k, v in extra.items()})
        return out

    async def _sync_clock(self) -> None:
        best: Optional[Tuple[float, int]] = None
        for _ in range(3):
            t0 = time.time_ns()
            try:
                status, body = await self._get("/v1/time", session=self._order_session)
            except (aiohttp.ClientError, asyncio.TimeoutError) as error:
                raise BrokerError(f"连不上 Arcus（{type(error).__name__}）")
            t1 = time.time_ns()
            server = body.get("timeNs") if isinstance(body, dict) else None
            if status != 200 or not isinstance(server, (int, float, str)):
                continue
            rtt = (t1 - t0) / 1e6
            offset = int(server) - (t0 + t1) // 2
            if best is None or rtt < best[0]:
                best = (rtt, offset)
        if best is None:
            raise BrokerError("读不到 Arcus 服务器时间（/v1/time）")
        self.clock_rtt_ms, self.clock.offset_ns = round(best[0], 1), best[1]

    async def _check_key(self) -> None:
        assert self.signer is not None
        status, body = await self._get("/v1/apiKeys", {"address": self.address})
        if status != 200 or not isinstance(body, dict):
            raise BrokerError(f"读不到这个地址的 API key 列表（HTTP {status}）")
        rows = body.get("apiKeys") or []
        pub = self.signer.public_hex.lower()
        mine = [r for r in rows if isinstance(r, dict) and str(r.get("apiKey") or "").lower() == pub]
        if not mine:
            pasted_pub = any(str(r.get("apiKey") or "").lower() == S._clean_hex(self.cfg.api_signing_key).lower()
                             for r in rows if isinstance(r, dict))
            if pasted_pub:
                raise BrokerError("填成了公钥（网页上的「API Key」）。要填生成 key 时只显示一次的「API Signing Key」")
            if not rows:
                raise BrokerError("这个地址在 Arcus 主网上没有任何 API key：地址要填生成 key 时连接的那个钱包地址")
            raise BrokerError(f"这个地址名下有 {len(rows)} 把 API key，但没有你填的这一把（确认没填错、没被撤销）")
        row = mine[0]
        state = str(row.get("status") or "").upper()
        if state and state not in ("ACTIVE", "ENABLED", "VALID"):
            raise BrokerError(f"这把 API key 的状态是 {state}，不能下单")
        if row.get("allSubaccounts") is False and row.get("accountIndex") is not None \
                and int(row["accountIndex"]) != self.account_index:
            raise BrokerError(f"这把 API key 只授权了子账户 {row['accountIndex']}，你填的是 {self.account_index}")

    async def _check_account(self) -> None:
        status, body = await self._get("/v1/account", self._acct())
        if status == 403:
            raise BrokerError(f"Arcus 拒绝访问（{error_text(body) or '地址不在永续白名单'}）：永续目前是白名单内测")
        if status == 404:
            raise BrokerError(f"Arcus 子账户 {self.account_index} 还没有入金（查无账户）")
        if status != 200:
            raise BrokerError(f"读 Arcus 账户失败（HTTP {status}：{error_text(body)}）")

    async def _self_test(self) -> None:
        """按一个从没用过的客户单号撤单：只验签名，不改变任何状态。"""
        assert self.signer is not None
        if not self.pairs:
            return
        market_id = next(iter(self.pairs.values())).hl.market_id
        client_id = "st" + secrets.token_hex(8)
        ts = self.clock.next()
        message = S.cancel_message(address=self.address, account_index=self.account_index, ct=ts,
                                   market_id=market_id, client_id=client_id)
        body = {"accountIndex": self.account_index, "address": self.address, "clientId": client_id,
                "kind": "clientId", "marketId": market_id, "timestamp": ts}
        status, reply = await self._post_signed("/v1/cancelOrder", body, ts, self.signer.sign(message))
        if 200 <= status <= 299 or status == 404:
            return
        if status == 401:
            raise BrokerError(f"签名自检没通过（{error_text(reply) or 'invalid signature'}）：API Signing Key 填错了，"
                              "或者服务器时钟偏差太大")
        raise BrokerError(f"签名自检没通过（HTTP {status}：{error_text(reply)}）")

    async def _post_signed(self, path: str, body: Dict[str, Any], ts: int, signature: str,
                           session: Optional[aiohttp.ClientSession] = None) -> Tuple[int, Any]:
        assert self.signer is not None
        sess = session or self._session
        assert sess is not None
        headers = {"Content-Type": "application/json", "X-API-Key": self.signer.public_hex,
                   "X-Timestamp": str(ts), "X-Signature": signature}
        async with sess.post(f"{self.rest_url}{path}", params={"address": self.address},
                             data=json.dumps(body, separators=(",", ":")), headers=headers,
                             timeout=self.timeout) as resp:
            try:
                text = await resp.text()
            except (aiohttp.ClientError, asyncio.TimeoutError, UnicodeDecodeError):
                text = ""
            try:
                parsed = json.loads(text) if text else None
            except ValueError:
                parsed = text
            return resp.status, parsed

    async def _keep_warm(self) -> None:
        while True:
            await asyncio.sleep(self.keepalive_sec)
            try:
                t0 = time.time_ns()
                status, body = await self._get("/v1/time", session=self._order_session)
                t1 = time.time_ns()
                server = body.get("timeNs") if isinstance(body, dict) else None
                rtt = (t1 - t0) / 1e6
                if status == 200 and server is not None and (self.clock_rtt_ms is None or rtt <= self.clock_rtt_ms * 2):
                    self.clock.offset_ns = int(server) - (t0 + t1) // 2
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001
                log.debug("Arcus 保活失败：%s", error)

    # ---------------------------------------------------------------- 下单与撤单
    def _order_body(self, pair: Pair, client_id: str, is_buy: bool, price: Decimal, size: Decimal,
                    reduce_only: bool, ts: int, good_til_us: int, tif: str = "IOC") -> Dict[str, Any]:
        return {"accountIndex": self.account_index, "address": self.address, "clientId": client_id,
                "goodTilTime": str(good_til_us), "marketId": pair.hl.market_id,
                "orderSide": "BUY" if is_buy else "SELL", "orderType": "LIMIT", "price": fmt_decimal(price),
                "quantity": fmt_decimal(size), "reduceOnly": bool(reduce_only), "timeInForce": tif,
                "timestamp": ts}

    async def _send_place(self, pair: Pair, client_id: str, is_buy: bool, price: Decimal, size: Decimal,
                          reduce_only: bool, tif: str = "IOC") -> Tuple[int, Any, float, str]:
        assert self.signer is not None
        signer = self.signer
        p_ticks, q_quanta = ar_ticks(price, pair.hl), ar_quanta(size, pair.hl)

        def build(sid: Optional[str]) -> Tuple[str, Dict[str, Any], int, str, str]:
            ts = self.clock.next()
            good_til = ts // 1000 + GOOD_TIL_US
            message = S.place_message(address=self.address, account_index=self.account_index, client_id=client_id,
                                      ct=ts, good_til_us=good_til, market_id=pair.hl.market_id,
                                      price_ticks=p_ticks, qty_quanta=q_quanta, reduce_only=reduce_only,
                                      is_buy=is_buy, tif=tif, session_id=sid)
            body = self._order_body(pair, client_id, is_buy, price, size, reduce_only, ts, good_til, tif=tif)
            return "placeOrder", body, ts, signer.sign(message), signer.public_hex

        ws = self._ws
        if self.cfg.use_ws_order and ws is not None and ws.connected:
            try:
                status, msg, send_ms = await ws.post(build, self.timeout_sec)
                self.stats["ws_orders"] += 1
                return status, msg, send_ms, "ws"
            except _NotSent:
                pass                                   # 没写出去：改走 REST（新时间戳、新签名，同一个客户单号）
        started = time.perf_counter()
        _, body, ts, signature, _ = build(None)
        assert self._order_session is not None
        self.stats["rest_orders"] += 1
        send_ms = (time.perf_counter() - started) * 1000
        try:
            status, reply = await self._post_signed("/v1/placeOrder", body, ts, signature, session=self._order_session)
        except aiohttp.ClientConnectorError as error:
            raise _NotSent(f"连不上 Arcus：{_clean(error, 100)}") from error
        return status, reply, send_ms, "rest"

    async def _send_cancel(self, pair: Pair, *, order_id: str = "", client_id: str = "",
                           prefer_ws: bool = True) -> Tuple[int, Any, str]:
        """发送撤单请求（幂等，重复撤同一个单号安全）。WS 会话模式优先，失败自动回退 REST。"""
        if self.signer is None or (not order_id and not client_id):
            return 0, None, "none"
        signer = self.signer
        market_id = pair.hl.market_id

        def build(sid: Optional[str]) -> Tuple[str, Dict[str, Any], int, str, str]:
            ts = self.clock.next()
            if order_id:
                message = S.cancel_message(address=self.address, account_index=self.account_index, ct=ts,
                                           market_id=market_id, order_id=order_id, session_id=sid)
                body = {"accountIndex": self.account_index, "address": self.address, "kind": "orderId",
                        "marketId": market_id, "orderId": order_id, "timestamp": ts}
            else:
                message = S.cancel_message(address=self.address, account_index=self.account_index, ct=ts,
                                           market_id=market_id, client_id=client_id, session_id=sid)
                body = {"accountIndex": self.account_index, "address": self.address, "clientId": client_id,
                        "kind": "clientId", "marketId": market_id, "timestamp": ts}
            return "cancelOrder", body, ts, signer.sign(message), signer.public_hex

        ws = self._ws
        if prefer_ws and self.cfg.use_ws_order and ws is not None and ws.connected:
            try:
                status, msg, _ = await ws.post(build, min(self.timeout_sec, 4.0))
                return status, msg, "ws"
            except Exception as error:  # noqa: BLE001
                log.debug("Arcus WS 撤单失败，改走 REST：%s", error)
        try:
            _, body, ts, signature, _ = build(None)
            status, reply = await self._post_signed("/v1/cancelOrder", body, ts, signature,
                                                    session=self._order_session)
            return status, reply, "rest"
        except Exception as error:  # noqa: BLE001
            log.warning("Arcus REST 撤单失败：%s", error)
            return 0, None, "err"

    def _validate_order(self, pair: Pair, is_buy: bool, qty: Decimal, limit_px: Decimal,
                        reduce_only: bool) -> Tuple[Decimal, Decimal]:
        if self.signer is None:
            raise ValueError("Arcus 没连上")
        market = pair.hl
        size = ar_size(qty, market)
        if size <= 0 or (reduce_only and size != qty):
            raise ValueError("数量按 stepSize 取整后为 0，或只减仓数量有零头")
        price = ar_clamp_bounds(ar_price(limit_px, market, is_buy), market, is_buy)
        if not reduce_only:
            if size < market.min_size:
                raise ValueError(f"数量 {size} 小于最小下单量 {market.min_size}")
            if size * price < market.min_notional:
                raise ValueError(f"名义 {size * price:.2f} 小于最小 {market.min_notional} 美元")
        if market.max_size is not None and size > market.max_size:
            raise ValueError(f"数量 {size} 超过单笔上限 {market.max_size}")
        return size, price

    async def place_ioc(self, pair: Pair, is_buy: bool, qty: Decimal, limit_px: Decimal,
                        reduce_only: bool) -> LegResult:
        started = time.perf_counter()
        result = LegResult(venue=HL, status=REJECTED, is_buy=is_buy, req_qty=qty, limit_px=limit_px,
                           reduce_only=reduce_only, sent_wall_ms=int(time.time() * 1000))
        try:
            size, price = self._validate_order(pair, is_buy, qty, limit_px, reduce_only)
        except (ValueError, ArithmeticError) as error:
            result.detail = f"没有发单：{error}"
            result.done_ms = (time.perf_counter() - started) * 1000
            return result
        result.req_qty, result.limit_px = size, price
        client_id = "ra" + secrets.token_hex(8)
        result.order_id = client_id
        waiter = self._orders.expect(client_id)
        self.stats["orders"] += 1
        try:
            try:
                status, body, send_ms, via = await self._send_place(pair, client_id, is_buy, price, size, reduce_only)
                result.send_ms = send_ms
            except _NotSent as error:
                result.detail = f"没有发单：{error}"
                return result
            except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError) as error:
                result.status = UNKNOWN
                result.detail = f"请求发出后出错（{type(error).__name__}），结果不明"
                await self._resolve_by_client(pair, result, client_id)
                return result
            kind, value = classify_place(status, body)
            if kind == "refused":
                result.detail = value
                return result
            if kind == "unknown":
                result.status = UNKNOWN
                result.detail = value
                await self._resolve_by_client(pair, result, client_id)
                return result
            result.order_id = value
            self._orders.bind(client_id, value)
            early = body.get("result") if isinstance(body, dict) and isinstance(body.get("result"), dict) else body
            if isinstance(early, dict) and early.get("filledSize") is not None and trust_push(
                    {**early, "originalSize": early.get("originalSize") or fmt_decimal(size)}):
                row = {**early, "originalSize": early.get("originalSize") or fmt_decimal(size)}
                self._apply_row(pair, result, row, size)
                return result
            await self._await_terminal(pair, result, waiter, value, size)
            return result
        finally:
            self._orders.done(client_id)
            if result.status == UNKNOWN:
                self.stats["unknown"] += 1
            if result.status in (REJECTED, UNKNOWN):
                self.stats["last_error"] = result.detail
            result.done_ms = (time.perf_counter() - started) * 1000

    async def place_maker(self, pair: Pair, is_buy: bool, qty: Decimal, limit_px: Decimal, reduce_only: bool,
                          timeout_ms: int = 3000, should_cancel: Optional[Callable[[], str]] = None,
                          wake_event: Optional[asyncio.Event] = None) -> LegResult:
        """Arcus Post-Only（ALO）0 费率挂单：跳过吃单限速、等成交或防逆向撤单，一定等到终态才返回。"""
        started = time.perf_counter()
        result = LegResult(venue=HL, status=REJECTED, is_buy=is_buy, req_qty=qty, limit_px=limit_px,
                           reduce_only=reduce_only, sent_wall_ms=int(time.time() * 1000))
        try:
            size, price = self._validate_order(pair, is_buy, qty, limit_px, reduce_only)
        except (ValueError, ArithmeticError) as error:
            result.detail = f"没有发单：{error}"
            result.done_ms = (time.perf_counter() - started) * 1000
            return result
        result.req_qty, result.limit_px = size, price
        client_id = "rm" + secrets.token_hex(8)
        result.order_id = client_id
        waiter = self._orders.expect(client_id)
        self.stats["orders"] += 1
        self.stats["maker_orders"] += 1
        try:
            try:
                status, body, send_ms, _ = await self._send_place(
                    pair, client_id, is_buy, price, size, reduce_only, tif="ALO")
                result.send_ms = send_ms
            except _NotSent as error:
                result.detail = f"没有发单：{error}"
                return result
            except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError) as error:
                result.status = UNKNOWN
                result.detail = f"挂单请求发出后出错（{type(error).__name__}），立即尝试撤单并核实"
                await self._send_cancel(pair, client_id=client_id)
                await self._resolve_by_client(pair, result, client_id, cancel_if_live=True)
                return result
            kind, value = classify_place(status, body)
            if kind == "refused":
                if "POST_ONLY_WOULD_CROSS" in value.upper():
                    result.status = UNFILLED
                    result.detail = "挂单会吃单（POST_ONLY_WOULD_CROSS），已作废"
                    self.stats["maker_cross_rejects"] += 1
                else:
                    result.detail = value
                return result
            if kind == "unknown":
                result.status = UNKNOWN
                result.detail = value
                await self._send_cancel(pair, client_id=client_id)
                await self._resolve_by_client(pair, result, client_id, cancel_if_live=True)
                return result
            order_id = value
            result.order_id = order_id
            self._orders.bind(client_id, order_id)
            early = body.get("result") if isinstance(body, dict) and isinstance(body.get("result"), dict) else body
            if isinstance(early, dict) and early.get("filledSize") is not None and trust_push(
                    {**early, "originalSize": early.get("originalSize") or fmt_decimal(size)}):
                row = {**early, "originalSize": early.get("originalSize") or fmt_decimal(size)}
                self._apply_row(pair, result, row, size)
                if result.status == UNFILLED and "POST_ONLY_WOULD_CROSS" in result.detail:
                    self.stats["maker_cross_rejects"] += 1
                return result
            await self._manage_maker(pair, result, waiter, order_id, size, timeout_ms, should_cancel, wake_event)
            return result
        finally:
            self._orders.done(client_id)
            if result.status in (FILLED, PARTIAL):
                self.stats["maker_fills"] += 1
            if result.status == UNKNOWN:
                self.stats["unknown"] += 1
            if result.status in (REJECTED, UNKNOWN):
                self.stats["last_error"] = result.detail
            result.done_ms = (time.perf_counter() - started) * 1000

    async def _wait_signal(self, waiter: _OrderWaiter, wake_event: Optional[asyncio.Event], timeout: float) -> None:
        if timeout <= 0:
            return
        if wake_event is None:
            try:
                await asyncio.wait_for(waiter.event.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass
            return
        t1 = asyncio.create_task(waiter.event.wait())
        t2 = asyncio.create_task(wake_event.wait())
        try:
            _, pending = await asyncio.wait((t1, t2), timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        except BaseException:
            for task in (t1, t2):
                if not task.done():
                    task.cancel()
            raise

    async def _manage_maker(self, pair: Pair, result: LegResult, waiter: _OrderWaiter, order_id: str, size: Decimal,
                            timeout_ms: int, should_cancel: Optional[Callable[[], str]],
                            wake_event: Optional[asyncio.Event]) -> None:
        loop = asyncio.get_running_loop()
        rest_deadline = loop.time() + max(0.05, timeout_ms / 1000.0)
        push_ok = self._ws is not None and self._ws.orders_ready
        next_poll = loop.time() + (1.5 if push_ok else 0.25)
        cancel_reason = ""
        while True:
            waiter.event.clear()
            if wake_event is not None:
                wake_event.clear()
            if waiter.terminal is not None:
                row = waiter.terminal
                if trust_push(row) and self._apply_row(pair, result, row, size):
                    self.stats["push_confirms"] += 1
                    if result.status == UNFILLED and "POST_ONLY_WOULD_CROSS" in result.detail:
                        self.stats["maker_cross_rejects"] += 1
                    return
                await self._await_terminal(pair, result, waiter, order_id, size)
                return
            if waiter.partial is not None:
                cancel_reason = "部分成交，立即撤剩余锁定对冲量"
                break
            if should_cancel is not None:
                why = should_cancel()
                if why:
                    cancel_reason = why
                    break
            now = loop.time()
            if now >= rest_deadline:
                cancel_reason = "挂单超时"
                break
            if now >= next_poll:
                try:
                    row = await self._fetch_order(order_id)
                except (aiohttp.ClientError, asyncio.TimeoutError, BrokerError):
                    row = None
                if row is not None:
                    if self._apply_row(pair, result, row, size):
                        self.stats["poll_confirms"] += 1
                        if result.status == UNFILLED and "POST_ONLY_WOULD_CROSS" in result.detail:
                            self.stats["maker_cross_rejects"] += 1
                        return
                    filled = _dec(row.get("filledSize"))
                    if filled is not None and filled > 0:
                        cancel_reason = "部分成交，立即撤剩余锁定对冲量"
                        break
                push_ok = self._ws is not None and self._ws.orders_ready
                next_poll = loop.time() + (1.5 if push_ok else 0.25)
            wait = min(0.03, max(0.0, rest_deadline - loop.time()), max(0.0, next_poll - loop.time()))
            await self._wait_signal(waiter, wake_event, wait)

        # ---- 主动撤单并严格等到终态（绝不留悬空挂单）----
        self.stats["maker_cancels"] += 1
        await self._send_cancel(pair, order_id=order_id, prefer_ws=True)
        deadline = loop.time() + self.resolve_sec
        retry_at = [loop.time() + 0.6, loop.time() + 1.6, loop.time() + 3.0]
        next_poll = loop.time() + (0.20 if (self._ws and self._ws.orders_ready) else 0.08)
        pushed = False
        while True:
            waiter.event.clear()
            now = loop.time()
            if waiter.terminal is not None and not pushed:
                pushed = True
                row = waiter.terminal
                if trust_push(row) and self._apply_row(pair, result, row, size):
                    self.stats["push_confirms"] += 1
                    if result.status == UNFILLED:
                        result.detail = f"挂单已撤（{cancel_reason}）"
                    return
                next_poll = now
            if retry_at and now >= retry_at[0]:
                retry_at.pop(0)
                await self._send_cancel(pair, order_id=order_id, prefer_ws=False)
            wait = min(next_poll, deadline) - now
            if wait > 0:
                if waiter.terminal is None:
                    try:
                        await asyncio.wait_for(waiter.event.wait(), timeout=wait)
                        continue
                    except asyncio.TimeoutError:
                        pass
                else:
                    await asyncio.sleep(wait)
            if loop.time() >= deadline:
                break
            try:
                row = await self._fetch_order(order_id)
            except (aiohttp.ClientError, asyncio.TimeoutError, BrokerError):
                row = None
            if row is not None and self._apply_row(pair, result, row, size):
                self.stats["poll_confirms"] += 1
                if result.status == UNFILLED:
                    result.detail = f"挂单已撤（{cancel_reason}）"
                return
            next_poll = loop.time() + self.poll_every_sec
        result.status = UNKNOWN
        result.detail = f"挂单 {order_id} 撤单（{cancel_reason}）后 {self.resolve_sec:.0f} 秒仍未确认终态，请立即到 Arcus 检查是否有未撤挂单"

    def _apply_row(self, pair: Pair, result: LegResult, row: Dict[str, Any], size: Decimal) -> bool:
        mid = row.get("marketId")
        if mid is not None and int(mid) != pair.hl.market_id:
            return False
        outcome = order_outcome(row, size)
        if outcome is None:
            return False
        result.status, result.filled_qty, result.avg_px, result.detail = outcome
        if result.filled_qty > size:
            result.status, result.detail = UNKNOWN, f"成交量 {result.filled_qty} 比下单量 {size} 还多，需要人工核对"
        return True

    async def _fetch_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        status, body = await self._get(f"/v1/order/{order_id}", self._acct())
        if status == 404:
            return None
        if status != 200 or not isinstance(body, dict):
            raise BrokerError(f"查订单 HTTP {status}")
        row = body.get("order") if isinstance(body.get("order"), dict) else body
        return row if str(row.get("orderId") or "") == order_id else None

    async def _await_terminal(self, pair: Pair, result: LegResult, waiter: _OrderWaiter, order_id: str,
                              size: Decimal) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.resolve_sec
        push_ok = self._ws is not None and self._ws.orders_ready
        next_poll = loop.time() + (self.poll_after_sec if push_ok else 0.08)
        pushed = False
        while True:
            waiter.event.clear()
            now = loop.time()
            if waiter.terminal is not None and not pushed:
                pushed = True
                row = waiter.terminal
                if trust_push(row) and self._apply_row(pair, result, row, size):
                    self.stats["push_confirms"] += 1
                    return
                next_poll = now                      # 推送里是别的终态：马上按订单号核对
            wait = min(next_poll, deadline) - now
            if wait > 0:
                if waiter.terminal is None:
                    try:
                        await asyncio.wait_for(waiter.event.wait(), timeout=wait)
                        continue
                    except asyncio.TimeoutError:
                        pass
                else:
                    await asyncio.sleep(wait)
            if loop.time() >= deadline:
                break
            try:
                row = await self._fetch_order(order_id)
            except (aiohttp.ClientError, asyncio.TimeoutError, BrokerError):
                row = None
            if row is not None and self._apply_row(pair, result, row, size):
                self.stats["poll_confirms"] += 1
                return
            next_poll = loop.time() + self.poll_every_sec
        result.status = UNKNOWN
        result.detail = f"订单 {order_id} 已受理，{self.resolve_sec:.0f} 秒内没查到终态，结果不明"

    async def _resolve_by_client(self, pair: Pair, result: LegResult, client_id: str,
                                 cancel_if_live: bool = False) -> None:
        """结果不明：只读地按客户单号在订单历史里找。找到终态就按它；ALO 若仍活着则立刻撤单；找不到保持不明。"""
        for attempt in range(5):
            await asyncio.sleep(0.6 + 0.4 * attempt)
            try:
                status, body = await self._get("/v1/orders", self._acct(market=pair.hl.market_id, limit=200))
            except (aiohttp.ClientError, asyncio.TimeoutError):
                continue
            rows = body.get("orders") if isinstance(body, dict) else None
            mine = [r for r in rows or [] if isinstance(r, dict) and str(r.get("clientId") or "") == client_id]
            if status != 200 or not mine:
                continue
            row = mine[0]
            oid = str(row.get("orderId") or result.order_id)
            result.order_id = oid
            if self._apply_row(pair, result, row, result.req_qty):
                result.detail = f"下单应答不明，按订单历史核实：{result.status} 成交 {result.filled_qty}" + \
                    (f"（{result.detail}）" if result.detail else "")
                return
            if cancel_if_live and oid:
                await self._send_cancel(pair, order_id=oid, prefer_ws=False)
        result.detail += "；之后几秒的订单历史里没找到终态（不能确定，需人工核对）"

    async def actual_fees(self, legs: List[LegResult]) -> None:
        mine = [l for l in legs if l.venue == HL and l.filled_qty > 0 and l.fee_usd is None and l.order_id]
        if not mine:
            return
        start_us = (min(l.sent_wall_ms for l in mine) - 5_000) * 1000
        for attempt in range(3):
            params = self._acct(**{"from": start_us, "limit": 200})
            rows: List[Dict[str, Any]] = []
            try:
                status, body = await self._get("/v1/fills", params)
                if status == 200 and isinstance(body, dict):
                    rows = [r for r in body.get("fills") or [] if isinstance(r, dict)]
            except (aiohttp.ClientError, asyncio.TimeoutError):
                rows = []
            for leg in mine:
                if leg.fee_usd is not None:
                    continue
                hit = [r for r in rows if str(r.get("orderId") or "") == leg.order_id]
                try:
                    size = sum((Decimal(str(r["size"])) for r in hit), Decimal(0))
                    fee = sum(float(r.get("fee") or 0) for r in hit)
                except (KeyError, ArithmeticError, ValueError):
                    continue
                if hit and size >= leg.filled_qty:
                    leg.fee_usd = fee
            if all(l.fee_usd is not None for l in mine):
                return
            await asyncio.sleep(1.0 + attempt)

    # ---------------------------------------------------------------- 杠杆（逐仓 + 整数杠杆）
    async def prepare(self, pair: Pair, leverage: int) -> None:
        assert self.signer is not None
        want = max(1, min(int(leverage), pair.hl.max_leverage))
        if self._prepared.get(pair.symbol) == want:
            return
        market_id = pair.hl.market_id

        async def matches() -> bool:
            status, body = await self._get("/v1/leverages", self._acct(market=market_id))
            rows = body.get("leverages") if isinstance(body, dict) else None
            for row in rows or []:
                if isinstance(row, dict) and int(row.get("marketId", -1)) == market_id:
                    try:
                        return int(Decimal(str(row.get("leverage")))) == want and bool(row.get("isolated"))
                    except (ArithmeticError, ValueError, TypeError):
                        return False
            return False

        try:
            if await matches():
                self._prepared[pair.symbol] = want
                return
            ts = self.clock.next()
            body = {"accountIndex": self.account_index, "address": self.address, "isolated": True,
                    "leverage": want, "marketId": market_id}
            status, reply = await self._post_signed("/v1/setLeverage", body, ts,
                                                    self.signer.sign(S.legacy_message(ts, "setLeverage", body)))
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise BrokerError(f"Arcus {pair.symbol} 设杠杆时网络出错：{type(error).__name__}")
        if not (200 <= status <= 299):
            raise BrokerError(f"Arcus {pair.symbol} 设 {want}x 逐仓被拒（HTTP {status}：{error_text(reply)}）")
        for _ in range(6):
            await asyncio.sleep(0.25)
            try:
                if await matches():
                    self._prepared[pair.symbol] = want
                    return
            except (aiohttp.ClientError, asyncio.TimeoutError):
                continue
        raise BrokerError(f"Arcus {pair.symbol} 的杠杆 / 逐仓读回没确认，这次不下单")

    # ---------------------------------------------------------------- 账户
    async def positions(self) -> Dict[str, VenuePosition]:
        status, body = await self._get("/v1/positions", self._acct())
        if status != 200 or not isinstance(body, dict):
            raise BrokerError(f"读 Arcus 持仓失败（HTTP {status}）")
        raw = body.get("positions") or {}
        rows = list(raw.values()) if isinstance(raw, dict) else list(raw)
        out: Dict[str, VenuePosition] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                symbol = self.by_market.get(int(row.get("marketId")))
            except (TypeError, ValueError):
                continue
            if symbol is None:
                continue
            qty = _dec(row.get("size")) or Decimal(0)
            if qty == 0:
                continue
            out[symbol] = VenuePosition(qty=qty, entry_px=float(row.get("averageEntryPrice") or 0),
                                        info={"leverage": row.get("leverage"), "margin_mode": row.get("marginMode"),
                                              "liquidation_px": row.get("liquidationPrice"),
                                              "margin_used": row.get("marginUsed")})
        return out

    async def balance(self) -> Dict[str, Any]:
        status, body = await self._get("/v1/account", self._acct())
        if status != 200 or not isinstance(body, dict):
            raise BrokerError(f"读 Arcus 余额失败（HTTP {status}）")
        acct = body.get("account") if isinstance(body.get("account"), dict) else body
        free = _dec(acct.get("freeCollateral"))
        equity = None
        for key in ("equity", "accountValue", "totalEquity", "totalCollateral", "collateral", "crossEquity"):
            equity = _dec(acct.get(key))
            if equity is not None:
                break
        out: Dict[str, Any] = {"account": self.address, "account_index": self.account_index,
                               "note": f"子账户 {self.account_index}"}
        if free is not None:
            out["usdc_available"] = float(free)
            out["usdc_total"] = float(equity if equity is not None else free)
        return out

    def why_not_ready(self) -> str:
        if self.signer is None:
            return "Arcus 没连上"
        return ""

    def health(self) -> Dict[str, Any]:
        ws = self._ws
        return {
            "mode": "live", "account": self.address, "account_index": self.account_index,
            "api_key": (self.signer.public_hex[:10] + "…") if self.signer else "",
            "ws_order_enabled": bool(self.cfg.use_ws_order),
            "ws_order_connected": bool(ws and ws.connected),
            "orders_push": bool(ws and ws.orders_ready),
            "ws_connects": ws.connects if ws else 0,
            "clock_rtt_ms": self.clock_rtt_ms,
            "clock_offset_ms": round(self.clock.offset_ns / 1e6, 1),
            **self.stats,
        }
