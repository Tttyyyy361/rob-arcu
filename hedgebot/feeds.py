"""两家的行情 WebSocket（都只用 WS 推送，不走 REST 轮询）。

Lighter RH  wss://api.rh.lighter.xyz/stream（支持自定义专线 URL）
  - 订阅 `order_book/{market_id}`：先给整本快照（subscribed/order_book），之后约 50ms 一批增量
    （update/order_book，size=0 删档）。连续性：本条 begin_nonce 必须等于上一条 nonce，对不上就重订这个市场。
  - 消息自带 `timestamp`（毫秒）。2 分钟内必须发一帧：定时发 {"type":"ping"}。

Arcus  wss://api.arcus.xyz/v1/ws（不压缩）
  - 订阅 `l2OrderbookUpdates`（事件驱动的逐笔增量，盘口一变就推；不是 200ms 一次的快照），市场用显示名 `NVDA-USD`。
    订阅回的 `subscribed` 就是整本快照；之后每条增量 lastSequenceId 严格 +1，档位数量是绝对值，"0" 删档。
  - 连续性：中间断了一条（含快照和第一条增量之间）就把这个市场标成不可用、先缓存增量，临时订阅一次
    `l2Orderbook`（约 200ms 一次的整本快照）拿更新的快照重建，重建好就退订。
  - 新鲜度：每 2 秒发协议级 ping，3 秒内没有 pong 就判死、重连、清空这家的全部盘口。
    pong 也算「连接活着」：盘口安静不等于过期（增量连续就说明本地盘口是对的）。

断线期间盘口清空（不会拿旧盘口出信号），指数退避重连（1 秒起、封顶 30 秒）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import websockets

from .book import LocalBook
from .markets import ARCUS_WS_URL, LIGHTER_WS_URL

log = logging.getLogger("hedgebot.feeds")

OnUpdate = Callable[[str, str], None]   # (venue, key)  venue: "hl"(Arcus) | "lt"；key: Arcus 显示名 / Lighter market_id 字符串


def _backoff(failures: int) -> float:
    return float(min(30, 1 << min(failures, 5)))


class FeedStats:
    __slots__ = ("connected", "connects", "messages", "last_msg_ns", "errors", "last_error", "resubscribes", "custom")

    def __init__(self, custom: bool = False) -> None:
        self.connected = False
        self.connects = 0
        self.messages = 0
        self.last_msg_ns = 0
        self.errors = 0
        self.last_error = ""
        self.resubscribes = 0
        self.custom = custom

    def view(self) -> Dict[str, object]:
        age = (time.monotonic_ns() - self.last_msg_ns) / 1e9 if self.last_msg_ns else None
        return {
            "connected": self.connected,
            "connects": self.connects,
            "messages": self.messages,
            "last_msg_age_sec": round(age, 2) if age is not None else None,
            "errors": self.errors,
            "last_error": self.last_error,
            "resubscribes": self.resubscribes,
            "custom": self.custom,
        }


class LighterFeed:
    PING_EVERY = 25.0
    IDLE = 60.0

    def __init__(self, market_ids: List[int], on_update: OnUpdate, url: str = LIGHTER_WS_URL):
        self.url = (url or "").strip() or LIGHTER_WS_URL
        self.market_ids = [str(m) for m in market_ids]
        self.books: Dict[str, LocalBook] = {m: LocalBook() for m in self.market_ids}
        self.ready: Dict[str, bool] = {m: False for m in self.market_ids}
        self.on_update = on_update
        self.stats = FeedStats(custom=self.url != LIGHTER_WS_URL)
        self._stop = False
        self._ws: Any = None

    def configure(self, url: str = "") -> bool:
        """热更新 WS 地址；若发生变化会主动断开当前会话触发重连。"""
        target = (url or "").strip() or LIGHTER_WS_URL
        if target == self.url:
            return False
        self.url = target
        self.stats.custom = target != LIGHTER_WS_URL
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())
        return True

    def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())

    def book(self, market_id: int) -> Optional[LocalBook]:
        key = str(market_id)
        return self.books[key] if self.ready.get(key) else None

    def _reset(self) -> None:
        for key, book in self.books.items():
            book.clear()
            self.ready[key] = False

    async def run(self) -> None:
        failures = 0
        while not self._stop:
            try:
                await self._session()
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 —— 行情任务不能因为任何一条异常死掉
                self.stats.errors += 1
                self.stats.last_error = f"{type(error).__name__}: {error}"[:200]
                if self.stats.connected:
                    failures = 0
                log.warning("Lighter 行情断开：%s，%s 秒后重连", self.stats.last_error, _backoff(failures))
            finally:
                self._ws = None
                self.stats.connected = False
                self._reset()
            if self._stop:
                break
            await asyncio.sleep(_backoff(failures))
            failures += 1

    async def _session(self) -> None:
        async with websockets.connect(self.url, ping_interval=None, max_size=None, open_timeout=15) as ws:
            self._ws = ws
            self.stats.connects += 1
            for i, key in enumerate(self.market_ids):
                await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{key}"}))
                if i % 10 == 9:
                    await asyncio.sleep(0.1)
            last_ping = time.monotonic()
            while not self._stop:
                wait = max(0.5, self.PING_EVERY - (time.monotonic() - last_ping))
                try:
                    text = await asyncio.wait_for(ws.recv(), timeout=min(wait, self.IDLE))
                except asyncio.TimeoutError:
                    text = None
                now = time.monotonic()
                if now - last_ping >= self.PING_EVERY:
                    await ws.send('{"type":"ping"}')
                    last_ping = now
                if text is None:
                    if self.stats.last_msg_ns and (time.monotonic_ns() - self.stats.last_msg_ns) / 1e9 > self.IDLE:
                        raise RuntimeError(f"{self.IDLE:.0f} 秒没收到任何消息")
                    continue
                recv_ns = time.monotonic_ns()
                self.stats.messages += 1
                self.stats.last_msg_ns = recv_ns
                resub = self._handle(text, recv_ns)
                if resub is not None:
                    self.stats.resubscribes += 1
                    await ws.send(json.dumps({"type": "unsubscribe", "channel": f"order_book/{resub}"}))
                    await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{resub}"}))
                await asyncio.sleep(0)      # 让出事件循环：刚才要是触发了下单，请求现在就写出去

    def _handle(self, text: str, recv_ns: int) -> Optional[str]:
        """处理一条消息。返回需要重订的 market_id（丢了增量），否则 None。"""
        msg = json.loads(text)
        kind = msg.get("type", "")
        if kind == "connected":
            self.stats.connected = True
            return None
        if kind not in ("subscribed/order_book", "update/order_book"):
            if "error" in msg:
                log.warning("Lighter 行情服务端报错：%s", str(msg.get("error"))[:200])
            return None
        self.stats.connected = True
        channel = msg.get("channel", "")
        if not channel.startswith("order_book:"):
            return None
        key = channel[len("order_book:"):]
        book = self.books.get(key)
        if book is None:
            return None
        ob = msg.get("order_book") or {}
        bids = [(float(l["price"]), float(l["size"])) for l in ob.get("bids") or ()]
        asks = [(float(l["price"]), float(l["size"])) for l in ob.get("asks") or ()]
        nonce = ob.get("nonce")
        if kind == "subscribed/order_book":
            book.replace(bids, asks)
            self.ready[key] = True
        else:
            if not self.ready[key]:
                return None  # 快照还没到
            begin = ob.get("begin_nonce")
            if book.nonce is not None and begin is not None and begin != book.nonce:
                book.clear()
                self.ready[key] = False
                return key
            book.apply(bids, asks)
        book.nonce = nonce
        book.recv_ns = recv_ns
        ts = msg.get("timestamp")
        book.source_ms = int(ts) if isinstance(ts, (int, float)) and ts > 0 else None
        book.lag_ms = (time.time() * 1000 - book.source_ms) if book.source_ms else None
        self.on_update("lt", key)
        return None


class ArcusFeed:
    PING_EVERY = 2.0
    PONG_TIMEOUT = 3.0
    N_LEVELS = 50
    MAX_BUFFER = 5000

    def __init__(self, coins: List[str], on_update: OnUpdate, url: str = ARCUS_WS_URL):
        self.url = (url or "").strip() or ARCUS_WS_URL
        self.coins = list(coins)
        self.books: Dict[str, LocalBook] = {c: LocalBook() for c in self.coins}
        self.ready: Dict[str, bool] = {c: False for c in self.coins}
        self.buffer: Dict[str, List[Tuple[int, dict, int]]] = {c: [] for c in self.coins}
        self.resyncing: Dict[str, bool] = {c: False for c in self.coins}
        self.on_update = on_update
        self.stats = FeedStats(custom=self.url != ARCUS_WS_URL)
        self.gaps = 0
        self._stop = False
        self._ws: Any = None

    def configure(self, url: str = "") -> bool:
        target = (url or "").strip() or ARCUS_WS_URL
        if target == self.url:
            return False
        self.url = target
        self.stats.custom = target != ARCUS_WS_URL
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())
        return True

    def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())

    def book(self, coin: str) -> Optional[LocalBook]:
        return self.books[coin] if self.ready.get(coin) else None

    def _reset(self) -> None:
        for coin, book in self.books.items():
            book.clear()
            book.source_ms = None
            self.ready[coin] = False
            self.buffer[coin] = []
            self.resyncing[coin] = False

    def _connect_url(self) -> str:
        if "compression=" in self.url:
            return self.url
        return self.url + ("&" if "?" in self.url else "?") + "compression=0"

    async def run(self) -> None:
        failures = 0
        while not self._stop:
            try:
                await self._session()
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001
                self.stats.errors += 1
                self.stats.last_error = f"{type(error).__name__}: {error}"[:200]
                if self.stats.connected:
                    failures = 0
                log.warning("Arcus 行情断开：%s，%s 秒后重连", self.stats.last_error, _backoff(failures))
            finally:
                self._ws = None
                self.stats.connected = False
                self._reset()
            if self._stop:
                break
            await asyncio.sleep(_backoff(failures))
            failures += 1

    async def _session(self) -> None:
        async with websockets.connect(self._connect_url(), ping_interval=None, max_size=None, open_timeout=15,
                                      close_timeout=2, compression=None) as ws:
            self._ws = ws
            self.stats.connects += 1
            for i, coin in enumerate(self.coins):
                await ws.send(json.dumps({"type": "subscribe", "channel": "l2OrderbookUpdates", "id": coin,
                                          "nLevels": self.N_LEVELS}))
                if i % 10 == 9:
                    await asyncio.sleep(0.05)
            self.stats.connected = True
            pinger = asyncio.create_task(self._pinger(ws))
            try:
                async for text in ws:
                    recv_ns = time.monotonic_ns()
                    self.stats.messages += 1
                    self.stats.last_msg_ns = recv_ns
                    for frame in self._handle(text, recv_ns):
                        await ws.send(frame)
                    await asyncio.sleep(0)      # 让出事件循环：刚才要是触发了下单，请求现在就写出去
                    if self._stop:
                        break
            finally:
                pinger.cancel()
                await asyncio.gather(pinger, return_exceptions=True)

    async def _pinger(self, ws: Any) -> None:
        while True:
            await asyncio.sleep(self.PING_EVERY)
            waiter = await ws.ping()
            try:
                await asyncio.wait_for(waiter, timeout=self.PONG_TIMEOUT)
            except asyncio.TimeoutError:
                self.stats.last_error = f"{self.PONG_TIMEOUT:.0f} 秒没收到 pong"
                await ws.close()
                return
            self.stats.last_msg_ns = time.monotonic_ns()     # 连接活着：增量连续的盘口就是新的

    @staticmethod
    def _levels(raw: Any) -> List[Tuple[float, float]]:
        out = []
        for level in raw or ():
            try:
                out.append((float(level[0]), float(level[1])))
            except (TypeError, ValueError, IndexError):
                continue
        return out

    def _seed(self, coin: str, contents: dict, recv_ns: int) -> List[str]:
        """拿一份整本快照（带 lastSequenceId）重建；缓存里接得上的增量接着补。返回要发的订阅帧。"""
        seq = contents.get("lastSequenceId")
        if not isinstance(seq, int):
            return []
        pending = [item for item in self.buffer[coin] if item[0] > seq]
        if pending and pending[0][0] != seq + 1:
            self.buffer[coin] = pending
            return self._want_snapshots(coin)            # 快照比缓存的增量还旧：等下一份
        book = self.books[coin]
        book.replace(self._levels(contents.get("bids")), self._levels(contents.get("asks")))
        book.nonce = seq
        last_ts = contents.get("timestamp")
        for item_seq, delta, _ in pending:
            if item_seq != book.nonce + 1:
                self.buffer[coin] = [p for p in pending if p[0] >= item_seq]
                self.ready[coin] = False
                return self._want_snapshots(coin)
            book.apply(self._levels(delta.get("bids")), self._levels(delta.get("asks")))
            book.nonce = item_seq
            last_ts = delta.get("timestamp") or last_ts
        self.buffer[coin] = []
        self.ready[coin] = True
        self._stamp(book, last_ts, recv_ns)
        frames = []
        if self.resyncing[coin]:
            self.resyncing[coin] = False
            frames.append(json.dumps({"type": "unsubscribe", "channel": "l2Orderbook", "id": coin}))
        self.on_update("hl", coin)
        return frames

    def _want_snapshots(self, coin: str) -> List[str]:
        if self.resyncing[coin]:
            return []
        self.resyncing[coin] = True
        self.stats.resubscribes += 1
        return [json.dumps({"type": "subscribe", "channel": "l2Orderbook", "id": coin, "nLevels": self.N_LEVELS})]

    @staticmethod
    def _stamp(book: LocalBook, ts_us: Any, recv_ns: int) -> None:
        book.recv_ns = recv_ns
        book.source_ms = int(ts_us) // 1000 if isinstance(ts_us, (int, float)) and ts_us > 0 else None
        book.lag_ms = (time.time() * 1000 - book.source_ms) if book.source_ms else None

    def _handle(self, text: Any, recv_ns: int) -> List[str]:
        """处理一条消息，返回要发回去的订阅帧（重建盘口用）。"""
        if isinstance(text, (bytes, bytearray)):
            text = text.decode("utf-8", "replace")
        msg = json.loads(text)
        if not isinstance(msg, dict):
            return []
        kind, channel, coin = msg.get("type"), msg.get("channel"), msg.get("id")
        if kind == "error":
            log.warning("Arcus 行情服务端报错：%s", str(msg.get("message"))[:200])
            return []
        if coin not in self.books or kind not in ("subscribed", "channel_data"):
            return []
        contents = msg.get("contents")
        if not isinstance(contents, dict):
            return []
        if channel == "l2Orderbook":
            if not self.resyncing[coin] or self.ready[coin]:
                return []
            return self._seed(coin, contents, recv_ns)
        if channel != "l2OrderbookUpdates":
            return []
        if kind == "subscribed":
            if not contents:
                self.ready[coin] = False                  # 下线的市场回空快照
                return []
            return self._seed(coin, contents, recv_ns)
        seq = contents.get("lastSequenceId")
        if not isinstance(seq, int):
            return []
        book = self.books[coin]
        if not self.ready[coin]:
            buf = self.buffer[coin]
            buf.append((seq, contents, recv_ns))
            if len(buf) > self.MAX_BUFFER:
                del buf[: len(buf) - self.MAX_BUFFER]
            return self._want_snapshots(coin) if book.nonce is not None else []
        if seq <= (book.nonce or 0):
            return []
        if seq != (book.nonce or 0) + 1:                  # 漏了增量：这个市场先不用，拿新快照重建
            self.gaps += 1
            self.ready[coin] = False
            self.buffer[coin] = [(seq, contents, recv_ns)]
            return self._want_snapshots(coin)
        book.apply(self._levels(contents.get("bids")), self._levels(contents.get("asks")))
        book.nonce = seq
        self._stamp(book, contents.get("timestamp"), recv_ns)
        self.on_update("hl", coin)
        return []
