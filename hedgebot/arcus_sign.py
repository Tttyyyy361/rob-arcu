"""Arcus 签名（Ed25519，RFC 8032）。

API Signing Key = 生成 API key 时只显示一次的 32 字节种子（64 位十六进制）。它只能下单 / 撤单 / 改杠杆，不能提币。
对外的「API Key」= 它的公钥（64 位十六进制），放在请求头 X-API-Key 里。

两种签名消息（官方 Authentication 文档）：
  Scheme 1（下单 / 撤单）：把订单压成按键名排序的紧凑 JSON 签名，例如
    {"ad":"0x…小写地址","ai":0,"c":"客户单号","ct":纳秒时间戳,"g":到期微秒×1000,"m":市场号,"op":1,
     "p":价格/tickSize,"q":数量/stepSize,"r":0|1,"s":0买|1卖,"t":2(IOC),"v":1}
    WebSocket 会话模式（?session=1）再加 "sid":"会话号"（排在 s 和 t 之间），会话号只进签名、不进请求。
  Scheme 2（其它，如 setLeverage）：纳秒时间戳 + 动作名 + 规范 JSON(body)（键名排序、无空白）；
    会话模式前面再加 "会话号:"。
时间戳：纳秒，同一把 key 严格递增（按服务器时钟校正）。
"""
from __future__ import annotations

import json
import re
import threading
import time
from typing import Any, Dict, Optional

from Crypto.PublicKey import ECC
from Crypto.Signature import eddsa

HEX64 = re.compile(r"^[0-9a-fA-F]{64}$")
CLIENT_ID = re.compile(r"^[A-Za-z0-9_-]{1,36}$")
ADDRESS = re.compile(r"^0x[0-9a-fA-F]{40}$")
SESSION_ID = re.compile(r"^[0-9a-f]{32}$")

OP_PLACE, OP_CANCEL = 1, 2
TIF_CODE = {"GTT": 0, "FOK": 1, "IOC": 2, "ALO": 3}


def _clean_hex(value: str) -> str:
    text = str(value or "").strip()
    if text.startswith(("0x", "0X")):
        text = text[2:]
    return text


class ArcusSigner:
    def __init__(self, seed_hex: str):
        text = _clean_hex(seed_hex)
        if not HEX64.match(text):
            raise ValueError("Arcus API Signing Key 要是 64 位十六进制（32 字节）")
        self._key = ECC.construct(curve="Ed25519", seed=bytes.fromhex(text))
        self._scheme = eddsa.new(self._key, "rfc8032")
        self.public_hex = public_key_hex(self._key)

    def sign(self, message: str) -> str:
        return self._scheme.sign(message.encode("utf-8")).hex()


def public_key_hex(key: Any) -> str:
    pub = key.public_key()
    try:
        raw = pub.export_key(format="raw")
    except (ValueError, TypeError):
        raw = pub.export_key(format="DER")[-32:]
    return bytes(raw).hex()


def public_of(seed_hex: str) -> str:
    return ArcusSigner(seed_hex).public_hex


class NanoClock:
    """严格递增的纳秒时间戳（按服务器时钟偏差校正）。多个协程 / 线程共用一把 key 时也不会重复。"""

    def __init__(self) -> None:
        self.offset_ns = 0
        self._last = 0
        self._lock = threading.Lock()

    def next(self) -> int:
        with self._lock:
            now = time.time_ns() + self.offset_ns
            self._last = now if now > self._last else self._last + 1
            return self._last


def _sid_part(session_id: Optional[str]) -> str:
    if not session_id:
        return ""
    if not SESSION_ID.match(session_id):
        raise ValueError("会话号格式不对")
    return f',"sid":"{session_id}"'


def place_message(*, address: str, account_index: int, client_id: str, ct: int, good_til_us: int,
                  market_id: int, price_ticks: int, qty_quanta: int, reduce_only: bool, is_buy: bool,
                  tif: str = "IOC", session_id: Optional[str] = None) -> str:
    if not ADDRESS.match(address):
        raise ValueError("地址格式不对")
    if client_id and not CLIENT_ID.match(client_id):
        raise ValueError("客户单号只能是 1~36 位字母数字 _ -")
    c = f'"c":"{client_id}",' if client_id else ""
    return (f'{{"ad":"{address.lower()}","ai":{int(account_index)},{c}"ct":{int(ct)},"g":{int(good_til_us) * 1000},'
            f'"m":{int(market_id)},"op":{OP_PLACE},"p":{int(price_ticks)},"q":{int(qty_quanta)},'
            f'"r":{1 if reduce_only else 0},"s":{0 if is_buy else 1}{_sid_part(session_id)},'
            f'"t":{TIF_CODE[tif]},"v":1}}')


def cancel_message(*, address: str, account_index: int, ct: int, market_id: int, client_id: str = "",
                   order_id: str = "", session_id: Optional[str] = None) -> str:
    if not ADDRESS.match(address):
        raise ValueError("地址格式不对")
    sid = _sid_part(session_id)
    if client_id:
        if not CLIENT_ID.match(client_id):
            raise ValueError("客户单号只能是 1~36 位字母数字 _ -")
        return (f'{{"ad":"{address.lower()}","ai":{int(account_index)},"c":"{client_id}","ct":{int(ct)},'
                f'"m":{int(market_id)},"op":{OP_CANCEL}{sid},"v":1}}')
    if not re.match(r"^[A-Za-z0-9_-]{1,64}$", order_id or ""):
        raise ValueError("订单号格式不对")
    return (f'{{"ad":"{address.lower()}","ai":{int(account_index)},"ct":{int(ct)},"id":"{order_id}",'
            f'"m":{int(market_id)},"op":{OP_CANCEL}{sid},"v":1}}')


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def legacy_message(ts_ns: int, action: str, body: Dict[str, Any], session_id: Optional[str] = None) -> str:
    prefix = ""
    if session_id:
        if not SESSION_ID.match(session_id):
            raise ValueError("会话号格式不对")
        prefix = session_id + ":"
    return f"{prefix}{int(ts_ns)}{action}{canonical_json(body)}"
