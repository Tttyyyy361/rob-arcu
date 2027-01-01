"""两家的市场目录、同名合约配对、手续费口径、下单精度取整。

内部代号沿用引擎原来的写法：`hl` = Arcus 那条腿（先发、紧限价），`lt` = Lighter RH 那条腿（后发、宽限价）。
面板、日志、记录里显示的都是 Arcus / Lighter。

Arcus（api.arcus.xyz，永续白名单内测）
- `GET /v1/markets`：marketId、显示名 `NVDA-USD`、tickSize / stepSize、分段 tick（tickTiers）、
  最小名义 minOrderNotional（5 美元，只减仓豁免）、最小数量 minOrderSize、初始保证金率（盘后更高）。
- 吃单费按合约给：`effectiveTakerFeePpm`（百万分之一）。实测股票 / 指数 / 商品 225ppm = 2.25bp，加密 450ppm = 4.5bp；
  挂单 0。
- 价格：按所在价格段的 tick 取整（买向下、卖向上），签名里的整数一律按顶层 tickSize 换算。
- 数量：stepSize 的整数倍（向下取整）。
- 盘后股票只能在 lowerTradingBound ~ upperTradingBound 之内成交（结算价 ±5%），离边界 0.1% 以内的也会被拒；
  限价要收进这个区间里。

Lighter（Robinhood Chain 部署）
- `GET https://api.rh.lighter.xyz/api/v1/orderBookDetails`：market_id、精度、最小下单量。吃单费真值 0（标准账户）。
- 下单的整数：数量 × 10^size_decimals，价格 × 10^price_decimals（先按 supported_* 精度取整）。
- 买单价格向下取整、卖单向上取整（保护价不会因为取整变得更差）。
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, Decimal
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

log = logging.getLogger("hedgebot.markets")

ARCUS_REST_URL = "https://api.arcus.xyz"
ARCUS_WS_URL = "wss://api.arcus.xyz/v1/ws"
LIGHTER_BASE_URL = "https://api.rh.lighter.xyz"
LIGHTER_WS_URL = "wss://api.rh.lighter.xyz/stream"

BOUND_EDGE = Decimal("0.0012")        # 盘后成交边界：离边界 0.1% 以内也会被拒，多留一点
SAFE_SYMBOL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,23}$")   # 合约名会进文件名 / 面板：只认这些字符
LIGHTER_MAX_INT48 = (1 << 48) - 1
DEFAULT_ALIASES: Dict[str, str] = {}   # {Arcus 的 base: Lighter 的 symbol}，只给「同一资产、单位一样、只是名字不同」的用


def D(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if isinstance(value, float):
        return Decimal(repr(value))
    return Decimal(str(value))


def fmt_decimal(value: Decimal) -> str:
    """去掉末尾 0、不用科学计数法。"""
    text = format(value.normalize(), "f")
    return "0" if text in ("-0", "") else text


def _opt_dec(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    try:
        out = Decimal(str(value))
    except ArithmeticError:
        return None
    return out if out.is_finite() else None


@dataclass
class ArcusMarket:
    market_id: int
    coin: str                    # 显示名：NVDA-USD（行情 / 订阅都用它）
    base: str                    # NVDA
    tick_size: Decimal           # 顶层 tick：签名里的价格整数 = 价格 / 它
    step_size: Decimal
    tick_tiers: List[Tuple[Optional[Decimal], Decimal]]   # [(upToPrice 或 None, tick)]
    min_notional: Decimal
    min_size: Decimal
    max_size: Optional[Decimal]
    imf: Decimal
    offhours_imf: Decimal
    taker_fee: Optional[Decimal]     # 单边，小数（225ppm = 0.000225）
    maker_fee: Optional[Decimal] = None
    category: str = ""
    status: str = "ONLINE"
    mark_px: Optional[float] = None
    lower_bound: Optional[Decimal] = None
    upper_bound: Optional[Decimal] = None
    outside_rth: bool = False
    oi: Optional[Decimal] = None
    oi_cap_notional: Optional[Decimal] = None
    dex: str = "arcus"               # 兼容老字段（面板标签用）
    growth: bool = False
    only_isolated: bool = True

    @property
    def asset_id(self) -> int:
        return self.market_id

    @property
    def max_leverage(self) -> int:
        worst = max(self.imf, self.offhours_imf, Decimal("0.0001"))
        return max(1, int(Decimal(1) / worst))

    @property
    def fee_label(self) -> str:
        if self.taker_fee is None:
            return "?"
        return f"{float(self.taker_fee) * 1e4:g}bp"

    @property
    def maker_fee_label(self) -> str:
        if self.maker_fee is None:
            return "?"
        return f"{float(self.maker_fee) * 1e4:g}bp"


@dataclass
class LtMarket:
    market_id: int
    symbol: str
    size_decimals: int
    price_decimals: int
    supported_size_decimals: int
    supported_price_decimals: int
    min_base: Decimal
    min_quote: Decimal
    min_imf: int             # 最低初始保证金率（万分之一）→ 最大杠杆 = 10000 / min_imf
    taker_fee: Decimal
    last_px: Optional[float] = None
    only_isolated: bool = False      # market_config.market_margin_mode == 1：这个合约只允许逐仓

    @property
    def max_leverage(self) -> int:
        return max(1, 10_000 // max(1, self.min_imf))


@dataclass
class Pair:
    symbol: str
    hl: ArcusMarket          # Arcus 腿
    lt: LtMarket             # Lighter 腿
    qty_step: Decimal
    fee_hl: Decimal
    fee_lt: Decimal

    @property
    def ar(self) -> ArcusMarket:
        return self.hl

    @property
    def fee_round_trip_bp(self) -> float:
        """两家各开平一次的手续费合计（bp）。"""
        return float((self.fee_hl + self.fee_lt) * 2 * 10_000)

    def common_qty(self, order_usd: float, ref_px: float) -> Optional[Decimal]:
        """按名义算两腿共同的下单数量：向下取整到两家都能精确表示的步长；不够任一家最小下单量 = None。"""
        if ref_px <= 0 or order_usd <= 0:
            return None
        qty = (D(order_usd) / D(ref_px) / self.qty_step).to_integral_value(rounding=ROUND_DOWN) * self.qty_step
        if qty <= 0:
            return None
        notional = qty * D(ref_px)
        if qty < self.lt.min_base or notional < self.lt.min_quote:
            return None
        if qty < self.hl.min_size or notional < self.hl.min_notional:
            return None
        if self.hl.max_size is not None and qty > self.hl.max_size:
            return None
        return qty

    def min_order_usd(self, ref_px: float) -> float:
        """这个合约两条腿都下得出去的最小名义（留 5% 余量）。"""
        need = max(float(self.lt.min_base) * ref_px, float(self.lt.min_quote), float(self.hl.min_notional),
                   float(self.hl.min_size) * ref_px)
        return need * 1.05 + float(self.qty_step) * ref_px


# ---------------------------------------------------------------- Arcus 取整

def ar_tick_at(market: ArcusMarket, price: Decimal) -> Decimal:
    """这个价位所在价格段的 tick。"""
    for up_to, tick in market.tick_tiers:
        if up_to is None or price <= up_to:
            return tick
    return market.tick_size


def ar_price(price: Any, market: ArcusMarket, is_buy: bool) -> Decimal:
    """按 Arcus 分段 tick 取整：买向下、卖向上（限价不会因为取整变得更差）。"""
    px = D(price)
    if px <= 0:
        raise ValueError("价格必须为正")
    rounding = ROUND_FLOOR if is_buy else ROUND_CEILING
    out = px
    for _ in range(3):                      # 取整跨过价格段边界时按新段再取一次
        tick = ar_tick_at(market, out)
        new = (px / tick).to_integral_value(rounding=rounding) * tick
        if new == out:
            break
        out = new
    if out <= 0:
        raise ValueError("价格取整后为 0")
    if (out / market.tick_size) != (out / market.tick_size).to_integral_value():
        raise ValueError("价格不是顶层 tickSize 的整数倍")
    return out


def ar_clamp_bounds(price: Decimal, market: ArcusMarket, is_buy: bool) -> Decimal:
    """盘后成交边界：买单限价不高于 上界×(1−边距)，卖单不低于 下界×(1+边距)。边界为空（盘中）原样返回。"""
    if is_buy and market.upper_bound is not None and market.upper_bound > 0:
        cap = market.upper_bound * (Decimal(1) - BOUND_EDGE)
        if price > cap:
            return ar_price(cap, market, True)
    if not is_buy and market.lower_bound is not None and market.lower_bound > 0:
        floor = market.lower_bound * (Decimal(1) + BOUND_EDGE)
        if price < floor:
            return ar_price(floor, market, False)
    return price


def ar_maker_price(top: Optional[Tuple[float, float]], market: ArcusMarket, is_buy: bool,
                   pricing: str = "penny") -> Optional[Decimal]:
    """计算 Arcus ALO（Post-Only）挂单价：严格不穿过对手盘，且收进盘后成交边界内。

    pricing == "penny"（默认）：买卖差 >= 2 tick 时自动内插 1 tick 抢第一顺位；1 tick 宽则贴买一 / 卖一。
    pricing == "top"：直接贴买一（买）或卖一（卖）。
    """
    if top is None:
        return None
    bid, ask = D(top[0]), D(top[1])
    if bid <= 0 or ask <= bid:
        return None
    try:
        if is_buy:
            px = ar_price(bid, market, True)
            if pricing == "penny":
                tick = ar_tick_at(market, px)
                cand = ar_price(px + tick, market, True)
                if px < cand < ask:
                    px = cand
            px = ar_clamp_bounds(px, market, True)
            return px if Decimal(0) < px < ask else None
        px = ar_price(ask, market, False)
        if pricing == "penny":
            tick = ar_tick_at(market, px)
            if px > tick:
                cand = ar_price(px - tick, market, False)
                if bid < cand < px:
                    px = cand
        px = ar_clamp_bounds(px, market, False)
        return px if px > bid else None
    except (ValueError, ArithmeticError):
        return None


def ar_size(qty: Any, market: ArcusMarket) -> Decimal:
    q = D(qty)
    return (q / market.step_size).to_integral_value(rounding=ROUND_DOWN) * market.step_size


def ar_ticks(price: Decimal, market: ArcusMarket) -> int:
    n = price / market.tick_size
    if n != n.to_integral_value():
        raise ValueError(f"{price} 不是 tickSize {market.tick_size} 的整数倍")
    return int(n)


def ar_quanta(qty: Decimal, market: ArcusMarket) -> int:
    n = qty / market.step_size
    if n != n.to_integral_value():
        raise ValueError(f"{qty} 不是 stepSize {market.step_size} 的整数倍")
    return int(n)


# ---------------------------------------------------------------- Lighter 取整

def lt_price_ticks(price: Any, market: LtMarket, is_buy: bool) -> Tuple[int, Decimal]:
    """返回 (sendTx 用的价格整数, 取整后的价格)。买向下、卖向上。"""
    px = D(price)
    if px <= 0:
        raise ValueError("价格必须为正")
    quantum = Decimal(1).scaleb(-market.supported_price_decimals)
    bounded = px.quantize(quantum, rounding=ROUND_FLOOR if is_buy else ROUND_CEILING)
    wire = bounded * (Decimal(10) ** market.price_decimals)
    if wire != wire.to_integral_value():
        raise ValueError("价格在链上精度下不能精确表示")
    value = int(wire)
    if not (0 < value < 2 ** 32):
        raise ValueError("价格超出 uint32 范围")
    return value, bounded


def lt_base_amount(qty: Any, market: LtMarket, exact: bool = False) -> Tuple[int, Decimal]:
    """返回 (sendTx 用的数量整数, 取整后的数量)。开仓向下取整；exact=True（只减仓）时不能有零头。"""
    q = D(qty)
    if q <= 0:
        raise ValueError("数量必须为正")
    decimals = min(market.supported_size_decimals, market.size_decimals)
    quantum = Decimal(1).scaleb(-decimals)
    rounded = q.quantize(quantum, rounding=ROUND_DOWN)
    if exact and rounded != q:
        raise ValueError("只减仓数量不能精确表示，会留下零头敞口")
    wire = rounded * (Decimal(10) ** market.size_decimals)
    value = int(wire)
    if wire != value or not (1 <= value <= LIGHTER_MAX_INT48):
        raise ValueError("数量是灰尘或超过上限")
    return value, rounded


def lt_qty_step(market: LtMarket) -> Decimal:
    return Decimal(1).scaleb(-min(market.supported_size_decimals, market.size_decimals))


# ---------------------------------------------------------------- 取目录

def parse_arcus_market(row: Dict[str, Any]) -> Optional[ArcusMarket]:
    """`/v1/markets` 的一行 → ArcusMarket。不是永续 / 字段读不懂 = None。"""
    if str(row.get("type") or "PERPETUAL").upper() != "PERPETUAL":
        return None
    try:
        name = str(row["marketDisplayName"])
        base = str(row.get("baseAsset") or name.split("-", 1)[0]).upper()
        tick = Decimal(str(row["tickSize"]))
        step = Decimal(str(row["stepSize"]))
        if tick <= 0 or step <= 0:
            return None
        tiers: List[Tuple[Optional[Decimal], Decimal]] = []
        for tier in row.get("tickTiers") or []:
            t = Decimal(str(tier["tick"]))
            if t <= 0:
                return None
            tiers.append((_opt_dec(tier.get("upToPrice")), t))
        if not tiers:
            tiers = [(None, tick)]
        ppm = row.get("effectiveTakerFeePpm", row.get("baseTakerFeePpm"))
        maker_ppm = row.get("effectiveMakerFeePpm", row.get("baseMakerFeePpm"))
        mark = row.get("markPrice") or row.get("oraclePrice") or row.get("lastTradePrice")
        imf = Decimal(str(row.get("initialMarginFraction") or "0.1"))
        return ArcusMarket(
            market_id=int(row["marketId"]), coin=name, base=base, tick_size=tick, step_size=step, tick_tiers=tiers,
            min_notional=Decimal(str(row.get("minOrderNotional") or "5")),
            min_size=Decimal(str(row.get("minOrderSize") or "0")),
            max_size=_opt_dec(row.get("maxOrderSize")),
            imf=imf, offhours_imf=_opt_dec(row.get("offHoursInitialMarginFraction")) or imf,
            taker_fee=(Decimal(int(ppm)) / Decimal(1_000_000)) if ppm is not None else None,
            maker_fee=(Decimal(int(maker_ppm)) / Decimal(1_000_000)) if maker_ppm is not None else None,
            category=str(row.get("category") or ""), status=str(row.get("status") or ""),
            mark_px=float(mark) if mark else None,
            lower_bound=_opt_dec(row.get("lowerTradingBound")), upper_bound=_opt_dec(row.get("upperTradingBound")),
            outside_rth=bool(row.get("isOutsideRth")),
            oi=_opt_dec(row.get("openInterest")), oi_cap_notional=_opt_dec(row.get("openInterestCapNotional")),
        )
    except (KeyError, TypeError, ValueError, ArithmeticError) as error:
        log.warning("Arcus 市场 %s 字段读不懂，跳过：%s", row.get("marketDisplayName"), error)
        return None


async def fetch_arcus_rows(session: aiohttp.ClientSession, base_url: str = ARCUS_REST_URL) -> List[Dict[str, Any]]:
    async with session.get(f"{base_url}/v1/markets", timeout=aiohttp.ClientTimeout(total=20)) as resp:
        resp.raise_for_status()
        data = await resp.json(content_type=None)
    rows = data.get("markets") if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise RuntimeError("Arcus /v1/markets 回包形状不认识")
    return rows


async def fetch_arcus_markets(session: aiohttp.ClientSession, base_url: str = ARCUS_REST_URL) -> Dict[str, ArcusMarket]:
    """base -> 在线的 Arcus 永续。"""
    out: Dict[str, ArcusMarket] = {}
    for row in await fetch_arcus_rows(session, base_url):
        market = parse_arcus_market(row)
        if market is None or market.status != "ONLINE":
            continue
        out.setdefault(market.base, market)
    if not out:
        raise RuntimeError("Arcus 没有在线的永续")
    return out


def refresh_arcus(rows: List[Dict[str, Any]], pairs: Dict[str, "Pair"],
                  oi_headroom: float = 0.03) -> Tuple[Dict[str, str], Dict[str, str]]:
    """定时刷新：把盘后成交边界、标记价、费率更新进已有配对；返回 (不能交易, 不能开仓)。"""
    by_id: Dict[int, ArcusMarket] = {}
    for row in rows:
        market = parse_arcus_market(row)
        if market is not None:
            by_id[market.market_id] = market
    no_trade: Dict[str, str] = {}
    no_open: Dict[str, str] = {}
    for symbol, pair in pairs.items():
        fresh = by_id.get(pair.hl.market_id)
        if fresh is None:
            no_trade[symbol] = "Arcus 的市场列表里没有这个合约了"
            continue
        cur = pair.hl
        cur.status, cur.mark_px = fresh.status, fresh.mark_px or cur.mark_px
        cur.lower_bound, cur.upper_bound, cur.outside_rth = fresh.lower_bound, fresh.upper_bound, fresh.outside_rth
        cur.imf, cur.offhours_imf = fresh.imf, fresh.offhours_imf
        cur.oi, cur.oi_cap_notional = fresh.oi, fresh.oi_cap_notional
        if fresh.taker_fee is not None:
            cur.taker_fee = fresh.taker_fee
        if fresh.status != "ONLINE":
            no_trade[symbol] = f"Arcus 这个合约现在是 {fresh.status}（不可交易）"
            continue
        if fresh.oi is not None and fresh.oi_cap_notional and fresh.mark_px:
            if fresh.oi * D(fresh.mark_px) >= fresh.oi_cap_notional * D(1 - oi_headroom):
                no_open[symbol] = "Arcus 这个合约的总持仓量快到上限了，交易所会拒新开仓单"
    return no_trade, no_open


async def fetch_lighter_markets(session: aiohttp.ClientSession, base_url: str = LIGHTER_BASE_URL) -> Dict[str, LtMarket]:
    async with session.get(f"{base_url}/api/v1/orderBookDetails", timeout=aiohttp.ClientTimeout(total=25)) as resp:
        resp.raise_for_status()
        data = await resp.json(content_type=None)
    out: Dict[str, LtMarket] = {}
    for row in data.get("order_book_details") or []:
        if row.get("status") != "active" or row.get("market_type", "perp") != "perp":
            continue
        if row.get("is_frozen") is True:
            continue
        try:
            if Decimal(str(row.get("multiplier", "1"))) != 1 or int(row.get("quote_multiplier", 1)) != 1:
                continue  # 合约单位不是 1:1 的不做
            last = row.get("last_trade_price")
            market = LtMarket(
                market_id=int(row["market_id"]), symbol=str(row["symbol"]).upper(),
                size_decimals=int(row["size_decimals"]), price_decimals=int(row["price_decimals"]),
                supported_size_decimals=int(row["supported_size_decimals"]),
                supported_price_decimals=int(row["supported_price_decimals"]),
                min_base=Decimal(str(row["min_base_amount"])), min_quote=Decimal(str(row["min_quote_amount"])),
                min_imf=int(row.get("min_initial_margin_fraction") or 10_000),
                taker_fee=Decimal(str(row.get("taker_fee") or "0")),
                last_px=float(last) if last else None,
                only_isolated=(row.get("market_config") or {}).get("market_margin_mode") == 1,
            )
        except (KeyError, ValueError, ArithmeticError) as error:
            log.warning("Lighter 市场 %s 字段读不懂，跳过：%s", row.get("symbol"), error)
            continue
        out[market.symbol] = market
    if not out:
        raise RuntimeError("Lighter RH 没有活跃永续")
    return out


def lighter_market_blocks(details: Any, pairs: Dict[str, "Pair"],
                          oi_headroom: float = 0.03) -> Tuple[Dict[str, str], Dict[str, str]]:
    """看 Lighter 的 orderBookDetails，找出现在下单会被拒的合约（被拒 = 另一条腿成交了就是单腿）。

    返回 (不能交易, 不能开仓)：
      不能交易：合约不在列表里了 / 不是 active / 被冻结 —— 开仓平仓都别发。
      不能开仓：只允许减仓、或者总持仓量离上限不到 3% —— 新开仓会被拒，平仓不受影响。
    """
    rows = details.get("order_book_details") if isinstance(details, dict) else None
    no_trade: Dict[str, str] = {}
    no_open: Dict[str, str] = {}
    if not isinstance(rows, list):
        return no_trade, no_open
    by_id: Dict[int, Dict[str, Any]] = {}
    for row in rows:
        try:
            by_id[int(row["market_id"])] = row
        except (KeyError, TypeError, ValueError):
            continue
    for symbol, pair in pairs.items():
        row = by_id.get(pair.lt.market_id)
        if row is None:
            no_trade[symbol] = "Lighter 的市场列表里没有这个合约了"
            continue
        if row.get("status") != "active" or row.get("is_frozen") is True:
            no_trade[symbol] = "Lighter 这个合约现在停了（不是 active 或被冻结）"
            continue
        if (row.get("market_config") or {}).get("force_reduce_only"):
            no_open[symbol] = "Lighter 这个合约现在只允许减仓，交易所不收新开仓单"
            continue
        try:
            oi = Decimal(str(row["open_interest"]))
            limit = Decimal(str(row["open_interest_limit"]))
        except (KeyError, ValueError, ArithmeticError):
            continue
        if limit > 0 and oi >= limit * Decimal(str(1 - oi_headroom)):
            no_open[symbol] = "Lighter 这个合约的总持仓量快到上限了，交易所会拒新开仓单"
    return no_trade, no_open


@dataclass
class PairingReport:
    pairs: Dict[str, Pair] = field(default_factory=dict)
    skipped: Dict[str, str] = field(default_factory=dict)


def common_step(a: Decimal, b: Decimal) -> Optional[Decimal]:
    """两家都能精确表示的数量步长：一个是另一个的整数倍时取大的；否则 None（这一对不做）。"""
    big, small = (a, b) if a >= b else (b, a)
    ratio = big / small
    return big if ratio == ratio.to_integral_value() else None


def build_pairs(ar: Dict[str, ArcusMarket], lt: Dict[str, LtMarket], *, symbols: List[str],
                exclude: List[str], aliases: Dict[str, str], max_identity_diff_pct: float,
                lighter_fee_override: Optional[Decimal] = None) -> PairingReport:
    """同名配对 + 价格核对（同名不等于同一资产：两边参考价差太多的不配）。

    aliases: {Arcus 的 base: Lighter 的 symbol}。
    """
    report = PairingReport()
    wanted = {s.upper() for s in symbols}
    excluded = {s.upper() for s in exclude}
    for base, market in sorted(ar.items()):
        lt_symbol = aliases.get(base, base).upper()
        other = lt.get(lt_symbol)
        if other is None:
            continue
        if wanted and base not in wanted:
            continue
        if not SAFE_SYMBOL.match(base):
            report.skipped[base[:24]] = "合约名里有不认识的字符"
            continue
        if base in excluded:
            report.skipped[base] = "在 exclude_symbols 里"
            continue
        if market.taker_fee is None:
            report.skipped[base] = "Arcus 这个合约的吃单费率读不到"
            continue
        if market.mark_px and other.last_px:
            diff = abs(market.mark_px - other.last_px) / ((market.mark_px + other.last_px) / 2) * 100
            if diff > max_identity_diff_pct:
                report.skipped[base] = (
                    f"两边参考价差 {diff:.2f}% > {max_identity_diff_pct}%（Arcus {market.coin}={market.mark_px} vs "
                    f"Lighter {other.symbol}={other.last_px}），多半不是同一个资产 / 单位不同"
                )
                continue
        step = common_step(market.step_size, lt_qty_step(other))
        if step is None:
            report.skipped[base] = f"两家数量步长对不上（Arcus {market.step_size} / Lighter {lt_qty_step(other)}）"
            continue
        fee_lt = lighter_fee_override if lighter_fee_override is not None else other.taker_fee
        report.pairs[base] = Pair(symbol=base, hl=market, lt=other, qty_step=step,
                                  fee_hl=market.taker_fee, fee_lt=fee_lt)
    for symbol in sorted(wanted - set(report.pairs) - set(report.skipped)):
        report.skipped[symbol] = "两边没有同名的活跃永续"
    return report
