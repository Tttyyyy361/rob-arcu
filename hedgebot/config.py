"""设置与凭据。都存在 data/ 下，由网页面板读写。

  data/settings.json   策略参数（不含任何密钥）
  data/secrets.json    当前生效账号的加密凭据（AES-256-GCM，权限 0600）
  data/profiles.json   多账号配置库（AES-256-GCM 加密，支持多套账号一键切换）
  data/.master.key     32 字节本地主加密密钥（权限 0600）

凭据只收「只能下单、不能提币」的那种：
  Arcus：账户地址（生成 API key 时连接的钱包地址）+ 子账户序号（0~9）+ **API Signing Key**
         （app.arcus.xyz 生成 API key 时只显示一次的 64 位十六进制）。钱包私钥一律不收。
  Lighter：账户序号 + API key 序号 + 这把 API key 的私钥。
（内部字段名沿用 hl_*：hl_account = Arcus 地址，hl_api_key = Arcus API Signing Key。）
"""
from __future__ import annotations

import re
import secrets as pysecrets
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Union

from .config_io import load_json, save_json
from .vault import load_encrypted_json, save_encrypted_json


class ConfigError(ValueError):
    pass


@dataclass
class ArcusConfig:
    address: str = ""
    account_index: int = 0
    api_signing_key: str = ""
    use_ws_order: bool = True              # WebSocket 会话模式下单（断线自动回退 REST）

    @property
    def complete(self) -> bool:
        return bool(self.address and self.api_signing_key)


@dataclass
class LighterConfig:
    account_index: Optional[int] = None
    api_key_index: Optional[int] = None
    api_private_key: str = ""
    signer_lib: str = "./lib/lighter-signer-linux-amd64.so"
    signer_sha256: str = ""
    margin_mode: str = "cross"

    @property
    def complete(self) -> bool:
        # 序号可以是 0，不能用「真值」判断
        return self.account_index is not None and self.api_key_index is not None and bool(self.api_private_key)


# ---------------------------------------------------------------- 策略参数

# 名字: (类型, 默认, 下限, 上限, 面板上的叫法)
NUMBERS = {
    "profit_bp": (float, 0.0, -50.0, 500.0, "每单利润"),
    "order_usd": (float, 50.0, 11.0, 1_000_000.0, "单笔金额"),
    "max_units": (int, 10, 1, 2000, "最多几单"),
    "leverage": (int, 3, 1, 50, "杠杆"),
    "fee_rebate_pct": (float, 0.0, 0.0, 100.0, "Arcus 手续费返还"),
    "sync_ms": (float, 5.0, 0.1, 5000.0, "同步窗口"),
    "slippage_bp": (float, 20.0, 0.5, 500.0, "限价保护"),
    "hl_tol_bp": (float, 0.0, 0.0, 20.0, "Arcus 限价余量"),
    "maker_timeout_ms": (int, 3000, 200, 60000, "挂单超时"),
    "maker_cancel_bp": (float, 0.5, 0.0, 50.0, "挂单防逆向撤单缓冲"),
    "fast_move_bp": (float, 0.0, 0.0, 500.0, "盘口插针保护"),
    "baseline_samples": (int, 200, 20, 20000, "基准样本数"),
    "baseline_interval_ms": (int, 500, 50, 60000, "采样间隔"),
    "cooldown_ms": (int, 1000, 0, 600000, "两单间隔"),
    "depth_factor": (float, 2.0, 1.0, 50.0, "深度倍数"),
    "dust_usd": (float, 11.0, 0.0, 1000.0, "两腿容差"),
    "max_daily_loss_usd": (float, 0.0, 0.0, 1_000_000.0, "当日亏损上限"),
    "max_entry_bp": (float, 80.0, 1.0, 5000.0, "价差上限"),
    "max_rejects": (int, 3, 1, 100, "连续被拒几次就停"),
}
CHOICES = {
    "mode": ("paper", "live"),
    "exec_mode": ("hl_first",),            # 只做「先 Arcus 后 Lighter」：两腿同时发会留下单腿，不提供
    "arcus_order_mode": ("alo", "ioc"),    # alo = Arcus 挂单 0 费率（Post-Only），成交后再吃 Lighter；ioc = 双边吃单
    "maker_pricing": ("penny", "top"),     # penny = 盘口差>=2tick 内插 1 tick 抢排位；top = 贴买一/卖一
    "eval_mode": ("sync", "fresh"),
}
BOOL_FIELDS = (
    "lag_guard",
    "two_way",
    "tight",
    "smart_tight",
    "lt_chase_retry",
    "hl_ws_order",
    "fetch_actual_fees",
)
URL_FIELDS = ("hl_ws_url", "lt_ws_url")
SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,23}$")
WS_URL_RE = re.compile(r"^wss?://[A-Za-z0-9._:/?=&%+-]{3,300}$")


@dataclass
class Settings:
    mode: str = "paper"                # paper = 纸面；live = 实盘
    symbol: str = ""                   # 做哪个币（一次只做一个）
    profit_bp: float = 0.0             # 每单要赚多少 bp（扣完手续费；0 = 保本；可以填负数：认一点成本换成交量）
    order_usd: float = 50.0            # 每单每条腿的名义（美元）
    max_units: int = 10                # 最多叠几单；到了就只平不开
    leverage: int = 3
    fee_rebate_pct: float = 0.0        # Arcus 手续费事后返还的比例（推荐返佣等）；只用来算利润
    # hl_first = 先发 Arcus，按它实际成交了多少再发 Lighter：Arcus 没成交 / 只成交一部分都不会留下单腿。
    exec_mode: str = "hl_first"
    # Arcus 下单方式：alo（默认）= Post-Only 挂单（股票/指数 0 手续费、跳过吃单限速），成交后毫秒级吃 Lighter；
    #                 ioc = 紧限价吃单（股票 2.25bp/边）。「立即全平」一律走 IOC。
    arcus_order_mode: str = "alo"
    maker_pricing: str = "penny"           # penny = 盘口宽>=2tick 内插 1 tick 抢第一顺位；top = 严格贴买一 / 卖一
    maker_timeout_ms: int = 3000           # ALO 挂单最多挂多久（毫秒），超时自动撤单
    maker_cancel_bp: float = 0.5           # 挂单期间若 Lighter 跑偏导致净利低于 门槛 - 此缓冲，立刻撤单防毒单
    # Arcus 紧限价（IOC 模式默认开）：Arcus 那张单的限价 = 信号那一刻看到的价（± hl_tol_bp）。价跑了就不成交，不留仓位、不花手续费。
    tight: bool = True
    # 智能动态紧限价（可选）：开启后在 tight 模式下，自动利用「超出 profit_bp 的剩余利润缓冲」动态放宽 Arcus 限价，
    # 最多不超过 max(hl_tol_bp, 剩余利润 × 0.5) 且封顶 slippage_bp，大幅减少踏空同时锁住目标利润。
    smart_tight: bool = False
    hl_tol_bp: float = 0.0             # 紧限价允许比看到的价差多少 bp；0 = 严格按看到的价
    # 第二腿 Lighter 自动追补（可选）：若 Arcus 已成交但 Lighter 首次 IOC 未成或部分成交，
    # 立即按最新盘口 + 2 倍限价保护毫秒级补齐 1 次剩余缺口，大幅减少单腿停机；仍未补齐则硬停机。
    lt_chase_retry: bool = False
    # 评估模式：fresh（默认）= 任一家盘口变化就评估（两家都是逐笔增量 + 连续性校验，盘口安静 ≠ 过期）；
    #           sync = 只在两家行情到达时间差 <= sync_ms 时评估
    eval_mode: str = "fresh"
    sync_ms: float = 5.0               # sync 模式下两家最新行情的到达时间差上限
    lag_guard: bool = False            # 防假同步（按交易所时间戳回看 Lighter 盘口核对；Arcus 推送延迟小，默认关）
    two_way: bool = True               # 手里有单时反方向的信号也做：平掉一单（亏着也平）
    fast_move_bp: float = 0.0          # 盘口插针保护：300ms 内单边价格剧烈跳变超过此 bp 暂缓新开仓（0 = 关闭）
    slippage_bp: float = 20.0          # IOC 限价 = 盘口吃到的最差一档 ± 它（最差能接受的价，不是成交价）
    baseline_samples: int = 200        # 启动后先采这么多个基差样本；正常基差 = 最近这么多个的中位数
    baseline_interval_ms: int = 500    # 多久采一个
    cooldown_ms: int = 1000            # 两次下单之间至少隔多久
    depth_factor: float = 2.0          # 盘口限价以内的量 >= 下单量 × 它才发单
    dust_usd: float = 11.0             # 两条腿成交量差折成美元不到它，算对冲好了
    max_daily_loss_usd: float = 0.0    # 当天（UTC）已实现亏损到这个数就不再开仓；0 = 不限
    max_entry_bp: float = 80.0         # 价差大得离谱（一边盘口冻住 / 熔断）不开
    max_rejects: int = 3               # 连续几次「两边都被拒」就停下来等人看
    hl_ws_order: bool = True           # Arcus WebSocket 会话模式下单（断线自动回退 REST）
    fetch_actual_fees: bool = True     # 后台异步回填 Arcus 真实手续费（0ms 零延迟影响）
    hl_ws_url: str = ""                # 可选：自定义 Arcus WS 地址（留空 = wss://api.arcus.xyz/v1/ws）
    lt_ws_url: str = ""                # 可选：自定义 Lighter 行情 WS（如免 CloudFront 专线）

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def validated(self, raw: Dict[str, Any]) -> Dict[str, Any]:
        """把面板传来的改动校验成 {字段: 值}；不认识的字段忽略，值不合法抛 ConfigError。"""
        out: Dict[str, Any] = {}
        for key, value in (raw or {}).items():
            if key in NUMBERS:
                kind, _, lo, hi, label = NUMBERS[key]
                try:
                    number = float(value)
                except (TypeError, ValueError):
                    raise ConfigError(f"「{label}」要填数字")
                if number != number or not (lo <= number <= hi):
                    raise ConfigError(f"「{label}」要在 {lo:g} ~ {hi:g} 之间")
                if kind is int:
                    if number != int(number):
                        raise ConfigError(f"「{label}」要填整数")
                    number = int(number)
                out[key] = number
            elif key in CHOICES:
                if value not in CHOICES[key]:
                    raise ConfigError(f"{key} 只能是 {' / '.join(CHOICES[key])}")
                out[key] = value
            elif key in BOOL_FIELDS:
                out[key] = bool(value)
            elif key in URL_FIELDS:
                text = str(value or "").strip()
                if text and not WS_URL_RE.match(text):
                    raise ConfigError(f"{key} 必须是合法的 wss:// 或 ws:// 地址（或留空用官方地址）")
                out[key] = text
            elif key == "symbol":
                text = str(value or "").strip().upper()
                if text and not SYMBOL_RE.match(text):
                    raise ConfigError("币种名字不合法")
                out[key] = text
        return out

    def apply(self, changes: Dict[str, Any]) -> None:
        for key, value in changes.items():
            setattr(self, key, value)

    @classmethod
    def load(cls, path: str) -> "Settings":
        settings = cls()
        raw = load_json(path)
        for key, value in raw.items():        # 一项坏了不连累别的
            try:
                settings.apply(settings.validated({key: value}))
            except ConfigError:
                continue
        return settings

    def save(self, path: str) -> None:
        save_json(path, self.to_dict())


# ---------------------------------------------------------------- 凭据与多账号保险库

HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
PROFILE_NAME_RE = re.compile(r"^[\w\u4e00-\u9fff ._-]{1,32}$")


def _hex_key(value: Any, label: str, lengths: range) -> str:
    text = str(value or "").strip()
    if text.startswith(("0x", "0X")):
        text = text[2:]
    if not text or not HEX_RE.match(text) or len(text) % 2 or len(text) not in lengths:
        raise ConfigError(f"{label} 的格式不对（要十六进制）")
    return text.lower()


def eth_address_of(private_key_hex: str) -> str:
    """把 64 位十六进制当成以太坊私钥算出地址（用来认出「填成了钱包私钥」）。算不出返回空串。"""
    try:
        from coincurve import PrivateKey
        from Crypto.Hash import keccak
        pub = PrivateKey(bytes.fromhex(private_key_hex)).public_key.format(compressed=False)
        h = keccak.new(digest_bits=256)
        h.update(pub[1:])
        return "0x" + h.digest()[12:].hex()
    except Exception:  # noqa: BLE001
        return ""


@dataclass
class Secrets:
    hl_account: str = ""               # Arcus 账户地址（生成 API key 时连接的钱包）
    hl_api_key: str = ""               # Arcus API Signing Key（Ed25519 种子，64 位十六进制）
    hl_account_index: int = 0          # Arcus 子账户序号 0~9
    lt_account_index: Optional[int] = None
    lt_api_key_index: Optional[int] = None
    lt_api_key: str = ""

    @property
    def complete(self) -> bool:
        return bool(self.hl_account and self.hl_api_key and self.lt_api_key
                    and self.lt_account_index is not None and self.lt_api_key_index is not None)

    def merged(self, raw: Dict[str, Any]) -> "Secrets":
        """面板提交的表单 -> 新的一份。私钥 / Token 栏留空 = 沿用已保存的。"""
        raw = raw or {}
        new = Secrets(**asdict(self))
        if "hl_account" in raw:
            address = str(raw.get("hl_account") or "").strip()
            if address and not (address.startswith("0x") and len(address) == 42 and HEX_RE.match(address[2:])):
                raise ConfigError("Arcus 账户地址要是 0x 开头的 42 位地址")
            new.hl_account = address.lower()
        if str(raw.get("hl_api_key") or "").strip():
            new.hl_api_key = _hex_key(raw["hl_api_key"], "Arcus API Signing Key", range(64, 65))
        if "hl_account_index" in raw:
            value = raw.get("hl_account_index")
            try:
                number = int(str(value).strip()) if value is not None and str(value).strip() != "" else 0
            except ValueError:
                raise ConfigError("Arcus 子账户序号要填 0 ~ 9 的整数")
            if not (0 <= number <= 9):
                raise ConfigError("Arcus 子账户序号要在 0 ~ 9 之间")
            new.hl_account_index = number
        for key, label, hi in (("lt_account_index", "Lighter 账户序号", 1 << 48),
                               ("lt_api_key_index", "Lighter API key 序号", 254)):
            if key in raw:
                value = raw.get(key)
                if value is None or str(value).strip() == "":
                    setattr(new, key, None)
                    continue
                try:
                    number = int(str(value).strip())
                except ValueError:
                    raise ConfigError(f"{label} 要填整数")
                if not (0 <= number <= hi):
                    raise ConfigError(f"{label} 要在 0 ~ {hi} 之间")
                setattr(new, key, number)
        if str(raw.get("lt_api_key") or "").strip():
            new.lt_api_key = _hex_key(raw["lt_api_key"], "Lighter API 私钥", range(32, 201))
        if new.hl_account and new.hl_api_key and eth_address_of(new.hl_api_key) == new.hl_account:
            raise ConfigError("你填的是钱包自己的私钥，这里不收（它能提币）。请到 app.arcus.xyz 生成 API key，"
                              "填生成时只显示一次的「API Signing Key」。")
        return new

    def public(self) -> Dict[str, Any]:
        """给面板看的：只有「填没填」，没有任何私钥或 Token。"""
        pub = ""
        if self.hl_api_key:
            try:
                from .arcus_sign import public_of
                pub = public_of(self.hl_api_key)
            except ValueError:
                pub = ""
        return {
            "hl_account": self.hl_account,
            "hl_account_index": self.hl_account_index,
            "hl_key_set": bool(self.hl_api_key),
            "hl_api_wallet": pub,             # Arcus 公钥（= 网页上显示的 API Key），不是私钥
            "lt_account_index": self.lt_account_index,
            "lt_api_key_index": self.lt_api_key_index,
            "lt_key_set": bool(self.lt_api_key),
            "complete": self.complete,
        }

    def values(self) -> List[str]:
        """要从任何对外文字里抹掉的敏感凭据。"""
        return [v for v in (self.hl_api_key, self.lt_api_key) if v]

    def ar_config(self, *, use_ws_order: bool = True) -> ArcusConfig:
        return ArcusConfig(address=self.hl_account, account_index=self.hl_account_index,
                           api_signing_key=self.hl_api_key, use_ws_order=use_ws_order)

    def lt_config(self, signer_lib: str) -> LighterConfig:
        return LighterConfig(account_index=self.lt_account_index, api_key_index=self.lt_api_key_index,
                             api_private_key=self.lt_api_key, signer_lib=signer_lib)

    @classmethod
    def load(cls, path: str) -> "Secrets":
        raw = load_encrypted_json(path)
        try:
            return cls().merged(raw)
        except ConfigError:
            return cls()

    def save(self, path: str) -> None:
        save_encrypted_json(path, asdict(self))


class ProfileBook:
    """多账号加密配置库（AES-256-GCM）。始终与当前生效的 Secrets 保持同步。"""

    def __init__(self, profiles_path: str, legacy_secrets_path: str):
        self.path = profiles_path
        self.legacy_path = legacy_secrets_path
        self.active_id: str = "default"
        self.profiles: Dict[str, Dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        raw = load_encrypted_json(self.path)
        items = raw.get("profiles") if isinstance(raw, dict) else None
        if isinstance(items, dict) and items:
            for pid, entry in items.items():
                if not isinstance(entry, dict):
                    continue
                name = str(entry.get("name") or pid)[:32]
                try:
                    sec = Secrets().merged(entry.get("secrets") or {})
                except ConfigError:
                    sec = Secrets()
                self.profiles[str(pid)] = {"name": name, "secrets": sec}
            active = str(raw.get("active_id") or "")
            self.active_id = active if active in self.profiles else next(iter(self.profiles))
        else:
            sec = Secrets.load(self.legacy_path)
            self.active_id = "default"
            self.profiles = {"default": {"name": "默认主号", "secrets": sec}}

    @property
    def active_secrets(self) -> Secrets:
        return self.profiles[self.active_id]["secrets"]

    @property
    def active_name(self) -> str:
        return str(self.profiles[self.active_id]["name"])

    def save(self) -> None:
        payload = {
            "active_id": self.active_id,
            "profiles": {
                pid: {"name": entry["name"], "secrets": asdict(entry["secrets"])}
                for pid, entry in self.profiles.items()
            },
        }
        save_encrypted_json(self.path, payload)
        self.active_secrets.save(self.legacy_path)

    def update_active(self, raw: Dict[str, Any], name: Optional[str] = None) -> Secrets:
        entry = self.profiles[self.active_id]
        if name is not None:
            clean = str(name).strip()
            if clean:
                if not PROFILE_NAME_RE.match(clean):
                    raise ConfigError("账号名称长度 1~32，仅支持中英文、数字、空格与 _.-")
                entry["name"] = clean
        entry["secrets"] = entry["secrets"].merged(raw)
        self.save()
        return entry["secrets"]

    def create(self, name: str, raw: Optional[Dict[str, Any]] = None, activate: bool = True) -> str:
        clean = str(name or "").strip()
        if not clean or not PROFILE_NAME_RE.match(clean):
            raise ConfigError("账号名称长度 1~32，仅支持中英文、数字、空格与 _.-")
        if len(self.profiles) >= 30:
            raise ConfigError("最多保存 30 套账号配置")
        pid = "acc_" + pysecrets.token_hex(4)
        sec = Secrets().merged(raw or {})
        self.profiles[pid] = {"name": clean, "secrets": sec}
        if activate:
            self.active_id = pid
        self.save()
        return pid

    def switch(self, pid: str) -> Secrets:
        if pid not in self.profiles:
            raise ConfigError("找不到这个账号配置")
        self.active_id = pid
        self.save()
        return self.active_secrets

    def rename(self, pid: str, name: str) -> None:
        if pid not in self.profiles:
            raise ConfigError("找不到这个账号配置")
        clean = str(name or "").strip()
        if not clean or not PROFILE_NAME_RE.match(clean):
            raise ConfigError("账号名称长度 1~32，仅支持中英文、数字、空格与 _.-")
        self.profiles[pid]["name"] = clean
        self.save()

    def delete(self, pid: str) -> None:
        if pid not in self.profiles:
            raise ConfigError("找不到这个账号配置")
        if len(self.profiles) <= 1:
            raise ConfigError("至少保留一套账号配置")
        if pid == self.active_id:
            raise ConfigError("不能删除当前正在使用的账号，请先切换到别的账号")
        del self.profiles[pid]
        self.save()

    def all_values(self) -> List[str]:
        vals: List[str] = []
        for entry in self.profiles.values():
            vals.extend(entry["secrets"].values())
        return vals

    def public_list(self) -> List[Dict[str, Any]]:
        out = []
        for pid, entry in self.profiles.items():
            pub = entry["secrets"].public()
            out.append({
                "id": pid,
                "name": entry["name"],
                "active": pid == self.active_id,
                "complete": pub["complete"],
                "hl_account": pub["hl_account"],
                "lt_account_index": pub["lt_account_index"],
            })
        return out


def redact(text: Any, secrets: Optional[Union[Secrets, ProfileBook]]) -> str:
    out = str(text)
    if secrets is None:
        return out
    vals = secrets.all_values() if isinstance(secrets, ProfileBook) else secrets.values()
    for value in vals:
        if value:
            out = out.replace(value, "***").replace(value.upper(), "***")
    return out
