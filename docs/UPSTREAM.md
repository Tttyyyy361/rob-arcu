# 接口与设计速查（Lighter RH ↔ Arcus）

参考上游 `a3165458/arb-bot`（`crates/exec/src/arcus_broker.rs`、`crates/exec/src/arcus_broker/order_feed.rs`、`crates/venues/src/arcus.rs`、`crates/exec/src/lighter_broker.rs`）以及 Arcus / Lighter 官方接口文档并实测核对。

## 一、Arcus 接口（`https://api.arcus.xyz` / `wss://api.arcus.xyz/v1/ws`）

| 用途 | 接口 |
| --- | --- |
| 市场列表、精度、分段 tick、费率、盘后边界 | `GET /v1/markets`（股票/指数/商品实测 `effectiveTakerFeePpm = 225` 即 2.25bp，加密 450 即 4.5bp，挂单 0） |
| 服务器时间（校准纳秒时钟） | `GET /v1/time` → `{"timeNs": ...}` |
| 行情（事件驱动逐笔增量） | `wss://api.arcus.xyz/v1/ws?compression=0`，订阅 `l2OrderbookUpdates`（`lastSequenceId` 严格 +1，断层自动临时订阅 `l2Orderbook` 快照重建） |
| 下单（WS 会话模式优先） | `wss://api.arcus.xyz/v1/ws?session=1&compression=0`，`type: "post"`, `request.type: "placeOrder"`；断线自动回退 `POST /v1/placeOrder?address=0x...` |
| 订单成交推送 | 同一会话 WS 订阅 `orders`（`accountIndex`, `snapshot: false`），撮合后约 15ms 推到；轮询 `GET /v1/order/{orderId}` 兜底 |
| 撤单（连接时签名自检） | `POST /v1/cancelOrder?address=0x...`（按未用过的 `clientId` 撤单：202 / 404 = 签名通过，401 = 签名失败） |
| 杠杆（逐仓 + 整数杠杆） | 先读 `GET /v1/leverages?address=&accountIndex=&market=`，不一致才调 `POST /v1/setLeverage`（权重 125） |
| 账户 / 持仓 / 成交明细 | `GET /v1/account`（`freeCollateral` / `equity`）、`GET /v1/positions`、`GET /v1/fills`（后台异步回填实际手续费）、`GET /v1/orders` |

- **签名（Ed25519 RFC 8032）**：
  - Scheme 1（`placeOrder` / `cancelOrder`）：对按键名排序的紧凑整型 JSON 签名，会话模式在 `s` 和 `t` 之间（或撤单 `op` 和 `v` 之间）加 `"sid":"<session_id>"`，`session_id` 只进签名不进请求体。价格整数一律按顶层 `tickSize` 换算，同时满足当前价格段 `tickTiers`。
  - Scheme 2（`setLeverage` 等）：`纳秒时间戳 + 动作名 + 规范 JSON(body)`。
- **挂单 ALO（Post-Only，默认模式）**：`timeInForce: "ALO"`（签名 `"t": 3`），股票/指数/商品类 `effectiveMakerFeePpm = 0`（0 手续费），且跳过 Arcus 吃单限速（speed bump）。若挂单价会立即吃单，交易所回 `REJECTED` + `POST_ONLY_WOULD_CROSS`（按作废处理，0 费用 0 仓位）。由于 Arcus 没有断线自动撤单，挂单期间通过 `orders` 推送 + 事件驱动防逆向检查，一旦触发撤单或部分成交，立刻发高优先级 `cancelOrder`（WS 会话模式优先、REST 兜底）并严格确认终态。
- **IOC 状态口径**：`REJECTED` + `IOC_CANCELED`（或 `COULD_NOT_FILL`）且 `filledSize == 0` = 没吃到对手盘（按作废处理，不算拒单）。`goodTilTime` 对 IOC 与 ALO 均必填且须 ≥ 1 个月后（取 40 天）。

## 二、Lighter（Robinhood Chain，`https://api.rh.lighter.xyz` / `wss://api.rh.lighter.xyz/stream`）

| 用途 | 接口 |
| --- | --- |
| 市场列表、精度、最小下单量、状态 | `GET /api/v1/orderBookDetails` |
| 行情 / 成交推送 | `wss://api.rh.lighter.xyz/stream`，订阅 `order_book/{market_id}` 与 `account_all_trades/{account_index}` |
| nonce / 下单 / 改杠杆 | `GET /api/v1/nextNonce`、`POST /api/v1/sendTx`（官方 `lighter-signer-linux-amd64.so` v1.0.16 签名） |
| 账户 / 订单 / 费率档位 | `GET /api/v1/account`、`GET /api/v1/accountOrders`、`GET /api/v1/accountLimits` |

- 标准账户吃单 0 手续费、固定约 300ms 撮合延迟；REST 限频 60 次/分钟（含下单，下单上限 40 次/分钟），本地严格记账留足余量。
