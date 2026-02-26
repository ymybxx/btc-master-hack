# 指标含义说明

本文梳理当前实时指标服务中所有已注册指标的语义、产出字段与典型用途，便于前端、策略或外部 LLM 对接时快速理解指标准确含义。若新增计算器，请同步在此文档维护说明。

---

## `trade_price`

- **数据通道**：`spot_trades`、`futures_trades`
- **默认聚合周期**：`1m`、`5m`、`30m`、`1h`，不指定 `timeframe` 时返回逐笔粒度
- **语义**：对逐笔成交实时归并，输出基础 OHLCV、成交额及主动买卖量。聚合窗口中做多/做空主动量分别累加，并计算订单流不平衡（OFI）衡量买卖盘占比。
- **字段**
  - `open/high/low/close`：窗口内第一笔、最高价、最低价、最后一笔
  - `volume`：成交量（数量之和）
  - `turnover`：成交额（`price * quantity` 求和）
  - `trade_count`：窗口内成交笔数
  - `buy_volume` / `sell_volume`：根据 `side` 拆分的主动买/卖量
  - `ofi`：`(buy_volume - sell_volume) / (buy_volume + sell_volume)`；逐笔模式下表示单笔方向（`±1`）
  - 逐笔模式额外携带 `price/quantity/notional/side`，有 `trade_id`、`symbol` 时原样透传
- **使用提示**：搭配 WebSocket 可实时驱动 K 线、成交点状流；`ofi` 是 LLM 做多空判断的直接特征，可截取最近 N 个窗口作为上下文。

---

## `orderbook_spread_deviation`

- **数据通道**：`spot_orderbook`、`futures_orderbook`
- **默认聚合周期**：`1m`、`5m`、`30m`、`1h`
- **语义**：跟踪买一/卖一价差是否持续超过阈值（默认现货 1.1bps、合约 11bps），记录每次偏移的次数与累计偏离幅度，可洞察流动性枯竭或单边扫单。
- **字段**
  - `positive_count` / `negative_count`：价差向上/向下偏移的事件次数，连续跨窗仍仅记一次
  - `positive_total` / `negative_total`：偏移过程累计的价差增量（与价格同单位）
- **检测逻辑**：以偏移前一秒的 `best_bid/best_ask` 为基准，若 spread 持续大于阈值则累计；快照间隔超过 2 秒或 spread 回落则视为事件结束。
- **使用提示**：用于监控盘口被拉宽、交易所限流或做市撤单，可与 `orderbook_layer_obi` 组合判断缺口是否伴随深度变化。

---

## `orderbook_layer_obi`

- **数据通道**：`spot_orderbook`、`futures_orderbook`
- **默认聚合周期**：`1m`、`5m`、`1h`（逐点模式返回每档）
- **语义**：围绕当前中间价 `(bid+ask)/2`，在多组 ±bps 区间内累计买单/卖单深度，并计算订单簿不平衡（Order Book Imbalance, OBI）。
- **字段**
  - `mid_price`：当期中间价
  - `obi_bp_<layer>`：在 ±`layer` bps 范围内 `(bid_vol - ask_vol)/(bid_vol + ask_vol)`
  - `bid_vol_bp_<layer>` / `ask_vol_bp_<layer>`：对应区间内买单/卖单体量
  - `depth_vol_bp_<layer>`：区间内总深度
- **层级配置**：默认 `layers_bps=(1,3,10,30)`，如需更细/更宽可在实例化计算器时传入。指标本身对每个窗口取平均值，平滑掉抖动。
- **使用提示**：可直接驱动“多层流动性热力图”，帮助 LLM 判断某档附近的挂单偏向；当 `obi_bp_1` 与 `obi_bp_30` 方向相反时，意味浅层与深层流动性出现背离。

---

## `option_premium_imbalance`

- **数据通道**：`option_trades`
- **默认聚合周期**：`1m`、`5m`、`30m`、`1h`
- **语义**：仅统计主动买单（`side=buy`），利用 Black-Scholes delta 估算单笔权利金支出，比较 Call 与 Put 的买盘强弱，衡量期权资金流向。
- **字段**
  - `call_buy_premium`：窗口内所有 Call 买单的权利金合计
  - `put_buy_premium`：窗口内所有 Put 买单的权利金合计
  - `premium_imbalance`：`(call - put) / (call + put + 1e-9)`，范围 `[-1,1]`
- **计算细节**：需要 `price/quantity/contracts/iv/index_price/strike/expiry` 等字段；若缺失或 `side != buy` 则跳过。权利金公式 `|delta| * price * contracts * underlying`。
- **使用提示**：当 `premium_imbalance` 持续为正并放量，说明 Call 买盘显著；可配合基础成交指标判断现货/期货是否同步走强。

---

## `open_interest`

- **数据通道**：`futures_open_interest`
- **默认聚合周期**：`1m`、`5m`、`15m`、`1h`、`1d`；逐点模式保留每次上游推送
- **语义**：记录期货永续合约或交割合约的未平仓量，并在聚合窗口中取“最新值”作为代表，避免均值造成失真。
- **字段**
  - `open_interest`：窗口末端的未平仓量
  - `symbol`：可选，透传合约名称
- **使用提示**：Open interest 上升通常代表增仓，可与 `trade_price` 的 `close`/`ofi` 对照判断是否为多头增仓或空头增仓；也可作为 LLM 判断过度杠杆的提示信号。

---

## 多空比系列

这些指标共用 `futures_long_short_ratio` 数据源，差异仅在筛选的 `ratio_type`：

| 指标 | ratio_type | 含义 |
| ---- | ---------- | ---- |
| `top_trader_position_ratio` | `TOP_TRADER` | 统计头部账户（按持仓量）多空比 |
| `top_trader_account_ratio` | `TOP_ACCOUNT` | 统计头部账户数量的多空比 |
| `global_account_ratio` | `GLOBAL_ACCOUNT` | 全量账户多空比 |

- **默认聚合周期**：`1m`、`5m`、`15m`、`1h`、`1d`
- **字段**
  - `ratio`：窗口末端的多空比，通常 >1 表示多头占优
  - `symbol`：可选合约名
- **使用提示**：当 `top_trader_position_ratio` 大幅领先 `global_account_ratio` 时，可以解读为大户与散户出现方向性分歧；LLM 可结合 open interest、价格走势推理潜在 squeeze。

---

## 文档维护建议

- 任何新增指标应补充：数据通道、默认周期、产出字段表、计算/阈值说明、典型使用场景。
- 若对现有指标的字段或算法做调整，请同步更新本文件与 `docs/REALTIME_INDICATOR_API.md`，保持前后端、策略与文档一致。
  
