## AI Prompt 生成说明

本文档描述如何从指标历史生成 prompt 输入，以及每一步压缩的原因。
实现位于 `ai/prompt_builder.py`。

### 目标
- 覆盖现货、期货、期权的市场全貌。
- 将大体量时间序列压缩为高信息密度特征。
- 通过 schema 强约束，让 LLM 只做决策不做计算。

### 时间范围
默认使用 `history_hours` 拉取最近一段历史。如果提供 `start/end`，
则以时间区间为准，并将其透传给 `IndicatorService.get_history`。

### 控制参数
- top_k_events：事件总数上限（默认 20）
- per_type_top_k_events：每类事件保留数量（默认 3）
- recent_bars：每个序列保留最近 N 根（默认 5）

### Symbol 约定
Symbol 按通道独立解析，遵循 `docs/REALTIME_INDICATOR_API.md` 约定：
- 现货通道：`{BASE}-{QUOTE}`（示例 `BTC-USDT`）
- 期货/永续通道：`{BASE}-{QUOTE}-PERP`（示例 `BTC-USDT-PERP`）
- 期权通道：`{BASE}`（示例 `BTC`）

可传入 symbol hint 与显式覆盖，最终按通道落地。

### FeaturePack（压缩特征）
特征按 timeframe 计算，按市场分组：

1) spot
2) futures
3) derivatives
4) regime

每组控制在 15~30 个数左右，来自现有指标，避免 LLM 重算。

#### spot/futures 特征
来源：`trade_price`、`orderbook_layer_obi`、`orderbook_spread_deviation`

以下字段为 per-timeframe 压缩结果，均取窗口内最新值或聚合值：

- price.close：`trade_price.close`（若无 close 则用逐笔 `price` 最新值）
- price.return_1：`close.pct_change()` 最新值
- price.return_3：最近 3 根 `return_1` 之和
- price.volume：`trade_price.volume` 最新值
- price.trade_count：`trade_price.trade_count` 最新值
- price.range_pct：`(high-low)/close` 最新值

- trend.ema_fast：`EMA(close, span=12)` 最新值
- trend.ema_slow：`EMA(close, span=26)` 最新值
- trend.ema_slope：`(EMA(close,12)[-1] - EMA(close,12)[-6]) / EMA(close,12)[-6]`
- trend.trend_score：`(close[-1] - ema_slow) / ema_slow`

- momentum.rsi：`RSI(close, period=14)` 最新值
- momentum.macd_hist：`EMA(close,12) - EMA(close,26) - EMA(EMA(close,12)-EMA(close,26),9)` 最新值
- momentum.momentum_score：`zscore(returns, window=50)` 最新值

- flow.ofi_z：`zscore(trade_price.ofi, window=50)` 最新值
- flow.volume_z：`zscore(volume, window=50)` 最新值
- flow.obi_imbalance_min：`orderbook_layer_obi` 最小 bps 档位 `obi_bp_*` 最新值
- flow.obi_imbalance_max：`orderbook_layer_obi` 最大 bps 档位 `obi_bp_*` 最新值
- flow.depth_vol_min：最小 bps 档位 `depth_vol_bp_*` 最新值
- flow.depth_vol_max：最大 bps 档位 `depth_vol_bp_*` 最新值
- flow.depth_imbalance_min：`(bid_vol_bp_min - ask_vol_bp_min)/(bid+ask)` 最新值
- flow.depth_imbalance_max：`(bid_vol_bp_max - ask_vol_bp_max)/(bid+ask)` 最新值
- flow.obi_layers：所有 bps 档位的 `obi_bp_*` 最新值映射
- flow.depth_vol_layers：所有 bps 档位的 `depth_vol_bp_*` 最新值映射
- flow.depth_imbalance_layers：所有 bps 档位的深度不平衡映射
- flow.recent_obi：最小/最大档位的 OBI/深度最近序列
- flow.cvd_delta：`sum(buy_volume - sell_volume, last 20 bars)`

- spread.positive_total：`orderbook_spread_deviation.positive_total` 最新值
- spread.negative_total：`orderbook_spread_deviation.negative_total` 最新值
- spread.net：`positive_total - negative_total`

原因：trade 覆盖价格与成交，orderbook 覆盖深度倾向，
spread deviation 反映流动性压力，组合后能较完整反映现货/期货结构。

#### derivatives 特征
来源：`open_interest`、`long_short_ratio`、`option_premium_imbalance`

- oi_z：`zscore(open_interest, window=50)` 最新值
- oi_delta：`open_interest.diff()` 最新值
- oi_delta_z：`zscore(open_interest.diff(), window=50)` 最新值
- top_trader_position_ratio：`top_trader_position_ratio.ratio` 最新值
- top_trader_account_ratio：`top_trader_account_ratio.ratio` 最新值
- global_account_ratio：`global_account_ratio.ratio` 最新值
- ratio_delta：`global_account_ratio.ratio.diff()` 最新值
- premium_imbalance：`premium_imbalance` 最新值
- premium_imbalance_z：`zscore(option_premium_imbalance.premium_imbalance, window=50)` 最新值

原因：这些指标覆盖杠杆、仓位与期权流向，可用于验证或领先价格信号。

#### regime 特征
基于收益与成交量：
- volatility：`std(returns)`（本 timeframe 内收益标准差）
- liquidity_z：`zscore(volume, window=50)` 最新值

#### recent 序列
若 `recent_bars > 0`，会额外输出最近 N 根的简短序列：
- spot/futures: close/return_1/volume/ofi/spread_net
- OBI: min/max 档位的 obi/depth_vol/depth_imbalance
- derivatives: open_interest/oi_delta/global_ratio/premium_imbalance
- regime: returns/volume

原因：同一信号在不同波动/流动性环境下可靠性不同，必须显式告诉模型。

### Events（时间序列 -> 事件列表）
高频但信息密度低的序列被压缩成事件：

事件格式：
`timestamp | event_type | strength | direction | description`

当前事件来源：
- price move（收益）
	- spot/futures trade_price
- orderbook imbalance（obi）
	- orderbook_layer_obi（最小/最大 bps 档位各自生成事件）
- open interest change（delta）
	- open_interest
- ratio shift（delta）
	- top/global long_short_ratio
- options premium imbalance
	- option_premium_imbalance
- spread deviation（正负净值）
	- orderbook_spread_deviation

事件通过窗口 z-score 筛选，取 Top-K 强度，降低 prompt 体积。

### Coverage（数据完整性）
覆盖信息包含：
- 指标名、timeframe、symbol
- 行数
- 起止时间
- last_bar_partial（最后一根是否未收盘）

原因：提示是否存在缺失或过期数据，便于模型在数据不足时降低决策权重。

### 输出 Schema
prompt 末尾使用严格 JSON schema：
- action：long/short/flat
- confidence
- reason（引用事件/特征）
- invalidation（推翻条件）
- entry_type（breakout/pullback/chase/none）

原因：要求 LLM 只做交易决策，不做任何计算或扩展指标。
