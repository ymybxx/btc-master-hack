# 实时指标前端接入指引

本文档介绍如何通过新提供的指标服务接口为前端应用加载历史指标并接收实时推送。接口基于 REST + WebSocket，使用 `aiohttp` 实现，默认部署在 `0.0.0.0:8080`，可通过 `IndicatorAPIServer` 自定义。

## 1. 服务初始化

```python
import asyncio

from indicators.api import IndicatorAPIServer
from indicators.engine import IndicatorService


async def main() -> None:
    service = IndicatorService()

    configs = [
        {"table_name": "spot_trades", "symbol": "BTC-USDT"},
        {"table_name": "spot_orderbook", "symbol": "BTC-USDT"},
        {"table_name": "futures_open_interest", "symbol": "BTC-USDT-PERP"},
        {"table_name": "futures_long_short_ratio", "symbol": "BTC-USDT-PERP"},
    ]

    # 持续回放 ClickHouse 历史并监听实时增量
    asyncio.create_task(service.run_stream(configs))

    server = IndicatorAPIServer(service)
    await server.start(host="0.0.0.0", port=8080)

    try:
        while True:
            await asyncio.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        await server.stop()


if __name__ == "__main__":
    asyncio.run(main())
```

> **提示**：`configs` 与 `RealTimeDataStream` 保持一致，按需补充现货/期货/期权的交易与盘口表；`IndicatorService` 默认已注册逐笔成交与盘口指标，可通过 `service.engine.register_calculator(...)` 扩展。

> **批量配置**：`batch_size` 控制一次处理的最大记录数（历史/实时统一，超出会分批排队）。实时流在 `idle_flush_interval`（默认 1 秒）内若没有新数据也会强制推送当前缓存，避免小批次长时间阻塞。如果不同表需要不同的批量大小（例如 `spot_orderbook` 100、逐笔成交 1000），在 `configs` 中传入 `batch_size` 即可覆盖默认值，也可以在创建 `RealTimeDataStream(batch_overrides={"orderbook": {"batch_size": 100}})` 时按表名/关键字提供全局覆盖。

## 2. REST API

### 2.1 查询指标目录

```
GET /api/indicators
```

返回示例：

```json
{
  "trade_price": {
    "spot_trades": ["1m", "5m", "1h"],
    "futures_trades": ["1m", "5m", "1h"]
  },
  "orderbook_spread_deviation": {
    "spot_orderbook": ["1m", "1h"]
  },
  "orderbook_layer_obi": {
    "spot_orderbook": ["1m", "5m", "1h"]
  },
  "option_premium_imbalance": {
    "option_trades": ["1m", "5m", "1h"]
  },
  "open_interest": {
    "futures_open_interest": ["1m", "5m", "1h", "1d"]
  },
  "top_trader_position_ratio": {
    "futures_long_short_ratio": ["1m", "5m", "1h", "1d"]
  },
  "top_trader_account_ratio": {
    "futures_long_short_ratio": ["1m", "5m", "1h", "1d"]
  },
  "global_account_ratio": {
    "futures_long_short_ratio": ["1m", "5m", "1h", "1d"]
  }
}
```

`orderbook_spread_deviation` 会输出 `positive_count`、`negative_count`、`positive_total`、`negative_total` 四个字段，分别表示当前周期内价差偏移的次数与累计偏移值（正向/负向）。偏移判断基于偏移开始前一秒的买一、卖一价格，后续每次比较都独立跟踪 Ask/Bid 的变化量，直到价差回落到阈值内重新归零；若相邻快照间隔超过 2 秒，则视为数据缺口，会跳过本次计算并重置基准。

`trade_price` 是最常用的逐笔指标，默认聚合出 OHLCV、成交额与笔数，并补充做多/做空主动量：`buy_volume`、`sell_volume`。此外新增 `ofi`（Order-Flow Imbalance）字段，归一化公式为 `(buy_volume - sell_volume) / (buy_volume + sell_volume)`，取值区间 `[-1, 1]`，能够直接反映某周期内主动买盘/卖盘的占比。若请求不带 `timeframe`，则返回逐笔粒度，字段包含 `price`、`quantity`、`notional`、`side`、`buy_volume`、`sell_volume`、`ofi`（以及上游附带的 `symbol`、`trade_id` 等列），便于前端直接绘制点状流向。

**字段释义与接入示例**

- `positive_count`：价差向上突破（卖一抬升或买一下移）并持续超过阈值的次数，每段连续偏移记一次。
- `negative_count`：价差向下/倒挂的次数（卖一下移或买一抬升）。
- `positive_total`：所有正向偏移的累计幅度，单位与价格一致。
- `negative_total`：所有负向偏移的累计幅度，通常为负值。

REST 查询示例：

```
GET /api/indicators/orderbook_spread_deviation/history?channel=spot_orderbook&timeframe=1h&hours=24
```

响应片段：

```json
{
  "type": "history",
  "indicator": "orderbook_spread_deviation",
  "channel": "spot_orderbook",
  "timeframe": "1h",
  "cursor_field": "index",
  "cursor": "2025-01-18T08:00:00.000000Z",
  "records": [
    {
      "index": "2025-01-18T08:00:00.000000Z",
      "positive_count": 3,
      "negative_count": 1,
      "positive_total": 0.145,
      "negative_total": -0.012
    }
  ]
}
```

WebSocket 订阅时将 `indicator` 设为 `orderbook_spread_deviation`，`channel=spot_orderbook`，可选带上 `timeframe` 与 `history_hours`。收到的 `history/update` 即可驱动偏移次数、幅度的实时看板。

`orderbook_layer_obi` 使用中间价 `(bid+ask)/2`，在可配置的 BPS（默认 1/3/10/30）范围内分别计算订单簿不平衡度。输出字段包括 `mid_price`、`obi_bp_<layer>` 以及新增的 `bid_vol_bp_<layer>` / `ask_vol_bp_<layer>` / `depth_vol_bp_<layer>`，例如 `obi_bp_1` 表示在 ±1bps 区间内的 `(bid_vol - ask_vol)/(bid_vol + ask_vol)`，`bid_vol_bp_1`、`ask_vol_bp_1`、`depth_vol_bp_1` 则分别记录该区间内的买单、卖单与总深度，便于前端直接渲染深度条。

常见字段：

- `mid_price`：当前快照的中间价。
- `obi_bp_<layer>`：在 ±`layer` bps 区间内的订单簿不平衡值，范围 `[-1, 1]`。
- `bid_vol_bp_<layer>` / `ask_vol_bp_<layer>`：对应区间内聚合的买单/卖单总量。
- `depth_vol_bp_<layer>`：对应区间内买卖合计的深度。

REST 查询示例：

```
GET /api/indicators/orderbook_layer_obi/history?channel=spot_orderbook&timeframe=5m&hours=6
```

响应片段：

```json
{
  "type": "history",
  "indicator": "orderbook_layer_obi",
  "channel": "spot_orderbook",
  "timeframe": "5m",
  "records": [
    {
      "index": "2025-01-18T10:15:00.000000Z",
      "mid_price": 38250.12,
      "obi_bp_1": 0.12,
      "obi_bp_3": -0.05,
      "obi_bp_10": -0.01,
      "obi_bp_30": 0.20,
      "bid_vol_bp_1": 12.4,
      "ask_vol_bp_1": 10.9,
      "depth_vol_bp_1": 23.3
    }
  ],
  "cursor_field": "index",
  "cursor": "2025-01-18T10:15:00.000000Z"
}
```

WebSocket 订阅时设置 `indicator=orderbook_layer_obi`、`channel=spot_orderbook`，可按需指定 `timeframe` 或自定义 `layers_bps`（在部署时通过 `OrderBookLayerOBIIndicator(layers_bps=(...))` 配置）。实时推送直接携带各层 `obi_bp_*`，适合驱动深度分布或流动性监控面板。

`option_premium_imbalance` 针对 `option_trades`，会基于 Black-Scholes delta 估算主动买方（`side=buy`）支付的权利金：`
BuyPremium = price * contracts * |delta|`。分别聚合 Call 与 Put 的买入权利金（`call_buy_premium`、`put_buy_premium`），并输出不平衡度 `(call - put) / (call + put)`。需要 `symbol`、`iv`、`index_price`、`side` 等字段，聚合阶段对权利金求和再计算比例，可用于观察某周期内 Call/Put 买盘力量。

字段说明：

- `call_buy_premium`：周期内所有 Call 主动买入的权利金之和。
- `put_buy_premium`：周期内所有 Put 主动买入的权利金之和。
- `premium_imbalance`：`(call - put) / (call + put + 1e-9)`，表示 Call/Put 买盘偏向。

REST 示例：

```
GET /api/indicators/option_premium_imbalance/history?channel=option_trades&timeframe=5m&hours=12
```

返回：

```json
{
  "type": "history",
  "indicator": "option_premium_imbalance",
  "channel": "option_trades",
  "timeframe": "5m",
  "records": [
    {
      "index": "2025-01-18T10:15:00.000000Z",
      "call_buy_premium": 125.4,
      "put_buy_premium": 87.9,
      "premium_imbalance": 0.175
    }
  ],
  "cursor_field": "index",
  "cursor": "2025-01-18T10:15:00.000000Z"
}
```

WebSocket 订阅方式：`indicator=option_premium_imbalance`、`channel=option_trades`，可搭配 `history_hours`/`timeframe`。实时 `update` 将持续推送最新 Call/Put 权利金及其不平衡度，用于监控期权资金流向。

`open_interest` 指标依赖 `futures_open_interest` 表，原始数据来自 `futures_open_interest_sync` 和 `futures_open_interest_repair`。实时通道会保留毫秒级逐点值，并支持 1m/5m/15m/1h/1d 重采样。重采样方式为“取窗口内最新值”，因此每个聚合窗口只保留该时间段内最新的 open interest。

字段说明：

- `open_interest`：窗口内的最新未平仓合约量。
- `symbol`：可选，传递上游 symbol（例如 `BTC-USDT-PERP`）。

REST 示例：

```
GET /api/indicators/open_interest/history?channel=futures_open_interest&timeframe=5m&hours=24
```

响应片段：

```json
{
  "type": "history",
  "indicator": "open_interest",
  "channel": "futures_open_interest",
  "timeframe": "5m",
  "cursor_field": "index",
  "cursor": "2025-01-18T10:15:00.000000Z",
  "records": [
    {
      "index": "2025-01-18T10:15:00.000000Z",
      "open_interest": 54673.12,
      "symbol": "BTC-USDT-PERP"
    }
  ]
}
```

当未指定 `timeframe` 时，将返回逐点 open interest（1 秒级或更细，取决于同步频率），可用于实时曲线。WebSocket 订阅方式：`indicator=open_interest`、`channel=futures_open_interest`，可选 `timeframe` 与 `history_hours`，推送语义与其他指标一致。

`top_trader_position_ratio`、`top_trader_account_ratio`、`global_account_ratio` 指标共用 `futures_long_short_ratio` 表。上游 `ratio_type` 会区分 TOP_TRADER（大户持仓量）、TOP_ACCOUNT（大户账户数）与 GLOBAL_ACCOUNT（全市场账户数），指标计算器仅保留各自类型的数据，并在每个窗口取“最后一个”多空比值。

字段说明：

- `ratio`：窗口内的最新多空比。
- `symbol`：可选，传递交易对/合约名。

REST 示例：

```
GET /api/indicators/top_trader_position_ratio/history?channel=futures_long_short_ratio&timeframe=5m&hours=12
```

响应：

```json
{
  "type": "history",
  "indicator": "top_trader_position_ratio",
  "channel": "futures_long_short_ratio",
  "timeframe": "5m",
  "cursor_field": "index",
  "cursor": "2025-01-18T10:15:00.000000Z",
  "records": [
    {
      "index": "2025-01-18T10:15:00.000000Z",
      "ratio": 1.87,
      "symbol": "BTC-USDT-PERP"
    }
  ]
}
```

另外两个指标 (`top_trader_account_ratio`、`global_account_ratio`) 只需替换 `indicator` 参数即可。WebSocket 订阅方式同样设置 `indicator=<目标指标>`、`channel=futures_long_short_ratio`，可选 `timeframe` 与 `history_hours`。

### 2.2 拉取历史数据

```
GET /api/indicators/{indicator}/history?channel=spot_trades&hours=6&timeframe=1m
```

- `indicator`：指标名称（如 `trade_price`）。
- `channel`：数据通道，取值为 `DataChannel` 的枚举值（如 `spot_trades`、`futures_orderbook`）。
- `hours`：回溯时长（>=1，默认 1 小时）。
- `timeframe`：可选，聚合周期，使用 `TimeFrame` 的 `label` 或 `value`（如 `1m`、`1h`）。

响应示例：

```json
{
  "type": "history",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "timeframe": "1m",
  "cursor_field": "index",
  "cursor": "2025-01-18T09:00:00.000000Z",
  "records": [
    {
      "index": "2025-01-18T09:00:00.000000Z",
      "open": 30101.2,
      "high": 30122.5,
      "low": 30098.1,
      "close": 30111.2,
      "volume": 125.4,
      "turnover": 3778112.28,
      "trade_count": 352,
      "buy_volume": 72.1,
      "sell_volume": 53.3,
      "ofi": 0.1507
    }
  ]
}
```

当未指定 `timeframe` 时返回原始粒度的指标数据，例如单笔成交会包含 `{ "price": 30111.2, "quantity": 0.25, "notional": 7527.8, "side": "buy", "buy_volume": 0.25, "sell_volume": 0.0, "ofi": 1 }`。`cursor` 表示历史结果的末尾游标，后续 WebSocket 更新将保证严格递增。

### 2.6 生成 AI Prompt

```
POST /api/ai/prompt
```

请求体示例：

```json
{
  "symbol": "BTC-USDT-PERP",
  "start": "2025-01-01T00:00:00Z",
  "end": "2025-01-02T00:00:00Z",
  "timeframes": ["5m", "15m", "1h"],
  "hours": 48,
  "top_k_events": 8,
  "per_type_top_k_events": 3,
  "recent_bars": 5,
  "base_asset": "BTC",
  "quote_asset": "USDT",
  "spot_symbol": "BTC-USDT",
  "futures_symbol": "BTC-USDT-PERP",
  "options_symbol": "BTC"
}
```

返回样例：

```json
{
  "prompt": "Role: You are a trading decision assistant..."
}
```

说明：
- `start/end` 可选，提供时会覆盖 `hours`。
- `timeframes` 可用逗号分隔字符串或数组。
- 若不传 symbol，将按 `base_asset/quote_asset` 生成通道符号。
- `per_type_top_k_events` 控制每类事件保留数量。
- `recent_bars` 控制每个序列保留的最近条数。

### 2.7 查询 LLM 决策历史

```
GET /api/ai/decisions?strategy_type=default&hours=6
```

- `strategy_type`：必填，策略类型（对应 LLM 决策表中的 `strategy_type`）。
- `hours`：可选，回溯时长（>=1，默认 1 小时）。
- `start/end`：可选，ISO8601 时间，按 `end_time` 过滤；提供时覆盖 `hours`。

响应示例：

```json
{
  "type": "history",
  "strategy_type": "default",
  "cursor_field": "end_time",
  "cursor": "2025-01-18T09:10:00.000000Z",
  "records": [
    {
      "start_time": "2025-01-18T08:10:00.000000Z",
      "end_time": "2025-01-18T09:10:00.000000Z",
      "strategy_type": "default",
      "model": "deepseek-v3.2-exp",
      "raw_response": "{\"action\":\"flat\",\"confidence\":0.4,...}",
      "action": "flat",
      "confidence": 0.4
    }
  ]
}
```

## 3. WebSocket 推送

```
GET /ws/indicators
```

### 3.1 订阅消息

前端需发送 JSON 消息：

```json
{
  "action": "subscribe",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "symbol": "BTC-USDT",
  "history_hours": 6,
  "timeframe": "1m"   // 可选
}
```

> **symbol 必填**：WebSocket 订阅必须同时传入交易对/合约。当前默认约定为  
> • 现货通道（`spot_*`）使用 `BTC-USDT`  
> • 期货/永续通道（`futures_*`）使用 `BTC-USDT-PERP`  
> • 期权通道（`option_*`）使用 `BTC`（以币种为单位）  
>
> 订阅时若缺失或传入不匹配的 `symbol`，服务端会返回 `type=error`。

常见通道与 `symbol` 组合可参考：

| channel 示例 | 说明 | symbol |
| --- | --- | --- |
| `spot_trades`、`spot_orderbook`、`spot_open_interest` | 币本位/USDT 本位现货 | `BTC-USDT` |
| `futures_trades`、`futures_orderbook`、`futures_open_interest`、`futures_long_short_ratio` | 永续/期货 | `BTC-USDT-PERP` |
| `option_trades`、`option_orderbook` | 期权频道，按 underlying 聚合 | `BTC` |

若后续扩展到其他交易对，只需替换表内传入的 symbol 并保持与订阅参数一致即可。

服务端响应顺序：

1. `history`：携带最近 `history_hours` 小时的指标数据。
2. `subscribed`：确认订阅成功。
3. 持续推送 `update`：只包含历史末尾之后新增的指标记录，第一条更新的游标严格大于历史响应中的 `cursor`。

> **提示**：所有 `history` 与 `update` 消息都会携带 `cursor_field` 和 `cursor`，可用于前端去重与断线续传。

示例：

```json
// 历史快照
{
  "type": "history",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "symbol": "BTC-USDT",
  "timeframe": "1m",
  "cursor_field": "index",
  "cursor": "2025-01-18T09:00:00.000000Z",
  "records": [...]
}

// 订阅确认
{
  "type": "subscribed",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "timeframe": "1m"
}

// 实时更新
{
  "type": "update",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "symbol": "BTC-USDT",
  "timeframe": "1m",
  "cursor_field": "index",
  "cursor": "2025-01-18T10:15:00.000000Z",
  "records": [
    {
      "index": "2025-01-18T10:15:00.000000Z",
      "price": 30211.5,
      "quantity": 2.1
    }
  ]
}
```

### 3.2 取消订阅

```json
{
  "action": "unsubscribe",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "symbol": "BTC-USDT",
  "timeframe": "1m"
}
```

取消后返回：

```json
{
  "type": "unsubscribed",
  "indicator": "trade_price",
  "channel": "spot_trades",
  "symbol": "BTC-USDT",
  "timeframe": "1m"
}
```

> **注意**：订阅键由 (`indicator`, `channel`, `timeframe`) 组成，同一客户端重复订阅同一组合会收到错误提示。

## 4. 前端接入示例

### 4.1 React + WebSocket

```tsx
import { useEffect, useRef, useState } from "react";

interface IndicatorPoint {
  index: string;
  price: number;
  quantity: number;
}

export function useIndicatorStream() {
  const wsRef = useRef<WebSocket>();
  const [history, setHistory] = useState<IndicatorPoint[]>([]);
  const [livePoint, setLivePoint] = useState<IndicatorPoint | null>(null);
  const latestCursor = useRef<string | null>(null);

  useEffect(() => {
    const ws = new WebSocket("wss://your-host/ws/indicators");
    wsRef.current = ws;

    ws.onopen = () => {
      ws.send(
        JSON.stringify({
          action: "subscribe",
          indicator: "trade_price",
          channel: "spot_trades",
          history_hours: 6,
          timeframe: "1m",
        }),
      );
    };

    ws.onmessage = (event) => {
      const payload = JSON.parse(event.data);
      switch (payload.type) {
        case "history":
          setHistory(payload.records);
          latestCursor.current = payload.cursor ?? null;
          break;
        case "update":
          if (payload.records.length > 0) {
            const nextCursor = payload.cursor ?? null;
            if (
              !latestCursor.current ||
              (nextCursor && nextCursor > latestCursor.current)
            ) {
              setLivePoint(payload.records[payload.records.length - 1]);
              latestCursor.current = nextCursor;
            }
          }
          break;
        default:
          break;
      }
    };

    return () => {
      ws.send(
        JSON.stringify({
          action: "unsubscribe",
          indicator: "trade_price",
          channel: "spot_trades",
          timeframe: "1m",
        }),
      );
      ws.close();
    };
  }, []);

  return { history, livePoint };
}
```

### 4.2 错误处理

- 服务端返回 `type = error` 时，可读取 `message` 字段提示用户。
- 当网络断开或心跳超时（30s）导致连接关闭时，前端应自动重连并重新发送订阅消息。

## 5. 扩展指标的步骤

1. 实现新的 `IndicatorCalculator` 并在 `IndicatorService` 启动阶段注册。
2. 如需新的聚合周期，调用 `service.engine.ensure_timeframes(name, channel, timeframe)`。
3. 前端通过上面的 REST 接口查询可用指标，并使用 WebSocket 订阅即可获得新增指标的历史与实时数据。

## 6. 常见问题

- **历史结果为空？** 确认 `RealTimeDataStream` 的配置包含目标通道，并检查 ClickHouse 历史窗口是否覆盖 `history_hours`。
- **指标更新频繁导致推送堆积？** 服务端会自动丢弃队列中的陈旧快照，只保留最新一条以确保实时性。
- **需要额外字段？** 指标结果会按照 `DataFrame` 列直接序列化，确保计算器输出包含前端所需的列即可。

至此，前端即可在单连接内完成历史加载与实时指标更新的订阅，便于后续扩展更多指标或聚合周期。
