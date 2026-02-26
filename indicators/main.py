"""指标服务端到端演示脚本。

该脚本提供两种演示模式：

``batch`` 模式使用同步方法 :meth:`IndicatorService.process_frame`
批量灌入样例数据；
``stream`` 模式演示真实入口
:meth:`IndicatorService.run_stream` 的典型用法，通过自定义的
``SyntheticStream`` 异步流模拟 ClickHouse ``WATCH`` 推送，实现同
时接入现货、合约、期权的交易与订单簿六条通道。

实际部署时只需要将 ``SyntheticStream`` 替换为
``RealTimeDataStream`` 即可无缝衔接实时数据源。
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta
from typing import Iterable, List, Mapping, Tuple

import numpy as np
import pandas as pd

import os
import sys

if __package__ in {None, ""}:  # 直接运行脚本时补充路径
    sys.path.append(os.path.dirname(os.path.dirname(__file__)))
    from indicators import DataChannel, DataPacket, IndicatorService, TimeFrame, resolve_channel, \
    RealTimeDataStream  # type: ignore
else:
    from . import DataChannel, DataPacket, IndicatorService, TimeFrame, resolve_channel


TRADE_CHANNELS: Tuple[Tuple[DataChannel, float], ...] = (
    (DataChannel.SPOT_TRADES, 30000.0),
    (DataChannel.FUTURES_TRADES, 30150.0),
    (DataChannel.OPTIONS_TRADES, 30300.0),
)

TRADE_BASELINE = {channel: base for channel, base in TRADE_CHANNELS}

ORDERBOOK_CHANNELS: Tuple[Tuple[DataChannel, float], ...] = (
    (DataChannel.SPOT_ORDERBOOK, 30000.0),
    (DataChannel.FUTURES_ORDERBOOK, 30150.0),
    (DataChannel.OPTIONS_ORDERBOOK, 30300.0),
)

ORDERBOOK_BASELINE = {channel: base for channel, base in ORDERBOOK_CHANNELS}


def _build_trade_frame(start: datetime, count: int, base_price: float) -> pd.DataFrame:
    index = pd.date_range(start=start, periods=count, freq="s")
    price = base_price + np.linspace(-5, 5, count) + np.random.randn(count) * 0.2
    quantity = np.random.rand(count) * 0.4 + 0.05
    side = np.random.choice(["buy", "sell"], size=count)
    return pd.DataFrame({"price": price, "quantity": quantity, "side": side}, index=index)


def _build_orderbook_frame(start: datetime, count: int, mid_price: float) -> pd.DataFrame:
    index = pd.date_range(start=start, periods=count, freq="s")
    spread = np.random.rand(count) * 1.5 + 0.2
    mid_shift = np.random.randn(count) * 0.5
    best_bid = mid_price + mid_shift - spread / 2
    best_ask = mid_price + mid_shift + spread / 2

    bid_levels = []
    ask_levels = []
    for bid, ask, width in zip(best_bid, best_ask, spread):
        bid_levels.append([[bid - width * (0.2 + i * 0.1), 1.0 + np.random.rand() * 0.5] for i in range(5)])
        ask_levels.append([[ask + width * (0.2 + i * 0.1), 1.0 + np.random.rand() * 0.5] for i in range(5)])

    return pd.DataFrame(
        {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread": best_ask - best_bid,
            "bids": bid_levels,
            "asks": ask_levels,
        },
        index=index,
    )

def _print_indicator_snapshot(service: IndicatorService, timeframe: TimeFrame, channels: Iterable[Tuple[DataChannel, str]]) -> None:
    for channel, indicator in channels:
        frame = service.get_indicator(indicator, channel, timeframe)
        print(f"\n=== {channel.market.value}-{channel.payload.value} {indicator} ({timeframe.label}) ===")
        if frame.empty:
            print("无数据")
        else:
            print(frame.tail())


class SyntheticStream:
    """无需 ClickHouse 的异步示例流。

    ``IndicatorService`` 的 ``run_stream`` 方法只依赖 ``stream_packets``
    接口返回 ``DataPacket``。因此这里构造一个最小实现，按配置列表
    依次生成样例数据，帮助开发者快速理解如何串联真实数据源。
    """

    def __init__(
        self,
        batches: int = 3,
        points_per_batch: int = 60,
        interval_seconds: float = 0.05,
    ) -> None:
        self.batches = batches
        self.points_per_batch = points_per_batch
        self.interval_seconds = interval_seconds

    async def stream_packets(self, configs: List[Mapping[str, object]]):
        start = datetime.utcnow() - timedelta(minutes=5)
        for batch in range(self.batches):
            batch_start = start + timedelta(seconds=batch * self.points_per_batch)
            for config in configs:
                table_name = str(config["table_name"])
                channel = resolve_channel(table_name)
                if channel in TRADE_BASELINE:
                    base_price = TRADE_BASELINE[channel]
                    frame = _build_trade_frame(batch_start, self.points_per_batch, base_price)
                else:
                    base_price = ORDERBOOK_BASELINE[channel]
                    frame = _build_orderbook_frame(batch_start, self.points_per_batch, base_price)
                yield DataPacket(channel=channel, frame=frame)
            await asyncio.sleep(self.interval_seconds)


def _print_indicator_registry(service: IndicatorService) -> None:
    print("已注册指标:")
    for name, channel_map in service.list_indicators().items():
        summary = []
        for channel_key, timeframes in channel_map.items():
            labels = "/".join(tf.label for tf in timeframes)
            summary.append(f"{channel_key.market.value}:{channel_key.payload.value}({labels})")
        print(f"- {name}: {', '.join(summary)}")

async def run_stream_demo() -> None:
    np.random.seed(42)
    stream = RealTimeDataStream()

    service = IndicatorService(stream=stream)

    configs = [
        {"table_name": 'spot_trades', "symbol": "BTC-USDT"},
        # {"table_name": 'spot_orderbook', "symbol": "BTC-USDT"},
        # {"table_name": 'futures_trades', "symbol": "BTC-USDT-PERP"},
        # {"table_name": 'futures_orderbook', "symbol": "BTC-USDT-PERP"},
        # {"table_name": 'option_trades', "symbol": "BTC"},
        # {"table_name": 'option_orderbook', "symbol": "BTC"},
    ]

    asyncio.create_task(service.run_stream(configs))

    timeframe = TimeFrame.HOUR_1
    queries = [(DataChannel.SPOT_TRADES, 'trade_price')]

    while True:
        _print_indicator_registry(service)
        _print_indicator_snapshot(service, timeframe, queries)
        await asyncio.sleep(10)


def main() -> None:
    asyncio.run(run_stream_demo())
    # parser = argparse.ArgumentParser(description="IndicatorService 使用示例")
    # parser.add_argument(
    #     "--mode",
    #     choices=("batch", "stream"),
    #     default="batch",
    #     help="演示模式：batch 使用 process_frame，stream 使用 run_stream",
    # )
    # args = parser.parse_args()
    #
    # if args.mode == "batch":
    #     run_batch_demo()
    # else:
    #     asyncio.run(run_stream_demo())


if __name__ == "__main__":  # pragma: no cover
    main()
