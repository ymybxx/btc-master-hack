import os
import sys

import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import DataChannel, TimeFrame  # noqa: E402
from indicators.calculators.orderbook import OrderBookSpreadDeviationIndicator  # noqa: E402
from indicators.engine.aggregator import IndicatorAggregator  # noqa: E402


def _build_frame():
    index = pd.date_range("2024-01-01", periods=8, freq="s", tz="UTC")
    best_bid = pd.Series(
        [100.0, 100.0, 99.99, 99.99, 100.01, 100.01, 100.0, 100.0],
        index=index,
    )
    spreads = pd.Series([0.005, 0.03, 0.035, 0.006, 0.025, 0.015, 0.005, 0.005], index=index)
    best_ask = best_bid + spreads
    return pd.DataFrame({"best_bid": best_bid, "best_ask": best_ask})


def test_spread_deviation_indicator_counts_runs():
    indicator = OrderBookSpreadDeviationIndicator()
    result = indicator.calculate(_build_frame(), DataChannel.SPOT_ORDERBOOK)
    assert result is not None

    frame = result.frame
    assert frame["positive_count"].sum() >= 1
    assert frame["negative_count"].sum() >= 0
    assert frame["positive_total"].sum() > 0
    assert frame["negative_total"].sum() <= 0

    aggregator = IndicatorAggregator(result, timeframes=(TimeFrame.MINUTE_1,))
    aggregator.real_update(result)
    minute = aggregator.get(TimeFrame.MINUTE_1)
    assert minute.iloc[0]["positive_count"] >= 1


def test_spread_deviation_indicator_emits_zero_when_no_deviation():
    index = pd.date_range("2024-01-01", periods=4, freq="s", tz="UTC")
    best_bid = pd.Series(100.0, index=index)
    best_ask = pd.Series(100.005, index=index)
    frame = pd.DataFrame({"best_bid": best_bid, "best_ask": best_ask})

    indicator = OrderBookSpreadDeviationIndicator()
    result = indicator.calculate(frame, DataChannel.SPOT_ORDERBOOK)
    assert result is not None
    assert len(result.frame) == 1
    record = result.frame.iloc[0]
    assert record["positive_count"] == 0
    assert record["negative_count"] == 0
    assert record["positive_total"] == 0
    assert record["negative_total"] == 0


def test_spread_deviation_indicator_skips_large_gaps():
    index = pd.to_datetime(
        [
            "2024-01-01T00:00:00Z",
            "2024-01-01T00:00:01Z",
            "2024-01-01T00:00:04Z",
            "2024-01-01T00:00:05Z",
        ]
    )
    best_bid = pd.Series(100.0, index=index)
    best_ask = pd.Series([100.005, 100.03, 100.04, 100.045], index=index)
    frame = pd.DataFrame({"best_bid": best_bid, "best_ask": best_ask})

    indicator = OrderBookSpreadDeviationIndicator()
    result = indicator.calculate(frame, DataChannel.SPOT_ORDERBOOK)
    assert result is not None
    assert len(result.frame) == 2
    timestamps = list(result.frame.index)
    assert timestamps[0].isoformat().startswith("2024-01-01T00:00:01")
    assert timestamps[1].isoformat().startswith("2024-01-01T00:00:05")
