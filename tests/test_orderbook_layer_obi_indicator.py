import os
import sys

import pandas as pd
import pytest

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import DataChannel, TimeFrame  # noqa: E402
from indicators.calculators.orderbook import OrderBookLayerOBIIndicator  # noqa: E402
from indicators.engine.aggregator import IndicatorAggregator  # noqa: E402


def _orderbook_frame():
    index = pd.date_range("2024-01-01", periods=2, freq="s", tz="UTC")
    records = [
        {
            "best_bid": 100.0,
            "best_ask": 100.02,
            "bids": [[100.0, 2.0], [99.99, 1.0], [99.95, 1.0]],
            "asks": [[100.02, 1.5], [100.03, 2.0], [100.05, 1.0]],
        },
        {
            "best_bid": 99.5,
            "best_ask": 99.53,
            "bids": [[99.5, 1.0], [99.49, 1.0]],
            "asks": [[99.53, 3.0], [99.54, 2.0]],
        },
    ]
    return pd.DataFrame(records, index=index)


def test_layer_obi_computation_and_resample():
    frame = _orderbook_frame()
    indicator = OrderBookLayerOBIIndicator(layers_bps=(1, 3))
    result = indicator.calculate(frame, DataChannel.SPOT_ORDERBOOK)
    assert result is not None

    df = result.frame
    assert {
        "mid_price",
        "obi_bp_1",
        "obi_bp_3",
        "bid_vol_bp_1",
        "ask_vol_bp_1",
        "bid_vol_bp_3",
        "ask_vol_bp_3",
        "depth_vol_bp_1",
        "depth_vol_bp_3",
    }.issubset(df.columns)

    first_row = df.iloc[0]
    assert first_row["mid_price"] == pytest.approx(100.01, rel=1e-5)
    assert first_row["obi_bp_1"] == pytest.approx((2.0 - 1.5) / (3.5), rel=1e-5)
    assert first_row["bid_vol_bp_1"] == pytest.approx(2.0, rel=1e-5)
    assert first_row["ask_vol_bp_1"] == pytest.approx(1.5, rel=1e-5)
    assert first_row["depth_vol_bp_1"] == pytest.approx(3.5, rel=1e-5)
    assert first_row["bid_vol_bp_3"] == pytest.approx(3.0, rel=1e-5)
    assert first_row["ask_vol_bp_3"] == pytest.approx(3.5, rel=1e-5)
    assert first_row["depth_vol_bp_3"] == pytest.approx(6.5, rel=1e-5)

    aggregator = IndicatorAggregator(result, timeframes=(TimeFrame.MINUTE_1,))
    aggregator.real_update(result)
    minute = aggregator.get(TimeFrame.MINUTE_1)
    assert not minute.empty
