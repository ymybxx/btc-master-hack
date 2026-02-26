import os
import sys

import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import DataChannel, TimeFrame  # noqa: E402
from indicators.calculators.trades import OptionPremiumImbalanceIndicator  # noqa: E402
from indicators.engine.aggregator import IndicatorAggregator  # noqa: E402


def _option_frame():
    index = pd.date_range("2024-01-01", periods=3, freq="min", tz="UTC")
    records = [
        {
            "price": 10.0,
            "quantity": 1.0,
            "contracts": 1.0,
            "symbol": "BTC-02JAN24-100000-C",
            "side": "buy",
            "iv": 0.5,
            "index_price": 105000.0,
            "option_type": "CALL",
            "strike": 100000,
            "expire_date": pd.Timestamp("2024-01-02", tz="UTC"),
        },
        {
            "price": 8.0,
            "quantity": 2.0,
            "contracts": 2.0,
            "symbol": "BTC-02JAN24-90000-P",
            "side": "buy",
            "iv": 0.6,
            "index_price": 95000.0,
            "option_type": "PUT",
            "strike": 90000,
            "expire_date": pd.Timestamp("2024-01-02", tz="UTC"),
        },
        {
            "price": 7.0,
            "quantity": 1.0,
            "contracts": 1.0,
            "symbol": "BTC-02JAN24-90000-P",
            "side": "sell",
            "iv": 0.6,
            "index_price": 95000.0,
            "option_type": "PUT",
            "strike": 90000,
            "expire_date": pd.Timestamp("2024-01-02", tz="UTC"),
        },
    ]
    return pd.DataFrame(records, index=index)


def test_option_premium_indicator_basic():
    frame = _option_frame()
    indicator = OptionPremiumImbalanceIndicator()
    result = indicator.calculate(frame, DataChannel.OPTIONS_TRADES)
    assert result is not None
    df = result.frame
    assert {"call_buy_premium", "put_buy_premium", "premium_imbalance"}.issubset(df.columns)
    assert (df["call_buy_premium"] >= 0).all()
    assert (df["put_buy_premium"] >= 0).all()

    aggregator = IndicatorAggregator(result, timeframes=(TimeFrame.MINUTE_5,))
    aggregator.real_update(result)
    resampled = aggregator.get(TimeFrame.MINUTE_5)
    assert not resampled.empty
    assert abs(resampled.iloc[0]["call_buy_premium"]) > 0
