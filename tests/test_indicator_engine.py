from datetime import datetime

import os
import sys

import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import (
    DataChannel,
    IndicatorEngine,
    OrderBookLayerOBIIndicator,
    OrderBookSpreadDeviationIndicator,
    TimeFrame,
    TradePriceIndicator,
)


def _trade_frame():
    start = datetime(2023, 1, 1, 0, 0, 0)
    index = pd.date_range(start=start, periods=120, freq="s")
    price = pd.Series(range(120), index=index) + 100
    quantity = pd.Series(1.0, index=index)
    return pd.DataFrame({"price": price, "quantity": quantity})


def _orderbook_frame():
    start = datetime(2023, 1, 1, 0, 0, 0)
    index = pd.date_range(start=start, periods=8, freq="s")
    base_price = 100.0
    best_bid = pd.Series(
        [
            base_price,
            base_price,
            base_price - 0.01,
            base_price - 0.01,
            base_price + 0.01,
            base_price + 0.01,
            base_price,
            base_price,
        ],
        index=index,
    )
    spreads = pd.Series([0.005, 0.025, 0.03, 0.006, 0.022, 0.015, 0.005, 0.005], index=index)
    best_ask = best_bid + spreads
    bids = [[[float(base_price - 0.5), 1.0]] for _ in index]
    asks = [[[float(base_price + 0.5), 1.0]] for _ in index]
    return pd.DataFrame(
        {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread": spreads,
            "bids": bids,
            "asks": asks,
        }
    )
