import os
import sys
from unittest.mock import MagicMock

import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators.domain import DataChannel, TimeFrame  # noqa: E402
from indicators.engine.service import IndicatorService  # noqa: E402


class DummyHistoryCache:
    def __init__(self, frame_map: dict[tuple[str, TimeFrame], pd.DataFrame]) -> None:
        self.frame_map = frame_map
        self.stored: list[tuple[str, DataChannel, str, TimeFrame, pd.DataFrame, bool]] = []

    def fetch_range(self, indicator, channel, symbol, timeframe, start, end):
        frame = self.frame_map.get((indicator, timeframe))
        if frame is None:
            return pd.DataFrame()
        return frame.copy()

    def store_frames(self, indicator, channel, symbol, timeframe, frame, replace_existing=False):
        self.stored.append((indicator, channel, symbol, timeframe, frame.copy(), replace_existing))


def test_get_snapshot_reads_history_cache() -> None:
    stream = MagicMock()
    start = pd.Timestamp("2024-01-01T00:00:00Z")
    index = pd.date_range(start, periods=3, freq="1min")
    snapshot_frame = pd.DataFrame({"value": [1, 2, 3]}, index=index)
    frame_map = {
        ("orderbook_layer_obi", TimeFrame.MINUTE_1): snapshot_frame,
    }
    history_cache = DummyHistoryCache(frame_map)
    service = IndicatorService(
        stream=stream,
        max_timeframe=TimeFrame.MINUTE_5,
        history_cache=history_cache,
    )
    channel = DataChannel.SPOT_ORDERBOOK
    result = service.get_snapshot(
        "orderbook_layer_obi",
        channel,
        TimeFrame.MINUTE_1,
        None,
        start=index[0],
        end=index[-1],
    )
    assert result.equals(snapshot_frame)
