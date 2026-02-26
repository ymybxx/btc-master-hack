from datetime import datetime

import os
import sys

import pandas as pd
import pytest

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import DataChannel, IndicatorService


class _DummyEngine:
    def __init__(self, frame: pd.DataFrame) -> None:
        self._frame = frame

    def add_update_listener(self, _callback):
        return None

    def get_indicator(self, *_args, **_kwargs):
        return self._frame


class _DummyStream:
    async def stream_packets(self, *_args, **_kwargs):
        yield


def test_get_history_handles_tz_aware_index(monkeypatch: pytest.MonkeyPatch):
    index = pd.date_range(
        start=datetime(2023, 1, 1, 0, 0, 0),
        periods=6,
        freq="H",
        tz="UTC",
    )
    frame = pd.DataFrame({"value": range(len(index))}, index=index)
    service = IndicatorService(
        stream=_DummyStream(),
        engine=_DummyEngine(frame),
        register_defaults=False,
    )

    fake_now = pd.Timestamp("2023-01-01 05:00:00")
    monkeypatch.setattr(pd.Timestamp, "utcnow", lambda: fake_now)

    result = service.get_history("dummy", DataChannel.SPOT_TRADES, hours=2)

    assert list(result.index) == list(index[3:])
    assert result["value"].tolist() == [3, 4, 5]


def test_get_history_handles_multiindex(monkeypatch: pytest.MonkeyPatch):
    index = pd.date_range(start=datetime(2023, 1, 1, 0, 0, 0), periods=4, freq="H", tz="UTC")
    multi = pd.MultiIndex.from_arrays([index, ["BTC-USDT"] * len(index)], names=["time", "symbol"])
    frame = pd.DataFrame({"value": range(len(index))}, index=multi)
    service = IndicatorService(
        stream=_DummyStream(),
        engine=_DummyEngine(frame),
        register_defaults=False,
    )

    fake_now = pd.Timestamp("2023-01-01 03:30:00")
    monkeypatch.setattr(pd.Timestamp, "utcnow", lambda: fake_now)

    result = service.get_history("dummy", DataChannel.SPOT_TRADES, hours=2)
    assert list(result.index.get_level_values(0)) == list(index[2:])
    assert result["value"].tolist() == [2, 3]
