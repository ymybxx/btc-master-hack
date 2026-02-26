import asyncio
from datetime import datetime

import os
import sys

import pandas as pd
import pytest

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from indicators import DataChannel  # noqa: E402
from indicators.domain import IndicatorResult, TimeFrame  # noqa: E402
from indicators.engine.aggregator import IndicatorAggregator  # noqa: E402
from indicators.engine.dispatcher import IndicatorUpdateHub  # noqa: E402


def test_publish_sends_updates_when_cursor_matches_latest():
    async def _run():
        channel = DataChannel.SPOT_TRADES
        timestamp = pd.Timestamp("2024-01-01T00:00:00Z")

        initial = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame({"value": [1]}, index=pd.DatetimeIndex([timestamp])),
        )
        aggregator = IndicatorAggregator(initial, timeframes=())

        hub = IndicatorUpdateHub()
        subscription = await hub.subscribe("demo", channel, cursor=timestamp)

        updated = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame({"value": [2]}, index=pd.DatetimeIndex([timestamp])),
        )
        aggregator.update(updated)
        hub.publish(updated, aggregator)

        await asyncio.sleep(0)
        payload = subscription.queue.get_nowait()

        assert payload["records"][0]["value"] == 2
        assert payload["cursor"] == "2024-01-01T00:00:00.000000Z"

    asyncio.run(_run())


def test_publish_resends_when_historical_bar_is_corrected():
    async def _run():
        channel = DataChannel.SPOT_TRADES
        timestamps = pd.date_range(
            start=datetime(2024, 1, 1, 0, 0, 0), periods=2, freq="min", tz="UTC"
        )

        initial = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame({"value": [1, 2]}, index=timestamps),
        )
        aggregator = IndicatorAggregator(initial, timeframes=())

        hub = IndicatorUpdateHub()
        subscription = await hub.subscribe("demo", channel, cursor=timestamps[-1])

        corrected = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame({"value": [10]}, index=pd.DatetimeIndex([timestamps[0]])),
        )
        aggregator.update(corrected)
        hub.publish(corrected, aggregator)

        await asyncio.sleep(0)
        payload = subscription.queue.get_nowait()

        assert payload["records"][0]["value"] == 10
        index_field = payload["cursor_field"]
        assert payload["records"][0][index_field] == "2024-01-01T00:00:00.000000Z"

    asyncio.run(_run())


def test_publish_timeframe_replays_entire_affected_window():
    async def _run():
        channel = DataChannel.SPOT_TRADES
        timestamps = pd.date_range(
            start=datetime(2024, 1, 1, 0, 0, 0), periods=8, freq="15min", tz="UTC"
        )

        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            values = data["value"].resample(timeframe.pandas_freq).mean()
            return values.to_frame("value").dropna()

        initial = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame({"value": range(len(timestamps))}, index=timestamps),
            resample=_resample,
        )
        aggregator = IndicatorAggregator(initial, timeframes=(TimeFrame.HOUR_1,))

        hub = IndicatorUpdateHub()
        cursor = pd.Timestamp("2024-01-01T01:00:00Z")
        subscription = await hub.subscribe("demo", channel, timeframe=TimeFrame.HOUR_1, cursor=cursor)

        corrected = IndicatorResult(
            name="demo",
            channel=channel,
            frame=pd.DataFrame(
                {"value": [100, 200]},
                index=pd.DatetimeIndex(
                    [
                        pd.Timestamp("2024-01-01T00:10:00Z"),
                        pd.Timestamp("2024-01-01T01:10:00Z"),
                    ]
                ),
            ),
            resample=_resample,
        )
        aggregator.update(corrected)
        hub.publish(corrected, aggregator)

        await asyncio.sleep(0)
        payload = subscription.queue.get_nowait()

        assert len(payload["records"]) == 2
        index_field = payload["cursor_field"]
        timestamps = [record[index_field] for record in payload["records"]]
        assert timestamps == ["2024-01-01T00:00:00.000000Z", "2024-01-01T01:00:00.000000Z"]

    asyncio.run(_run())
