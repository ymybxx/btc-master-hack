"""Open interest 指标计算器。"""

from __future__ import annotations

from typing import Iterable

import pandas as pd

from .base import IndicatorCalculator
from ..domain import DataChannel, IndicatorResult, TimeFrame

__all__ = ["OpenInterestIndicator"]


class OpenInterestIndicator(IndicatorCalculator):
    """对期货 open interest 数据进行聚合。"""

    def __init__(self) -> None:
        super().__init__(
            name="open_interest",
            channels=(DataChannel.FUTURES_OPEN_INTEREST,),
        )

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量返回
        return (
            TimeFrame.MINUTE_1,
            TimeFrame.MINUTE_5,
            TimeFrame.MINUTE_15,
            TimeFrame.HOUR_1,
            TimeFrame.DAY_1,
        )

    def resample_function(self, channel: DataChannel):
        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            freq = timeframe.pandas_freq
            latest = data["open_interest"].resample(freq).last().rename("open_interest")
            frames = [latest.to_frame(name="open_interest")]
            if "symbol" in data.columns:
                symbol_series = data["symbol"].resample(freq).last().rename("symbol")
                frames.append(symbol_series)
            combined = pd.concat(frames, axis=1)
            return combined.dropna(subset=["open_interest"], how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> IndicatorResult | None:
        if frame.empty:
            return None

        df = frame.copy()
        source_column = "open_interest" if "open_interest" in df.columns else "openinterest"
        if source_column not in df.columns:
            raise ValueError("open_interest 指标缺少 openinterest 列")
        df["open_interest"] = pd.to_numeric(df[source_column], errors="coerce")
        df = df.dropna(subset=["open_interest"])
        if df.empty:
            return None

        columns = ["open_interest"]
        if "symbol" in df.columns:
            columns.append("symbol")

        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=df[columns],
            resample=self.resample_function(channel),
        )

