"""多空比指标计算器。"""

from __future__ import annotations

from typing import Iterable

import pandas as pd

from .base import IndicatorCalculator
from ..domain import DataChannel, IndicatorResult, TimeFrame

__all__ = [
    "TopTraderPositionRatioIndicator",
    "TopTraderAccountRatioIndicator",
    "GlobalAccountRatioIndicator",
]


class _BaseRatioIndicator(IndicatorCalculator):
    def __init__(self, name: str, ratio_type: str) -> None:
        super().__init__(name=name, channels=(DataChannel.FUTURES_LONG_SHORT_RATIO,))
        self._ratio_type = ratio_type.upper()

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量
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
            ratio = data["ratio"].resample(freq).last().rename("ratio")
            columns = [ratio.to_frame(name="ratio")]
            if "symbol" in data.columns:
                columns.append(data["symbol"].resample(freq).last().rename("symbol"))
            return pd.concat(columns, axis=1).dropna(subset=["ratio"], how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> IndicatorResult | None:
        if frame.empty:
            return None

        df = frame.copy()
        normalized_type = df.get("ratio_type", "").astype(str).str.upper()
        df = df[normalized_type == self._ratio_type]
        if df.empty:
            return None

        if "long_short_ratio" not in df.columns and "ratio" not in df.columns:
            raise ValueError(f"{self.name} 缺少 long_short_ratio 列")

        source_col = "long_short_ratio" if "long_short_ratio" in df.columns else "ratio"
        df["ratio"] = pd.to_numeric(df[source_col], errors="coerce")
        df = df.dropna(subset=["ratio"])
        if df.empty:
            return None

        columns = ["ratio"]
        if "symbol" in df.columns:
            columns.append("symbol")

        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=df[columns],
            resample=self.resample_function(channel),
        )


class TopTraderPositionRatioIndicator(_BaseRatioIndicator):
    def __init__(self) -> None:
        super().__init__(name="top_trader_position_ratio", ratio_type="TOP_TRADER")


class TopTraderAccountRatioIndicator(_BaseRatioIndicator):
    def __init__(self) -> None:
        super().__init__(name="top_trader_account_ratio", ratio_type="TOP_ACCOUNT")


class GlobalAccountRatioIndicator(_BaseRatioIndicator):
    def __init__(self) -> None:
        super().__init__(name="global_account_ratio", ratio_type="GLOBAL_ACCOUNT")

