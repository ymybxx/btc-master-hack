"""指标聚合器。"""

from __future__ import annotations

from typing import Dict, Iterable, Optional

import pandas as pd

from ..domain import IndicatorResult, MarketType, PayloadType, TimeFrame
from utils.time_utils import ensure_frame_utc

__all__ = ["IndicatorAggregator"]


class IndicatorAggregator:
    """维护单个指标在指定数据通道上的原始与聚合结果。"""

    def __init__(
        self,
        result: IndicatorResult,
        timeframes: Iterable[TimeFrame],
        retention_floor: Optional[pd.Timestamp] = None,
        symbol: str = "",
    ):
        self.name = result.name
        self.channel = result.channel
        self.symbol = symbol or ""
        self._resample = result.resample
        self._timeframes = set(timeframes)
        self._raw = pd.DataFrame()
        self._his_raw = pd.DataFrame()
        self._aggregated: Dict[TimeFrame, pd.DataFrame] = {}
        self._retention_floor = self._normalize_floor(retention_floor)

    @property
    def timeframes(self) -> Iterable[TimeFrame]:
        return tuple(sorted(self._timeframes, key=lambda tf: tf.value))

    def update(self, result: IndicatorResult) -> None:
        self.real_update(result)

    def real_update(
        self,
        result: IndicatorResult,
        retention_floor: Optional[pd.Timestamp] = None,
    ) -> bool:
        if result.name != self.name or result.channel != self.channel:
            raise ValueError("指标聚合器接收到不匹配的结果")
        if retention_floor is not None:
            self.set_retention_floor(retention_floor)
        frame = ensure_frame_utc(result.frame)
        if frame.empty:
            return True
        if not self._is_within_retention(frame):
            return False

        self._raw = self._merge_frames(self._raw, frame)
        self._resample = result.resample or self._resample
        self._update_resampled(self._raw, self._aggregated)
        self._apply_retention()
        return True

    def history_update(self, result: IndicatorResult, is_end: bool = False) -> None:
        if result.name != self.name or result.channel != self.channel:
            raise ValueError("指标聚合器接收到不匹配的结果")

        frame = ensure_frame_utc(result.frame)
        if not frame.empty:
            if self._his_raw.empty:
                self._his_aggregated = {}
            self._his_raw = self._merge_frames(self._his_raw, frame)
            self._resample = result.resample or self._resample
            self._update_resampled(self._his_raw, self._aggregated)
            self._update_resampled(self._his_raw, self._his_aggregated)

        if is_end:
            self._his_raw = pd.DataFrame()

    def ensure_timeframes(self, *timeframes: TimeFrame) -> None:
        new_timeframes = [tf for tf in timeframes if tf not in self._timeframes]
        if not new_timeframes:
            return
        self._timeframes.update(new_timeframes)
        if self._resample and not self._raw.empty:
            for timeframe in new_timeframes:
                self._update_single_timeframe(self._raw, timeframe, self._aggregated)
    def set_retention_floor(self, floor: pd.Timestamp) -> None:
        self._retention_floor = self._normalize_floor(floor)
        self._apply_retention()

    def get(self, timeframe: Optional[TimeFrame] = None) -> pd.DataFrame:
        if timeframe is None:
            return self._raw.copy()
        frame = self._aggregated.get(timeframe)
        if frame is None:
            return pd.DataFrame()
        return frame.copy()

    def load_cached_frame(self, timeframe: TimeFrame, frame: pd.DataFrame) -> None:
        """合并来自外部缓存的聚合结果。"""
        if frame.empty:
            return
        self.ensure_timeframes(timeframe)
        frame = ensure_frame_utc(frame)
        existing = self._aggregated.get(timeframe, pd.DataFrame())
        combined = pd.concat([existing, frame])
        combined = combined[~combined.index.duplicated(keep="last")].sort_index()
        self._aggregated[timeframe] = combined

    def slice(
        self,
        timeframe: Optional[TimeFrame],
        start: Optional[pd.Timestamp],
        end: Optional[pd.Timestamp],
    ) -> pd.DataFrame:
        data = self.get(timeframe)
        if data.empty:
            return data
        return data.loc[start:end]

    def retention_bounds(self) -> Optional[pd.Timestamp]:
        return self._retention_floor

    # 内部实现 ---------------------------------------------------------------
    def _apply_retention(self) -> None:
        if self._raw.empty:
            return
        floor = self._floor_for_index(self._raw.index)
        self._raw = self._raw.loc[self._raw.index >= floor]

    def _merge_frames(self, base: pd.DataFrame, incoming: pd.DataFrame) -> pd.DataFrame:
        incoming = ensure_frame_utc(incoming)
        base = ensure_frame_utc(base)
        combined = pd.concat([base, incoming]) if not base.empty else incoming.copy()

        is_trade_channel = self.channel.payload is PayloadType.TRADES
        has_trade_id = "trade_id" in combined.columns

        if is_trade_channel and has_trade_id:
            subset = ["trade_id"]
            if self.channel.market is MarketType.OPTIONS and "symbol" in combined.columns:
                subset.append("symbol")
            return combined.drop_duplicates(subset=subset, keep="last").sort_index()
        return combined[~combined.index.duplicated(keep="last")].sort_index()

    def _update_resampled(
        self,
        source: pd.DataFrame,
        target: Dict[TimeFrame, pd.DataFrame],
    ) -> None:
        if self._resample is None or source.empty:
            return
        source = ensure_frame_utc(source)
        for timeframe in self._timeframes:
            self._update_single_timeframe(source, timeframe, target)

    def _update_single_timeframe(
        self,
        source: pd.DataFrame,
        timeframe: TimeFrame,
        target: Dict[TimeFrame, pd.DataFrame],
    ) -> None:
        if self._resample is None or source.empty:
            return
        resampled = self._resample(source, timeframe)
        existing = target.get(timeframe, pd.DataFrame())
        combined = pd.concat([existing, resampled])
        combined = combined[~combined.index.duplicated(keep="last")].sort_index()
        target[timeframe] = combined

    @staticmethod
    def _normalize_floor(floor: Optional[pd.Timestamp]) -> Optional[pd.Timestamp]:
        if floor is None:
            return pd.Timestamp.min.tz_localize("UTC")
        return floor.tz_convert("UTC") if floor.tzinfo else floor.tz_localize("UTC")

    def _is_within_retention(self, frame: pd.DataFrame) -> bool:
        if frame.empty:
            return True
        floor = self._floor_for_index(frame.index)
        return frame.index.max() >= floor

    def _floor_for_index(self, index: pd.Index) -> pd.Timestamp:
        return self._retention_floor
