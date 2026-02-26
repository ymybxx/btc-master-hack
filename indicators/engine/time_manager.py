"""TimeManager 负责维护表/交易对的活跃区间与 retention 策略。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Mapping, Optional, Tuple

import pandas as pd

from ..config import TableSyncSettings, get_table_settings
from utils.time_utils import ensure_utc_timestamp

__all__ = ["TimeRange", "TimeManager"]


@dataclass(order=True, frozen=True)
class TimeRange:
    start: pd.Timestamp
    end: Optional[pd.Timestamp] = None

    def merge(self, other: "TimeRange") -> "TimeRange":
        start = min(self.start, other.start)
        if self.end is None or other.end is None:
            return TimeRange(start=start, end=None)
        return TimeRange(start=start, end=max(self.end, other.end))

    def overlaps(self, start: pd.Timestamp, end: pd.Timestamp) -> bool:
        range_end = self.end or pd.Timestamp.max.tz_localize("UTC")
        return not (end < self.start or start > range_end)


class TimeManager:
    def __init__(
        self,
        table_settings: Optional[Mapping[str, TableSyncSettings]],
        period: pd.Timedelta,
    ) -> None:
        self._ranges: Dict[Tuple[str, str], List[TimeRange]] = {}
        self._table_settings = dict(table_settings or {})
        self._period = period

    def update_range(
        self,
        table: str,
        symbol: str,
        start: Optional[datetime | str | pd.Timestamp],
        end: Optional[datetime | str | pd.Timestamp],
    ) -> Tuple[TimeRange, ...]:
        normalized_start = self._normalize_timestamp(start) or self._now()
        normalized_end = self._normalize_timestamp(end)
        key = (table, symbol)
        new_range = TimeRange(normalized_start, normalized_end)
        existing = self._ranges.get(key, [])
        merged: List[TimeRange] = []

        for current in sorted(existing + [new_range], key=lambda r: r.start):
            if not merged:
                merged.append(current)
                continue
            last = merged[-1]
            if last.end is None or current.start <= (last.end or current.start):
                merged[-1] = last.merge(current)
            else:
                merged.append(current)

        self._ranges[key] = merged or [new_range]
        return tuple(self._ranges[key])

    def is_active(
        self,
        table: str,
        symbol: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> bool:
        start = self._normalize_timestamp(start)
        end = self._normalize_timestamp(end)
        if start is None or end is None:
            return False
        ranges = self._ranges.get((table, symbol), [])
        return any(range_.overlaps(start, end) for range_ in ranges)

    def table_settings(self, table: str) -> TableSyncSettings:
        return self._table_settings.get(table) or get_table_settings(table)

    def retention_floor(self, table: str, symbol: str) -> pd.Timestamp:
        settings = self.table_settings(table)
        periods = max(1, settings.retention_periods)
        now = pd.Timestamp(datetime.now(timezone.utc))
        aligned = now.floor(self._period)
        return aligned - self._period * (periods - 1)

    def retention_window(self, table: str) -> pd.Timedelta:
        settings = self.table_settings(table)
        periods = max(1, settings.retention_periods)
        return self._period * periods

    def is_within_retention(
        self,
        table: str,
        symbol: str,
        value: pd.Timestamp | pd.Series | pd.Index,
    ) -> bool:
        if isinstance(value, (pd.Series, pd.Index)):
            if value.empty:
                return True
            timestamp = value.max()
        else:
            timestamp = value
        timestamp = self._normalize_timestamp(timestamp)
        if timestamp is None:
            return False
        floor = self.retention_floor(table, symbol)
        return timestamp >= floor

    @staticmethod
    def _normalize_timestamp(value: Optional[datetime | str | pd.Timestamp]) -> Optional[pd.Timestamp]:
        return ensure_utc_timestamp(value)

    @staticmethod
    def _now() -> pd.Timestamp:
        return pd.Timestamp(datetime.now(timezone.utc))
