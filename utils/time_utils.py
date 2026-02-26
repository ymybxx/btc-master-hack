"""Common helpers for normalizing timestamps and datetime indexes."""

from __future__ import annotations

from datetime import datetime
from typing import Optional, Union

import pandas as pd

DatetimeLike = Optional[Union[datetime, str, pd.Timestamp]]


def ensure_utc_timestamp(value: DatetimeLike) -> Optional[pd.Timestamp]:
    """Return a timezone-aware UTC pandas Timestamp for the given value."""

    if value is None:
        return None
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def ensure_utc_datetime(value: DatetimeLike) -> Optional[datetime]:
    """Return a timezone-aware UTC datetime for the given value."""

    timestamp = ensure_utc_timestamp(value)
    if timestamp is None:
        return None
    return timestamp.to_pydatetime()


def ensure_utc_index(index: pd.Index) -> pd.DatetimeIndex:
    """Coerce any index to a UTC DatetimeIndex."""

    datetime_index = pd.DatetimeIndex(index)
    if datetime_index.tz is None:
        return datetime_index.tz_localize("UTC")
    return datetime_index.tz_convert("UTC")


def ensure_frame_utc(frame: pd.DataFrame) -> pd.DataFrame:
    """Ensure the DataFrame index is a UTC DatetimeIndex."""

    if frame.empty:
        return frame
    frame.index = ensure_utc_index(frame.index)
    return frame
