"""核心领域模型和通用类型定义。

该模块集中维护指标系统所需的基础枚举、数据结构，确保核心
组件之间的数据交换清晰明确。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Iterable, Mapping, Optional

import pandas as pd

from utils.time_utils import ensure_frame_utc

__all__ = [
    "MarketType",
    "PayloadType",
    "DataChannel",
    "TimeFrame",
    "DataPacket",
    "IndicatorResult",
    "ResampleFunction",
    "resolve_channel",
]


class MarketType(Enum):
    """市场类型。"""

    SPOT = "spot"
    FUTURES = "futures"
    OPTIONS = "options"


class PayloadType(Enum):
    """数据载荷类型。"""

    TRADES = "trades"
    ORDERBOOK = "orderbook"
    OPEN_INTEREST = "open_interest"
    RATIO = "ratio"


class DataChannel(Enum):
    """ClickHouse 表所对应的标准化数据通道。"""

    SPOT_TRADES = ("spot_trades", MarketType.SPOT, PayloadType.TRADES)
    FUTURES_TRADES = ("futures_trades", MarketType.FUTURES, PayloadType.TRADES)
    OPTIONS_TRADES = ("option_trades", MarketType.OPTIONS, PayloadType.TRADES)
    SPOT_ORDERBOOK = ("spot_orderbook", MarketType.SPOT, PayloadType.ORDERBOOK)
    FUTURES_ORDERBOOK = ("futures_orderbook", MarketType.FUTURES, PayloadType.ORDERBOOK)
    OPTIONS_ORDERBOOK = ("option_orderbook", MarketType.OPTIONS, PayloadType.ORDERBOOK)
    FUTURES_OPEN_INTEREST = ("futures_open_interest", MarketType.FUTURES, PayloadType.OPEN_INTEREST)
    FUTURES_LONG_SHORT_RATIO = ("futures_long_short_ratio", MarketType.FUTURES, PayloadType.RATIO)

    def __new__(
        cls,
        label: str,
        market: MarketType,
        payload: PayloadType,
    ) -> "DataChannel":
        obj = object.__new__(cls)
        obj._value_ = label
        obj.market = market
        obj.payload = payload
        return obj

    def __str__(self) -> str:  # pragma: no cover - 简单别名
        return self.value


class TimeFrame(Enum):
    """支持的标准周期。"""

    # SECOND_1 = ("1s", "1s")
    # SECOND_5 = ("5s", "5s")
    # SECOND_15 = ("15s", "15s")
    # SECOND_30 = ("30s", "30s")
    MINUTE_1 = ("1min", "1m")
    MINUTE_5 = ("5min", "5m")
    MINUTE_15 = ("15min", "15m")
    MINUTE_30 = ("30min", "30m")
    HOUR_1 = ("1h", "1h")
    HOUR_4 = ("4h", "4h")
    DAY_1 = ("1D", "1d")

    def __new__(cls, pandas_freq: str, label: str) -> "TimeFrame":
        obj = object.__new__(cls)
        obj._value_ = pandas_freq
        obj.label = label
        return obj

    @property
    def pandas_freq(self) -> str:
        return self.value

    def __str__(self) -> str:  # pragma: no cover - 简单别名
        return self.label


ResampleFunction = Callable[[pd.DataFrame, TimeFrame], pd.DataFrame]


@dataclass(frozen=True)
class DataPacket:
    """携带数据通道信息的 DataFrame。"""

    channel: DataChannel
    frame: pd.DataFrame
    metadata: Mapping[str, object] = field(default_factory=dict)

    def ensure_datetime_index(self) -> "DataPacket":
        if not isinstance(self.frame.index, pd.DatetimeIndex):
            raise ValueError("数据帧索引必须为 DatetimeIndex")
        ensure_frame_utc(self.frame)
        return self


@dataclass
class IndicatorResult:
    """指标计算结果。"""

    name: str
    channel: DataChannel
    frame: pd.DataFrame
    resample: Optional[ResampleFunction] = None
    metadata: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.frame.empty:
            return
        if not isinstance(self.frame.index, pd.DatetimeIndex):
            raise ValueError("指标结果必须使用 DatetimeIndex 作为索引")
        self.frame = self.frame.sort_index()


_TABLE_TO_CHANNEL = {channel.value: channel for channel in DataChannel}


def resolve_channel(table_name: str) -> DataChannel:
    """根据 ClickHouse 表名解析标准化数据通道。"""

    normalized = table_name.lower()
    if normalized in _TABLE_TO_CHANNEL:
        return _TABLE_TO_CHANNEL[normalized]
    raise ValueError(f"无法根据表名 {table_name!r} 推断数据通道")
