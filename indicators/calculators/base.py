"""指标计算器抽象基类。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterable, Mapping, Optional, Sequence

import pandas as pd

from ..domain import DataChannel, IndicatorResult, ResampleFunction, TimeFrame

__all__ = ["IndicatorCalculator"]


class IndicatorCalculator(ABC):
    """所有指标计算器的统一接口。"""

    def __init__(self, name: str, channels: Sequence[DataChannel]):
        self.name = name
        self.channels = tuple(dict.fromkeys(channels))

    def supports(self, channel: DataChannel) -> bool:
        return channel in self.channels

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 默认实现
        return ()

    def resample_function(self, channel: DataChannel) -> Optional[ResampleFunction]:  # pragma: no cover - 默认实现
        return None

    @abstractmethod
    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> Optional[IndicatorResult]:
        """执行指标计算。"""

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"{self.__class__.__name__}(name={self.name!r}, channels={[c.value for c in self.channels]!r})"
