"""指标计算器注册中心。"""

from __future__ import annotations

from collections import defaultdict
from typing import Dict, Iterable, List

from ..domain import DataChannel
from ..calculators import IndicatorCalculator

__all__ = ["IndicatorRegistry"]


class IndicatorRegistry:
    """维护通道到指标计算器的映射。"""

    def __init__(self) -> None:
        self._calculators: Dict[str, IndicatorCalculator] = {}
        self._by_channel: Dict[DataChannel, List[IndicatorCalculator]] = defaultdict(list)

    def register(self, calculator: IndicatorCalculator) -> None:
        if calculator.name in self._calculators:
            raise ValueError(f"指标 {calculator.name} 已注册")

        self._calculators[calculator.name] = calculator
        for channel in calculator.channels:
            self._by_channel[channel].append(calculator)

    def get(self, name: str) -> IndicatorCalculator:
        return self._calculators[name]

    def calculators_for(self, channel: DataChannel) -> Iterable[IndicatorCalculator]:
        return tuple(self._by_channel.get(channel, ()))

    @property
    def calculators(self) -> Iterable[IndicatorCalculator]:  # pragma: no cover - 用于调试
        return self._calculators.values()
