"""指标引擎核心调度。"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
import threading
from typing import Callable, Dict, Iterable, Mapping, Optional, Sequence

import pandas as pd

from .. import IndicatorCalculator
from ..domain import DataChannel, DataPacket, IndicatorResult, TimeFrame
from .aggregator import IndicatorAggregator
from .registry import IndicatorRegistry

__all__ = ["IndicatorEngine"]


class IndicatorEngine:
    """串联数据处理器、指标计算器与聚合存储。"""

    def __init__(self) -> None:
        self.registry = IndicatorRegistry()
        self._aggregators: Dict[tuple[str, DataChannel, str], IndicatorAggregator] = {}
        self._configured_timeframes: Dict[tuple[str, DataChannel], set[TimeFrame]] = defaultdict(set)
        self._update_listeners: list[
            Callable[[IndicatorResult, IndicatorAggregator], None]
        ] = []
        self._lock = threading.RLock()

    # 注册阶段 -----------------------------------------------------------------
    def register_calculator(
        self,
        calculator: IndicatorCalculator,
        timeframes: Optional[Mapping[DataChannel, Sequence[TimeFrame]]] = None,
    ) -> None:
        self.registry.register(calculator)
        for channel in calculator.channels:
            if timeframes and channel in timeframes:
                configured = set(timeframes[channel])
            else:
                configured = set(calculator.default_timeframes(channel))
            self._configured_timeframes[(calculator.name, channel)].update(configured)

    def ensure_timeframes(
        self,
        indicator: str,
        channel: DataChannel,
        *timeframes: TimeFrame,
    ) -> None:
        key = (indicator, channel)
        self._configured_timeframes[key].update(timeframes)
        aggregator = self._aggregators.get(key)
        if aggregator:
            aggregator.ensure_timeframes(*timeframes)

    def configured_timeframes(self, indicator: str, channel: DataChannel) -> tuple[TimeFrame, ...]:
        key = (indicator, channel)
        frames = self._configured_timeframes.get(key, set())
        return tuple(sorted(frames, key=lambda tf: tf.value))

    def get_aggregator(
        self,
        indicator: str,
        channel: DataChannel,
        symbol: Optional[str] = None,
    ) -> Optional[IndicatorAggregator]:
        with self._lock:
            if symbol is not None:
                return self._aggregators.get((indicator, channel, symbol))
            for (name, ch, sym), aggregator in self._aggregators.items():
                if name == indicator and ch == channel:
                    return aggregator
        return None

    def iter_aggregators(self) -> Iterable[tuple[str, DataChannel, str, IndicatorAggregator]]:
        with self._lock:
            items = list(self._aggregators.items())
        for (indicator, channel, symbol), aggregator in items:
            yield indicator, channel, symbol, aggregator

    # 数据处理 ------------------------------------------------------------------
    def process_packet(
        self,
        packet: DataPacket,
        *,
        mode: str = "realtime",
        history_end: bool = False,
        retention_hint: Optional[pd.Timestamp] = None,
        symbol: str = "",
    ) -> bool:
        packet.ensure_datetime_index()
        calculators = self.registry.calculators_for(packet.channel)
        accepted_any = False
        for calculator in calculators:
            result = calculator.calculate(packet.frame, packet.channel)
            if result is None:
                accepted_any = True  # None结果也视为成功处理
                continue
            accepted = self._store_result(
                result,
                mode=mode,
                history_end=history_end,
                retention_hint=retention_hint,
                symbol=symbol,
            )
            accepted_any = accepted_any or accepted
        return accepted_any

    # 数据查询 ------------------------------------------------------------------
    def get_indicator(
        self,
        indicator: str,
        channel: DataChannel,
        timeframe: Optional[TimeFrame] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
        symbol: Optional[str] = None,
    ) -> pd.DataFrame:
        aggregator = self.get_aggregator(indicator, channel, symbol)
        if not aggregator:
            return pd.DataFrame()
        return aggregator.slice(timeframe, start, end)

    def list_indicators(self) -> Dict[str, Dict[DataChannel, Sequence[TimeFrame]]]:
        result: Dict[str, Dict[DataChannel, Sequence[TimeFrame]]] = {}
        for (indicator, channel, _), aggregator in self._aggregators.items():
            result.setdefault(indicator, {})[channel] = tuple(aggregator.timeframes)
        return result

    # 订阅更新 ------------------------------------------------------------------
    def add_update_listener(
        self, callback: Callable[[IndicatorResult, IndicatorAggregator], None]
    ) -> None:
        self._update_listeners.append(callback)

    def remove_update_listener(
        self, callback: Callable[[IndicatorResult, IndicatorAggregator], None]
    ) -> None:
        if callback in self._update_listeners:
            self._update_listeners.remove(callback)

    # 内部方法 ------------------------------------------------------------------
    def _store_result(
        self,
        result: IndicatorResult,
        *,
        mode: str,
        history_end: bool,
        retention_hint: Optional[pd.Timestamp],
        symbol: str,
    ) -> bool:
        symbol_key = symbol or ""
        timeframes = self._configured_timeframes.get((result.name, result.channel), set())
        key = (result.name, result.channel, symbol_key)
        with self._lock:
            if key not in self._aggregators:
                aggregator = IndicatorAggregator(
                    result,
                    timeframes,
                    retention_floor=retention_hint,
                    symbol=symbol_key,
                )
                self._aggregators[key] = aggregator
            else:
                aggregator = self._aggregators[key]
                aggregator.ensure_timeframes(*timeframes)
                if retention_hint is not None:
                    aggregator.set_retention_floor(retention_hint)
            if mode == "history":
                aggregator.history_update(result, is_end=history_end)
                accepted = True
            else:
                accepted = aggregator.real_update(result, retention_floor=retention_hint)
        if accepted:
            for callback in tuple(self._update_listeners):
                callback(result, aggregator)
        return accepted
