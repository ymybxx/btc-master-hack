"""指标更新推送中心。"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, Optional

import pandas as pd

from ..domain import DataChannel, IndicatorResult, TimeFrame
from .aggregator import IndicatorAggregator

__all__ = ["IndicatorUpdateHub", "Subscription"]


@dataclass
class Subscription:
    """用于管理单个订阅的句柄。"""

    queue: "asyncio.Queue[dict]"
    cancel: Callable[[], None]


class IndicatorUpdateHub:
    """将指标计算结果广播给订阅者。"""

    def __init__(self) -> None:
        self._queues: Dict[
            tuple[str, DataChannel, str, Optional[TimeFrame]], set[asyncio.Queue[dict]]
        ] = defaultdict(set)
        self._cursors: Dict[asyncio.Queue[dict], Optional[pd.Timestamp]] = {}
        self._lock = asyncio.Lock()

    async def subscribe(
        self,
        indicator: str,
        channel: DataChannel,
        timeframe: Optional[TimeFrame] = None,
        cursor: Optional[pd.Timestamp] = None,
        symbol: Optional[str] = None,
    ) -> Subscription:
        """注册订阅队列，仅推送 ``cursor`` 之后的增量。"""
        queue: "asyncio.Queue[dict]" = asyncio.Queue(maxsize=1)
        key = (indicator, channel, symbol or "", timeframe)
        async with self._lock:
            self._queues[key].add(queue)
            if cursor is not None:
                self._cursors[queue] = cursor
            else:
                self._cursors.pop(queue, None)

        def _cancel() -> None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:  # pragma: no cover - 非事件循环上下文
                loop = None
            if loop and not loop.is_closed():
                loop.create_task(self._remove_queue(key, queue))
            else:  # pragma: no cover - 兜底同步移除
                queues = self._queues.get(key)
                if not queues:
                    return
                queues.discard(queue)
                if not queues:
                    self._queues.pop(key, None)
                self._cursors.pop(queue, None)

        return Subscription(queue=queue, cancel=_cancel)

    async def _remove_queue(
        self,
        key: tuple[str, DataChannel, str, Optional[TimeFrame]],
        queue: "asyncio.Queue[dict]",
    ) -> None:
        async with self._lock:
            queues = self._queues.get(key)
            if not queues:
                return
            queues.discard(queue)
            if not queues:
                self._queues.pop(key, None)
        self._cursors.pop(queue, None)

    def publish(self, result: IndicatorResult, aggregator: IndicatorAggregator) -> None:
        """将最新的指标结果推送到对应队列。"""

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - 仅用于同步测试
            loop = None

        base_key = (result.name, result.channel, aggregator.symbol, None)
        self._dispatch(loop, base_key, result.frame)

        timeframe_index = result.frame.index if isinstance(result.frame.index, pd.DatetimeIndex) else None
        for timeframe in aggregator.timeframes:
            key = (result.name, result.channel, aggregator.symbol, timeframe)
            frame = aggregator.get(timeframe)
            if timeframe_index is not None and len(timeframe_index) > 0:
                freq = timeframe.pandas_freq
                start = timeframe_index.min().floor(freq)
                end = timeframe_index.max().floor(freq)
                frame = aggregator.slice(timeframe, start, end)
            else:
                frame = frame.tail(1)
            if frame.empty:
                continue
            self._dispatch(loop, key, frame)

    def _dispatch(
        self,
        loop: Optional[asyncio.AbstractEventLoop],
        key: tuple[str, DataChannel, str, Optional[TimeFrame]],
        frame: pd.DataFrame,
    ) -> None:
        if frame.empty:
            return
        queues: Iterable[asyncio.Queue[dict]] = ()
        if key in self._queues:
            queues = tuple(self._queues[key])
        for queue in queues:
            filtered = self._filter_frame(queue, frame)
            if filtered.empty:
                continue
            payload = self._serialize_frame(key, filtered)
            if loop:
                loop.call_soon(self._safe_put, queue, payload)
            else:  # pragma: no cover - 同步测试环境
                self._safe_put(queue, payload)
            self._cursors[queue] = filtered.index[-1]

    def _safe_put(self, queue: "asyncio.Queue[dict]", payload: dict) -> None:
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:  # pragma: no cover - 理论上不会发生
                pass
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:  # pragma: no cover - 双重保险
            pass

    def _filter_frame(
        self,
        queue: "asyncio.Queue[dict]",
        frame: pd.DataFrame,
    ) -> pd.DataFrame:
        cursor = self._cursors.get(queue)
        if cursor is None or frame.empty:
            return frame.copy()
        if not isinstance(frame.index, pd.DatetimeIndex):
            return frame.copy()

        filtered = frame.loc[frame.index > cursor]
        if not filtered.empty:
            return filtered.copy()

        # 重新推送相同或更早时间戳的数据，用于修复最新或历史K线。
        return frame.copy()

    def _serialize_frame(
        self,
        key: tuple[str, DataChannel, str, Optional[TimeFrame]],
        frame: pd.DataFrame,
    ) -> dict:
        data = frame.reset_index()
        index_name = data.columns[0]
        if isinstance(frame.index, pd.DatetimeIndex):
            timestamps = pd.to_datetime(data[index_name], utc=True, errors="coerce")
            data[index_name] = timestamps.dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        records = data.to_dict(orient="records")
        indicator, channel, symbol, timeframe = key
        cursor_value = records[-1][index_name] if records else None
        return {
            "indicator": indicator,
            "channel": channel.value,
            "symbol": symbol or None,
            "timeframe": timeframe.label if timeframe else None,
            "records": records,
            "cursor": cursor_value,
            "cursor_field": index_name,
        }
