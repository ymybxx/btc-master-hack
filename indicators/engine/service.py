"""指标服务组合层。"""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import timedelta
from typing import Dict, Iterable, Mapping, Optional, Sequence

import pandas as pd
from pandas.api.types import is_datetime64_any_dtype

from ..calculators import (
    GlobalAccountRatioIndicator,
    OpenInterestIndicator,
    OptionPremiumImbalanceIndicator,
    OrderBookLayerOBIIndicator,
    OrderBookSpreadDeviationIndicator,
    TopTraderAccountRatioIndicator,
    TopTraderPositionRatioIndicator,
    TradePriceIndicator,
)
from ..cache import IndicatorHistoryCache
from utils.logger import setup_logger
from ..config import TableSyncSettings, get_table_settings
from ..data.stream_service import RealTimeDataStream
from ..domain import DataChannel, DataPacket, TimeFrame, resolve_channel
from .dispatcher import IndicatorUpdateHub, Subscription
from .engine import IndicatorEngine
from .task_queue import FetchTask, FetchTaskStore, TaskManager
from .time_manager import TimeManager, TimeRange
from utils.time_utils import ensure_utc_timestamp, ensure_frame_utc

__all__ = ["IndicatorService"]

logger = setup_logger(__name__)


class IndicatorService:
    """封装数据流 -> 指标引擎的流水线。"""

    def __init__(
        self,
        stream: Optional[RealTimeDataStream] = None,
        engine: Optional[IndicatorEngine] = None,
        register_defaults: bool = True,
        time_manager: Optional[TimeManager] = None,
        task_store: Optional[FetchTaskStore] = None,
        task_manager: Optional[TaskManager] = None,
        table_settings: Optional[Mapping[str, TableSyncSettings]] = None,
        max_timeframe: TimeFrame = TimeFrame.HOUR_1,
        history_cache: Optional[IndicatorHistoryCache] = None,
        snapshot_interval: Optional[pd.Timedelta | float | int] = None,
    ) -> None:
        self._timeframes = self._derive_timeframes(max_timeframe)
        self.stream = stream or RealTimeDataStream()
        if engine is None:
            self.engine = IndicatorEngine()
        else:
            self.engine = engine
        if register_defaults:
            self._register_default_calculators()
        self._updates = IndicatorUpdateHub()
        self.engine.add_update_listener(self._updates.publish)
        self._table_settings = dict(table_settings or {})
        self._max_timeframe = max_timeframe
        self._period_duration = pd.Timedelta(max_timeframe.pandas_freq)
        self.time_manager = time_manager or TimeManager(self._table_settings, self._period_duration)
        self.task_store = task_store or FetchTaskStore()
        self.task_manager = task_manager or TaskManager(
            self.task_store,
            concurrency=1,
            executor=self._execute_fetch_task,
        )
        self.history_cache = history_cache or IndicatorHistoryCache()
        self._snapshot_interval = self._normalize_duration(
            snapshot_interval,
            default=pd.Timedelta(minutes=3),
        )
        self._snapshot_thread: Optional[threading.Thread] = None
        self._snapshot_thread_stop = False
        self._snapshot_cache: Dict[
            tuple[str, DataChannel, str, TimeFrame],
            pd.DataFrame,
        ] = {}

    async def run_stream(self, configs: Iterable[Mapping[str, object]]) -> None:
        config_list = list(configs)
        self._bootstrap_configs(config_list)
        await self.task_manager.start()
        await self._start_snapshot_loop()
        try:
            async for packet in self.stream.stream_packets(config_list):

                try:
                    await self._handle_packet(packet)
                except Exception:
                    metadata = packet.metadata or {}
                    logger.exception(
                        f"处理 DataPacket 失败，metadata={metadata}",
                    )
                    raise
                await self._handle_packet(packet)
        finally:
            await self._stop_snapshot_loop()
            await self.task_manager.stop()

    def get_indicator(
        self,
        indicator: str,
        channel: DataChannel,
        timeframe: Optional[TimeFrame] = None,
        symbol: Optional[str] = None,
        start=None,
        end=None,
    ):
        return self.engine.get_indicator(
            indicator,
            channel,
            timeframe,
            start,
            end,
            symbol=symbol,
        )

    def list_indicators(self):
        return self.engine.list_indicators()

    def get_snapshot(
        self,
        indicator: str,
        channel: DataChannel,
        timeframe: TimeFrame,
        symbol: Optional[str] = None,
        start: Optional[pd.Timestamp] = None,
        end: Optional[pd.Timestamp] = None,
    ) -> pd.DataFrame:
        if not self.history_cache:
            return pd.DataFrame()
        if timeframe is None:
            raise ValueError("获取快照时必须指定 timeframe")
        start_ts = self._normalize_optional_timestamp(start) or pd.Timestamp.min.tz_localize("UTC")
        end_ts = self._normalize_optional_timestamp(end) or pd.Timestamp.now(tz="UTC")
        if end_ts <= start_ts:
            end_ts = start_ts + pd.Timedelta(seconds=1)
        resolved_symbol = symbol if symbol is not None else self._default_symbol(indicator, channel)
        frame = self.history_cache.fetch_range(
            indicator,
            channel,
            resolved_symbol or "",
            timeframe,
            start_ts,
            end_ts,
        )
        return frame

    async def subscribe(
        self,
        indicator: str,
        channel: DataChannel,
        timeframe: Optional[TimeFrame] = None,
        cursor: Optional[pd.Timestamp] = None,
        symbol: Optional[str] = None,
    ) -> Subscription:
        return await self._updates.subscribe(
            indicator,
            channel,
            timeframe,
            cursor=cursor,
            symbol=symbol,
        )

    def get_history(
        self,
        indicator: str,
        channel: DataChannel,
        hours: int,
        timeframe: Optional[TimeFrame] = None,
        symbol: Optional[str] = None,
        start: Optional[pd.Timestamp] = None,
        end: Optional[pd.Timestamp] = None,
    ) -> pd.DataFrame:
        if hours <= 0:
            hours = 1
        now = pd.Timestamp.now(tz="UTC")
        if start is not None and end is not None and end <= start:
            raise ValueError("end 必须大于 start")
        start_ts = self._normalize_optional_timestamp(start) if start is not None else now - timedelta(hours=hours)
        end_ts = self._normalize_optional_timestamp(end) if end is not None else now
        resolved_symbol = symbol if symbol is not None else self._default_symbol(indicator, channel)
        frame = self.engine.get_indicator(
            indicator,
            channel,
            timeframe,
            symbol=resolved_symbol,
        )
        frame = ensure_frame_utc(frame)
        snapshot_frame = pd.DataFrame()
        if timeframe is not None and self.history_cache:
            snapshot_end = end_ts if frame.empty else min(end_ts, frame.index.min())
            snapshot_frame = self.get_snapshot(
                indicator,
                channel,
                timeframe,
                resolved_symbol,
                start=start_ts,
                end=snapshot_end,
            )
        if not frame.empty:
            frame = frame.loc[(frame.index >= start_ts) & (frame.index <= end_ts)]
        combined = pd.concat([snapshot_frame, frame])
        if combined.empty:
            return combined
        combined = ensure_frame_utc(combined)
        combined = combined[~combined.index.duplicated(keep="last")].sort_index()
        combined = combined.loc[(combined.index >= start_ts) & (combined.index <= end_ts)]
        return combined

    # 内部方法 ------------------------------------------------------------------
    async def _handle_packet(self, packet: DataPacket) -> None:
        await asyncio.to_thread(self._handle_packet_sync, packet)

    # NOTE: 同步版本用于 offload，保持既有处理逻辑
    def _handle_packet_sync(self, packet: DataPacket) -> None:
        table = str(packet.metadata.get("table_name") or packet.channel.value)
        symbol = self._resolve_symbol(packet)
        frame = ensure_frame_utc(packet.frame)
        start = frame.index.min()
        end = frame.index.max()

        if not self.time_manager.is_active(table, symbol, start, end):
            logger.info(f'该packet不在活跃范围内：table: {table}, symbol: {symbol}, start: {start}, end: {end}')
            return
        if not self.time_manager.is_within_retention(table, symbol, frame.index):
            logger.info(f'该packet不在保留范围内，加入历史任务计划：table: {table}, symbol: {symbol}, start: {start}, end: {end}')
            self._schedule_fetch_task(table, symbol, start, end)
            return

        retention_hint = self.time_manager.retention_floor(table, symbol)
        accepted = self.engine.process_packet(
            packet,
            mode="realtime",
            retention_hint=retention_hint,
            symbol=symbol,
        )
        if not accepted:
            self._schedule_fetch_task(table, symbol, start, end)

    def _bootstrap_configs(self, configs: Sequence[Mapping[str, object]]) -> None:
        for config in configs:
            table = str(config["table_name"])
            symbol_value = config.get("symbol")
            symbol = str(symbol_value) if symbol_value is not None else ""
            start = config.get("start")
            end = config.get("end")
            ranges = self.time_manager.update_range(table, symbol, start, end)
            for time_range in ranges:
                self._prime_tasks(table, symbol, time_range)

    def _prime_tasks(self, table: str, symbol: str, time_range: TimeRange) -> None:
        range_end = time_range.end or pd.Timestamp.now(tz="UTC")
        if range_end <= time_range.start:
            return
        period = self._period_duration
        cursor = time_range.start.floor(period)
        while cursor < range_end:
            window_end = min(cursor + period, range_end)
            self._schedule_fetch_task(table, symbol, cursor, window_end)
            cursor = window_end

    def _schedule_fetch_task(
        self,
        table: str,
        symbol: str,
        start: pd.Timestamp,
        end: Optional[pd.Timestamp],
    ) -> FetchTask:
        period = self._period_duration
        aligned_start, aligned_end = self._align_window(start, end)
        execute_time = pd.Timestamp.now(tz="UTC") + pd.Timedelta(minutes=2)
        task = self.task_store.ensure_task(
            table=table,
            symbol=symbol,
            start=aligned_start,
            end=aligned_end,
            period=period,
            execute_time=execute_time,
        )
        logger.info(
            "Scheduled FetchTask table=%s symbol=%s start=%s end=%s exec=%s",
            table,
            symbol,
            self._format_ts(aligned_start),
            self._format_ts(aligned_end),
            self._format_ts(execute_time),
        )
        self.task_manager.notify_new_task()
        return task

    def _resolve_symbol(self, packet: DataPacket) -> str:
        symbol = packet.metadata.get("symbol")
        if symbol:
            return str(symbol)
        frame = packet.frame
        for column in ("symbol", "underlying"):
            if column in frame.columns:
                value = frame[column].iloc[0]
                if isinstance(value, str):
                    return value
                if pd.notna(value):
                    return str(value)
        return ""

    async def _start_snapshot_loop(self) -> None:
        if self._snapshot_interval is None or not self.history_cache:
            return
        if self._snapshot_thread and self._snapshot_thread.is_alive():
            return
        self._snapshot_thread_stop = False
        interval = max(self._snapshot_interval.total_seconds(), 1.0)
        thread = threading.Thread(
            target=self._snapshot_loop,
            args=(interval,),
            name="indicator-snapshot-loop",
            daemon=True,
        )
        self._snapshot_thread = thread
        thread.start()
        logger.info("Snapshot loop started interval=%ss", interval)

    async def _stop_snapshot_loop(self) -> None:
        thread = self._snapshot_thread
        if not thread:
            return
        self._snapshot_thread_stop = True
        await asyncio.to_thread(thread.join)
        self._snapshot_thread = None
        self._run_snapshot_once()

    def _snapshot_loop(self, interval: float) -> None:
        while not self._snapshot_thread_stop:
            self._run_snapshot_once()
            time.sleep(interval)
        logger.info("Snapshot loop stopped")

    def _run_snapshot_once(self) -> None:
        try:
            self.snapshot_indicators()
        except Exception:
            logger.exception("Snapshot loop iteration failed")

    async def trigger_snapshot(self, before: Optional[pd.Timestamp] = None) -> dict:
        before_ts = self._normalize_optional_timestamp(before)
        return await asyncio.to_thread(self.snapshot_indicators, before_ts)

    def snapshot_indicators(self, before: Optional[pd.Timestamp] = None) -> dict:
        if not self.history_cache:
            return {"saved_rows": 0, "batches": []}
        before_ts = self._normalize_optional_timestamp(before)
        summary: list[dict] = []
        for indicator, channel, symbol_value, aggregator in self.engine.iter_aggregators():
            for timeframe in aggregator.timeframes:
                frame = aggregator.get(timeframe)
                if frame.empty:
                    continue
                if before_ts is not None:
                    frame = frame.loc[:before_ts]
                    if frame.empty:
                        continue
                frame = frame.sort_index()
                key = (indicator, channel, symbol_value, timeframe)
                changed = self._diff_snapshot_frame(key, frame)
                if changed.empty:
                    continue
                self.history_cache.store_frames(
                    indicator,
                    channel,
                    symbol_value,
                    timeframe,
                    changed,
                    replace_existing=True,
                )
                summary.append(
                    {
                        "indicator": indicator,
                        "channel": channel.value,
                        "symbol": symbol_value,
                        "timeframe": timeframe.label,
                        "rows": len(changed),
                        "end": changed.index.max().isoformat(),
                    }
                )
        total_rows = sum(item["rows"] for item in summary)
        logger.info("指标快照完成 saved_rows=%s batches=%s", total_rows, len(summary))
        return {"saved_rows": total_rows, "batches": summary}

    async def _execute_fetch_task(self, task: FetchTask) -> None:
        logger.info(
            "Executing FetchTask table=%s symbol=%s start=%s end=%s",
            task.table,
            task.symbol,
            self._format_ts(task.start),
            self._format_ts(task.end),
        )
        try:
            channel = resolve_channel(task.table)
            retention_hint = self.time_manager.retention_floor(task.table, task.symbol)
            in_retention = self.time_manager.is_within_retention(task.table, task.symbol, task.start)
            mode = "realtime" if in_retention else "history"
            frames = await asyncio.to_thread(self._fetch_historical_frames, task)
            if not frames:
                logger.info(
                    "FetchTask table=%s symbol=%s produced no frames",
                    task.table,
                    task.symbol,
                )
                return
            non_empty_frames = [frame for frame in frames if not frame.empty]
            if not non_empty_frames:
                logger.info(
                    "FetchTask table=%s symbol=%s returned only empty frames",
                    task.table,
                    task.symbol,
                )
                return
            total_rows = 0
            for index, frame in enumerate(non_empty_frames):
                total_rows += len(frame)
                packet = DataPacket(
                    channel=channel,
                    frame=frame,
                    metadata={"table_name": task.table, "symbol": task.symbol, "source": "history"},
                )
                history_end = mode == "history" and index == len(non_empty_frames) - 1
                self.engine.process_packet(
                    packet,
                    mode=mode,
                    history_end=history_end,
                    retention_hint=retention_hint,
                    symbol=task.symbol,
                )
            logger.info(
                "Completed FetchTask table=%s symbol=%s batches=%s rows=%s",
                task.table,
                task.symbol,
                len(non_empty_frames),
                total_rows,
            )
        except Exception:
            logger.exception(
                "FetchTask execution failed table=%s symbol=%s start=%s end=%s",
                task.table,
                task.symbol,
                self._format_ts(task.start),
                self._format_ts(task.end),
            )
            raise

    def _fetch_historical_frames(self, task: FetchTask) -> list[pd.DataFrame]:
        if task.end is None:
            return []
        frames: list[pd.DataFrame] = []
        settings = self._get_table_settings(task.table)
        for frame in self.stream.stream_range_data(
            table_name=task.table,
            symbol=task.symbol,
            start=task.start,
            end=task.end,
            batch_size=settings.batch_size,
        ):
            if not frame.empty:
                frames.append(frame)
        return frames

    def _get_table_settings(self, table: str) -> TableSyncSettings:
        return self._table_settings.get(table) or get_table_settings(table)

    @staticmethod
    def _format_ts(value: Optional[pd.Timestamp]) -> str:
        if value is None:
            return "None"
        if value.tzinfo:
            return value.isoformat()
        return value.tz_localize("UTC").isoformat()

    def _register_default_calculators(self) -> None:
        """为新建的指标引擎注册默认的指标计算器。"""

        existing = {calculator.name for calculator in self.engine.registry.calculators}
        defaults = [
            TradePriceIndicator(),
            OrderBookSpreadDeviationIndicator(),
            OrderBookLayerOBIIndicator(),
            OptionPremiumImbalanceIndicator(),
            OpenInterestIndicator(),
            TopTraderPositionRatioIndicator(),
            TopTraderAccountRatioIndicator(),
            GlobalAccountRatioIndicator(),
        ]
        for calculator in defaults:
            if calculator.name in existing:
                continue
            self._register_calculator(calculator)

    def _register_calculator(self, calculator) -> None:
        channels = calculator.channels
        channel_map = {channel: self._timeframes for channel in channels}
        self.engine.register_calculator(calculator, timeframes=channel_map)
    def _align_window(self, start: pd.Timestamp, end: Optional[pd.Timestamp]) -> tuple[pd.Timestamp, pd.Timestamp]:
        period = self._period_duration
        normalized_start = self._ensure_utc(start)
        aligned_start = normalized_start.floor(period)
        window_end = self._ensure_utc(end) if end is not None else aligned_start + period
        aligned_end = window_end.ceil(period)
        if aligned_end <= aligned_start:
            aligned_end = aligned_start + period
        return aligned_start, aligned_end

    @staticmethod
    def _ensure_utc(timestamp: pd.Timestamp) -> pd.Timestamp:
        return ensure_utc_timestamp(timestamp)

    def _derive_timeframes(self, max_timeframe: TimeFrame) -> tuple[TimeFrame, ...]:
        ordered = [
            TimeFrame.MINUTE_1,
            TimeFrame.MINUTE_5,
            TimeFrame.MINUTE_15,
            TimeFrame.MINUTE_30,
            TimeFrame.HOUR_1,
            TimeFrame.HOUR_4,
            TimeFrame.DAY_1,
        ]
        max_index = ordered.index(max_timeframe) if max_timeframe in ordered else len(ordered) - 1
        return tuple(ordered[: max_index + 1])

    @staticmethod
    def _normalize_cutoff(timestamp: pd.Timestamp) -> pd.Timestamp:
        if timestamp.tzinfo is None:
            return timestamp.tz_localize("UTC")
        return timestamp.tz_convert("UTC")

    @staticmethod
    def _extract_datetime_index(index) -> Optional[pd.DatetimeIndex]:
        if isinstance(index, pd.DatetimeIndex):
            return index
        if isinstance(index, pd.MultiIndex):
            level = index.get_level_values(0)
            if is_datetime64_any_dtype(level):
                return pd.DatetimeIndex(level)
        return None

    @staticmethod
    def _match_index_timezone(start: pd.Timestamp, index: pd.DatetimeIndex) -> pd.Timestamp:
        tz = index.tz
        if tz is None:
            return start.tz_localize(None)
        return start.tz_convert(tz)

    @staticmethod
    def _normalize_duration(
        value: Optional[pd.Timedelta | timedelta | float | int],
        default: Optional[pd.Timedelta],
        *,
        allow_zero: bool = False,
    ) -> Optional[pd.Timedelta]:
        if value is None:
            duration = default
        elif isinstance(value, pd.Timedelta):
            duration = value
        elif isinstance(value, timedelta):
            duration = pd.Timedelta(value)
        elif isinstance(value, (int, float)):
            duration = pd.to_timedelta(value, unit="s")
        else:
            duration = default
        if duration is None:
            return None
        if duration < pd.Timedelta(0):
            return None
        if duration == pd.Timedelta(0) and not allow_zero:
            return None
        return duration

    @staticmethod
    def _normalize_optional_timestamp(value: Optional[pd.Timestamp | str]) -> Optional[pd.Timestamp]:
        if value is None:
            return None
        timestamp = pd.Timestamp(value)
        return IndicatorService._ensure_utc(timestamp)

    def _default_symbol(self, indicator: str, channel: DataChannel) -> str:
        aggregator = self.engine.get_aggregator(indicator, channel)
        if aggregator:
            return aggregator.symbol
        return ""

    def _diff_snapshot_frame(
        self,
        key: tuple[str, DataChannel, str, TimeFrame],
        frame: pd.DataFrame,
    ) -> pd.DataFrame:
        frame = ensure_frame_utc(frame).sort_index()
        previous = self._snapshot_cache.get(key)
        if previous is None or previous.empty:
            self._snapshot_cache[key] = frame.copy()
            return frame
        previous = ensure_frame_utc(previous).sort_index()
        common = frame.index.intersection(previous.index)
        changed_idx = pd.Index([])
        if not common.empty:
            aligned_current = frame.loc[common]
            aligned_prev = previous.loc[common]
            diff_mask = aligned_current.ne(aligned_prev).any(axis=1)
            changed_idx = diff_mask[diff_mask].index
        new_idx = frame.index.difference(previous.index)
        target_idx = changed_idx.union(new_idx)
        if target_idx.empty:
            self._snapshot_cache[key] = frame.copy()
            return pd.DataFrame()
        indicator, channel, symbol_value, timeframe = key
        changed_count = len(changed_idx)
        new_count = len(new_idx)
        total_rows = len(frame)
        if changed_count and (changed_count > new_count or changed_count > 10):
            logger.warning(
                "Snapshot diff rewrote existing rows indicator=%s channel=%s symbol=%s timeframe=%s changed=%s new=%s total=%s range=(%s,%s)",
                indicator,
                channel.value,
                symbol_value or "",
                timeframe.label,
                changed_count,
                new_count,
                total_rows,
                frame.index.min().isoformat() if not frame.empty else "n/a",
                frame.index.max().isoformat() if not frame.empty else "n/a",
            )
        result = frame.loc[target_idx]
        self._snapshot_cache[key] = frame.copy()
        return result
