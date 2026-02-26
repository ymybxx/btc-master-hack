#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
实时数据流服务

提供基于ClickHouse WATCH查询的实时数据流服务，仅负责实时增量推送。
"""

import asyncio
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from typing import AsyncGenerator, Dict, Any, List, Optional, Set

import pandas as pd

from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from utils.time_utils import ensure_utc_timestamp, ensure_utc_datetime, ensure_frame_utc
from ..config import get_table_settings
from ..domain import DataPacket, resolve_channel
from .models import DataConverter

logger = setup_logger(__name__)


class RealTimeDataStream:
    """实时数据流服务，仅负责实时增量推送。"""

    def __init__(self, poll_interval: float = 1.0, idle_flush_interval: float = 1.0) -> None:
        """初始化数据流服务。"""
        self.client = get_clickhouse_client()
        self.converter = DataConverter()
        self.poll_interval = poll_interval
        self.idle_flush_interval = idle_flush_interval
        self._active_streams: Set[str] = set()

        logger.info(
            "RealTimeDataStream 初始化完成，轮询间隔: %ss，空闲强制推送: %ss",
            poll_interval,
            idle_flush_interval,
        )

    def _build_where_conditions(self, symbol: str, table_type: str) -> str:
        """
        根据表类型构建WHERE条件

        Args:
            symbol: 交易对符号（现货: 'BTC-USDT', 期货: 'BTC-USDT-PERP', 期权: 'BTC'）
            table_type: 表类型

        Returns:
            WHERE条件字符串
        """
        if 'option' in table_type.lower():
            # 期权表使用underlying字段
            return f"underlying = '{symbol}'"
        else:
            # 现货和期货表使用symbol字段
            return f"symbol = '{symbol}'"

    def _resolve_batch_size(
        self,
        table_name: str,
        batch_size: Optional[int] = None,
    ) -> int:
        """根据表名和入参计算批量大小。"""

        if batch_size:
            return batch_size
        return get_table_settings(table_name).batch_size

    async def _get_data_stream(
        self,
        table_name: str,
        where_conditions: Optional[str] = None,
        batch_size: Optional[int] = None,
    ) -> AsyncGenerator[pd.DataFrame, None]:
        stream_id = f"{table_name}:{where_conditions or 'ALL'}"

        if stream_id in self._active_streams:
            logger.warning(f"数据流 {stream_id} 已经在运行中")
            return

        self._active_streams.add(stream_id)
        logger.info(f"开始数据流: {stream_id}, table: {table_name}")

        try:
            # 连接ClickHouse
            self.client.connect()

            # 数据类型检测
            data_type = self.converter.detect_table_type(table_name)
            logger.info(f"检测到数据类型: {data_type}")

            resolved_batch = self._resolve_batch_size(table_name, batch_size=batch_size)

            fallback_cursor = datetime.now(timezone.utc) - timedelta(minutes=1)
            state = {
                'last_trade_time': None,
                'last_trade_id': None,
                'last_receipt_time': fallback_cursor,
                'cached_trade_ids': set(),
            }

            logger.info(f"开始实时数据流...")
            realtime_buffer: List[Dict[str, Any]] = []
            record_count = 0

            poller = self.client.start_realtime_polling(
                table_name=table_name,
                last_receipt_time=state.get('last_receipt_time'),
                cached_trade_ids=state.get('cached_trade_ids'),
                where_conditions=where_conditions,
                poll_interval=self.poll_interval,
                batch_size=resolved_batch,
            )

            loop = asyncio.get_running_loop()
            poll_task = asyncio.create_task(poller.__anext__())
            last_flush_time = loop.time()

            while True:
                done, _ = await asyncio.wait({poll_task}, timeout=self.idle_flush_interval)
                now = loop.time()

                if not done:
                    if realtime_buffer and now - last_flush_time >= self.idle_flush_interval:
                        df = self.converter.records_to_dataframe(realtime_buffer, data_type)
                        if not df.empty:
                            logger.info(
                                f"空闲推送实时批次: {len(df)} 条记录，table: {table_name}")
                            yield df
                        realtime_buffer.clear()
                        last_flush_time = now
                    continue

                try:
                    record = poll_task.result()
                except StopAsyncIteration:
                    break

                # 标准化记录
                standardized_record = self.converter.standardize_record(record, table_name)
                realtime_buffer.append(standardized_record)
                record_count += 1

                receipt_time = record.get('receipt_time')
                if receipt_time:
                    normalized = self._normalize_timestamp(receipt_time)
                    if normalized:
                        state['last_receipt_time'] = normalized
                        trade_id = record.get('trade_id')
                        if trade_id is not None:
                            state['cached_trade_ids'] = {trade_id}

                # 达到实时数据批次大小时处理数据
                if len(realtime_buffer) >= resolved_batch:
                    df = self.converter.records_to_dataframe(realtime_buffer, data_type)
                    if not df.empty:
                        logger.info(f"到达批次上限，推送实时数据: {len(df)} 条记录， table: {table_name}")
                        yield df
                    realtime_buffer.clear()
                    last_flush_time = now

                # 定期让出执行权
                if record_count % 10 == 0:
                    await asyncio.sleep(0.001)

                poll_task = asyncio.create_task(poller.__anext__())

            # 推送剩余实时数据
            if realtime_buffer:
                df = self.converter.records_to_dataframe(realtime_buffer, data_type)
                if not df.empty:
                    logger.info(f"推送最终实时批次: {len(df)} 条记录, table: {table_name}")
                    yield df

            if poll_task and not poll_task.done():
                with suppress(asyncio.CancelledError):
                    poll_task.cancel()

        except Exception as e:
            logger.error(f"数据流 {stream_id} 出错: {e}")
            raise

        finally:
            self._active_streams.discard(stream_id)
            logger.info(f"数据流 {stream_id} 已结束")

    async def get_multiple_streams(self, configs: List[Dict[str, Any]]) -> AsyncGenerator[
        Dict[str, pd.DataFrame], None]:
        """
        同时获取多个数据流

        Args:
            configs: 数据流配置列表，每个配置包含：
                    - table_name: 表名
                    - symbol: 交易对（可选）
                    - include_initial: 是否包含历史数据（可选）
                    - batch_size: 批量大小覆盖（可选）

        Yields:
            字典，键为流标识，值为DataFrame
        """
        logger.info(f"启动多数据流监听，共 {len(configs)} 个流")

        async def single_stream(config: Dict[str, Any], stream_name: str):
            """单个数据流的协程"""
            table_name = config['table_name']
            symbol = config.get('symbol')
            include_initial = config.get('include_initial', True)
            where_conditions = self._build_where_conditions(symbol, table_name) if symbol else None

            try:
                async for df in self._get_data_stream(
                        table_name=table_name,
                        where_conditions=where_conditions,
                        include_initial=include_initial,
                        batch_size=None,
                ):
                    yield stream_name, df
            except Exception as e:
                logger.error(f"数据流 {stream_name} 失败: {e}")

        # 创建所有数据流的协程
        streams = []
        for i, config in enumerate(configs):
            stream_name = f"{config['table_name']}_{config.get('symbol', 'ALL')}_{i}"
            stream_gen = single_stream(config, stream_name)
            streams.append(stream_gen)

        # 合并多个异步生成器
        async for stream_name, df in self._merge_async_generators(streams):
            yield {stream_name: df}

    async def _merge_async_generators(self, generators):
        """合并多个异步生成器（正确可靠版本）"""

        # 映射：task -> generator
        task_map = {
            asyncio.create_task(gen.__anext__()): gen
            for gen in generators
        }

        while task_map:
            done, _ = await asyncio.wait(
                task_map.keys(),
                return_when=asyncio.FIRST_COMPLETED
            )

            for task in done:
                gen = task_map.pop(task)   # 直接拿到对应的 generator，不靠 index

                try:
                    result = task.result()
                    yield result

                    # 为这个 generator 创建下一次任务
                    next_task = asyncio.create_task(gen.__anext__())
                    task_map[next_task] = gen

                except StopAsyncIteration:
                    # 该 generator 结束了，啥都不用做，直接丢掉
                    continue

                except Exception as e:
                    logger.error(f"合并生成器时出错: {e}")
                    continue

    async def stream_packets(self, configs: List[Dict[str, Any]]) -> AsyncGenerator[DataPacket, None]:
        """以 DataPacket 形式提供多表实时数据。"""

        async def single_stream(config: Dict[str, Any]):
            table_name = config['table_name']
            channel = resolve_channel(table_name)
            symbol = config.get('symbol')
            where_conditions = self._build_where_conditions(symbol, table_name) if symbol else None

            async for frame in self._get_data_stream(
                table_name=table_name,
                where_conditions=where_conditions,
                batch_size=None,
            ):
                if frame.empty:
                    continue
                metadata = {"table_name": table_name, "symbol": symbol}
                yield DataPacket(channel=channel, frame=frame, metadata=metadata)

        generators = [single_stream(config) for config in configs]
        async for packet in self._merge_async_generators(generators):
            yield packet

    def stream_range_data(
        self,
        table_name: str,
        symbol: Optional[str],
        start: pd.Timestamp,
        end: pd.Timestamp,
        batch_size: Optional[int] = None,
    ):
        """按指定 start/end 范围抓取历史数据。"""

        where_conditions = self._build_where_conditions(symbol, table_name) if symbol else None
        batch = batch_size or self._resolve_batch_size(table_name)
        data_type = self.converter.detect_table_type(table_name)
        start_ts = ensure_utc_timestamp(start)
        end_ts = ensure_utc_timestamp(end)
        if start_ts is None or end_ts is None:
            raise ValueError("start/end timestamps must be provided")

        try:
            self.client.connect()
            for result in self.client.iterate_time_range(
                table_name=table_name,
                start=start_ts.to_pydatetime(),
                end=end_ts.to_pydatetime(),
                where_conditions=where_conditions,
                batch_size=batch,
            ):
                records = []
                for row in result.result_rows:
                    record = dict(zip(result.column_names, row))
                    standardized_record = self.converter.standardize_record(record, table_name)
                    records.append(standardized_record)
                df = self.converter.records_to_dataframe(records, data_type)
                if df.empty:
                    continue
                df = ensure_frame_utc(df)
                df = df.loc[start_ts:end_ts]
                if df.empty:
                    continue
                yield df
        except Exception:
            logger.exception(
                "按区间抓取历史数据失败: table=%s symbol=%s start=%s end=%s",
                table_name,
                symbol,
                start_ts,
                end_ts,
            )
            yield pd.DataFrame()

    def close(self):
        """关闭数据流服务"""
        logger.info("关闭RealTimeDataStream")
        self.client.close()
        self._active_streams.clear()

    @staticmethod
    def _normalize_timestamp(value: Optional[datetime]) -> Optional[datetime]:
        if value is None:
            return None
        normalized = ensure_utc_datetime(value)
        if normalized is None:
            return None
        return normalized.replace(tzinfo=None)
