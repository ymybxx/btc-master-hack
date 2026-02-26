#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Sequence, Set, Tuple

import aiohttp
from aiohttp import ClientError

from config.config import PROXY_CONFIG
from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger

# ====================== 配置区 ======================
DATABASE = 'default'
TABLE = 'futures_open_interest'
SYMBOL = 'BTCUSDT'
DB_SYMBOL = 'BTC-USDT-PERP'
LOOKBACK_DAYS = 30
STATS_PERIOD = '5m'
STATS_LIMIT = 500
BINANCE_BASE_URL = 'https://fapi.binance.com'
HISTORY_ENDPOINT = '/futures/data/openInterestHist'
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=15)
HISTORY_REQUEST_INTERVAL = 0.2
PERIOD_MS = 5 * 60 * 1000
MAX_GAP_HOURS = 12
MAX_GAP_MS = MAX_GAP_HOURS * 60 * 60 * 1000
REPAIR_INTERVAL_SECONDS = 30
# ===================================================

logger = setup_logger(__name__)
clickhouse_client = get_clickhouse_client()
proxy_url = PROXY_CONFIG['url'] if PROXY_CONFIG.get('enabled') else None


def create_table_if_not_exists() -> None:
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        symbol String,
        time DateTime64(3, 'UTC'),
        openinterest Float64,
        receipt_time DateTime64(3, 'UTC')
    ) ENGINE = MergeTree
    PARTITION BY toYYYYMM(time)
    ORDER BY (symbol, time)
    TTL time + INTERVAL 365 DAY
    SETTINGS index_granularity = 8192
    """
    clickhouse_client.execute_command(create_sql)
    logger.info("表 %s.%s 已确认/创建", DATABASE, TABLE)


def format_datetime64(dt: datetime) -> str:
    return dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]


def insert_open_interest_rows(records: Sequence[Dict[str, Any]]) -> None:
    if not records:
        return
    rows = [[DB_SYMBOL, record['time'], record['openinterest'], record['receipt_time']] for record in records]
    clickhouse_client.insert_data(
        table=TABLE,
        data=rows,
        column_names=['symbol', 'time', 'openinterest', 'receipt_time'],
    )
    logger.info("修复写入 %s 条 open interest 数据 (%s - %s)",
                len(records), records[0]['time'], records[-1]['time'])


def load_recent_timestamps(start: datetime, end: datetime) -> List[int]:
    query = f"""
    SELECT toInt64(toUnixTimestamp64Milli(time))
    FROM {DATABASE}.{TABLE}
    WHERE symbol = %(symbol)s
      AND time >= toDateTime64(%(start)s, 3, 'UTC')
      AND time <= toDateTime64(%(end)s, 3, 'UTC')
    ORDER BY time
    """
    result = clickhouse_client.execute_query(
        query,
        parameters={
            'symbol': DB_SYMBOL,
            'start': format_datetime64(start),
            'end': format_datetime64(end)
        }
    )
    timestamps = [int(row[0]) for row in result.result_rows]
    logger.info("最近一个月已有 %s 条 open interest 数据", len(timestamps))
    return timestamps


def detect_gaps(timestamps_ms: Sequence[int],
                range_start_ms: int,
                range_end_ms: int) -> List[Tuple[int, int]]:
    start_index = (range_start_ms + PERIOD_MS - 1) // PERIOD_MS
    end_index = range_end_ms // PERIOD_MS
    if start_index > end_index:
        return []

    bucket_indexes = sorted({ts // PERIOD_MS for ts in timestamps_ms
                             if start_index <= (ts // PERIOD_MS) <= end_index})

    if not bucket_indexes:
        return [(start_index * PERIOD_MS, end_index * PERIOD_MS)]

    gaps: List[Tuple[int, int]] = []
    prev = bucket_indexes[0]
    if prev - start_index >= 1:
        gaps.append((start_index * PERIOD_MS, (prev - 1) * PERIOD_MS))

    for idx in bucket_indexes[1:]:
        if idx - prev > 1:
            gaps.append(((prev + 1) * PERIOD_MS, (idx - 1) * PERIOD_MS))
        prev = idx

    if end_index - prev >= 1:
        gaps.append(((prev + 1) * PERIOD_MS, end_index * PERIOD_MS))

    logger.info("检测到 %s 个需要补全的区间", len(gaps))
    return gaps


def split_gap(gap_start_ms: int, gap_end_ms: int) -> List[Tuple[int, int]]:
    chunks: List[Tuple[int, int]] = []
    chunk_start = gap_start_ms
    while chunk_start <= gap_end_ms:
        chunk_end = min(chunk_start + MAX_GAP_MS - PERIOD_MS, gap_end_ms)
        if chunk_end < chunk_start:
            break
        chunks.append((chunk_start, chunk_end))
        if chunk_end >= gap_end_ms:
            break
        chunk_start = chunk_end + PERIOD_MS
    return chunks


async def fetch_json(session: aiohttp.ClientSession, url: str, params: Dict[str, Any]) -> Any:
    try:
        async with session.get(url, params=params, proxy=proxy_url) as response:
            response.raise_for_status()
            return await response.json()
    except ClientError as exc:
        logger.error("请求 %s 失败: %s", url, exc)
        raise


async def fetch_open_interest_history(session: aiohttp.ClientSession,
                                      start_ms: int,
                                      end_ms: int) -> List[Dict[str, Any]]:
    records: Dict[int, Dict[str, Any]] = {}
    next_start_ms = start_ms

    while next_start_ms <= end_ms:
        params = {
            'symbol': SYMBOL,
            'period': STATS_PERIOD,
            'limit': STATS_LIMIT,
            'startTime': next_start_ms,
            'endTime': end_ms,
        }
        url = f"{BINANCE_BASE_URL}{HISTORY_ENDPOINT}"
        payload = await fetch_json(session, url, params)
        if not payload:
            break

        batch_last_ts = None
        for entry in payload:
            raw_ts = entry.get('timestamp') or entry.get('time')
            if raw_ts is None:
                continue
            raw_oi = entry.get('sumOpenInterest') or entry.get('openInterest')
            if raw_oi is None:
                continue

            ts_ms = int(raw_ts)
            if ts_ms < start_ms or ts_ms > end_ms:
                continue

            batch_last_ts = ts_ms if batch_last_ts is None else max(batch_last_ts, ts_ms)
            records[ts_ms] = {
                'timestamp_ms': ts_ms,
                'time': datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc),
                'openinterest': float(raw_oi),
                'receipt_time': datetime.now(timezone.utc),
            }

        if batch_last_ts is None:
            break

        next_start_ms = batch_last_ts + PERIOD_MS
        if next_start_ms > end_ms:
            break
        await asyncio.sleep(HISTORY_REQUEST_INTERVAL)

    return [records[ts] for ts in sorted(records)]


async def repair_gaps(session: aiohttp.ClientSession) -> None:
    now = datetime.now(timezone.utc)
    lookback_start = now - timedelta(days=LOOKBACK_DAYS)

    timestamps = load_recent_timestamps(lookback_start, now)
    existing_buckets: Set[int] = {ts // PERIOD_MS for ts in timestamps}
    start_ms = int(lookback_start.timestamp() * 1000)
    end_ms = int(now.timestamp() * 1000)
    gaps = detect_gaps(timestamps, start_ms, end_ms)
    if not gaps:
        logger.info("最近一个月内未发现需要修复的 open interest 缺口")
        return

    for gap_start_ms, gap_end_ms in gaps:
        for chunk_start_ms, chunk_end_ms in split_gap(gap_start_ms, gap_end_ms):
            chunk_start = datetime.fromtimestamp(chunk_start_ms / 1000, tz=timezone.utc)
            chunk_end = datetime.fromtimestamp(chunk_end_ms / 1000, tz=timezone.utc)
            logger.info("修复缺口 %s - %s", chunk_start, chunk_end)
            records = await fetch_open_interest_history(session, chunk_start_ms, chunk_end_ms)
            if not records:
                logger.warning("缺口 %s - %s 未获取到统计数据", chunk_start, chunk_end)
                continue

            new_records = []
            for record in records:
                bucket_index = record['timestamp_ms'] // PERIOD_MS
                if bucket_index in existing_buckets:
                    continue
                existing_buckets.add(bucket_index)
                new_records.append(record)
            if not new_records:
                logger.info("区间 %s - %s 数据已存在，跳过插入", chunk_start, chunk_end)
                continue

            insert_open_interest_rows(new_records)


async def run_repair_cycle() -> None:
    logger.info("执行一次 Binance 永续 open interest 修复 (%s)", SYMBOL)
    clickhouse_client.connect()
    create_table_if_not_exists()

    try:
        async with aiohttp.ClientSession(timeout=REQUEST_TIMEOUT) as session:
            await repair_gaps(session)
    finally:
        clickhouse_client.close()
        logger.info("本次 open interest 修复已完成")


async def run_sync() -> None:
    logger.info("启动 Binance 永续 open interest 修复守护任务")
    while True:
        try:
            await run_repair_cycle()
        except asyncio.CancelledError:
            logger.info("open interest 修复任务收到取消信号，准备退出")
            raise
        except Exception as exc:
            logger.exception("open interest 修复周期失败: %s", exc)

        logger.info("等待 %s 秒后再次扫描缺口", REPAIR_INTERVAL_SECONDS)
        try:
            await asyncio.sleep(REPAIR_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            logger.info("open interest 修复任务等待期间被取消")
            raise


async def main() -> None:
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断 open interest 修复任务")


if __name__ == '__main__':
    asyncio.run(main())
