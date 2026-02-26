#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Sequence, Set, Tuple

import aiohttp
from aiohttp import ClientError

from config.config import PROXY_CONFIG
from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger

# ====================== 配置区 ======================
DATABASE = 'default'
TABLE = 'futures_long_short_ratio'
SYMBOL = 'BTCUSDT'
DB_SYMBOL = 'BTC-USDT-PERP'
LOOKBACK_DAYS = 30
PERIOD = '5m'
API_LIMIT = 500
BINANCE_BASE_URL = 'https://fapi.binance.com'
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=15)
API_SLEEP_SECONDS = 0.2
PERIOD_MS = 5 * 60 * 1000
MAX_GAP_HOURS = 12
MAX_GAP_MS = MAX_GAP_HOURS * 60 * 60 * 1000
REPAIR_INTERVAL_SECONDS = 10
# ===================================================


@dataclass(frozen=True)
class RatioType:
    identifier: str
    endpoint: str


RATIO_TYPES: Sequence[RatioType] = (
    RatioType('TOP_TRADER', '/futures/data/topLongShortPositionRatio'),
    RatioType('TOP_ACCOUNT', '/futures/data/topLongShortAccountRatio'),
    RatioType('GLOBAL_ACCOUNT', '/futures/data/globalLongShortAccountRatio'),
)


logger = setup_logger(__name__)
clickhouse_client = get_clickhouse_client()
proxy_url = PROXY_CONFIG['url'] if PROXY_CONFIG.get('enabled') else None


def create_table_if_not_exists() -> None:
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        symbol String,
        pair String,
        ratio_type String,
        interval String,
        time DateTime64(3, 'UTC'),
        long_short_ratio Float64,
        long_account Float64,
        short_account Float64,
        receipt_time DateTime64(3, 'UTC')
    ) ENGINE = MergeTree
    PARTITION BY toYYYYMM(time)
    ORDER BY (symbol, ratio_type, time)
    TTL time + INTERVAL 365 DAY
    SETTINGS index_granularity = 8192
    """
    clickhouse_client.execute_command(create_sql)
    logger.info("表 %s.%s 已确认/创建", DATABASE, TABLE)


def format_datetime64(dt: datetime) -> str:
    return dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]


def insert_ratio_records(records: Sequence[Dict[str, Any]]) -> None:
    if not records:
        return
    rows = [
        [
            DB_SYMBOL,
            record['pair'],
            record['ratio_type'],
            PERIOD,
            record['time'],
            record['long_short_ratio'],
            record['long_account'],
            record['short_account'],
            record['receipt_time'],
        ]
        for record in records
    ]
    clickhouse_client.insert_data(
        table=TABLE,
        data=rows,
        column_names=[
            'symbol',
            'pair',
            'ratio_type',
            'interval',
            'time',
            'long_short_ratio',
            'long_account',
            'short_account',
            'receipt_time',
        ],
    )
    logger.info("写入 %s 条 %s ratio 数据 (%s - %s)",
                len(records), records[0]['ratio_type'], records[0]['time'], records[-1]['time'])


def load_recent_timestamps(ratio_type: str, start: datetime, end: datetime) -> List[int]:
    query = f"""
    SELECT toInt64(toUnixTimestamp64Milli(time))
    FROM {DATABASE}.{TABLE}
    WHERE symbol = %(symbol)s
      AND ratio_type = %(ratio_type)s
      AND interval = %(interval)s
      AND time >= toDateTime64(%(start)s, 3, 'UTC')
      AND time <= toDateTime64(%(end)s, 3, 'UTC')
    ORDER BY time
    """
    result = clickhouse_client.execute_query(
        query,
        parameters={
            'symbol': DB_SYMBOL,
            'ratio_type': ratio_type,
            'interval': PERIOD,
            'start': format_datetime64(start),
            'end': format_datetime64(end),
        }
    )
    return [int(row[0]) for row in result.result_rows]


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


async def fetch_ratio_history(session: aiohttp.ClientSession,
                              ratio_type: RatioType,
                              start_ms: int,
                              end_ms: int) -> List[Dict[str, Any]]:
    records: Dict[int, Dict[str, Any]] = {}
    next_start_ms = start_ms

    while next_start_ms <= end_ms:
        params = {
            'symbol': SYMBOL,
            'period': PERIOD,
            'limit': API_LIMIT,
            'startTime': next_start_ms,
            'endTime': end_ms,
        }
        url = f"{BINANCE_BASE_URL}{ratio_type.endpoint}"
        payload = await fetch_json(session, url, params)
        if not payload:
            break

        batch_last_ts = None
        for entry in payload:
            raw_ts = entry.get('timestamp') or entry.get('time')
            if raw_ts is None:
                continue
            ts_ms = int(raw_ts)
            if ts_ms < start_ms or ts_ms > end_ms:
                continue

            batch_last_ts = ts_ms if batch_last_ts is None else max(batch_last_ts, ts_ms)
            pair = entry.get('pair') or entry.get('symbol') or SYMBOL
            records[ts_ms] = {
                'timestamp_ms': ts_ms,
                'time': datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc),
                'pair': pair,
                'ratio_type': ratio_type.identifier,
                'long_short_ratio': float(entry.get('longShortRatio', 0.0)),
                'long_account': float(entry.get('longAccount', 0.0)),
                'short_account': float(entry.get('shortAccount', 0.0)),
                'receipt_time': datetime.now(timezone.utc),
            }

        if batch_last_ts is None:
            break

        next_start_ms = batch_last_ts + PERIOD_MS
        if next_start_ms > end_ms:
            break
        await asyncio.sleep(API_SLEEP_SECONDS)

    return [records[ts] for ts in sorted(records)]


async def repair_ratio_type(session: aiohttp.ClientSession, ratio_type: RatioType) -> None:
    now = datetime.now(timezone.utc)
    lookback_start = now - timedelta(days=LOOKBACK_DAYS)

    timestamps = load_recent_timestamps(ratio_type.identifier, lookback_start, now)
    existing_buckets: Set[int] = {ts // PERIOD_MS for ts in timestamps}
    start_ms = int(lookback_start.timestamp() * 1000)
    end_ms = int(now.timestamp() * 1000)
    gaps = detect_gaps(timestamps, start_ms, end_ms)

    if not gaps:
        logger.info("%s 最近一个月数据完整", ratio_type.identifier)
        return

    for gap_start_ms, gap_end_ms in gaps:
        for chunk_start_ms, chunk_end_ms in split_gap(gap_start_ms, gap_end_ms):
            chunk_start = datetime.fromtimestamp(chunk_start_ms / 1000, tz=timezone.utc)
            chunk_end = datetime.fromtimestamp(chunk_end_ms / 1000, tz=timezone.utc)
            logger.info("%s 修复区间 %s - %s", ratio_type.identifier, chunk_start, chunk_end)
            records = await fetch_ratio_history(session, ratio_type, chunk_start_ms, chunk_end_ms)
            if not records:
                logger.warning("%s 区间 %s - %s 未获取到数据", ratio_type.identifier, chunk_start, chunk_end)
                continue

            new_records = []
            for record in records:
                bucket_index = record['timestamp_ms'] // PERIOD_MS
                if bucket_index in existing_buckets:
                    continue
                existing_buckets.add(bucket_index)
                new_records.append(record)

            if not new_records:
                logger.info("%s 区间 %s - %s 数据已齐全", ratio_type.identifier, chunk_start, chunk_end)
                continue

            insert_ratio_records(new_records)


async def run_repair_cycle() -> None:
    logger.info("启动 Binance 长短比修复周期 (%s)", DB_SYMBOL)
    clickhouse_client.connect()
    create_table_if_not_exists()

    try:
        async with aiohttp.ClientSession(timeout=REQUEST_TIMEOUT) as session:
            for ratio_type in RATIO_TYPES:
                await repair_ratio_type(session, ratio_type)
    finally:
        clickhouse_client.close()
        logger.info("本次长短比修复周期完成")


async def run_sync() -> None:
    logger.info("启动 Binance 长短比修复守护任务")
    while True:
        try:
            await run_repair_cycle()
        except asyncio.CancelledError:
            logger.info("长短比修复任务收到取消信号，准备退出")
            raise
        except Exception as exc:
            logger.exception("长短比修复周期失败: %s", exc)

        logger.info("等待 %s 秒后再次运行长短比修复", REPAIR_INTERVAL_SECONDS)
        try:
            await asyncio.sleep(REPAIR_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            logger.info("长短比修复任务等待期间被取消")
            raise


async def main() -> None:
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断长短比修复任务")


if __name__ == '__main__':
    asyncio.run(main())
