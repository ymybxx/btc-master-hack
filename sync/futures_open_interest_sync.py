#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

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
REALTIME_INTERVAL_SECONDS = 10
BINANCE_BASE_URL = 'https://fapi.binance.com'
LATEST_ENDPOINT = '/fapi/v1/openInterest'
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=15)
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


def insert_open_interest_rows(records: List[Dict]) -> None:
    if not records:
        return
    rows = [[DB_SYMBOL, record['time'], record['openinterest'], record['receipt_time']] for record in records]
    clickhouse_client.insert_data(
        table=TABLE,
        data=rows,
        column_names=['symbol', 'time', 'openinterest', 'receipt_time'],
    )
    logger.info("插入 %s 条 open interest 数据，时间范围 %s - %s",
                len(records), records[0]['time'], records[-1]['time'])


def get_latest_timestamp_ms() -> Optional[int]:
    query = f"""
    SELECT toInt64(max(toUnixTimestamp64Milli(time)))
    FROM {DATABASE}.{TABLE}
    WHERE symbol = %(symbol)s
    """
    result = clickhouse_client.execute_query(query, parameters={'symbol': DB_SYMBOL})
    if result.result_rows and result.result_rows[0][0] is not None:
        return int(result.result_rows[0][0])
    return None


async def fetch_json(session: aiohttp.ClientSession, url: str, params: Dict) -> Any:
    try:
        async with session.get(url, params=params, proxy=proxy_url) as response:
            response.raise_for_status()
            return await response.json()
    except ClientError as exc:
        logger.error("请求 %s 失败: %s", url, exc)
        raise


async def fetch_latest_open_interest(session: aiohttp.ClientSession) -> Dict:
    url = f"{BINANCE_BASE_URL}{LATEST_ENDPOINT}"
    payload = await fetch_json(session, url, params={'symbol': SYMBOL})
    ts_ms = int(payload['time'])
    value = float(payload['openInterest'])
    return {
        'timestamp_ms': ts_ms,
        'time': datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc),
        'openinterest': value,
        'receipt_time': datetime.now(timezone.utc),
    }


async def realtime_loop(session: aiohttp.ClientSession, last_timestamp_ms: Optional[int]) -> None:
    logger.info("实时 open interest 轮询已启动，每 %s 秒一次", REALTIME_INTERVAL_SECONDS)
    latest = last_timestamp_ms
    while True:
        try:
            record = await fetch_latest_open_interest(session)
            ts_ms = record['timestamp_ms']
            if latest is None or ts_ms > latest:
                insert_open_interest_rows([record])
                latest = ts_ms
            else:
                logger.debug("忽略旧 open interest 数据 %s <= %s", ts_ms, latest)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("实时拉取 open interest 失败: %s", exc)
        await asyncio.sleep(REALTIME_INTERVAL_SECONDS)


async def run_sync() -> None:
    logger.info("启动 Binance 永续 open interest 同步任务 (%s)", SYMBOL)
    clickhouse_client.connect()
    create_table_if_not_exists()

    try:
        async with aiohttp.ClientSession(timeout=REQUEST_TIMEOUT) as session:
            latest_ts = get_latest_timestamp_ms()
            await realtime_loop(session, latest_ts)
    except asyncio.CancelledError:
        logger.info("open interest 同步任务收到取消信号")
        raise
    finally:
        clickhouse_client.close()
        logger.info("open interest 同步任务已退出")


async def main():
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断 open interest 同步任务")


if __name__ == '__main__':
    asyncio.run(main())
