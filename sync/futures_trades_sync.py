#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import contextlib
from datetime import datetime, timezone
from typing import List, Dict

from cryptofeed import FeedHandler
from cryptofeed.defines import TRADES
from cryptofeed.exceptions import ExhaustedRetries
from cryptofeed.exchanges import BinanceFutures

from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from config.config import PROXY_CONFIG
from sync.feed_retry import feed_restart_guard

# ====================== 配置区 ======================
SYMBOLS = ['BTC-USDT-PERP']  # 永续合约符号 (cryptofeed标准格式)
DATABASE = 'default'
TABLE = 'futures_trades'
BATCH_SIZE = 100
# ===================================================
RESTART_DELAY = 30

logger = setup_logger(__name__)

# 全局缓冲区 + 锁
buffer: List[Dict] = []
buffer_lock = asyncio.Lock()
clickhouse_client = get_clickhouse_client()


# ====================== ClickHouse 建表 ======================
def create_table_if_not_exists():
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        symbol String,
        trade_id UInt64,
        price Decimal(18, 8),
        qty Decimal(18, 8),
        time DateTime64(3,'UTC'),
        is_buyer_maker Bool,
        receipt_time DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
        ver UInt32 DEFAULT toUInt32(toUnixTimestamp64Milli(receipt_time)),
        INDEX idx_receipt_time (receipt_time) TYPE minmax GRANULARITY 64
    ) ENGINE = ReplacingMergeTree(ver)
    PARTITION BY toYYYYMMDD(time)
    ORDER BY (symbol, trade_id)
    TTL time + INTERVAL 180 DAY
    SETTINGS index_granularity = 8192
    """
    clickhouse_client.execute_command(create_sql)
    logger.info(f"表 {DATABASE}.{TABLE} 已确认/创建")


# ====================== 异步批量插入 ======================
async def flush_buffer():
    global buffer
    async with buffer_lock:
        if not buffer:
            return
        data = buffer.copy()
        buffer.clear()

    # 转换数据格式为列表格式
    rows = []
    for item in data:
        rows.append([
            item['symbol'],
            int(item['trade_id']),
            float(item['price']),
            float(item['qty']),
            item['time'],
            item['is_buyer_maker'],
            item['receipt_time']
        ])

    try:
        result = clickhouse_client.insert_data(
            table=TABLE,
            data=rows,
            column_names=['symbol', 'trade_id', 'price', 'qty', 'time', 'is_buyer_maker', 'receipt_time']
        )
        logger.info(f"成功插入 {len(rows):,} 条永续合约交易数据")
    except Exception as e:
        logger.error(f"插入失败，错误类型: {type(e).__name__}, 错误信息: {e}")
        logger.error(f"数据样本: {data[0] if data else 'None'}")
        async with buffer_lock:
            buffer.extend(data)


# ====================== 定时 flush 任务 ======================
async def auto_flush_task():
    while True:
        await asyncio.sleep(1)
        async with buffer_lock:
            should_flush = len(buffer) >= BATCH_SIZE
        if should_flush:
            await flush_buffer()


# ====================== 交易回调（异步） ======================
async def trade_callback(trade, receipt_timestamp):
    data = {
        'symbol': trade.symbol,
        'trade_id': trade.id,
        'price': trade.price,
        'qty': trade.amount,
        'time': datetime.fromtimestamp(trade.timestamp, tz=timezone.utc),
        'is_buyer_maker': trade.side == 'sell',
        'receipt_time': datetime.fromtimestamp(receipt_timestamp, tz=timezone.utc)
    }
    logger.debug("futures trade received: %s, buffer size: %s", data, len(buffer))

    buffer.append(data)


async def _run_futures_trades_once() -> None:
    logger.info(f"启动期货交易数据同步: {SYMBOLS}")

    clickhouse_client.connect()
    create_table_if_not_exists()
    flush_task = asyncio.create_task(auto_flush_task())
    fh = FeedHandler()
    fh.add_feed(
        BinanceFutures(
            symbols=SYMBOLS,
            channels=[TRADES],
            callbacks={TRADES: trade_callback},
            http_proxy=PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None,
        )
    )

    try:
        async with feed_restart_guard(logger, "期货交易") as restart_event:
            fh.run(start_loop=False)
            await restart_event.wait()
            raise ExhaustedRetries()
    finally:
        fh.stop()
        flush_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await flush_task
        await flush_buffer()
        clickhouse_client.close()
        logger.info("期货交易同步已安全退出")


async def run_sync():
    while True:
        try:
            await _run_futures_trades_once()
        except ExhaustedRetries:
            logger.warning("期货交易 feed 断开，%ss 后尝试重连", RESTART_DELAY)
            await asyncio.sleep(RESTART_DELAY)
            continue
        break


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期货交易同步已停止")
    except Exception as e:
        logger.error(f"期货交易同步运行错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())
