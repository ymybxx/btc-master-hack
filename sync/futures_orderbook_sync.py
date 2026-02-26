#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import contextlib
from datetime import datetime, timezone
from typing import List, Dict

from cryptofeed import FeedHandler
from cryptofeed.defines import L2_BOOK
from cryptofeed.exceptions import ExhaustedRetries
from cryptofeed.exchanges import BinanceFutures

from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from config.config import PROXY_CONFIG
from sync.feed_retry import feed_restart_guard

# ====================== 配置区 ======================
SYMBOL = 'BTC-USDT-PERP'
DATABASE = 'default'
TABLE = 'futures_orderbook'
BATCH_SIZE = 50
DEPTH_LIMIT = 5000 # 获取深度500档
# ===================================================
RESTART_DELAY = 30

logger = setup_logger(__name__)

# 全局缓冲区 + 客户端 + 锁
buffer: List[Dict] = []
buffer_lock = asyncio.Lock()
client = None



# ====================== ClickHouse 建表 ======================
def create_table_if_not_exists():
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        time DateTime64(3, 'UTC'),
        receipt_time DateTime64(3, 'UTC'),
        symbol String,
        bids Array(Tuple(Decimal64(8), Decimal64(8))),
        asks Array(Tuple(Decimal64(8), Decimal64(8))),
        INDEX idx_receipt_time (receipt_time) TYPE minmax GRANULARITY 64
    ) ENGINE = MergeTree
    PARTITION BY toYYYYMMDD(time)
    ORDER BY (symbol, time)
    TTL time + INTERVAL 7 DAY
    SETTINGS index_granularity = 8192
    """
    client.execute_command(create_sql)
    logger.info(f"表 {DATABASE}.{TABLE} 已确认/创建")


# ====================== 异步批量插入 ======================
async def flush_buffer():
    global buffer
    async with buffer_lock:
        if not buffer:
            return
        data = buffer.copy()
        buffer.clear()

    # 按秒级时间戳去重，只保留每秒最新的一条数据
    second_data_map = {}  # key: 秒级时间戳, value: 最新数据

    for item in data:
        second_timestamp = int(item['time'].timestamp())  # 转为秒级时间戳
        second_data_map[second_timestamp] = item  # 后面的会覆盖前面的，保留最新的

    # 获取去重后的数据
    deduplicated_data = list(second_data_map.values())

    # 转换数据格式为列表格式
    rows = []
    for item in deduplicated_data:
        rows.append([
            item['time'],
            item['receipt_time'],
            item['symbol'],
            item['bids'],
            item['asks']
        ])

    try:
        client.insert_data(
            table=TABLE,
            data=rows,
            column_names=['time', 'receipt_time', 'symbol', 'bids', 'asks']
        )
        logger.info(f"成功插入 {len(rows):,} 条订单簿快照 (原始{len(data)}条，去重后{len(rows)}条)")
    except Exception as e:
        logger.error(f"插入失败，错误类型: {type(e).__name__}, 错误信息: {e}")
        logger.error(f"数据样本: {data[0] if data else 'None'}")
        async with buffer_lock:
            buffer.extend(data)


# ====================== 定时 flush 任务 ======================
async def auto_flush_task():
    while True:
        await asyncio.sleep(2)  # 订单簿更新频率较高，2秒刷新一次
        async with buffer_lock:
            should_flush = len(buffer) >= BATCH_SIZE
        if should_flush:
            await flush_buffer()


# ====================== 订单簿回调（异步） ======================
async def orderbook_callback(book, receipt_timestamp):
    exchange_ts = getattr(book, "timestamp", None)
    if exchange_ts:
        timestamp = datetime.fromtimestamp(exchange_ts, tz=timezone.utc)
    else:
        timestamp = datetime.fromtimestamp(receipt_timestamp, tz=timezone.utc)
    receipt_time = datetime.fromtimestamp(receipt_timestamp, tz=timezone.utc)

    # 构建 bids 数组 (价格从高到低)
    bids = []
    for i, price in enumerate(book.book.bids):
        if i >= DEPTH_LIMIT:
            break
        qty = book.book.bids[price]
        bids.append((float(price), float(qty)))

    # 构建 asks 数组 (价格从低到高)
    asks = []
    for i, price in enumerate(book.book.asks):
        if i >= DEPTH_LIMIT:
            break
        qty = book.book.asks[price]
        asks.append((float(price), float(qty)))

    data = {
        'time': timestamp,
        'receipt_time': receipt_time,
        'symbol': book.symbol,
        'bids': bids,
        'asks': asks
    }

    buffer.append(data)

    logger.debug(f"收到订单簿: {book.symbol}, 买单:{len(bids)}, 卖单:{len(asks)}, 缓冲区:{len(buffer)}")


# ====================== 标准同步接口 ======================
async def _run_futures_orderbook_once() -> None:
    global client
    logger.info(f"启动期货订单簿数据同步: {SYMBOL}")

    client = get_clickhouse_client()
    client.connect()
    create_table_if_not_exists()
    flush_task = asyncio.create_task(auto_flush_task())
    fh = FeedHandler()
    fh.add_feed(
        BinanceFutures(
            symbols=[SYMBOL],
            channels=[L2_BOOK],
            callbacks={L2_BOOK: orderbook_callback},
            http_proxy=PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None,
        )
    )

    try:
        async with feed_restart_guard(logger, "期货订单簿") as restart_event:
            fh.run(start_loop=False)
            await restart_event.wait()
            raise ExhaustedRetries()
    finally:
        fh.stop()
        flush_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await flush_task
        await flush_buffer()
        if client:
            client.close()
            client = None
        logger.info("期货订单簿同步已安全退出")


async def run_sync():
    while True:
        try:
            await _run_futures_orderbook_once()
        except ExhaustedRetries:
            logger.warning("期货订单簿 feed 断开，%ss 后尝试重连", RESTART_DELAY)
            await asyncio.sleep(RESTART_DELAY)
            continue
        break


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期货订单簿同步已停止")
    except Exception as e:
        logger.error(f"期货订单簿同步运行错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())
