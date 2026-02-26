#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import contextlib
from datetime import datetime, timezone, timedelta
from typing import List, Dict

import aiohttp
from cryptofeed import FeedHandler
from cryptofeed.defines import L2_BOOK
from cryptofeed.exceptions import ExhaustedRetries
from cryptofeed.exchanges import Deribit

from config.config import DERIBIT_CONFIG, PROXY_CONFIG
from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from sync.feed_retry import feed_restart_guard

# ====================== 配置区 ======================
CURRENCIES = ['BTC']  # 支持的货币
DATABASE = 'default'
TABLE = 'option_orderbook'
BATCH_SIZE = 50
DEPTH_LIMIT = 100  # 获取深度100档（期权流动性相对较低）
# ===================================================
RESTART_DELAY = 30

logger = setup_logger(__name__)

# 全局缓冲区 + 客户端 + 锁
buffer: List[Dict] = []
buffer_lock = asyncio.Lock()
clickhouse_client = get_clickhouse_client()

# ====================== 获取活跃期权合约 ======================
async def get_weekly_option_symbols(currencies=['BTC']):
    """获取近1周到期的所有期权symbol，返回cryptofeed标准格式"""
    logger.info("正在获取近1周到期的期权合约...")

    # 初始化Deribit实例用于符号转换
    proxy = PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None
    try:
        await asyncio.to_thread(Deribit.symbol_mapping, refresh=True)
    except Exception as e:
        logger.warning("Deribit symbol 映射刷新失败，继续使用缓存: %s", e)
    deribit = Deribit(http_proxy=proxy)

    option_symbols = []
    current_time = datetime.now()
    one_week_later = current_time + timedelta(days=10)

    async with aiohttp.ClientSession() as session:
        for currency in currencies:
            logger.info(f"获取 {currency} 期权合约...")

            url = "https://www.deribit.com/api/v2/public/get_instruments"
            params = {
                'currency': currency,
                'kind': 'option'
            }

            try:
                async with session.get(url, params=params, proxy=proxy) as response:
                    if response.status == 200:
                        data = await response.json()
                        instruments = data.get('result', [])

                        for instrument in instruments:
                            if not instrument.get('is_active', False):
                                continue

                            expiry_timestamp = instrument['expiration_timestamp']
                            expiry_date = datetime.fromtimestamp(expiry_timestamp / 1000)

                            if current_time <= expiry_date <= one_week_later:
                                deribit_symbol = instrument['instrument_name']
                                try:
                                    std_symbol = deribit.exchange_symbol_to_std_symbol(deribit_symbol)
                                    option_symbols.append(std_symbol)
                                    logger.info(f"  添加期权: {deribit_symbol} -> {std_symbol} (到期: {expiry_date.strftime('%Y-%m-%d %H:%M')})")
                                except Exception as e:
                                    logger.warning(f"  符号转换失败: {deribit_symbol} - {e}")

                    else:
                        logger.info(f"获取 {currency} 期权合约失败: HTTP {response.status}")

            except Exception as e:
                logger.info(f"获取 {currency} 期权合约时出错: {e}")

    logger.info(f"\n总共找到 {len(option_symbols)} 个近期到期的期权合约")
    return option_symbols


# ====================== ClickHouse 建表 ======================
def create_table_if_not_exists():
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        time DateTime64(3, 'UTC'),
        receipt_time DateTime64(3, 'UTC'),
        instrument_name String,
        bids Array(Tuple(Decimal64(8), Decimal64(8))),
        asks Array(Tuple(Decimal64(8), Decimal64(8))),
        
        -- 从合约名中提取基础信息
        underlying String MATERIALIZED substring(instrument_name, 1, position(instrument_name, '-') - 1),
        option_type LowCardinality(String) MATERIALIZED if(endsWith(instrument_name, '-C'), 'CALL', 'PUT'),
        
        -- 解析到期日期：例如 BTC-14NOV25-113000-C → 2025-11-14
        expire_date Date MATERIALIZED toDate(
            concat(
                '20',
                replaceRegexpOne(instrument_name, '.*-(\\d{{1,2}})([A-Za-z]{{3}})(\\d{{2}})-.*', '\\\\3'),
                '-',
                transform(
                    upper(replaceRegexpOne(instrument_name, '.*-(\\d{{1,2}})([A-Za-z]{{3}})(\\d{{2}})-.*', '\\\\2')),
                    ['JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'],
                    ['01','02','03','04','05','06','07','08','09','10','11','12']
                ),
                '-',
                lpad(replaceRegexpOne(instrument_name, '.*-(\\d{{1,2}})([A-Za-z]{{3}})(\\d{{2}})-.*', '\\\\1'), 2, '0')
            )
        ),
        
        -- 行权价（从合约名中提取）
        strike Decimal(18, 2) MATERIALIZED toDecimal64(
            replaceRegexpOne(instrument_name, '.*-(\\d+)-[CP]$', '\\\\1'),
            2
        ),
        INDEX idx_receipt_time (receipt_time) TYPE minmax GRANULARITY 64
    ) ENGINE = MergeTree
    PARTITION BY toYYYYMMDD(time)
    ORDER BY (instrument_name, time)
    TTL time + INTERVAL 7 DAY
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

    # 按秒级时间戳和合约名去重，只保留每秒每个合约的最新数据
    second_symbol_map = {}  # key: (秒级时间戳, instrument_name), value: 最新数据

    for item in data:
        second_timestamp = int(item['time'].timestamp())
        key = (second_timestamp, item['instrument_name'])
        second_symbol_map[key] = item  # 后面的会覆盖前面的，保留最新的

    # 获取去重后的数据
    deduplicated_data = list(second_symbol_map.values())

    # 转换数据格式为列表格式
    rows = []
    for item in deduplicated_data:
        rows.append([
            item['time'],
            item['receipt_time'],
            item['instrument_name'],
            item['bids'],
            item['asks']
        ])

    try:
        clickhouse_client.insert_data(
            table=TABLE,
            data=rows,
            column_names=['time', 'receipt_time', 'instrument_name', 'bids', 'asks']
        )
        logger.info(f"成功插入 {len(rows):,} 条期权订单簿快照 (原始{len(data)}条，去重后{len(rows)}条)")
    except Exception as e:
        logger.error(f"插入失败，错误类型: {type(e).__name__}, 错误信息: {e}")
        logger.error(f"数据样本: {data[0] if data else 'None'}")
        async with buffer_lock:
            buffer.extend(data)


# ====================== 定时 flush 任务 ======================
async def auto_flush_task():
    while True:
        await asyncio.sleep(2)  # 期权订单簿更新频率较低，2秒刷新一次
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

    # 从 raw 数据中获取 Deribit 原始的 instrument_name 格式
    instrument_name = book.symbol  # 默认使用 symbol
    if hasattr(book, 'raw') and book.raw:
        try:
            # 从 book.raw 中提取 Deribit 原始的 instrument_name
            raw_data = book.raw.get('params', {}).get('data', {})
            if 'instrument_name' in raw_data:
                instrument_name = raw_data['instrument_name']
        except Exception as e:
            logger.warning(f"无法从raw数据提取instrument_name: {e}")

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
        'receipt_time': datetime.fromtimestamp(receipt_timestamp, tz=timezone.utc),
        'instrument_name': instrument_name,
        'bids': bids,
        'asks': asks
    }

    buffer.append(data)

    logger.debug(f"收到期权订单簿: {data['instrument_name']}, 买单:{len(bids)}, 卖单:{len(asks)}, 缓冲区:{len(buffer)}")


# ====================== 标准同步接口 ======================
async def _run_option_orderbook_once() -> None:
    logger.info("启动期权订单簿数据同步")

    clickhouse_client.connect()
    create_table_if_not_exists()
    symbols = await get_weekly_option_symbols(CURRENCIES)
    if not symbols:
        logger.warning("没有找到活跃的期权合约")
        await asyncio.sleep(RESTART_DELAY)
        raise ExhaustedRetries()

    logger.info(f"将监听 {len(symbols)} 个期权合约")
    flush_task = asyncio.create_task(auto_flush_task())
    config = {
        'deribit': {
            'key_id': DERIBIT_CONFIG['api_key'],
            'key_secret': DERIBIT_CONFIG['api_secret'],
        }
    }
    proxy_url = PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None
    fh = FeedHandler()
    deribit = Deribit(
        symbols=symbols,
        channels=[L2_BOOK],
        callbacks={L2_BOOK: orderbook_callback},
        config=config,
        sandbox=False,
        http_proxy=proxy_url,
    )
    fh.add_feed(deribit)

    try:
        async with feed_restart_guard(logger, "期权订单簿") as restart_event:
            logger.info("开始监听期权订单簿数据...")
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
        logger.info("期权订单簿同步已安全退出")


async def run_sync():
    while True:
        try:
            await _run_option_orderbook_once()
        except ExhaustedRetries:
            logger.warning("期权订单簿 feed 断开，%ss 后尝试重连", RESTART_DELAY)
            await asyncio.sleep(RESTART_DELAY)
            continue
        break


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期权订单簿同步已停止")
    except Exception as e:
        logger.error(f"期权订单簿同步运行错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())
