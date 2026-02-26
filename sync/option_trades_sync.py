#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Set

import aiohttp
from cryptofeed import FeedHandler
from cryptofeed.defines import TRADES
from cryptofeed.exceptions import ExhaustedRetries
from cryptofeed.exchanges import Deribit

from config.config import DERIBIT_CONFIG, PROXY_CONFIG
from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from sync.feed_retry import feed_restart_guard

logger = setup_logger(__name__)

# 全局配置
DATABASE = 'default'
TABLE = 'option_trades'
BATCH_SIZE = 10
RESTART_DELAY = 30
CURRENCIES = ['BTC']
SYMBOL_REFRESH_INTERVAL = 300
MAX_SYMBOL_SAMPLE = 20

# 全局缓冲区和客户端
buffer: List[Dict] = []
buffer_lock = asyncio.Lock()
clickhouse_client = get_clickhouse_client()


# ====================== ClickHouse相关函数 ======================
def create_table_if_not_exists():
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{TABLE} (
        instrument_name      String,
        trade_id             UInt64,
        trade_seq            UInt64,
        price                Decimal(18, 8),
        amount               Decimal(18, 8),
        contracts            Decimal(18, 8),
        iv                   Decimal(12, 4),
        mark_price           Decimal(18, 8),
        index_price          Decimal(18, 8),
        direction            LowCardinality(String),
        tick_direction       Int8,
        time                 DateTime64(3, 'UTC'),
        receipt_time         DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),

        -- 从合约名中提取基础信息
        underlying           String MATERIALIZED substring(instrument_name, 1, position(instrument_name, '-') - 1),
        option_type          LowCardinality(String) MATERIALIZED if(endsWith(instrument_name, '-C'), 'CALL', 'PUT'),

        -- 解析到期日期：例如 BTC-14NOV25-113000-C → 2025-11-14
        expire_date          Date MATERIALIZED toDate(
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
        strike               Decimal(18, 2) MATERIALIZED toDecimal64(
            replaceRegexpOne(instrument_name, '.*-(\\d+)-[CP]$', '\\\\1'),
            2
        ),

        ver UInt32 DEFAULT toUInt32(toUnixTimestamp64Milli(receipt_time)),
        INDEX idx_receipt_time (receipt_time) TYPE minmax GRANULARITY 64
    )
    ENGINE = ReplacingMergeTree(ver)
    PARTITION BY toYYYYMMDD(time)
    ORDER BY (instrument_name, trade_id)
    TTL time + INTERVAL 180 DAY
    SETTINGS index_granularity = 8192
    """
    clickhouse_client.execute_command(create_sql)
    logger.info(f"表 {DATABASE}.{TABLE} 已确认/创建")


async def flush_buffer():
    global buffer
    async with buffer_lock:
        if not buffer:
            return
        data = buffer.copy()
        buffer.clear()

    rows = []
    for item in data:
        rows.append([
            item['instrument_name'],
            int(item['trade_id']),
            int(item['trade_seq']),
            float(item['price']),
            float(item['amount']),
            float(item['contracts']),
            float(item.get('iv', 0)),
            float(item.get('mark_price', 0)),
            float(item.get('index_price', 0)),
            item['direction'],
            int(item.get('tick_direction', 0)),
            item['time'],
            item['receipt_time']
        ])

    try:
        clickhouse_client.insert_data(
            table=f"{DATABASE}.{TABLE}",
            data=rows,
            column_names=[
                'instrument_name', 'trade_id', 'trade_seq', 'price', 'amount', 'contracts',
                'iv', 'mark_price', 'index_price', 'direction', 'tick_direction',
                'time', 'receipt_time'
            ]
        )
        logger.info(f"成功插入 {len(rows):,} 条期权交易数据")
    except Exception as e:
        logger.error(f"插入失败: {e}")
        async with buffer_lock:
            buffer.extend(data)

async def auto_flush_task():
    while True:
        await asyncio.sleep(5)
        async with buffer_lock:
            should_flush = len(buffer) > 0
        if should_flush:
            await flush_buffer()


def _format_symbol_sample(symbols: Set[str], limit: int = MAX_SYMBOL_SAMPLE) -> str:
    if not symbols:
        return ''
    sample = sorted(symbols)
    if len(sample) > limit:
        return ", ".join(sample[:limit]) + f" ...(+{len(sample) - limit})"
    return ", ".join(sample)


async def monitor_option_symbols(
    current_symbols: Set[str],
    restart_event: asyncio.Event,
) -> None:
    while not restart_event.is_set():
        await asyncio.sleep(SYMBOL_REFRESH_INTERVAL)
        latest_symbols = await get_weekly_option_symbols(CURRENCIES, log_symbols=False)
        if not latest_symbols:
            logger.warning("Deribit 期权合约刷新为空，继续使用当前订阅")
            continue

        latest_set = set(latest_symbols)
        if latest_set == current_symbols:
            continue

        added = latest_set - current_symbols
        removed = current_symbols - latest_set
        logger.info("Deribit 期权合约变化，新增 %d, 移除 %d", len(added), len(removed))
        if added:
            logger.info("Deribit 新增期权样本: %s", _format_symbol_sample(added))
        if removed:
            logger.info("Deribit 移除期权样本: %s", _format_symbol_sample(removed))
        restart_event.set()
        return


async def trade_handler(trade, receipt_timestamp):
    """处理期权交易数据并存储到ClickHouse"""
    raw = trade.raw

    data = {
        'instrument_name': raw.get('instrument_name', ''),
        'trade_id': raw.get('trade_id', 0),
        'trade_seq': raw.get('trade_seq', 0),
        'price': raw.get('price', 0),
        'amount': raw.get('amount', 0),
        'contracts': raw.get('amount', 0),
        'iv': raw.get('iv', 0),
        'mark_price': raw.get('mark_price', 0),
        'index_price': raw.get('index_price', 0),
        'direction': raw.get('direction', ''),
        'tick_direction': raw.get('tick_direction', 0),
        'time': datetime.fromtimestamp(raw.get('timestamp', 0) / 1000, tz=timezone.utc),
        'receipt_time': datetime.fromtimestamp(receipt_timestamp, tz=timezone.utc)
    }

    logger.info(f"期权交易: {data['instrument_name']} {data['direction']} {data['price']} x {data['amount']} IV:{data['iv']}")

    async with buffer_lock:
        buffer.append(data)

async def _run_option_trades_once() -> None:
    logger.info("启动期权交易数据同步")

    create_table_if_not_exists()
    symbols = await get_weekly_option_symbols(CURRENCIES)
    if not symbols:
        logger.warning("未获取到期权合约，等待下次重试")
        await asyncio.sleep(RESTART_DELAY)
        raise ExhaustedRetries()

    current_symbols = set(symbols)
    symbols = sorted(current_symbols)
    logger.info(f"将监听 {len(symbols)} 个期权合约")
    flush_task = asyncio.create_task(auto_flush_task())
    config = {
        'deribit': {
            'key_id': DERIBIT_CONFIG['api_key'],
            'key_secret': DERIBIT_CONFIG['api_secret'],
        }
    }
    fh = FeedHandler()
    deribit = Deribit(
        symbols=symbols,
        channels=[TRADES],
        callbacks={TRADES: trade_handler},
        config=config,
        sandbox=False,
        http_proxy=PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None,
    )
    fh.add_feed(deribit)

    refresh_task = None
    try:
        async with feed_restart_guard(logger, "期权交易") as restart_event:
            refresh_task = asyncio.create_task(monitor_option_symbols(current_symbols, restart_event))
            logger.info("开始监听期权交易数据...")
            fh.run(start_loop=False)
            await restart_event.wait()
            raise ExhaustedRetries()
    finally:
        fh.stop()
        if refresh_task:
            refresh_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await refresh_task
        flush_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await flush_task
        await flush_buffer()
        clickhouse_client.close()


async def run_sync():
    while True:
        try:
            await _run_option_trades_once()
        except ExhaustedRetries:
            logger.warning("期权交易 feed 断开或订阅变更，%ss 后尝试重连", RESTART_DELAY)
            await asyncio.sleep(RESTART_DELAY)
            continue
        break


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期权交易同步已停止")
    except Exception as e:
        logger.error(f"期权交易同步运行错误: {e}")


async def get_weekly_option_symbols(currencies: List[str], log_symbols: bool = True) -> List[str]:
    """获取近1周到期的所有期权symbol，返回cryptofeed标准格式"""
    if log_symbols:
        logger.info("正在获取近1周到期的期权合约...")
    else:
        logger.debug("刷新近1周到期的期权合约列表")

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
            if log_symbols:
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
                                    if log_symbols:
                                        logger.info(
                                            f"  添加期权: {deribit_symbol} -> {std_symbol} "
                                            f"(到期: {expiry_date.strftime('%Y-%m-%d %H:%M')})"
                                        )
                                except Exception as e:
                                    logger.warning(f"  符号转换失败: {deribit_symbol} - {e}")

                    else:
                        logger.info(f"获取 {currency} 期权合约失败: HTTP {response.status}")

            except Exception as e:
                logger.info(f"获取 {currency} 期权合约时出错: {e}")

    if log_symbols:
        logger.info(f"\n总共找到 {len(option_symbols)} 个近期到期的期权合约")
    else:
        logger.debug("期权合约刷新完成，数量: %d", len(option_symbols))
    return option_symbols

if __name__ == "__main__":
    asyncio.run(main())
