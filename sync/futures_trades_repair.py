#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import List, Dict

import aiohttp

from utils.logger import setup_logger
from db.clickhouse_client import get_clickhouse_client
from config.config import PROXY_CONFIG

# ====================== 配置区 ======================
DATABASE = 'default'
TABLE = 'futures_trades'
SYNC_STATUS_TABLE = 'data_sync_status'

SYMBOLS = ['BTC-USDT-PERP']
CHECK_INTERVAL = 20  # 5分钟检查一次
LOOKBACK_HOURS = 24   # 检查过去24小时的数据
MAX_GAP_SIZE = 10000  # 单次补全的最大trade_id跨度
# ===================================================

logger = setup_logger(__name__)

@dataclass
class TradeIdGap:
    symbol: str
    start_trade_id: int
    end_trade_id: int

class DataValidator:
    def __init__(self):
        self.client = None
        self.session = None
        # 记录每个symbol最新完整检查到的trade_id
        self.last_checked_id = {}

    async def __aenter__(self):
        # 初始化 ClickHouse 客户端
        self.client = get_clickhouse_client()
        self.client.connect()

        # 初始化 HTTP 会话
        self.session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            self.client.close()
        if self.session:
            await self.session.close()

    def detect_trade_id_gaps(self, symbol: str, hours_back: int = 24) -> List[TradeIdGap]:
        """检测trade_id不连续的缺失"""
        # 留出10秒缓冲时间，避免检查正在同步的最新数据
        end_time = datetime.now(timezone.utc) - timedelta(seconds=10)

        # 获取上次检查的起始ID，如果没有则使用时间范围
        if symbol in self.last_checked_id:
            # 从上次检查的ID开始
            start_trade_id = self.last_checked_id[symbol] + 1
            logger.info(f"从上次检查的trade_id {self.last_checked_id[symbol]} 开始检查 {symbol}")

            query = f"""
            SELECT trade_id, time
            FROM {DATABASE}.{TABLE}
            WHERE symbol = '{symbol}'
            AND trade_id >= {start_trade_id}
            AND time < '{end_time.strftime('%Y-%m-%d %H:%M:%S')}'
            ORDER BY trade_id
            """
        else:
            # 首次运行，使用时间范围
            start_time = end_time - timedelta(hours=hours_back)
            logger.info(f"首次检查 {symbol}，使用时间范围: {start_time} - {end_time}")

            query = f"""
            SELECT trade_id, time
            FROM {DATABASE}.{TABLE}
            WHERE symbol = '{symbol}'
            AND time >= '{start_time.strftime('%Y-%m-%d %H:%M:%S')}'
            AND time < '{end_time.strftime('%Y-%m-%d %H:%M:%S')}'
            ORDER BY trade_id
            """

        result = self.client.execute_query(query)

        if not result.result_rows:
            logger.warning(f"没有找到 {symbol} 在过去 {hours_back} 小时的数据")
            return []

        gaps = []
        prev_trade_id = None
        prev_time = None

        for row in result.result_rows:
            trade_id, trade_time = row

            if prev_trade_id is not None:
                # 检查trade_id是否连续
                expected_next = prev_trade_id + 1
                if trade_id > expected_next:
                    # 发现gap
                    gap = TradeIdGap(
                        symbol=symbol,
                        start_trade_id=expected_next,
                        end_trade_id=trade_id - 1
                    )
                    gaps.append(gap)
                    logger.warning(
                        f"发现trade_id缺失: {symbol} "
                        f"从 {expected_next} 到 {trade_id - 1} "
                        f"(缺失 {trade_id - expected_next} 条)"
                    )

            prev_trade_id = trade_id
            prev_time = trade_time

        # 更新最新检查到的trade_id
        if prev_trade_id is not None:
            self.last_checked_id[symbol] = prev_trade_id
            logger.info(f"更新 {symbol} 最新检查的trade_id: {prev_trade_id}")

        return gaps

    async def fetch_trades_by_id_range(self, symbol: str, start_id: int, end_id: int) -> List[Dict]:
        """通过trade_id范围获取历史交易数据"""
        logger.info(f"获取 {symbol} trade_id {start_id} 到 {end_id} 的数据")

        # 转换symbol格式: BTC-USDT-PERP -> BTCUSDT (期货合约格式)
        if symbol.endswith('-PERP'):
            symbol_api = symbol.replace('-PERP', '').replace('-', '')
        else:
            symbol_api = symbol.replace('-', '')

        all_trades = []
        current_id = start_id

        try:
            while current_id <= end_id:
                # 直接调用Binance historicalTrades REST API
                url = "https://fapi.binance.com/fapi/v1/aggTrades"
                params = {
                    'symbol': symbol_api,
                    'limit': min(1000, end_id - current_id + 1),
                }

                if current_id > 0:
                    params['fromId'] = current_id

                async with self.session.get(url, params=params, proxy=PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None) as response:
                    if response.status == 429:  # 速率限制
                        logger.warning("API 速率限制，等待 60 秒")
                        await asyncio.sleep(60)
                        continue

                    if response.status != 200:
                        logger.error(f"API 请求失败: {response.status}, {await response.text()}")
                        break

                    trades = await response.json()

                    if not trades:
                        break

                    # 转换aggTrades数据格式
                    for trade in trades:
                        if trade['a'] > end_id:  # aggTrade使用'a'字段作为ID
                            break

                        converted_trade = {
                            'symbol': symbol,  # 保持内部格式 BTC-USDT
                            'trade_id': trade['a'],  # aggTrade ID
                            'price': float(trade['p']),  # aggTrade使用'p'
                            'qty': float(trade['q']),    # aggTrade使用'q'
                            'time': datetime.fromtimestamp(trade['T'] / 1000, tz=timezone.utc),  # aggTrade使用'T'
                            'is_buyer_maker': trade['m'],  # aggTrade使用'm'，买方是否是maker
                            'receipt_time': datetime.now(timezone.utc)  # 补全数据的接收时间
                        }
                        all_trades.append(converted_trade)

                    logger.info(f"获取到 {len(trades)} 条历史交易，当前总计: {len(all_trades)}")

                    # 如果返回的数据少于限制，说明已经到末尾
                    if len(trades) < 1000:
                        break

                    # 设置下次请求的起始ID (aggTrades使用'a'字段)
                    current_id = trades[-1]['a'] + 1

                    # 如果已经获取到目标范围，退出
                    if trades[-1]['a'] >= end_id:
                        break

                    # 避免请求过快
                    # await asyncio.sleep(0.1)

            logger.info(f"完成获取 {symbol} 历史数据: {len(all_trades)} 条")
            return all_trades

        except Exception as e:
            logger.error(f"获取历史交易数据失败: {e}")
            return []


    async def insert_historical_trades(self, trades: List[Dict]) -> int:
        """插入历史交易数据到 ClickHouse"""
        if not trades:
            return 0

        # 转换为 ClickHouse 格式
        rows = []
        for trade in trades:
            rows.append([
                trade['symbol'],
                trade['trade_id'],
                trade['price'],
                trade['qty'],
                trade['time'],
                trade['is_buyer_maker'],
                trade['receipt_time']
            ])

        try:
            # 检查是否存在重复数据
            existing_ids = set()
            if rows:
                trade_ids = [row[1] for row in rows]
                check_query = f"""
                SELECT trade_id FROM {DATABASE}.{TABLE}
                WHERE symbol = '{rows[0][0]}'
                AND trade_id IN ({','.join(map(str, trade_ids))})
                """
                result = self.client.execute_query(check_query)
                existing_ids = {row[0] for row in result.result_rows}

            # 过滤掉已存在的数据
            new_rows = [row for row in rows if row[1] not in existing_ids]

            if new_rows:
                self.client.insert_data(
                    table=TABLE,
                    data=new_rows,
                    column_names=['symbol', 'trade_id', 'price', 'qty', 'time', 'is_buyer_maker', 'receipt_time']
                )
                logger.info(f"成功插入 {len(new_rows)} 条新的历史交易数据（跳过 {len(rows) - len(new_rows)} 条重复数据）")
                return len(new_rows)
            else:
                logger.info("所有数据都已存在，无需插入")
                return 0

        except Exception as e:
            logger.error(f"插入历史数据失败: {e}")
            return 0

    def split_large_gaps(self, gaps: List[TradeIdGap]) -> List[TradeIdGap]:
        """将大的gap拆分为多个小gap"""
        split_gaps = []

        for gap in gaps:
            gap_size = gap.end_trade_id - gap.start_trade_id + 1

            if gap_size <= MAX_GAP_SIZE:
                # gap不大，直接添加
                split_gaps.append(gap)
            else:
                # gap太大，拆分成多个小gap
                logger.info(f"拆分大gap: {gap.symbol} ID {gap.start_trade_id}-{gap.end_trade_id} (共 {gap_size} 条)")

                current_start = gap.start_trade_id
                while current_start <= gap.end_trade_id:
                    current_end = min(current_start + MAX_GAP_SIZE - 1, gap.end_trade_id)

                    # 创建子gap
                    sub_gap = TradeIdGap(
                        symbol=gap.symbol,
                        start_trade_id=current_start,
                        end_trade_id=current_end
                    )
                    split_gaps.append(sub_gap)

                    current_start = current_end + 1

        return split_gaps

    async def fill_trade_id_gaps(self, gaps: List[TradeIdGap]) -> int:
        """补全trade_id缺失"""
        # 先拆分大gap
        split_gaps = self.split_large_gaps(gaps)

        if len(split_gaps) > len(gaps):
            logger.info(f"拆分完成: {len(gaps)} 个原始gap -> {len(split_gaps)} 个处理块")

        total_filled = 0

        for gap in split_gaps:
            logger.info(
                f"开始补全trade_id缺失: {gap.symbol} "
                f"ID {gap.start_trade_id}-{gap.end_trade_id}"
            )

            # 通过trade_id范围获取数据
            trades = await self.fetch_trades_by_id_range(
                gap.symbol,
                gap.start_trade_id,
                gap.end_trade_id
            )

            # 插入数据
            if trades:
                filled_count = await self.insert_historical_trades(trades)
                total_filled += filled_count

                logger.info(f"完成补全: {gap.symbol} 补全了 {filled_count} 条数据")
            else:
                logger.warning(f"无法获取 {gap.symbol} 的缺失数据")

        return total_filled

    async def validate_and_fill(self):
        """执行一次完整的校验和补全"""
        logger.info("开始基于trade_id连续性的数据校验...")

        total_gaps = 0
        total_filled = 0

        for symbol in SYMBOLS:
            logger.info(f"检查 {symbol} 的trade_id连续性")

            # 检测trade_id缺失
            gaps = self.detect_trade_id_gaps(symbol, LOOKBACK_HOURS)

            if gaps:
                logger.warning(f"发现 {len(gaps)} 个trade_id缺失")
                total_gaps += len(gaps)

                # 补全缺失
                filled = await self.fill_trade_id_gaps(gaps)
                total_filled += filled
            else:
                logger.info(f"{symbol} trade_id序列连续")

        logger.info(f"校验完成: 发现 {total_gaps} 个缺失，补全 {total_filled} 条数据")

# ====================== 标准同步接口 ======================
async def run_sync():
    """标准的同步运行方法，供启动器调用"""
    logger.info("启动期货交易数据修复")

    try:
        logger.info(f"启动基于trade_id的数据完整性校验服务，检查间隔: {CHECK_INTERVAL} 秒")

        while True:
            try:
                async with DataValidator() as validator:
                    await validator.validate_and_fill()
            except Exception as e:
                logger.error(f"数据校验过程中出现错误: {e}")

            logger.info(f"等待 {CHECK_INTERVAL} 秒后进行下次检查...")
            await asyncio.sleep(CHECK_INTERVAL)

    except KeyboardInterrupt:
        logger.info("期货交易数据修复已停止")
        raise
    except Exception as e:
        logger.error(f"期货交易数据修复运行错误: {e}")
        raise
    finally:
        logger.info("期货交易数据修复已安全退出")


async def run_periodic_validation():
    """定期运行数据校验 - 兼容旧接口"""
    await run_sync()


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期货交易数据修复已停止")
    except Exception as e:
        logger.error(f"期货交易数据修复运行错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())


