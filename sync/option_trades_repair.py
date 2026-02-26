#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import List, Dict

import aiohttp

from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger
from config.config import PROXY_CONFIG

# ====================== 配置区 ======================
DATABASE = 'default'
TABLE = 'option_trades'

CURRENCIES = ['BTC']  # 支持的货币
CHECK_INTERVAL = 20  # 5分钟检查一次
LOOKBACK_HOURS = 24   # 检查过去24小时的数据
MAX_GAP_SIZE = 1000   # 单次补全的最大trade_seq跨度
# ===================================================

logger = setup_logger(__name__)

@dataclass
class TradeSeqGap:
    instrument_name: str
    start_trade_seq: int
    end_trade_seq: int

class OptionDataRepair:
    def __init__(self):
        self.client = None
        self.session = None
        # 记录每个instrument_name最新完整检查到的trade_seq
        self.last_checked_seq = {}

    async def __aenter__(self):
        # 初始化 ClickHouse 客户端
        self.client = get_clickhouse_client()
        self.client.connect()

        # 初始化 HTTP 会话
        connector = aiohttp.TCPConnector(ssl=False)
        self.session = aiohttp.ClientSession(connector=connector)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            self.client.close()
        if self.session:
            await self.session.close()

    def get_active_instruments_with_trades(self, hours_back: int = 24) -> Dict[str, List[tuple]]:
        """获取过去24小时内有交易的期权合约及其trade_seq数据"""
        end_time = datetime.now(timezone.utc) - timedelta(seconds=10)
        start_time = end_time - timedelta(hours=hours_back)

        query = f"""
        SELECT instrument_name, trade_seq, time
        FROM {DATABASE}.{TABLE}
        WHERE time >= '{start_time.strftime('%Y-%m-%d %H:%M:%S')}'
        AND time < '{end_time.strftime('%Y-%m-%d %H:%M:%S')}'
        ORDER BY instrument_name, trade_seq
        """

        result = self.client.execute_query(query)

        # 按instrument_name分组
        instruments_data = {}
        for row in result.result_rows:
            instrument_name, trade_seq, trade_time = row
            if instrument_name not in instruments_data:
                instruments_data[instrument_name] = []
            instruments_data[instrument_name].append((trade_seq, trade_time))

        logger.info(f"发现 {len(instruments_data)} 个活跃期权合约，共 {len(result.result_rows)} 条交易记录")
        return instruments_data

    def detect_trade_seq_gaps_from_data(self, instrument_name: str, trade_data: List[tuple]) -> List[TradeSeqGap]:
        """从内存中的数据检测trade_seq不连续的缺失"""
        if not trade_data:
            logger.warning(f"没有找到 {instrument_name} 的交易数据")
            return []

        gaps = []
        prev_trade_seq = None

        for trade_seq, trade_time in trade_data:
            if prev_trade_seq is not None:
                # 检查trade_seq是否连续
                expected_next = prev_trade_seq + 1
                if trade_seq > expected_next:
                    # 发现gap
                    gap = TradeSeqGap(
                        instrument_name=instrument_name,
                        start_trade_seq=expected_next,
                        end_trade_seq=trade_seq - 1
                    )
                    gaps.append(gap)
                    logger.warning(
                        f"发现trade_seq缺失: {instrument_name} "
                        f"从 {expected_next} 到 {trade_seq - 1} "
                        f"(缺失 {trade_seq - expected_next} 条)"
                    )

            prev_trade_seq = trade_seq

        # 更新最新检查到的trade_seq
        if prev_trade_seq is not None:
            self.last_checked_seq[instrument_name] = prev_trade_seq
            logger.info(f"更新 {instrument_name} 最新检查的trade_seq: {prev_trade_seq}")

        return gaps

    async def fetch_trades_by_seq_range(self, instrument_name: str, start_seq: int, end_seq: int) -> List[Dict]:
        """通过trade_seq范围获取历史期权交易数据"""
        logger.info(f"获取 {instrument_name} trade_seq {start_seq} 到 {end_seq} 的数据")

        all_trades = []
        current_seq = start_seq

        try:
            # 提取货币类型
            currency = instrument_name.split('-')[0]

            while current_seq <= end_seq:
                # 调用Deribit API获取历史交易
                url = "https://www.deribit.com/api/v2/public/get_last_trades_by_instrument"
                params = {
                    'instrument_name': instrument_name,
                    'count': min(1000, end_seq - current_seq + 1),
                    'start_seq': current_seq,
                    'sorting': 'asc'
                }

                async with self.session.get(url, params=params, proxy=PROXY_CONFIG['url'] if PROXY_CONFIG['enabled'] else None) as response:
                    if response.status == 429:  # 速率限制
                        logger.warning("API 速率限制，等待 60 秒")
                        await asyncio.sleep(60)
                        continue

                    if response.status != 200:
                        logger.error(f"API 请求失败: {response.status}")
                        # 尝试备用API
                        break

                    data = await response.json()

                    if 'result' not in data or 'trades' not in data['result']:
                        logger.error(f"API 响应格式错误: {data}")
                        break

                    trades = data['result']['trades']

                    if not trades:
                        break

                    # 转换数据格式
                    for trade in trades:
                        if trade['trade_seq'] > end_seq:
                            break

                        converted_trade = {
                            'instrument_name': trade['instrument_name'],
                            'trade_id': trade['trade_id'],
                            'trade_seq': trade['trade_seq'],
                            'price': float(trade['price']),
                            'amount': float(trade['amount']),
                            'contracts': float(trade['amount']),
                            'iv': float(trade.get('iv', 0)),
                            'mark_price': float(trade.get('mark_price', 0)),
                            'index_price': float(trade.get('index_price', 0)),
                            'direction': trade['direction'],
                            'tick_direction': int(trade.get('tick_direction', 0)),
                            'time': datetime.fromtimestamp(trade['timestamp'] / 1000, tz=timezone.utc),
                            'receipt_time': datetime.now(timezone.utc)
                        }
                        all_trades.append(converted_trade)

                    logger.info(f"获取到 {len(trades)} 条历史期权交易，当前总计: {len(all_trades)}")

                    # 如果返回的数据少于限制，说明已经到末尾
                    if len(trades) < 1000:
                        break

                    # 设置下次请求的起始序号
                    current_seq = trades[-1]['trade_seq'] + 1

                    # 如果已经获取到目标范围，退出
                    if trades[-1]['trade_seq'] >= end_seq:
                        break

                    # 避免请求过快
                    await asyncio.sleep(0.2)

            logger.info(f"完成获取 {instrument_name} 历史数据: {len(all_trades)} 条")
            return all_trades

        except Exception as e:
            logger.error(f"获取历史期权交易数据失败: {e}")
            return []

    async def insert_historical_trades(self, trades: List[Dict]) -> int:
        """插入历史期权交易数据到 ClickHouse"""
        if not trades:
            return 0

        # 转换为 ClickHouse 格式
        rows = []
        for trade in trades:
            rows.append([
                trade['instrument_name'],
                int(trade['trade_id']),
                int(trade['trade_seq']),
                float(trade['price']),
                float(trade['amount']),
                float(trade['contracts']),
                float(trade['iv']),
                float(trade['mark_price']),
                float(trade['index_price']),
                trade['direction'],
                int(trade['tick_direction']),
                trade['time'],
                trade['receipt_time']
            ])

        try:
            # 检查是否存在重复数据
            existing_seqs = set()
            if rows:
                trade_seqs = [row[2] for row in rows]  # trade_seq is at index 2
                check_query = f"""
                SELECT trade_seq FROM {DATABASE}.{TABLE}
                WHERE instrument_name = '{rows[0][0]}'
                AND trade_seq IN ({','.join(map(str, trade_seqs))})
                """
                result = self.client.execute_query(check_query)
                existing_seqs = {row[0] for row in result.result_rows}

            # 过滤掉已存在的数据
            new_rows = [row for row in rows if row[2] not in existing_seqs]

            if new_rows:
                self.client.insert_data(
                    table=TABLE,
                    data=new_rows,
                    column_names=[
                        'instrument_name', 'trade_id', 'trade_seq', 'price', 'amount', 'contracts',
                        'iv', 'mark_price', 'index_price', 'direction', 'tick_direction',
                        'time', 'receipt_time'
                    ]
                )
                logger.info(f"成功插入 {len(new_rows)} 条新的历史期权交易数据（跳过 {len(rows) - len(new_rows)} 条重复数据）")
                return len(new_rows)
            else:
                logger.info("所有数据都已存在，无需插入")
                return 0

        except Exception as e:
            logger.error(f"插入历史期权数据失败: {e}")
            return 0

    def split_large_gaps(self, gaps: List[TradeSeqGap]) -> List[TradeSeqGap]:
        """将大的gap拆分为多个小gap"""
        split_gaps = []

        for gap in gaps:
            gap_size = gap.end_trade_seq - gap.start_trade_seq + 1

            if gap_size <= MAX_GAP_SIZE:
                # gap不大，直接添加
                split_gaps.append(gap)
            else:
                # gap太大，拆分成多个小gap
                logger.info(f"拆分大gap: {gap.instrument_name} SEQ {gap.start_trade_seq}-{gap.end_trade_seq} (共 {gap_size} 条)")

                current_start = gap.start_trade_seq
                while current_start <= gap.end_trade_seq:
                    current_end = min(current_start + MAX_GAP_SIZE - 1, gap.end_trade_seq)

                    # 创建子gap
                    sub_gap = TradeSeqGap(
                        instrument_name=gap.instrument_name,
                        start_trade_seq=current_start,
                        end_trade_seq=current_end
                    )
                    split_gaps.append(sub_gap)

                    current_start = current_end + 1

        return split_gaps

    async def fill_trade_seq_gaps(self, gaps: List[TradeSeqGap]) -> int:
        """补全trade_seq缺失"""
        # 先拆分大gap
        split_gaps = self.split_large_gaps(gaps)

        if len(split_gaps) > len(gaps):
            logger.info(f"拆分完成: {len(gaps)} 个原始gap -> {len(split_gaps)} 个处理块")

        total_filled = 0

        for gap in split_gaps:
            logger.info(
                f"开始补全trade_seq缺失: {gap.instrument_name} "
                f"SEQ {gap.start_trade_seq}-{gap.end_trade_seq}"
            )

            # 通过trade_seq范围获取数据
            trades = await self.fetch_trades_by_seq_range(
                gap.instrument_name,
                gap.start_trade_seq,
                gap.end_trade_seq
            )

            # 插入数据
            if trades:
                filled_count = await self.insert_historical_trades(trades)
                total_filled += filled_count

                logger.info(f"完成补全: {gap.instrument_name} 补全了 {filled_count} 条数据")
            else:
                logger.warning(f"无法获取 {gap.instrument_name} 的缺失数据")

        return total_filled

    async def validate_and_fill(self):
        """执行一次完整的校验和补全"""
        logger.info("开始基于trade_seq连续性的期权数据校验...")

        # 一次性获取所有活跃的期权合约及其交易数据
        instruments_data = self.get_active_instruments_with_trades(LOOKBACK_HOURS)

        if not instruments_data:
            logger.info("没有找到活跃的期权合约")
            return

        total_gaps = 0
        total_filled = 0

        # 遍历每个合约，在内存中检测gap
        for instrument_name, trade_data in instruments_data.items():
            logger.info(f"检查 {instrument_name} 的trade_seq连续性 (共 {len(trade_data)} 条记录)")

            # 从内存数据中检测trade_seq缺失
            gaps = self.detect_trade_seq_gaps_from_data(instrument_name, trade_data)

            if gaps:
                logger.warning(f"发现 {len(gaps)} 个trade_seq缺失")
                total_gaps += len(gaps)

                # 补全缺失
                filled = await self.fill_trade_seq_gaps(gaps)
                total_filled += filled
            else:
                logger.info(f"{instrument_name} trade_seq序列连续")

        logger.info(f"期权数据校验完成: 发现 {total_gaps} 个缺失，补全 {total_filled} 条数据")

# ====================== 标准同步接口 ======================
async def run_sync():
    """标准的同步运行方法，供启动器调用"""
    logger.info("启动期权交易数据修复")

    try:
        logger.info(f"启动基于trade_seq的期权数据完整性校验服务，检查间隔: {CHECK_INTERVAL} 秒")

        while True:
            try:
                async with OptionDataRepair() as repair:
                    await repair.validate_and_fill()
            except Exception as e:
                logger.error(f"期权数据校验过程中出现错误: {e}")
                import traceback
                traceback.print_exc()

            logger.info(f"等待 {CHECK_INTERVAL} 秒后进行下次检查...")
            await asyncio.sleep(CHECK_INTERVAL)

    except KeyboardInterrupt:
        logger.info("期权交易数据修复已停止")
        raise
    except Exception as e:
        logger.error(f"期权交易数据修复运行错误: {e}")
        raise
    finally:
        logger.info("期权交易数据修复已安全退出")


async def run_periodic_validation():
    """定期运行期权数据校验 - 兼容旧接口"""
    await run_sync()


async def run_once():
    """运行一次期权数据校验"""
    logger.info("运行一次期权数据校验...")
    try:
        async with OptionDataRepair() as repair:
            await repair.validate_and_fill()
    except Exception as e:
        logger.error(f"期权数据校验过程中出现错误: {e}")
        import traceback
        traceback.print_exc()


# ====================== 主函数（独立运行时使用） ======================
async def main():
    """主入口函数，用于独立运行此同步脚本"""
    try:
        import sys
        if len(sys.argv) > 1 and sys.argv[1] == "--once":
            await run_once()
        else:
            await run_sync()
    except KeyboardInterrupt:
        logger.info("用户中断，期权交易数据修复已停止")
    except Exception as e:
        logger.error(f"期权交易数据修复运行错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())
