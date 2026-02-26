#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from typing import Optional

from db.clickhouse_client import get_clickhouse_client
from utils.logger import setup_logger

logger = setup_logger(__name__)


class PriceFeed:
    """从 ClickHouse 获取最新价格的类"""

    def __init__(self):
        self.clickhouse_client = get_clickhouse_client()

    def get_price(self, symbol: str) -> Optional[float]:
        """
        根据 symbol 获取最新价格
        逻辑：查询 ClickHouse 中 trade_id 最大的那一个交易记录，返回价格

        Args:
            symbol: 交易对符号，如 'BTC-USDT'

        Returns:
            Optional[float]: 最新价格，如果没有数据则返回 None
        """
        try:
            query = """
            SELECT price 
            FROM spot_trades 
            WHERE symbol = %(symbol)s 
            ORDER BY trade_id DESC 
            LIMIT 1
            """

            result = self.clickhouse_client.execute_query(
                query,
                parameters={'symbol': symbol}
            )

            if result.result_rows:
                price = float(result.result_rows[0][0])
                logger.debug(f"获取到 {symbol} 最新价格: ${price:,.2f}")
                return price
            else:
                logger.warning(f"未找到 {symbol} 的交易记录")
                return None

        except Exception as e:
            logger.error(f"获取 {symbol} 价格失败: {e}")
            return None


# 全局实例（可选）
_price_feed_instance = None


def get_price_feed() -> PriceFeed:
    """获取全局价格订阅实例"""
    global _price_feed_instance
    if _price_feed_instance is None:
        _price_feed_instance = PriceFeed()
    return _price_feed_instance


# 便捷函数
def get_btc_price() -> Optional[float]:
    """获取 BTC-USDT 价格的便捷函数"""
    return get_price_feed().get_price('BTC-USDT')


# 示例用法
if __name__ == "__main__":
    price_feed = PriceFeed()

    # 获取 BTC 价格
    btc_price = price_feed.get_price('BTC-USDT')
    if btc_price:
        print(f"BTC-USDT 当前价格: ${btc_price:,.2f}")
    else:
        print("未能获取 BTC-USDT 价格")
