#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
数据模型定义

定义交易数据、订单簿数据等标准化数据模型，支持pandas转换。
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Dict, Any, List, Optional, Tuple

import pandas as pd

from utils.logger import setup_logger
from utils.time_utils import ensure_utc_datetime, ensure_frame_utc

logger = setup_logger(__name__)


@dataclass
class TradeData:
    """
    标准化交易数据模型
    支持现货、期货、期权交易数据
    """
    symbol: str  # 交易对/合约名称
    trade_id: int  # 交易ID
    price: Decimal  # 价格
    quantity: Decimal  # 数量
    time: datetime  # 交易时间
    side: str  # 买卖方向 (buy/sell)
    receipt_time: Optional[datetime] = None  # 接收时间

    # 期权特有字段
    contracts: Optional[Decimal] = None  # 合约数量
    iv: Optional[Decimal] = None  # 隐含波动率
    mark_price: Optional[Decimal] = None  # 标记价格
    index_price: Optional[Decimal] = None  # 指数价格
    option_type: Optional[str] = None  # CALL/PUT
    strike: Optional[Decimal] = None  # 行权价
    expire_date: Optional[datetime] = None  # 到期日
    underlying: Optional[str] = None  # 标的物

    @classmethod
    def from_spot_trades(cls, record: Dict[str, Any]) -> 'TradeData':
        """从现货交易记录创建TradeData"""
        return cls(
            symbol=record['symbol'],
            trade_id=record['trade_id'],
            price=Decimal(str(record['price'])),
            quantity=Decimal(str(record['qty'])),
            time=ensure_utc_datetime(record['time']) or record['time'],
            side='sell' if record['is_buyer_maker'] else 'buy',
            receipt_time=ensure_utc_datetime(record.get('receipt_time')) or record.get('receipt_time')
        )

    @classmethod
    def from_futures_trades(cls, record: Dict[str, Any]) -> 'TradeData':
        """从期货交易记录创建TradeData"""
        return cls(
            symbol=record['symbol'],
            trade_id=record['trade_id'],
            price=Decimal(str(record['price'])),
            quantity=Decimal(str(record['qty'])),
            time=ensure_utc_datetime(record['time']) or record['time'],
            side='sell' if record['is_buyer_maker'] else 'buy',
            receipt_time=ensure_utc_datetime(record.get('receipt_time')) or record.get('receipt_time')
        )

    @classmethod
    def from_option_trades(cls, record: Dict[str, Any]) -> 'TradeData':
        """从期权交易记录创建TradeData"""
        return cls(
            symbol=record['instrument_name'],
            trade_id=record['trade_id'],
            price=Decimal(str(record['price'])),
            quantity=Decimal(str(record['amount'])),
            time=ensure_utc_datetime(record['time']) or record['time'],
            side=record['direction'],  # deribit直接提供direction
            receipt_time=ensure_utc_datetime(record.get('receipt_time')) or record.get('receipt_time'),
            contracts=Decimal(str(record.get('contracts', 0))),
            iv=Decimal(str(record.get('iv', 0))) if record.get('iv') else None,
            mark_price=Decimal(str(record.get('mark_price', 0))) if record.get('mark_price') else None,
            index_price=Decimal(str(record.get('index_price', 0))) if record.get('index_price') else None,
            option_type=record.get('option_type'),
            strike=Decimal(str(record.get('strike'))) if record.get('strike') else None,
            expire_date=ensure_utc_datetime(record.get('expire_date')) or record.get('expire_date'),
            underlying=record.get('underlying'),
        )

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式，只包含非None字段"""
        result = {
            'symbol': self.symbol,
            'trade_id': self.trade_id,
            'price': float(self.price),
            'quantity': float(self.quantity),
            'time': self.time,
            'side': self.side,
            'receipt_time': self.receipt_time
        }
        
        # 只添加期权特有的非None字段
        if self.contracts is not None:
            result['contracts'] = float(self.contracts)
        if self.iv is not None:
            result['iv'] = float(self.iv)
        if self.mark_price is not None:
            result['mark_price'] = float(self.mark_price)
        if self.index_price is not None:
            result['index_price'] = float(self.index_price)
        if self.option_type:
            result['option_type'] = self.option_type
        if self.strike is not None:
            result['strike'] = float(self.strike)
        if self.expire_date is not None:
            result['expire_date'] = self.expire_date
        if self.underlying:
            result['underlying'] = self.underlying
            
        return result


@dataclass
class OrderBookData:
    """
    标准化订单簿数据模型
    """
    symbol: str  # 交易对
    time: datetime  # 时间戳（与TradeData保持一致）
    bids: List[Tuple[Decimal, Decimal]]  # 买单 [(price, quantity), ...]
    asks: List[Tuple[Decimal, Decimal]]  # 卖单 [(price, quantity), ...]
    receipt_time: Optional[datetime] = None  # 接收时间

    @classmethod
    def from_clickhouse_record(cls, record: Dict[str, Any]) -> 'OrderBookData':
        """从ClickHouse记录创建OrderBookData"""
        # ClickHouse存储格式: Array(Tuple(Decimal64(8), Decimal64(8)))
        bids = [(Decimal(str(bid[0])), Decimal(str(bid[1]))) for bid in record['bids']]
        asks = [(Decimal(str(ask[0])), Decimal(str(ask[1]))) for ask in record['asks']]

        return cls(
            symbol=record['symbol'],
            time=ensure_utc_datetime(record['time']) or record['time'],
            bids=bids,
            asks=asks,
            receipt_time=record.get('receipt_time')
        )

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        return {
            'symbol': self.symbol,
            'time': self.time,
            'receipt_time': self.receipt_time,
            'bids': [[float(price), float(qty)] for price, qty in self.bids],
            'asks': [[float(price), float(qty)] for price, qty in self.asks],
            'best_bid': float(self.bids[0][0]) if self.bids else None,
            'best_ask': float(self.asks[0][0]) if self.asks else None,
            'spread': float(self.asks[0][0] - self.bids[0][0]) if self.bids and self.asks else None
        }


@dataclass
class OpenInterestData:
    """标准化 open interest 数据模型。"""

    symbol: str
    time: datetime
    open_interest: float
    receipt_time: Optional[datetime] = None

    @classmethod
    def from_clickhouse_record(cls, record: Dict[str, Any]) -> "OpenInterestData":
        return cls(
            symbol=record.get('symbol', ''),
            time=ensure_utc_datetime(record['time']) or record['time'],
            open_interest=float(record.get('openinterest') or record.get('open_interest') or 0.0),
            receipt_time=ensure_utc_datetime(record.get('receipt_time')) or record.get('receipt_time'),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            'symbol': self.symbol,
            'time': self.time,
            'openinterest': self.open_interest,
            'receipt_time': self.receipt_time,
        }


@dataclass
class LongShortRatioData:
    """标准化多空比数据模型。"""

    symbol: str
    pair: Optional[str]
    ratio_type: str
    interval: Optional[str]
    time: datetime
    long_short_ratio: float
    receipt_time: Optional[datetime] = None

    @classmethod
    def from_clickhouse_record(cls, record: Dict[str, Any]) -> "LongShortRatioData":
        return cls(
            symbol=record.get('symbol', ''),
            pair=record.get('pair'),
            ratio_type=(record.get('ratio_type') or '').upper(),
            interval=record.get('interval'),
            time=ensure_utc_datetime(record['time']) or record['time'],
            long_short_ratio=float(record.get('long_short_ratio') or record.get('longShortRatio') or 0.0),
            receipt_time=ensure_utc_datetime(record.get('receipt_time')) or record.get('receipt_time'),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            'symbol': self.symbol,
            'pair': self.pair,
            'ratio_type': self.ratio_type,
            'interval': self.interval,
            'time': self.time,
            'long_short_ratio': self.long_short_ratio,
            'receipt_time': self.receipt_time,
        }


class DataConverter:
    """数据格式转换工具类"""

    @staticmethod
    def records_to_dataframe(records: List[Dict[str, Any]], data_type: str = 'trade') -> pd.DataFrame:
        """
        将记录列表转换为pandas DataFrame

        Args:
            records: 数据记录列表
            data_type: 数据类型 ('trade', 'orderbook', 'open_interest')

        Returns:
            pandas DataFrame
        """
        if not records:
            return pd.DataFrame()

        try:
            df = pd.DataFrame(records)

            # 统一的时间索引处理
            if 'time' in df.columns:
                df = df.set_index('time')
                df = ensure_frame_utc(df)

            # 根据数据类型处理数值列
            if data_type == 'trade':
                numeric_columns = ['price', 'quantity', 'trade_id']
            elif data_type == 'orderbook':
                numeric_columns = ['best_bid', 'best_ask', 'spread']
            elif data_type == 'open_interest':
                numeric_columns = ['openinterest']
            elif data_type == 'ratio':
                numeric_columns = ['long_short_ratio']
            else:
                numeric_columns = []

            # 确保数值列的类型
            for col in numeric_columns:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors='coerce')

            logger.debug(f"成功转换 {len(df)} 条 {data_type} 记录为DataFrame")
            return df

        except Exception as e:
            logger.error(f"DataFrame转换失败: {e}")
            return pd.DataFrame()

    @staticmethod
    def detect_table_type(table_name: str) -> str:
        """
        根据表名检测数据类型

        Args:
            table_name: 表名

        Returns:
            数据类型字符串
        """
        normalized = table_name.lower()
        if 'trades' in normalized:
            return 'trade'
        elif 'orderbook' in normalized:
            return 'orderbook'
        elif 'open_interest' in normalized:
            return 'open_interest'
        elif 'long_short_ratio' in normalized or normalized.endswith('_ratio'):
            return 'ratio'
        else:
            return 'unknown'

    @staticmethod
    def standardize_record(record: Dict[str, Any], table_name: str) -> Dict[str, Any]:
        """
        根据表名标准化记录格式

        Args:
            record: 原始记录
            table_name: 表名

        Returns:
            标准化后的记录
        """
        try:
            normalized = table_name.lower()
            if 'spot_trades' in normalized:
                trade_data = TradeData.from_spot_trades(record)
                return trade_data.to_dict()
            elif 'futures_trades' in normalized:
                trade_data = TradeData.from_futures_trades(record)
                return trade_data.to_dict()
            elif 'option_trades' in normalized:
                trade_data = TradeData.from_option_trades(record)
                return trade_data.to_dict()
            elif 'orderbook' in normalized:
                orderbook_data = OrderBookData.from_clickhouse_record(record)
                return orderbook_data.to_dict()
            elif 'open_interest' in normalized:
                oi_data = OpenInterestData.from_clickhouse_record(record)
                return oi_data.to_dict()
            elif 'long_short_ratio' in normalized or normalized.endswith('_ratio'):
                ratio_data = LongShortRatioData.from_clickhouse_record(record)
                return ratio_data.to_dict()
            else:
                # 未知类型，返回原记录
                return record

        except Exception as e:
            logger.error(f"记录标准化失败: {e}")
            return record
