#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
实时指标计算系统

提供基于ClickHouse数据的实时指标计算功能。
"""

__version__ = "1.0.0"

from .calculators import (
    IndicatorCalculator,
    OptionPremiumImbalanceIndicator,
    OrderBookLayerOBIIndicator,
    OrderBookSpreadDeviationIndicator,
    OpenInterestIndicator,
    TopTraderPositionRatioIndicator,
    TopTraderAccountRatioIndicator,
    GlobalAccountRatioIndicator,
    TradePriceIndicator,
)
from .data import DataPacket, OrderBookData, RealTimeDataStream, TradeData
from .domain import DataChannel, MarketType, PayloadType, TimeFrame, resolve_channel
from .engine import IndicatorEngine, IndicatorRegistry, IndicatorService

__all__ = [
    "IndicatorCalculator",
    "IndicatorEngine",
    "IndicatorRegistry",
    "IndicatorService",
    "OrderBookData",
    "OrderBookLayerOBIIndicator",
    "OrderBookSpreadDeviationIndicator",
    "OpenInterestIndicator",
    "TopTraderPositionRatioIndicator",
    "TopTraderAccountRatioIndicator",
    "GlobalAccountRatioIndicator",
    "OptionPremiumImbalanceIndicator",
    "RealTimeDataStream",
    "TradeData",
    "TradePriceIndicator",
    "DataPacket",
    "DataChannel",
    "MarketType",
    "PayloadType",
    "TimeFrame",
    "resolve_channel",
]
