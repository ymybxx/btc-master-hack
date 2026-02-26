#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
多策略数据同步系统主入口

统一管理所有数据同步进程，提供优雅的进程管理和监控
"""

import asyncio
import os
from datetime import datetime, timedelta, timezone

from ai.llm_decision_worker import LLMDecisionWorkerGroup, build_llm_workers
from ai.trading_executor import TradingExecutor, TradingConfig
from config.config import PROXY_CONFIG
from indicators import IndicatorService, RealTimeDataStream
from indicators.api import IndicatorAPIServer
from utils.logger import setup_logger

logger = setup_logger(__name__)


def setup_proxy_env():
    """根据PROXY_CONFIG配置设置代理环境变量"""
    if not PROXY_CONFIG.get('enabled'):
        logger.info("代理未启用，跳过环境变量设置")
        return

    proxy_host = PROXY_CONFIG.get('host')
    proxy_url = PROXY_CONFIG.get('url')

    if not proxy_host or not proxy_url:
        logger.warning("代理配置不完整，跳过环境变量设置")
        return

    # 设置代理环境变量
    http_proxy = f"http://{proxy_host}"
    https_proxy = f"http://{proxy_host}"
    all_proxy = f"socks5://{proxy_host}"

    # 如果已配置了完整URL，优先使用URL
    if proxy_url:
        http_proxy = proxy_url
        https_proxy = proxy_url
        # 对于all_proxy，如果URL是http开头，转换为socks5
        if proxy_url.startswith('http://'):
            all_proxy = proxy_url.replace('http://', 'socks5://')
        else:
            all_proxy = proxy_url

    os.environ['http_proxy'] = http_proxy
    os.environ['https_proxy'] = https_proxy
    os.environ['all_proxy'] = all_proxy

    logger.info(f"已设置代理环境变量:")
    logger.info(f"  http_proxy={http_proxy}")
    logger.info(f"  https_proxy={https_proxy}")
    logger.info(f"  all_proxy={all_proxy}")

async def main():
    setup_proxy_env()
    start = datetime.now(timezone.utc) - timedelta(hours=24)
    configs = [
        {"table_name": "spot_trades", "symbol": "BTC-USDT", "start": start},
        {"table_name": "futures_trades", "symbol": "BTC-USDT-PERP", "start": start},
        {"table_name": "option_trades", "symbol": "BTC", "start": start},
        {"table_name": "spot_orderbook", "symbol": "BTC-USDT", "start": start},
        {"table_name": "futures_orderbook", "symbol": "BTC-USDT-PERP", "start": start},
        {"table_name": "futures_open_interest", "symbol": "BTC-USDT-PERP", "start": start},
        {"table_name": "futures_long_short_ratio", "symbol": "BTC-USDT-PERP", "start": start},
    ]

    stream = RealTimeDataStream()

    service = IndicatorService(stream=stream)

    # 持续回放 ClickHouse 历史并监听实时增量
    asyncio.create_task(service.run_stream(configs))

    server = IndicatorAPIServer(service)
    await server.start(host="0.0.0.0", port=8082)
    llm_workers = build_llm_workers(service)
    llm_worker_group = LLMDecisionWorkerGroup(llm_workers)
    llm_worker_group.start()

    # 启动交易执行模块 (配置从 TRADE_CONFIG 读取)
    trading_config = TradingConfig(
        model="DeepSeek-V3.2",
        strategy_type="evidence_v1",
        symbol="BTC-USDT-PERP",
        binance_symbol="BTCUSDT",
    )
    trading_executor = TradingExecutor(service, trading_config)
    trading_executor.start()

    try:
        while True:
            await asyncio.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        trading_executor.stop()
        llm_worker_group.stop()
        await server.stop()


if __name__ == "__main__":
    asyncio.run(main())
