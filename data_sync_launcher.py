#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
简化的同步启动器
直接使用 asyncio 并发运行多个同步任务，避免复杂的多进程序列化问题
"""

import asyncio
import os
import signal
import sys
from typing import Awaitable, Callable

from config.config import PROXY_CONFIG
from utils.logger import setup_logger

logger = setup_logger(__name__)

RESTART_DELAY_SECONDS = 5


async def supervise_task(
        name: str,
        task_factory: Callable[[], Awaitable],
        stop_event: asyncio.Event,
) -> None:
    """
    Run a sync task and restart it when it exits unexpectedly.
    """
    while not stop_event.is_set():
        try:
            logger.info(f"[{name}] 开始运行")
            await task_factory()
            if stop_event.is_set():
                break
            logger.warning(f"[{name}] run_sync 正常退出，准备重启")
        except asyncio.CancelledError:
            logger.info(f"[{name}] 收到取消信号，准备退出")
            raise
        except Exception as exc:
            if stop_event.is_set():
                break
            logger.exception(f"[{name}] run_sync 异常: {exc}，准备重启")

        if stop_event.is_set():
            break

        logger.info(f"[{name}] {RESTART_DELAY_SECONDS} 秒后自动重启")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=RESTART_DELAY_SECONDS)
        except asyncio.TimeoutError:
            continue

    logger.info(f"[{name}] 已结束")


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


async def run_all_sync_tasks(stop_event: asyncio.Event):
    """并发运行所有同步任务，且在失败后自动重启"""
    # 直接导入同步模块
    from sync import futures_orderbook_sync
    from sync import futures_trades_sync
    from sync import option_orderbook_sync
    from sync import option_trades_sync
    from sync import spot_orderbook_sync
    from sync import spot_trades_sync
    from sync import futures_open_interest_sync

    logger.info("开始启动所有同步任务...")

    task_factories = [
        ("spot_trades_sync", spot_trades_sync.run_sync),
        ("futures_trades_sync", futures_trades_sync.run_sync),
        ("option_trades_sync", option_trades_sync.run_sync),
        ("spot_orderbook_sync", spot_orderbook_sync.run_sync),
        ("futures_orderbook_sync", futures_orderbook_sync.run_sync),
        # ("option_orderbook_sync", option_orderbook_sync.run_sync),
        ("futures_open_interest_sync", futures_open_interest_sync.run_sync),
    ]

    supervisors = [
        asyncio.create_task(
            supervise_task(name, factory, stop_event),
            name=f"{name}_supervisor",
        )
        for name, factory in task_factories
    ]

    logger.info(f"已创建 {len(supervisors)} 个任务监管器")

    try:
        await stop_event.wait()
    finally:
        logger.info("收到停止信号，正在取消所有任务...")
        stop_event.set()
        for task in supervisors:
            task.cancel()
        await asyncio.gather(*supervisors, return_exceptions=True)


async def async_main():
    """异步主函数，负责信号处理和任务调度"""
    setup_proxy_env()
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def _request_shutdown(signame: signal.Signals):
        if stop_event.is_set():
            return
        logger.info(f"收到信号 {signame.name}，开始优雅关闭...")
        stop_event.set()

    for sign in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sign, lambda s=sign: _request_shutdown(s))
        except NotImplementedError:
            signal.signal(sign, lambda s, f, sig=sign: _request_shutdown(sig))

    await run_all_sync_tasks(stop_event)


def main():
    """主入口函数"""
    try:
        logger.info("同步启动器开始运行...")
        asyncio.run(async_main())
    except KeyboardInterrupt:
        logger.info("同步启动器已停止")
    except Exception as e:
        logger.error(f"启动器运行错误: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
