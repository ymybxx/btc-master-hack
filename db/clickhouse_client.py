#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import os
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import AsyncGenerator, Dict, Any, Optional
from urllib.parse import urlparse

import clickhouse_connect

from config.config import CLICKHOUSE_CONFIG
from utils.logger import setup_logger

logger = setup_logger(__name__)


class ClickHouseClient:
    """ClickHouse 客户端封装类"""

    def __init__(self):
        self.client = None
        raw_config = deepcopy(CLICKHOUSE_CONFIG)
        self._explicit_proxy = raw_config.pop("proxy", None) or raw_config.pop("http_proxy", None)
        # 禁用自动 session，避免多任务并发插入触发 SESSION_IS_LOCKED
        raw_config.setdefault("autogenerate_session_id", False)
        settings = raw_config.setdefault("settings", {})
        settings.setdefault("session_check", 0)
        self.config = raw_config
        self._normalize_host_port(self.config)
        self._active_proxy_url = None
        self._configure_proxy_routing()

    @staticmethod
    def _normalize_host_port(config: Dict[str, Any]) -> None:
        """允许 host 写成 URL 或 host:port，自动拆解并推导端口。"""
        host = config.get("host")
        if not host:
            return

        has_scheme = "://" in host
        target = host if has_scheme else f"//{host}"
        parsed = urlparse(target)

        if parsed.hostname:
            config["host"] = parsed.hostname
        else:
            return

        if parsed.port:
            config["port"] = parsed.port
        elif parsed.scheme in ("http", "https"):
            default_port = 80 if parsed.scheme == "http" else 443
            config.setdefault("port", default_port)
            config.setdefault("interface", parsed.scheme)

    def _configure_proxy_routing(self) -> None:
        """根据配置决定 ClickHouse 连接是否走代理。"""
        proxy_url = self._explicit_proxy
        if proxy_url:
            self.config["http_proxy"] = proxy_url
            self._active_proxy_url = proxy_url
            logger.info(f"ClickHouse 代理已启用: {proxy_url}")
            return

        self._active_proxy_url = None
        host = self.config.get("host")
        port = self.config.get("port")
        if not host:
            return

        # 在禁用代理的场景中，很多主机环境仍遗留 http_proxy/https_proxy。
        # 将 ClickHouse 地址加入 NO_PROXY，确保连接不会错误走代理。
        no_proxy = os.environ.get("NO_PROXY", "")
        entries = [entry.strip() for entry in no_proxy.split(",") if entry.strip()]
        variants = {host}
        if port:
            variants.add(f"{host}:{port}")

        updated = False
        for variant in variants:
            if variant not in entries:
                entries.append(variant)
                updated = True

        if updated:
            new_value = ",".join(entries)
            os.environ["NO_PROXY"] = new_value
            os.environ["no_proxy"] = new_value
            logger.info(f"已将 ClickHouse 地址加入 NO_PROXY 以绕过系统代理: {variants}")

    def connect(self):
        """连接 ClickHouse"""
        if self.client is None:
            try:
                self.client = clickhouse_connect.get_client(**self.config)
                proxy_info = f" (通过代理: {self._active_proxy_url})" if self._active_proxy_url else ""
                logger.info(f"ClickHouse 连接成功: {self.config['host']}:{self.config['port']}{proxy_info}")
                return self.client
            except Exception as e:
                logger.error(f"ClickHouse 连接失败: {e}")
                raise
        return self.client

    def get_client(self):
        """获取客户端实例"""
        if self.client is None:
            self.connect()
        return self.client

    def close(self):
        """关闭连接"""
        if self.client:
            self.client.close()
            self.client = None
            logger.info("ClickHouse 连接已关闭")

    def execute_query(self, query: str, parameters=None):
        """执行查询"""
        client = self.get_client()
        try:
            if parameters:
                return client.query(query, parameters=parameters)
            else:
                return client.query(query)
        except Exception as e:
            logger.error(f"查询执行失败: {e}")
            raise

    def execute_command(self, command: str):
        """执行命令（如建表等 DDL 操作）"""
        client = self.get_client()
        try:
            return client.command(command)
        except Exception as e:
            logger.error(f"命令执行失败: {e}")
            raise

    def insert_data(self, table: str, data, column_names=None):
        """插入数据"""
        client = self.get_client()
        try:
            result = client.insert(
                table=table,
                data=data,
                column_names=column_names
            )
            logger.debug(f"数据插入成功，表: {table}, 行数: {len(data) if hasattr(data, '__len__') else 'unknown'}")
            return result
        except Exception as e:
            logger.error(f"数据插入失败: {e}")
            raise

    def get_initial_data(self, table_name: str, time_window_hours: int = 24, where_conditions: str = None) -> Dict[
        str, Any]:
        """
        获取初始历史数据（指定时间窗口内的数据）

        Args:
            table_name: 表名
            time_window_hours: 时间窗口（小时）
            where_conditions: 额外的WHERE条件

        Returns:
            查询结果
        """
        # 统一使用time字段作为主要时间字段
        time_field = 'time'

        where_clause = f"{time_field} >= now() - INTERVAL {time_window_hours} HOUR"
        if where_conditions:
            where_clause += f" AND ({where_conditions})"

        select_fields = self._select_fields(table_name)
        query = f"""
        SELECT {select_fields} FROM {table_name} 
        WHERE {where_clause}
        ORDER BY {time_field} ASC
        """

        logger.info(f"获取 {table_name} 最近 {time_window_hours} 小时的历史数据")
        logger.debug(f"历史数据查询SQL: {query}")

        try:
            result = self.execute_query(query)
            logger.info(f"成功获取 {table_name} 历史数据: {result.row_count} 条记录")
            return result
        except Exception as e:
            logger.error(f"获取历史数据失败: {e}")
            raise

    def iterate_initial_data(
        self,
        table_name: str,
        time_window_hours: int = 24,
        where_conditions: str = None,
        batch_size: int = 50000,
        receipt_upper_bound: Optional[datetime] = None,
    ):
        """分批获取初始历史数据，避免一次性加载导致内存占用过高。"""

        is_trades_table = 'trades' in table_name.lower()
        base_time_condition = f"time >= now() - INTERVAL {time_window_hours} HOUR"
        extra_condition = f" AND ({where_conditions})" if where_conditions else ""

        last_trade_time = None
        last_trade_id = None
        last_timestamp = None

        receipt_limit = ""
        if receipt_upper_bound is not None:
            boundary = receipt_upper_bound.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            receipt_limit = f" AND receipt_time < '{boundary}'"

        while True:
            if is_trades_table:
                if last_trade_time is None:
                    where_clause = f"{base_time_condition}{extra_condition}{receipt_limit}"
                else:
                    trade_boundary = (
                        f"(time > '{last_trade_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}' "
                        f"OR (time = '{last_trade_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}' "
                        f"AND trade_id > {last_trade_id or 0}))"
                    )
                    where_clause = f"{trade_boundary}{extra_condition}{receipt_limit}"

                order_by_clause = "ORDER BY time ASC, trade_id ASC"
            else:
                if last_timestamp is None:
                    where_clause = f"{base_time_condition}{extra_condition}"
                else:
                    boundary_condition = f"time > '{last_timestamp.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}'"
                    where_clause = f"{boundary_condition}{extra_condition}"

                order_by_clause = "ORDER BY time ASC"

            select_fields = self._select_fields(table_name)
            query = f"""
            SELECT {select_fields} FROM {table_name}
            WHERE {where_clause}
            {order_by_clause}
            LIMIT {batch_size}
            """

            result = self.execute_query(query)
            if result.row_count == 0:
                break

            yield result

            if is_trades_table:
                time_index = result.column_names.index('time')
                trade_id_index = result.column_names.index('trade_id')
                last_row = result.result_rows[-1]
                last_trade_time = last_row[time_index]
                last_trade_id = last_row[trade_id_index]
                if result.row_count < batch_size:
                    break
            else:
                time_index = result.column_names.index('time')
                last_row = result.result_rows[-1]
                last_timestamp = last_row[time_index]
                if result.row_count < batch_size:
                    break

    def iterate_time_range(
        self,
        table_name: str,
        start: datetime,
        end: datetime,
        where_conditions: str = None,
        batch_size: int = 50000,
    ):
        """按明确的起止时间范围分批获取数据。"""

        is_trades_table = 'trades' in table_name.lower()
        start = self._normalize_naive(start)
        end = self._normalize_naive(end)
        if start is None or end is None:
            raise ValueError("start/end must be valid datetimes")
        start_str = self._format_timestamp(start)
        end_str = self._format_timestamp(end)
        extra_condition = f" AND ({where_conditions})" if where_conditions else ""

        last_time = None
        last_trade_id = None

        while True:
            if is_trades_table:
                if last_time is None:
                    boundary = f"time >= '{start_str}' AND time < '{end_str}'"
                else:
                    last_time_str = self._format_timestamp(last_time)
                    boundary = (
                        f"((time > '{last_time_str}') OR "
                        f"(time = '{last_time_str}' AND trade_id > {last_trade_id or 0})) "
                        f"AND time < '{end_str}'"
                    )
                where_clause = f"{boundary}{extra_condition}"
                order_by_clause = "ORDER BY time ASC, trade_id ASC"
            else:
                if last_time is None:
                    boundary = f"time >= '{start_str}' AND time < '{end_str}'"
                else:
                    last_time_str = self._format_timestamp(last_time)
                    boundary = f"time > '{last_time_str}' AND time < '{end_str}'"
                where_clause = f"{boundary}{extra_condition}"
                order_by_clause = "ORDER BY time ASC"

            select_fields = self._select_fields(table_name)
            query = f"""
            SELECT {select_fields} FROM {table_name}
            WHERE {where_clause}
            {order_by_clause}
            LIMIT {batch_size}
            """

            result = self.execute_query(query)
            if result.row_count == 0:
                break

            logger.info(
                "iterate_time_range batch table=%s rows=%s last_time=%s",
                table_name,
                result.row_count,
                result.result_rows[-1][result.column_names.index('time')],
            )

            yield result

            last_row = result.result_rows[-1]
            time_index = result.column_names.index('time')
            last_time = self._normalize_naive(last_row[time_index])
            if is_trades_table:
                trade_id_index = result.column_names.index('trade_id')
                last_trade_id = last_row[trade_id_index]

            if last_time is None or last_time >= end or result.row_count < batch_size:
                break

    async def start_realtime_polling(
        self,
        table_name: str,
        last_receipt_time,
        cached_trade_ids,
        where_conditions: str = None,
        poll_interval: float = 1.0,
        batch_size: int = 1000,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """
        启动纯实时数据轮询（从指定时间点开始，不包含历史数据）

        Args:
            table_name: 表名
            last_receipt_time: 最后的receipt_time
            cached_trade_ids: 缓存的trade_id集合（用于 trades 去重）
            where_conditions: WHERE条件
            poll_interval: 轮询间隔
        """
        # 判断表类型
        normalized_name = table_name.lower()
        is_trades_table = 'trades' in normalized_name
        is_orderbook_table = 'orderbook' in normalized_name
        is_open_interest_table = 'open_interest' in normalized_name
        is_ratio_table = 'long_short_ratio' in normalized_name or normalized_name.endswith('_ratio')

        uses_receipt_time = any((is_trades_table, is_orderbook_table, is_open_interest_table, is_ratio_table))
        if not uses_receipt_time:
            logger.error(f"不支持的表类型: {table_name}")
            return

        if last_receipt_time is None:
            last_receipt_time = datetime.utcnow() - timedelta(minutes=1)
        last_receipt_time = self._normalize_naive(last_receipt_time)

        cached_trade_ids = set(cached_trade_ids or [])
        cached_receipt_keys: set = set()

        logger.info(f"开始实时数据轮询，起始时间: {last_receipt_time}")

        try:
            while True:
                new_records = []

                try:
                    select_fields = self._select_fields(table_name)
                    if is_trades_table:
                        # trades表的增量查询和去重逻辑
                        query = f"""
                        SELECT {select_fields} FROM {table_name}
                        WHERE receipt_time >= '{self._format_timestamp(last_receipt_time)}'
                        {f"AND ({where_conditions})" if where_conditions else ""}
                        ORDER BY receipt_time ASC, trade_id ASC
                        LIMIT {batch_size}
                        """

                        result = self.execute_query(query)

                        if result.row_count > 0:
                            new_last_receipt_time = last_receipt_time
                            new_cached_trade_ids = cached_trade_ids.copy()

                            for row in result.result_rows:
                                record = dict(zip(result.column_names, row))
                                receipt_time = self._normalize_naive(record.get('receipt_time'))
                                trade_id = record.get('trade_id')

                                if receipt_time and trade_id:
                                    # 去重逻辑：跳过相同receipt_time且trade_id已存在的记录
                                    if receipt_time == last_receipt_time and trade_id in cached_trade_ids:
                                        continue

                                    new_records.append(record)

                                    # 更新状态
                                    if receipt_time > new_last_receipt_time:
                                        new_last_receipt_time = receipt_time
                                        new_cached_trade_ids = {trade_id}
                                    elif receipt_time == new_last_receipt_time:
                                        new_cached_trade_ids.add(trade_id)

                            # 更新全局状态
                            last_receipt_time = new_last_receipt_time
                            cached_trade_ids = new_cached_trade_ids

                    elif is_orderbook_table or is_open_interest_table or is_ratio_table:
                        # orderbook、open interest 或 ratio 表的增量查询（基于 receipt_time ）
                        query = f"""
                        SELECT {select_fields} FROM {table_name}
                        WHERE receipt_time >= '{self._format_timestamp(last_receipt_time)}'
                        {f"AND ({where_conditions})" if where_conditions else ""}
                        ORDER BY receipt_time ASC, time ASC
                        LIMIT {batch_size}
                        """

                        result = self.execute_query(query)

                        if result.row_count > 0:
                            new_last_receipt_time = last_receipt_time
                            new_cached_keys = cached_receipt_keys.copy()

                            for row in result.result_rows:
                                record = dict(zip(result.column_names, row))
                                receipt_time = self._normalize_naive(record.get('receipt_time'))
                                if receipt_time is None:
                                    continue

                                row_key = self._build_receipt_dedup_key(
                                    record,
                                    is_ratio_table=is_ratio_table,
                                    is_open_interest_table=is_open_interest_table,
                                    is_orderbook_table=is_orderbook_table,
                                )
                                if (
                                    receipt_time == last_receipt_time
                                    and row_key is not None
                                    and row_key in cached_receipt_keys
                                ):
                                    continue

                                new_records.append(record)

                                if receipt_time > new_last_receipt_time:
                                    new_last_receipt_time = receipt_time
                                    new_cached_keys = {row_key} if row_key is not None else set()
                                elif receipt_time == new_last_receipt_time and row_key is not None:
                                    new_cached_keys.add(row_key)

                            last_receipt_time = new_last_receipt_time
                            cached_receipt_keys = new_cached_keys

                    # 返回新记录
                    if new_records:
                        logger.info(f"轮询到 {len(new_records)} 条新数据: {table_name}")
                        for record in new_records:
                            yield record

                except Exception as e:
                    logger.error(f"轮询查询失败: {e}")
                    # 继续轮询，不中断

                # 等待下次轮询
                await asyncio.sleep(poll_interval)

        except Exception as e:
            logger.error(f"实时数据轮询失败: {e}")
            raise

    @staticmethod
    def _build_receipt_dedup_key(
        record: Dict[str, Any],
        *,
        is_ratio_table: bool,
        is_open_interest_table: bool,
        is_orderbook_table: bool,
    ) -> Optional[tuple]:
        if is_ratio_table:
            symbol = record.get('symbol') or record.get('pair')
            return (symbol, record.get('ratio_type'), record.get('time'))
        if is_open_interest_table:
            return (record.get('symbol'), record.get('time'))
        if is_orderbook_table:
            symbol = record.get('symbol') or record.get('underlying')
            return (symbol, record.get('time'))
        return None

    def _select_fields(self, table_name: str) -> str:
        normalized = table_name.lower()
        if "option_trades" in normalized:
            return (
                "instrument_name, trade_id, trade_seq, price, amount, contracts, iv, mark_price, index_price, "
                "direction, tick_direction, time, receipt_time, underlying, option_type, expire_date, strike"
            )
        return "*"

    @staticmethod
    def _format_timestamp(value: datetime) -> str:
        if value.tzinfo:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

    @staticmethod
    def _normalize_naive(value: Optional[datetime]) -> Optional[datetime]:
        if value is None:
            return None
        if value.tzinfo:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
# 全局单例实例
_clickhouse_client = None


def get_clickhouse_client() -> ClickHouseClient:
    """获取全局 ClickHouse 客户端实例"""
    global _clickhouse_client
    if _clickhouse_client is None:
        _clickhouse_client = ClickHouseClient()
    return _clickhouse_client
