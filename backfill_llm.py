#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
LLM 决策历史数据回补脚本
用于补充 LLMDecisionWorker 的历史数据。
逻辑：
1. 获取数据库中最早的 end_time。
2. 从该时间点往前推 24 小时。
3. 每 5 分钟为一个周期，计算并存储决策数据。
"""

import sys
import os
import time
from datetime import datetime, timedelta, timezone

# 添加项目根目录到 path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from db.clickhouse_client import get_clickhouse_client
from indicators.engine.service import IndicatorService
from ai.llm_decision_worker import LLMDecisionWorker
from utils.logger import setup_logger

logger = setup_logger(__name__)

def backfill():
    logger.info("开始执行 LLM 决策回补任务...")
    
    # 1. 获取数据库连接
    try:
        client = get_clickhouse_client()
    except Exception as e:
        logger.error(f"无法连接到 ClickHouse: {e}")
        return

    # 2. 查询最早的 end_time
    table = "llm_trade_decisions"
    try:
        # 检查表是否存在
        res = client.execute_query(f"EXISTS TABLE {table}")
        if not res.result_rows or res.result_rows[0][0] == 0:
            logger.warning(f"表 {table} 不存在，无法基于历史数据回补。将使用当前时间作为起点。")
            earliest_time = datetime.now(timezone.utc)
        else:
            res = client.execute_query(f"SELECT min(end_time) FROM {table}")
            earliest_row = res.result_rows[0] if res.result_rows else None
            earliest_val = earliest_row[0] if earliest_row else None
            
            if earliest_val:
                # ClickHouse 可能返回 string 或 datetime
                if isinstance(earliest_val, str):
                    earliest_time = datetime.fromisoformat(earliest_val.replace(" ", "T"))
                else:
                    earliest_time = earliest_val
                
                # 确保带有时区
                if earliest_time.tzinfo is None:
                    earliest_time = earliest_time.replace(tzinfo=timezone.utc)
                else:
                    earliest_time = earliest_time.astimezone(timezone.utc)
            else:
                logger.warning("表中无数据，使用当前时间作为起点。")
                earliest_time = datetime.now(timezone.utc)
    except Exception as e:
        logger.error(f"查询最早时间失败: {e}")
        return

    logger.info(f"回补起点 (最早现有记录): {earliest_time}")

    # 3. 确定回补范围
    # 往前补 24 小时
    duration = timedelta(hours=24)
    start_limit = earliest_time - duration
    step = timedelta(minutes=5)
    
    # 对齐时间到 5 分钟 (向下取整)
    # worker._next_tick 逻辑是: (now.minute // interval) * interval
    # 这里我们手动对齐 cursor
    def align_time(dt):
        minute = (dt.minute // 5) * 5
        return dt.replace(minute=minute, second=0, microsecond=0)

    # 从起点往前推一个步长开始
    cursor = align_time(earliest_time)
    if cursor >= earliest_time:
        cursor -= step
        
    logger.info(f"回补时间范围: {cursor} -> {align_time(start_limit)} (倒序)")

    # 4. 初始化服务和 Worker
    service = IndicatorService()
    worker = LLMDecisionWorker(service)
    
    # 确保表结构存在 (虽然前面查询过，但 Worker 内部也需要确保)
    worker._ensure_table()

    count = 0
    while cursor >= start_limit:
        logger.info(f"[{count+1}] 处理时间点: {cursor}")
        
        try:
            # 调用 worker 的单次执行逻辑
            # _execute_cycle 会计算 start_time = cursor - 48h，构建 prompt 并调用 LLM
            worker._execute_cycle(cursor)
        except Exception as e:
            logger.error(f"处理 {cursor} 时发生错误: {e}")
        
        cursor -= step
        count += 1
        # 避免 API 速率限制，稍作休眠
        time.sleep(0.5)

    logger.info(f"回补完成，共处理 {count} 个时间点。")

if __name__ == "__main__":
    backfill()
