"""历史指标缓存持久化。"""

from __future__ import annotations

import json
from typing import Iterable, Optional

import pandas as pd
import numpy as np

from db.clickhouse_client import get_clickhouse_client
from indicators.domain import DataChannel, TimeFrame
from utils.logger import setup_logger
from utils.time_utils import ensure_frame_utc

logger = setup_logger(__name__)


class IndicatorHistoryCache:
    """负责将指标聚合结果持久化到 ClickHouse 并提供读取接口。"""

    def __init__(
        self,
        table: str = "indicator_history_cache",
    ) -> None:
        self.table = table
        self.client = get_clickhouse_client()
        self._table_ready = False

    def fetch_range(
        self,
        indicator: str,
        channel: DataChannel,
        symbol: str,
        timeframe: TimeFrame,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """读取指定区间的缓存结果。"""

        if end is None:
            return pd.DataFrame()

        self._ensure_table()
        start_literal = self._format_datetime_literal(start)
        end_literal = self._format_datetime_literal(end)
        query = (
            f"SELECT time, values_json FROM {self.table} "
            f"WHERE indicator = '{indicator}' "
            f"AND channel = '{channel.value}' "
            f"AND symbol = '{symbol}' "
            f"AND timeframe = '{timeframe.label}' "
            f"AND time >= {start_literal} "
            f"AND time < {end_literal} "
            f"ORDER BY time"
        )
        result = self.client.execute_query(query)
        rows = getattr(result, "result_rows", None) or []
        if not rows:
            return pd.DataFrame()
        timestamps: list[pd.Timestamp] = []
        payloads: list[dict] = []
        for record in rows:
            timestamp, json_payload = record
            ts = pd.Timestamp(timestamp, tz="UTC")
            try:
                payload = json.loads(json_payload) if json_payload else {}
            except json.JSONDecodeError:
                payload = {}
            timestamps.append(ts)
            payloads.append(payload)

        frame = pd.DataFrame(payloads, index=pd.DatetimeIndex(timestamps, name="time"))
        frame = ensure_frame_utc(frame)
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        return frame

    def store_frames(
        self,
        indicator: str,
        channel: DataChannel,
        symbol: str,
        timeframe: TimeFrame,
        frame: pd.DataFrame,
        replace_existing: bool = True,
    ) -> None:
        """写入缓存，可选在插入前清理已有记录。"""

        if frame.empty:
            return
        self._ensure_table()
        normalized = ensure_frame_utc(frame)
        rows: list[list[object]] = []
        deletion_timestamps: list[object] = []
        for timestamp, row in normalized.iterrows():
            payload = self._serialize_row(row)
            dt_value = self._to_python_datetime(timestamp)
            deletion_timestamps.append(dt_value)
            rows.append(
                [
                    indicator,
                    channel.value,
                    symbol,
                    timeframe.label,
                    dt_value,
                    json.dumps(payload, separators=(",", ":"), ensure_ascii=True),
                ]
            )
        if not rows:
            return
        if replace_existing:
            self._delete_existing(
                indicator=indicator,
                channel=channel,
                symbol=symbol,
                timeframe=timeframe,
                timestamps=deletion_timestamps,
            )
        self.client.insert_data(
            table=self.table,
            data=rows,
            column_names=[
                "indicator",
                "channel",
                "symbol",
                "timeframe",
                "time",
                "values_json",
            ],
        )
        logger.info(
            "缓存指标写入完成 indicator=%s channel=%s symbol=%s timeframe=%s rows=%s",
            indicator,
            channel.value,
            symbol,
            timeframe.label,
            len(rows),
        )

    def _ensure_table(self) -> None:
        if self._table_ready:
            return
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {self.table} (
            indicator String,
            channel String,
            symbol String,
            timeframe String,
            time DateTime64(3, 'UTC'),
            values_json String,
            updated_at DateTime DEFAULT now()
        )
        ENGINE = ReplacingMergeTree(updated_at)
        PARTITION BY (indicator, channel, timeframe, toYYYYMM(time))
        ORDER BY (indicator, channel, symbol, timeframe, time)
        SETTINGS index_granularity = 8192
        """
        self.client.execute_command(ddl)
        self._table_ready = True

    def _delete_existing(
        self,
        indicator: str,
        channel: DataChannel,
        symbol: str,
        timeframe: TimeFrame,
        timestamps: Iterable[object],
    ) -> None:
        timestamps = [ts for ts in timestamps if ts is not None]
        if not timestamps:
            return
        batch_size = 500
        for offset in range(0, len(timestamps), batch_size):
            chunk = tuple(timestamps[offset : offset + batch_size])
            formatted_ts = []
            for ts in chunk:
                if hasattr(ts, "tzinfo") and ts.tzinfo:
                    ts = ts.astimezone(pd.Timestamp.now(tz="UTC").tz)
                literal = pd.Timestamp(ts).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                formatted_ts.append(f"toDateTime64('{literal}', 3, 'UTC')")
            ts_values = ", ".join(formatted_ts)
            raw_sql = (
                f"ALTER TABLE {self.table} DELETE WHERE indicator = '{indicator}' "
                f"AND channel = '{channel.value}' "
                f"AND symbol = '{symbol}' "
                f"AND timeframe = '{timeframe.label}' "
                f"AND time IN ({ts_values})"
            )
            logger.info("Deleting cached indicator rows SQL=%s", raw_sql)
            self.client.execute_command(raw_sql)

    @staticmethod
    def _serialize_row(row: pd.Series) -> dict:
        payload = {}
        for column, value in row.items():
            if pd.isna(value):
                continue
            if isinstance(value, (float, int, bool, np.number)):
                payload[column] = float(value) if isinstance(value, np.generic) else value
                continue
            payload[column] = value
        return payload

    @staticmethod
    def _to_python_datetime(value: pd.Timestamp) -> Optional[object]:
        if value is None:
            return None
        ts = value
        if ts.tzinfo is None:
            ts = ts.tz_localize("UTC")
        else:
            ts = ts.tz_convert("UTC")
        return ts.to_pydatetime()

    @staticmethod
    def _format_datetime_literal(value: pd.Timestamp) -> str:
        if value is None:
            return "toDateTime64('1970-01-01 00:00:00.000', 3, 'UTC')"
        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            ts = timestamp.tz_localize("UTC")
        else:
            ts = timestamp.tz_convert("UTC")
        literal = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        return f"toDateTime64('{literal}', 3, 'UTC')"
