"""表级同步配置：批次与 retention 周期数。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

__all__ = [
    "TableSyncSettings",
    "TABLE_SYNC_CONFIG",
    "DEFAULT_TABLE_SYNC_SETTINGS",
    "get_table_settings",
]


@dataclass(frozen=True)
class TableSyncSettings:
    batch_size: int
    retention_periods: int


DEFAULT_TABLE_SYNC_SETTINGS = TableSyncSettings(
    batch_size=1000,
    retention_periods=1,
)

TABLE_SYNC_CONFIG: Dict[str, TableSyncSettings] = {
    "spot_trades": TableSyncSettings(batch_size=1000000, retention_periods=2),
    "futures_trades": TableSyncSettings(batch_size=1000000, retention_periods=2),
    "option_trades": TableSyncSettings(batch_size=1000000, retention_periods=2),
    "spot_orderbook": TableSyncSettings(batch_size=500, retention_periods=2),
    "futures_orderbook": TableSyncSettings(batch_size=500, retention_periods=2),
    "option_orderbook": TableSyncSettings(batch_size=500, retention_periods=2),
    "futures_open_interest": TableSyncSettings(batch_size=5000, retention_periods=2),
    "futures_long_short_ratio": TableSyncSettings(batch_size=5000, retention_periods=2),
}


def get_table_settings(table_name: str) -> TableSyncSettings:
    return TABLE_SYNC_CONFIG.get(table_name, DEFAULT_TABLE_SYNC_SETTINGS)
