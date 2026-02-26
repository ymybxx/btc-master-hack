"""共享的指标服务配置。"""

from .table_config import (
    DEFAULT_TABLE_SYNC_SETTINGS,
    TABLE_SYNC_CONFIG,
    TableSyncSettings,
    get_table_settings,
)

__all__ = [
    "TableSyncSettings",
    "TABLE_SYNC_CONFIG",
    "DEFAULT_TABLE_SYNC_SETTINGS",
    "get_table_settings",
]
