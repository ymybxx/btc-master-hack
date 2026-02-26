# config.py
import os
from pathlib import Path

from dotenv import load_dotenv

from utils.logger import setup_logger

logger = setup_logger(__name__)

# 获取项目根目录路径
ROOT_DIR = Path(__file__).parent.parent

env = os.getenv("ENV", "dev")
env_file = Path(__file__).parent / f".env.{env}"

# 修改判断逻辑，优先使用环境变量，环境变量不存在时才从文件加载
if env_file.exists():
    logger.info(f"从文件加载环境变量: {env_file}")
    load_dotenv(env_file)

# 打印加载后的环境变量
logger.info("加载的环境变量:")
logger.info(f"MYSQL_HOST: {os.getenv('MYSQL_HOST')}")
logger.info(f"MYSQL_PORT: {os.getenv('MYSQL_PORT')}")
logger.info(f"MYSQL_USER: {os.getenv('MYSQL_USER')}")
logger.info(f"MYSQL_PASSWORD: {os.getenv('MYSQL_PASSWORD')}")
logger.info(f"MYSQL_DATABASE: {os.getenv('MYSQL_DATABASE')}")

DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST"),
    "port": int(os.getenv("MYSQL_PORT", 3306)),
    "user": os.getenv("MYSQL_USER"),
    "password": os.getenv("MYSQL_PASSWORD"),
    "database": os.getenv("MYSQL_DATABASE"),
    "charset": "utf8mb4",
    "pool_size": 10,  # 连接池大小
    "pool_recycle": 3600,  # 连接回收时间（秒）
    "echo": False
}

REDIS_CONFIG = {
    "host": os.getenv("REDIS_HOST", "localhost"),
    "port": os.getenv("REDIS_PORT", 6379),
    "password": os.getenv("REDIS_PASSWORD", ""),
    "db": os.getenv("REDIS_DB", 0),
    "decode_responses": True,  # 自动将字节串解码为字符串
}

API_TOKEN = {
    'solscan': os.getenv('SOLSCAN_API_TOKEN'),
}
DMX_API_TOKEN = os.getenv('DMX_API_TOKEN')

_clickhouse_port = os.getenv("CLICKHOUSE_PORT")
CLICKHOUSE_CONFIG = {
    "host": os.getenv("CLICKHOUSE_HOST"),
    "username": os.getenv("CLICKHOUSE_USER"),
    "password": os.getenv("CLICKHOUSE_PASSWORD"),
    "database": os.getenv("CLICKHOUSE_DATABASE"),
    "proxy": os.getenv("CLICKHOUSE_PROXY"),
    # "secure": True,
}
if _clickhouse_port:
    CLICKHOUSE_CONFIG["port"] = int(_clickhouse_port)

DERIBIT_CONFIG = {
    "api_key": os.getenv("DERIBIT_API_KEY"),
    "api_secret": os.getenv("DERIBIT_API_SECRET"),
}

PROXY_CONFIG = {
    "enabled": os.getenv("PROXY_ENABLE", "false").lower() == "true",
    "host": os.getenv("PROXY_HOST"),
    "url": os.getenv("PROXY_URL"),
}

TRADE_CONFIG = {
    "trade_mode": int(os.getenv("TRADE_MODE", "1") or "1"),
    # Telegram
    "tg_bot_token": os.getenv("TELEGRAM_BOT_TOKEN"),
    "tg_chat_id": os.getenv("TELEGRAM_CHAT_ID"),
    "tg_thread_id": int(os.getenv("TELEGRAM_THREAD_ID", 0)) if os.getenv("TELEGRAM_THREAD_ID") else None,
    # Trading
    "is_simulation": os.getenv("TRADE_SIMULATION", "true").lower() == "true",
    "stop_loss_pct": float(os.getenv("STOP_LOSS_PCT", 0.01)),  # 1%
    # Binance Futures API
    "binance_enable": os.getenv("BINANCE_ENABLE", "false").lower() == "true",
    "binance_api_key": os.getenv("BINANCE_API_KEY"),
    "binance_api_secret": os.getenv("BINANCE_API_SECRET"),
    "binance_base_url": os.getenv("BINANCE_FUTURES_URL", "https://fapi.binance.com"),
    "binance_position_value": float(os.getenv("BINANCE_POSITION_VALUE", 1000)),
    "binance_lever": int(os.getenv("BINANCE_LEVER", 2)),

    # Lighter
    "lighter_enable": os.getenv("LIGHTER_ENABLE", "false").lower() == "true",
    "lighter_base_url": os.getenv("LIGHTER_BASE_URL", "https://mainnet.zklighter.elliot.ai"),
    "lighter_account_index": int(os.getenv("LIGHTER_ACCOUNT_INDEX")) if os.getenv("LIGHTER_ACCOUNT_INDEX") else None,
    "lighter_api_key_index": int(os.getenv("LIGHTER_API_KEY_INDEX", 2)),
    "lighter_pubkey": os.getenv("LIGHTER_PUBKEY"),
    "lighter_privily": os.getenv("LIGHTER_API_PRIVATE_KEY") or os.getenv("LIGHTER_PRIVILY"),
    "lighter_position_value": float(os.getenv("POSITION_VALUE_LIGHTER", 1000)),
    "lighter_lever": int(os.getenv("LEVER_LIGHTER", 10)),
    "lighter_max_slippage": float(os.getenv("LIGHTER_MAX_SLIPPAGE", 0.005)),
}
