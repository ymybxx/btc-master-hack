import redis

from config.config import REDIS_CONFIG


class RedisClient:
    def __init__(self):
        """
        初始化 Redis 连接池
        """
        self.pool = redis.ConnectionPool(
            host=REDIS_CONFIG["host"],
            port=REDIS_CONFIG["port"],
            password=REDIS_CONFIG.get("password", None),
            db=REDIS_CONFIG.get("db", 0),
            decode_responses=REDIS_CONFIG.get("decode_responses", True)
        )
        self.client = redis.Redis(connection_pool=self.pool)

    def get_client(self):
        """
        返回 Redis 客户端实例
        """
        return self.client


# 创建全局 Redis 客户端实例，其他模块可以直接导入 redis_client 变量使用
redis_client = RedisClient().get_client()
