from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base, scoped_session
from utils.logger import setup_logger

from config.config import DB_CONFIG

logger = setup_logger(__name__)

# 构建数据库URL
SQLALCHEMY_DATABASE_URL = (
    f"mysql+pymysql://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
    f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    f"?charset={DB_CONFIG['charset']}"
)

logger.info(f"初始化数据库连接: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}")

# 创建引擎（含连接池）
engine = create_engine(
    SQLALCHEMY_DATABASE_URL,
    pool_size=DB_CONFIG["pool_size"],
    pool_recycle=DB_CONFIG["pool_recycle"],
    echo=DB_CONFIG["echo"],
)

# 会话工厂
SessionLocal = scoped_session(sessionmaker(autocommit=False, autoflush=True, bind=engine))

# 声明基类（用于模型继承）
Base = declarative_base()

