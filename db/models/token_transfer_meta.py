from typing import Optional, List

from sqlalchemy import Column, BigInteger, String, DateTime, Text
from sqlalchemy import select, and_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.sql import func
from sqlalchemy.types import TypeDecorator
import json

from db.database import Base
from db.types import JSONType

class TokenTransferMeta(Base):
    """转账元数据表"""
    __tablename__ = 'token_transfer_meta'

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    token = Column(String(255), nullable=True, comment='代币地址')
    block = Column(BigInteger, nullable=True, comment='区块高度')
    block_time = Column(BigInteger, nullable=True, comment='区块高度')
    tid = Column(String(255), nullable=True, unique=True, comment='交易ID')
    uk_str = Column(String(255), nullable=True, unique=True, comment='唯一标识')
    meta = Column(JSONType, nullable=False, comment='元数据JSON')
    create_time = Column(DateTime, nullable=True, server_default=func.now(), comment='创建时间')
    update_time = Column(DateTime, nullable=True, onupdate=func.now(), comment='更新时间')

    def __repr__(self):
        return f"<TransferMeta(id={self.id}, token={self.token}, tid={self.tid})>"

    @classmethod
    def create(cls, db_session, token: str, uk_str: str, block: int, block_time: int, tid: str,
               meta: str) -> "TokenTransferMeta":
        transfer_meta = cls(
            token=token,
            block=block,
            block_time=block_time,
            tid=tid,
            uk_str=uk_str,
            meta=meta
        )

        try:
            db_session.add(transfer_meta)
            db_session.flush()
            return transfer_meta
        except IntegrityError:
            db_session.rollback()
            raise

    @classmethod
    def get_by_tid(cls, db_session, tid: str) -> Optional["TokenTransferMeta"]:
        """
        通过交易ID查询记录

        Args:
            db_session: 数据库会话
            tid: 交易ID

        Returns:
            Optional[TokenTransferMeta]: 查询到的记录,不存在则返回None
        """
        query = select(cls).where(cls.tid == tid)
        result = db_session.execute(query)
        return result.scalar_one_or_none()

    @classmethod
    def get_by_uk_str(cls, db_session, uk_str: str) -> Optional["TokenTransferMeta"]:
        """
        通过交易ID查询记录

        Args:
            db_session: 数据库会话
            uk_str: 交易ID

        Returns:
            Optional[TokenTransferMeta]: 查询到的记录,不存在则返回None
        """
        query = select(cls).where(cls.uk_str == uk_str)
        result = db_session.execute(query)
        return result.scalar_one_or_none()

    @classmethod
    def find_all_by_block_id(cls, db_session, token: str, start_block: int, end_block: int) -> List["TokenTransferMeta"]:
        """
        通过代币地址和区块范围查询记录

        Args:
            db_session: 数据库会话
            token: 代币地址
            start_block: 起始区块高度
            end_block: 结束区块高度

        Returns:
            Optional[TokenTransferMeta]: 查询到的记录,不存在则返回None
        """
        query = (select(cls).where(and_(cls.token == token, cls.block >= start_block, cls.block <= end_block))
                 .order_by(cls.block).order_by(cls.id))
        result = db_session.execute(query)
        return result.scalars().all()

    @classmethod
    def get_by_token_last(cls, db_session, token: str) -> Optional["TokenTransferMeta"]:
        """
        通过代币地址查询最新的记录

        Args:
            db_session: 数据库会话
            token: 代币地址

        Returns:
            Optional[TokenTransferMeta]: 查询到的记录,不存在则返回None
        """
        query = select(cls).where(cls.token == token).order_by(cls.block_time.desc()).limit(1)
        result = db_session.execute(query)
        return result.scalar_one_or_none()
