import os
import sys
from pathlib import Path

# 添加项目根目录到Python路径
project_root = Path(__file__).parent.parent
sys.path.append(str(project_root))

from db.database import SessionLocal
from db.models.token_transfer_meta import TokenTransferMeta


def test_token_transfer_queries():
    with SessionLocal() as session:
        transfer = TokenTransferMeta.get_by_tid(session, "0x123456")
        if transfer:
            print(f"查询结果: {transfer}")
        else:
            print("未找到记录")


if __name__ == "__main__":
    test_token_transfer_queries()