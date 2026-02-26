import json

from sqlalchemy.types import TypeDecorator, Text


class JSONType(TypeDecorator):
    impl = Text

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, str):
            # 验证是否为有效的JSON字符串
            try:
                json.loads(value)
                return value
            except json.JSONDecodeError:
                raise ValueError("Invalid JSON string")
        return json.dumps(value)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, dict):  # 如果已经是字典，直接返回
            return value
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return value  # 如果解析失败，返回原始值
