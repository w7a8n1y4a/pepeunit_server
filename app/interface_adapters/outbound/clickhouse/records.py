from dataclasses import asdict, fields
from enum import Enum

from clickhouse_driver import Client
from pydantic import TypeAdapter


class ClickhouseOrm:
    def __init__(self, client: Client) -> None:
        self.client = client

    @staticmethod
    def columns(record_type: type) -> str:
        return ", ".join(field.name for field in fields(record_type))

    def insert[T](self, table_name: str, data: list[T]) -> int:
        if not data:
            return 0
        columns = self.columns(type(data[0]))
        return self.client.execute(
            f"INSERT INTO {table_name} ({columns}) VALUES",
            [
                {
                    key: value.value if isinstance(value, Enum) else value
                    for key, value in asdict(record).items()
                }
                for record in data
            ],
        )

    def get[T](
        self, query: str, params: dict[str, object], result_type: type[T]
    ) -> T | None:
        records = self.get_many(query, params, result_type)
        return records[0] if records else None

    def get_many[T](
        self, query: str, params: dict[str, object], result_type: type[T]
    ) -> list[T]:
        rows, types = self.client.execute(
            query, params, with_column_types=True
        )
        columns = [name for name, _ in types]
        adapter = TypeAdapter(result_type)
        return [
            adapter.validate_python(dict(zip(columns, row, strict=True)))
            for row in rows
        ]
