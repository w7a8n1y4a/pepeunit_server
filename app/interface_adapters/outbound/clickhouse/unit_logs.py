import uuid as uuid_pkg
from datetime import datetime

from clickhouse_driver import Client

from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.clickhouse.records import ClickhouseOrm
from app.interface_adapters.outbound.postgres.shared.queries import (
    get_offset_and_limit_clause,
)
from app.use_cases.shared.queries.filters import UnitLogQuery
from app.use_cases.shared.utc import UtcInstant
from app.use_cases.shared.validation.values import is_valid_uuid
from app.use_cases.telemetry.logs.records import UnitErrorCount, UnitLog


class UnitLogRepository:
    client: Client

    def __init__(self, client: Client) -> None:
        self.client = client
        self.orm = ClickhouseOrm(client)

    def create(self, unit_log: UnitLog) -> int:
        return self.orm.insert("unit_logs", [unit_log])

    def bulk_create(self, unit_logs: list[UnitLog]) -> int:
        return self.orm.insert("unit_logs", unit_logs)

    def get(self, uuid: uuid_pkg.UUID) -> UnitLog | None:
        return self.orm.get(
            f"select {self.orm.columns(UnitLog)} from unit_logs where uuid = %(uuid)s",
            {"uuid": uuid},
            UnitLog,
        )

    def delete(self, uuid: uuid_pkg.UUID) -> None:
        query = "delete from unit_logs where unit_uuid = %(uuid)s"
        self.client.execute(query, {"uuid": uuid})

    def list(self, filters: UnitLogQuery) -> tuple[int, list[UnitLog]]:
        query = f"select {self.orm.columns(UnitLog)} from unit_logs where unit_uuid = %(uuid)s"
        count_query = (
            "select count() as count from unit_logs where unit_uuid = %(uuid)s"
        )

        levels = tuple(filters.level or ())
        level_filter = " AND level IN %(levels)s" if levels else " AND 0"
        parameters = {"uuid": filters.uuid, "levels": levels}
        query += level_filter
        count = self.client.execute(count_query + level_filter, parameters)

        if filters.order_by_create_date:
            query += f" order by create_datetime {filters.order_by_create_date.value}"

        query += get_offset_and_limit_clause(filters)

        unit_logs = self.orm.get_many(
            query,
            {
                **parameters,
                "limit": filters.limit,
                "offset": filters.offset,
            },
            UnitLog,
        )

        return count[0][0], unit_logs

    def count_errors_by_unit(
        self,
        unit_uuids: list[uuid_pkg.UUID],
        levels: list[str],
        since: datetime,
        until: datetime,
        limit: int = 10,
    ) -> list[UnitErrorCount]:
        if not unit_uuids:
            return []
        rows = self.client.execute(
            """
                SELECT unit_uuid, count() AS count
                FROM unit_logs
                WHERE unit_uuid IN %(unit_uuids)s
                  AND level IN %(levels)s
                  AND create_datetime >= %(since)s
                  AND create_datetime < %(until)s
                GROUP BY unit_uuid
                ORDER BY count DESC
                LIMIT %(limit)s
            """,
            {
                "unit_uuids": tuple(unit_uuids),
                "levels": tuple(levels),
                "since": UtcInstant.naive(since),
                "until": UtcInstant.naive(until),
                "limit": limit,
            },
        )
        return [
            UnitErrorCount(
                unit_uuid=is_valid_uuid(row[0], UuidEntity.UNIT),
                count=int(row[1]),
            )
            for row in rows
        ]
