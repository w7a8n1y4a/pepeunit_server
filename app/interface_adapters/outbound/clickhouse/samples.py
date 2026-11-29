import builtins
import uuid as uuid_pkg
from datetime import UTC, datetime, timedelta

from clickhouse_driver import Client
from dateutil.relativedelta import relativedelta
from sqlmodel import Session

from app.entities.shared.error_codes import ErrorCode
from app.entities.telemetry.data_pipe_contract import ProcessingPolicyType
from app.entities.telemetry.enums import RelativeTimeUnit
from app.interface_adapters.outbound.clickhouse.records import ClickhouseOrm
from app.interface_adapters.outbound.postgres.rows.devices.unit_io import (
    UnitIORow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    get_offset_and_limit_clause,
)
from app.use_cases.shared.errors import DataPipeError
from app.use_cases.shared.queries.filters import DataPipeQuery
from app.use_cases.telemetry.samples.aggregation import Aggregation
from app.use_cases.telemetry.samples.last_value import LastValue
from app.use_cases.telemetry.samples.n_records import NRecords
from app.use_cases.telemetry.samples.time_window import TimeWindow


class DataPipeRepository:
    client: Client

    def __init__(
        self,
        client: Client,
        db: Session,
    ) -> None:
        self.client = client
        self.db = db
        self.orm = ClickhouseOrm(client)

    def bulk_create(
        self,
        policy: ProcessingPolicyType,
        data: list[TimeWindow | NRecords | Aggregation],
    ):
        if policy == ProcessingPolicyType.LAST_VALUE:
            msg = "Bulk create for LastValue not available"
            raise DataPipeError(
                msg, code=ErrorCode.DATAPIPE_BULK_CREATE_LAST_VALUE_UNAVAILABLE
            )

        table_names = {
            ProcessingPolicyType.AGGREGATION: "aggregation_entry",
            ProcessingPolicyType.N_RECORDS: "n_last_entry",
            ProcessingPolicyType.TIME_WINDOW: "window_entry",
        }

        self.orm.insert(table_names[policy], data)

    @staticmethod
    def get_type(policy: ProcessingPolicyType):
        match policy:
            case ProcessingPolicyType.LAST_VALUE:
                return LastValue
            case ProcessingPolicyType.N_RECORDS:
                return NRecords
            case ProcessingPolicyType.TIME_WINDOW:
                return TimeWindow
            case ProcessingPolicyType.AGGREGATION:
                return Aggregation

    def list_resource_windows(
        self, unit_io_uuid: uuid_pkg.UUID, now: datetime
    ) -> list[tuple[datetime, datetime, int, int, int]]:
        return self.client.execute(
            """
            WITH toDateTime(%(now)s, 'UTC') AS current_time
            SELECT start_window_datetime, end_window_datetime,
                sum(total_requests), sum(total_bytes),
                sum(total_datapipe_bytes_increment)
            FROM unit_io_resources_aggregation
            WHERE unit_io_uuid = %(uuid)s
                AND start_window_datetime <= current_time
                AND end_window_datetime + INTERVAL 90 DAY > current_time
            GROUP BY start_window_datetime, end_window_datetime
            ORDER BY start_window_datetime
            """,
            {"uuid": unit_io_uuid, "now": int(now.timestamp())},
        )

    def list_postgres(
        self, filters: DataPipeQuery
    ) -> tuple[int, list[LastValue]]:
        unit_io = (
            self.db.query(UnitIORow)
            .filter(UnitIORow.uuid == filters.uuid)
            .first()
        )

        if not unit_io or unit_io.state is None:
            return 0, []
        return 1, [
            LastValue(
                unit_io_uuid=unit_io.uuid,
                state=unit_io.state,
                last_update_datetime=unit_io.last_update_datetime,
            )
        ]

    def list(
        self, filters: DataPipeQuery
    ) -> tuple[int, list[NRecords | TimeWindow | Aggregation | LastValue]]:
        query = ""
        match filters.type:
            case ProcessingPolicyType.LAST_VALUE:
                return self.list_postgres(filters=filters)
            case ProcessingPolicyType.N_RECORDS:
                query = """
                    SELECT
                        *
                    FROM
                    (
                        SELECT
                            *,
                            row_number() OVER (PARTITION BY unit_io_uuid ORDER BY create_datetime ASC) AS id
                        FROM
                            n_last_entry
                        WHERE
                            unit_io_uuid = %(uuid)s
                    ) AS numbered_entries
                    WHERE
                        unit_io_uuid = %(uuid)s
                """

            case ProcessingPolicyType.TIME_WINDOW:
                query = f"select {self.orm.columns(TimeWindow)} from window_entry where unit_io_uuid = %(uuid)s"
            case ProcessingPolicyType.AGGREGATION:
                query = f"select {self.orm.columns(Aggregation)} from aggregation_entry where unit_io_uuid = %(uuid)s"

        parameters = {
            "uuid": filters.uuid,
            "search_string": f"%{filters.search_string}%",
        }
        if filters.type == ProcessingPolicyType.AGGREGATION:
            parameters["aggregation_types"] = tuple(
                filters.aggregation_type or ()
            )
            query = self.apply_aggregation_filters(query, filters)

        query = self.apply_common_filters(query, filters)
        count = len(self.client.execute(query, parameters))

        if filters.order_by_create_date:
            if filters.type == ProcessingPolicyType.N_RECORDS:
                query += f" order by id {filters.order_by_create_date.value}"
            else:
                query += f" order by create_datetime {filters.order_by_create_date.value}"

        query += get_offset_and_limit_clause(filters)

        unit_logs = self.orm.get_many(
            query,
            {
                **parameters,
                "limit": filters.limit,
                "offset": filters.offset,
            },
            self.get_type(filters.type),
        )

        return count, unit_logs

    def apply_common_filters(self, query: str, filters: DataPipeQuery) -> str:
        if (
            filters.search_string
            and filters.type != ProcessingPolicyType.AGGREGATION
        ):
            query += " AND state ILIKE %(search_string)s"

        if filters.start_create_datetime:
            query += (
                f" AND create_datetime >= '{filters.start_create_datetime}'"
            )

        if filters.end_create_datetime:
            query += f" AND create_datetime <= '{filters.end_create_datetime}'"

        if filters.relative_time:
            interval = self.parse_interval(filters.relative_time)
            if interval is not None:
                cutoff = (datetime.now(UTC) - interval).replace(tzinfo=None)
                query += f" AND create_datetime >= '{cutoff}'"

        return query

    def apply_aggregation_filters(
        self, query: str, filters: DataPipeQuery
    ) -> str:
        query += (
            " AND aggregation_type IN %(aggregation_types)s"
            if filters.aggregation_type
            else " AND 0"
        )

        if filters.time_window_size is not None:
            query += f" AND time_window_size = {filters.time_window_size}"

        if filters.start_agg_window_datetime:
            query += f" AND end_window_datetime >= '{filters.start_agg_window_datetime}'"

        if filters.end_agg_window_datetime:
            query += f" AND end_window_datetime <= '{filters.end_agg_window_datetime}'"

        return query

    def bulk_delete(self, uuids: builtins.list[uuid_pkg.UUID]) -> None:
        tables = ["n_last_entry", "window_entry", "aggregation_entry"]
        uuid_list = ", ".join([f"'{uuid}'" for uuid in uuids])
        for table_name in tables:
            query = f"ALTER TABLE {table_name} DELETE WHERE unit_io_uuid IN ({uuid_list})"
            self.client.execute(query)

    def delete_resource_windows(
        self, unit_io_uuids: builtins.list[uuid_pkg.UUID]
    ) -> None:
        self.client.execute(
            """
            ALTER TABLE unit_io_resources_aggregation
            DELETE WHERE unit_io_uuid IN %(uuids)s
            """,
            {"uuids": tuple(unit_io_uuids)},
        )

    @staticmethod
    def parse_interval(value: str) -> timedelta | relativedelta:
        try:
            count = int(value[:-1])
            unit = RelativeTimeUnit(value[-1:])
        except ValueError as error:
            msg = f"Unknown interval: {value}"
            raise DataPipeError(
                msg, code=ErrorCode.DATAPIPE_RELATIVE_TIME_INVALID
            ) from error

        match unit:
            case RelativeTimeUnit.SECONDS:
                return timedelta(seconds=count)
            case RelativeTimeUnit.MINUTES:
                return timedelta(minutes=count)
            case RelativeTimeUnit.HOURS:
                return timedelta(hours=count)
            case RelativeTimeUnit.DAYS:
                return timedelta(days=count)
            case RelativeTimeUnit.MONTHS:
                return relativedelta(months=count)
            case RelativeTimeUnit.YEARS:
                return relativedelta(years=count)
