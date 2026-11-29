import csv
import io
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

from tests.api_e2e.client import Api


class DataPipe:
    def __init__(self, api: Api, uuid: str, token: str) -> None:
        self.api = api
        self.uuid = uuid
        self.token = token

    @classmethod
    def config(cls, name: str) -> bytes:
        return (Api.DATA / "datapipe" / f"data_pipe_{name}.yaml").read_bytes()

    def activate(self, config: str) -> None:
        self.api.call(
            "PATCH",
            f"/unit_ios/{self.uuid}",
            self.token,
            json={"is_data_pipe_active": True},
        )
        self.api.call(
            "POST",
            "/unit_ios/set_data_pipe_config",
            self.token,
            params={"uuid": self.uuid},
            files={"data": ("config.yml", self.config(config))},
            status=HTTPStatus.NO_CONTENT,
        )

    def read(self, policy: str, token: str | None = None, **filters) -> dict:
        return self.api.call(
            "GET",
            "/unit_ios/get_data_pipe_data/",
            token or self.token,
            params={"uuid": self.uuid, "type": policy, **filters},
        ).json()

    def upload(
        self,
        record: bytes,
        *,
        status: int = HTTPStatus.NO_CONTENT,
        code: int | None = None,
    ) -> None:
        self.api.call(
            "POST",
            "/unit_ios/set_data_pipe_data_csv",
            self.token,
            params={"uuid": self.uuid},
            files={"data": ("records.csv", record)},
            status=status,
            code=code,
        )

    @staticmethod
    def csv_data(policy: str, *, values: tuple = ()) -> bytes:
        now = datetime.now(UTC).replace(second=0, microsecond=0)
        names = ["state", "create_datetime"]
        if policy == "Aggregation":
            names.extend(["start_window_datetime", "end_window_datetime"])
        if not values:
            values = (
                ('"green"', '"blue"') if policy == "TimeWindow" else (4, 6)
            )
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(names)
        for index, value in enumerate(values):
            timestamp = now - timedelta(minutes=len(values) - index)
            fields = [value, timestamp.replace(tzinfo=None)]
            if policy == "Aggregation":
                fields += [
                    (timestamp - timedelta(minutes=1)).replace(tzinfo=None),
                    timestamp.replace(tzinfo=None),
                ]
            writer.writerow(fields)
        return buffer.getvalue().encode()
