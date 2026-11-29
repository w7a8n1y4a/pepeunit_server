from collections.abc import Iterator
from contextlib import contextmanager

from clickhouse_driver import Client

from app.frameworks.settings.values import ClickHouseConnectionParams
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class ClickHouseDatabase:
    def __init__(
        self,
        connection: ClickHouseConnectionParams,
        configuration: InstanceConfiguration,
    ) -> None:
        self.connection = connection
        self.configuration = configuration

    @contextmanager
    def client(self) -> Iterator[Client]:
        instance = self.configuration.get()
        client = Client(
            host=self.connection.host,
            port=self.connection.port,
            user=self.connection.user,
            password=self.connection.password,
            database=self.connection.database,
            connect_timeout=instance.pu_instance_http_connect_timeout,
        )
        try:
            yield client
        finally:
            client.disconnect()
