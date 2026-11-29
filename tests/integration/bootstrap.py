from base64 import b64encode
from os import environ
from urllib.parse import urlsplit

from alembic.config import Config
from clickhouse_migrations.clickhouse_cluster import ClickhouseCluster
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
from sqlalchemy.engine import make_url

from alembic import command
from app.entities.instances.settings import InstanceSettings
from app.frameworks.composition.application import ApplicationComposition
from app.frameworks.settings.environment import postgres, runtime, settings
from app.interface_adapters.outbound.postgres.identity.users import (
    UserRepository,
)
from app.interface_adapters.outbound.postgres.instances.settings import (
    InstanceSettingsRepository,
)
from app.use_cases.identity.accounts.registration import RegisterUser


class IsolatedInstance:
    DATABASE = "pepeunit_test"

    @classmethod
    def migrate_postgres(cls) -> None:
        url = make_url(environ.get("PU_SQLALCHEMY_DATABASE_URL", ""))
        if (url.host, url.database) != ("postgres", cls.DATABASE):
            msg = "Use the isolated services from make test-integration"
            raise RuntimeError(msg)

        command.upgrade(Config("alembic.ini"), "head")
        with postgres.session() as session:
            repository = InstanceSettingsRepository(session)
            instance = repository.get(InstanceSettings.ROW_UUID)
            assert instance is not None
            instance.pu_ff_grafana_integration_enable = False
            repository.update(instance.uuid, instance)
        runtime.invalidate()

    @classmethod
    def migrate_clickhouse(cls) -> None:
        url = urlsplit(environ["PU_CLICKHOUSE_DATABASE_URL"])
        if (url.hostname, url.path.lstrip("/")) != (
            "clickhouse",
            cls.DATABASE,
        ):
            msg = "Use the isolated ClickHouse from make test-integration"
            raise RuntimeError(msg)

        connection = settings.pu_clickhouse_connection
        assert connection is not None
        ClickhouseCluster(
            connection.host, connection.user, connection.password
        ).migrate(
            cls.DATABASE,
            "./clickhouse/migrations",
            cluster_name=None,
            create_db_if_no_exists=True,
            multi_statement=True,
        )

    @staticmethod
    def create_owner() -> None:
        key = MLDSA87PrivateKey.generate().public_key()
        public_key = b64encode(key.public_bytes_raw()).decode("ascii")
        with ApplicationComposition().open() as scope:
            user = scope.resolve(RegisterUser).execute(public_key)
            UserRepository(scope.db).set_single_owner(user.uuid)


if __name__ == "__main__":
    IsolatedInstance.migrate_postgres()
    IsolatedInstance.create_owner()
