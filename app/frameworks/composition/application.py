from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from functools import cached_property
from pathlib import Path
from typing import cast

from cachetools import TTLCache
from clickhouse_driver import Client
from sqlmodel import Session

from app.entities.shared.name import NamePolicy
from app.frameworks.composition.agent_tokens import ConfiguredAgentTokens
from app.frameworks.composition.dashboards import DashboardsComposition
from app.frameworks.composition.devices import DevicesComposition
from app.frameworks.composition.federation import FederationComposition
from app.frameworks.composition.identity import IdentityComposition
from app.frameworks.composition.instances import InstancesComposition
from app.frameworks.composition.notifications import NotificationsComposition
from app.frameworks.composition.operations import OperationsComposition
from app.frameworks.composition.repositories import RepositoriesComposition
from app.frameworks.composition.telemetry import TelemetryComposition
from app.frameworks.settings.environment import postgres, runtime, settings
from app.frameworks.storage.clickhouse import ClickHouseDatabase
from app.frameworks.storage.postgres import PostgresDatabase
from app.frameworks.storage.redis import (
    RedisGrafanaTickets,
    RedisMessageProcessorNotifier,
    RedisOneTimeValues,
    get_redis_session,
)
from app.interface_adapters.outbound.clickhouse.samples import (
    DataPipeRepository,
)
from app.interface_adapters.outbound.clickhouse.unit_logs import (
    UnitLogRepository,
)
from app.interface_adapters.outbound.documents.yaml.data_pipe import (
    YamlDataPipeDocuments,
)
from app.interface_adapters.outbound.documents.yaml.unit_manifest import (
    UnitManifestRepository,
)
from app.interface_adapters.outbound.federation.http import (
    PeerExternalRepository,
)
from app.interface_adapters.outbound.federation.published_state import (
    InstanceCacheRepository,
)
from app.interface_adapters.outbound.git.hosting import GitPlatformClients
from app.interface_adapters.outbound.git.worktree import GitRepoRepository
from app.interface_adapters.outbound.grafana.dashboard_api import (
    GrafanaConnection,
    GrafanaRepository,
)
from app.interface_adapters.outbound.grafana.grants import (
    GrafanaGrantRepository,
)
from app.interface_adapters.outbound.monitoring.loki import LokiRepository
from app.interface_adapters.outbound.mqtt.publisher import MqttManager
from app.interface_adapters.outbound.notifications.delivery import (
    RedisNotificationStream,
    TelegramAlertQueue,
)
from app.interface_adapters.outbound.postgres.dashboards.assignments import (
    PanelsUnitIOsRepository,
)
from app.interface_adapters.outbound.postgres.dashboards.dashboards import (
    DashboardRepository,
)
from app.interface_adapters.outbound.postgres.dashboards.panels import (
    DashboardPanelRepository,
)
from app.interface_adapters.outbound.postgres.devices.groups import (
    UnitGroupRepository,
)
from app.interface_adapters.outbound.postgres.devices.links import (
    LinkRepository,
)
from app.interface_adapters.outbound.postgres.devices.membership import (
    UnitGroupUnitRepository,
)
from app.interface_adapters.outbound.postgres.devices.unit_io import (
    UnitIORepository,
)
from app.interface_adapters.outbound.postgres.devices.units import (
    UnitRepository,
)
from app.interface_adapters.outbound.postgres.federation.peers import (
    PeerRepository,
)
from app.interface_adapters.outbound.postgres.identity.icons import (
    IconRepository,
)
from app.interface_adapters.outbound.postgres.identity.permissions import (
    PermissionRepository,
)
from app.interface_adapters.outbound.postgres.identity.users import (
    UserRepository,
)
from app.interface_adapters.outbound.postgres.instances.settings import (
    InstanceSettingsRepository,
)
from app.interface_adapters.outbound.postgres.notifications.inbox import (
    NotificationRepository,
)
from app.interface_adapters.outbound.postgres.notifications.preferences import (
    NotificationSettingsRepository,
)
from app.interface_adapters.outbound.postgres.operations.tasks import (
    OperationTaskRepository,
)
from app.interface_adapters.outbound.postgres.repositories.repositories import (
    RepoRepository,
)
from app.interface_adapters.outbound.security.credential_vault import (
    EncryptedRepositoryCredentialVault,
)
from app.interface_adapters.outbound.security.signatures import (
    MldsaIdentitySignature,
)
from app.interface_adapters.outbound.security.text_cipher import AesGcmCipher
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.authentication.sessions import (
    TelegramIdentity,
    TokenIdentity,
)


class ProcessResources:
    def __init__(self) -> None:
        self.tokens = ConfiguredAgentTokens()
        self.one_time_values = RedisOneTimeValues()
        self.grafana_tickets = RedisGrafanaTickets(self.one_time_values)
        self.grafana_grants = GrafanaGrantRepository(self.one_time_values)
        self.mqtt = MqttManager(
            settings.pu_mqtt_host,
            settings.pu_mqtt_port,
            settings.pu_domain,
            self.tokens,
            runtime,
        )
        self.notification_stream = RedisNotificationStream(
            runtime, get_redis_session
        )
        self.telegram_alerts = TelegramAlertQueue(runtime)
        self.federation = InstanceCacheRepository()
        self.metrics = TTLCache(maxsize=2, ttl=600)


class UseCaseScope(
    DashboardsComposition,
    DevicesComposition,
    FederationComposition,
    IdentityComposition,
    InstancesComposition,
    NotificationsComposition,
    OperationsComposition,
    RepositoriesComposition,
    TelemetryComposition,
):
    def __init__(
        self,
        db: Session,
        jwt_token: str | None = None,
        is_bot_auth: bool = False,
        *,
        composition: ApplicationComposition,
        stack: ExitStack,
    ) -> None:
        self.composition = composition
        self.processes = composition.processes
        self.db = db
        self.stack = stack
        self.name_policy = NamePolicy(
            settings.pu_available_name_entity_symbols
        )
        self.tokens = self.processes.tokens
        self.signature = MldsaIdentitySignature()
        self.one_time_values = self.processes.one_time_values
        self.cipher = AesGcmCipher(settings.pu_encrypt_key, runtime)
        self.credentials = EncryptedRepositoryCredentialVault(self.cipher)
        self.platforms = GitPlatformClients(runtime, runtime.http_timeout)
        cache_directory = Path(settings.pu_save_repo_path)
        self.git_repo_repository = GitRepoRepository(
            self.credentials,
            self.platforms,
            cache_directory=cache_directory,
            runtime=runtime,
        )
        self.local_git_repo_repository = GitRepoRepository(
            self.credentials,
            self.platforms,
            cache_directory=cache_directory,
            runtime=runtime,
            local_only=True,
        )
        self.notifier = RedisMessageProcessorNotifier()
        self.user_repository = UserRepository(db)
        self.icon_repository = IconRepository(db)
        self.unit_repository = UnitRepository(db)
        self.unit_group_repository = UnitGroupRepository(db)
        self.unit_group_unit_repository = UnitGroupUnitRepository(db)
        self.permission_repository = PermissionRepository(db)
        self.repo_repository = RepoRepository(db)
        self.peer_repository = PeerRepository(db)
        self.instance_settings_repository = InstanceSettingsRepository(db)
        self.peer_external_repository = PeerExternalRepository(
            runtime, runtime.http_timeout, self.processes.federation
        )
        self.loki_repository = LokiRepository(
            settings.pu_notification_loki_url, runtime.http_timeout
        )
        self.operation_task_repository = OperationTaskRepository(db)
        self.notification_repository = NotificationRepository(db)
        self.notification_settings_repository = NotificationSettingsRepository(
            db
        )
        self.unit_io_repository = UnitIORepository(db)
        self.unit_manifest_repository = UnitManifestRepository()
        self.link_repository = LinkRepository(db)
        self.data_pipe_documents = YamlDataPipeDocuments(Path("tmp"))
        self.dashboard_repository = DashboardRepository(db)
        self.dashboard_panel_repository = DashboardPanelRepository(db)
        self.panels_unit_ios_repository = PanelsUnitIOsRepository(db)
        auth = (
            TelegramIdentity(self.user_repository, jwt_token)
            if is_bot_auth
            else TokenIdentity(
                self.user_repository,
                self.unit_repository,
                self.tokens,
                jwt_token,
            )
        )
        self.identity = RequestIdentity(
            self.permission_repository, auth, self.credentials
        )
        self.factories = {
            **self.dashboards_factories(),
            **self.devices_factories(),
            **self.federation_factories(),
            **self.identity_factories(),
            **self.instances_factories(),
            **self.notifications_factories(),
            **self.operations_factories(),
            **self.repositories_factories(),
            **self.telemetry_factories(),
        }
        self.instances: dict[type, object] = {RequestIdentity: self.identity}

    @cached_property
    def client(self) -> Client:
        return self.stack.enter_context(self.composition.telemetry.client())

    @cached_property
    def unit_log_repository(self) -> UnitLogRepository:
        return UnitLogRepository(self.client)

    @cached_property
    def data_pipe_repository(self) -> DataPipeRepository:
        return DataPipeRepository(self.client, self.db)

    @cached_property
    def grafana_repository(self) -> GrafanaRepository:
        return self.composition.grafana()

    def resolve[Operation](self, operation: type[Operation]) -> Operation:
        if operation not in self.instances:
            self.instances[operation] = self.factories[operation]()
        return cast("Operation", self.instances[operation])


class ApplicationComposition:
    def __init__(
        self,
        database: PostgresDatabase = postgres,
        telemetry: ClickHouseDatabase | None = None,
    ) -> None:
        self.database = database
        self.telemetry = telemetry or ClickHouseDatabase(
            settings.pu_clickhouse_connection, runtime
        )
        self.processes = ProcessResources()

    def grafana(self) -> GrafanaRepository:
        connection = GrafanaConnection(
            url=f"{settings.pu_link}/grafana",
            datasource_url=f"{settings.pu_link_prefix_and_v1}/grafana/datasource/",
            health_url=settings.pu_link_prefix,
            user=settings.pu_grafana_admin_user,
            password=settings.pu_grafana_admin_password,
            http_timeout=runtime.http_timeout,
        )
        return GrafanaRepository(connection)

    @contextmanager
    def open(
        self,
        token: str | None = None,
        *,
        telegram: bool = False,
    ) -> Iterator[UseCaseScope]:
        with ExitStack() as stack:
            db = stack.enter_context(self.database.session())
            yield UseCaseScope(
                db, token, telegram, composition=self, stack=stack
            )
