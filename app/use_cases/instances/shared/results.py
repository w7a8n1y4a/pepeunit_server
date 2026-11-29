import uuid as uuid_pkg
from dataclasses import dataclass, fields
from datetime import datetime
from typing import Literal

from app.entities.instances.settings import InstanceSettings
from app.entities.operations.enums import IntegrationTestsStatus
from app.use_cases.instances.shared.metrics import InstanceMetrics


@dataclass(kw_only=True, slots=True)
class PublishedInstanceSettings:
    pu_datapipe_default_last_value_enable: bool
    pu_datapipe_limit_unit_io_per_one_panel: int
    pu_instance_cipher_max_length: int
    pu_instance_http_connect_timeout: float
    pu_instance_http_timeout: float
    pu_instance_max_pagination_size: int
    pu_instance_max_state_size: int
    pu_instance_repo_max_size: int
    pu_instance_repo_min_interval_sync: int
    pu_instance_retention_days: int
    pu_instance_unit_log_expiration: int
    pu_instance_unit_state_send_interval: int
    pu_instance_user_auth_token_expiration: int
    pu_instance_user_max_count: int
    pu_instance_user_max_group: int
    pu_mqtt_client_max_bytes_rate: str
    pu_mqtt_client_max_messages_rate: str
    pu_mqtt_host: str
    pu_mqtt_keepalive: int
    pu_mqtt_max_client_connection_rate: str
    pu_mqtt_max_client_id_len: int
    pu_mqtt_max_clients: int
    pu_mqtt_max_len_message_queue: int
    pu_mqtt_max_payload_size: int
    pu_mqtt_max_qos: int
    pu_mqtt_max_topic_alias: int
    pu_mqtt_max_topic_levels: int
    pu_mqtt_port: int
    pu_mqtt_secure: bool
    pu_time_window_sizes: list[int]


@dataclass(kw_only=True, slots=True)
class PublishedInstanceState:
    instance_datetime: datetime
    last_successful_start_datetime: datetime | None = None
    integration_tests_datetime: datetime | None = None
    integration_tests_status: IntegrationTestsStatus | None = None
    integration_tests_success_percentage: float | None = None


@dataclass(kw_only=True, slots=True)
class PublishedInstanceContacts:
    email: str
    telegram: str


@dataclass(kw_only=True, slots=True)
class PublishedInstance:
    schema_version: Literal["v1"] = "v1"
    name: str
    version: str
    description: str
    license: str
    swagger: str
    grafana: str
    telegram_bot: str
    feature_flags: InstanceFeatureFlags
    settings: PublishedInstanceSettings
    state: PublishedInstanceState
    metrics: InstanceMetrics
    contacts: PublishedInstanceContacts
    icon_uuid: uuid_pkg.UUID
    latitude: float | None
    longitude: float | None

    @classmethod
    def from_instance(
        cls,
        descriptor: InstanceDescriptor,
        settings: InstanceSettings,
        state: PublishedInstanceState,
        metrics: InstanceMetrics,
    ) -> PublishedInstance:
        public_settings = {
            item.name: (
                getattr(settings, item.name)
                if hasattr(settings, item.name)
                else getattr(descriptor, item.name)
            )
            for item in fields(PublishedInstanceSettings)
        }
        flags = {
            item.name: getattr(settings, item.name)
            for item in fields(InstanceFeatureFlags)
        }
        return cls(
            name=descriptor.name,
            version=descriptor.version,
            description=descriptor.description,
            license=descriptor.license,
            swagger=descriptor.swagger,
            grafana=descriptor.grafana,
            telegram_bot=settings.pu_telegram_bot_link,
            feature_flags=InstanceFeatureFlags(**flags),
            settings=PublishedInstanceSettings(**public_settings),
            state=state,
            metrics=metrics,
            contacts=PublishedInstanceContacts(
                email=settings.pu_instance_owner_email,
                telegram=settings.pu_instance_owner_tg,
            ),
            icon_uuid=settings.icon_uuid,
            latitude=settings.pu_instance_lat,
            longitude=settings.pu_instance_lon,
        )


@dataclass(kw_only=True, slots=True)
class InstanceFeatureFlags:
    pu_ff_datapipe_enable: bool
    pu_ff_federation_enable: bool
    pu_ff_grafana_integration_enable: bool
    pu_ff_notification_enable: bool
    pu_ff_prometheus_enable: bool
    pu_ff_telegram_bot_enable: bool


@dataclass(frozen=True, kw_only=True, slots=True)
class InstanceDescriptor:
    name: str
    version: str
    description: str
    license: str
    swagger: str
    grafana: str
    pu_mqtt_host: str
    pu_mqtt_port: int
    pu_mqtt_secure: bool
    pu_time_window_sizes: list[int]
