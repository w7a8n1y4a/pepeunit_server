import uuid as uuid_pkg
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from app.entities.operations.enums import IntegrationTestsStatus


class FeatureFlags(BaseModel):
    pu_ff_datapipe_enable: bool
    pu_ff_federation_enable: bool
    pu_ff_grafana_integration_enable: bool
    pu_ff_notification_enable: bool
    pu_ff_prometheus_enable: bool
    pu_ff_telegram_bot_enable: bool


class CurrentInstanceSettingsV1(BaseModel):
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


class CurrentInstanceStateV1(BaseModel):
    instance_datetime: datetime
    last_successful_start_datetime: datetime | None = None
    integration_tests_datetime: datetime | None = None
    integration_tests_status: IntegrationTestsStatus | None = None
    integration_tests_success_percentage: float | None = Field(
        default=None,
        ge=0,
        le=100,
    )


class CurrentInstanceMetricsV1(BaseModel):
    user_count: int = Field(ge=0)
    repo_count: int = Field(ge=0)
    unit_count: int = Field(ge=0)
    unit_io_count: int = Field(ge=0)
    link_count: int = Field(ge=0)


class CurrentInstanceContactsV1(BaseModel):
    email: str
    telegram: str


class CurrentInstanceSchemaV1(BaseModel):
    schema_version: Literal["v1"] = "v1"
    name: str
    version: str
    description: str
    license: str
    swagger: str
    grafana: str
    telegram_bot: str
    feature_flags: FeatureFlags
    settings: CurrentInstanceSettingsV1
    state: CurrentInstanceStateV1
    metrics: CurrentInstanceMetricsV1
    contacts: CurrentInstanceContactsV1
    icon_uuid: uuid_pkg.UUID
    latitude: float | None = None
    longitude: float | None = None
