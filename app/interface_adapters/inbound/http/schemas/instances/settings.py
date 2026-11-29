from pydantic import BaseModel

from app.entities.instances.enums import (
    BackendLogLevel,
    LogFormat,
    TelegramBotMode,
)
from app.interface_adapters.shared.instance_settings import (
    InstanceSettingsData,
)


class InstanceSettingsRead(InstanceSettingsData):
    """Owner view of the stored row."""


class InstanceSettingsUpdate(BaseModel):
    """Partial owner update. Omitted fields stay as they are."""

    pu_datapipe_buffer_flush_interval: int | None = None
    pu_datapipe_buffer_max_size: int | None = None
    pu_datapipe_config_sync_interval: int | None = None
    pu_datapipe_default_last_value_enable: bool | None = None
    pu_datapipe_limit_unit_io_per_one_panel: int | None = None
    pu_datapipe_mqtt_keepalive: int | None = None
    pu_datapipe_nrecords_cleanup_interval: int | None = None

    pu_ff_datapipe_enable: bool | None = None
    pu_ff_federation_enable: bool | None = None
    pu_ff_grafana_integration_enable: bool | None = None
    pu_ff_notification_enable: bool | None = None
    pu_ff_prometheus_enable: bool | None = None
    pu_ff_telegram_bot_enable: bool | None = None

    pu_instance_pg_size_limit: int | None = None
    pu_instance_cc_size_limit: int | None = None
    pu_instance_network_speed_limit: int | None = None
    pu_instance_network_monthly_traffic_limit: int | None = None
    pu_instance_network_traffic_reset_day: int | None = None

    pu_instance_cipher_max_length: int | None = None
    pu_instance_github_token_name: str | None = None
    pu_instance_github_token_pat: str | None = None
    pu_instance_http_connect_timeout: float | None = None
    pu_instance_http_timeout: float | None = None
    pu_instance_lat: float | None = None
    pu_instance_log_format: LogFormat | None = None
    pu_instance_log_min_level: BackendLogLevel | None = None
    pu_instance_lon: float | None = None
    pu_instance_max_pagination_size: int | None = None
    pu_instance_max_state_size: int | None = None
    pu_instance_owner_email: str | None = None
    pu_instance_owner_tg: str | None = None
    pu_instance_repo_max_size: int | None = None
    pu_instance_repo_min_interval_sync: int | None = None
    pu_instance_retention_days: int | None = None
    pu_instance_unit_log_expiration: int | None = None
    pu_instance_unit_state_send_interval: int | None = None
    pu_instance_user_auth_token_expiration: int | None = None
    pu_instance_user_max_count: int | None = None
    pu_instance_user_max_group: int | None = None

    pu_mqtt_client_max_bytes_rate: str | None = None
    pu_mqtt_client_max_messages_rate: str | None = None
    pu_mqtt_keepalive: int | None = None
    pu_mqtt_max_client_connection_rate: str | None = None
    pu_mqtt_max_client_id_len: int | None = None
    pu_mqtt_max_clients: int | None = None
    pu_mqtt_max_len_message_queue: int | None = None
    pu_mqtt_max_payload_size: int | None = None
    pu_mqtt_max_qos: int | None = None
    pu_mqtt_max_topic_alias: int | None = None
    pu_mqtt_max_topic_levels: int | None = None

    pu_notification_data_pipe_alert_batch: int | None = None
    pu_notification_small_text_limit: int | None = None
    pu_notification_stream_maxlen: int | None = None
    pu_notification_telegram_alert_text_limit: int | None = None
    pu_notification_telegram_instance_rate: int | None = None
    pu_notification_telegram_user_interval_seconds: float | None = None

    pu_telegram_bot_link: str | None = None
    pu_telegram_bot_mode: TelegramBotMode | None = None
    pu_telegram_git_hash_length: int | None = None
    pu_telegram_header_entity_length: int | None = None
    pu_telegram_items_per_page: int | None = None
    pu_telegram_proxy_url: str | None = None
    pu_telegram_token: str | None = None
