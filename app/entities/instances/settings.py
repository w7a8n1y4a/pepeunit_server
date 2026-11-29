import uuid as uuid_pkg
from dataclasses import dataclass
from typing import ClassVar

from app.entities.instances.enums import TelegramBotMode
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.url import EndpointUrl


class InvalidInstanceSettings(ValueError):
    def __init__(self, message: str, code: ErrorCode) -> None:
        super().__init__(message)
        self.code = code


@dataclass(kw_only=True, eq=False)
class InstanceSettings:
    TELEGRAM_PROXY_SCHEMES = (*EndpointUrl.HTTP_SCHEMES, "socks5", "socks5h")

    ROW_UUID: ClassVar[uuid_pkg.UUID] = uuid_pkg.UUID(
        "00000000-0000-4000-8000-000000000001"
    )

    uuid: uuid_pkg.UUID = ROW_UUID
    icon_uuid: uuid_pkg.UUID | None = None
    pu_datapipe_buffer_flush_interval: int = 5
    pu_datapipe_buffer_max_size: int = 1000
    pu_datapipe_config_sync_interval: int = 60
    pu_datapipe_default_last_value_enable: bool = True
    pu_datapipe_limit_unit_io_per_one_panel: int = 10
    pu_datapipe_mqtt_keepalive: int = 60
    pu_datapipe_nrecords_cleanup_interval: int = 3600
    pu_ff_datapipe_enable: bool = True
    pu_ff_federation_enable: bool = True
    pu_ff_grafana_integration_enable: bool = True
    pu_ff_notification_enable: bool = True
    pu_ff_prometheus_enable: bool = True
    pu_ff_telegram_bot_enable: bool = False
    pu_instance_pg_size_limit: int = 2**30
    pu_instance_cc_size_limit: int = 2**30
    pu_instance_network_speed_limit: int = 2**24
    pu_instance_network_monthly_traffic_limit: int = 3 * 2**40
    pu_instance_network_traffic_reset_day: int = 1
    pu_instance_cipher_max_length: int = 1000000
    pu_instance_github_token_name: str = ""
    pu_instance_github_token_pat: str = ""
    pu_instance_http_connect_timeout: float = 15.0
    pu_instance_http_timeout: float = 30.0
    pu_instance_lat: float | None = None
    pu_instance_log_format: str = "json"
    pu_instance_log_min_level: str = "INFO"
    pu_instance_lon: float | None = None
    pu_instance_max_pagination_size: int = 100
    pu_instance_max_state_size: int = 4096
    pu_instance_owner_email: str = ""
    pu_instance_owner_tg: str = ""
    pu_instance_repo_max_size: int = 50
    pu_instance_repo_min_interval_sync: int = 10
    pu_instance_retention_days: int = 60
    pu_instance_unit_log_expiration: int = 86400
    pu_instance_unit_state_send_interval: int = 60
    pu_instance_user_auth_token_expiration: int = 2678400
    pu_instance_user_max_count: int = 1024
    pu_instance_user_max_group: int = 16
    pu_mqtt_client_max_bytes_rate: str = "1MB/s"
    pu_mqtt_client_max_messages_rate: str = "30/s"
    pu_mqtt_keepalive: int = 60
    pu_mqtt_max_client_connection_rate: str = "20/s"
    pu_mqtt_max_client_id_len: int = 512
    pu_mqtt_max_clients: int = 1024
    pu_mqtt_max_len_message_queue: int = 128
    pu_mqtt_max_payload_size: int = 256
    pu_mqtt_max_qos: int = 2
    pu_mqtt_max_topic_alias: int = 128
    pu_mqtt_max_topic_levels: int = 5
    pu_notification_data_pipe_alert_batch: int = 100
    pu_notification_small_text_limit: int = 48
    pu_notification_stream_maxlen: int = 100
    pu_notification_telegram_alert_text_limit: int = 4000
    pu_notification_telegram_instance_rate: int = 20
    pu_notification_telegram_user_interval_seconds: float = 2
    pu_telegram_bot_link: str = ""
    pu_telegram_bot_mode: str = TelegramBotMode.POLLING.value
    pu_telegram_git_hash_length: int = 8
    pu_telegram_header_entity_length: int = 15
    pu_telegram_items_per_page: int = 7
    pu_telegram_proxy_url: str = ""
    pu_telegram_token: str = ""

    def validate_and_normalize(self) -> None:
        if self.pu_ff_telegram_bot_enable:
            self.validate_telegram_urls()
        if bool(self.pu_instance_github_token_name) != bool(
            self.pu_instance_github_token_pat
        ):
            msg = "pu_instance_github_token_name and pu_instance_github_token_pat must be set together"
            raise InvalidInstanceSettings(
                msg, ErrorCode.INSTANCE_SETTINGS_GITHUB_TOKEN_PAIR
            )
        self.pu_telegram_items_per_page = min(
            self.pu_telegram_items_per_page,
            self.pu_instance_max_pagination_size,
        )

    def validate_telegram_urls(self) -> None:
        try:
            EndpointUrl.require(
                self.pu_telegram_bot_link,
                EndpointUrl.HTTP_SCHEMES,
                "pu_telegram_bot_link",
            )
            if self.pu_telegram_proxy_url:
                EndpointUrl.require(
                    self.pu_telegram_proxy_url,
                    self.TELEGRAM_PROXY_SCHEMES,
                    "pu_telegram_proxy_url",
                )
        except ValueError as error:
            raise InvalidInstanceSettings(
                str(error), ErrorCode.INSTANCE_SETTINGS_INVALID
            ) from error
