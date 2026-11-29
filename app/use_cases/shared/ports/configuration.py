from typing import Protocol

from app.entities.instances.settings import InstanceSettings


class InstanceConfiguration(Protocol):
    def get(self) -> InstanceSettings: ...


class InstanceAddress(Protocol):
    pu_domain: str


class FirmwareEnvironment(InstanceAddress, Protocol):
    pu_http_type: str
    pu_app_prefix: str
    pu_api_v1_prefix: str
    pu_mqtt_host: str
    pu_mqtt_port: int
