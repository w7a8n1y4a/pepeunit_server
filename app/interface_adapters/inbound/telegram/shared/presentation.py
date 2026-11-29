from dataclasses import dataclass

from app.use_cases.shared.ports.configuration import InstanceConfiguration


@dataclass(frozen=True, slots=True, kw_only=True)
class TelegramPresentation:
    configuration: InstanceConfiguration
    version: str
    frontend: str
    swagger: str
    grafana: str
