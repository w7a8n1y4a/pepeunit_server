from typing import Protocol

from app.entities.instances.settings import InstanceSettings
from app.entities.shared.json_value import JsonValue


class AsyncByteSource(Protocol):
    async def read(self, size: int = -1) -> bytes: ...


class InstanceSettingsPatch(Protocol):
    def apply(
        self, settings: InstanceSettings, changes: dict[str, JsonValue]
    ) -> InstanceSettings: ...
