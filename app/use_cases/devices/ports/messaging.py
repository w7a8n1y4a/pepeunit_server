from typing import Protocol

from app.entities.devices.protocol import MqttQos


class MessageProcessorNotifier(Protocol):
    def reload(self) -> None: ...


class MqttPublisher(Protocol):
    def publish(
        self, topic: str, payload: str | bytes, qos: MqttQos
    ) -> None: ...
