import json
import time
from collections.abc import Callable
from http import HTTPStatus
from pathlib import Path
from queue import Empty, Queue

from paho.mqtt.client import MQTTMessage
from pepeunit_client import PepeunitClient, RestartMode
from pepeunit_client.enums import BackendTopicCommand, BaseOutputTopicType
from pepeunit_client.file_manager import FileManager
from pepeunit_client.io_topics import IOTopic, IOTopics

from tests.api_e2e.client import Api


class Device:
    COUNTER_INPUT = "input_counter"
    COUNTER_OUTPUT = "output_counter"
    PREVIOUS_MANIFEST_COMMIT = "33f1f77f31a60d108611608deb8b51f448f66aa4"

    def __init__(
        self, api: Api, creator: str, uuid: str, directory: Path
    ) -> None:
        self.api = api
        self.creator = creator
        self.uuid = uuid
        self.inbox: Queue[MQTTMessage] = Queue()
        self.env_path = self.install_firmware(api, creator, uuid, directory)
        self.client = PepeunitClient(
            env_file_path=str(self.env_path),
            log_file_path=str(directory / "log.ndjson"),
            enable_mqtt=True,
            restart_mode=RestartMode.ENV_TOPICS_ONLY,
            ff_console_log_enable=False,
        )
        self.client.set_mqtt_input_handler(self.receive)
        self.client.refresh_io_topics()

    @classmethod
    def install_firmware(
        cls, api: Api, creator: str, uuid: str, directory: Path
    ) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        archive = directory / "firmware.tgz"
        archive.write_bytes(
            api.call("GET", f"/units/firmware/tgz/{uuid}", creator).content
        )
        try:
            FileManager.extract_pepeunit_archive(str(archive), str(directory))
        finally:
            archive.unlink()
        env = directory / ".env"
        assert env.is_file()
        assert (directory / "unit.yml").is_file()
        return env

    @property
    def token(self) -> str:
        return self.client.settings.PU_AUTH_TOKEN

    @property
    def topics(self) -> IOTopics:
        return self.client.io_topics

    @staticmethod
    def io_uuid(topic: IOTopic) -> str:
        return IOTopic.uuid_from_topic(topic.topic)

    def input_uuid(self, name: str) -> str:
        return self.io_uuid(self.topics.input[name])

    def output_uuid(self, name: str) -> str:
        return self.io_uuid(self.topics.output[name])

    def receive(self, _client: PepeunitClient, message: MQTTMessage) -> None:
        self.inbox.put(message)

    def connect(self) -> None:
        self.client.connect()
        self.send_input(self.COUNTER_INPUT, b"917")

    def disconnect(self) -> None:
        mqtt = self.client.mqtt_client
        assert mqtt is not None
        mqtt.disconnect()

    def find_message(
        self,
        input_name: str,
        payload: bytes | None = None,
        *,
        timeout: float = 0,
    ) -> MQTTMessage | None:
        topic = self.topics.input[input_name].topic
        deadline = time.monotonic() + timeout
        while True:
            try:
                message = self.inbox.get(
                    timeout=max(0, deadline - time.monotonic())
                )
            except Empty:
                return None
            if message.topic == topic and (
                payload is None or message.payload == payload
            ):
                return message

    def wait_for_input(
        self,
        input_name: str,
        payload: bytes | None,
        trigger: Callable[[], object],
    ) -> MQTTMessage:
        def send_and_find() -> MQTTMessage | None:
            if message := self.find_message(input_name, payload):
                return message
            trigger()
            return self.find_message(input_name, payload, timeout=0.25)

        message = self.api.wait(
            send_and_find,
            lambda message: message is not None,
            f"SDK device {self.uuid} did not receive {input_name}",
        )
        assert message is not None
        return message

    def send_input(
        self, name: str, payload: bytes, *, state: str | None = None
    ) -> MQTTMessage:
        return self.wait_for_input(
            name,
            payload,
            lambda: self.api.call(
                "PATCH",
                f"/unit_ios/set_state_input/{self.input_uuid(name)}",
                self.creator,
                json={"state": payload.decode() if state is None else state},
            ),
        )

    def publish(self, name: str, payload: bytes) -> None:
        result = self.client.publish_to_topics(name, payload)
        assert result is not None and result.rc == 0

    def report_state(self) -> dict:
        payload = json.dumps(self.client.get_system_state()).encode()
        self.publish(BaseOutputTopicType.STATE.value, payload)
        return self.api.call("GET", f"/units/{self.uuid}", self.creator).json()

    def command(self, command: BackendTopicCommand) -> None:
        self.api.call(
            "POST",
            f"/units/send_command_to_input_base_topic/{self.uuid}",
            self.creator,
            params={"command": command.value},
            status=HTTPStatus.NO_CONTENT,
        )

    def link_to(
        self, output: str, device: Device, input_name: str
    ) -> dict[str, str]:
        return {
            "output_uuid": self.output_uuid(output),
            "input_uuid": device.input_uuid(input_name),
        }
