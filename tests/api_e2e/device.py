import json
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http import HTTPStatus
from os import environ
from pathlib import Path
from queue import Empty, Queue

from paho.mqtt.client import MQTTMessage
from pepeunit_client import PepeunitClient, RestartMode
from pepeunit_client.enums import BackendTopicCommand, BaseOutputTopicType
from pepeunit_client.file_manager import FileManager
from pepeunit_client.io_topics import IOTopic, IOTopics

from tests.api_e2e.client import Api
from tests.api_e2e.counter_program import CounterUnit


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


class CounterProcess:
    def __init__(
        self, api: Api, creator: str, uuid: str, env_file: Path
    ) -> None:
        self.api = api
        self.creator = creator
        self.uuid = uuid
        self.env_file = env_file
        self.process: subprocess.Popen[bytes] | None = None
        self.output = env_file.with_name("process.log")
        self.log = env_file.with_name(CounterUnit.LOG_FILENAME)

    @contextmanager
    def running(self) -> Iterator[CounterProcess]:
        environment = {
            name: value
            for name, value in environ.items()
            if not name.startswith(("PU_TEST_API_E2E_", "PU_GRAFANA_"))
        }
        with self.output.open("wb") as log:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "tests.api_e2e.counter_program",
                    str(self.env_file),
                ],
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        self.process = process
        try:
            yield self
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            self.process = None

    def startups(self) -> set[str]:
        assert self.process is not None
        assert self.process.poll() is None, self.output.read_text(
            errors="replace"
        )
        return {
            row["text"]
            for row in FileManager.iter_ndjson(self.log)
            if row["text"].startswith(CounterUnit.STARTUP_LOG_PREFIX)
        }

    def wait_for_restart(self, earlier: set[str]) -> None:
        self.api.wait(
            lambda: self.startups() - earlier,
            bool,
            f"SDK device {self.uuid} did not restart",
        )

    def wait_for_version(
        self, commit: str, *, installed: bool = False
    ) -> None:
        topics = IOTopics.from_yaml(
            self.api.call(
                "GET", f"/units/io_topics/{self.uuid}", self.creator
            ).content
        )
        input_uuid = Device.io_uuid(topics.input[Device.COUNTER_INPUT])

        def read_state() -> dict:
            self.startups()
            self.api.call(
                "PATCH",
                f"/unit_ios/set_state_input/{input_uuid}",
                self.creator,
                json={"state": "0"},
            )
            return self.api.call(
                "GET", f"/units/{self.uuid}", self.creator
            ).json()

        self.api.wait(
            read_state,
            lambda unit: (
                unit["current_commit_version"] == commit
                and (
                    not installed
                    or unit["firmware_update_status"] == "Success"
                )
            ),
            f"SDK device {self.uuid} did not report {commit}",
        )
