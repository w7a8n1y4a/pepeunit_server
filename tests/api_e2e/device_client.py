import json
import sys
from threading import Event

from pepeunit_client import PepeunitClient, RestartMode
from pepeunit_client.pepeunit_mqtt_client import PepeunitMqttClient


class FixtureMqttClient(PepeunitMqttClient):
    def __init__(self, settings, logger):
        super().__init__(settings, logger)
        self.subscribed = Event()
        self.subscription_error = None

    def _get_client(self):
        client = super()._get_client()
        if self.settings.PU_MQTT_PORT == 8883 or sys.argv[1] == "tls":
            client.tls_set()
        client.on_subscribe = self._on_subscribe
        return client

    def _on_subscribe(self, client, userdata, mid, reasons, properties):
        if any(reason.is_failure for reason in reasons):
            self.subscription_error = "The broker rejected a device client subscription"
        self.subscribed.set()


def report(device, event):
    print(json.dumps({
        "event": event,
        "commit": device.settings.PU_COMMIT_VERSION,
        "delay": device.settings.DELAY_PUB_MSG,
        "inputs": sorted(device.io_topics.input),
    }), flush=True)


def on_input(device, message):
    name = device.io_topics.input_name(message.topic)
    if name in ("env_update", "update"):
        report(device, name)


def main():
    device = PepeunitClient(
        env_file_path=".env",
        log_file_path="device.log",
        enable_rest=True,
        restart_mode=RestartMode.ENV_TOPICS_ONLY,
        ff_console_log_enable=False,
    )
    mqtt = FixtureMqttClient(device.settings, device.logger)
    device.mqtt_client = mqtt
    mqtt.set_input_handler(device._dispatch_mqtt_input)
    device.set_mqtt_input_handler(on_input)
    try:
        device.connect()
        if not mqtt.subscribed.wait(12):
            raise TimeoutError("The device client did not receive SUBACK")
        if mqtt.subscription_error:
            raise RuntimeError(mqtt.subscription_error)
        report(device, "ready")
        for line in sys.stdin:
            if line.strip() != "state":
                raise ValueError("Invalid fixture command")
            packet = device.publish_to_topics("state", json.dumps(device.get_system_state()))
            if packet is None:
                raise RuntimeError("The device client has no state output")
            packet.wait_for_publish(timeout=12)
            if not packet.is_published():
                raise TimeoutError("The device state publication did not complete")
    except Exception as error:
        message = str(error)
        if token := device.settings.PU_AUTH_TOKEN:
            message = message.replace(token, "[redacted]")
        print(json.dumps({"error": message}), flush=True)
        sys.exit(1)
    finally:
        mqtt.disconnect()


main()
