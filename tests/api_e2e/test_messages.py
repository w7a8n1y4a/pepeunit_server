import base64
import json
import uuid as uuid_pkg
from http import HTTPStatus

import pytest

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error
from tests.api_e2e.device import Device


class Link:
    @staticmethod
    def create(api: Api, user: Account, pair: dict[str, str]) -> dict:
        result = api.call(
            "POST",
            "/unit_ios/create_link",
            user.token,
            json=pair,
            status=HTTPStatus.CREATED,
        ).json()
        assert {key: result[key] for key in pair} == pair
        return result

    @staticmethod
    def delete(api: Api, user: Account, pair: dict[str, str]) -> None:
        api.call(
            "DELETE",
            "/unit_ios/delete_link",
            user.token,
            params=pair,
            status=HTTPStatus.NO_CONTENT,
        )


def test_raw_input_preview_and_write_use_wire_payload(
    api: Api, user: Account, device: Device
) -> None:
    device.connect()
    payload = b"\x00\xff\x80\r\n"
    state = base64.b64encode(payload).decode()
    uuid = device.input_uuid("binary_input")
    assert (
        api.call("GET", f"/unit_ios/{uuid}", user.token).json()["state"]
        is None
    )
    api.call(
        "POST",
        f"/unit_ios/check_input_state/{uuid}",
        user.token,
        json={"state": state},
        status=HTTPStatus.NO_CONTENT,
    )
    assert device.find_message("binary_input", timeout=0.75) is None
    assert (
        api.call("GET", f"/unit_ios/{uuid}", user.token).json()["state"]
        is None
    )
    delivered = device.send_input("binary_input", payload, state=state)
    assert delivered.payload == payload and delivered.qos == 1
    assert (
        api.call("GET", f"/unit_ios/{uuid}", user.token).json()["state"]
        == state
    )


@pytest.mark.parametrize(
    ("name", "state", "code"),
    [
        ("binary_input", "not base64!", Error.UNIT_IO_STATE_INVALID),
        (
            "binary_input",
            base64.b64encode(b"x" * 17).decode(),
            Error.UNIT_IO_STATE_INVALID,
        ),
        ("control", "{", Error.UNIT_IO_STATE_JSON_INVALID),
        (
            "control",
            '{"action":"set","value":11}',
            Error.UNIT_IO_STATE_INVALID,
        ),
        ("control", '{"action":"missing"}', Error.UNIT_IO_STATE_INVALID),
        ("bounded_counter", "11", Error.UNIT_IO_STATE_INVALID),
    ],
)
def test_input_rejects_payload_before_publish(
    api: Api, user: Account, device: Device, name: str, state: str, code: Error
) -> None:
    uuid = device.input_uuid(name)
    for method, endpoint in (
        ("POST", "check_input_state"),
        ("PATCH", "set_state_input"),
    ):
        api.call(
            method,
            f"/unit_ios/{endpoint}/{uuid}",
            user.token,
            json={"state": state},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=code,
        )
    assert (
        api.call("GET", f"/unit_ios/{uuid}", user.token).json()["state"]
        is None
    )


@pytest.mark.parametrize(
    "state", ['{"action":"reset"}', '{"action":"set","value":5}']
)
def test_input_accepts_locally_valid_variants(
    api: Api, user: Account, device: Device, state: str
) -> None:
    uuid = device.input_uuid("control")
    api.call(
        "POST",
        f"/unit_ios/check_input_state/{uuid}",
        user.token,
        json={"state": state},
        status=HTTPStatus.NO_CONTENT,
    )


def test_io_compatibility_limits_and_link_discovery(
    api: Api,
    user: Account,
    other: Account,
    device: Device,
    private_device: Device,
) -> None:
    target = "bounded_counter"
    pair = device.link_to("variable_counter", private_device, target)
    bad = device.link_to("text_output", private_device, target)
    path = "/unit_ios/check_link_compatibility"
    api.call(
        "POST",
        path,
        other.token,
        json=pair,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
    conditional = api.call("POST", path, user.token, json=pair).json()
    assert conditional["depends_on_value"]
    assert conditional["issue"] is None
    incompatible = api.call("POST", path, user.token, json=bad).json()
    assert not incompatible["compatible"] and incompatible["issue"] == "type"
    api.call(
        "POST",
        "/unit_ios/create_link",
        user.token,
        json=bad,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.LINK_INCOMPATIBLE,
    )

    uuid = pair["input_uuid"]
    io_path = f"/unit_ios/{uuid}"
    api.call(
        "PATCH",
        io_path,
        other.token,
        json={"max_connections": 1},
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    api.call(
        "PATCH",
        io_path,
        user.token,
        json={"max_connections": 0},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_IO_MAX_CONNECTIONS,
    )
    link = Link.create(api, user, pair)
    assert uuid_pkg.UUID(link["uuid"])
    api.call(
        "POST",
        "/unit_ios/create_link",
        user.token,
        json=pair,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.LINK_EXISTS,
    )
    assert (
        api.call(
            "PATCH", io_path, user.token, json={"max_connections": 1}
        ).json()["max_connections"]
        == 1
    )
    second = device.link_to("selected_counter", private_device, target)
    api.call(
        "POST",
        "/unit_ios/create_link",
        user.token,
        json=second,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_IO_INPUT_CONNECTION_LIMIT,
    )

    rest = device.client.rest_client
    assert rest is not None
    output = device.topics.output["variable_counter"].topic
    inputs = rest.get_input_by_output(output, limit=1)
    assert inputs["count"] == 1 and inputs["unit_ios"][0]["uuid"] == uuid
    units = rest.get_units_by_ios([uuid], limit=1)
    assert (
        units["count"] == 1
        and units["units"][0]["uuid"] == private_device.uuid
    )
    api.call(
        "GET",
        io_path,
        device.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
    api.call(
        "DELETE",
        "/unit_ios/delete_link",
        other.token,
        params=pair,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    Link.delete(api, user, pair)
    assert rest.get_input_by_output(output, limit=1)["count"] == 0
    assert rest.get_units_by_ios([uuid], limit=1)["count"] == 0


def test_mqtt_fanout_converts_nested_units(
    api: Api, user: Account, device: Device, private_device: Device
) -> None:
    device.connect()
    private_device.connect()
    output = "temperature_celsius"
    name = "temperature_kelvin"
    for recipient in (device, private_device):
        Link.create(api, user, device.link_to(output, recipient, name))

    def send() -> None:
        device.publish(output, b'{"readings":[0,25.5]}')

    for recipient in (device, private_device):
        message = recipient.wait_for_input(name, None, send)
        assert json.loads(message.payload)["readings"] == pytest.approx(
            [273.15, 298.65]
        )


@pytest.mark.parametrize("target", ["local", "remote", "unlinked"])
def test_mqtt_selected_link_targets_only_one_input(
    api: Api,
    user: Account,
    device: Device,
    private_device: Device,
    target: str,
) -> None:
    device.connect()
    private_device.connect()
    output = "selected_counter"
    name = "bounded_counter"
    for recipient in (device, private_device):
        Link.create(api, user, device.link_to(output, recipient, name))
    chosen, other = (
        (device, private_device)
        if target == "local"
        else (private_device, device)
    )
    input_uuid = (
        str(uuid_pkg.uuid4())
        if target == "unlinked"
        else chosen.input_uuid(name)
    )

    def send() -> None:
        device.publish(
            output, json.dumps({"input_uuid": input_uuid, "data": 4}).encode()
        )

    if target == "unlinked":

        def rejected() -> str | None:
            send()
            return api.call(
                "GET", f"/unit_ios/{device.output_uuid(output)}", user.token
            ).json()["last_message_error"]

        api.wait(
            rejected,
            lambda error: bool(error) and "not linked" in error,
            "unlinked target was not rejected",
        )
        assert chosen.find_message(name, timeout=0.75) is None
    else:
        assert chosen.wait_for_input(name, b"4", send).qos == 1
    assert other.find_message(name, timeout=0.75) is None


@pytest.mark.parametrize(
    ("payload", "source_error"), [(b"{", True), (b"11", False)]
)
def test_mqtt_routing_reports_source_and_destination_errors(
    api: Api,
    user: Account,
    device: Device,
    private_device: Device,
    payload: bytes,
    source_error: bool,
) -> None:
    device.connect()
    private_device.connect()
    output = "variable_counter"
    name = "bounded_counter"
    pair = device.link_to(output, private_device, name)
    Link.create(api, user, pair)
    uuid = pair["output_uuid"] if source_error else pair["input_uuid"]

    def rejected() -> str | None:
        device.publish(output, payload)
        return api.call("GET", f"/unit_ios/{uuid}", user.token).json()[
            "last_message_error"
        ]

    api.wait(rejected, bool, "routing error did not reach the REST API")
    assert private_device.find_message(name, timeout=0.75) is None
    message = private_device.wait_for_input(
        name, b"3", lambda: device.publish(output, b"3")
    )
    assert message.qos == 1


def test_mqtt_binary_link_changes_while_devices_stay_connected(
    api: Api, user: Account, device: Device, private_device: Device
) -> None:
    device.connect()
    private_device.connect()
    output = "binary_output"
    name = "binary_input"
    payload = b"\x00\xff\x80\r\n"
    pair = device.link_to(output, private_device, name)
    Link.create(api, user, pair)
    message = private_device.wait_for_input(
        name, payload, lambda: device.publish(output, payload)
    )
    assert message.qos == 1
    Link.delete(api, user, pair)

    def link_has_stopped_forwarding() -> bool:
        device.publish(output, b"after-delete")
        return (
            private_device.find_message(name, b"after-delete", timeout=0.75)
            is None
        )

    api.wait(
        link_has_stopped_forwarding, bool, "removed link still forwards MQTT"
    )
    Link.create(api, user, pair)
    message = private_device.wait_for_input(
        name, b"relocated", lambda: device.publish(output, b"relocated")
    )
    assert message.qos == 1
