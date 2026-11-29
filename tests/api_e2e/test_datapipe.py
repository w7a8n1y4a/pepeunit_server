import csv
import io
import zipfile
from datetime import datetime, timedelta
from http import HTTPStatus

import pytest
import yaml

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error
from tests.api_e2e.datapipe import DataPipe
from tests.api_e2e.device import Device


@pytest.mark.datapipe
def test_options_and_config_reference_io_contract(
    api: Api, user: Account, device: Device
) -> None:
    bounded = device.input_uuid("bounded_counter")
    text = device.output_uuid("text_output")
    options = "/unit_ios/get_data_pipe_config_options"
    number = api.call("GET", f"{options}/{bounded}").json()
    assert number["value_type"] == "int"
    assert number["numeric_filter_range"] == {"min": 0, "max": 10}
    assert "Aggregation" in number["modes"]["Number"]["policy_types"]
    string = api.call("GET", f"{options}/{text}", device.token).json()
    assert string["value_type"] == "string" and set(string["modes"]) == {
        "Text"
    }
    valid = DataPipe.config("bounded_counter")
    for uuid, file, error in (
        (bounded, valid, None),
        (
            bounded,
            valid.replace(b"threshold_max: 10", b"threshold_max: 11"),
            Error.DATAPIPE_IO_RANGE_MISMATCH,
        ),
        (text, valid, Error.DATAPIPE_IO_TYPE_MISMATCH),
    ):
        errors = api.call(
            "POST",
            "/unit_ios/check_data_pipe_config",
            params={"uuid": uuid},
            files={"data": ("config.yml", file)},
        ).json()
        if error is None:
            assert errors == []
        else:
            assert error in {issue["error_code"] for issue in errors}
    pipe = DataPipe(api, bounded, user.token)
    pipe.activate("bounded_counter")
    read = api.call(
        "GET", f"/unit_ios/get_data_pipe_config/{bounded}", user.token
    )
    assert yaml.safe_load(read.content)["filters"]["threshold_max"] == 10
    api.call(
        "GET",
        f"/unit_ios/get_data_pipe_config/{bounded}",
        device.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )


@pytest.mark.datapipe
@pytest.mark.parametrize(
    ("name", "valid"),
    [
        ("alerts", True),
        ("alerts_text", True),
        ("alerts_any", True),
        ("bad", False),
        ("alerts_bad", False),
        ("alerts_mismatch", False),
    ],
)
def test_pipeline_preview_returns_structured_errors(
    api: Api, user: Account, name: str, valid: bool
) -> None:
    response = api.call(
        "POST",
        "/unit_ios/check_data_pipe_config",
        user.token,
        files={"data": ("config.yml", DataPipe.config(name))},
    ).json()
    assert (response == []) == valid
    assert all(
        error["stage"] and error["message"] and error["error_code"]
        for error in response
    )


@pytest.mark.datapipe
@pytest.mark.parametrize(
    ("policy", "config_name", "topic"),
    [
        ("Aggregation", "aggregation", "output_counter"),
        ("NRecords", "n_records", "output_counter"),
        ("TimeWindow", "time_window", "text_output"),
    ],
)
def test_csv_data_round_trip_and_clear(
    api: Api,
    user: Account,
    other: Account,
    device: Device,
    policy: str,
    config_name: str,
    topic: str,
) -> None:
    uuid = device.output_uuid(topic)
    pipe = DataPipe(api, uuid, user.token)
    pipe.activate(config_name)
    assert pipe.read(policy)["count"] == 0
    pipe.upload(pipe.csv_data(policy))
    received = pipe.read(policy, device.token)
    assert received["count"] == 2
    assert {row["unit_io_uuid"] for row in received["pipe_data"]} == {uuid}
    page = pipe.read(policy, limit=1, offset=1)
    assert page["count"] == 2 and len(page["pipe_data"]) == 1
    api.call(
        "GET",
        "/unit_ios/get_data_pipe_data/",
        other.token,
        params={"uuid": uuid, "type": policy},
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )

    csv_path = f"/unit_ios/get_data_pipe_data_csv/{uuid}"
    response = api.call("GET", csv_path, device.token)
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        assert len(archive.namelist()) == 1
        exported = list(
            csv.DictReader(
                io.StringIO(archive.read(archive.namelist()[0]).decode())
            )
        )
    assert len(exported) == 2
    assert {row["unit_io_uuid"] for row in exported} == {uuid}
    states = {row["state"] for row in exported}
    if policy == "TimeWindow":
        assert states == {'"green"', '"blue"'}
    else:
        assert {float(value) for value in states} == {4.0, 6.0}

    delete = f"/unit_ios/delete_data_pipe_data/{uuid}"
    api.call(
        "DELETE",
        delete,
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    api.call("DELETE", delete, user.token, status=HTTPStatus.NO_CONTENT)
    api.wait(
        lambda: pipe.read(policy),
        lambda row: row["count"] == 0,
        f"{policy} rows were not deleted",
    )
    api.call(
        "GET",
        csv_path,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.DATAPIPE_NO_DATA,
    )


@pytest.mark.datapipe
def test_csv_validation_rejects_out_of_order_rows(
    api: Api, user: Account, device: Device
) -> None:
    pipe = DataPipe(api, device.output_uuid(Device.COUNTER_OUTPUT), user.token)
    pipe.activate("n_records")
    header, first, second = pipe.csv_data("NRecords").splitlines()
    pipe.upload(
        b"\n".join((header, second, first)) + b"\n",
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.DATAPIPE_CSV_NOT_MONOTONIC,
    )


@pytest.mark.datapipe
@pytest.mark.parametrize(
    ("policy", "config_name", "topic", "payload", "state", "state_type"),
    [
        (
            "NRecords",
            "n_records",
            Device.COUNTER_OUTPUT,
            b"100",
            "70.000",
            "Number",
        ),
        (
            "TimeWindow",
            "time_window",
            "text_output",
            b'"live-green"',
            '"live-green"',
            "Text",
        ),
    ],
)
def test_mqtt_records_are_readable_through_the_data_pipe_api(
    api: Api,
    user: Account,
    device: Device,
    policy: str,
    config_name: str,
    topic: str,
    payload: bytes,
    state: str,
    state_type: str,
) -> None:
    device.connect()
    uuid = device.output_uuid(topic)
    pipe = DataPipe(api, uuid, user.token)
    pipe.activate(config_name)
    assert pipe.read(policy)["count"] == 0

    def publish_and_read() -> dict:
        device.publish(topic, payload)
        return pipe.read(policy, device.token)

    result = api.wait(
        publish_and_read,
        lambda page: any(row["state"] == state for row in page["pipe_data"]),
        f"MQTT message did not reach {policy} storage",
        timeout=90,
    )
    assert result["count"] >= 1
    for row in result["pipe_data"]:
        assert row["unit_io_uuid"] == uuid
        assert row["state"] == state
        assert row["state_type"] == state_type
        assert row["size"] == len(state.encode())


@pytest.mark.datapipe
def test_mqtt_data_pipe_aggregation_and_resource_windows(
    api: Api, user: Account, device: Device
) -> None:
    device.connect()
    output = Device.COUNTER_OUTPUT
    uuid = device.output_uuid(output)
    pipe = DataPipe(api, uuid, user.token)
    pipe.activate("mqtt_aggregation")
    payload = b"123"

    def publish_and_read() -> dict:
        device.publish(output, payload)
        return pipe.read("Aggregation", device.token)

    result = api.wait(
        publish_and_read,
        lambda page: page["count"] > 0,
        "MQTT aggregation did not reach storage",
        timeout=90,
    )
    assert all(
        row["state"] == pytest.approx(61.5) for row in result["pipe_data"]
    )
    assert all(row["aggregation_type"] == "Avg" for row in result["pipe_data"])
    windows = api.wait(
        lambda: api.call(
            "GET", f"/unit_ios/{uuid}/resources", device.token
        ).json(),
        lambda rows: any(
            row["total_datapipe_bytes_increment"] > 0 for row in rows
        ),
        "data pipeline resource counters did not reach storage",
        timeout=70,
    )
    for row in windows:
        start = datetime.fromisoformat(row["start_window_datetime"])
        end = datetime.fromisoformat(row["end_window_datetime"])
        assert end - start == timedelta(hours=1)
        assert row["requests_per_second"] > 0
        assert row["bytes_per_second"] == pytest.approx(
            row["requests_per_second"] * len(payload)
        )


@pytest.mark.datapipe
def test_mqtt_last_value_survives_data_pipe_clear(
    api: Api, user: Account, device: Device
) -> None:
    device.connect()
    output = "text_output"
    uuid = device.output_uuid(output)
    pipe = DataPipe(api, uuid, user.token)
    pipe.activate("last_value")
    payload = b'"new-value"'
    path = f"/unit_ios/{uuid}"

    def send_and_read() -> str | None:
        device.publish(output, payload)
        return api.call("GET", path, device.token).json()["state"]

    api.wait(
        send_and_read,
        lambda state: state == payload.decode(),
        "LastValue did not arrive over MQTT",
    )
    api.call(
        "GET",
        f"/unit_ios/get_data_pipe_data_csv/{uuid}",
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.DATAPIPE_LAST_VALUE_UNSUPPORTED,
    )
    api.call(
        "DELETE",
        f"/unit_ios/delete_data_pipe_data/{uuid}",
        user.token,
        status=HTTPStatus.NO_CONTENT,
    )
    assert (
        api.call("GET", path, user.token).json()["state"] == payload.decode()
    )
