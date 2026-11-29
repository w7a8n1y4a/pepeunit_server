import base64
import datetime as dt
import json
import uuid as uuid_pkg

from app.entities.devices.manifest.contract import FieldKey, PayloadCodec
from app.entities.devices.manifest.definition import ManifestRuleError
from app.entities.devices.protocol import MqttQos, ReservedInputBaseTopic
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload, NotFoundEntity
from app.use_cases.devices.io.constraints import UnitIORestrictions
from app.use_cases.devices.io.manifest import (
    ManifestFields,
    ReadSelectedManifest,
)
from app.use_cases.devices.ports.messaging import MqttPublisher
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import MqttError, UnitIOError
from app.use_cases.shared.ports.configuration import (
    InstanceAddress,
    InstanceConfiguration,
)
from app.use_cases.shared.validation.content_size import is_valid_content_size
from app.use_cases.shared.validation.values import (
    is_valid_json,
    is_valid_object,
)


class InspectInputState:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        manifest_fields: ManifestFields,
        read_selected_manifest: ReadSelectedManifest,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
        unit_io_restrictions: UnitIORestrictions,
    ) -> None:
        self.identity = identity
        self.manifest_fields = manifest_fields
        self.read_selected_manifest = read_selected_manifest
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository
        self.unit_io_restrictions = unit_io_restrictions

    def execute(
        self, uuid: uuid_pkg.UUID, state: str
    ) -> tuple[UnitIO, bytes, MqttQos]:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.unit_io_restrictions.is_valid_input_unit_io(unit_io)
        if unit_io.topic_name in ReservedInputBaseTopic:
            self.identity.authorization.check_ownership(
                unit_io, [OwnershipType.CREATOR, OwnershipType.UNIT]
            )
        else:
            self.identity.authorization.check_ownership(
                unit_io, [OwnershipType.UNIT_TO_INPUT_NODE]
            )
            self.identity.authorization.check_visibility(unit_io)
        selected_commit, manifest = self.read_selected_manifest.execute(
            unit_io.unit_uuid
        )
        field = self.manifest_fields.get_manifest_field(
            unit_io, FieldKey.INPUT, selected_commit, manifest
        )
        codec = field[FieldKey.CODEC]
        try:
            payload = (
                base64.b64decode(state, validate=True)
                if codec == PayloadCodec.RAW
                else state.encode("utf-8")
            )
        except ValueError as error:
            msg = (
                "Input state must be valid Base64"
                if codec == PayloadCodec.RAW
                else "Input state must be valid UTF-8"
            )
            raise UnitIOError(
                msg, code=ErrorCode.UNIT_IO_STATE_INVALID
            ) from error
        max_payload_bytes = self.runtime.get().pu_mqtt_max_payload_size * 1024
        is_valid_content_size(
            payload,
            max_payload_bytes,
            code=ErrorCode.MQTT_PAYLOAD_TOO_LARGE,
            message=f"Input payload exceeds {max_payload_bytes} bytes",
            error_type=MqttError,
        )
        value = payload if codec == PayloadCodec.RAW else state
        if codec == PayloadCodec.JSON:
            try:
                value = is_valid_json(state, JsonPayload.UNIT_IO_STATE)
                json.dumps(value, allow_nan=False, ensure_ascii=False).encode(
                    "utf-8"
                )
            except (ValueError, RecursionError) as error:
                msg = "Input state must contain finite UTF-8 JSON values"
                raise UnitIOError(
                    msg, code=ErrorCode.UNIT_IO_STATE_JSON_INVALID
                ) from error
        elif codec == PayloadCodec.UTF8 and "\x00" in state:
            msg = "Input state cannot store a NUL character"
            raise UnitIOError(msg, code=ErrorCode.UNIT_IO_STATE_INVALID)
        try:
            manifest.validate_literal(
                field, value, (FieldKey.INPUT, unit_io.topic_name)
            )
        except ManifestRuleError as error:
            raise UnitIOError(
                str(error), code=ErrorCode.UNIT_IO_STATE_INVALID
            ) from error
        return (unit_io, payload, MqttQos(field[FieldKey.QOS]))


class SendInputState:
    def __init__(
        self,
        *,
        environment: InstanceAddress,
        inspect_input_state: InspectInputState,
        mqtt_publisher: MqttPublisher,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.environment = environment
        self.inspect_input_state = inspect_input_state
        self.mqtt_publisher = mqtt_publisher
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID, state: str) -> UnitIO:
        unit_io, payload, qos = self.inspect_input_state.execute(uuid, state)
        self.mqtt_publisher.publish(
            UnitIO.topic_for(self.environment.pu_domain, unit_io.uuid),
            payload,
            qos,
        )
        unit_io.state = state
        unit_io.last_update_datetime = dt.datetime.now(dt.UTC)
        return self.unit_io_repository.update(uuid, unit_io)
