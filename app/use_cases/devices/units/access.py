import uuid as uuid_pkg

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.protocol import MqttQos
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import AgentBackend, AgentUnit
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity, UuidEntity
from app.use_cases.devices.environment.manifest import ReadOwnedUnitManifest
from app.use_cases.devices.io.results import UnitTopic, UnitTopics
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.tokens import AgentTokens
from app.use_cases.shared.errors import MqttError, NoAccessError, UnitIOError
from app.use_cases.shared.ports.configuration import FirmwareEnvironment
from app.use_cases.shared.validation.values import (
    is_valid_object,
    is_valid_uuid,
)


class AuthorizeMqttTopic:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        environment: FirmwareEnvironment,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.environment = environment
        self.unit_io_repository = unit_io_repository

    def execute(self, topic: str, *, is_subscribe: bool) -> None:
        self.identity.authorization.check_access(
            [AgentType.BACKEND, AgentType.UNIT]
        )
        agent = self.identity.current_agent
        is_backend = isinstance(agent, AgentBackend)
        domain, separator, address = topic.partition("/")
        if domain != self.environment.pu_domain or (
            is_backend and agent.name != domain
        ):
            msg = "MQTT topic belongs to another instance"
            raise MqttError(msg, code=ErrorCode.MQTT_TOPIC_DOMAIN)
        if not separator or not address or "/" in address:
            msg = "MQTT topic must contain exactly two levels"
            raise MqttError(msg, code=ErrorCode.MQTT_TOPIC_STRUCT)
        if is_backend and address == "+" and is_subscribe:
            return
        io_uuid = is_valid_uuid(address, UuidEntity.UNIT_IO)
        if address != str(io_uuid):
            msg = "MQTT topic must contain a canonical UnitIO UUID"
            raise MqttError(msg, code=ErrorCode.MQTT_TOPIC_STRUCT)
        unit_io = self.unit_io_repository.get(io_uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        if isinstance(agent, AgentUnit) and unit_io.unit_uuid != agent.uuid:
            msg = "MQTT topic belongs to another Unit"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_DOCKED_UNIT_ONLY)
        allowed_direction = (
            UnitIOTypeEnum.INPUT
            if is_backend or is_subscribe
            else UnitIOTypeEnum.OUTPUT
        )
        if unit_io.type != allowed_direction or (is_backend and is_subscribe):
            msg = "MQTT action is forbidden for this topic"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_TOPIC_DESTINATION_INVALID
            )


class IssueUnitToken:
    def __init__(
        self, *, tokens: AgentTokens, unit_repository: UnitStore
    ) -> None:
        self.tokens = tokens
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        return self.tokens.issue(AgentUnit.from_unit(unit))


class ListUnitTopics:
    def __init__(
        self,
        *,
        environment: FirmwareEnvironment,
        read_owned_unit_manifest: ReadOwnedUnitManifest,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.environment = environment
        self.read_owned_unit_manifest = read_owned_unit_manifest
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID) -> UnitTopics:
        unit, selected_commit, manifest, _ = (
            self.read_owned_unit_manifest.execute(uuid)
        )
        io_uuids = self.unit_io_repository.get_topic_uuids(unit.uuid)
        topics = UnitTopics()
        for direction, declarations, entries in (
            (UnitIOTypeEnum.INPUT, manifest.input, topics.input),
            (UnitIOTypeEnum.OUTPUT, manifest.output, topics.output),
        ):
            for name, field in declarations.items():
                io_uuid = io_uuids.get((direction, name))
                if io_uuid is None:
                    msg = f"UnitIO {direction.value} {name!r} is missing for commit {selected_commit}"
                    raise UnitIOError(msg, code=ErrorCode.UNIT_IO_NOT_FOUND)
                entries[name] = UnitTopic(
                    topic=UnitIO.topic_for(
                        self.environment.pu_domain, io_uuid
                    ),
                    qos=MqttQos(field[FieldKey.QOS]),
                )
        return topics
