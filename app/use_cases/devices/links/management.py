import uuid as uuid_pkg

from app.entities.devices.link import Link
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.links.endpoints import (
    CompareLinkContracts,
    ReadLinkEndpoints,
)
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import LinkStore, UnitIOStore
from app.use_cases.devices.units.commands import LinkEndpoints
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import UnitIOError
from app.use_cases.shared.queries.filters import UnitIOQuery
from app.use_cases.shared.validation.values import is_valid_object


class CreateLink:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        compare_link_contracts: CompareLinkContracts,
        link_repository: LinkStore,
        notifier: MessageProcessorNotifier,
        read_link_endpoints: ReadLinkEndpoints,
    ) -> None:
        self.identity = identity
        self.compare_link_contracts = compare_link_contracts
        self.link_repository = link_repository
        self.notifier = notifier
        self.read_link_endpoints = read_link_endpoints

    def execute(self, data: LinkEndpoints) -> Link:
        output_node, input_node = self.read_link_endpoints.execute(data)
        current_input_connections = self.link_repository.count_by_input_node(
            input_node.uuid
        )
        if current_input_connections >= input_node.max_connections:
            msg = f"Maximum number of incoming connections ({input_node.max_connections}) reached for input node {input_node.uuid}"
            raise UnitIOError(
                msg, code=ErrorCode.UNIT_IO_INPUT_CONNECTION_LIMIT
            )
        current_output_connections = self.link_repository.count_by_output_node(
            output_node.uuid
        )
        if current_output_connections >= output_node.max_connections:
            msg = f"Maximum number of outgoing connections ({output_node.max_connections}) reached for output node {output_node.uuid}"
            raise UnitIOError(
                msg, code=ErrorCode.UNIT_IO_OUTPUT_CONNECTION_LIMIT
            )
        new_link = Link(
            output_uuid=output_node.uuid,
            input_uuid=input_node.uuid,
            creator_uuid=self.identity.current_agent.uuid,
        )
        if self.link_repository.check(new_link):
            msg = "Link exist"
            raise UnitIOError(msg, code=ErrorCode.LINK_EXISTS)
        compatibility = self.compare_link_contracts.execute(
            output_node, input_node
        )
        if compatibility.issue is not None:
            path = ".".join(compatibility.path) or "$"
            msg = f"Output and Input are incompatible at {path} ({compatibility.issue.value})"
            raise UnitIOError(msg, code=ErrorCode.LINK_INCOMPATIBLE)
        link = self.link_repository.create(new_link)
        self.notifier.reload()
        return link


class ListLinks:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        link_repository: LinkStore,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.link_repository = link_repository
        self.unit_io_repository = unit_io_repository

    def execute(self, unit_uuid: uuid_pkg.UUID) -> tuple[int, list[Link]]:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER]
        )
        count, unit_ios = self.unit_io_repository.list(
            filters=UnitIOQuery(unit_uuid=unit_uuid),
            viewer=self.identity.current_agent,
        )
        return (count, self.link_repository.get_by_nodes(unit_ios))


class RemoveLink:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        link_repository: LinkStore,
        notifier: MessageProcessorNotifier,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.link_repository = link_repository
        self.notifier = notifier
        self.unit_io_repository = unit_io_repository

    def execute(
        self, input_uuid: uuid_pkg.UUID, output_uuid: uuid_pkg.UUID
    ) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        link = self.link_repository.get_by_two_uuid(input_uuid, output_uuid)
        is_valid_object(link, NotFoundEntity.LINK)
        input_node = self.unit_io_repository.get(link.input_uuid)
        is_valid_object(input_node, NotFoundEntity.UNIT_IO)
        output_node = self.unit_io_repository.get(link.output_uuid)
        is_valid_object(output_node, NotFoundEntity.UNIT_IO)
        if link.creator_uuid != self.identity.current_agent.uuid:
            self.identity.authorization.check_ownership(
                input_node, [OwnershipType.CREATOR]
            )
        else:
            self.identity.authorization.check_ownership(
                link, [OwnershipType.CREATOR]
            )
        self.link_repository.delete(link.uuid)
        self.notifier.reload()
