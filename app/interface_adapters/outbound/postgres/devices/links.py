import uuid as uuid_pkg

from sqlalchemy import and_, or_
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import Exists
from sqlmodel import Session, func, select

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.link import Link
from app.entities.devices.protocol import ReservedInputBaseTopic
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.devices.link import LinkRow
from app.interface_adapters.outbound.postgres.rows.devices.unit_io import (
    UnitIORow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.validation.values import is_valid_uuid


class LinkRepository(BaseRepository[Link, LinkRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(LinkRow, Link, db)

    @staticmethod
    def target_of_owned_output(
        input_node: type[UnitIO],
        unit_uuid: uuid_pkg.UUID,
        output_uuid: uuid_pkg.UUID | None = None,
    ) -> Exists:
        output = aliased(UnitIORow)
        links = (
            select(LinkRow.uuid)
            .join(output, output.uuid == LinkRow.output_uuid)
            .where(
                LinkRow.input_uuid == input_node.uuid,
                input_node.type == UnitIOTypeEnum.INPUT,
                output.type == UnitIOTypeEnum.OUTPUT,
                output.unit_uuid == unit_uuid,
                LinkRepository.input_allows_link(input_node),
            )
        )
        if output_uuid is not None:
            links = links.where(LinkRow.output_uuid == output_uuid)
        return links.correlate_except(LinkRow, output).exists()

    @staticmethod
    def input_allows_link(input_node: type[UnitIO]) -> ColumnElement[bool]:
        return or_(
            input_node.topic_name.not_in(tuple(ReservedInputBaseTopic)),
            input_node.creator_uuid == LinkRow.creator_uuid,
        )

    def get_by_nodes(self, unit_ios: list[UnitIO]) -> list[Link]:
        uuids = [unit_io.uuid for unit_io in unit_ios]

        statement = select(LinkRow).where(
            or_(
                LinkRow.input_uuid.in_(uuids),
                LinkRow.output_uuid.in_(uuids),
            )
        )
        return [self.to_entity(row) for row in self.db.exec(statement)]

    def get_by_two_uuid(
        self, input_uuid: uuid_pkg.UUID, output_uuid: uuid_pkg.UUID
    ) -> Link | None:
        statement = (
            select(LinkRow)
            .where(
                LinkRow.input_uuid
                == is_valid_uuid(input_uuid, UuidEntity.UNIT_IO_INPUT),
                LinkRow.output_uuid
                == is_valid_uuid(output_uuid, UuidEntity.UNIT_IO_OUTPUT),
            )
            .limit(1)
        )
        return self.to_entity(self.db.exec(statement).first())

    def check(self, link: Link) -> bool:
        statement = (
            select(LinkRow.uuid)
            .where(
                LinkRow.input_uuid == link.input_uuid,
                LinkRow.output_uuid == link.output_uuid,
            )
            .limit(1)
        )
        return self.db.exec(statement).first() is not None

    def count_by_input_node(self, input_uuid: uuid_pkg.UUID) -> int:
        """Count the number of links connected to an input node"""
        return self.db.exec(
            select(func.count())
            .select_from(LinkRow)
            .where(
                LinkRow.input_uuid
                == is_valid_uuid(input_uuid, UuidEntity.UNIT_IO_INPUT)
            )
        ).one()

    def count_by_output_node(self, output_uuid: uuid_pkg.UUID) -> int:
        """Count the number of links connected from an output node"""
        return self.db.exec(
            select(func.count())
            .select_from(LinkRow)
            .where(
                LinkRow.output_uuid
                == is_valid_uuid(output_uuid, UuidEntity.UNIT_IO_OUTPUT)
            )
        ).one()

    def get_public_count(self) -> int:
        input_node = aliased(UnitIORow)
        output_node = aliased(UnitIORow)
        return self.db.exec(
            select(func.count())
            .select_from(LinkRow)
            .join(
                input_node,
                LinkRow.input_uuid == input_node.uuid,
            )
            .join(
                output_node,
                LinkRow.output_uuid == output_node.uuid,
            )
            .where(
                and_(
                    input_node.visibility_level
                    == VisibilityLevel.PUBLIC.value,
                    output_node.visibility_level
                    == VisibilityLevel.PUBLIC.value,
                )
            )
        ).one()
