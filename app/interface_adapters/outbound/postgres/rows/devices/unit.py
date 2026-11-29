import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import Column, ForeignKey, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel

from app.entities.shared.enums import VisibilityLevel
from app.interface_adapters.outbound.postgres.rows.identity.icon import IconRow


class UnitRow(SQLModel, table=True):
    """
    Representation of a physical device
    """

    __tablename__ = "units"
    __table_args__ = (
        UniqueConstraint(
            "creator_uuid",
            "name",
            name="units_creator_name_key",
        ),
    )

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    icon_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey(
                IconRow.__table__.c.uuid,
                name="units_icon_uuid_fkey",
                ondelete="RESTRICT",
            ),
            nullable=False,
            index=True,
        )
    )

    visibility_level: str = Field(
        nullable=False, default=VisibilityLevel.PUBLIC
    )

    name: str = Field(nullable=False)
    create_datetime: datetime = Field(nullable=False)

    is_auto_update_unit: bool = Field(nullable=False, default=True)

    is_compilable_unit: bool = Field(nullable=False, default=False)

    is_only_tag_update: bool = Field(nullable=False, default=True)

    target_firmware_platform: str = Field(nullable=True, default=None)

    target_branch: str = Field(nullable=False)
    target_commit: str | None = Field(default=None, nullable=True)

    last_update_datetime: datetime = Field(nullable=False)

    unit_state_dict: str = Field(nullable=True)
    current_commit_version: str = Field(nullable=True)
    cipher_env_dict: str = Field(nullable=True)
    cipher_state_storage: str = Field(nullable=True)

    firmware_update_status: str = Field(nullable=True)
    firmware_update_error: str = Field(nullable=True)
    last_firmware_update_datetime: datetime = Field(nullable=True)

    creator_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True), ForeignKey("users.uuid", ondelete="CASCADE")
        )
    )
    repo_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("repo.uuid", ondelete="CASCADE"),
            nullable=False,
            index=True,
        )
    )
