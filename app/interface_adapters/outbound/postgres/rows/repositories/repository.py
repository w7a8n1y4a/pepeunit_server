import uuid as uuid_pkg
from datetime import datetime

from pydantic import JsonValue
from sqlalchemy import Column, ForeignKey
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlmodel import Field, SQLModel

from app.interface_adapters.outbound.postgres.rows.identity.icon import IconRow


class RepoRow(SQLModel, table=True):
    """Repo"""

    __tablename__ = "repo"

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
                name="repo_icon_uuid_fkey",
                ondelete="RESTRICT",
            ),
            nullable=False,
            index=True,
        )
    )

    platform: str = Field(nullable=False)
    repository_url: str = Field(nullable=False, unique=True)
    is_public_repository: bool = Field(nullable=False, default=True)
    cipher_credentials_private_repository: str = Field(nullable=True)
    releases_data: str = Field(nullable=True, default=None)
    local_repository_size: int = Field(nullable=False, default=0)

    is_have_front_unit_yml: bool = Field(default=False, nullable=False)
    front_unit_yml_search: dict[str, JsonValue] | None = Field(
        default=None, sa_column=Column(JSONB(none_as_null=True), nullable=True)
    )

    sync_status: str = Field(nullable=True)
    sync_error: str = Field(nullable=True)
    sync_last_datetime: datetime = Field(nullable=True)

    create_datetime: datetime = Field(nullable=False)
    last_update_datetime: datetime = Field(nullable=False)

    creator_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("users.uuid", ondelete="SET NULL"),
            nullable=True,
        )
    )
