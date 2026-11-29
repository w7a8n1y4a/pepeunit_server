import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import Column, ForeignKey, Index, literal_column
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel

from app.interface_adapters.outbound.postgres.rows.identity.icon import IconRow


class UserRow(SQLModel, table=True):
    """Instance user"""

    __tablename__ = "users"
    __table_args__ = (
        Index(
            "users_public_key_key",
            literal_column("md5(public_key::text)"),
            unique=True,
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
                name="users_icon_uuid_fkey",
                ondelete="RESTRICT",
            ),
            nullable=False,
            index=True,
        )
    )

    role: str = Field(nullable=False)
    status: str = Field(nullable=False)

    login: str | None = Field(default=None, nullable=True)
    telegram_chat_id: str = Field(nullable=True, unique=True)
    public_key: str = Field(nullable=False, max_length=4096)
    hash_public_key: str = Field(nullable=False, unique=True, max_length=64)

    grafana_org_name: uuid_pkg.UUID = Field(
        nullable=False, default_factory=uuid_pkg.uuid4
    )
    grafana_org_id: str = Field(nullable=True)

    create_datetime: datetime = Field(nullable=False)
