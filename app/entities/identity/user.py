import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.identity.enums import UserRole, UserStatus


@dataclass(kw_only=True, eq=False)
class User:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    icon_uuid: uuid_pkg.UUID | None = None
    role: UserRole
    status: UserStatus
    login: str | None = None
    telegram_chat_id: str | None = None
    public_key: str
    hash_public_key: str
    grafana_org_name: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    grafana_org_id: str | None = None
    create_datetime: datetime

    @property
    def telegram_private_chat_id(self) -> int | None:
        chat_id = self.telegram_chat_id
        if not chat_id or not chat_id.isascii() or not chat_id.isdecimal():
            return None
        return int(chat_id) or None
