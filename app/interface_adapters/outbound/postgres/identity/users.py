import uuid as uuid_pkg

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, select

from app.entities.identity.enums import UserRole, UserStatus
from app.entities.identity.user import User
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.identity.user import UserRow
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_enums,
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.errors import UserError
from app.use_cases.shared.queries.filters import UserQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class UserRepository(BaseRepository[User, UserRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(UserRow, User, db)

    def create(self, obj: User) -> User:
        try:
            return super().create(obj)
        except IntegrityError as err:
            self.db.rollback()
            if err.orig.diag.constraint_name in {
                "users_public_key_key",
                "users_hash_public_key_key",
            }:
                msg = "Public key is not unique"
                raise UserError(
                    msg, code=ErrorCode.USER_PUBLIC_KEY_NOT_UNIQUE
                ) from err
            raise

    def get_user_by_hash_public_key(self, hash_public_key: str) -> User | None:
        row = self.db.exec(
            select(UserRow).where(UserRow.hash_public_key == hash_public_key)
        ).first()
        return self.to_entity(row)

    def get_user_by_telegram_id(self, telegram_chat_id: str) -> User | None:
        row = self.db.exec(
            select(UserRow).where(UserRow.telegram_chat_id == telegram_chat_id)
        ).first()
        return self.to_entity(row)

    def get_owner(self) -> User | None:
        row = self.db.exec(
            select(UserRow).where(
                UserRow.role == UserRole.OWNER.value,
                UserRow.status != UserStatus.BLOCKED.value,
            )
        ).first()
        return self.to_entity(row)

    def set_single_owner(self, user_uuid: uuid_pkg.UUID) -> User:
        self.db.execute(
            update(UserRow)
            .where(
                UserRow.role == UserRole.OWNER.value,
                UserRow.uuid != user_uuid,
            )
            .values(role=UserRole.USER.value)
        )
        result = self.db.execute(
            update(UserRow)
            .where(UserRow.uuid == user_uuid)
            .values(role=UserRole.OWNER.value)
        )
        if not result.rowcount:
            self.db.rollback()
            msg = "User does not exist"
            raise UserError(msg, code=ErrorCode.USER_NOT_FOUND)

        self.db.commit()
        self.db.expire_all()
        return self.get(user_uuid)

    def list(self, filters: UserQuery) -> tuple[int, list[User]]:
        query = select(UserRow)

        if filters.uuids:
            query = query.where(
                UserRow.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.USER)
                        for item in filters.uuids
                    ]
                )
            )

        fields = [UserRow.login, UserRow.hash_public_key]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {"role": UserRow.role, "status": UserRow.status}
        query = apply_enums(query, filters, fields)

        fields = {"order_by_create_date": UserRow.create_datetime}
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def is_valid_telegram_chat_id(
        self, telegram_chat_id: str, uuid: uuid_pkg.UUID | None = None
    ):
        uuid = str(uuid)
        user_uuid = self.db.exec(
            select(UserRow.uuid).where(
                UserRow.telegram_chat_id == telegram_chat_id
            )
        ).first()
        user_uuid = str(user_uuid) if user_uuid else user_uuid

        if (uuid is None and user_uuid) or (
            uuid and user_uuid != uuid and user_uuid is not None
        ):
            msg = "This Telegram account is already linked"
            raise UserError(msg, code=ErrorCode.USER_TELEGRAM_ALREADY_LINKED)
