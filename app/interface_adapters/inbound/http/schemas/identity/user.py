import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from fastapi import Query
from pydantic import BaseModel

from app.entities.identity.enums import UserRole, UserStatus
from app.entities.shared.enums import OrderByDate
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.use_cases.shared.queries.filters import UserQuery


class UserRead(BaseModel):
    uuid: uuid_pkg.UUID
    icon_uuid: uuid_pkg.UUID
    role: UserRole
    status: UserStatus
    login: str | None = None
    public_key: str
    hash_public_key: str
    grafana_org_name: uuid_pkg.UUID
    grafana_org_id: str | None = None
    create_datetime: datetime


class UsersResult(BaseModel):
    count: int
    users: list[UserRead]


class UserCreate(BaseModel):
    public_key: str


class UserUpdate(BaseModel):
    login: str | None = None


class AuthChallengeCreate(BaseModel):
    hash_public_key: str


class AuthChallengeRead(BaseModel):
    challenge: str


class AuthTokenCreate(BaseModel):
    challenge: str
    signature: str


class AccessToken(BaseModel):
    token: str


@dataclass
class UserFilter(BasePaginationRestMixin[UserQuery]):
    QUERY_TYPE = UserQuery

    uuids: list[uuid_pkg.UUID] | None = Query([])

    search_string: str | None = None

    role: list[str] | None = Query([item.value for item in UserRole])
    status: list[str] | None = Query([item.value for item in UserStatus])

    order_by_create_date: OrderByDate | None = OrderByDate.desc
