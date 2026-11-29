import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from fastapi import Query
from pydantic import BaseModel

from app.entities.shared.enums import OrderByDate, OrderByText
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.use_cases.shared.queries.filters import (
    UnitGroupMemberQuery,
    UnitGroupQuery,
)


class UnitGroupRead(BaseModel):
    uuid: uuid_pkg.UUID
    icon_uuid: uuid_pkg.UUID
    name: str
    create_datetime: datetime
    creator_uuid: uuid_pkg.UUID


class UnitGroupsResult(BaseModel):
    count: int
    unit_groups: list[UnitGroupRead]


class UnitGroupCreate(BaseModel):
    name: str


class UnitGroupUpdate(BaseModel):
    name: str | None = None


@dataclass
class UnitGroupFilter(BasePaginationRestMixin[UnitGroupQuery]):
    QUERY_TYPE = UnitGroupQuery

    uuids: list[uuid_pkg.UUID] | None = Query([])

    search_string: str | None = None

    unit_uuid: uuid_pkg.UUID | None = None

    order_by_group_name: OrderByText | None = OrderByText.asc
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass
class UnitGroupMemberFilter(BasePaginationRestMixin[UnitGroupMemberQuery]):
    QUERY_TYPE = UnitGroupMemberQuery

    search_string: str | None = None

    order_by_unit_name: OrderByText | None = OrderByText.asc
