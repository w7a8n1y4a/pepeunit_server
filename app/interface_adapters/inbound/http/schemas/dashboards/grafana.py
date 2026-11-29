import datetime as dt
import re
import uuid as uuid_pkg
from dataclasses import dataclass
from enum import StrEnum
from typing import ClassVar

from pydantic import BaseModel, field_validator

from app.entities.dashboards.enums import (
    DashboardPanelTypeEnum,
    DashboardStatus,
    DatasourceFormat,
)
from app.entities.shared.enums import OrderByDate
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.interface_adapters.inbound.http.schemas.devices.io_views import (
    UnitIORead,
)
from app.interface_adapters.shared.grafana import GrafanaUserRole
from app.use_cases.dashboards.shared.results import DatasourceSample
from app.use_cases.shared.queries.filters import (
    DashboardPanelQuery,
    DashboardQuery,
    DatasourceQuery,
)


@dataclass
class DatasourceFilter(BasePaginationRestMixin[DatasourceQuery]):
    QUERY_TYPE = DatasourceQuery

    format: DatasourceFormat

    start_agg_datetime: dt.datetime | None = None
    end_agg_datetime: dt.datetime | None = None

    start_create_datetime: dt.datetime | None = None
    end_create_datetime: dt.datetime | None = None

    relative_time: str | None = None

    order_by_create_date: OrderByDate | None = OrderByDate.desc


class DatasourceTimeSeriesData(BaseModel):
    MILLISECONDS_PER_SECOND: ClassVar[int] = 1_000

    time: int
    value: str | float | dict

    @classmethod
    def from_sample(cls, sample: DatasourceSample) -> DatasourceTimeSeriesData:
        return cls(
            time=int(sample.time.timestamp() * cls.MILLISECONDS_PER_SECOND),
            value=sample.value,
        )


@dataclass
class DashboardFilter(BasePaginationRestMixin[DashboardQuery]):
    QUERY_TYPE = DashboardQuery

    search_string: str | None = None

    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass
class DashboardPanelFilter(BasePaginationRestMixin[DashboardPanelQuery]):
    QUERY_TYPE = DashboardPanelQuery

    dashboard_uuid: uuid_pkg.UUID | None = None

    search_string: str | None = None

    order_by_create_date: OrderByDate | None = OrderByDate.desc


class DashboardCreate(BaseModel):
    name: str


class DashboardPanelCreate(BaseModel):
    dashboard_uuid: uuid_pkg.UUID

    title: str
    type: DashboardPanelTypeEnum


class LinkUnitIOToPanel(BaseModel):
    unit_io_uuid: uuid_pkg.UUID
    dashboard_panels_uuid: uuid_pkg.UUID
    is_last_data: bool
    is_forced_to_json: bool


class DashboardRead(BaseModel):
    uuid: uuid_pkg.UUID
    grafana_uuid: uuid_pkg.UUID

    name: str
    create_datetime: dt.datetime

    dashboard_url: str | None = None
    inc_last_version: int | None = None

    sync_status: DashboardStatus | None = None
    sync_error: str | None = None
    sync_last_datetime: dt.datetime | None = None

    creator_uuid: uuid_pkg.UUID


class DashboardsResult(BaseModel):
    count: int
    dashboards: list[DashboardRead]


class UnitIOForPanel(BaseModel):
    unit_io: UnitIORead
    is_last_data: bool
    is_forced_to_json: bool
    unit_with_unit_io_name: str


class DashboardPanelRead(BaseModel):
    uuid: uuid_pkg.UUID

    type: DashboardPanelTypeEnum

    title: str
    create_datetime: dt.datetime

    creator_uuid: uuid_pkg.UUID
    dashboard_uuid: uuid_pkg.UUID

    unit_ios_for_panel: list[UnitIOForPanel]


class DashboardPanelsResult(BaseModel):
    count: int
    panels: list[DashboardPanelRead]


class GrafanaLoginTicketCreate(BaseModel):
    root_path: ClassVar[str] = "/grafana/"
    path_pattern: ClassVar[re.Pattern[str]] = re.compile(
        r"^/grafana/[A-Za-z0-9\-._~%/?=&:,+@!$*;]*$"
    )

    path: str | None = None

    @field_validator("path")
    @classmethod
    def path_stays_in_grafana(cls, value: str | None) -> str | None:
        if not value:
            return None
        path = value.split("?", 1)[0]
        if (
            not cls.path_pattern.fullmatch(value)
            or "//" in path
            or ".." in path.split("/")
        ):
            msg = f"path must stay under {cls.root_path}"
            raise ValueError(msg)
        return value


class GrafanaLoginTicketRead(BaseModel):
    ticket: str
    expires_in: int


class GrafanaAuthorizationQuery(BaseModel):
    client_id: str
    redirect_uri: str
    scope: str
    state: str
    nonce: str | None = None


class GrafanaTokenType(StrEnum):
    BEARER = "Bearer"


class GrafanaAccessTokenRead(BaseModel):
    access_token: str
    token_type: GrafanaTokenType = GrafanaTokenType.BEARER
    expires_in: int


class GrafanaProfileRead(BaseModel):
    sub: uuid_pkg.UUID
    name: str
    email: str
    role: GrafanaUserRole = GrafanaUserRole.EDITOR
    organization: str


class GrafanaOAuthError(StrEnum):
    INVALID_REQUEST = "invalid_request"
    INVALID_GRANT = "invalid_grant"
    INVALID_TOKEN = "invalid_token"


class GrafanaOAuthErrorRead(BaseModel):
    error: GrafanaOAuthError
