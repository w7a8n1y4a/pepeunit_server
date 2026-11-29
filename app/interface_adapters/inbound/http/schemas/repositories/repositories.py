import uuid as uuid_pkg
from dataclasses import asdict, dataclass
from datetime import datetime

from fastapi import Query
from fastapi_filter.contrib.sqlalchemy import Filter
from pydantic import BaseModel, Field

from app.entities.repositories.enums import (
    CredentialStatus,
    GitPlatform,
    RepoStatus,
)
from app.entities.shared.enums import OrderByDate, OrderByText
from app.entities.shared.error_codes import ErrorCode
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.interface_adapters.shared.manifest import ManifestSearch
from app.use_cases.repositories.shared.results import RepositoryDetails
from app.use_cases.shared.errors import ValidationError
from app.use_cases.shared.queries.filters import CommitQuery, RepoQuery


class Credentials(BaseModel):
    username: str
    pat_token: str


class OneRepoCredentials(BaseModel):
    credentials: Credentials
    status: CredentialStatus


class RepoCreate(BaseModel):
    platform: GitPlatform
    repository_url: str

    is_public_repository: bool
    credentials: Credentials | None = None


class RepoRead(BaseModel):
    uuid: uuid_pkg.UUID
    icon_uuid: uuid_pkg.UUID

    platform: GitPlatform
    repository_url: str

    is_public_repository: bool
    releases_data: str | None = None

    local_repository_size: int

    is_have_front_unit_yml: bool = False
    front_unit_yml_search: ManifestSearch | None = None

    sync_status: RepoStatus | None = None
    sync_error: str | None = None
    sync_last_datetime: datetime | None = None

    create_datetime: datetime
    last_update_datetime: datetime

    creator_uuid: uuid_pkg.UUID | None = None
    child_unit_count: int

    branches: list[str]

    @classmethod
    def from_details(cls, details: RepositoryDetails) -> RepoRead:
        return cls(
            **asdict(details.repository),
            branches=details.branches,
            child_unit_count=details.child_unit_count,
        )


class ReposResult(BaseModel):
    count: int
    repos: list[RepoRead]


@dataclass
class RepoFilter(BasePaginationRestMixin[RepoQuery]):
    QUERY_TYPE = RepoQuery

    uuids: list[uuid_pkg.UUID] | None = Query([])

    creator_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None

    is_public_repository: bool | None = None
    is_have_front_unit_yml: bool | None = None

    order_by_create_date: OrderByDate | None = OrderByDate.desc
    order_by_last_update: OrderByDate | None = OrderByDate.desc
    order_by_repository_url: OrderByText | None = None


class PlatformRead(BaseModel):
    name: str
    link: str


class CommitRead(BaseModel):
    commit: str
    summary: str
    tag: str | None = None


class CommitsResult(BaseModel):
    count: int
    commits: list[CommitRead]


class CommitFilter(Filter):
    repo_branch: str
    only_tag: bool = False
    search_string: str | None = None

    offset: int = Field(default=0, ge=0)
    limit: int | None = Field(default=None, ge=0, le=500)

    def to_query(self, maximum: int) -> CommitQuery:
        limit = maximum if self.limit is None else self.limit
        if limit > maximum:
            msg = f"limit must be <= {maximum}"
            raise ValidationError(
                msg, code=ErrorCode.PAGINATION_LIMIT_TOO_LARGE
            )
        return CommitQuery(**self.model_dump(exclude={"limit"}), limit=limit)
