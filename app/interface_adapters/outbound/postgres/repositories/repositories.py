import uuid as uuid_pkg
from dataclasses import fields as dataclass_fields

from sqlalchemy import func
from sqlmodel import Session, select

from app.entities.devices.manifest.definition import ManifestSearch
from app.entities.repositories.enums import GitPlatform
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.devices.unit import UnitRow
from app.interface_adapters.outbound.postgres.rows.repositories.repository import (
    RepoRow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.errors import RepoError
from app.use_cases.shared.queries.filters import RepoQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class RepoRepository(BaseRepository[Repo, RepoRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(RepoRow, Repo, db)

    def get_by_url(self, repo: Repo) -> Repo | None:
        row = (
            self.db.query(RepoRow)
            .filter(RepoRow.repository_url == repo.repository_url)
            .first()
        )
        return self.to_entity(row)

    def list(self, filters: RepoQuery) -> tuple[int, list[tuple[Repo, int]]]:
        query = self.db.query(RepoRow)

        if filters.uuids:
            query = query.filter(
                RepoRow.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.REPO)
                        for item in filters.uuids
                    ]
                )
            )

        if filters.creator_uuid:
            query = query.filter(
                RepoRow.creator_uuid
                == is_valid_uuid(filters.creator_uuid, UuidEntity.USER)
            )

        if filters.is_public_repository is not None:
            query = query.filter(
                RepoRow.is_public_repository == filters.is_public_repository
            )

        if filters.is_have_front_unit_yml is not None:
            query = query.filter(
                RepoRow.is_have_front_unit_yml
                == filters.is_have_front_unit_yml
            )

        fields = [
            RepoRow.repository_url,
            *(
                RepoRow.front_unit_yml_search[field.name].astext
                for field in dataclass_fields(ManifestSearch)
            ),
        ]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {
            "order_by_create_date": RepoRow.create_datetime,
            "order_by_last_update": RepoRow.last_update_datetime,
            "order_by_repository_url": RepoRow.repository_url,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(query, filters)
        return count, [
            (self.to_entity(repo), int(child_unit_count))
            for repo, child_unit_count in query.add_columns(
                self.child_unit_count()
            ).all()
        ]

    def get_with_child_unit_count(
        self, repo_uuid: uuid_pkg.UUID
    ) -> tuple[Repo, int] | None:
        result = (
            self.db.query(RepoRow, self.child_unit_count())
            .filter(RepoRow.uuid == repo_uuid)
            .first()
        )
        if result is None:
            return None
        repo, child_unit_count = result
        return self.to_entity(repo), int(child_unit_count)

    @staticmethod
    def child_unit_count():
        return (
            select(func.count(UnitRow.uuid))
            .where(UnitRow.repo_uuid == RepoRow.uuid)
            .scalar_subquery()
        )

    def is_unique_url(self, url: str) -> None:
        repo = (
            self.db.query(RepoRow)
            .filter(RepoRow.repository_url == url)
            .first()
        )

        if repo:
            msg = f'Url "{url}" is exist'
            raise RepoError(msg, code=ErrorCode.REPO_URL_EXISTS)

    @staticmethod
    def is_private_repository(repo: Repo):
        if repo.is_public_repository:
            msg = "Is public repo"
            raise RepoError(msg, code=ErrorCode.REPO_IS_PUBLIC)

    @staticmethod
    def is_valid_platform(repo: Repo):
        if repo.platform not in list(GitPlatform):
            msg = "Platform {} is not supported - available: {}".format(
                repo.platform, ", ".join(list(GitPlatform))
            )
            raise RepoError(msg, code=ErrorCode.REPO_PLATFORM_UNSUPPORTED)
