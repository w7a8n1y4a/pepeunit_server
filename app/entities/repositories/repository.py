import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.repositories.enums import GitPlatform, RepoStatus
from app.entities.shared.json_value import JsonValue


@dataclass(kw_only=True, eq=False)
class Repo:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    icon_uuid: uuid_pkg.UUID | None = None
    platform: GitPlatform
    repository_url: str
    is_public_repository: bool = True
    cipher_credentials_private_repository: str | None = None
    releases_data: str | None = None
    local_repository_size: int = 0
    is_have_front_unit_yml: bool = False
    front_unit_yml_search: dict[str, JsonValue] | None = None
    sync_status: RepoStatus | None = None
    sync_error: str | None = None
    sync_last_datetime: datetime | None = None
    create_datetime: datetime
    last_update_datetime: datetime
    creator_uuid: uuid_pkg.UUID | None = None

    def start_sync(self, at: datetime) -> None:
        self.sync_status = RepoStatus.PROCESSING
        self.sync_error = None
        self.sync_last_datetime = at

    def finish_sync(self, error: str | None = None) -> None:
        self.sync_status = RepoStatus.ERROR if error else RepoStatus.UPDATED
        self.sync_error = error
