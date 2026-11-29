from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload, NotFoundEntity
from app.use_cases.shared.errors import GitRepoError
from app.use_cases.shared.validation.values import (
    is_valid_json,
    is_valid_object,
)


class ReleaseAssets:
    @staticmethod
    def find(
        repo: Repo,
        selected_tag: str | None,
        firmware_platform: str | None,
    ) -> tuple[str, str]:
        is_valid_object(repo.releases_data, NotFoundEntity.RELEASES)
        releases = is_valid_json(
            repo.releases_data, JsonPayload.RELEASES_FOR_COMPILE_REPO_TITLE
        )
        release_platforms = releases.get(selected_tag)

        if not release_platforms:
            msg = "Release tag has no platforms"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_TAG_NO_PLATFORMS)

        asset = next(
            (
                (name, link)
                for name, link in release_platforms
                if name == firmware_platform
            ),
            None,
        )
        if asset is None:
            available = [item[0] for item in release_platforms]
            msg = f"Platform {firmware_platform} not found, available: {available}"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_PLATFORM_NOT_FOUND)
        return asset
