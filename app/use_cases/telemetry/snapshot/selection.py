from dataclasses import replace

from app.entities.devices.protocol import ReservedInputBaseTopic
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.firmware.snapshot import (
    SnapshotCommitResult,
    SnapshotManifestFields,
    SnapshotManifestResult,
    UnitVersionSelection,
)
from app.use_cases.devices.manifest.reading import ParseRepositoryManifest
from app.use_cases.repositories.shared.location import LocalGitProject
from app.use_cases.shared.errors import GitRepoError


class SelectProcessorCommits:
    def __init__(self, *, find_firmware_commit: FindFirmwareCommit) -> None:
        self.find_firmware_commit = find_firmware_commit

    def execute(
        self, units: list[UnitVersionSelection]
    ) -> dict[str, SnapshotCommitResult]:
        commits = {}
        selected = {}
        for unit in units:
            selection = unit.firmware
            if selection.is_auto_update_unit:
                selection = replace(selection, target_commit=None)
            version = (unit.repo_uuid, selection)
            if version not in commits:
                try:
                    commit, _ = self.find_firmware_commit.execute(
                        LocalGitProject(uuid=unit.repo_uuid), selection
                    )
                except GitRepoError as error:
                    commits[version] = SnapshotCommitResult(error=str(error))
                else:
                    commits[version] = SnapshotCommitResult(commit=commit)
            selected[str(unit.unit_uuid)] = commits[version]
        return selected


class ResolveProcessorManifests:
    def __init__(
        self, *, parse_repository_manifest: ParseRepositoryManifest
    ) -> None:
        self.parse_repository_manifest = parse_repository_manifest

    def execute(self, sources: list[bytes]) -> list[SnapshotManifestResult]:
        result = []
        for content in sources:
            try:
                manifest, dictionary = self.parse_repository_manifest.execute(
                    content
                )
            except GitRepoError as error:
                result.append(SnapshotManifestResult(error=str(error)))
                continue
            result.append(
                SnapshotManifestResult(
                    manifest=SnapshotManifestFields(
                        input=manifest.input,
                        output=manifest.output,
                        reserved_inputs=[
                            name
                            for name in ReservedInputBaseTopic
                            if name in dictionary.input
                        ],
                    )
                )
            )
        return result
