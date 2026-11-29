from pathlib import Path

from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.inbound.processor.protocol import (
    MessageProcessorProtocol,
)
from app.interface_adapters.outbound.documents.yaml.unit_manifest import (
    UnitManifestRepository,
)
from app.interface_adapters.outbound.git.hosting import GitPlatformClients
from app.interface_adapters.outbound.git.worktree import GitRepoRepository
from app.interface_adapters.outbound.security.credential_vault import (
    EncryptedRepositoryCredentialVault,
)
from app.interface_adapters.outbound.security.text_cipher import AesGcmCipher
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.manifest.preparation import ManifestUpload
from app.use_cases.devices.manifest.reading import ParseRepositoryManifest
from app.use_cases.telemetry.snapshot.selection import (
    ResolveProcessorManifests,
    SelectProcessorCommits,
)


class MessageProcessorComposition:
    @staticmethod
    def build() -> MessageProcessorProtocol:
        git = GitRepoRepository(
            EncryptedRepositoryCredentialVault(
                AesGcmCipher(settings.pu_encrypt_key, runtime)
            ),
            GitPlatformClients(runtime, runtime.http_timeout),
            cache_directory=Path(settings.pu_save_repo_path),
            runtime=runtime,
            local_only=True,
        )
        manifests = ParseRepositoryManifest(
            manifest_upload=ManifestUpload(
                unit_manifest_repository=UnitManifestRepository()
            )
        )
        return MessageProcessorProtocol(
            select_commits=SelectProcessorCommits(
                find_firmware_commit=FindFirmwareCommit(git)
            ),
            resolve_manifests=ResolveProcessorManifests(
                parse_repository_manifest=manifests
            ),
        )
