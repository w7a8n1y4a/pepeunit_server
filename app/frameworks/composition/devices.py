from collections.abc import Callable
from pathlib import Path

from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.interface_adapters.outbound.filesystem.firmware_archives import (
    LocalFirmwareArchives,
)
from app.interface_adapters.outbound.filesystem.unit_log_export import (
    LocalUnitLogExport,
)
from app.interface_adapters.outbound.measurement.ucum import UCUMUnits
from app.interface_adapters.outbound.postgres.shared.transaction import (
    PostgresUnitOfWork,
)
from app.use_cases.devices.commands.delivery import (
    ListUnitCommands,
    SendUnitCommand,
)
from app.use_cases.devices.environment.access import (
    MeasureUnitEnvironment,
    ReadUnitEnvironment,
    ResetUnitEnvironment,
    SaveUnitEnvironment,
)
from app.use_cases.devices.environment.assembly import UnitEnvironment
from app.use_cases.devices.environment.manifest import ReadOwnedUnitManifest
from app.use_cases.devices.firmware.batch import (
    ScheduleFleetUpdate,
    UpdateUnitFleet,
)
from app.use_cases.devices.firmware.change import ChangeFirmware
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.firmware.downloads import DownloadFirmware
from app.use_cases.devices.firmware.installation import (
    PrepareFirmwareChange,
    SendFirmwareUpdate,
)
from app.use_cases.devices.firmware.preview import PreviewFirmwareChange
from app.use_cases.devices.firmware.selection import (
    ReadFirmwareVersion,
    ResolveFirmware,
)
from app.use_cases.devices.groups.management import (
    ChangeUnitGroup,
    CreateUnitGroup,
    ListUnitGroups,
    ReadUnitGroup,
    RemoveUnitGroup,
)
from app.use_cases.devices.groups.membership import (
    AddGroupUnit,
    ListGroupUnits,
    RemoveGroupUnit,
)
from app.use_cases.devices.groups.names import UnitGroupNames
from app.use_cases.devices.io.constraints import UnitIORestrictions
from app.use_cases.devices.io.input import InspectInputState, SendInputState
from app.use_cases.devices.io.management import (
    ChangeUnitIOSettings,
    ListUnitIOs,
    ReadUnitIO,
    StoreUnitIOState,
)
from app.use_cases.devices.io.manifest import (
    ManifestFields,
    ReadSelectedManifest,
)
from app.use_cases.devices.io.synchronization import SynchronizeUnitIO
from app.use_cases.devices.links.endpoints import (
    CompareLinkContracts,
    ReadLinkEndpoints,
)
from app.use_cases.devices.links.management import (
    CreateLink,
    ListLinks,
    RemoveLink,
)
from app.use_cases.devices.links.validation import CheckLinkCompatibility
from app.use_cases.devices.manifest.preparation import (
    ManifestUpload,
    PrepareManifestReadme,
    PreviewManifest,
)
from app.use_cases.devices.manifest.reading import (
    ParseRepositoryManifest,
    ReadCommittedManifest,
)
from app.use_cases.devices.units.access import (
    AuthorizeMqttTopic,
    IssueUnitToken,
    ListUnitTopics,
)
from app.use_cases.devices.units.history import (
    ClearUnitHistory,
    ExportUnitLogs,
    ListUnitLogs,
)
from app.use_cases.devices.units.management import (
    CreateUnit,
    ListUnits,
    ReadUnit,
    RemoveUnit,
)
from app.use_cases.devices.units.names import UnitNames
from app.use_cases.devices.units.state import (
    ReadUnitStateStorage,
    StoreUnitState,
)
from app.use_cases.operations.tasks.scheduling import StartOperation


class DevicesComposition:
    def devices_factories(self) -> dict[type, Callable[[], object]]:
        return {
            CreateUnit: self.make_create_unit,
            ReadUnit: self.make_read_unit,
            ListUnits: self.make_list_units,
            RemoveUnit: self.make_remove_unit,
            AuthorizeMqttTopic: self.make_authorize_mqtt_topic,
            IssueUnitToken: self.make_issue_unit_token,
            ListUnitTopics: self.make_list_unit_topics,
            ReadUnitStateStorage: self.make_read_unit_state_storage,
            StoreUnitState: self.make_store_unit_state,
            ListUnitLogs: self.make_list_unit_logs,
            ExportUnitLogs: self.make_export_unit_logs,
            ClearUnitHistory: self.make_clear_unit_history,
            UnitNames: self.make_unit_names,
            ChangeFirmware: self.make_change_firmware,
            FindFirmwareCommit: self.make_find_firmware_commit,
            PreviewFirmwareChange: self.make_preview_firmware_change,
            ResolveFirmware: self.make_resolve_firmware,
            ReadFirmwareVersion: self.make_read_firmware_version,
            PrepareFirmwareChange: self.make_prepare_firmware_change,
            SendFirmwareUpdate: self.make_send_firmware_update,
            UpdateUnitFleet: self.make_update_unit_fleet,
            ScheduleFleetUpdate: self.make_schedule_fleet_update,
            DownloadFirmware: self.make_download_firmware,
            ReadUnitEnvironment: self.make_read_unit_environment,
            MeasureUnitEnvironment: self.make_measure_unit_environment,
            SaveUnitEnvironment: self.make_save_unit_environment,
            ResetUnitEnvironment: self.make_reset_unit_environment,
            ReadOwnedUnitManifest: self.make_read_owned_unit_manifest,
            UnitEnvironment: self.make_unit_environment,
            ReadUnitIO: self.make_read_unit_io,
            ListUnitIOs: self.make_list_unit_i_os,
            ChangeUnitIOSettings: self.make_change_unit_io_settings,
            StoreUnitIOState: self.make_store_unit_io_state,
            SynchronizeUnitIO: self.make_synchronize_unit_io,
            InspectInputState: self.make_inspect_input_state,
            SendInputState: self.make_send_input_state,
            ReadSelectedManifest: self.make_read_selected_manifest,
            ManifestFields: self.make_manifest_fields,
            UnitIORestrictions: self.make_unit_io_restrictions,
            CheckLinkCompatibility: self.make_check_link_compatibility,
            ReadLinkEndpoints: self.make_read_link_endpoints,
            CompareLinkContracts: self.make_compare_link_contracts,
            CreateLink: self.make_create_link,
            ListLinks: self.make_list_links,
            RemoveLink: self.make_remove_link,
            SendUnitCommand: self.make_send_unit_command,
            ListUnitCommands: self.make_list_unit_commands,
            CreateUnitGroup: self.make_create_unit_group,
            ReadUnitGroup: self.make_read_unit_group,
            ChangeUnitGroup: self.make_change_unit_group,
            RemoveUnitGroup: self.make_remove_unit_group,
            ListUnitGroups: self.make_list_unit_groups,
            ListGroupUnits: self.make_list_group_units,
            AddGroupUnit: self.make_add_group_unit,
            RemoveGroupUnit: self.make_remove_group_unit,
            UnitGroupNames: self.make_unit_group_names,
            ReadCommittedManifest: self.make_read_committed_manifest,
            ParseRepositoryManifest: self.make_parse_repository_manifest,
            PreviewManifest: self.make_preview_manifest,
            PrepareManifestReadme: self.make_prepare_manifest_readme,
            ManifestUpload: self.make_manifest_upload,
        }

    def make_create_unit(self) -> CreateUnit:
        return CreateUnit(
            identity=self.identity,
            icon_repository=self.icon_repository,
            images=IconImage(),
            notifier=self.notifier,
            repo_repository=self.repo_repository,
            resolve_firmware=self.resolve(ResolveFirmware),
            synchronize_unit_io=self.resolve(SynchronizeUnitIO),
            transaction=PostgresUnitOfWork(
                self.db, self.unit_repository.raise_name_conflict
            ),
            unit_names=self.resolve(UnitNames),
            unit_repository=self.unit_repository,
        )

    def make_read_unit(self) -> ReadUnit:
        return ReadUnit(
            identity=self.identity, unit_repository=self.unit_repository
        )

    def make_list_units(self) -> ListUnits:
        return ListUnits(
            identity=self.identity, unit_repository=self.unit_repository
        )

    def make_remove_unit(self) -> RemoveUnit:
        return RemoveUnit(
            identity=self.identity,
            clear_unit_history=self.resolve(ClearUnitHistory),
            notifier=self.notifier,
            unit_io_repository=self.unit_io_repository,
            unit_repository=self.unit_repository,
        )

    def make_authorize_mqtt_topic(self) -> AuthorizeMqttTopic:
        return AuthorizeMqttTopic(
            identity=self.identity,
            environment=settings,
            unit_io_repository=self.unit_io_repository,
        )

    def make_issue_unit_token(self) -> IssueUnitToken:
        return IssueUnitToken(
            tokens=self.tokens, unit_repository=self.unit_repository
        )

    def make_list_unit_topics(self) -> ListUnitTopics:
        return ListUnitTopics(
            environment=settings,
            read_owned_unit_manifest=self.resolve(ReadOwnedUnitManifest),
            unit_io_repository=self.unit_io_repository,
        )

    def make_read_unit_state_storage(self) -> ReadUnitStateStorage:
        return ReadUnitStateStorage(
            identity=self.identity,
            cipher=self.cipher,
            unit_repository=self.unit_repository,
        )

    def make_store_unit_state(self) -> StoreUnitState:
        return StoreUnitState(
            identity=self.identity,
            cipher=self.cipher,
            unit_repository=self.unit_repository,
        )

    def make_list_unit_logs(self) -> ListUnitLogs:
        return ListUnitLogs(
            identity=self.identity,
            unit_log_repository=self.unit_log_repository,
            unit_repository=self.unit_repository,
        )

    def make_export_unit_logs(self) -> ExportUnitLogs:
        return ExportUnitLogs(
            identity=self.identity,
            log_export=LocalUnitLogExport(Path("tmp")),
            unit_log_repository=self.unit_log_repository,
            unit_repository=self.unit_repository,
        )

    def make_clear_unit_history(self) -> ClearUnitHistory:
        return ClearUnitHistory(
            data_pipe_repository=self.data_pipe_repository,
            unit_log_repository=self.unit_log_repository,
        )

    def make_unit_names(self) -> UnitNames:
        return UnitNames(name_policy=self.name_policy)

    def make_find_firmware_commit(self) -> FindFirmwareCommit:
        return FindFirmwareCommit(self.git_repo_repository)

    def make_change_firmware(self) -> ChangeFirmware:
        return ChangeFirmware(
            identity=self.identity,
            prepare_firmware_change=self.resolve(PrepareFirmwareChange),
            send_firmware_update=self.resolve(SendFirmwareUpdate),
            transaction=PostgresUnitOfWork(
                self.db, self.unit_repository.raise_name_conflict
            ),
            unit_names=self.resolve(UnitNames),
            unit_repository=self.unit_repository,
        )

    def make_preview_firmware_change(self) -> PreviewFirmwareChange:
        return PreviewFirmwareChange(
            identity=self.identity,
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            resolve_firmware=self.resolve(ResolveFirmware),
            unit_environment=self.resolve(UnitEnvironment),
            unit_repository=self.unit_repository,
        )

    def make_resolve_firmware(self) -> ResolveFirmware:
        return ResolveFirmware(
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
        )

    def make_read_firmware_version(self) -> ReadFirmwareVersion:
        return ReadFirmwareVersion(
            identity=self.identity,
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            repo_repository=self.repo_repository,
            unit_repository=self.unit_repository,
        )

    def make_prepare_firmware_change(self) -> PrepareFirmwareChange:
        return PrepareFirmwareChange(
            repo_repository=self.repo_repository,
            resolve_firmware=self.resolve(ResolveFirmware),
            synchronize_unit_io=self.resolve(SynchronizeUnitIO),
            unit_environment=self.resolve(UnitEnvironment),
            unit_repository=self.unit_repository,
        )

    def make_send_firmware_update(self) -> SendFirmwareUpdate:
        return SendFirmwareUpdate(
            notifier=self.notifier,
            send_unit_command=self.resolve(SendUnitCommand),
        )

    def make_update_unit_fleet(self) -> UpdateUnitFleet:
        return UpdateUnitFleet(
            prepare_firmware_change=self.resolve(PrepareFirmwareChange),
            send_firmware_update=self.resolve(SendFirmwareUpdate),
            transaction=PostgresUnitOfWork(
                self.db, self.unit_repository.raise_name_conflict
            ),
            unit_repository=self.unit_repository,
        )

    def make_schedule_fleet_update(self) -> ScheduleFleetUpdate:
        return ScheduleFleetUpdate(
            identity=self.identity,
            start_operation=self.resolve(StartOperation),
        )

    def make_download_firmware(self) -> DownloadFirmware:
        return DownloadFirmware(
            identity=self.identity,
            archives=LocalFirmwareArchives(
                self.git_repo_repository, Path("tmp")
            ),
            export_unit_logs=self.resolve(ExportUnitLogs),
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            unit_environment=self.resolve(UnitEnvironment),
            unit_repository=self.unit_repository,
        )

    def make_read_unit_environment(self) -> ReadUnitEnvironment:
        return ReadUnitEnvironment(
            identity=self.identity,
            read_owned_unit_manifest=self.resolve(ReadOwnedUnitManifest),
            unit_environment=self.resolve(UnitEnvironment),
        )

    def make_measure_unit_environment(self) -> MeasureUnitEnvironment:
        return MeasureUnitEnvironment(
            read_owned_unit_manifest=self.resolve(ReadOwnedUnitManifest),
            unit_environment=self.resolve(UnitEnvironment),
        )

    def make_save_unit_environment(self) -> SaveUnitEnvironment:
        return SaveUnitEnvironment(
            identity=self.identity,
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            unit_environment=self.resolve(UnitEnvironment),
            unit_repository=self.unit_repository,
        )

    def make_reset_unit_environment(self) -> ResetUnitEnvironment:
        return ResetUnitEnvironment(
            identity=self.identity, unit_repository=self.unit_repository
        )

    def make_read_owned_unit_manifest(self) -> ReadOwnedUnitManifest:
        return ReadOwnedUnitManifest(
            identity=self.identity,
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            unit_repository=self.unit_repository,
        )

    def make_unit_environment(self) -> UnitEnvironment:
        return UnitEnvironment(
            cipher=self.cipher,
            environment=settings,
            issue_unit_token=self.resolve(IssueUnitToken),
            runtime=runtime,
        )

    def make_read_unit_io(self) -> ReadUnitIO:
        return ReadUnitIO(
            identity=self.identity, unit_io_repository=self.unit_io_repository
        )

    def make_list_unit_i_os(self) -> ListUnitIOs:
        return ListUnitIOs(
            identity=self.identity, unit_io_repository=self.unit_io_repository
        )

    def make_change_unit_io_settings(self) -> ChangeUnitIOSettings:
        return ChangeUnitIOSettings(
            identity=self.identity,
            notifier=self.notifier,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
            unit_io_restrictions=self.resolve(UnitIORestrictions),
            unit_repository=self.unit_repository,
        )

    def make_store_unit_io_state(self) -> StoreUnitIOState:
        return StoreUnitIOState(unit_io_repository=self.unit_io_repository)

    def make_synchronize_unit_io(self) -> SynchronizeUnitIO:
        return SynchronizeUnitIO(
            documents=self.data_pipe_documents,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_inspect_input_state(self) -> InspectInputState:
        return InspectInputState(
            identity=self.identity,
            manifest_fields=self.resolve(ManifestFields),
            read_selected_manifest=self.resolve(ReadSelectedManifest),
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
            unit_io_restrictions=self.resolve(UnitIORestrictions),
        )

    def make_send_input_state(self) -> SendInputState:
        return SendInputState(
            environment=settings,
            inspect_input_state=self.resolve(InspectInputState),
            mqtt_publisher=self.processes.mqtt,
            unit_io_repository=self.unit_io_repository,
        )

    def make_read_selected_manifest(self) -> ReadSelectedManifest:
        return ReadSelectedManifest(
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            unit_repository=self.unit_repository,
        )

    def make_manifest_fields(self) -> ManifestFields:
        return ManifestFields()

    def make_unit_io_restrictions(self) -> UnitIORestrictions:
        return UnitIORestrictions()

    def make_check_link_compatibility(self) -> CheckLinkCompatibility:
        return CheckLinkCompatibility(
            compare_link_contracts=self.resolve(CompareLinkContracts),
            read_link_endpoints=self.resolve(ReadLinkEndpoints),
        )

    def make_read_link_endpoints(self) -> ReadLinkEndpoints:
        return ReadLinkEndpoints(
            identity=self.identity,
            unit_io_repository=self.unit_io_repository,
            unit_io_restrictions=self.resolve(UnitIORestrictions),
        )

    def make_compare_link_contracts(self) -> CompareLinkContracts:
        return CompareLinkContracts(
            manifest_fields=self.resolve(ManifestFields),
            read_selected_manifest=self.resolve(ReadSelectedManifest),
            units=UCUMUnits(),
        )

    def make_create_link(self) -> CreateLink:
        return CreateLink(
            identity=self.identity,
            compare_link_contracts=self.resolve(CompareLinkContracts),
            link_repository=self.link_repository,
            notifier=self.notifier,
            read_link_endpoints=self.resolve(ReadLinkEndpoints),
        )

    def make_list_links(self) -> ListLinks:
        return ListLinks(
            identity=self.identity,
            link_repository=self.link_repository,
            unit_io_repository=self.unit_io_repository,
        )

    def make_remove_link(self) -> RemoveLink:
        return RemoveLink(
            identity=self.identity,
            link_repository=self.link_repository,
            notifier=self.notifier,
            unit_io_repository=self.unit_io_repository,
        )

    def make_send_unit_command(self) -> SendUnitCommand:
        return SendUnitCommand(
            identity=self.identity,
            environment=settings,
            find_firmware_commit=self.resolve(FindFirmwareCommit),
            mqtt_publisher=self.processes.mqtt,
            read_committed_manifest=self.resolve(ReadCommittedManifest),
            repo_repository=self.repo_repository,
            unit_io_repository=self.unit_io_repository,
            unit_log_repository=self.unit_log_repository,
            unit_repository=self.unit_repository,
        )

    def make_list_unit_commands(self) -> ListUnitCommands:
        return ListUnitCommands(unit_io_repository=self.unit_io_repository)

    def make_create_unit_group(self) -> CreateUnitGroup:
        return CreateUnitGroup(
            identity=self.identity,
            icon_repository=self.icon_repository,
            images=IconImage(),
            runtime=runtime,
            unit_group_names=self.resolve(UnitGroupNames),
            unit_group_repository=self.unit_group_repository,
        )

    def make_read_unit_group(self) -> ReadUnitGroup:
        return ReadUnitGroup(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
        )

    def make_change_unit_group(self) -> ChangeUnitGroup:
        return ChangeUnitGroup(
            identity=self.identity,
            unit_group_names=self.resolve(UnitGroupNames),
            unit_group_repository=self.unit_group_repository,
        )

    def make_remove_unit_group(self) -> RemoveUnitGroup:
        return RemoveUnitGroup(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
        )

    def make_list_unit_groups(self) -> ListUnitGroups:
        return ListUnitGroups(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
        )

    def make_list_group_units(self) -> ListGroupUnits:
        return ListGroupUnits(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
            unit_repository=self.unit_repository,
        )

    def make_add_group_unit(self) -> AddGroupUnit:
        return AddGroupUnit(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
            unit_group_unit_repository=self.unit_group_unit_repository,
            unit_repository=self.unit_repository,
        )

    def make_remove_group_unit(self) -> RemoveGroupUnit:
        return RemoveGroupUnit(
            identity=self.identity,
            unit_group_repository=self.unit_group_repository,
            unit_group_unit_repository=self.unit_group_unit_repository,
        )

    def make_unit_group_names(self) -> UnitGroupNames:
        return UnitGroupNames(name_policy=self.name_policy)

    def make_read_committed_manifest(self) -> ReadCommittedManifest:
        return ReadCommittedManifest(
            git_repo_repository=self.git_repo_repository,
            parse_repository_manifest=self.resolve(ParseRepositoryManifest),
        )

    def make_parse_repository_manifest(self) -> ParseRepositoryManifest:
        return ParseRepositoryManifest(
            manifest_upload=self.resolve(ManifestUpload)
        )

    def make_preview_manifest(self) -> PreviewManifest:
        return PreviewManifest(manifest_upload=self.resolve(ManifestUpload))

    def make_prepare_manifest_readme(self) -> PrepareManifestReadme:
        return PrepareManifestReadme(
            identity=self.identity,
            manifest_upload=self.resolve(ManifestUpload),
        )

    def make_manifest_upload(self) -> ManifestUpload:
        return ManifestUpload(
            unit_manifest_repository=self.unit_manifest_repository
        )
