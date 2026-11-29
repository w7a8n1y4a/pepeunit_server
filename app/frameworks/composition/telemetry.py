from collections.abc import Callable
from pathlib import Path

from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.documents.csv.data_pipe import (
    CsvDataPipeArchive,
    CsvDataPipeReader,
)
from app.use_cases.devices.io.management import ReadUnitIO
from app.use_cases.devices.io.manifest import (
    ManifestFields,
    ReadSelectedManifest,
)
from app.use_cases.telemetry.data_pipe.configuration import (
    DownloadDataPipeConfig,
    PreviewDataPipeConfig,
    ReadDataPipeOptions,
    SaveDataPipeConfig,
)
from app.use_cases.telemetry.data_pipe.manifest import ReadDataPipeField
from app.use_cases.telemetry.data_pipe.resources import ReadUnitIOResources
from app.use_cases.telemetry.data_pipe.samples import (
    ClearDataPipeSamples,
    ExportDataPipeSamples,
    ImportDataPipeSamples,
    ReadDataPipeSamples,
)
from app.use_cases.telemetry.data_pipe.validation import DataPipeRestrictions


class TelemetryComposition:
    def telemetry_factories(self) -> dict[type, Callable[[], object]]:
        return {
            ReadDataPipeOptions: self.make_read_data_pipe_options,
            PreviewDataPipeConfig: self.make_preview_data_pipe_config,
            SaveDataPipeConfig: self.make_save_data_pipe_config,
            DownloadDataPipeConfig: self.make_download_data_pipe_config,
            ReadDataPipeSamples: self.make_read_data_pipe_samples,
            ClearDataPipeSamples: self.make_clear_data_pipe_samples,
            ExportDataPipeSamples: self.make_export_data_pipe_samples,
            ImportDataPipeSamples: self.make_import_data_pipe_samples,
            ReadUnitIOResources: self.make_read_unit_io_resources,
            DataPipeRestrictions: self.make_data_pipe_restrictions,
            ReadDataPipeField: self.make_read_data_pipe_field,
        }

    def make_read_data_pipe_options(self) -> ReadDataPipeOptions:
        return ReadDataPipeOptions(
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            read_data_pipe_field=self.resolve(ReadDataPipeField),
            read_unit_io=self.resolve(ReadUnitIO),
            time_windows=settings.pu_time_window_sizes,
        )

    def make_preview_data_pipe_config(self) -> PreviewDataPipeConfig:
        return PreviewDataPipeConfig(
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            read_data_pipe_field=self.resolve(ReadDataPipeField),
            read_unit_io=self.resolve(ReadUnitIO),
        )

    def make_save_data_pipe_config(self) -> SaveDataPipeConfig:
        return SaveDataPipeConfig(
            identity=self.identity,
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            notifier=self.notifier,
            read_data_pipe_field=self.resolve(ReadDataPipeField),
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_download_data_pipe_config(self) -> DownloadDataPipeConfig:
        return DownloadDataPipeConfig(
            identity=self.identity,
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_read_data_pipe_samples(self) -> ReadDataPipeSamples:
        return ReadDataPipeSamples(
            identity=self.identity,
            data_pipe_repository=self.data_pipe_repository,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_clear_data_pipe_samples(self) -> ClearDataPipeSamples:
        return ClearDataPipeSamples(
            identity=self.identity,
            data_pipe_repository=self.data_pipe_repository,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_export_data_pipe_samples(self) -> ExportDataPipeSamples:
        return ExportDataPipeSamples(
            archive=CsvDataPipeArchive(Path("tmp")),
            identity=self.identity,
            data_pipe_repository=self.data_pipe_repository,
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_import_data_pipe_samples(self) -> ImportDataPipeSamples:
        return ImportDataPipeSamples(
            identity=self.identity,
            csv=CsvDataPipeReader(settings.pu_time_window_sizes[0]),
            data_pipe_repository=self.data_pipe_repository,
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_read_unit_io_resources(self) -> ReadUnitIOResources:
        return ReadUnitIOResources(
            data_pipe_repository=self.data_pipe_repository,
            read_unit_io=self.resolve(ReadUnitIO),
        )

    def make_data_pipe_restrictions(self) -> DataPipeRestrictions:
        return DataPipeRestrictions(
            identity=self.identity,
            runtime=runtime,
            time_window_sizes=settings.pu_time_window_sizes,
        )

    def make_read_data_pipe_field(self) -> ReadDataPipeField:
        return ReadDataPipeField(
            manifest_fields=self.resolve(ManifestFields),
            read_selected_manifest=self.resolve(ReadSelectedManifest),
        )
