import datetime as dt

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.manifest.definition import UnitDefinition
from app.entities.devices.protocol import (
    ReservedInputBaseTopic,
    ReservedOutputBaseTopic,
)
from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.telemetry.data_pipe import (
    ActivePeriod,
    DataPipeConfig,
    FiltersConfig,
    ProcessingPolicyConfig,
)
from app.entities.telemetry.data_pipe_contract import (
    ActivePeriodType,
    ProcessingPolicyType,
    TypeInputValue,
)
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.telemetry.ports.data_pipe import DataPipeDocuments


class SynchronizeUnitIO:
    DEFAULT_FILTER_RATE = 5

    DEFAULT_FILTER_SIZE = 100

    def __init__(
        self,
        *,
        documents: DataPipeDocuments,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.documents = documents
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(self, unit: Unit, manifest: UnitDefinition) -> None:
        desired = {
            (direction, name)
            for direction, declarations in (
                (UnitIOTypeEnum.INPUT, manifest.input),
                (UnitIOTypeEnum.OUTPUT, manifest.output),
            )
            for name in declarations
        }
        now = dt.datetime.now(dt.UTC)
        updated = []
        deleted = []
        for unit_io in self.unit_io_repository.list_for_unit(unit.uuid):
            if unit_io.key not in desired:
                deleted.append(unit_io.uuid)
                continue
            desired.remove(unit_io.key)
            if unit_io.apply_visibility_floor(unit.visibility_level, now):
                updated.append(unit_io)
        created = [
            self.new_unit_io(unit, direction, name)
            for direction, name in sorted(desired)
        ]
        self.unit_io_repository.stage_sync(created, updated, deleted)
        unit.mark_updated(now)

    @staticmethod
    def is_standard_topic(name: str) -> bool:
        return (
            name in ReservedInputBaseTopic or name in ReservedOutputBaseTopic
        )

    def new_unit_io(
        self, unit: Unit, direction: UnitIOTypeEnum, name: str
    ) -> UnitIO:
        now = dt.datetime.now(dt.UTC)
        unit_io = UnitIO(
            type=direction,
            visibility_level=unit.visibility_level,
            topic_name=name,
            creator_uuid=unit.creator_uuid,
            unit_uuid=unit.uuid,
            create_datetime=now,
            last_update_datetime=now,
        )
        if self.runtime.get().pu_datapipe_default_last_value_enable and (
            not self.is_standard_topic(name)
        ):
            unit_io.is_data_pipe_active = True
            unit_io.data_pipe_yml = self.documents.dump(
                DataPipeConfig(
                    active_period=ActivePeriod(
                        type=ActivePeriodType.PERMANENT
                    ),
                    filters=FiltersConfig(
                        type_input_value=TypeInputValue.TEXT,
                        max_rate=self.DEFAULT_FILTER_RATE,
                        max_size=self.DEFAULT_FILTER_SIZE,
                    ),
                    processing_policy=ProcessingPolicyConfig(
                        policy_type=ProcessingPolicyType.LAST_VALUE
                    ),
                )
            )
        return unit_io
