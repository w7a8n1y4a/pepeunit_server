import os
import uuid as uuid_pkg

import yaml
from fastapi import APIRouter, Depends, Request, status
from starlette.background import BackgroundTask
from starlette.responses import FileResponse, PlainTextResponse, Response

from app.entities.devices.firmware_contract import (
    FirmwareArchiveFormat,
    StaticRepoFileName,
)
from app.entities.devices.protocol import (
    BackendTopicCommand,
    MqttAction,
    MqttAuthorization,
)
from app.entities.devices.unit import UnitRevision
from app.entities.identity.enums import AgentType
from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.devices.io import (
    UnitIOTopicsRead,
)
from app.interface_adapters.inbound.http.schemas.devices.io_views import (
    MqttRead,
    UnitIORead,
)
from app.interface_adapters.inbound.http.schemas.devices.units import (
    EnvJsonString,
    SelectedVersionRead,
    StateStorage,
    UnitCreate,
    UnitEnvSizeRead,
    UnitFilter,
    UnitLogFilter,
    UnitLogRead,
    UnitLogsResult,
    UnitMqttTokenAuth,
    UnitRead,
    UnitsResult,
    UnitUpdate,
    UnitUpdatePreviewRead,
)
from app.interface_adapters.inbound.mqtt.authorization import (
    MqttTopicAuthorization,
)
from app.use_cases.devices.commands.delivery import SendUnitCommand
from app.use_cases.devices.environment.access import (
    MeasureUnitEnvironment,
    ReadUnitEnvironment,
    ResetUnitEnvironment,
    SaveUnitEnvironment,
)
from app.use_cases.devices.environment.serialization import UnitEnvSerializer
from app.use_cases.devices.firmware.batch import ScheduleFleetUpdate
from app.use_cases.devices.firmware.change import ChangeFirmware
from app.use_cases.devices.firmware.downloads import DownloadFirmware
from app.use_cases.devices.firmware.preview import PreviewFirmwareChange
from app.use_cases.devices.firmware.selection import ReadFirmwareVersion
from app.use_cases.devices.units.access import ListUnitTopics
from app.use_cases.devices.units.commands import NewUnit
from app.use_cases.devices.units.history import ExportUnitLogs, ListUnitLogs
from app.use_cases.devices.units.management import (
    CreateUnit,
    ListUnits,
    ReadUnit,
    RemoveUnit,
)
from app.use_cases.devices.units.state import (
    ReadUnitStateStorage,
    StoreUnitState,
)
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class YamlResponse(Response):
    media_type = "application/yaml"


router = APIRouter()


@router.post("", response_model=UnitRead, status_code=status.HTTP_201_CREATED)
def create(
    data: UnitCreate,
    create_unit: CreateUnit = Depends(HttpUseCase(CreateUnit)),
):
    return UnitRead.from_unit(
        create_unit.execute(
            NewUnit(**data.model_dump(exclude={"is_compilable_unit"}))
        )
    )


@router.get("/{uuid}", response_model=UnitRead)
def get(
    uuid: uuid_pkg.UUID, read_unit: ReadUnit = Depends(HttpUseCase(ReadUnit))
):
    return UnitRead.from_unit(read_unit.execute(uuid))


@router.get(
    "/env/{uuid}",
    response_model=dict,
    responses={
        200: {"content": {"text/plain": {"schema": {"type": "string"}}}}
    },
)
def get_env(
    uuid: uuid_pkg.UUID,
    read_unit_environment: ReadUnitEnvironment = Depends(
        HttpUseCase(ReadUnitEnvironment)
    ),
    request_identity: RequestIdentity = Depends(HttpUseCase(RequestIdentity)),
) -> dict | PlainTextResponse:
    env = read_unit_environment.execute(uuid)
    if request_identity.current_agent.type == AgentType.UNIT:
        return PlainTextResponse(UnitEnvSerializer.serialize(env))
    return env


@router.get("/env/{uuid}/max_size", response_model=UnitEnvSizeRead)
def get_env_max_size(
    uuid: uuid_pkg.UUID,
    measure_unit_environment: MeasureUnitEnvironment = Depends(
        HttpUseCase(MeasureUnitEnvironment)
    ),
) -> UnitEnvSizeRead:
    return measure_unit_environment.execute(uuid)


@router.get(
    "/get_target_version/{uuid}",
    response_model=SelectedVersionRead,
    include_in_schema=False,
)
@router.get("/get_selected_version/{uuid}", response_model=SelectedVersionRead)
def get_selected_version(
    uuid: uuid_pkg.UUID,
    read_firmware_version: ReadFirmwareVersion = Depends(
        HttpUseCase(ReadFirmwareVersion)
    ),
):
    return read_firmware_version.execute(uuid)


@router.get("/io_topics/{uuid}", response_class=YamlResponse)
def get_io_topics(
    uuid: uuid_pkg.UUID,
    list_unit_topics: ListUnitTopics = Depends(HttpUseCase(ListUnitTopics)),
) -> YamlResponse:
    topics = UnitIOTopicsRead.model_validate(
        list_unit_topics.execute(uuid), from_attributes=True
    )
    filename = StaticRepoFileName.IO_TOPICS.value
    return YamlResponse(
        yaml.safe_dump(topics.model_dump(mode="json"), sort_keys=False),
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/firmware/zip/{uuid}", response_model=bytes)
def get_firmware_zip(
    uuid: uuid_pkg.UUID,
    download_firmware: DownloadFirmware = Depends(
        HttpUseCase(DownloadFirmware)
    ),
):
    zip_filepath = download_firmware.execute(uuid, FirmwareArchiveFormat.ZIP)
    return FileResponse(
        zip_filepath, background=BackgroundTask(os.remove, zip_filepath)
    )


@router.get("/firmware/tar/{uuid}", response_model=bytes)
def get_firmware_tar(
    uuid: uuid_pkg.UUID,
    download_firmware: DownloadFirmware = Depends(
        HttpUseCase(DownloadFirmware)
    ),
):
    tar_filepath = download_firmware.execute(uuid, FirmwareArchiveFormat.TAR)
    return FileResponse(
        tar_filepath, background=BackgroundTask(os.remove, tar_filepath)
    )


@router.get("/firmware/tgz/{uuid}", response_model=bytes)
def get_firmware_tgz(
    uuid: uuid_pkg.UUID,
    wbits: int = 9,
    level: int = 9,
    download_firmware: DownloadFirmware = Depends(
        HttpUseCase(DownloadFirmware)
    ),
):
    tgz_filepath = download_firmware.execute(
        uuid, FirmwareArchiveFormat.TGZ, wbits, level
    )
    return FileResponse(
        tgz_filepath, background=BackgroundTask(os.remove, tgz_filepath)
    )


@router.post(
    "/set_state_storage/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def set_state_storage(
    uuid: uuid_pkg.UUID,
    state: StateStorage,
    store_unit_state: StoreUnitState = Depends(HttpUseCase(StoreUnitState)),
):
    return store_unit_state.execute(uuid, state.state)


@router.get("/get_state_storage/{uuid}", response_model=str)
def get_state_storage(
    uuid: uuid_pkg.UUID,
    read_unit_state_storage: ReadUnitStateStorage = Depends(
        HttpUseCase(ReadUnitStateStorage)
    ),
):
    return read_unit_state_storage.execute(uuid)


def get_mqtt_topic_authorization(request: Request) -> MqttTopicAuthorization:
    return request.app.state.mqtt_topic_authorization


@router.post("/auth", response_model=MqttRead, status_code=status.HTTP_200_OK)
def get_mqtt_auth(
    data: UnitMqttTokenAuth,
    action: MqttAction,
    mqtt_topic_authorization: MqttTopicAuthorization = Depends(
        get_mqtt_topic_authorization
    ),
) -> MqttRead:
    allowed = mqtt_topic_authorization.authorize(
        data.token, data.topic, is_subscribe=action == MqttAction.SUBSCRIBE
    )
    return MqttRead(
        result=MqttAuthorization.ALLOW if allowed else MqttAuthorization.DENY
    )


@router.post(
    "/check_manual_update/{uuid}",
    response_model=UnitUpdatePreviewRead,
    response_model_exclude_none=True,
)
def check_manual_update(
    uuid: uuid_pkg.UUID,
    data: UnitUpdate,
    preview_firmware_change: PreviewFirmwareChange = Depends(
        HttpUseCase(PreviewFirmwareChange)
    ),
) -> UnitUpdatePreviewRead:
    command = UnitRevision(**data.model_dump(exclude={"is_compilable_unit"}))
    return preview_firmware_change.execute(uuid, command)


@router.patch("/{uuid}", response_model=UnitRead)
def update(
    uuid: uuid_pkg.UUID,
    data: UnitUpdate,
    change_firmware: ChangeFirmware = Depends(HttpUseCase(ChangeFirmware)),
):
    command = UnitRevision(**data.model_dump(exclude={"is_compilable_unit"}))
    return UnitRead.from_unit(change_firmware.execute(uuid, command))


@router.post(
    "/send_command_to_input_base_topic/{uuid}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def send_command_to_input_base_topic(
    uuid: uuid_pkg.UUID,
    command: BackendTopicCommand,
    send_unit_command: SendUnitCommand = Depends(HttpUseCase(SendUnitCommand)),
) -> None:
    send_unit_command.execute(uuid, command)


@router.patch("/env/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def set_env(
    uuid: uuid_pkg.UUID,
    env_json_str: EnvJsonString,
    save_unit_environment: SaveUnitEnvironment = Depends(
        HttpUseCase(SaveUnitEnvironment)
    ),
):
    return save_unit_environment.execute(uuid, env_json_str.env_json_string)


@router.delete("/env/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def reset_env(
    uuid: uuid_pkg.UUID,
    reset_unit_environment: ResetUnitEnvironment = Depends(
        HttpUseCase(ResetUnitEnvironment)
    ),
):
    return reset_unit_environment.execute(uuid)


@router.post("/bulk_update", status_code=status.HTTP_204_NO_CONTENT)
def bulk_update(
    schedule_fleet_update: ScheduleFleetUpdate = Depends(
        HttpUseCase(ScheduleFleetUpdate)
    ),
):
    schedule_fleet_update.execute()


@router.delete("/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete(
    uuid: uuid_pkg.UUID,
    remove_unit: RemoveUnit = Depends(HttpUseCase(RemoveUnit)),
):
    return remove_unit.execute(uuid)


@router.get("", response_model=UnitsResult)
def get_units(
    filters: UnitFilter = Depends(UnitFilter),
    is_include_output_unit_ios: bool = False,
    list_units: ListUnits = Depends(HttpUseCase(ListUnits)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, units = list_units.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size),
        is_include_output_unit_ios,
    )
    return UnitsResult(
        count=count,
        units=[
            UnitRead.from_unit(
                unit,
                [
                    UnitIORead.model_validate(item, from_attributes=True)
                    for item in unit_ios
                ],
            )
            for unit, unit_ios in units
        ],
    )


@router.get("/log_list/", response_model=UnitLogsResult)
def get_unit_logs(
    filters: UnitLogFilter = Depends(UnitLogFilter),
    list_unit_logs: ListUnitLogs = Depends(HttpUseCase(ListUnitLogs)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, unit_logs = list_unit_logs.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return UnitLogsResult(
        count=count,
        unit_logs=[
            UnitLogRead.model_validate(unit_log, from_attributes=True)
            for unit_log in unit_logs
        ],
    )


@router.get("/logs/{uuid}")
def download_unit_logs(
    uuid: uuid_pkg.UUID,
    export_unit_logs: ExportUnitLogs = Depends(HttpUseCase(ExportUnitLogs)),
):
    log_filepath, filename = export_unit_logs.execute(uuid)
    return FileResponse(
        log_filepath,
        filename=filename,
        media_type="text/plain; charset=utf-8",
        background=BackgroundTask(os.remove, log_filepath),
    )
