import os
import uuid as uuid_pkg

from fastapi import APIRouter, Depends, UploadFile, status
from starlette.background import BackgroundTask
from starlette.responses import FileResponse

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.devices.io import (
    DataPipeConfigOptionsRead,
    DataPipeFilter,
    DataPipeValidationErrorRead,
    LinkCompatibilityRead,
    LinkCreate,
    LinkRead,
    PipeDataResult,
    UnitIOFilter,
    UnitIOResourceWindowRead,
    UnitIOSetState,
    UnitIOUpdate,
)
from app.interface_adapters.inbound.http.schemas.devices.io_views import (
    UnitIORead,
    UnitIOsResult,
)
from app.use_cases.devices.io.input import InspectInputState, SendInputState
from app.use_cases.devices.io.management import (
    ChangeUnitIOSettings,
    ListUnitIOs,
    ReadUnitIO,
)
from app.use_cases.devices.links.management import CreateLink, RemoveLink
from app.use_cases.devices.links.validation import CheckLinkCompatibility
from app.use_cases.devices.units.commands import ChangeUnitIO, LinkEndpoints
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.telemetry.data_pipe.configuration import (
    DownloadDataPipeConfig,
    PreviewDataPipeConfig,
    ReadDataPipeOptions,
    SaveDataPipeConfig,
)
from app.use_cases.telemetry.data_pipe.resources import ReadUnitIOResources
from app.use_cases.telemetry.data_pipe.samples import (
    ClearDataPipeSamples,
    ExportDataPipeSamples,
    ImportDataPipeSamples,
    ReadDataPipeSamples,
)

router = APIRouter()


@router.get("/{uuid}", response_model=UnitIORead)
def get(
    uuid: uuid_pkg.UUID,
    read_unit_io: ReadUnitIO = Depends(HttpUseCase(ReadUnitIO)),
):
    return UnitIORead.model_validate(
        read_unit_io.execute(uuid), from_attributes=True
    )


@router.get("/{uuid}/resources", response_model=list[UnitIOResourceWindowRead])
def get_resource_windows(
    uuid: uuid_pkg.UUID,
    read_unit_io_resources: ReadUnitIOResources = Depends(
        HttpUseCase(ReadUnitIOResources)
    ),
) -> list[UnitIOResourceWindowRead]:
    return read_unit_io_resources.execute(uuid)


@router.patch("/{uuid}", response_model=UnitIORead)
async def update(
    uuid: uuid_pkg.UUID,
    data: UnitIOUpdate,
    change_unit_io_settings: ChangeUnitIOSettings = Depends(
        HttpUseCase(ChangeUnitIOSettings)
    ),
):
    return UnitIORead.model_validate(
        await change_unit_io_settings.execute(
            uuid, ChangeUnitIO(**data.model_dump())
        ),
        from_attributes=True,
    )


@router.post(
    "/check_input_state/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def check_input_state(
    uuid: uuid_pkg.UUID,
    data: UnitIOSetState,
    inspect_input_state: InspectInputState = Depends(
        HttpUseCase(InspectInputState)
    ),
) -> None:
    inspect_input_state.execute(uuid, data.state)


@router.patch("/set_state_input/{uuid}", response_model=UnitIORead)
def set_state_input(
    uuid: uuid_pkg.UUID,
    data: UnitIOSetState,
    send_input_state: SendInputState = Depends(HttpUseCase(SendInputState)),
):
    return UnitIORead.model_validate(
        send_input_state.execute(uuid, data.state), from_attributes=True
    )


@router.get(
    "/get_data_pipe_config_options/{uuid}",
    response_model=DataPipeConfigOptionsRead,
)
def get_data_pipe_config_options(
    uuid: uuid_pkg.UUID,
    read_data_pipe_options: ReadDataPipeOptions = Depends(
        HttpUseCase(ReadDataPipeOptions)
    ),
) -> DataPipeConfigOptionsRead:
    return read_data_pipe_options.execute(uuid)


@router.post(
    "/check_data_pipe_config", response_model=list[DataPipeValidationErrorRead]
)
async def check_data_pipe_config(
    data: UploadFile,
    uuid: uuid_pkg.UUID | None = None,
    preview_data_pipe_config: PreviewDataPipeConfig = Depends(
        HttpUseCase(PreviewDataPipeConfig)
    ),
) -> list[DataPipeValidationErrorRead]:
    return await preview_data_pipe_config.execute(data, uuid=uuid)


@router.post("/set_data_pipe_config", status_code=status.HTTP_204_NO_CONTENT)
async def set_data_pipe_config(
    uuid: uuid_pkg.UUID,
    data: UploadFile,
    save_data_pipe_config: SaveDataPipeConfig = Depends(
        HttpUseCase(SaveDataPipeConfig)
    ),
):
    return await save_data_pipe_config.execute(uuid, data)


@router.get("/get_data_pipe_config/{uuid}", response_model=bytes)
def get_data_pipe_config(
    uuid: uuid_pkg.UUID,
    download_data_pipe_config: DownloadDataPipeConfig = Depends(
        HttpUseCase(DownloadDataPipeConfig)
    ),
):
    yml_filepath = download_data_pipe_config.execute(uuid)
    return FileResponse(
        yml_filepath, background=BackgroundTask(os.remove, yml_filepath)
    )


@router.get("/get_data_pipe_data/", response_model=PipeDataResult)
def get_data_pipe_data(
    filters: DataPipeFilter = Depends(DataPipeFilter),
    read_data_pipe_samples: ReadDataPipeSamples = Depends(
        HttpUseCase(ReadDataPipeSamples)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
) -> PipeDataResult:
    page = read_data_pipe_samples.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return PipeDataResult.model_validate(page, from_attributes=True)


@router.get("/get_data_pipe_data_csv/{uuid}", response_model=bytes)
def get_data_pipe_data_csv(
    uuid: uuid_pkg.UUID,
    export_data_pipe_samples: ExportDataPipeSamples = Depends(
        HttpUseCase(ExportDataPipeSamples)
    ),
):
    csv_filepath = export_data_pipe_samples.execute(uuid)
    return FileResponse(
        csv_filepath, background=BackgroundTask(os.remove, csv_filepath)
    )


@router.post("/set_data_pipe_data_csv", status_code=status.HTTP_204_NO_CONTENT)
async def set_data_pipe_data_csv(
    uuid: uuid_pkg.UUID,
    data: UploadFile,
    import_data_pipe_samples: ImportDataPipeSamples = Depends(
        HttpUseCase(ImportDataPipeSamples)
    ),
):
    return await import_data_pipe_samples.execute(uuid, data)


@router.delete(
    "/delete_data_pipe_data/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def delete_data_pipe_data(
    uuid: uuid_pkg.UUID,
    clear_data_pipe_samples: ClearDataPipeSamples = Depends(
        HttpUseCase(ClearDataPipeSamples)
    ),
):
    return clear_data_pipe_samples.execute(uuid)


@router.get("", response_model=UnitIOsResult)
def get_unit_ios(
    filters: UnitIOFilter = Depends(UnitIOFilter),
    list_unit_i_os: ListUnitIOs = Depends(HttpUseCase(ListUnitIOs)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, unit_ios = list_unit_i_os.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return UnitIOsResult(
        count=count,
        unit_ios=[
            UnitIORead.model_validate(unit_io, from_attributes=True)
            for unit_io in unit_ios
        ],
    )


@router.post("/check_link_compatibility", response_model=LinkCompatibilityRead)
def check_link_compatibility(
    data: LinkCreate,
    check_link_compatibility: CheckLinkCompatibility = Depends(
        HttpUseCase(CheckLinkCompatibility)
    ),
) -> LinkCompatibilityRead:
    return check_link_compatibility.execute(LinkEndpoints(**data.model_dump()))


@router.post(
    "/create_link",
    response_model=LinkRead,
    status_code=status.HTTP_201_CREATED,
)
def create_link(
    data: LinkCreate,
    create_link: CreateLink = Depends(HttpUseCase(CreateLink)),
):
    return LinkRead.model_validate(
        create_link.execute(LinkEndpoints(**data.model_dump())),
        from_attributes=True,
    )


@router.delete("/delete_link", status_code=status.HTTP_204_NO_CONTENT)
def delete_link(
    input_uuid: uuid_pkg.UUID,
    output_uuid: uuid_pkg.UUID,
    remove_link: RemoveLink = Depends(HttpUseCase(RemoveLink)),
):
    return remove_link.execute(input_uuid, output_uuid)
