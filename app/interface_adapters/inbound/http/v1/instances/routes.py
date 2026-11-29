from typing import Annotated

from fastapi import APIRouter, Depends, Query, status
from pydantic import AwareDatetime

from app.interface_adapters.inbound.http.dependencies import HttpUseCase
from app.interface_adapters.inbound.http.schemas.instances.resources import (
    InstanceNetworkTrafficRead,
    InstanceResourceSample,
)
from app.interface_adapters.inbound.http.schemas.instances.settings import (
    InstanceSettingsRead,
    InstanceSettingsUpdate,
)
from app.interface_adapters.shared.federation import (
    CurrentInstanceSchemaV1,
)
from app.use_cases.instances.monitoring.history import (
    ReadInstanceResourceHistory,
)
from app.use_cases.instances.monitoring.traffic import ReadInstanceTraffic
from app.use_cases.instances.publication.snapshot import ReadPublishedInstance
from app.use_cases.instances.settings.manage import (
    ChangeInstanceSettings,
    ReadInstanceSettings,
    RequestInstanceRestart,
)
from app.use_cases.operations.api_e2e.cleanup import ClearApiE2EData
from app.use_cases.operations.api_e2e.launch import ScheduleApiE2ETests
from app.use_cases.operations.api_e2e.names import ApiE2EDataNames

router = APIRouter()


@router.get("/settings", response_model=InstanceSettingsRead)
def get_instance_settings(
    read_instance_settings: ReadInstanceSettings = Depends(
        HttpUseCase(ReadInstanceSettings)
    ),
):
    return read_instance_settings.execute()


@router.patch("/settings", response_model=InstanceSettingsRead)
def update_instance_settings(
    data: InstanceSettingsUpdate,
    change_instance_settings: ChangeInstanceSettings = Depends(
        HttpUseCase(ChangeInstanceSettings)
    ),
):
    return change_instance_settings.execute(
        data.model_dump(exclude_unset=True)
    )


@router.get("/resources", response_model=list[InstanceResourceSample])
def get_instance_resources(
    start_datetime: AwareDatetime,
    end_datetime: AwareDatetime,
    read_instance_resource_history: ReadInstanceResourceHistory = Depends(
        HttpUseCase(ReadInstanceResourceHistory)
    ),
) -> list[InstanceResourceSample]:
    return read_instance_resource_history.execute(start_datetime, end_datetime)


@router.get(
    "/resources/network_traffic", response_model=InstanceNetworkTrafficRead
)
def get_instance_network_traffic(
    read_instance_traffic: ReadInstanceTraffic = Depends(
        HttpUseCase(ReadInstanceTraffic)
    ),
) -> InstanceNetworkTrafficRead:
    return read_instance_traffic.execute()


@router.post("/reboot", status_code=status.HTTP_204_NO_CONTENT)
def reboot_instance(
    request_instance_restart: RequestInstanceRestart = Depends(
        HttpUseCase(RequestInstanceRestart)
    ),
):
    request_instance_restart.execute()


@router.get("/current", response_model=CurrentInstanceSchemaV1)
def get_current_instance(
    read_published_instance: ReadPublishedInstance = Depends(
        HttpUseCase(ReadPublishedInstance)
    ),
):
    return read_published_instance.execute()


@router.post("/integration_tests", status_code=status.HTTP_204_NO_CONTENT)
def run_integration_tests(
    schedule_api_e2_e_tests: ScheduleApiE2ETests = Depends(
        HttpUseCase(ScheduleApiE2ETests)
    ),
):
    schedule_api_e2_e_tests.execute()


@router.delete("/api_e2e_data", status_code=status.HTTP_204_NO_CONTENT)
def clear_api_e2e_data(
    run_id: Annotated[
        str | None, Query(pattern=f"^{ApiE2EDataNames.RUN_ID_PATTERN}$")
    ] = None,
    clear_api_e2_e_data: ClearApiE2EData = Depends(
        HttpUseCase(ClearApiE2EData)
    ),
) -> None:
    clear_api_e2_e_data.execute(run_id)
