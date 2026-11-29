import uuid as uuid_pkg

from fastapi import APIRouter, Depends, status

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.devices.groups import (
    UnitGroupCreate,
    UnitGroupFilter,
    UnitGroupMemberFilter,
    UnitGroupRead,
    UnitGroupsResult,
    UnitGroupUpdate,
)
from app.interface_adapters.inbound.http.schemas.devices.units import (
    UnitRead,
    UnitsResult,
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
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.post(
    "", response_model=UnitGroupRead, status_code=status.HTTP_201_CREATED
)
def create(
    data: UnitGroupCreate,
    create_unit_group: CreateUnitGroup = Depends(HttpUseCase(CreateUnitGroup)),
):
    return UnitGroupRead.model_validate(
        create_unit_group.execute(data.name), from_attributes=True
    )


@router.get("/{uuid}", response_model=UnitGroupRead)
def get(
    uuid: uuid_pkg.UUID,
    read_unit_group: ReadUnitGroup = Depends(HttpUseCase(ReadUnitGroup)),
):
    return UnitGroupRead.model_validate(
        read_unit_group.execute(uuid), from_attributes=True
    )


@router.get("/{uuid}/units", response_model=UnitsResult)
def get_group_units(
    uuid: uuid_pkg.UUID,
    filters: UnitGroupMemberFilter = Depends(UnitGroupMemberFilter),
    list_group_units: ListGroupUnits = Depends(HttpUseCase(ListGroupUnits)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, units = list_group_units.execute(
        uuid,
        filters.to_query(configuration.get().pu_instance_max_pagination_size),
    )
    return UnitsResult(
        count=count, units=[UnitRead.from_unit(unit) for unit in units]
    )


@router.post(
    "/{uuid}/units/{unit_uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def link_unit(
    uuid: uuid_pkg.UUID,
    unit_uuid: uuid_pkg.UUID,
    add_group_unit: AddGroupUnit = Depends(HttpUseCase(AddGroupUnit)),
):
    return add_group_unit.execute(uuid, unit_uuid)


@router.delete(
    "/{uuid}/units/{unit_uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def unlink_unit(
    uuid: uuid_pkg.UUID,
    unit_uuid: uuid_pkg.UUID,
    remove_group_unit: RemoveGroupUnit = Depends(HttpUseCase(RemoveGroupUnit)),
):
    return remove_group_unit.execute(uuid, unit_uuid)


@router.patch("/{uuid}", response_model=UnitGroupRead)
def update(
    uuid: uuid_pkg.UUID,
    data: UnitGroupUpdate,
    change_unit_group: ChangeUnitGroup = Depends(HttpUseCase(ChangeUnitGroup)),
):
    return UnitGroupRead.model_validate(
        change_unit_group.execute(uuid, data.name), from_attributes=True
    )


@router.delete("/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete(
    uuid: uuid_pkg.UUID,
    remove_unit_group: RemoveUnitGroup = Depends(HttpUseCase(RemoveUnitGroup)),
):
    return remove_unit_group.execute(uuid)


@router.get("", response_model=UnitGroupsResult)
def get_unit_groups(
    filters: UnitGroupFilter = Depends(UnitGroupFilter),
    list_unit_groups: ListUnitGroups = Depends(HttpUseCase(ListUnitGroups)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, groups = list_unit_groups.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return UnitGroupsResult(
        count=count,
        unit_groups=[
            UnitGroupRead.model_validate(group, from_attributes=True)
            for group in groups
        ],
    )
