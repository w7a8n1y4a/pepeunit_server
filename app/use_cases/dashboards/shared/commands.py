import uuid as uuid_pkg
from dataclasses import dataclass

from app.entities.dashboards.enums import DashboardPanelTypeEnum


@dataclass(frozen=True, slots=True, kw_only=True)
class CreatePanel:
    dashboard_uuid: uuid_pkg.UUID
    title: str
    type: DashboardPanelTypeEnum


@dataclass(frozen=True, slots=True, kw_only=True)
class AttachPanelUnitIO:
    unit_io_uuid: uuid_pkg.UUID
    dashboard_panels_uuid: uuid_pkg.UUID
    is_last_data: bool
    is_forced_to_json: bool
