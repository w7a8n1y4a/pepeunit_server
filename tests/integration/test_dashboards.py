import asyncio
from dataclasses import replace
from unittest.mock import Mock

import pytest

from app.entities.dashboards.enums import DashboardPanelTypeEnum
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.settings.environment import runtime
from app.use_cases.dashboards.management.dashboards import CreateDashboard
from app.use_cases.dashboards.management.links import (
    LinkPanelToUnitIO,
    UnlinkPanelFromUnitIO,
)
from app.use_cases.dashboards.management.panels import (
    CreateDashboardPanel,
    ReadDashboardPanels,
)
from app.use_cases.dashboards.shared.commands import (
    AttachPanelUnitIO,
    CreatePanel,
)
from app.use_cases.identity.accounts.grafana import CreateGrafanaTicket
from app.use_cases.identity.authentication.grafana import RedeemGrafanaTicket
from app.use_cases.shared.errors import GrafanaError
from tests.integration.conftest import IsolatedData


def test_dashboard_names_and_panel_titles_are_unique_per_creator(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    alice, bob = data.user(), data.user()
    instance = replace(runtime.get(), pu_ff_grafana_integration_enable=True)
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    panel_type = DashboardPanelTypeEnum.TIME_SERIES
    with data.composition.open(data.token(alice)) as scope:
        dashboards = scope.resolve(CreateDashboard)
        dashboard = dashboards.execute("dashboard")
        with pytest.raises(GrafanaError) as duplicate:
            dashboards.execute(dashboard.name)
        assert duplicate.value.error_code == ErrorCode.GRAFANA_NAME_NOT_UNIQUE

        panels = scope.resolve(CreateDashboardPanel)
        first = panels.execute(
            CreatePanel(
                dashboard_uuid=dashboard.uuid, type=panel_type, title="sensor"
            )
        )
        second_dashboard = dashboards.execute("secondary")
        with pytest.raises(GrafanaError) as duplicate:
            panels.execute(
                CreatePanel(
                    dashboard_uuid=second_dashboard.uuid,
                    type=panel_type,
                    title=first.title,
                )
            )
        assert duplicate.value.error_code == ErrorCode.GRAFANA_TITLE_NOT_UNIQUE

    with data.composition.open(data.token(bob)) as scope:
        dashboard = scope.resolve(CreateDashboard).execute(dashboard.name)
        panel = scope.resolve(CreateDashboardPanel).execute(
            CreatePanel(
                dashboard_uuid=dashboard.uuid,
                type=panel_type,
                title=first.title,
            )
        )
        assert dashboard.creator_uuid == panel.creator_uuid == bob.uuid


def test_panel_attachment_limit_uses_persisted_io_assignments(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = data.user()
    unit = data.unit(user, data.repository(user), "controller")
    first, second = data.output(unit, "first"), data.output(unit, "second")
    instance = replace(
        runtime.get(),
        pu_ff_grafana_integration_enable=True,
        pu_datapipe_limit_unit_io_per_one_panel=1,
    )
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    token = data.token(user)
    with data.composition.open(token) as scope:
        dashboard = scope.resolve(CreateDashboard).execute("dashboard")
        panel = scope.resolve(CreateDashboardPanel).execute(
            CreatePanel(
                dashboard_uuid=dashboard.uuid,
                type=DashboardPanelTypeEnum.TIME_SERIES,
                title="sensor",
            )
        )
        scope.resolve(LinkPanelToUnitIO).execute(
            AttachPanelUnitIO(
                unit_io_uuid=first.uuid,
                dashboard_panels_uuid=panel.uuid,
                is_last_data=False,
                is_forced_to_json=False,
            )
        )
    with data.composition.open(token) as scope:
        with pytest.raises(GrafanaError) as limit:
            scope.resolve(LinkPanelToUnitIO).execute(
                AttachPanelUnitIO(
                    unit_io_uuid=second.uuid,
                    dashboard_panels_uuid=panel.uuid,
                    is_last_data=False,
                    is_forced_to_json=False,
                )
            )
        assert limit.value.error_code == ErrorCode.GRAFANA_PANEL_UNIT_IO_LIMIT
        attached = scope.resolve(ReadDashboardPanels).execute(dashboard.uuid)
        assert attached.count == 1
        (view,) = attached.panels
        assert view.uuid == panel.uuid
        assert [item.unit_io.uuid for item in view.unit_ios_for_panel] == [
            first.uuid
        ]
        scope.resolve(UnlinkPanelFromUnitIO).execute(first.uuid, panel.uuid)

    with data.composition.open(token) as scope:
        detached = scope.resolve(ReadDashboardPanels).execute(dashboard.uuid)
        assert detached.count == 1
        (view,) = detached.panels
        assert view.uuid == panel.uuid
        assert view.unit_ios_for_panel == []


def test_grafana_ticket_is_consumed_once_by_concurrent_redemptions(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = data.user()
    path = "/grafana/d/abc/x?orgId=2"
    instance = replace(runtime.get(), pu_ff_grafana_integration_enable=True)
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))

    async def redeem() -> None:
        with data.composition.open(data.token(user)) as scope:
            ticket = await scope.resolve(CreateGrafanaTicket).execute(path)
        with data.composition.open() as scope:
            redeem_ticket = scope.resolve(RedeemGrafanaTicket)
            results = await asyncio.gather(
                redeem_ticket.execute(ticket), redeem_ticket.execute(ticket)
            )
            (accepted,) = [result for result in results if result is not None]
            assert accepted.path == path
            assert await redeem_ticket.execute(ticket) is None
        with data.composition.open(accepted.token) as scope:
            agent = scope.identity.current_agent
            assert agent.uuid == user.uuid
            assert agent.type == AgentType.GRAFANA

    asyncio.run(redeem())
