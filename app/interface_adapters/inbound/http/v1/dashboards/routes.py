import uuid as uuid_pkg
from dataclasses import asdict
from typing import Annotated
from urllib.parse import quote, urlencode

from fastapi import APIRouter, Depends, Form, Query, Request, status
from fastapi.responses import RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.responses import JSONResponse

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.dashboards.grafana import (
    DashboardCreate,
    DashboardFilter,
    DashboardPanelCreate,
    DashboardPanelRead,
    DashboardPanelsResult,
    DashboardRead,
    DashboardsResult,
    DatasourceFilter,
    DatasourceTimeSeriesData,
    GrafanaAccessTokenRead,
    GrafanaAuthorizationQuery,
    GrafanaLoginTicketCreate,
    GrafanaLoginTicketRead,
    GrafanaOAuthError,
    GrafanaOAuthErrorRead,
    GrafanaProfileRead,
    LinkUnitIOToPanel,
    UnitIOForPanel,
)
from app.interface_adapters.inbound.http.sessions import GrafanaSessionCookie
from app.use_cases.dashboards.management.dashboards import (
    CreateDashboard,
    ListDashboards,
    ReadDashboard,
    RemoveDashboard,
)
from app.use_cases.dashboards.management.datasource import ReadDatasource
from app.use_cases.dashboards.management.links import (
    LinkPanelToUnitIO,
    UnlinkPanelFromUnitIO,
)
from app.use_cases.dashboards.management.panels import (
    CreateDashboardPanel,
    ReadDashboardPanels,
    RemoveDashboardPanel,
)
from app.use_cases.dashboards.management.publication import PublishDashboard
from app.use_cases.dashboards.shared.commands import (
    AttachPanelUnitIO,
    CreatePanel,
)
from app.use_cases.identity.accounts.grafana import CreateGrafanaTicket
from app.use_cases.identity.authentication.grafana import (
    AuthorizeGrafanaClient,
    ExchangeGrafanaCode,
    GrafanaClient,
    ReadGrafanaProfile,
    RedeemGrafanaTicket,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.post(
    "/create_dashboard",
    response_model=DashboardRead,
    status_code=status.HTTP_201_CREATED,
)
def create_dashboard(
    data: DashboardCreate,
    create_dashboard: CreateDashboard = Depends(HttpUseCase(CreateDashboard)),
):
    return create_dashboard.execute(data.name)


@router.post(
    "/create_dashboard_panel",
    response_model=DashboardPanelRead,
    status_code=status.HTTP_201_CREATED,
)
def create_dashboard_panel(
    data: DashboardPanelCreate,
    create_dashboard_panel: CreateDashboardPanel = Depends(
        HttpUseCase(CreateDashboardPanel)
    ),
):
    return DashboardPanelRead(
        unit_ios_for_panel=[],
        **asdict(
            create_dashboard_panel.execute(CreatePanel(**data.model_dump()))
        ),
    )


@router.post(
    "/link_unit_io_to_panel",
    response_model=UnitIOForPanel,
    status_code=status.HTTP_201_CREATED,
)
def link_unit_io_to_panel(
    data: LinkUnitIOToPanel,
    link_panel_to_unit_io: LinkPanelToUnitIO = Depends(
        HttpUseCase(LinkPanelToUnitIO)
    ),
):
    return link_panel_to_unit_io.execute(
        AttachPanelUnitIO(**data.model_dump())
    )


@router.get("/get_dashboard/{uuid}", response_model=DashboardRead)
def get_dashboard(
    uuid: uuid_pkg.UUID,
    read_dashboard: ReadDashboard = Depends(HttpUseCase(ReadDashboard)),
):
    return read_dashboard.execute(uuid)


@router.get("/get_dashboards", response_model=DashboardsResult)
def get_dashboards(
    filters: DashboardFilter = Depends(DashboardFilter),
    list_dashboards: ListDashboards = Depends(HttpUseCase(ListDashboards)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, dashboards = list_dashboards.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return DashboardsResult(
        count=count,
        dashboards=[
            DashboardRead.model_validate(dashboard, from_attributes=True)
            for dashboard in dashboards
        ],
    )


@router.get(
    "/get_dashboard_panels/{uuid}", response_model=DashboardPanelsResult
)
def get_dashboard_panels(
    uuid: uuid_pkg.UUID,
    read_dashboard_panels: ReadDashboardPanels = Depends(
        HttpUseCase(ReadDashboardPanels)
    ),
):
    return read_dashboard_panels.execute(uuid)


@router.post(
    "/sync_dashboard",
    response_model=DashboardRead,
    status_code=status.HTTP_200_OK,
)
def sync_dashboard(
    uuid: uuid_pkg.UUID,
    publish_dashboard: PublishDashboard = Depends(
        HttpUseCase(PublishDashboard)
    ),
):
    return DashboardRead.model_validate(
        publish_dashboard.execute(uuid), from_attributes=True
    )


@router.delete(
    "/delete_dashboard/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def delete_dashboard(
    uuid: uuid_pkg.UUID,
    remove_dashboard: RemoveDashboard = Depends(HttpUseCase(RemoveDashboard)),
):
    return remove_dashboard.execute(uuid)


@router.delete("/delete_panel/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete_panel(
    uuid: uuid_pkg.UUID,
    remove_dashboard_panel: RemoveDashboardPanel = Depends(
        HttpUseCase(RemoveDashboardPanel)
    ),
):
    return remove_dashboard_panel.execute(uuid)


@router.delete("/delete_link/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete_link(
    unit_io_uuid: uuid_pkg.UUID,
    dashboard_panel_uuid: uuid_pkg.UUID,
    unlink_panel_from_unit_io: UnlinkPanelFromUnitIO = Depends(
        HttpUseCase(UnlinkPanelFromUnitIO)
    ),
):
    return unlink_panel_from_unit_io.execute(
        unit_io_uuid, dashboard_panel_uuid
    )


@router.post(
    "/login_ticket",
    response_model=GrafanaLoginTicketRead,
    status_code=status.HTTP_201_CREATED,
)
async def create_login_ticket(
    data: GrafanaLoginTicketCreate,
    create_grafana_ticket: CreateGrafanaTicket = Depends(
        HttpUseCase(CreateGrafanaTicket)
    ),
):
    ticket = await create_grafana_ticket.execute(data.path)
    return GrafanaLoginTicketRead(
        ticket=ticket, expires_in=CreateGrafanaTicket.GRAFANA_TICKET_TTL
    )


@router.get("/enter")
async def enter(
    request: Request,
    ticket: str,
    redeem_ticket: RedeemGrafanaTicket = Depends(
        HttpUseCase(RedeemGrafanaTicket)
    ),
) -> RedirectResponse:
    redeemed = await redeem_ticket.execute(ticket)
    cookie: GrafanaSessionCookie = request.app.state.grafana_session_cookie
    url = cookie.LOGIN_PATH
    if redeemed is not None:
        url = cookie.CALLBACK_PATH
        if redeemed.path:
            root_path = GrafanaLoginTicketCreate.root_path.rstrip("/")
            relative = redeemed.path.removeprefix(root_path)
            url = f"{url}?redirectTo={quote(relative, safe='')}"
    response = RedirectResponse(url=url, status_code=status.HTTP_303_SEE_OTHER)
    response.headers["Cache-Control"] = "no-store"
    if redeemed is not None:
        max_age = int(
            CreateGrafanaTicket.GRAFANA_SESSION_LIFETIME.total_seconds()
        )
        cookie.set(response, redeemed.token, max_age)
    return response


@router.get("/oidc/authorize", response_model=None)
async def authorize(
    request: Request,
    query: Annotated[GrafanaAuthorizationQuery, Query()],
    authorize_client: AuthorizeGrafanaClient = Depends(
        HttpUseCase(AuthorizeGrafanaClient)
    ),
) -> RedirectResponse | JSONResponse:
    code = await authorize_client.execute(
        GrafanaClient(
            client_id=query.client_id, redirect_uri=query.redirect_uri
        )
    )
    if code is None:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content=GrafanaOAuthErrorRead(
                error=GrafanaOAuthError.INVALID_REQUEST
            ).model_dump(mode="json"),
        )
    parameters = urlencode({"code": code, "state": query.state})
    response = RedirectResponse(url=f"{query.redirect_uri}?{parameters}")
    cookie: GrafanaSessionCookie = request.app.state.grafana_session_cookie
    cookie.delete(response)
    return response


@router.post("/oidc/token", response_model=GrafanaAccessTokenRead)
async def token(
    code: Annotated[str, Form()],
    exchange_code: ExchangeGrafanaCode = Depends(
        HttpUseCase(ExchangeGrafanaCode)
    ),
) -> GrafanaAccessTokenRead | JSONResponse:
    access = await exchange_code.execute(code)
    if access is None:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content=GrafanaOAuthErrorRead(
                error=GrafanaOAuthError.INVALID_GRANT
            ).model_dump(mode="json"),
        )
    return GrafanaAccessTokenRead(
        access_token=access.value, expires_in=access.expires_in
    )


@router.get("/oidc/userinfo", response_model=GrafanaProfileRead)
async def userinfo(
    credentials: Annotated[
        HTTPAuthorizationCredentials | None,
        Depends(HTTPBearer(auto_error=False)),
    ],
    read_profile: ReadGrafanaProfile = Depends(
        HttpUseCase(ReadGrafanaProfile)
    ),
) -> GrafanaProfileRead | JSONResponse:
    if credentials is None:
        return JSONResponse(
            status_code=status.HTTP_401_UNAUTHORIZED,
            content=GrafanaOAuthErrorRead(
                error=GrafanaOAuthError.INVALID_TOKEN
            ).model_dump(mode="json"),
        )
    profile = await read_profile.execute(credentials.credentials)
    if profile is None:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content=GrafanaOAuthErrorRead(
                error=GrafanaOAuthError.INVALID_GRANT
            ).model_dump(mode="json"),
        )
    return GrafanaProfileRead(
        sub=profile.uuid,
        name=profile.name,
        email=profile.name,
        organization=profile.organization,
    )


@router.get("/datasource/", response_model=list[DatasourceTimeSeriesData])
def datasource(
    filters: DatasourceFilter = Depends(DatasourceFilter),
    read_datasource: ReadDatasource = Depends(HttpUseCase(ReadDatasource)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
) -> list[DatasourceTimeSeriesData]:
    samples = read_datasource.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return [DatasourceTimeSeriesData.from_sample(sample) for sample in samples]
