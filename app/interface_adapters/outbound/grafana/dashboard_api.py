import base64
import copy
import logging
import string
import time
import urllib.parse
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from itertools import count, islice, product

import httpx
from pydantic import BaseModel, ValidationError

from app.entities.dashboards.dashboard import Dashboard
from app.entities.dashboards.enums import DatasourceFormat
from app.entities.identity.user import User
from app.entities.shared.enums import OrderByDate
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.json_value import JsonValue
from app.entities.telemetry.enums import RelativeTimeUnit
from app.interface_adapters.outbound.security.random_text import RandomText
from app.interface_adapters.shared.grafana import GrafanaUserRole
from app.use_cases.dashboards.shared.results import (
    DashboardPublicationPanel,
    DashboardTarget,
    PublishedDashboard,
)
from app.use_cases.shared.errors import ExternalServiceError, GrafanaError


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaConnection:
    url: str
    datasource_url: str
    health_url: str
    user: str
    password: str
    http_timeout: Callable[[], httpx.Timeout]


class GrafanaDashboardResponse(BaseModel):
    url: str
    version: int


class GrafanaRepository:
    CONNECT_RETRIES = 3
    CONNECT_RETRY_DELAY = 1.0

    def __init__(self, connection: GrafanaConnection) -> None:
        self.connection = connection
        admin_token = base64.b64encode(
            f"{connection.user}:{connection.password}".encode()
        ).decode("utf-8")
        self.headers = {
            "Authorization": f"Basic {admin_token}",
            "Content-Type": "application/json",
        }

    def http_client(self) -> httpx.Client:
        return httpx.Client(timeout=self.connection.http_timeout())

    @classmethod
    def request(
        cls,
        client: httpx.Client,
        method: str,
        url: str,
        **kwargs,
    ) -> httpx.Response:
        for attempt in range(cls.CONNECT_RETRIES):
            try:
                return client.request(method, url, **kwargs)
            except (httpx.ConnectTimeout, httpx.ConnectError) as error:
                if attempt + 1 >= cls.CONNECT_RETRIES:
                    raise ExternalServiceError(str(error)) from error
                time.sleep(cls.CONNECT_RETRY_DELAY)
            except httpx.HTTPError as error:
                raise ExternalServiceError(str(error)) from error

        msg = "Grafana request retries exhausted"
        raise GrafanaError(msg, code=ErrorCode.GRAFANA_RETRIES_EXHAUSTED)

    def configure_admin_dashboard_permissions(self) -> None:
        admin_only_dashboard_uids = [
            "all-docker-logs",
            "backend-aggregated-logs",
        ]
        headers = copy.deepcopy(self.headers)
        headers.setdefault("X-Grafana-Org-Id", "1")

        dashboard_admin_permissions = [
            {"role": GrafanaUserRole.ADMIN, "permission": 4}
        ]
        for attempt in range(self.CONNECT_RETRIES):
            retry = []
            with self.http_client() as client:
                for dashboard_uid in admin_only_dashboard_uids:
                    dashboard_permissions_url = (
                        f"{self.connection.url}/api/dashboards/uid/"
                        f"{dashboard_uid}/permissions"
                    )
                    try:
                        response = self.request(
                            client,
                            "GET",
                            dashboard_permissions_url,
                            headers=headers,
                        )
                        response.raise_for_status()
                        response = self.request(
                            client,
                            "POST",
                            dashboard_permissions_url,
                            headers=headers,
                            json={"items": dashboard_admin_permissions},
                        )
                        response.raise_for_status()
                    except ExternalServiceError, httpx.HTTPError, GrafanaError:
                        logging.exception(
                            "Failed to configure Grafana dashboard %s",
                            dashboard_uid,
                        )
                        retry.append(dashboard_uid)
            if not retry:
                return
            admin_only_dashboard_uids = retry
            if attempt + 1 < self.CONNECT_RETRIES:
                time.sleep(10)

    @staticmethod
    def ref_ids() -> Iterator[str]:
        for length in count(1):
            yield from map(
                "".join, product(string.ascii_uppercase, repeat=length)
            )

    @classmethod
    def enumerate_refid[T](
        cls, items: Iterable[T], start: int = 0
    ) -> Iterator[tuple[str, T]]:
        return zip(islice(cls.ref_ids(), start, None), items, strict=False)

    def render_dashboard(
        self, dashboard: Dashboard, panels: list[DashboardPublicationPanel]
    ) -> dict:
        panels_list = [
            {
                "type": panel.type,
                "title": panel.title,
                "gridPos": {"x": 0, "y": 0, "w": 24, "h": 8},
                "options": {},
                "fieldConfig": {
                    "defaults": {"custom": {"invertPalette": True}},
                    "overrides": [],
                },
                "targets": [
                    self.render_target(ref_id, target)
                    for ref_id, target in self.enumerate_refid(panel.targets)
                ],
            }
            for panel in panels
        ]

        return {
            "dashboard": {
                "id": None,
                "uid": str(dashboard.grafana_uuid),
                "title": dashboard.name,
                "tags": [dashboard.name],
                "timezone": "browser",
                "schemaVersion": 30,
                "refresh": "1m",
                "panels": panels_list,
                "time": {"from": "now-30d", "to": "now"},
            },
            "overwrite": True,
        }

    def render_target(self, ref_id: str, target: DashboardTarget) -> dict:
        columns, root_selector = self.get_columns(target.example_value)
        params = {
            "format": DatasourceFormat.TIME_SERIES,
            "order_by_create_date": OrderByDate.asc,
        }
        lookback = target.lookback
        if lookback is not None:
            params["relative_time"] = (
                f"{lookback.days}{RelativeTimeUnit.DAYS}"
                if lookback.days and not lookback.seconds
                else f"{int(lookback.total_seconds())}{RelativeTimeUnit.SECONDS}"
            )
        return {
            "datasource": "InfinityAPI",
            "refId": ref_id,
            "root_selector": root_selector,
            "format": DatasourceFormat.TIME_SERIES,
            "parser": "backend",
            "json": {
                "type": "json",
                "parser": "JSONata",
                "rootSelector": "$",
            },
            "url": "",
            "url_options": {
                "method": "GET",
                "data": "",
                "headers": [{"key": "x-auth-token", "value": target.token}],
                "params": [
                    {"key": key, "value": value}
                    for key, value in params.items()
                ],
            },
            "columns": columns,
        }

    def sync_dashboard(
        self,
        organization_id: str,
        dashboard: Dashboard,
        panels: list[DashboardPublicationPanel],
    ) -> PublishedDashboard:
        headers = self.headers | {"X-Grafana-Org-Id": organization_id}
        with self.http_client() as client:
            response = self.request(
                client,
                "POST",
                f"{self.connection.url}/api/dashboards/db",
                headers=headers,
                json=self.render_dashboard(dashboard, panels),
            )
        self.require_success(response)
        try:
            result = GrafanaDashboardResponse.model_validate_json(
                response.content, strict=True
            )
        except ValidationError as error:
            msg = "Grafana returned an invalid dashboard publication response"
            raise ExternalServiceError(msg) from error
        return PublishedDashboard(url=result.url, version=result.version)

    @staticmethod
    def get_columns(value: JsonValue) -> tuple[list[dict[str, str]], str]:
        columns = [{"selector": "time", "text": "", "type": "timestamp_epoch"}]
        values = value if isinstance(value, dict) else {"value": value}
        for name, item in values.items():
            if isinstance(item, str):
                columns.append(
                    {"selector": name, "text": "", "type": "string"}
                )
            if isinstance(item, float | int):
                columns.append(
                    {"selector": name, "text": "", "type": "number"}
                )
        return columns, "value" if isinstance(value, dict) else ""

    @staticmethod
    def require_success(response: httpx.Response) -> None:
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            raise ExternalServiceError(str(error)) from error

    def get_org_name(self, org_id: str) -> str | None:
        with self.http_client() as client:
            resp = self.request(
                client,
                "GET",
                f"{self.connection.url}/api/orgs/{org_id}",
                headers=self.headers,
            )
            if resp.status_code == 404:
                return None
            self.require_success(resp)
            return resp.json().get("name")

    def rename_org(self, org_id: str, name: str) -> None:
        with self.http_client() as client:
            resp = self.request(
                client,
                "PUT",
                f"{self.connection.url}/api/orgs/{org_id}",
                headers=self.headers,
                json={"name": name},
            )
            self.require_success(resp)

    def delete_org(self, org_id: str) -> None:
        with self.http_client() as client:
            resp = self.request(
                client,
                "DELETE",
                f"{self.connection.url}/api/orgs/{org_id}",
                headers=self.headers,
            )
            if resp.status_code == 404:
                return
            self.require_success(resp)

    def ensure_org_member(self, user: User, org_id: str) -> None:
        with self.http_client() as client:
            self.ensure_org_member_in_session(client, org_id, user)

    def ensure_org_member_in_session(
        self, client: httpx.Client, org_id: str | int, user: User
    ) -> None:
        account = user.login or str(user.uuid)
        resp = self.request(
            client,
            "POST",
            f"{self.connection.url}/api/admin/users",
            headers=self.headers,
            json={
                "name": account,
                "email": account,
                "login": account,
                "password": RandomText.alphanumeric(16),
            },
        )

        if resp.status_code not in (200, 412):
            self.require_success(resp)

        resp = self.request(
            client,
            "POST",
            f"{self.connection.url}/api/orgs/{org_id}/users",
            headers=self.headers,
            json={
                "loginOrEmail": account,
                "role": GrafanaUserRole.EDITOR.value,
            },
        )

        if resp.status_code not in (200, 409):
            self.require_success(resp)

    def find_org_id_by_name(
        self, client: httpx.Client, name: str
    ) -> int | None:

        resp = self.request(
            client,
            "GET",
            f"{self.connection.url}/api/orgs/name/"
            f"{urllib.parse.quote(name, safe='')}",
            headers=self.headers,
        )
        if resp.status_code == 404:
            return None
        self.require_success(resp)
        return resp.json().get("id")

    def create_org_if_not_exists(self, user: User) -> str:
        with self.http_client() as client:
            org_id = self.find_org_id_by_name(client, user.hash_public_key)

            if org_id is None:
                resp = self.request(
                    client,
                    "POST",
                    f"{self.connection.url}/api/orgs",
                    headers=self.headers,
                    json={"name": user.hash_public_key},
                )
                if resp.status_code == 409:
                    org_id = self.find_org_id_by_name(
                        client, user.hash_public_key
                    )
                    if org_id is None:
                        self.require_success(resp)
                else:
                    self.require_success(resp)
                    org_id = resp.json().get("orgId")

            if org_id is None:
                msg = "Grafana response is missing the organization ID"
                raise ExternalServiceError(msg)
            self.ensure_org_member_in_session(client, org_id, user)

            datasource_payload = {
                "name": "InfinityAPI",
                "type": "yesoreyeram-infinity-datasource",
                "access": "proxy",
                "url": self.connection.datasource_url,
                "jsonData": {
                    "auth_method": None,
                    "customHealthCheckEnabled": True,
                    "customHealthCheckUrl": self.connection.health_url,
                },
            }

            headers_deepcopy = copy.deepcopy(self.headers)
            headers_deepcopy["X-Grafana-Org-Id"] = str(org_id)

            resp = self.request(
                client,
                "POST",
                f"{self.connection.url}/api/datasources",
                headers=headers_deepcopy,
                json=datasource_payload,
            )

            if resp.status_code not in (200, 409):
                self.require_success(resp)

        return str(org_id)
