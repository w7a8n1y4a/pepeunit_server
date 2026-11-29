from fastapi import APIRouter

from app.interface_adapters.inbound.http.v1.dashboards.routes import (
    router as grafana_router,
)
from app.interface_adapters.inbound.http.v1.devices.groups import (
    router as unit_group_router,
)
from app.interface_adapters.inbound.http.v1.devices.io import (
    router as unit_io_router,
)
from app.interface_adapters.inbound.http.v1.devices.manifest import (
    router as unit_manifest_router,
)
from app.interface_adapters.inbound.http.v1.devices.units import (
    router as unit_router,
)
from app.interface_adapters.inbound.http.v1.federation.routes import (
    router as peer_router,
)
from app.interface_adapters.inbound.http.v1.identity.icons import (
    router as icon_router,
)
from app.interface_adapters.inbound.http.v1.identity.permissions import (
    router as permission_router,
)
from app.interface_adapters.inbound.http.v1.identity.users import (
    router as user_router,
)
from app.interface_adapters.inbound.http.v1.instances.routes import (
    router as instance_router,
)
from app.interface_adapters.inbound.http.v1.notifications.routes import (
    router as notification_router,
)
from app.interface_adapters.inbound.http.v1.repositories.routes import (
    router as repo_router,
)
from app.interface_adapters.inbound.http.v1.shared.errors import (
    router as error_code_router,
)

api_router = APIRouter()
include_api = api_router.include_router
routers = (
    (error_code_router, "error_codes", "error_codes"),
    (unit_manifest_router, "unit_manifests", "unit_manifests"),
    (user_router, "users", "users"),
    (icon_router, "icons", "icons"),
    (repo_router, "repo", "repo"),
    (unit_router, "units", "units"),
    (unit_group_router, "unit_groups", "unit_groups"),
    (unit_io_router, "unit_ios", "unit_ios"),
    (permission_router, "permission", "permission"),
    (grafana_router, "grafana", "grafana"),
    (instance_router, "instances", "instances"),
    (peer_router, "peers", "peers"),
    (notification_router, "notifications", "notifications"),
)
for router, prefix, tag in routers:
    if tag:
        include_api(router, prefix=f"/{prefix}", tags=[tag])
    else:
        include_api(router, prefix=f"/{prefix}")
