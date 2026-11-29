from enum import StrEnum


class GrafanaUserRole(StrEnum):
    VIEWER = "Viewer"
    EDITOR = "Editor"
    ADMIN = "Admin"
