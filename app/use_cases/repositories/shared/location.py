import uuid as uuid_pkg
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LocalGitProject:
    uuid: uuid_pkg.UUID
