import uuid as uuid_pkg

from pydantic import BaseModel

from app.use_cases.identity.ports.one_time_values import (
    GrafanaGrantKind,
    GrafanaProfile,
    OneTimeValues,
)


class GrafanaProfileDocument(BaseModel):
    uuid: uuid_pkg.UUID
    name: str
    organization: str


class GrafanaGrantRepository:
    def __init__(self, values: OneTimeValues) -> None:
        self.values = values

    async def store(
        self,
        kind: GrafanaGrantKind,
        key: str,
        profile: GrafanaProfile,
        ttl: int,
    ) -> None:
        document = GrafanaProfileDocument.model_validate(
            profile, from_attributes=True
        )
        await self.values.put(f"{kind}:{key}", document.model_dump_json(), ttl)

    async def take(
        self, kind: GrafanaGrantKind, key: str
    ) -> GrafanaProfile | None:
        raw = await self.values.take(f"{kind}:{key}")
        if raw is None:
            return None
        document = GrafanaProfileDocument.model_validate_json(raw)
        return GrafanaProfile(**document.model_dump())
