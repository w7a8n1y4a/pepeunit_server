from collections.abc import Callable
from operator import attrgetter
from typing import Literal

import httpx
from pydantic import BaseModel, field_validator

from app.use_cases.notifications.shared.payloads import BackendErrorGroup


class LokiMetric(BaseModel):
    message: str


class LokiSample(BaseModel):
    metric: LokiMetric
    value: tuple[float, str]

    @field_validator("value")
    @classmethod
    def count_is_number(cls, value: tuple[float, str]) -> tuple[float, str]:
        int(float(value[1]))
        return value


class LokiData(BaseModel):
    result: list[LokiSample]


class LokiQuery(BaseModel):
    status: Literal["success"]
    data: LokiData


class LokiRepository:
    def __init__(
        self, base_url: str, http_timeout: Callable[[], httpx.Timeout]
    ) -> None:
        self.base_url = base_url
        self.http_timeout = http_timeout

    def backend_error_groups(self, limit: int = 3) -> list[BackendErrorGroup]:
        selector = '{app="backend"} | json | level=~"ERROR|CRITICAL"'
        query = (
            f"topk({limit}, sum by (message) "
            f"(count_over_time({selector} [24h])))"
        )
        response = httpx.get(
            f"{self.base_url.rstrip('/')}/loki/api/v1/query",
            params={"query": query},
            timeout=self.http_timeout(),
        )
        response.raise_for_status()
        payload = LokiQuery.model_validate_json(response.content)

        groups = []
        for sample in payload.data.result:
            text = " ".join(sample.metric.message.split())
            if len(text) > 80:
                text = text[:79] + "…"
            groups.append(
                BackendErrorGroup(
                    count=int(float(sample.value[1])),
                    message=text,
                )
            )
        return sorted(groups, key=attrgetter("count"), reverse=True)[:limit]
