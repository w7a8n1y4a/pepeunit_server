import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import asdict

import httpx
from pydantic import TypeAdapter, ValidationError

from app.entities.federation.enums import PeerCollectionStatus
from app.entities.shared.error_codes import ErrorCode
from app.interface_adapters.shared.federation import (
    CurrentInstanceSchemaV1,
)
from app.use_cases.federation.ports.collection import InstanceSnapshots
from app.use_cases.federation.shared.results import (
    CollectedPeer,
    PeerCollectionFailure,
    PublicRepository,
)
from app.use_cases.shared.errors import PeerError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class PeerExternalRepository:
    BLOCKING_STATUS_CODES = (403, 451)

    def __init__(
        self,
        runtime: InstanceConfiguration,
        http_timeout: Callable[[], httpx.Timeout],
        local_snapshot: InstanceSnapshots,
    ) -> None:
        self.runtime = runtime
        self.http_timeout = http_timeout
        self.local_snapshot = local_snapshot

    async def collect(self, current_url: str) -> CollectedPeer:
        started_at = time.perf_counter()
        try:
            state, urls, repos = await asyncio.gather(
                self.get_current(current_url),
                self.get_all_items(current_url, "urls", str),
                self.get_all_items(current_url, "repos", PublicRepository),
            )
        except (httpx.HTTPError, ValueError, PeerError) as error:
            raise PeerCollectionFailure(
                self.status_for(error),
                str(error).strip() or type(error).__name__,
            ) from error
        return CollectedPeer(
            state=state.model_dump(mode="json"),
            urls=urls,
            repos=repos,
            last_ping=round((time.perf_counter() - started_at) * 1000, 3),
        )

    async def get_current(self, current_url: str) -> CurrentInstanceSchemaV1:
        response = await self.request(current_url)
        document = response.json()
        if isinstance(document, dict):
            required = CurrentInstanceSchemaV1.model_fields.keys()
            if required - document.keys():
                defaults = asdict(self.local_snapshot.get().current)
                defaults.pop("state")
                defaults.pop("metrics")
                document = defaults | document
        return CurrentInstanceSchemaV1.model_validate(document)

    async def get_all_items[T](
        self,
        current_url: str,
        endpoint: str,
        item_type: type[T],
    ) -> list[T]:
        url = self.list_url(current_url, endpoint)
        page_type = TypeAdapter(dict[str, object])
        values_type = TypeAdapter(list[object])
        count_type = TypeAdapter(int)
        item_adapter = TypeAdapter(item_type)

        items = []
        offset = 0
        while True:
            response = await self.request(
                url,
                httpx.QueryParams(
                    offset=offset,
                    limit=self.runtime.get().pu_instance_max_pagination_size,
                ),
            )
            page = page_type.validate_json(response.content)
            total_count = count_type.validate_python(page.get("total_count"))
            page_items = values_type.validate_python(page.get(endpoint))
            for index, item in enumerate(page_items, start=offset):
                try:
                    items.append(item_adapter.validate_python(item))
                except ValidationError:
                    logging.warning(
                        "Skip invalid peer %s entry at offset %s from %s",
                        endpoint,
                        index,
                        current_url,
                    )

            offset += len(page_items)
            if not page_items or offset >= total_count:
                return items

    @staticmethod
    def list_url(current_url: str, endpoint: str) -> str:
        base, found, _rest = current_url.rpartition("/instances/")
        if not found:
            msg = 'Peer URL must point to the "/instances/current" endpoint'
            raise PeerError(msg, code=ErrorCode.PEER_URL_ENDPOINT)
        return f"{base}/peers/{endpoint}"

    async def request(
        self,
        url: str,
        params: httpx.QueryParams | None = None,
    ) -> httpx.Response:
        async with httpx.AsyncClient(
            follow_redirects=False,
            timeout=self.http_timeout(),
        ) as client:
            response = await client.get(url, params=params)

        response.raise_for_status()
        self.is_valid_response_size(response)
        return response

    def is_valid_response_size(self, response: httpx.Response) -> None:
        if (
            len(response.content)
            > self.runtime.get().pu_instance_max_state_size
        ):
            msg = f"Peer response {len(response.content)} B exceeds the limit {self.runtime.get().pu_instance_max_state_size} B"
            raise PeerError(msg, code=ErrorCode.PEER_RESPONSE_TOO_LARGE)

    @classmethod
    def status_for(cls, error: Exception) -> PeerCollectionStatus:
        if isinstance(error, httpx.TimeoutException):
            return PeerCollectionStatus.TIMEOUT
        if (
            isinstance(error, httpx.HTTPStatusError)
            and error.response.status_code in cls.BLOCKING_STATUS_CODES
        ):
            return PeerCollectionStatus.BLOCKING
        return PeerCollectionStatus.ERROR
