import asyncio
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from unittest.mock import Mock

import httpx
import pytest

from app.entities.federation.enums import PeerCollectionStatus, PeerTrustStatus
from app.entities.federation.peer import Peer
from app.entities.identity.enums import UserRole
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.json_value import JsonValue
from app.frameworks.background.jobs import BackgroundJobs
from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.shared.federation import CurrentInstanceSchemaV1
from app.use_cases.federation.collection.scan import (
    ScheduleFederationScan,
    SchedulePeerScan,
)
from app.use_cases.federation.collection.worker import (
    CollectFederation,
    CollectPeer,
)
from app.use_cases.federation.peers.management import RegisterPeer
from app.use_cases.instances.publication.snapshot import PublishInstance
from app.use_cases.operations.tasks import scheduling
from app.use_cases.shared.errors import (
    FeatureFlagError,
    OperationTaskError,
    PeerError,
)
from app.use_cases.shared.queries.filters import PeerQuery
from app.use_cases.shared.utc import UtcInstant
from tests.integration.conftest import IsolatedData


@pytest.fixture
def published_state(data: IsolatedData) -> dict[str, JsonValue]:
    with data.composition.open() as scope:
        scope.resolve(PublishInstance).execute()
    snapshot = data.composition.processes.federation.get().current
    return CurrentInstanceSchemaV1.model_validate(asdict(snapshot)).model_dump(
        mode="json"
    )


def test_peer_collection_rejects_large_responses_and_imports_discovery_on_retry(
    data: IsolatedData,
    published_state: dict[str, JsonValue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin = data.user(UserRole.ADMIN)
    peer_url = "https://peer.example.test/pepeunit/api/v1/instances/current"
    discovered_url = (
        "https://discovery.example.test/pepeunit/api/v1/instances/current"
    )
    own_url = settings.pu_current_instance_url
    same_origin_url = f"{settings.pu_link}/another/api/v1/instances/current"
    with data.composition.open(data.token(admin)) as scope:
        peer = scope.resolve(RegisterPeer).execute(peer_url)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/instances/current"):
            return httpx.Response(200, json=published_state)
        if request.url.path.endswith("/peers/urls"):
            return httpx.Response(
                200,
                json={
                    "urls": [
                        discovered_url,
                        discovered_url,
                        f"{own_url}/",
                        same_origin_url,
                    ],
                    "total_count": 4,
                },
            )
        assert request.url.path.endswith("/peers/repos")
        return httpx.Response(200, json={"repos": [], "total_count": 0})

    transport = httpx.MockTransport(respond)
    monkeypatch.setattr(
        httpx, "AsyncClient", partial(httpx.AsyncClient, transport=transport)
    )
    instance = replace(runtime.get(), pu_instance_max_state_size=256)
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    with data.composition.open() as scope:
        failed = asyncio.run(scope.resolve(CollectPeer).execute(peer.uuid))
        assert failed.last_collection_status == PeerCollectionStatus.ERROR
        assert "exceeds the limit" in (failed.last_collection_error or "")
        assert scope.peer_repository.get_all_count() == 1

    instance.pu_instance_max_state_size = 4096
    with data.composition.open() as scope:
        recovered = asyncio.run(scope.resolve(CollectPeer).execute(peer.uuid))
        assert recovered.last_collection_status == PeerCollectionStatus.SUCCESS
        assert recovered.last_collection_error is None
        pending = PeerQuery(trust_status=[PeerTrustStatus.PENDING])
        count, peers = scope.peer_repository.list(pending)
        assert count == 2
        assert {item.url for item in peers} == {
            discovered_url,
            same_origin_url,
        }


def test_bulk_peer_scan_persists_partial_success_and_skips_pending_peers(
    data: IsolatedData,
    published_state: dict[str, JsonValue],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin = data.user(UserRole.ADMIN)
    token = data.token(admin)
    offline_message = "Peer offline"
    with data.composition.open(token) as scope:
        registration = scope.resolve(RegisterPeer)
        reachable = registration.execute(
            "https://ok.example.test/instances/current"
        )
        unreachable = registration.execute(
            "https://down.example.test/instances/current"
        )
        pending = scope.peer_repository.create(
            Peer(
                url="https://pending.example.test/instances/current",
                create_datetime=datetime.now(UTC),
            )
        )

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.host == "down.example.test":
            raise httpx.ConnectError(offline_message, request=request)
        assert request.url.host == "ok.example.test"
        if request.url.path.endswith("/instances/current"):
            return httpx.Response(200, json=published_state)
        key = request.url.path.rsplit("/", 1)[1]
        return httpx.Response(200, json={key: [], "total_count": 0})

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        partial(httpx.AsyncClient, transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setattr(CollectFederation, "SCAN_ALL_MAX_DELAY", 0)
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)

    with data.composition.open(token) as scope:
        task = scope.resolve(ScheduleFederationScan).execute()
        assert task.task_type == OperationTaskType.SCAN_ALL_PEERS
        assert task.status == OperationTaskStatus.RUNNING
        with pytest.raises(PeerError) as pending_error:
            asyncio.run(scope.resolve(CollectPeer).execute(pending.uuid))
        assert (
            pending_error.value.error_code == ErrorCode.PEER_COLLECTION_TRUST
        )

    dispatch.assert_called_once()
    task_uuid, job = dispatch.call_args.args
    assert task_uuid == task.uuid
    asyncio.run(BackgroundJobs(data.composition).execute(task_uuid, job))

    with data.composition.open() as scope:
        completed = scope.operation_task_repository.get(task_uuid)
        assert completed is not None
        assert completed.status == OperationTaskStatus.SUCCESS
        assert completed.result == "Scanned 2, failed 1"
        assert completed.finish_datetime is not None
        success = scope.peer_repository.get(reachable.uuid)
        failure = scope.peer_repository.get(unreachable.uuid)
        untouched = scope.peer_repository.get(pending.uuid)
        assert success is not None
        assert success.last_collection_status == PeerCollectionStatus.SUCCESS
        assert success.last_success_datetime is not None
        assert failure is not None
        assert failure.last_collection_status == PeerCollectionStatus.ERROR
        assert failure.last_collection_error == offline_message
        assert untouched is not None
        assert untouched.last_attempt_datetime is None


def test_bulk_peer_scan_is_available_only_after_the_cooldown_deadline(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = data.token(data.user(UserRole.ADMIN))
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)
    with data.composition.open(token) as scope:
        task = scope.resolve(ScheduleFederationScan).execute()
    deadline = UtcInstant.aware(task.create_datetime) + (
        ScheduleFederationScan.SCAN_ALL_COOLDOWN
    )
    clock = Mock(wraps=datetime)
    clock.now.return_value = deadline
    monkeypatch.setattr(scheduling, "datetime", clock)
    with data.composition.open(token) as scope:
        with pytest.raises(OperationTaskError) as rejected:
            scope.resolve(ScheduleFederationScan).execute()
        assert rejected.value.error_code == ErrorCode.OPERATION_TASK_COOLDOWN
        assert scope.operation_task_repository.get_all_count() == 1
    dispatch.assert_called_once()
    clock.now.return_value = deadline + timedelta(microseconds=1)
    with data.composition.open(token) as scope:
        assert (
            scope.resolve(ScheduleFederationScan).execute().uuid != task.uuid
        )
        assert scope.operation_task_repository.get_all_count() == 2


def test_disabled_federation_blocks_batch_scheduling_and_collection(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    admin = data.user(UserRole.ADMIN)
    instance = replace(runtime.get(), pu_ff_federation_enable=False)
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    with data.composition.open(data.token(admin)) as scope:
        with pytest.raises(FeatureFlagError) as rejected:
            scope.resolve(ScheduleFederationScan).execute()
        assert rejected.value.error_code == ErrorCode.FEATURE_DISABLED
        with pytest.raises(FeatureFlagError):
            asyncio.run(scope.resolve(CollectFederation).execute(0))
        assert scope.operation_task_repository.get_all_count() == 0


@pytest.mark.parametrize(
    "reachable", [True, False], ids=["reachable", "offline"]
)
def test_single_peer_scan_persists_the_terminal_task_result(
    data: IsolatedData,
    published_state: dict[str, JsonValue],
    monkeypatch: pytest.MonkeyPatch,
    reachable: bool,
) -> None:
    admin = data.user(UserRole.ADMIN)
    origin = "https://peer.example.test"
    offline_message = "Peer offline"
    with data.composition.open(data.token(admin)) as scope:
        peer = scope.resolve(RegisterPeer).execute(
            f"{origin}/instances/current"
        )

    def respond(request: httpx.Request) -> httpx.Response:
        if not reachable:
            raise httpx.ConnectError(offline_message, request=request)
        if request.url.path.endswith("/instances/current"):
            return httpx.Response(200, json=published_state)
        key = request.url.path.rsplit("/", 1)[1]
        return httpx.Response(200, json={key: [], "total_count": 0})

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        partial(httpx.AsyncClient, transport=httpx.MockTransport(respond)),
    )
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)
    with data.composition.open(data.token(admin)) as scope:
        task = scope.resolve(SchedulePeerScan).execute(peer.uuid)
        assert task.status == OperationTaskStatus.RUNNING
        assert task.task_type == OperationTaskType.SCAN_PEER
    dispatch.assert_called_once()
    task_uuid, job = dispatch.call_args.args
    assert task_uuid == task.uuid
    asyncio.run(BackgroundJobs(data.composition).execute(task_uuid, job))
    with data.composition.open() as scope:
        completed = scope.operation_task_repository.get(task_uuid)
        assert completed is not None
        assert completed.finish_datetime is not None
        assert completed.result is not None
        if reachable:
            assert completed.status == OperationTaskStatus.SUCCESS
            assert completed.result.startswith(f"Scanned {origin}")
        else:
            assert completed.status == OperationTaskStatus.ERROR
            assert completed.result == offline_message
