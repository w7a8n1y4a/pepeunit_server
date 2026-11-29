from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

from tests.api_e2e.client import Account, Api, ApiE2EConfig, Identity, UserKey
from tests.api_e2e.device import Device
from tests.api_e2e.resources import Repository, Resources


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("api e2e")
    group.addoption(
        "--check-launcher",
        action="store_true",
        help="Start a separate run through the Owner API and check its report",
    )
    group.addoption(
        "--check-live-resources",
        action="store_true",
        help="Wait for a fresh Logporter sample",
    )
    group.addoption(
        "--check-scheduled",
        action="store_true",
        help="Wait for a scheduled device notification",
    )
    group.addoption(
        "--compiled-repo-json", help="Compiled release fixture JSON"
    )
    group.addoption(
        "--peer-url", help="Current instance API URL of a live peer"
    )
    group.addoption(
        "--isolated-instance",
        action="store_true",
        help="Run instance-wide firmware tests on a disposable instance",
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    items.sort(key=lambda item: item.get_closest_marker("launcher") is None)


@pytest.fixture(scope="session")
def api_config() -> ApiE2EConfig:
    return ApiE2EConfig.load()


@pytest.fixture(scope="session")
def api(
    api_config: ApiE2EConfig, pytestconfig: pytest.Config
) -> Iterator[Api]:
    with httpx.Client(timeout=30) as client:
        yield Api(
            client,
            api_config,
            isolated_instance=pytestconfig.getoption("--isolated-instance"),
        )


@pytest.fixture(autouse=True)
def feature_gate(request: pytest.FixtureRequest, api: Api) -> None:
    if (
        request.node.get_closest_marker("isolated")
        and not api.isolated_instance
    ):
        pytest.skip("requires a disposable instance with --isolated-instance")
    if request.node.get_closest_marker("launcher"):
        if not request.config.getoption("--check-launcher"):
            pytest.skip("use --check-launcher for an external launcher test")
        return

    request.getfixturevalue("api_e2e_data")
    flags = api.instance["feature_flags"]
    for marker, flag in {
        "datapipe": "pu_ff_datapipe_enable",
        "federation": "pu_ff_federation_enable",
        "grafana": "pu_ff_grafana_integration_enable",
        "notifications": "pu_ff_notification_enable",
        "prometheus": "pu_ff_prometheus_enable",
        "telegram": "pu_ff_telegram_bot_enable",
    }.items():
        if request.node.get_closest_marker(marker) and not flags[flag]:
            pytest.skip(f"{flag} is disabled on the target instance")


@pytest.fixture(scope="session", autouse=True)
def owner(api: Api) -> str:
    if api.config.owner_token:
        token = api.config.owner_token
    elif api.config.owner_seed:
        try:
            private_key = MLDSA87PrivateKey.from_seed_bytes(
                bytes.fromhex(api.config.owner_seed)
            )
        except ValueError:
            pytest.fail(
                "PU_TEST_API_E2E_OWNER_SEED must be a 32-byte hex seed",
                pytrace=False,
            )
        token = api.authenticate(UserKey(private_key))
    else:
        pytest.fail(
            "Configure PU_TEST_API_E2E_OWNER_TOKEN or PU_TEST_API_E2E_OWNER_SEED",
            pytrace=False,
        )
    api.call("GET", "/instances/settings", token)
    return token


@pytest.fixture(scope="session")
def api_e2e_data(api: Api, owner: str) -> Iterator[None]:
    api.clear_test_data(owner, run_id=None)
    yield
    if api.config.clear_data_after_run:
        api.clear_test_data(owner, run_id=api.run_id)


@pytest.fixture(scope="session")
def account_stack(api: Api, api_e2e_data: None) -> Iterator[ExitStack]:
    if api.config.clear_data_after_run and not api.config.backend_token:
        pytest.fail(
            "Configure PU_TEST_API_E2E_BACKEND_TOKEN for test user cleanup",
            pytrace=False,
        )
    with ExitStack() as stack:
        yield stack


@pytest.fixture(scope="session")
def user(api: Api, account_stack: ExitStack) -> Account:
    return account_stack.enter_context(api.temporary_account("user"))


@pytest.fixture(scope="session")
def other(api: Api, account_stack: ExitStack) -> Account:
    return account_stack.enter_context(api.temporary_account("other"))


@pytest.fixture(scope="session")
def admin(
    api: Api, owner: str, account_stack: ExitStack
) -> Iterator[Identity]:
    account = account_stack.enter_context(api.temporary_account("admin"))
    promoted = api.call(
        "PATCH", f"/users/grant_admin/{account.uuid}", owner
    ).json()
    assert promoted["role"] == "Admin"
    try:
        yield account
    finally:
        if not api.config.clear_data_after_run:
            api.call("PATCH", f"/users/revoke_admin/{account.uuid}", owner)


@pytest.fixture
def resources(api: Api) -> Iterator[Resources]:
    with ExitStack() as stack:
        yield Resources(api, stack)


@pytest.fixture(scope="session")
def universal_repo(
    api: Api, user: Account, account_stack: ExitStack
) -> Repository:
    return Resources(api, account_stack).repository(
        user.token, api.config.universal_repo, "Gitlab"
    )


@pytest.fixture
def unit(
    user: Account, universal_repo: Repository, resources: Resources
) -> dict:
    return resources.unit(universal_repo, user.token)


@pytest.fixture
def private_unit(
    user: Account, universal_repo: Repository, resources: Resources
) -> dict:
    return resources.unit(universal_repo, user.token, "Private")


@pytest.fixture
def device(
    api: Api, unit: dict, user: Account, tmp_path: Path
) -> Iterator[Device]:
    sdk = Device(api, user.token, unit["uuid"], tmp_path / "sender")
    try:
        yield sdk
    finally:
        sdk.disconnect()


@pytest.fixture
def private_device(
    api: Api, private_unit: dict, user: Account, tmp_path: Path
) -> Iterator[Device]:
    sdk = Device(api, user.token, private_unit["uuid"], tmp_path / "receiver")
    try:
        yield sdk
    finally:
        sdk.disconnect()
