import base64
import hashlib
import json
import time
import uuid as uuid_pkg
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http import HTTPStatus
from itertools import count
from os import environ
from pathlib import Path
from typing import Any, ClassVar
from urllib.parse import urlsplit

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
from dotenv import dotenv_values


@dataclass(frozen=True)
class ApiE2EConfig:
    UNIVERSAL_REPO: ClassVar[str] = (
        "https://git.pepemoss.com/pepe/pepeunit/units/universal_test_unit.git"
    )
    GITHUB_REPO: ClassVar[str] = (
        "https://github.com/w7a8n1y4a/github_unit_pub_test.git"
    )
    GITLAB_REPO: ClassVar[str] = (
        "https://git.pepemoss.com/pepe/pepeunit/units/gitlab_unit_pub_test.git"
    )

    base_url: str
    owner_token: str = field(repr=False)
    owner_seed: str = field(repr=False)
    backend_token: str = field(repr=False)
    universal_repo: str
    github_repo: str
    gitlab_repo: str
    private_repo_json: str = field(repr=False)
    grafana_auth: tuple[str, str] | None = field(repr=False)
    clear_data_after_run: bool

    @classmethod
    def load(cls) -> ApiE2EConfig:
        environment = environ.copy()
        values = (
            environment
            if cls.enabled(environment.get("PU_TEST_API_E2E_BOOTSTRAPPED"))
            else dotenv_values(".env") | environment
        )
        secure = cls.enabled(values.get("PU_SECURE", "true"))
        scheme = "https" if secure else "http"
        domain = values.get("PU_DOMAIN") or "localhost:5291"
        app_prefix = values.get("PU_APP_PREFIX", "/pepeunit")
        api_prefix = values.get("PU_API_V1_PREFIX", "/api/v1")
        default_url = f"{scheme}://{domain}{app_prefix}{api_prefix}"
        grafana_user = values.get("PU_GRAFANA_ADMIN_USER")
        grafana_password = values.get("PU_GRAFANA_ADMIN_PASSWORD")
        clear_data_after_run = values.get(
            "PU_TEST_API_E2E_CLEAR_DATA_AFTER_RUN",
            values.get("PU_TEST_API_E2E_CLEAR_DATA"),
        )
        return cls(
            base_url=(
                values.get("PU_TEST_API_E2E_BASE_URL") or default_url
            ).rstrip("/"),
            owner_token=values.get("PU_TEST_API_E2E_OWNER_TOKEN") or "",
            owner_seed=values.get("PU_TEST_API_E2E_OWNER_SEED") or "",
            backend_token=values.get("PU_TEST_API_E2E_BACKEND_TOKEN") or "",
            universal_repo=(
                values.get("PU_TEST_API_E2E_UNIVERSAL_REPO_URL")
                or cls.UNIVERSAL_REPO
            ),
            github_repo=(
                values.get("PU_TEST_API_E2E_GITHUB_PUBLIC_REPO_URL")
                or cls.GITHUB_REPO
            ),
            gitlab_repo=(
                values.get("PU_TEST_API_E2E_GITLAB_PUBLIC_REPO_URL")
                or cls.GITLAB_REPO
            ),
            private_repo_json=(
                values.get("PU_TEST_API_E2E_PRIVATE_REPO_JSON") or ""
            ).strip(),
            grafana_auth=(grafana_user, grafana_password)
            if grafana_user and grafana_password
            else None,
            clear_data_after_run=(
                (clear_data_after_run or "").strip().lower()
                not in {"0", "f", "false", "n", "no", "off"}
            ),
        )

    @staticmethod
    def enabled(value: str | None) -> bool:
        return (value or "").strip().lower() in {"1", "true", "yes", "on"}

    @staticmethod
    def repository_spec(value: str, source: str) -> dict[str, Any]:
        try:
            config = json.loads(value)
            if isinstance(config, str):
                config = json.loads(config)
        except json.JSONDecodeError:
            pytest.fail(f"{source} must be a JSON object", pytrace=False)
        if not isinstance(config, dict):
            pytest.fail(f"{source} must be a JSON object", pytrace=False)
        return config


class UserKey:
    def __init__(self, private_key: MLDSA87PrivateKey) -> None:
        self.key = private_key
        raw = private_key.public_key().public_bytes_raw()
        self.public_key = base64.b64encode(raw).decode("ascii")
        self.hash_public_key = hashlib.sha256(raw).hexdigest()

    def auth_body(self, challenge: str) -> dict[str, str]:
        signature = self.key.sign(challenge.encode("utf-8"))
        return {
            "challenge": challenge,
            "signature": base64.b64encode(signature).decode("ascii"),
        }


@dataclass(frozen=True)
class Identity:
    uuid: str
    token: str = field(repr=False)


@dataclass(frozen=True)
class Account(Identity):
    login: str
    key: UserKey = field(repr=False)


class Api:
    DATA = Path(__file__).parent / "data"
    POLL_INTERVAL = 0.5
    EVENT_TIMEOUT = 30
    REPO_TIMEOUT = 180
    TEST_NAME_PREFIX = "api_e2e_"
    BULK_FIRMWARE = ("POST", "/units/bulk_update")
    INSTANCE_WIDE_OPERATIONS = frozenset(
        {
            ("POST", "/instances/reboot"),
            ("POST", "/peers/scan_all"),
            ("PATCH", "/repo/update_all"),
            BULK_FIRMWARE,
        }
    )

    def __init__(
        self,
        client: httpx.Client,
        config: ApiE2EConfig,
        *,
        isolated_instance: bool = False,
    ) -> None:
        self.client = client
        self.config = config
        self.isolated_instance = isolated_instance
        self.run_id = uuid_pkg.uuid4().hex[:7]
        self.sequence = count()
        self.instance = self.call("GET", "/instances/current").json()

    def url(self, path: str) -> str:
        return f"{self.config.base_url}{path}"

    def app_url(self, path: str) -> str:
        origin = urlsplit(self.config.base_url)
        app_path = urlsplit(self.instance["swagger"]).path.removesuffix(
            "/docs"
        )
        return f"{origin.scheme}://{origin.netloc}{app_path}{path}"

    @staticmethod
    def headers(token: str | None) -> dict[str, str]:
        return {"x-auth-token": token} if token else {}

    def call(
        self,
        method: str,
        path: str,
        token: str | None = None,
        *,
        status: int = HTTPStatus.OK,
        code: int | None = None,
        **kwargs,
    ) -> httpx.Response:
        route = path.removeprefix(self.config.base_url).rstrip("/")
        operation = (method, route)
        if operation in self.INSTANCE_WIDE_OPERATIONS and (
            operation != self.BULK_FIRMWARE or not self.isolated_instance
        ):
            pytest.fail(f"{method} {route} affects existing instance data")
        url = self.url(path) if path.startswith("/") else path
        try:
            response = self.client.request(
                method, url, headers=self.headers(token), **kwargs
            )
        except httpx.RequestError as error:
            pytest.fail(f"{method} {url} failed: {error}", pytrace=False)
        self.expect(response, status, code)
        return response

    @staticmethod
    def expect(
        response: httpx.Response, status: int, code: int | None = None
    ) -> None:
        if response.status_code == status and code is None:
            return
        try:
            body = response.json()
        except ValueError:
            body = None
        detail = body.get("error_code") if isinstance(body, dict) else None
        assert response.status_code == status and (
            code is None or detail == code
        ), (
            f"{response.request.method} {response.request.url.path} "
            f"returned {response.status_code} (error_code={detail}), "
            f"expected {status} (error_code={code})"
        )

    @classmethod
    def wait[T](
        cls,
        read: Callable[[], T],
        ready: Callable[[T], bool],
        description: str,
        *,
        timeout: float = EVENT_TIMEOUT,
    ) -> T:
        deadline = time.monotonic() + timeout
        while True:
            value = read()
            if ready(value):
                return value
            if time.monotonic() >= deadline:
                pytest.fail(
                    f"{description} after {timeout:g} s", pytrace=False
                )
            time.sleep(cls.POLL_INTERVAL)

    def name(self, label: str) -> str:
        return (
            f"{self.TEST_NAME_PREFIX}{self.run_id}_"
            f"{label[0]}{next(self.sequence):03x}"
        )

    def unreachable_peer_url(self, scenario: str) -> str:
        return (
            f"http://127.0.0.1:1/api-e2e/{self.run_id}/{scenario}"
            "/instances/current"
        )

    def clear_test_data(self, owner_token: str, run_id: str | None) -> None:
        self.call(
            "DELETE",
            "/instances/api_e2e_data",
            owner_token,
            params={"run_id": run_id} if run_id is not None else None,
            status=HTTPStatus.NO_CONTENT,
        )

    def challenge(self, key: UserKey) -> str:
        return self.call(
            "POST",
            "/users/auth/challenge",
            json={"hash_public_key": key.hash_public_key},
        ).json()["challenge"]

    def authenticate(self, key: UserKey) -> str:
        return self.call(
            "POST", "/users/auth", json=key.auth_body(self.challenge(key))
        ).json()["token"]

    def remove_user(self, user_uuid: str, key: UserKey) -> None:
        if not self.config.clear_data_after_run:
            return
        self.call(
            "DELETE",
            f"/users/api_e2e/{user_uuid}",
            self.config.backend_token,
            params={"hash_public_key": key.hash_public_key},
            status=HTTPStatus.NO_CONTENT,
        )

    @contextmanager
    def temporary_account(self, label: str) -> Iterator[Account]:
        login = self.name(label)
        key = UserKey(MLDSA87PrivateKey.generate())
        user = self.call(
            "POST",
            "/users",
            json={"public_key": key.public_key},
            status=HTTPStatus.CREATED,
        ).json()
        user_uuid = user["uuid"]
        try:
            assert user["login"] is None
            assert user["hash_public_key"] == key.hash_public_key
            assert user["role"] == "User"
            assert user["status"] == "Active"
            token = self.authenticate(key)
            update = self.call(
                "PATCH", f"/users/{user_uuid}", token, json={"login": login}
            ).json()
            assert update["login"] == login
            yield Account(user_uuid, token, login, key)
        finally:
            self.remove_user(user_uuid, key)
