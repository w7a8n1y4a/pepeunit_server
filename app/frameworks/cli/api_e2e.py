import os
import subprocess
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy.exc import SQLAlchemyError

from app.entities.identity.agent import Agent, AgentBackend, AgentUser
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.cli.e2e_environment import ApiE2EEnvironment
from app.frameworks.composition.agent_tokens import ConfiguredAgentTokens
from app.frameworks.settings.environment import postgres, settings
from app.interface_adapters.outbound.postgres.identity.users import (
    UserRepository,
)
from app.use_cases.shared.errors import InstanceError


class ApiE2ERunner:
    PATH = "tests/api_e2e"
    CREDENTIAL_LIFETIME = timedelta(hours=1)
    API_WAIT_SECONDS = 60
    API_POLL_SECONDS = 1
    API_REQUEST_TIMEOUT = 5
    SYSTEM_ENVIRONMENT = frozenset(
        {
            "PATH",
            "LANG",
            "LC_ALL",
            "TMPDIR",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        }
    )

    def local_owner(self) -> AgentUser:
        try:
            with postgres.session() as session:
                owner = UserRepository(session).get_owner()
        except SQLAlchemyError as error:
            msg = "Could not read the Owner of the configured instance"
            raise InstanceError(
                msg, code=ErrorCode.INSTANCE_INTEGRATION_TESTS_FAILED
            ) from error
        if owner is None:
            msg = "The configured instance has no active Owner"
            raise InstanceError(
                msg, code=ErrorCode.INSTANCE_INTEGRATION_TESTS_FAILED
            )
        return AgentUser.from_user(owner)

    def wait_for_api(self) -> None:
        url = f"{settings.pu_link_prefix_and_v1}/instances/current"
        deadline = time.monotonic() + self.API_WAIT_SECONDS
        with httpx.Client(timeout=self.API_REQUEST_TIMEOUT) as client:
            while True:
                try:
                    if client.get(url).is_success:
                        return
                except httpx.RequestError:
                    pass
                if time.monotonic() >= deadline:
                    msg = "The configured API did not become ready"
                    raise InstanceError(
                        msg, code=ErrorCode.INSTANCE_INTEGRATION_TESTS_FAILED
                    )
                time.sleep(self.API_POLL_SECONDS)

    def environment(
        self,
        owner_token: str,
        backend_token: str,
        *,
        local: bool,
    ) -> dict[str, str]:
        environment = {
            name: value
            for name, value in os.environ.items()
            if name in self.SYSTEM_ENVIRONMENT
        }
        if local:
            environment.update(
                {
                    ApiE2EEnvironment.GRAFANA_USER.value: (
                        settings.pu_grafana_admin_user
                    ),
                    ApiE2EEnvironment.GRAFANA_PASSWORD.value: (
                        settings.pu_grafana_admin_password
                    ),
                }
            )
        environment.update(
            {
                ApiE2EEnvironment.BOOTSTRAPPED.value: "1",
                ApiE2EEnvironment.BASE_URL.value: settings.pu_link_prefix_and_v1,
                ApiE2EEnvironment.OWNER_TOKEN.value: owner_token,
                ApiE2EEnvironment.BACKEND_TOKEN.value: backend_token,
                ApiE2EEnvironment.CLEAR_DATA_AFTER_RUN.value: str(
                    settings.pu_test_api_e2e_clear_data_after_run
                ),
                ApiE2EEnvironment.PRIVATE_REPO.value: (
                    settings.pu_test_api_e2e_private_repo_json.get_secret_value()
                ),
                ApiE2EEnvironment.UNIVERSAL_REPO.value: (
                    settings.pu_test_api_e2e_universal_repo_url
                ),
                ApiE2EEnvironment.GITHUB_REPO.value: (
                    settings.pu_test_api_e2e_github_public_repo_url
                ),
                ApiE2EEnvironment.GITLAB_REPO.value: (
                    settings.pu_test_api_e2e_gitlab_public_repo_url
                ),
            }
        )
        return environment

    def run(
        self,
        owner: Agent | None = None,
        *,
        arguments: Sequence[str] = (),
    ) -> tuple[int, str]:
        local = owner is None
        if owner is None:
            requested_url = os.environ.get(ApiE2EEnvironment.BASE_URL.value)
            if (
                requested_url
                and requested_url.rstrip("/") != settings.pu_link_prefix_and_v1
            ):
                msg = "Use standalone pytest with explicit credentials for a different API URL"
                raise InstanceError(
                    msg, code=ErrorCode.INSTANCE_INTEGRATION_TESTS_FAILED
                )
            owner = self.local_owner()
        expires = int(
            (datetime.now(UTC) + self.CREDENTIAL_LIFETIME).timestamp()
        )
        tokens = ConfiguredAgentTokens()
        owner_token = tokens.issue(owner, expires)
        backend_token = tokens.issue(
            AgentBackend(name=settings.pu_domain), expires
        )
        environment = self.environment(owner_token, backend_token, local=local)
        command = [
            sys.executable,
            "-u",
            "-m",
            "pytest",
            self.PATH,
            "-c",
            f"{self.PATH}/pytest.ini",
            "-v",
        ]
        if local:
            command.extend(arguments)
        else:
            command.extend(("-m", "not launcher"))

        output = []
        with subprocess.Popen(
            command,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as process:
            assert process.stdout is not None
            for line in process.stdout:
                redacted = line.replace(owner_token, "[redacted]").replace(
                    backend_token, "[redacted]"
                )
                if local:
                    sys.stdout.write(redacted)
                    sys.stdout.flush()
                else:
                    output.append(redacted)
            return process.wait(), "".join(output).strip()
