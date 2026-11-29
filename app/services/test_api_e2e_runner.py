from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import MagicMock, Mock

import jwt
import pytest
from pydantic import SecretStr

from app import settings
from app.configs.errors import InstanceError
from app.domain.user_model import User
from app.dto.agent.abc import AgentUser
from app.dto.enum import AgentType, ApiE2EEnvironment, UserRole, UserStatus
from app.repositories.user_repository import UserRepository
from app.services import api_e2e_runner
from app.services.api_e2e_runner import ApiE2ERunner


class TestApiE2ERunner:
    @pytest.fixture
    def spawn(self, monkeypatch: pytest.MonkeyPatch) -> Mock:
        run = Mock(side_effect=self.child)
        monkeypatch.setattr(api_e2e_runner.subprocess, "Popen", run)
        return run

    @staticmethod
    def child(
        _command: list[str], *, env: dict[str, str], **_options: object
    ) -> MagicMock:
        process = MagicMock()
        process.__enter__.return_value = process
        process.wait.return_value = 0
        process.stdout = [
            f"{env[ApiE2EEnvironment.OWNER_TOKEN]}\n",
            f"{env[ApiE2EEnvironment.BACKEND_TOKEN]}\n",
        ]
        return process

    def test_local_uses_configured_owner_without_manual_credentials(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        spawn: Mock,
    ) -> None:
        owner = User(role=UserRole.OWNER, status=UserStatus.ACTIVE)
        session = Mock()
        lookup = Mock(return_value=owner)
        monkeypatch.setattr(UserRepository, "get_owner", lookup)
        monkeypatch.setattr(
            api_e2e_runner,
            "get_hand_session",
            Mock(return_value=nullcontext(session)),
        )
        monkeypatch.delenv(ApiE2EEnvironment.BASE_URL.value, raising=False)
        monkeypatch.setattr(settings, "pu_test_api_e2e_clear_data", False)
        monkeypatch.setattr(
            settings,
            "pu_test_api_e2e_private_repo_json",
            SecretStr("extra-repos"),
        )
        monkeypatch.setenv("PU_SQLALCHEMY_DATABASE_URL", "database-secret")
        monkeypatch.setenv("PU_SECRET_KEY", "signing-secret")

        status, _ = ApiE2ERunner().run(arguments=("-k", "repositories"))

        assert status == 0
        lookup.assert_called_once_with()
        assert not session.mock_calls
        assert capsys.readouterr().out == "[redacted]\n[redacted]\n"
        command = spawn.call_args.args[0]
        environment = spawn.call_args.kwargs["env"]
        assert command[-2:] == ["-k", "repositories"]
        assert (
            environment[ApiE2EEnvironment.BASE_URL]
            == settings.pu_link_prefix_and_v1
        )
        assert environment[ApiE2EEnvironment.CLEAR_DATA] == "False"
        assert environment[ApiE2EEnvironment.PRIVATE_REPO] == "extra-repos"
        assert "PU_SQLALCHEMY_DATABASE_URL" not in environment
        assert "PU_SECRET_KEY" not in environment
        for name, identity in (
            (ApiE2EEnvironment.OWNER_TOKEN, AgentType.USER),
            (ApiE2EEnvironment.BACKEND_TOKEN, AgentType.BACKEND),
        ):
            claims = jwt.decode(
                environment[name], settings.pu_secret_key, algorithms=["HS256"]
            )
            assert claims["type"] == identity
            assert claims["exp"] > datetime.now(UTC).timestamp()
            if identity == AgentType.USER:
                assert claims["uuid"] == str(owner.uuid)

    def test_backend_uses_caller_and_configured_fixtures(
        self, monkeypatch: pytest.MonkeyPatch, spawn: Mock
    ) -> None:
        user = User(role=UserRole.OWNER, status=UserStatus.ACTIVE)
        owner = AgentUser(**user.model_dump())
        lookup = Mock()
        monkeypatch.setattr(api_e2e_runner, "get_hand_session", lookup)
        monkeypatch.setattr(settings, "pu_test_api_e2e_clear_data", False)
        monkeypatch.setattr(
            settings, "pu_grafana_admin_password", "grafana-secret"
        )
        monkeypatch.setattr(
            settings,
            "pu_test_api_e2e_private_repo_json",
            SecretStr("extra-repos"),
        )
        monkeypatch.setenv("PU_SQLALCHEMY_DATABASE_URL", "database-secret")

        assert ApiE2ERunner().run(owner) == (
            0,
            "[redacted]\n[redacted]",
        )

        lookup.assert_not_called()
        assert spawn.call_args.args[0][-2:] == [
            "-m",
            "not launcher",
        ]
        environment = spawn.call_args.kwargs["env"]
        assert environment[ApiE2EEnvironment.CLEAR_DATA] == "False"
        assert environment[ApiE2EEnvironment.PRIVATE_REPO] == "extra-repos"
        assert ApiE2EEnvironment.GRAFANA_PASSWORD not in environment
        assert "PU_SQLALCHEMY_DATABASE_URL" not in environment

    def test_local_does_not_issue_credentials_for_another_target(
        self, monkeypatch: pytest.MonkeyPatch, spawn: Mock
    ) -> None:
        monkeypatch.setenv(
            ApiE2EEnvironment.BASE_URL.value, "https://other.invalid/api/v1"
        )
        lookup = Mock()
        monkeypatch.setattr(api_e2e_runner, "get_hand_session", lookup)

        with pytest.raises(InstanceError, match="standalone pytest"):
            ApiE2ERunner().run()

        lookup.assert_not_called()
        spawn.assert_not_called()
