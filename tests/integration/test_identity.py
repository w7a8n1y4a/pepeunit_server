import asyncio
import uuid as uuid_pkg
from base64 import b64encode

import pytest
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

from app.entities.identity.enums import UserRole
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.settings.environment import runtime
from app.use_cases.identity.accounts.registration import RegisterUser
from app.use_cases.identity.authentication.challenges import (
    AuthenticateUser,
    IssueLoginChallenge,
)
from app.use_cases.identity.authentication.telegram import (
    OfferTelegramVerification,
    VerifyTelegramAccount,
)
from app.use_cases.instances.settings.manage import ChangeInstanceSettings
from app.use_cases.shared.errors import (
    NoAccessError,
    UserError,
    ValidationError,
)
from scripts.set_owner import main as set_owner
from tests.integration.conftest import IsolatedData


def test_parallel_authentication_consumes_a_challenge_once(
    data: IsolatedData,
) -> None:
    key = MLDSA87PrivateKey.generate()
    user = data.user(key=key)

    async def authenticate() -> list[str | BaseException]:
        with data.composition.open() as scope:
            challenge = await scope.resolve(IssueLoginChallenge).execute(
                user.hash_public_key
            )
        signature = b64encode(key.sign(challenge.encode())).decode("ascii")
        with (
            data.composition.open() as first,
            data.composition.open() as second,
        ):
            return await asyncio.gather(
                first.resolve(AuthenticateUser).execute(challenge, signature),
                second.resolve(AuthenticateUser).execute(challenge, signature),
                return_exceptions=True,
            )

    accepted = []
    rejected = []
    for result in asyncio.run(authenticate()):
        if isinstance(result, str):
            accepted.append(result)
        else:
            assert isinstance(result, NoAccessError)
            rejected.append(result.error_code)
    assert len(accepted) == 1
    assert rejected == [ErrorCode.ACCESS_CHALLENGE_USED_OR_EXPIRED]
    with data.composition.open(accepted[0]) as scope:
        assert scope.identity.current_agent.uuid == user.uuid


def test_telegram_verification_updates_the_account_and_consumes_the_code(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance = runtime.get()
    monkeypatch.setattr(instance, "pu_ff_telegram_bot_enable", True)
    user = data.user()

    async def verify() -> None:
        with data.composition.open(data.token(user)) as scope:
            offer = await scope.resolve(OfferTelegramVerification).execute()
        with data.composition.open() as scope:
            verification = scope.resolve(VerifyTelegramAccount)
            with pytest.raises(ValidationError):
                await verification.execute("4711", offer.code[:-1])
            linked = await verification.execute("4711", offer.code)
            assert linked.uuid == user.uuid
            assert linked.telegram_chat_id == "4711"
            with pytest.raises(ValidationError):
                await verification.execute("4712", offer.code)

    asyncio.run(verify())
    with data.composition.open() as scope:
        linked = scope.user_repository.get(user.uuid)
        assert linked is not None
        assert linked.telegram_chat_id == "4711"
        assert linked.status == user.status
        assert linked.grafana_org_name == user.grafana_org_name


def test_owner_cli_preserves_the_owner_on_failure_and_replaces_on_success(
    data: IsolatedData,
) -> None:
    previous = data.user(UserRole.OWNER)
    replacement = data.user()

    assert set_owner([str(uuid_pkg.uuid4())]) == 1
    with data.composition.open() as scope:
        owner = scope.user_repository.get_owner()
        assert owner is not None
        assert owner.uuid == previous.uuid

    assert set_owner([str(replacement.uuid)]) == 0
    with data.composition.open() as scope:
        old_owner = scope.user_repository.get(previous.uuid)
        owner = scope.user_repository.get_owner()
        assert old_owner is not None
        assert old_owner.role == UserRole.USER
        assert owner is not None
        assert owner.uuid == replacement.uuid


@pytest.mark.parametrize(
    ("arguments", "message"),
    [([], "Usage:"), (["invalid"], "User uuid is not valid")],
)
def test_owner_cli_rejects_invalid_arguments(
    arguments: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert set_owner(arguments) == 2
    assert message in capsys.readouterr().err


def test_registration_enforces_the_persisted_instance_user_limit(
    data: IsolatedData,
) -> None:
    owner = data.user(UserRole.OWNER)
    token = data.token(owner)
    original = runtime.get().pu_instance_user_max_count
    try:
        with data.composition.open(token) as scope:
            remaining = scope.user_repository.get_all_count() + 1
            scope.resolve(ChangeInstanceSettings).execute(
                {"pu_instance_user_max_count": remaining}
            )
        runtime.invalidate()
        data.user()
        with data.composition.open() as scope:
            public_key = (
                MLDSA87PrivateKey.generate().public_key().public_bytes_raw()
            )
            with pytest.raises(UserError) as error:
                scope.resolve(RegisterUser).execute(
                    b64encode(public_key).decode("ascii")
                )
            assert error.value.error_code == ErrorCode.USER_COUNT_LIMIT
            assert scope.user_repository.get_all_count() == remaining
    finally:
        with data.composition.open(token) as scope:
            scope.resolve(ChangeInstanceSettings).execute(
                {"pu_instance_user_max_count": original}
            )
        runtime.invalidate()
