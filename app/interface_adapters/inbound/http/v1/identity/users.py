import uuid as uuid_pkg
from urllib.parse import urlencode

from fastapi import APIRouter, BackgroundTasks, Depends, Request, status

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.identity.user import (
    AccessToken,
    AuthChallengeCreate,
    AuthChallengeRead,
    AuthTokenCreate,
    UserCreate,
    UserFilter,
    UserRead,
    UsersResult,
    UserUpdate,
)
from app.interface_adapters.inbound.telegram.protocol import CommandNames
from app.interface_adapters.inbound.telegram.shared.menu import TelegramMenu
from app.use_cases.identity.accounts.profiles import (
    ChangeUserLogin,
    ListUsers,
    ReadUser,
)
from app.use_cases.identity.accounts.registration import RegisterUser
from app.use_cases.identity.accounts.roles import (
    BlockUser,
    PromoteAdmin,
    RevokeAdmin,
    UnblockUser,
)
from app.use_cases.identity.authentication.challenges import (
    AuthenticateUser,
    IssueLoginChallenge,
)
from app.use_cases.identity.authentication.telegram import (
    OfferTelegramVerification,
)
from app.use_cases.operations.api_e2e.cleanup import RemoveTestAccount
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.post("", response_model=UserRead, status_code=status.HTTP_201_CREATED)
def create(
    data: UserCreate,
    register_user: RegisterUser = Depends(HttpUseCase(RegisterUser)),
):
    return UserRead.model_validate(
        register_user.execute(data.public_key), from_attributes=True
    )


@router.get("/{uuid}", response_model=UserRead)
def get(
    uuid: uuid_pkg.UUID, read_user: ReadUser = Depends(HttpUseCase(ReadUser))
):
    return UserRead.model_validate(
        read_user.execute(uuid), from_attributes=True
    )


@router.post("/auth/challenge", response_model=AuthChallengeRead)
async def create_challenge(
    data: AuthChallengeCreate,
    issue_login_challenge: IssueLoginChallenge = Depends(
        HttpUseCase(IssueLoginChallenge)
    ),
):
    return AuthChallengeRead(
        challenge=await issue_login_challenge.execute(data.hash_public_key)
    )


@router.post("/auth", response_model=AccessToken)
async def get_token(
    data: AuthTokenCreate,
    authenticate_user: AuthenticateUser = Depends(
        HttpUseCase(AuthenticateUser)
    ),
):
    return AccessToken(
        token=await authenticate_user.execute(data.challenge, data.signature)
    )


@router.patch("/{uuid}", response_model=UserRead)
def update(
    data: UserUpdate,
    change_user_login: ChangeUserLogin = Depends(HttpUseCase(ChangeUserLogin)),
):
    return UserRead.model_validate(
        change_user_login.execute(data.login), from_attributes=True
    )


@router.get("/generate_verification_link/", response_model=str)
async def get_verification(
    offer_telegram_verification: OfferTelegramVerification = Depends(
        HttpUseCase(OfferTelegramVerification)
    ),
) -> str:
    verification = await offer_telegram_verification.execute()
    query = urlencode({CommandNames.START.value: verification.code})
    return f"{verification.bot_url}?{query}"


@router.patch("/grant_admin/{uuid}", response_model=UserRead)
def grant_admin(
    uuid: uuid_pkg.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    promote_admin: PromoteAdmin = Depends(HttpUseCase(PromoteAdmin)),
) -> UserRead:
    user = promote_admin.execute(uuid)
    TelegramMenu.schedule_refresh(
        request, background_tasks, user.telegram_private_chat_id
    )
    return UserRead.model_validate(user, from_attributes=True)


@router.patch("/revoke_admin/{uuid}", response_model=UserRead)
def revoke_admin(
    uuid: uuid_pkg.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    revoke_admin: RevokeAdmin = Depends(HttpUseCase(RevokeAdmin)),
) -> UserRead:
    user = revoke_admin.execute(uuid)
    TelegramMenu.schedule_refresh(
        request, background_tasks, user.telegram_private_chat_id
    )
    return UserRead.model_validate(user, from_attributes=True)


@router.patch("/block/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def block(
    uuid: uuid_pkg.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    block_user: BlockUser = Depends(HttpUseCase(BlockUser)),
) -> None:
    user = block_user.execute(uuid)
    TelegramMenu.schedule_refresh(
        request, background_tasks, user.telegram_private_chat_id
    )


@router.patch("/unblock/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def unblock(
    uuid: uuid_pkg.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    unblock_user: UnblockUser = Depends(HttpUseCase(UnblockUser)),
) -> None:
    user = unblock_user.execute(uuid)
    TelegramMenu.schedule_refresh(
        request, background_tasks, user.telegram_private_chat_id
    )


@router.get("", response_model=UsersResult)
def get_users(
    filters: UserFilter = Depends(UserFilter),
    list_users: ListUsers = Depends(HttpUseCase(ListUsers)),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, users = list_users.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return UsersResult(
        count=count,
        users=[
            UserRead.model_validate(user, from_attributes=True)
            for user in users
        ],
    )


@router.delete("/api_e2e/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete_api_e2e_user(
    uuid: uuid_pkg.UUID,
    hash_public_key: str,
    remove_test_account: RemoveTestAccount = Depends(
        HttpUseCase(RemoveTestAccount)
    ),
) -> None:
    remove_test_account.execute(uuid, hash_public_key)
