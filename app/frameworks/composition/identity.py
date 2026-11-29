from collections.abc import Callable

from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.inbound.http.sessions import GrafanaSessionCookie
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.interface_adapters.outbound.security.challenge_tokens import (
    JwtChallengeTokens,
)
from app.use_cases.identity.accounts.grafana import (
    CreateGrafanaTicket,
    EnsureGrafanaOrganization,
    IssueGrafanaToken,
)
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
from app.use_cases.identity.authentication.grafana import (
    AuthorizeGrafanaClient,
    ExchangeGrafanaCode,
    GrafanaClient,
    ReadGrafanaProfile,
    RedeemGrafanaTicket,
)
from app.use_cases.identity.authentication.login import LoginChallenges
from app.use_cases.identity.authentication.telegram import (
    OfferTelegramVerification,
    VerifyTelegramAccount,
)
from app.use_cases.identity.icons.images import ReadIcon, UploadIcon
from app.use_cases.identity.icons.target import IconOwnership
from app.use_cases.identity.permissions.checks import PermissionResources
from app.use_cases.identity.permissions.grants import (
    GrantResourcePermission,
    ListResourcePermissions,
    RevokeResourcePermission,
)
from app.use_cases.identity.telegram.commands import ReadTelegramMenu


class IdentityComposition:
    def identity_factories(self) -> dict[type, Callable[[], object]]:
        return {
            RegisterUser: self.make_register_user,
            ReadUser: self.make_read_user,
            ListUsers: self.make_list_users,
            ChangeUserLogin: self.make_change_user_login,
            PromoteAdmin: self.make_promote_admin,
            RevokeAdmin: self.make_revoke_admin,
            BlockUser: self.make_block_user,
            UnblockUser: self.make_unblock_user,
            EnsureGrafanaOrganization: self.make_ensure_grafana_organization,
            CreateGrafanaTicket: self.make_create_grafana_ticket,
            RedeemGrafanaTicket: self.make_redeem_grafana_ticket,
            AuthorizeGrafanaClient: self.make_authorize_grafana_client,
            ExchangeGrafanaCode: self.make_exchange_grafana_code,
            ReadGrafanaProfile: self.make_read_grafana_profile,
            IssueGrafanaToken: self.make_issue_grafana_token,
            IssueLoginChallenge: self.make_issue_login_challenge,
            AuthenticateUser: self.make_authenticate_user,
            OfferTelegramVerification: self.make_offer_telegram_verification,
            VerifyTelegramAccount: self.make_verify_telegram_account,
            GrantResourcePermission: self.make_grant_resource_permission,
            ListResourcePermissions: self.make_list_resource_permissions,
            RevokeResourcePermission: self.make_revoke_resource_permission,
            PermissionResources: self.make_permission_resources,
            ReadIcon: self.make_read_icon,
            UploadIcon: self.make_upload_icon,
            IconOwnership: self.make_icon_ownership,
            ReadTelegramMenu: self.make_read_telegram_menu,
        }

    def make_register_user(self) -> RegisterUser:
        return RegisterUser(
            identity=self.identity,
            ensure_grafana_organization=self.resolve(
                EnsureGrafanaOrganization
            ),
            icon_repository=self.icon_repository,
            images=IconImage(),
            notification_settings_repository=self.notification_settings_repository,
            runtime=runtime,
            signature=self.signature,
            user_repository=self.user_repository,
        )

    def make_read_user(self) -> ReadUser:
        return ReadUser(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_list_users(self) -> ListUsers:
        return ListUsers(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_change_user_login(self) -> ChangeUserLogin:
        return ChangeUserLogin(
            identity=self.identity,
            name_policy=self.name_policy,
            user_repository=self.user_repository,
        )

    def make_promote_admin(self) -> PromoteAdmin:
        return PromoteAdmin(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_revoke_admin(self) -> RevokeAdmin:
        return RevokeAdmin(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_block_user(self) -> BlockUser:
        return BlockUser(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_unblock_user(self) -> UnblockUser:
        return UnblockUser(
            identity=self.identity, user_repository=self.user_repository
        )

    def make_ensure_grafana_organization(self) -> EnsureGrafanaOrganization:
        return EnsureGrafanaOrganization(
            grafana_repository=self.grafana_repository,
            user_repository=self.user_repository,
        )

    def make_create_grafana_ticket(self) -> CreateGrafanaTicket:
        return CreateGrafanaTicket(
            grafana_tickets=self.processes.grafana_tickets,
            issue_grafana_token=self.resolve(IssueGrafanaToken),
            runtime=runtime,
        )

    def make_redeem_grafana_ticket(self) -> RedeemGrafanaTicket:
        return RedeemGrafanaTicket(self.processes.grafana_tickets, runtime)

    def make_authorize_grafana_client(self) -> AuthorizeGrafanaClient:
        return AuthorizeGrafanaClient(
            identity=self.identity,
            client=GrafanaClient(
                client_id=GrafanaClient.REGISTERED_CLIENT_ID,
                redirect_uri=f"{settings.pu_link}{GrafanaSessionCookie.CALLBACK_PATH}",
            ),
            ensure_organization=self.resolve(EnsureGrafanaOrganization),
            grants=self.processes.grafana_grants,
            read_user=self.resolve(ReadUser),
            runtime=runtime,
        )

    def make_exchange_grafana_code(self) -> ExchangeGrafanaCode:
        return ExchangeGrafanaCode(self.processes.grafana_grants)

    def make_read_grafana_profile(self) -> ReadGrafanaProfile:
        return ReadGrafanaProfile(self.processes.grafana_grants, runtime)

    def make_issue_grafana_token(self) -> IssueGrafanaToken:
        return IssueGrafanaToken(identity=self.identity, tokens=self.tokens)

    def make_issue_login_challenge(self) -> IssueLoginChallenge:
        return IssueLoginChallenge(
            identity=self.identity,
            challenge_service=LoginChallenges(
                self.user_repository,
                JwtChallengeTokens(settings.pu_secret_key, settings.pu_domain),
                self.signature,
                self.one_time_values,
            ),
            user_repository=self.user_repository,
        )

    def make_authenticate_user(self) -> AuthenticateUser:
        return AuthenticateUser(
            identity=self.identity,
            challenge_service=LoginChallenges(
                self.user_repository,
                JwtChallengeTokens(settings.pu_secret_key, settings.pu_domain),
                self.signature,
                self.one_time_values,
            ),
            tokens=self.tokens,
        )

    def make_offer_telegram_verification(self) -> OfferTelegramVerification:
        return OfferTelegramVerification(
            identity=self.identity,
            runtime=runtime,
            verifications=self.one_time_values,
        )

    def make_verify_telegram_account(self) -> VerifyTelegramAccount:
        return VerifyTelegramAccount(
            user_repository=self.user_repository,
            verifications=self.one_time_values,
        )

    def make_grant_resource_permission(self) -> GrantResourcePermission:
        return GrantResourcePermission(
            identity=self.identity,
            permission_repository=self.permission_repository,
            permission_resources=self.resolve(PermissionResources),
        )

    def make_list_resource_permissions(self) -> ListResourcePermissions:
        return ListResourcePermissions(
            identity=self.identity,
            permission_repository=self.permission_repository,
            permission_resources=self.resolve(PermissionResources),
        )

    def make_revoke_resource_permission(self) -> RevokeResourcePermission:
        return RevokeResourcePermission(
            identity=self.identity,
            permission_repository=self.permission_repository,
        )

    def make_permission_resources(self) -> PermissionResources:
        return PermissionResources()

    def make_read_icon(self) -> ReadIcon:
        return ReadIcon(icon_repository=self.icon_repository)

    def make_upload_icon(self) -> UploadIcon:
        return UploadIcon(
            icon_ownership=self.resolve(IconOwnership),
            icon_repository=self.icon_repository,
            images=IconImage(),
        )

    def make_icon_ownership(self) -> IconOwnership:
        return IconOwnership(
            identity=self.identity,
            instance_settings_repository=self.instance_settings_repository,
            unit_group_repository=self.unit_group_repository,
            unit_repository=self.unit_repository,
            user_repository=self.user_repository,
        )

    def make_read_telegram_menu(self) -> ReadTelegramMenu:
        return ReadTelegramMenu(
            runtime=runtime, user_repository=self.user_repository
        )
