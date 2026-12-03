use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::{accounts::user_not_found, authorization::Authorization};
use crate::entities::identity::{Agent, UserAgent, UserRole, UserStatus, accounts::UserProfile};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

pub const START_COMMAND: &str = "start";

#[derive(Clone)]
pub struct TelegramSettings {
    pub enabled: bool,
    pub link: String,
    pub token: String,
    pub proxy: String,
    pub dashboards: bool,
    pub notifications: bool,
    pub mode: TelegramMode,
    pub items_per_page: i32,
    pub entity_header_chars: usize,
    pub commit_chars: usize,
    pub alert_text_limit: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, strum::EnumString)]
pub enum TelegramMode {
    #[strum(serialize = "webhook")]
    Webhook,
    #[strum(serialize = "pooling")]
    Polling,
}

pub struct TelegramVerification {
    pub link: String,
    pub code: String,
}

pub trait TelegramRuntime: Send + Sync {
    fn telegram_settings(&self) -> impl Future<Output = Result<TelegramSettings>> + Send;
}

pub trait TelegramVerificationCodes: Send + Sync {
    fn issue_code(
        &self,
        user: Uuid,
        ttl_seconds: u64,
    ) -> impl Future<Output = Result<String>> + Send;
    fn take_code(&self, code: &str) -> impl Future<Output = Result<Option<String>>> + Send;
}

pub trait TelegramAccounts: Send + Sync {
    fn account_by_chat(
        &self,
        chat: &str,
    ) -> impl Future<Output = Result<Option<UserProfile>>> + Send;
    fn bind_chat(
        &self,
        user: Uuid,
        chat: &str,
    ) -> impl Future<Output = Result<Option<UserProfile>, ApplicationError>> + Send;
}

pub struct OfferTelegramVerification<R, C> {
    pub runtime: R,
    pub codes: C,
}

pub struct VerifyTelegramAccount<R, C> {
    pub accounts: R,
    pub codes: C,
}

pub struct ResolveTelegramAgent<R>(pub R);

pub struct ReadTelegramUpdateSettings<R>(pub R);

impl<R: TelegramRuntime> ReadTelegramUpdateSettings<R> {
    pub async fn execute(
        &self,
        mode: TelegramMode,
        running: &TelegramSettings,
    ) -> Result<Option<TelegramSettings>> {
        let current = self.0.telegram_settings().await?;
        if !current.enabled || (mode == TelegramMode::Webhook && current.mode != mode) {
            return Ok(None);
        }
        Ok(Some(TelegramSettings {
            token: running.token.clone(),
            proxy: running.proxy.clone(),
            ..current
        }))
    }
}

impl<R: TelegramAccounts> ResolveTelegramAgent<R> {
    pub async fn execute(&self, chat: &str) -> Result<Agent, ApplicationError> {
        let account = self.0.account_by_chat(chat).await?.ok_or_else(|| {
            Fault::forbidden(ErrorCode::AccessUserNotFound, "User does not exist")
        })?;
        if account.status == UserStatus::Blocked {
            return Err(Fault::forbidden(ErrorCode::AccessUserBlocked, "User is blocked").into());
        }
        Ok(Agent::User(UserAgent {
            uuid: account.uuid,
            role: account.role,
        }))
    }
}

impl<R: TelegramRuntime, C: TelegramVerificationCodes> OfferTelegramVerification<R, C> {
    const TTL_SECONDS: u64 = 60;

    pub async fn execute(&self, agent: &Agent) -> Result<TelegramVerification, ApplicationError> {
        let settings = self.runtime.telegram_settings().await?;
        if !settings.enabled {
            return Err(Fault::feature_disabled().into());
        }
        let user = Authorization(agent).user(UserRole::User)?;
        let code = self.codes.issue_code(user.uuid, Self::TTL_SECONDS).await?;
        Ok(TelegramVerification {
            link: settings.link,
            code,
        })
    }
}

impl<R: TelegramAccounts, C: TelegramVerificationCodes> VerifyTelegramAccount<R, C> {
    pub async fn execute(&self, chat: &str, code: &str) -> Result<UserProfile, ApplicationError> {
        let text = self.codes.take_code(code).await?.ok_or_else(|| {
            Fault::invalid(
                ErrorCode::UserVerificationCodeNotFound,
                "VerificationCode does not exist",
            )
        })?;
        let user = Uuid::try_parse(&text).map_err(|_| {
            Fault::invalid(
                ErrorCode::UserUuidInvalid,
                format!("User '{text}' is not a UUID"),
            )
        })?;
        let profile = self
            .accounts
            .bind_chat(user, chat)
            .await?
            .ok_or_else(user_not_found)?;
        Ok(profile)
    }
}

#[derive(Clone, Default, serde::Deserialize, serde::Serialize, PartialEq, Eq)]
pub struct MenuAccess {
    pub role: Option<UserRole>,
    pub dashboards: bool,
    pub notifications: bool,
    #[serde(default)]
    pub blocked: bool,
}

pub struct ReadTelegramMenu<R>(pub R);

impl<R: TelegramAccounts + TelegramRuntime> ReadTelegramMenu<R> {
    pub async fn execute(&self, chat: &str) -> Result<Option<(TelegramSettings, MenuAccess)>> {
        let settings = self.0.telegram_settings().await?;
        if !settings.enabled {
            return Ok(None);
        }
        let access = match self.0.account_by_chat(chat).await? {
            Some(account) if account.status == UserStatus::Active => MenuAccess {
                role: Some(account.role),
                dashboards: settings.dashboards,
                notifications: settings.notifications,
                blocked: false,
            },
            Some(_) => MenuAccess {
                blocked: true,
                ..MenuAccess::default()
            },
            None => MenuAccess::default(),
        };
        Ok(Some((settings, access)))
    }
}
