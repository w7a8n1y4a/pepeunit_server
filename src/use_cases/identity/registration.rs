use std::future::Future;

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use super::{
    accounts::{UserProfiles, user_not_found},
    authorization::Authorization,
    icons::IconImages,
};
use crate::entities::identity::{
    Agent, AgentType, UserRole, UserStatus, accounts::UserProfile, icons::IconContent,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct PublicIdentity {
    pub key: String,
    pub digest: String,
}

pub struct UserQuota {
    pub count: i64,
    pub limit: i32,
}

impl UserQuota {
    pub fn check(&self) -> Result<(), Fault> {
        if self.count < i64::from(self.limit) {
            return Ok(());
        }
        Err(Fault::user_invalid(
            ErrorCode::UserCountLimit,
            format!("User count is {}, the limit is {}", self.count, self.limit),
        ))
    }
}

pub trait IdentityEnrollment: Send + Sync {
    fn canonical_key(&self, key: &str) -> Result<PublicIdentity, Fault>;
}

pub trait AccountRegistration: UserProfiles {
    fn quota(&self) -> impl Future<Output = Result<UserQuota>> + Send;
    fn register(
        &self,
        key: PublicIdentity,
        icon: IconContent,
        at: NaiveDateTime,
    ) -> impl Future<Output = Result<UserProfile, ApplicationError>> + Send;
}

pub struct RegisterUser<R, V, I> {
    pub store: R,
    pub signatures: V,
    pub images: I,
}

impl<R: AccountRegistration, V: IdentityEnrollment, I: IconImages> RegisterUser<R, V, I> {
    pub async fn execute(&self, agent: &Agent, key: &str) -> Result<UserProfile, ApplicationError> {
        Authorization(agent).require(&[AgentType::Bot])?;
        let identity = self.signatures.canonical_key(key)?;
        self.store.quota().await?.check()?;
        let created_at = Utc::now().naive_utc();
        let icon = self.images.generate(identity.key.clone()).await?;
        self.store.register(identity, icon, created_at).await
    }
}

#[derive(Clone, Copy)]
pub enum AccessChange {
    Role(UserRole),
    Status(UserStatus),
}

pub trait AccountAccess: UserProfiles {
    fn set_access(
        &self,
        user: Uuid,
        change: AccessChange,
    ) -> impl Future<Output = Result<Option<UserProfile>>> + Send;
}

pub trait RefreshAccountMenu: Send + Sync {
    fn schedule_refresh(&self, user: &UserProfile);
}

pub struct ChangeAccountAccess<R, B> {
    pub store: R,
    pub menu: B,
}

impl<R: AccountAccess, B: RefreshAccountMenu> ChangeAccountAccess<R, B> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        change: AccessChange,
    ) -> Result<UserProfile, ApplicationError> {
        let required_role = match change {
            AccessChange::Role(_) => UserRole::Owner,
            AccessChange::Status(_) => UserRole::Admin,
        };
        Authorization(agent).user(required_role)?;
        let profile = self
            .store
            .set_access(uuid, change)
            .await?
            .ok_or_else(user_not_found)?;
        self.menu.schedule_refresh(&profile);
        Ok(profile)
    }
}
