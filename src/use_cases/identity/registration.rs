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
    Agent, AgentType, UserRole,
    accounts::{AccessChange, UserProfile},
    icons::IconContent,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct PublicIdentity {
    pub key: String,
    pub digest: String,
}

pub struct UserQuota {
    pub enabled: bool,
    pub count: i64,
    pub limit: i32,
}

impl UserQuota {
    pub fn check(&self) -> Result<(), Fault> {
        if !self.enabled {
            return Err(Fault::forbidden(
                ErrorCode::RegistrationClosed,
                "Registration is closed",
            ));
        }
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
        Authorization(agent).user(change.required_role())?;
        if change.restricts_owner()
            && self
                .store
                .find(uuid)
                .await?
                .ok_or_else(user_not_found)?
                .role
                == UserRole::Owner
        {
            return Err(owner_access_protected().into());
        }
        let Some(profile) = self.store.set_access(uuid, change).await? else {
            if change.restricts_owner() && self.store.find(uuid).await?.is_some() {
                return Err(owner_access_protected().into());
            }
            return Err(user_not_found().into());
        };
        self.menu.schedule_refresh(&profile);
        Ok(profile)
    }
}

fn owner_access_protected() -> Fault {
    Fault::forbidden(
        ErrorCode::AccessRoleNotAllowed,
        "Cannot block the instance Owner or change their role",
    )
}
