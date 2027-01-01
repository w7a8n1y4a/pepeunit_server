use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::identity::{Agent, UserRole, accounts::UserProfile};
use crate::entities::shared::{error_code::ErrorCode, name::NamePolicy};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

use super::authorization::Authorization;

pub trait UserProfiles: Send + Sync {
    fn find(&self, uuid: Uuid) -> impl Future<Output = Result<Option<UserProfile>>> + Send;
    fn list(
        &self,
        filters: &UserFilter,
        page: Page,
        balance_reader: Option<Uuid>,
    ) -> impl Future<Output = Result<Paged<ListedUser>>> + Send;
    fn update_profile(
        &self,
        uuid: Uuid,
        changes: ProfileChanges,
    ) -> impl Future<Output = Result<Option<UserProfile>>> + Send;
}

pub trait InstanceOwnerStore: Send + Sync {
    fn set_owner(&self, uuid: Uuid) -> impl Future<Output = Result<Option<UserProfile>>> + Send;
}

pub struct AssignInstanceOwner<R>(pub R);

impl<R: InstanceOwnerStore> AssignInstanceOwner<R> {
    pub async fn execute(&self, uuid: Uuid) -> Result<UserProfile, ApplicationError> {
        self.0
            .set_owner(uuid)
            .await?
            .ok_or_else(|| user_not_found().into())
    }
}

pub struct ListedUser {
    pub profile: UserProfile,
    pub balance: Option<ListedBalance>,
}

#[derive(serde::Serialize)]
pub struct ListedBalance {
    pub bonus_balance_wei: String,
    pub main_balance_wei: String,
}

pub struct UserFilter {
    pub uuids: Vec<Uuid>,
    pub search: String,
    pub roles: Vec<String>,
    pub statuses: Vec<String>,
    pub order: SortOrder,
}

pub struct ReadUser<R>(pub R);
pub struct ListUsers<R>(pub R);
pub struct ChangeProfile<R>(pub R);

#[derive(Default)]
pub struct ProfileChanges {
    pub login: Option<String>,
    pub language: Option<String>,
    pub time_zone: Option<i16>,
    pub font: Option<String>,
}

impl<R: UserProfiles> ReadUser<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<UserProfile, ApplicationError> {
        let reader = Authorization(agent).user(UserRole::User)?;
        let mut profile = self.0.find(uuid).await?.ok_or_else(user_not_found)?;
        if reader.uuid != uuid {
            profile.language = None;
            profile.time_zone = None;
            profile.font = None;
        }
        Ok(profile)
    }
}

impl<R: UserProfiles> ListUsers<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filters: UserFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<ListedUser>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let reader = Authorization(agent).user(UserRole::User)?;
        let balance_reader = (reader.role == UserRole::Owner).then_some(reader.uuid);
        Ok(self.0.list(&filters, page, balance_reader).await?)
    }
}

impl<R: UserProfiles> ChangeProfile<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        changes: ProfileChanges,
    ) -> Result<UserProfile, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        authorization.check_creator(Some(uuid), "User")?;
        if changes
            .login
            .as_deref()
            .is_some_and(|login| !login.is_empty() && !NamePolicy::allows(login))
        {
            return Err(
                Fault::user_invalid(ErrorCode::UserLoginInvalid, "Login is not correct").into(),
            );
        }
        if changes
            .language
            .as_deref()
            .is_some_and(|language| !UserProfile::LANGUAGES.contains(&language))
        {
            return Err(Fault::user_invalid(
                ErrorCode::UserLanguageInvalid,
                "Unsupported language",
            )
            .into());
        }
        if changes
            .time_zone
            .is_some_and(|offset| !UserProfile::TIME_ZONES.contains(&offset))
        {
            return Err(Fault::user_invalid(
                ErrorCode::UserTimeZoneInvalid,
                "Unsupported UTC offset in minutes",
            )
            .into());
        }
        if changes
            .font
            .as_deref()
            .is_some_and(|font| !UserProfile::FONTS.contains(&font))
        {
            return Err(Fault::user_invalid(ErrorCode::UserFontInvalid, "Unsupported font").into());
        }
        let profile = if changes.login.is_none()
            && changes.language.is_none()
            && changes.time_zone.is_none()
            && changes.font.is_none()
        {
            self.0.find(uuid).await?
        } else {
            self.0.update_profile(uuid, changes).await?
        };
        profile.ok_or_else(|| user_not_found().into())
    }
}

pub(crate) fn user_not_found() -> Fault {
    Fault::invalid(ErrorCode::UserNotFound, "User does not exist")
}
