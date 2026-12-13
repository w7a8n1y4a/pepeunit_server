use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType, UserRole, accounts::UserProfile};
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
    ) -> impl Future<Output = Result<Paged<UserProfile>>> + Send;
    fn put_login(
        &self,
        uuid: Uuid,
        login: &str,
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

pub struct UserFilter {
    pub uuids: Vec<Uuid>,
    pub search: String,
    pub roles: Vec<String>,
    pub statuses: Vec<String>,
    pub order: SortOrder,
}

pub struct ReadUser<R>(pub R);
pub struct ListUsers<R>(pub R);
pub struct ChangeLogin<R>(pub R);

impl<R: UserProfiles> ReadUser<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<UserProfile, ApplicationError> {
        Authorization(agent).require(&[AgentType::User])?;
        self.0
            .find(uuid)
            .await?
            .ok_or_else(|| user_not_found().into())
    }
}

impl<R: UserProfiles> ListUsers<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filters: UserFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UserProfile>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        Authorization(agent).user(UserRole::User)?;
        Ok(self.0.list(&filters, page).await?)
    }
}

impl<R: UserProfiles> ChangeLogin<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        login: Option<&str>,
    ) -> Result<UserProfile, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        authorization.check_creator(Some(uuid), "User")?;
        let profile = self.0.find(uuid).await?.ok_or_else(user_not_found)?;
        let Some(login) = login.filter(|login| !login.is_empty()) else {
            return Ok(profile);
        };
        if !NamePolicy::allows(login) {
            return Err(
                Fault::user_invalid(ErrorCode::UserLoginInvalid, "Login is not correct").into(),
            );
        }
        self.0
            .put_login(uuid, login)
            .await?
            .ok_or_else(|| user_not_found().into())
    }
}

pub(crate) fn user_not_found() -> Fault {
    Fault::invalid(ErrorCode::UserNotFound, "User does not exist")
}
