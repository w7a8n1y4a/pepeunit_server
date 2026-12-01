use crate::entities::identity::{Agent, AgentType, UserAgent, UserRole};
use crate::entities::repositories::Repository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::Fault;

pub struct Authorization<'a>(pub &'a Agent);

impl Authorization<'_> {
    pub fn check_creator(&self, creator: Option<Uuid>, entity: &'static str) -> Result<(), Fault> {
        if let Agent::User(user) = self.0
            && Some(user.uuid) != creator
        {
            return Err(Fault::forbidden(
                ErrorCode::AccessNotCreator,
                format!(
                    "{} is not creator this entity - {entity}.",
                    self.0.class_name()
                ),
            ));
        }
        Ok(())
    }

    pub fn view_repository(&self, repository: &Repository) -> Result<(), Fault> {
        if matches!(self.0, Agent::Bot) && !repository.is_public_repository {
            return Err(Fault::forbidden(
                ErrorCode::AccessPrivateRepo,
                "Private Repo is not allowed",
            ));
        }
        Ok(())
    }

    pub fn require(&self, allowed: &[AgentType]) -> Result<(), Fault> {
        if allowed.contains(&self.0.kind()) {
            return Ok(());
        }
        let allowed = allowed
            .iter()
            .map(|kind| kind.description())
            .collect::<Vec<_>>()
            .join(", ");
        Err(Fault::forbidden(
            ErrorCode::AccessAgentTypeNotAllowed,
            format!(
                "{} access not allowed, only for [{allowed}]",
                self.0.class_name()
            ),
        ))
    }

    pub fn user(&self, minimum_role: UserRole) -> Result<UserAgent, Fault> {
        if let Agent::User(user) = *self.0 {
            if user.role >= minimum_role {
                return Ok(user);
            }
            return Err(Fault::forbidden(
                ErrorCode::AccessRoleNotAllowed,
                format!(
                    "{} access not allowed, only for [{}]",
                    self.0.class_name(),
                    minimum_role.description()
                ),
            ));
        }
        Err(Fault::forbidden(
            ErrorCode::AccessAgentTypeNotAllowed,
            format!(
                "{} access not allowed, only for [{}]",
                self.0.class_name(),
                AgentType::User.description()
            ),
        ))
    }
}
use uuid::Uuid;
