use std::future::Future;

use anyhow::Result;
use chrono::Utc;
use uuid::Uuid;

use super::{AgentAccounts, AgentTokens, ResolveAgent, authorization::Authorization};
use crate::entities::identity::UserRole;
use crate::entities::identity::icons::{IconContent, IconMetadata, IconTarget, IconTargetKind};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

pub trait IconStore: Send + Sync {
    fn icon_contents(
        &self,
        uuids: &[Uuid],
    ) -> impl Future<Output = Result<Vec<(Uuid, IconContent)>>> + Send;
}

pub trait IconImages: Send + Sync {
    fn generate(&self, seed: String) -> impl Future<Output = Result<IconContent>> + Send;
    fn read(
        &self,
        content: Vec<u8>,
    ) -> impl Future<Output = Result<IconContent, ApplicationError>> + Send;
}

pub trait IconReplacements: Send + Sync {
    type Locked: LockedIconTarget;

    fn lock_icon_target(
        &self,
        target: IconTarget,
    ) -> impl Future<Output = Result<Option<Self::Locked>>> + Send;
}

pub trait LockedIconTarget: Send {
    fn creator(&self) -> Option<Uuid>;
    fn replace(self, image: IconContent) -> impl Future<Output = Result<IconMetadata>> + Send;
}

pub struct ReadIcon<R>(pub R);
pub struct ReadIcons<R>(pub R);

pub struct UploadIcon<R, T, I> {
    pub identity: ResolveAgent<T, R>,
    pub images: I,
    pub icons: R,
}

impl<R: IconStore> ReadIcon<R> {
    pub async fn execute(&self, uuid: Uuid) -> Result<IconContent, ApplicationError> {
        self.0
            .icon_contents(&[uuid])
            .await?
            .pop()
            .map(|(_, icon)| icon)
            .ok_or_else(|| Fault::invalid(ErrorCode::IconNotFound, "Icon does not exist").into())
    }
}

impl<R: IconStore> ReadIcons<R> {
    pub const MAX_COUNT: usize = 50;

    pub async fn execute(
        &self,
        uuids: &[Uuid],
    ) -> Result<Vec<(Uuid, IconContent)>, ApplicationError> {
        if uuids.len() > Self::MAX_COUNT {
            return Err(Fault::invalid(
                ErrorCode::PaginationLimitTooLarge,
                format!("limit must be <= {}", Self::MAX_COUNT),
            )
            .into());
        }
        if uuids.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self.0.icon_contents(uuids).await?)
    }
}

impl<R: IconReplacements + AgentAccounts, T: AgentTokens, I: IconImages> UploadIcon<R, T, I> {
    pub async fn execute(
        &self,
        token: Option<&str>,
        target: IconTarget,
        content: Vec<u8>,
    ) -> Result<IconMetadata, ApplicationError> {
        if content.len() > IconContent::MAX_BYTES {
            return Err(
                Fault::invalid(ErrorCode::IconTooLarge, "Image is larger than 128KB").into(),
            );
        }
        let image = self.images.read(content).await?;
        let session = self.identity.execute(token, Utc::now()).await?;
        let authorization = Authorization(&session.agent);
        let role = if target.kind == IconTargetKind::Instance {
            UserRole::Owner
        } else {
            UserRole::User
        };
        let user = authorization.user(role)?;
        if target.kind == IconTargetKind::User && user.uuid != target.uuid {
            return Err(Fault::forbidden(
                ErrorCode::AccessIconOwnerOnly,
                "Only the user can change this icon",
            )
            .into());
        }
        let locked = self
            .icons
            .lock_icon_target(target)
            .await?
            .ok_or_else(|| target_missing(target.kind))?;
        if target.kind == IconTargetKind::Unit {
            authorization.check_creator(locked.creator(), target.kind.as_wire())?;
        }
        Ok(locked.replace(image).await?)
    }
}

fn target_missing(kind: IconTargetKind) -> Fault {
    let (code, message) = match kind {
        IconTargetKind::User => (ErrorCode::UserNotFound, "User does not exist"),
        IconTargetKind::Unit => (ErrorCode::UnitNotFound, "Unit does not exist"),
        IconTargetKind::Instance => (
            ErrorCode::InstanceSettingsNotFound,
            "InstanceSettings does not exist",
        ),
    };
    Fault::invalid(code, message)
}
