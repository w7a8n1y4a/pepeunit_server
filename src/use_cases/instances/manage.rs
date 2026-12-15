use std::future::Future;

use anyhow::Result;
use serde_json::{Map, Value};

use crate::entities::identity::{Agent, UserRole};
use crate::entities::instances::settings::InstanceSettings;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;

pub struct InstanceSettingsChanges(pub Map<String, Value>);

pub trait InstanceSettingsPatch: Send + Sync {
    fn apply(
        &self,
        current: &InstanceSettings,
        changes: InstanceSettingsChanges,
    ) -> Result<InstanceSettings, ApplicationError>;
}

pub trait InstanceSettingsWrites: Send + Sync {
    type Locked: LockedInstanceSettings;

    fn lock_settings(&self) -> impl Future<Output = Result<Option<Self::Locked>>> + Send;
}

pub trait LockedInstanceSettings: Send + Sync {
    fn settings(&self) -> &InstanceSettings;
    fn save(
        self,
        settings: InstanceSettings,
        fill_empty_pipes: bool,
    ) -> impl Future<Output = Result<InstanceSettings>> + Send;
}

pub struct ChangeInstanceSettings<R, P, N> {
    pub store: R,
    pub documents: P,
    pub notifier: N,
}

pub(super) fn settings_not_found() -> Fault {
    Fault::invalid(
        ErrorCode::InstanceSettingsNotFound,
        "InstanceSettings does not exist",
    )
}

impl<R: InstanceSettingsWrites, P: InstanceSettingsPatch, N: ProcessorNotifier>
    ChangeInstanceSettings<R, P, N>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        changes: InstanceSettingsChanges,
    ) -> Result<InstanceSettings, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let locked = self
            .store
            .lock_settings()
            .await?
            .ok_or_else(settings_not_found)?;
        let mut updated = self.documents.apply(locked.settings(), changes)?;
        updated
            .normalize()
            .map_err(|(code, message)| Fault::instance_invalid(code, message))?;
        let fill_empty_pipes =
            !locked.settings().default_last_value_enabled() && updated.default_last_value_enabled();
        let settings = locked.save(updated, fill_empty_pipes).await?;
        if fill_empty_pipes {
            self.notifier.reload().await;
        }
        Ok(settings)
    }
}
