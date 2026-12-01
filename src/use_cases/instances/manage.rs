use std::future::Future;

use anyhow::Result;
use serde_json::{Map, Value};

use crate::entities::identity::{Agent, UserRole};
use crate::entities::instances::settings::InstanceSettings;
use crate::entities::shared::error_code::ErrorCode;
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
    ) -> impl Future<Output = Result<InstanceSettings>> + Send;
}

pub struct ChangeInstanceSettings<R, P> {
    pub store: R,
    pub documents: P,
    pub has_grafana_credentials: bool,
}

pub(super) fn settings_not_found() -> Fault {
    Fault::invalid(
        ErrorCode::InstanceSettingsNotFound,
        "InstanceSettings does not exist",
    )
}

impl<R: InstanceSettingsWrites, P: InstanceSettingsPatch> ChangeInstanceSettings<R, P> {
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
        if updated.grafana_enabled() && !self.has_grafana_credentials {
            return Err(Fault::instance_invalid(
                ErrorCode::InstanceSettingsGrafanaCredentials,
                "Grafana admin credentials are empty, pu_ff_grafana_integration_enable stays off",
            )
            .into());
        }
        Ok(locked.save(updated).await?)
    }
}
