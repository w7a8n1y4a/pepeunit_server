pub mod transactions;

use super::{
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
    instances::metering::{HourUsage, MeterHour, MeteredHistory, MeteredUnits},
    pagination::Page,
};
use crate::entities::{
    billing::{Rate, valid_wei},
    identity::{Agent, UserRole},
    operations::calibration::CalibrationHistory,
    shared::error_code::ErrorCode,
};
use anyhow::{Context, Result};
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use serde::Serialize;
use std::future::Future;
use uuid::Uuid;

#[derive(Serialize)]
pub struct Balance {
    pub is_billing_enabled: bool,
    pub eth_address: Option<String>,
    pub eth_bound_at: Option<DateTime<Utc>>,
    pub instance_eth_address: Option<String>,
    pub bonus_balance_wei: String,
    pub main_balance_wei: String,
    pub is_billing_bonus_only: bool,
    pub billing_daily_limit_wei: String,
    pub spent_today_wei: String,
    pub daily_bonus_wei: String,
    pub base_message_price_wei: Option<String>,
    pub base_storage_price_wei: Option<String>,
}

pub enum History {
    Deposits,
    Hours,
}

pub trait BillingAvailability: Send + Sync {
    fn billing_enabled(&self) -> impl Future<Output = Result<bool>> + Send;
}

pub fn require_billing(enabled: bool) -> Result<(), Fault> {
    if enabled {
        Ok(())
    } else {
        Err(Fault::feature_disabled())
    }
}

pub trait Accounts: BillingAvailability {
    fn balance(&self, user: Uuid) -> impl Future<Output = Result<Balance>> + Send;
    fn preferences(
        &self,
        user: Uuid,
        bonus_only: bool,
        limit: String,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
    fn history(
        &self,
        user: Uuid,
        kind: History,
        page: Page,
    ) -> impl Future<Output = Result<Vec<serde_json::Value>>> + Send;
    fn grant(
        &self,
        user: Uuid,
        amount: String,
    ) -> impl Future<Output = Result<bool, ApplicationError>> + Send;
    fn announce(&self, text: String) -> impl Future<Output = Result<()>> + Send;
}

pub struct ReadBalance<S>(pub S);
pub struct ReadHistory<S>(pub S);
pub struct SavePreferences<S>(pub S);
pub struct GiveBonus<S>(pub S);
pub struct Announce<S>(pub S);

fn amount(value: &str) -> Result<(), Fault> {
    if valid_wei(value) {
        Ok(())
    } else {
        Err(Fault::invalid(
            ErrorCode::InstanceSettingsInvalid,
            "Expected a non-negative integer amount in wei",
        ))
    }
}

impl<S: Accounts> ReadBalance<S> {
    pub async fn execute(&self, agent: &Agent) -> Result<Balance, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        Ok(self.0.balance(user.uuid).await?)
    }
}

impl<S: Accounts> ReadHistory<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        kind: History,
        page: Page,
    ) -> Result<Vec<serde_json::Value>, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        Ok(self.0.history(user.uuid, kind, page).await?)
    }
}

impl<S: Accounts> SavePreferences<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        bonus_only: bool,
        limit: String,
    ) -> Result<Balance, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        require_billing(self.0.billing_enabled().await?)?;
        amount(&limit)?;
        self.0.preferences(user.uuid, bonus_only, limit).await?;
        Ok(self.0.balance(user.uuid).await?)
    }
}

impl<S: Accounts> GiveBonus<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        user: Uuid,
        value: String,
    ) -> Result<(), ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        require_billing(self.0.billing_enabled().await?)?;
        let magnitude = value.strip_prefix('-').unwrap_or(&value);
        amount(magnitude)?;
        if magnitude == "0" {
            return Err(Fault::invalid(
                ErrorCode::InstanceSettingsInvalid,
                "The bonus adjustment must be non-zero",
            )
            .into());
        }
        if !self.0.grant(user, value).await? {
            return Err(Fault::user_invalid(ErrorCode::UserNotFound, "User not found").into());
        }
        Ok(())
    }
}

impl<S: Accounts> Announce<S> {
    pub async fn execute(&self, agent: &Agent, message: String) -> Result<(), ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let message = message.trim();
        if message.is_empty() || message.chars().count() > 4096 || message.contains('\0') {
            return Err(Fault::invalid(
                ErrorCode::InstanceSettingsInvalid,
                "Announcement must contain 1 to 4096 characters",
            )
            .into());
        }
        Ok(self.0.announce(message.into()).await?)
    }
}

pub trait Ledger: Send + Sync {
    fn save_minute(&self, at: DateTime<Utc>, k: i64) -> impl Future<Output = Result<()>> + Send;

    fn open_hour(
        &self,
        hour: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<DateTime<Utc>>>> + Send;
    fn settle(
        &self,
        hour: DateTime<Utc>,
        usage: HourUsage,
        minutes: Vec<Option<i64>>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn replenish(&self, now: DateTime<Utc>) -> impl Future<Output = Result<()>> + Send;
}

pub struct CloseHour<S, H> {
    pub ledger: S,
    pub meter: MeterHour<S, H>,
}

impl<S: Ledger + MeteredUnits, H: MeteredHistory> CloseHour<S, H> {
    pub async fn execute(&self, now: DateTime<Utc>, boundary: bool) -> Result<()> {
        let hour = now.duration_trunc(TimeDelta::hours(1))?;
        let pending = self.ledger.open_hour(hour).await?;
        let previous = hour - TimeDelta::hours(1);
        if boundary && !pending.contains(&previous) {
            self.meter.execute(previous).await?;
        }
        for start in pending {
            self.ledger.replenish(start).await?;
            let usage = self.meter.execute(start).await?;
            let minutes = usage
                .minute_multipliers
                .iter()
                .map(|v| v.map(|k| (k * Rate::PRECISION as f64).round() as i64))
                .collect::<Vec<_>>();
            anyhow::ensure!(
                minutes
                    .iter()
                    .flatten()
                    .all(|&k| (Rate::PRECISION..=32 * Rate::PRECISION).contains(&(k as u64))),
                "Invalid billing multiplier"
            );
            self.ledger
                .settle(start, usage, minutes)
                .await
                .context("Settle billing hour")?;
        }
        self.ledger.replenish(hour).await
    }
}

#[derive(Serialize)]
pub struct Preview {
    pub samples: Vec<super::instances::metering::LoadSample>,
    pub hours: Vec<super::instances::metering::PreviewHour>,
    pub is_calibrating: bool,
}

pub struct PreviewBilling<H>(pub super::instances::metering::ReadLoad<H>);
impl<H: MeteredHistory> PreviewBilling<H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        is_calibrating: bool,
    ) -> Result<Preview, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let now = Utc::now();
        let (samples, hours) = tokio::try_join!(self.0.samples(now), self.0.preview(now))?;
        Ok(Preview {
            samples,
            hours,
            is_calibrating,
        })
    }
}

pub trait Calibration: Send + Sync {
    fn running(&self) -> bool;
    fn history(&self) -> impl Future<Output = Result<CalibrationHistory>> + Send;
    fn start(&self, owner: Uuid) -> impl Future<Output = Result<Uuid, ApplicationError>> + Send;
}

pub struct ReadCalibration<C>(pub C);
impl<C: Calibration> ReadCalibration<C> {
    pub async fn execute(&self, agent: &Agent) -> Result<CalibrationHistory, ApplicationError> {
        Authorization(agent).user(UserRole::Admin)?;
        Ok(self.0.history().await?)
    }
}

pub struct Calibrate<C>(pub C);
impl<C: Calibration> Calibrate<C> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let owner = Authorization(agent).user(UserRole::Owner)?;
        self.0.start(owner.uuid).await
    }
}

pub struct RecordMinute<S, H> {
    pub ledger: S,
    pub load: super::instances::metering::ReadLoad<H>,
}
impl<S: Ledger, H: MeteredHistory> RecordMinute<S, H> {
    pub async fn execute(&self, now: DateTime<Utc>) -> Result<()> {
        if let Some(k) = self.load.current_multiplier(now).await? {
            self.ledger
                .save_minute(now, (k * Rate::PRECISION as f64).round() as i64)
                .await?;
        }
        Ok(())
    }
}
