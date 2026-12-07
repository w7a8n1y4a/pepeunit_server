use std::{collections::HashMap, future::Future};

use anyhow::Result;
use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use indexmap::IndexMap;
use serde_json::Value;
use uuid::Uuid;

use crate::entities::{
    identity::UserRole,
    instances::monitoring::ResourceMetric,
    notifications::{
        ActivityNotice,
        activity::{
            BackendErrorGroup, InstanceDailySummary, ResourceLimitReport, UnitDailySummary,
            UnitErrorCount,
        },
    },
    telemetry::logs::LogTopic,
};
use crate::use_cases::{
    devices::unit_logs::UnitLogTopics,
    errors::ApplicationError,
    identity::{OwnerAccount, accounts::user_not_found},
    notifications::{NotificationInbox, NotificationRuntime},
};

pub struct ScheduledRecipient {
    pub uuid: Uuid,
    pub role: UserRole,
}

pub struct ActivityReport {
    pub uuid: Uuid,
    pub recipient: Uuid,
    pub kind: ActivityNotice,
    pub at: NaiveDateTime,
    pub data: Value,
}

pub trait ActivityReports: Send + Sync {
    fn record_reports(
        &self,
        reports: Vec<ActivityReport>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn recent_report(
        &self,
        kind: ActivityNotice,
        since: NaiveDateTime,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub trait ScheduledReports: ActivityReports + NotificationRuntime + UnitLogTopics {
    fn scheduled_recipients(
        &self,
        time: &str,
    ) -> impl Future<Output = Result<Vec<ScheduledRecipient>>> + Send;
    fn recipient_units(
        &self,
        user: Uuid,
    ) -> impl Future<Output = Result<Vec<(Uuid, String)>>> + Send;
}

pub trait BackendErrorLogs: Send + Sync {
    fn error_groups(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<BackendErrorGroup>>> + Send;
}

pub trait UnitErrorLogs: Send + Sync {
    fn unit_error_counts(
        &self,
        topics: &[LogTopic],
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> impl Future<Output = Result<HashMap<Uuid, i64>>> + Send;
}

pub struct GenerateScheduledNotifications<R, B, U> {
    pub store: R,
    pub backend_logs: B,
    pub unit_logs: U,
}

pub struct NotifyResourceLimits<R>(pub R);

impl<R: ScheduledReports, B: BackendErrorLogs, U: UnitErrorLogs>
    GenerateScheduledNotifications<R, B, U>
{
    const ERROR_GROUPS: usize = 3;
    const TOP_UNITS: usize = 10;
    const LOG_WINDOW: TimeDelta = TimeDelta::days(1);

    fn report_uuid(recipient: Uuid, kind: ActivityNotice, moment: DateTime<Utc>) -> Uuid {
        let slot = moment.format("%Y-%m-%dT%H:%M");
        let key = format!(
            "pepeunit/scheduled-report/{recipient}/{}/{slot}",
            kind.as_wire()
        );
        Uuid::new_v5(&Uuid::NAMESPACE_OID, key.as_bytes())
    }

    pub async fn execute(&self, moment: DateTime<Utc>) -> Result<()> {
        if !self.store.notifications_enabled().await? {
            return Ok(());
        }
        let users = self
            .store
            .scheduled_recipients(&moment.format("%H:%M").to_string())
            .await?;
        let mut reports = match self.instance_summary(&users, moment).await {
            Ok(reports) => reports,
            Err(error) => {
                tracing::warn!(%error, "Cannot generate the daily instance summary");
                Vec::new()
            }
        };
        for user in users {
            match self.unit_summary(user.uuid, moment).await {
                Ok(report) => reports.extend(report),
                Err(error) => {
                    tracing::warn!(user = %user.uuid, %error, "Cannot generate a daily Unit summary")
                }
            }
        }
        self.store.record_reports(reports).await
    }

    async fn instance_summary(
        &self,
        users: &[ScheduledRecipient],
        moment: DateTime<Utc>,
    ) -> Result<Vec<ActivityReport>> {
        let admins = users.iter().filter(|user| user.role >= UserRole::Admin);
        if admins.clone().next().is_none() {
            return Ok(Vec::new());
        }
        let errors = self.backend_logs.error_groups(Self::ERROR_GROUPS).await?;
        let data = serde_json::to_value(InstanceDailySummary { errors })?;
        Ok(admins
            .map(|user| ActivityReport {
                uuid: Self::report_uuid(user.uuid, ActivityNotice::InstanceDailyState, moment),
                recipient: user.uuid,
                kind: ActivityNotice::InstanceDailyState,
                at: moment.naive_utc(),
                data: data.clone(),
            })
            .collect())
    }

    async fn unit_summary(
        &self,
        recipient: Uuid,
        moment: DateTime<Utc>,
    ) -> Result<Option<ActivityReport>> {
        let units = self.store.recipient_units(recipient).await?;
        if units.is_empty() {
            return Ok(None);
        }
        let uuids: Vec<_> = units.iter().map(|(uuid, _)| *uuid).collect();
        let topics = self.store.log_topics(&uuids).await?;
        let counts = self
            .unit_logs
            .unit_error_counts(&topics, moment - Self::LOG_WINDOW, moment)
            .await?;
        let mut units: Vec<_> = units
            .into_iter()
            .map(|(uuid, name)| UnitErrorCount {
                unit_name: name,
                error_count: counts.get(&uuid).copied().unwrap_or_default(),
            })
            .collect();
        units.sort_by_key(|unit| std::cmp::Reverse(unit.error_count));
        units.truncate(Self::TOP_UNITS);
        let data = serde_json::to_value(UnitDailySummary { units })?;
        Ok(Some(ActivityReport {
            uuid: Self::report_uuid(recipient, ActivityNotice::UnitDailySummary, moment),
            recipient,
            kind: ActivityNotice::UnitDailySummary,
            at: moment.naive_utc(),
            data,
        }))
    }
}

impl<R: ActivityReports + NotificationInbox + OwnerAccount> NotifyResourceLimits<R> {
    const LIMIT_PERCENT: f64 = 90.0;
    const ALERT_INTERVAL: TimeDelta = TimeDelta::minutes(15);

    pub async fn execute(
        &self,
        then: DateTime<Utc>,
        metrics: impl IntoIterator<Item = (ResourceMetric, f64)>,
    ) -> Result<(), ApplicationError> {
        let metrics: IndexMap<_, _> = metrics
            .into_iter()
            .filter(|(_, percent)| *percent > Self::LIMIT_PERCENT)
            .collect();
        if metrics.is_empty() {
            return Ok(());
        }
        let kind = ActivityNotice::InstanceResourceLimit;
        if self
            .0
            .recent_report(kind, then.naive_utc() - Self::ALERT_INTERVAL)
            .await?
        {
            return Ok(());
        }
        let recipient = self.0.owner_uuid().await?.ok_or_else(user_not_found)?;
        self.0.notification_settings(recipient).await?;
        let data =
            serde_json::to_value(ResourceLimitReport { metrics }).map_err(anyhow::Error::new)?;
        self.0
            .record_reports(vec![ActivityReport {
                uuid: Uuid::new_v4(),
                recipient,
                kind,
                at: then.naive_utc(),
                data,
            }])
            .await?;
        Ok(())
    }
}
