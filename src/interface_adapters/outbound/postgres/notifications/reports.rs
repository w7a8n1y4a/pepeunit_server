use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use sqlx::{QueryBuilder, types::Json};
use uuid::Uuid;

use crate::entities::{
    identity::{UserRole, UserStatus},
    notifications::ActivityNotice,
};
use crate::interface_adapters::outbound::postgres::PostgresStore;
use crate::use_cases::notifications::reports::{
    ActivityReport, ActivityReports, ScheduledRecipient, ScheduledReports, ScheduledUnit,
};

impl ActivityReports for PostgresStore {
    async fn record_reports(&self, reports: Vec<ActivityReport>) -> Result<()> {
        const BATCH_SIZE: usize = 2_000;
        for batch in reports.chunks(BATCH_SIZE) {
            let mut query = QueryBuilder::new(
                "INSERT INTO notifications (uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
                 SELECT report.uuid, report.at, report.kind, report.data, report.recipient, false, false
                 FROM (",
            );
            query.push_values(batch, |mut values, report| {
                values
                    .push_bind(report.uuid)
                    .push_bind(report.at)
                    .push_bind(report.kind.as_wire())
                    .push_bind(Json(&report.data))
                    .push_bind(report.recipient);
            });
            query.push(") AS report(uuid, at, kind, data, recipient) JOIN users ON users.uuid = report.recipient
                        ORDER BY report.uuid ON CONFLICT (uuid) DO NOTHING");
            query
                .build()
                .execute(&self.pool)
                .await
                .context("Store scheduled activity reports")?;
        }
        Ok(())
    }

    async fn recent_report(&self, kind: ActivityNotice, since: NaiveDateTime) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM notifications WHERE type = $1 AND create_datetime > $2)",
        )
        .bind(kind.as_wire())
        .bind(since)
        .fetch_one(&self.pool)
        .await
        .context("Look for recent activity reports")
    }
}

impl ScheduledReports for PostgresStore {
    async fn scheduled_recipients(&self, time: &str) -> Result<Vec<ScheduledRecipient>> {
        let rows: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT users.uuid, users.role
             FROM users JOIN notification_settings s ON s.user_uuid = users.uuid
             WHERE s.is_scheduled_alert_enable AND s.scheduled_notification_time = $1 AND users.status <> $2",
        ).bind(time).bind(UserStatus::Blocked.as_wire()).fetch_all(&self.pool)
            .await.context("Read scheduled notification recipients")?;
        rows.into_iter()
            .map(|(uuid, role)| {
                let role =
                    UserRole::from_wire(&role).context("Invalid notification recipient role")?;
                Ok(ScheduledRecipient { uuid, role })
            })
            .collect()
    }

    async fn recipient_units(&self, recipients: &[Uuid]) -> Result<Vec<ScheduledUnit>> {
        let rows: Vec<(Uuid, Uuid, String)> = sqlx::query_as(
            "SELECT creator_uuid, uuid, name FROM units WHERE creator_uuid = ANY($1)",
        )
        .bind(recipients)
        .fetch_all(&self.pool)
        .await
        .context("Read Units for daily summaries")?;
        Ok(rows
            .into_iter()
            .map(|(recipient, uuid, name)| ScheduledUnit {
                recipient,
                uuid,
                name,
            })
            .collect())
    }
}
