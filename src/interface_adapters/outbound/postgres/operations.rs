use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Timelike};
use serde::Serialize;
use sqlx::{Postgres, Transaction, types::Json};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::operations::{OperationKind, OperationStatus};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::operations::restart::RestartJournal;
use crate::use_cases::operations::{CooledOperationJournal, OperationCooldown, OperationJournal};

#[derive(sqlx::FromRow)]
struct FinishedTask {
    creator_uuid: Uuid,
    task_type: String,
    start_datetime: Option<NaiveDateTime>,
}

#[derive(Serialize)]
struct OperationReport<'a> {
    status: OperationStatus,
    start_datetime: Option<String>,
    finish_datetime: Option<String>,
    result: Option<&'a str>,
}

impl OperationJournal for PostgresStore {
    async fn start_operation(
        &self,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
    ) -> Result<Uuid> {
        let mut transaction = self.pool.begin().await?;
        let uuid = Self::stage_operation_start(&mut transaction, creator, kind, time).await?;
        transaction
            .commit()
            .await
            .context("Commit operation start and report")?;
        Ok(uuid)
    }

    async fn finish_operation(
        &self,
        uuid: Uuid,
        status: OperationStatus,
        result: Option<String>,
        time: NaiveDateTime,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        Self::stage_operation_finish(&mut transaction, uuid, status, result, time).await?;
        transaction
            .commit()
            .await
            .context("Commit operation result and report")
    }
}

impl CooledOperationJournal for PostgresStore {
    async fn start_operation_after_cooldown(
        &self,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
        cooldown: Duration,
    ) -> Result<Uuid, ApplicationError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Open operation transaction")?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(kind.as_wire())
            .execute(&mut *transaction)
            .await
            .context("Lock operation scheduling")?;
        let latest = sqlx::query_scalar(
            "SELECT create_datetime FROM operation_tasks WHERE task_type = $1 ORDER BY create_datetime DESC LIMIT 1",
        ).bind(kind.as_wire()).fetch_optional(&mut *transaction).await.context("Read latest operation start")?;
        if let Some(previous) = latest {
            OperationCooldown {
                kind,
                now: time,
                minimum: cooldown,
            }
            .check(previous)?;
        }
        let uuid = Self::stage_operation_start(&mut transaction, creator, kind, time).await?;
        transaction
            .commit()
            .await
            .context("Commit cooled operation start")?;
        Ok(uuid)
    }
}

impl PostgresStore {
    async fn stage_operation_start(
        transaction: &mut Transaction<'_, Postgres>,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
    ) -> Result<Uuid> {
        let uuid = Uuid::new_v4();
        let status = OperationStatus::Running;
        sqlx::query("INSERT INTO operation_tasks (uuid, creator_uuid, task_type, status, create_datetime, start_datetime)
                     VALUES ($1, $2, $3, $4, $5, $5)")
            .bind(uuid).bind(creator).bind(kind.as_wire()).bind(status.as_wire()).bind(time)
            .execute(&mut **transaction).await.context("Create background operation")?;
        OperationReport {
            status,
            start_datetime: Some(iso_time(time)),
            finish_datetime: None,
            result: None,
        }
        .stage(transaction, Self::SETTINGS_UUID, creator, kind, time)
        .await?;
        Ok(uuid)
    }
}

impl RestartJournal for PostgresStore {
    async fn latest_pending_restart(&self) -> Result<Option<Uuid>> {
        sqlx::query_scalar(
            "SELECT uuid FROM (
                SELECT uuid, status FROM operation_tasks WHERE task_type = $1 ORDER BY create_datetime DESC LIMIT 1
             ) AS latest WHERE status = $2",
        ).bind(OperationKind::RebootInstance.as_wire())
            .bind(OperationStatus::Running.as_wire())
            .fetch_optional(&self.pool).await.context("Read the latest instance restart")
    }
}

impl OperationReport<'_> {
    async fn stage(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        settings: Uuid,
        user: Uuid,
        kind: OperationKind,
        at: NaiveDateTime,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO notifications (uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
             SELECT $1, $2, $3, $4, $5, false, false FROM instance_settings
             WHERE uuid = $6 AND pu_ff_notification_enable",
        ).bind(Uuid::new_v4()).bind(at).bind(kind.as_wire()).bind(Json(self)).bind(user).bind(settings)
            .execute(&mut **transaction).await.context("Store operation notification")?;
        Ok(())
    }
}

fn iso_time(time: NaiveDateTime) -> String {
    let format = if time.nanosecond() == 0 {
        "%Y-%m-%dT%H:%M:%S"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6f"
    };
    time.format(format).to_string()
}
use std::time::Duration;

impl PostgresStore {
    pub(super) async fn stage_operation_finish(
        transaction: &mut Transaction<'_, Postgres>,
        uuid: Uuid,
        status: OperationStatus,
        result: Option<String>,
        time: NaiveDateTime,
    ) -> Result<bool> {
        let finished: Option<FinishedTask> = sqlx::query_as(
            "UPDATE operation_tasks SET status = $2, result = $3, finish_datetime = $4
             WHERE uuid = $1 AND status = $5 RETURNING creator_uuid, task_type, start_datetime",
        )
        .bind(uuid)
        .bind(status.as_wire())
        .bind(&result)
        .bind(time)
        .bind(OperationStatus::Running.as_wire())
        .fetch_optional(&mut **transaction)
        .await
        .context("Finish background operation")?;
        let updated = finished.is_some();
        if let Some(task) = finished {
            let kind =
                OperationKind::from_wire(&task.task_type).context("Decode operation kind")?;
            let report = OperationReport {
                status,
                start_datetime: task.start_datetime.map(iso_time),
                finish_datetime: Some(iso_time(time)),
                result: result.as_deref(),
            };
            report
                .stage(
                    transaction,
                    Self::SETTINGS_UUID,
                    task.creator_uuid,
                    kind,
                    time,
                )
                .await?;
        }
        Ok(updated)
    }
}
