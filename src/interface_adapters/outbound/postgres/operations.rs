use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Timelike};
use serde::Serialize;
use sqlx::{Postgres, Transaction, types::Json};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::operations::{OperationKind, OperationStatus, OperationTargets};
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
    finish_datetime: String,
    result: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    targets: Option<OperationTargets>,
}

impl OperationJournal for PostgresStore {
    async fn start_operation(
        &self,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
    ) -> Result<Uuid> {
        Self::stage_operation_start(&self.pool, creator, kind, time).await
    }

    async fn finish_with_targets(
        &self,
        uuid: Uuid,
        outcome: Result<String, String>,
        time: NaiveDateTime,
        targets: OperationTargets,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        Self::stage_operation_result(&mut transaction, uuid, outcome, time, None, targets).await?;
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
        let uuid = Self::stage_operation_start(&mut *transaction, creator, kind, time).await?;
        transaction
            .commit()
            .await
            .context("Commit cooled operation start")?;
        Ok(uuid)
    }
}

impl PostgresStore {
    async fn stage_operation_start<'a>(
        executor: impl sqlx::PgExecutor<'a>,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
    ) -> Result<Uuid> {
        let uuid = Uuid::new_v4();
        sqlx::query("INSERT INTO operation_tasks (uuid, creator_uuid, task_type, status, create_datetime, start_datetime)
                     VALUES ($1, $2, $3, $4, $5, $5)")
            .bind(uuid).bind(creator).bind(kind.as_wire()).bind(OperationStatus::Running.as_wire()).bind(time)
            .execute(executor).await.context("Create background operation")?;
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

fn iso_time(time: NaiveDateTime) -> String {
    let format = if time.nanosecond() == 0 {
        "%Y-%m-%dT%H:%M:%S"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6f"
    };
    time.format(format).to_string()
}

impl PostgresStore {
    pub(super) async fn stage_operation_finish(
        transaction: &mut Transaction<'_, Postgres>,
        uuid: Uuid,
        outcome: Result<String, String>,
        time: NaiveDateTime,
    ) -> Result<bool> {
        Self::stage_operation_result(
            transaction,
            uuid,
            outcome,
            time,
            None,
            OperationTargets::default(),
        )
        .await
    }

    pub(super) async fn stage_operation_result(
        transaction: &mut Transaction<'_, Postgres>,
        uuid: Uuid,
        outcome: Result<String, String>,
        time: NaiveDateTime,
        details: Option<&str>,
        targets: OperationTargets,
    ) -> Result<bool> {
        let (status, message) = match outcome {
            Ok(message) => (OperationStatus::Success, message),
            Err(message) => (OperationStatus::Error, message),
        };
        let result = (!message.is_empty()).then_some(message.as_str());
        let finished: Option<FinishedTask> = sqlx::query_as(
            "UPDATE operation_tasks SET status = $2, finish_datetime = $4,
                 result = CASE WHEN task_type = $6 AND $2 = $7 THEN NULL ELSE $3 END
             WHERE uuid = $1 AND status = $5 RETURNING creator_uuid, task_type, start_datetime",
        )
        .bind(uuid)
        .bind(status.as_wire())
        .bind(details.or(result))
        .bind(time)
        .bind(OperationStatus::Running.as_wire())
        .bind(OperationKind::ExportAccount.as_wire())
        .bind(OperationStatus::Success.as_wire())
        .fetch_optional(&mut **transaction)
        .await
        .context("Finish background operation")?;
        let Some(task) = finished else {
            return Ok(false);
        };
        let kind = OperationKind::from_wire(&task.task_type).context("Decode operation kind")?;
        let report = OperationReport {
            status,
            start_datetime: task.start_datetime.map(iso_time),
            finish_datetime: iso_time(time),
            result,
            targets: (!targets.items.is_empty()).then_some(targets),
        };
        let private_key = matches!(
            (kind, status),
            (OperationKind::ExportAccount, OperationStatus::Success)
        );
        sqlx::query(
            "INSERT INTO notifications (uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
             SELECT $1, $2, $3, $4, $5, false, false
             WHERE NOT $6 OR EXISTS (
                 SELECT 1 FROM users u JOIN notification_settings n ON n.user_uuid=u.uuid
                 WHERE u.uuid=$5 AND u.status='Active'
             )",
        ).bind(Uuid::new_v4()).bind(time).bind(kind.as_wire()).bind(Json(report)).bind(task.creator_uuid)
            .bind(private_key)
            .execute(&mut **transaction).await.context("Store operation notification")?;
        Ok(true)
    }
}
