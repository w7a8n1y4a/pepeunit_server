use super::PostgresStore;
use crate::entities::operations::{
    OperationKind, OperationStatus,
    calibration::{CalibrationHistory, CalibrationReport, CalibrationRun},
};
use anyhow::{Context, Result, ensure};
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct CompletedRun {
    uuid: Uuid,
    start_datetime: NaiveDateTime,
    finish_datetime: NaiveDateTime,
    status: String,
    result: String,
}

impl PostgresStore {
    pub(crate) async fn calibration_history(&self) -> Result<CalibrationHistory> {
        let mut tx = self.read_snapshot().await?;
        let (calibrated_ops_per_second, calibrated_at) = sqlx::query_as(
            "SELECT pu_billing_calibrated_ops_per_second, pu_billing_calibrated_at
             FROM instance_settings WHERE uuid=$1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&mut *tx)
        .await?;
        let rows = sqlx::query_as::<_, CompletedRun>(
            "SELECT uuid, start_datetime, finish_datetime, status, result
             FROM operation_tasks WHERE task_type=$1 AND status IN ($2,$3)
             AND start_datetime IS NOT NULL AND finish_datetime IS NOT NULL AND result LIKE '{%'
             ORDER BY start_datetime DESC, uuid DESC LIMIT $4",
        )
        .bind(OperationKind::Calibration.as_wire())
        .bind(OperationStatus::Success.as_wire())
        .bind(OperationStatus::Error.as_wire())
        .bind(CalibrationHistory::LIMIT as i64)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            let Ok(report) = serde_json::from_str(&row.result) else {
                tracing::warn!(operation=%row.uuid, "Unrecognized calibration report");
                continue;
            };
            runs.push(CalibrationRun {
                operation_uuid: row.uuid,
                started_at: row.start_datetime.and_utc(),
                finished_at: Some(row.finish_datetime.and_utc()),
                status: if row.status == OperationStatus::Success.as_wire() {
                    OperationStatus::Success
                } else {
                    OperationStatus::Error
                },
                report,
            });
        }
        Ok(CalibrationHistory {
            calibrated_ops_per_second,
            calibrated_at,
            runs,
            is_calibrating: false,
        })
    }

    pub(crate) async fn finish_calibration(
        &self,
        operation: Uuid,
        report: &CalibrationReport,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let at = Utc::now();
        let details = serde_json::to_string(report)?;
        ensure!(
            Self::stage_operation_result(
                &mut tx,
                operation,
                report.notification(),
                at.naive_utc(),
                Some(&details),
                Default::default()
            )
            .await?,
            "Calibration is no longer running"
        );
        if let Some(q) = report.ops_per_second {
            let old: Option<i64> = sqlx::query_scalar(
                "SELECT pu_billing_calibrated_ops_per_second FROM instance_settings WHERE uuid=$1 FOR UPDATE",
            )
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&mut *tx)
            .await?;
            if old.is_some_and(|v| q < v) {
                sqlx::query(
                    "UPDATE users SET is_billing_bonus_only=true WHERE NOT is_billing_bonus_only",
                )
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query("UPDATE instance_settings SET pu_billing_calibrated_at=$1, pu_billing_calibrated_ops_per_second=$2 WHERE uuid=$3")
                .bind(at).bind(q).bind(Self::SETTINGS_UUID).execute(&mut *tx).await?;
        }
        tx.commit().await.context("Commit calibration and report")?;
        if report.ops_per_second.is_some() {
            self.billing_changed().await;
        }
        Ok(())
    }
}
