use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::unit::Unit;
use crate::use_cases::devices::environment::{EnvironmentStore, FirmwareIntervals};

impl EnvironmentStore for PostgresStore {
    async fn firmware_intervals(&self) -> Result<FirmwareIntervals> {
        let (mqtt_keepalive, state_send_interval) = sqlx::query_as(
            "SELECT pu_mqtt_keepalive, pu_instance_unit_state_send_interval FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read Unit firmware intervals")?;
        Ok(FirmwareIntervals {
            mqtt_keepalive,
            state_send_interval,
        })
    }

    async fn save_environment(
        &self,
        unit: &Unit,
        ciphertext: String,
        updated_at: NaiveDateTime,
    ) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE units SET cipher_env_dict = $2, last_update_datetime = $3
             WHERE uuid = $1 AND cipher_env_dict IS NOT DISTINCT FROM $4
             AND target_branch = $5 AND target_commit IS NOT DISTINCT FROM $6
             AND is_auto_update_unit = $7 AND is_only_tag_update = $8 AND is_compilable_unit = $9",
        )
        .bind(unit.uuid)
        .bind(ciphertext)
        .bind(updated_at)
        .bind(unit.cipher_env_dict.as_deref())
        .bind(&unit.target_branch)
        .bind(unit.target_commit.as_deref())
        .bind(unit.is_auto_update_unit)
        .bind(unit.is_only_tag_update)
        .bind(unit.is_compilable_unit)
        .execute(&self.pool)
        .await
        .context("Save Unit environment")?;
        Ok(updated.rows_affected() != 0)
    }

    async fn reset_environment(&self, uuid: Uuid, updated_at: NaiveDateTime) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE units SET cipher_env_dict = NULL, last_update_datetime = $2 WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(updated_at)
        .execute(&self.pool)
        .await
        .context("Reset Unit environment")?;
        Ok(updated.rows_affected() != 0)
    }
}
