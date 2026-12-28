use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::unit::Unit;
use crate::use_cases::devices::environment::{EnvironmentStore, FirmwareIntervals};

impl EnvironmentStore for PostgresStore {
    async fn put_override(
        &self,
        uuid: Uuid,
        creator: Uuid,
        ciphertext: Option<String>,
    ) -> Result<()> {
        sqlx::query("UPDATE units SET cipher_env_override=$3 WHERE uuid=$1 AND creator_uuid=$2 RETURNING uuid")
        .bind(uuid).bind(creator).bind(ciphertext).fetch_one(&self.pool).await?;
        Ok(())
    }
    async fn override_limit(&self) -> Result<i32> {
        crate::use_cases::devices::unit::UnitStateStore::cipher_max_length(self).await
    }
    async fn take_override(&self, uuid: Uuid) -> Result<Option<String>> {
        Ok(sqlx::query_scalar("UPDATE units SET cipher_env_override = NULL WHERE uuid=$1 AND cipher_env_override IS NOT NULL RETURNING OLD.cipher_env_override")
        .bind(uuid).fetch_optional(&self.pool).await?)
    }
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
        let updated = sqlx::query(concat!(
            "UPDATE units AS unit SET cipher_env_dict = $2, last_update_datetime = $3
             FROM repository_tags AS tag
             WHERE unit.uuid = $1 AND unit.cipher_env_dict IS NOT DISTINCT FROM $4
               AND tag.repo_uuid = unit.repo_uuid AND tag.uuid = $5 AND tag.xmin::text = $6
               AND tag.uuid = ",
            selected_unit_tag_uuid!()
        ))
        .bind(unit.uuid)
        .bind(ciphertext)
        .bind(updated_at)
        .bind(unit.cipher_env_dict.as_deref())
        .bind(unit.selected_repository_tag_uuid)
        .bind(unit.selected_tag_revision.as_deref())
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
