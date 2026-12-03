use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Utc};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{PostgresStore, icons::stage_icon, units::UnitRow};
use crate::entities::devices::{
    topics::{Direction, Visibility},
    unit::{FirmwareUpdateStatus, Unit, UnitId},
};
use crate::entities::identity::{UserId, icons::IconContent};
use crate::entities::telemetry::data_pipe::DataPipeConfig;
use crate::use_cases::devices::firmware::commands::FirmwareCommandStore;
use crate::use_cases::devices::firmware::revisions::{FirmwareRevisionStore, RevisionResult};
use crate::use_cases::devices::unit_management::{
    CreateUnitRecord, NewTopic, PendingUnitRemoval, UnitManagementStore, UnitRemovalStore,
};

impl UnitManagementStore for PostgresStore {
    async fn default_last_value_enabled(&self) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT pu_datapipe_default_last_value_enable FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read default DataPipe policy setting")
    }

    async fn create_unit(
        &self,
        record: CreateUnitRecord,
        icon: IconContent,
    ) -> Result<Option<Unit>> {
        let mut transaction = self.pool.begin().await?;
        let icon = stage_icon(&mut transaction, icon, Utc::now().naive_utc()).await?;
        let updated = Utc::now().naive_utc();
        let data = record.data;
        let inserted: Option<UnitRow> = sqlx::query_as(
            "INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                                is_auto_update_unit, is_compilable_unit, is_only_tag_update,
                                target_firmware_platform, target_branch, target_commit,
                                last_update_datetime, creator_uuid, repo_uuid)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT ON CONSTRAINT units_creator_name_key DO NOTHING
             RETURNING *",
        )
        .bind(record.unit.0)
        .bind(icon.uuid)
        .bind(data.visibility_level.as_wire())
        .bind(data.name)
        .bind(record.created)
        .bind(data.is_auto_update_unit)
        .bind(record.compiled)
        .bind(data.is_only_tag_update)
        .bind(data.target_firmware_platform)
        .bind(data.target_branch)
        .bind(data.target_commit)
        .bind(updated)
        .bind(record.creator.0)
        .bind(data.repository.0)
        .fetch_optional(&mut *transaction)
        .await
        .context("Create Unit")?;
        let Some(unit) = inserted else {
            transaction.rollback().await?;
            return Ok(None);
        };

        insert_topics(
            &mut transaction,
            record.unit.0,
            record.creator.0,
            data.visibility_level,
            record.topics,
            updated,
        )
        .await?;
        let unit = Unit::try_from(unit)?;
        transaction
            .commit()
            .await
            .context("Commit Unit, icon and topics")?;
        Ok(Some(unit))
    }

    async fn topic_uuids(&self, unit: Uuid) -> Result<HashMap<(Direction, String), Uuid>> {
        let rows: Vec<(String, String, Uuid)> =
            sqlx::query_as("SELECT type, topic_name, uuid FROM units_io WHERE unit_uuid = $1")
                .bind(unit)
                .fetch_all(&self.pool)
                .await
                .context("Read UnitIO MQTT addresses")?;
        rows.into_iter()
            .map(|(direction, name, uuid)| {
                let direction =
                    Direction::from_wire(&direction).context("Decode UnitIO direction")?;
                Ok(((direction, name), uuid))
            })
            .collect()
    }
}

pub struct LockedUnit {
    unit: UnitId,
    creator: UserId,
    transaction: Transaction<'static, Postgres>,
}

impl UnitRemovalStore for PostgresStore {
    type Pending = LockedUnit;

    async fn lock_unit_for_removal(&self, unit: UnitId) -> Result<Option<LockedUnit>> {
        let mut transaction = self.pool.begin().await?;
        let creator =
            sqlx::query_scalar("SELECT creator_uuid FROM units WHERE uuid = $1 FOR UPDATE")
                .bind(unit.0)
                .fetch_optional(&mut *transaction)
                .await
                .context("Lock Unit for removal")?;
        Ok(creator.map(|creator| LockedUnit {
            unit,
            creator: UserId(creator),
            transaction,
        }))
    }
}

impl PendingUnitRemoval for LockedUnit {
    fn creator(&self) -> UserId {
        self.creator
    }

    async fn stage_delete(&mut self) -> Result<Vec<Uuid>> {
        let topics = sqlx::query_scalar("SELECT uuid FROM units_io WHERE unit_uuid = $1")
            .bind(self.unit.0)
            .fetch_all(&mut *self.transaction)
            .await
            .context("Read UnitIOs to delete")?;
        sqlx::query("DELETE FROM units WHERE uuid = $1")
            .bind(self.unit.0)
            .execute(&mut *self.transaction)
            .await
            .context("Delete Unit")?;
        Ok(topics)
    }

    async fn commit(self) -> Result<()> {
        self.transaction
            .commit()
            .await
            .context("Commit Unit removal")
    }
}

impl FirmwareCommandStore for PostgresStore {
    async fn record_firmware_request(
        &self,
        unit: Uuid,
        status: FirmwareUpdateStatus,
        error: Option<&str>,
        requested_at: Option<NaiveDateTime>,
    ) -> Result<()> {
        sqlx::query("UPDATE units SET firmware_update_status = $2, firmware_update_error = $3, last_firmware_update_datetime = $4 WHERE uuid = $1")
            .bind(unit).bind(status.as_wire()).bind(error).bind(requested_at)
            .execute(&self.pool).await.context("Record Unit firmware request")?;
        Ok(())
    }
}

impl FirmwareRevisionStore for PostgresStore {
    async fn save_firmware_revision(
        &self,
        previous: &Unit,
        updated: &Unit,
        topics: Vec<NewTopic>,
    ) -> Result<RevisionResult> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin Unit firmware change")?;
        let current = UnitRow::for_uuid(&mut *transaction, previous.uuid, true).await?;
        if current
            .as_ref()
            .is_none_or(|current| !current.matches_revision(previous))
        {
            return Ok(RevisionResult::ConcurrentChange);
        }
        let write = sqlx::query(
            "UPDATE units SET visibility_level = $2, name = $3, is_auto_update_unit = $4,
             is_compilable_unit = $5, is_only_tag_update = $6, target_firmware_platform = $7,
             target_branch = $8, target_commit = $9, cipher_env_dict = $10, last_update_datetime = $11 WHERE uuid = $1",
        )
        .bind(updated.uuid).bind(updated.visibility_level.as_wire()).bind(&updated.name)
        .bind(updated.is_auto_update_unit).bind(updated.is_compilable_unit).bind(updated.is_only_tag_update)
        .bind(updated.target_firmware_platform.as_deref()).bind(&updated.target_branch).bind(updated.target_commit.as_deref())
        .bind(updated.cipher_env_dict.as_deref()).bind(updated.last_update_datetime)
        .execute(&mut *transaction)
        .await;
        match write {
            Err(sqlx::Error::Database(error))
                if error.constraint() == Some("units_creator_name_key") =>
            {
                return Ok(RevisionResult::NameConflict);
            }
            other => other.context("Update Unit firmware selection")?,
        };
        sync_topics(&mut transaction, updated, topics).await?;
        transaction
            .commit()
            .await
            .context("Commit Unit firmware and topics")?;
        Ok(RevisionResult::Saved)
    }

    async fn automatic_units(&self) -> Result<Vec<Uuid>> {
        sqlx::query_scalar(
            "SELECT uuid FROM units WHERE is_auto_update_unit ORDER BY create_datetime DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("Read Units with automatic firmware updates")
    }
}

async fn sync_topics(
    transaction: &mut Transaction<'_, Postgres>,
    unit: &Unit,
    topics: Vec<NewTopic>,
) -> Result<()> {
    let existing: Vec<(Uuid, String, String)> =
        sqlx::query_as("SELECT uuid, type, topic_name FROM units_io WHERE unit_uuid = $1")
            .bind(unit.uuid)
            .fetch_all(&mut **transaction)
            .await
            .context("Read current Unit topics")?;
    let desired: HashSet<_> = topics
        .iter()
        .map(|topic| (topic.direction.as_wire(), topic.name.as_str()))
        .collect();
    let removed: Vec<_> = existing
        .iter()
        .filter(|(_, direction, name)| !desired.contains(&(direction.as_str(), name.as_str())))
        .map(|(uuid, _, _)| *uuid)
        .collect();
    if !removed.is_empty() {
        sqlx::query("DELETE FROM units_io WHERE uuid = ANY($1)")
            .bind(&removed)
            .execute(&mut **transaction)
            .await
            .context("Remove obsolete UnitIOs")?;
    }
    let lower_visibility: Vec<_> = Visibility::ALL
        .into_iter()
        .filter(|visibility| !unit.visibility_level.allows_child(*visibility))
        .map(Visibility::as_wire)
        .collect();
    if !lower_visibility.is_empty() {
        sqlx::query("UPDATE units_io SET visibility_level = $2, last_update_datetime = $3 WHERE unit_uuid = $1 AND visibility_level = ANY($4)")
            .bind(unit.uuid).bind(unit.visibility_level.as_wire()).bind(unit.last_update_datetime).bind(&lower_visibility)
            .execute(&mut **transaction).await.context("Raise visibility floor on existing UnitIOs")?;
    }
    let present: HashSet<_> = existing
        .iter()
        .map(|(_, direction, name)| (direction.as_str(), name.as_str()))
        .collect();
    let added = topics
        .into_iter()
        .filter(|topic| !present.contains(&(topic.direction.as_wire(), topic.name.as_str())))
        .collect();
    insert_topics(
        transaction,
        unit.uuid,
        unit.creator_uuid,
        unit.visibility_level,
        added,
        unit.last_update_datetime,
    )
    .await
}

async fn insert_topics(
    transaction: &mut Transaction<'_, Postgres>,
    unit: Uuid,
    creator: Uuid,
    visibility: Visibility,
    topics: Vec<NewTopic>,
    at: NaiveDateTime,
) -> Result<()> {
    const DEFAULT_CONNECTIONS: i32 = 10;
    if topics.is_empty() {
        return Ok(());
    }
    let last_value = serde_json::to_string(&DataPipeConfig::default_last_value())
        .context("Encode default DataPipe configuration")?;
    let mut uuids = Vec::with_capacity(topics.len());
    let mut directions = Vec::with_capacity(topics.len());
    let mut names = Vec::with_capacity(topics.len());
    let mut pipes = Vec::with_capacity(topics.len());
    for topic in topics {
        uuids.push(Uuid::new_v4());
        directions.push(topic.direction.as_wire());
        names.push(topic.name);
        pipes.push(topic.default_last_value.then_some(last_value.as_str()));
    }
    sqlx::query(
        "INSERT INTO units_io (uuid, type, topic_name, is_data_pipe_active, data_pipe_yml,
                  visibility_level, is_rewritable_input, max_connections, create_datetime,
                  last_update_datetime, data_pipe_status, creator_uuid, unit_uuid)
         SELECT uuid, direction, name, pipe IS NOT NULL, pipe, $5, false, $6, $7, $7, $8, $9, $10
         FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[]) AS topics(uuid, direction, name, pipe)",
    ).bind(uuids).bind(directions).bind(names).bind(pipes).bind(visibility.as_wire())
        .bind(DEFAULT_CONNECTIONS).bind(at).bind("Inactive").bind(creator).bind(unit)
        .execute(&mut **transaction).await.context("Insert UnitIOs")?;
    Ok(())
}
