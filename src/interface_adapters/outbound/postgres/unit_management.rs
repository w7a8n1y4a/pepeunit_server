use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Utc};
use serde::Serialize;
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{PostgresStore, icons::stage_icon, units::UnitRow};
use crate::entities::devices::{
    firmware::FirmwareTag,
    topics::{Direction, Visibility},
    unit::{FirmwareUpdateStatus, Unit, UnitId},
};
use crate::entities::identity::{UserId, icons::IconContent};
use crate::entities::notifications::ActivityNotice;
use crate::entities::telemetry::data_pipe::{DataPipeConfig, ValueType};
use crate::use_cases::devices::environment::FirmwareIntervals;
use crate::use_cases::devices::firmware::revisions::{
    AutomaticRevisions, FirmwareRevisionStore, RevisionResult, RevisionSettings,
};
use crate::use_cases::devices::firmware::update::{FirmwareRequestOrigin, FirmwareUpdateStore};
use crate::use_cases::devices::unit_management::{
    CreateUnitRecord, DefaultPipe, NewTopic, PendingUnitRemoval, UnitManagementStore,
    UnitRemovalStore,
};

impl UnitManagementStore for PostgresStore {
    async fn create_unit(
        &self,
        record: CreateUnitRecord,
        icon: IconContent,
    ) -> Result<Option<Unit>> {
        let mut transaction = self.pool.begin().await?;
        if sqlx::query_scalar::<_, Uuid>(
            "SELECT uuid FROM repo WHERE uuid=$1 AND NOT is_creation_blocked FOR SHARE",
        )
        .bind(record.data.repository.0)
        .fetch_optional(&mut *transaction)
        .await?
        .is_none()
        {
            return Ok(None);
        }
        let default_last_value = lock_data_pipe_default(&mut transaction).await?;
        let icon = stage_icon(&mut transaction, icon, Utc::now().naive_utc()).await?;
        let updated = Utc::now().naive_utc();
        let data = record.data;
        let inserted: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                                is_auto_update_unit,
                                target_firmware_asset, target_branch, target_repository_tag_uuid, last_update_datetime, creator_uuid, repo_uuid)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
             ON CONFLICT ON CONSTRAINT units_creator_name_key DO NOTHING
             RETURNING uuid",
        )
        .bind(record.unit.0)
        .bind(icon.uuid)
        .bind(data.visibility_level.as_wire())
        .bind(data.name)
        .bind(record.created)
        .bind(data.is_auto_update_unit)
        .bind(data.target_firmware_asset)
        .bind(data.target_branch)
        .bind(data.repository_tag_uuid)
        .bind(updated)
        .bind(record.creator.0)
        .bind(data.repository.0)
        .fetch_optional(&mut *transaction)
        .await
        .context("Create Unit")?;
        let Some(uuid) = inserted else {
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
            default_last_value,
        )
        .await?;
        let unit = UnitRow::for_uuid(&mut *transaction, uuid, false)
            .await?
            .context("Read the created Unit")?;
        anyhow::ensure!(
            unit.selected_repository_tag_uuid == Some(record.selected_tag.uuid)
                && unit.selected_tag_revision.as_deref() == Some(&record.selected_tag.revision)
                && (unit.target_firmware_asset.is_none() || unit.selected_asset_available),
            "Repository selection changed during Unit creation",
        );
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

impl FirmwareUpdateStore for PostgresStore {
    async fn start_firmware_request(
        &self,
        unit: &Unit,
        tag: &FirmwareTag,
        requested_at: NaiveDateTime,
        origin: FirmwareRequestOrigin,
    ) -> Result<bool> {
        let result = sqlx::query(concat!(
            "UPDATE units AS unit SET firmware_update_status = $2, firmware_update_error = NULL,
                 last_firmware_update_datetime = $3, firmware_request_automatic = $7
             FROM repository_tags AS tag
             WHERE unit.uuid = $1 AND unit.target_firmware_asset = $4
               AND tag.repo_uuid = unit.repo_uuid AND tag.uuid = $5 AND tag.xmin::text = $6
               AND tag.uuid = ", selected_unit_tag_uuid!(), "
               AND ", published_firmware_asset!("tag", "unit.target_firmware_asset"), "
               AND (unit.last_firmware_update_datetime IS NULL OR unit.last_firmware_update_datetime < $3)",
        ))
        .bind(unit.uuid)
        .bind(FirmwareUpdateStatus::RequestSent.as_wire())
        .bind(requested_at)
        .bind(&unit.target_firmware_asset)
        .bind(tag.uuid)
        .bind(&tag.revision)
        .bind(matches!(origin, FirmwareRequestOrigin::Automatic))
        .execute(&self.pool)
        .await
        .context("Record Unit firmware request")?;
        Ok(result.rows_affected() != 0)
    }

    async fn fail_firmware_request(
        &self,
        unit: Uuid,
        requested_at: NaiveDateTime,
        error: &str,
    ) -> Result<()> {
        sqlx::query(concat!(
            "WITH changed AS (
                UPDATE units SET firmware_update_status = $2, firmware_update_error = $3,
                    last_firmware_update_datetime = NULL
                WHERE uuid = $1 AND last_firmware_update_datetime = $4 AND firmware_update_status = $5
                RETURNING uuid, name, creator_uuid, $6::timestamp AS at, firmware_update_error AS error,
                    firmware_request_automatic AS automatic
             ) ",
            queue_firmware_failure!("$7", "$8"),
        ))
        .bind(unit)
        .bind(FirmwareUpdateStatus::Error.as_wire())
        .bind(error)
        .bind(requested_at)
        .bind(FirmwareUpdateStatus::RequestSent.as_wire())
        .bind(Utc::now().naive_utc())
        .bind(ActivityNotice::FirmwareUpdateFailed.as_wire())
        .bind(Self::SETTINGS_UUID)
        .execute(&self.pool)
        .await
        .context("Record Unit firmware publish failure")?;
        Ok(())
    }
}

impl FirmwareRevisionStore for PostgresStore {
    async fn revision_settings(&self) -> Result<RevisionSettings> {
        let (mqtt_keepalive, state_send_interval) = sqlx::query_as(
            "SELECT pu_mqtt_keepalive,
                    pu_instance_unit_state_send_interval FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read firmware revision settings")?;
        Ok(RevisionSettings {
            intervals: FirmwareIntervals {
                mqtt_keepalive,
                state_send_interval,
            },
        })
    }

    async fn save_firmware_revision(
        &self,
        previous: &Unit,
        updated: &Unit,
        tag: &FirmwareTag,
        topics: Vec<NewTopic>,
    ) -> Result<RevisionResult> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin Unit firmware change")?;
        sqlx::query("SELECT uuid FROM repo WHERE uuid = $1 FOR SHARE")
            .bind(previous.repo_uuid)
            .execute(&mut *transaction)
            .await?;
        let default_last_value = lock_data_pipe_default(&mut transaction).await?;
        let current = UnitRow::for_uuid(&mut *transaction, previous.uuid, true).await?;
        if current
            .as_ref()
            .is_none_or(|current| !current.matches_revision(previous))
        {
            return Ok(RevisionResult::ConcurrentChange);
        }
        let write = sqlx::query(
            "UPDATE units SET visibility_level = $2, name = $3, is_auto_update_unit = $4,
             target_firmware_asset = $5, target_branch = $6, target_repository_tag_uuid = $7,
             cipher_env_dict = $8, last_update_datetime = $9,
             firmware_update_status = CASE WHEN $5::text IS NULL AND firmware_update_status = 'RequestSent'
                                           THEN NULL ELSE firmware_update_status END,
             firmware_request_automatic = CASE WHEN $5::text IS NULL AND firmware_update_status = 'RequestSent'
                                                THEN false ELSE firmware_request_automatic END,
             last_firmware_update_datetime = CASE WHEN $5::text IS NULL AND firmware_update_status = 'RequestSent'
                                                  THEN NULL ELSE last_firmware_update_datetime END
             WHERE uuid = $1",
        )
        .bind(updated.uuid)
        .bind(updated.visibility_level.as_wire())
        .bind(&updated.name)
        .bind(updated.is_auto_update_unit)
        .bind(&updated.target_firmware_asset)
        .bind(&updated.target_branch)
        .bind(updated.target_repository_tag_uuid)
        .bind(updated.cipher_env_dict.as_deref())
        .bind(updated.last_update_datetime)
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
        let actual = UnitRow::for_uuid(&mut *transaction, updated.uuid, false).await?;
        let Some(actual) = actual.filter(|current| {
            current.selected_repository_tag_uuid == Some(tag.uuid)
                && current.selected_tag_revision.as_deref() == Some(&tag.revision)
                && (current.target_firmware_asset.is_none() || current.selected_asset_available)
        }) else {
            return Ok(RevisionResult::ConcurrentChange);
        };
        sync_topics(&mut transaction, updated, topics, default_last_value).await?;
        transaction
            .commit()
            .await
            .context("Commit Unit firmware and topics")?;
        Ok(RevisionResult::Saved(Box::new(actual)))
    }

    async fn automatic_revisions(&self) -> Result<AutomaticRevisions> {
        let mut snapshot = self.read_snapshot().await?;
        let mut query = QueryBuilder::new(UnitRow::DETAIL_SELECT);
        query.push(" WHERE unit.is_auto_update_unit ORDER BY unit.create_datetime DESC, unit.uuid");
        let units = query
            .build_query_as::<UnitRow>()
            .fetch_all(&mut *snapshot)
            .await?
            .into_iter()
            .map(Unit::try_from)
            .collect::<Result<Vec<_>>>()?;
        let tag_uuids: Vec<_> = units
            .iter()
            .filter_map(|unit| unit.selected_repository_tag_uuid)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let manifests = if tag_uuids.is_empty() {
            HashMap::new()
        } else {
            sqlx::query_as("SELECT uuid, unit_yml_file FROM repository_tags WHERE uuid = ANY($1)")
                .bind(tag_uuids)
                .fetch_all(&mut *snapshot)
                .await?
                .into_iter()
                .collect()
        };
        snapshot.commit().await?;
        Ok(AutomaticRevisions { units, manifests })
    }
}

async fn sync_topics(
    transaction: &mut Transaction<'_, Postgres>,
    unit: &Unit,
    topics: Vec<NewTopic>,
    default_last_value: bool,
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
        default_last_value,
    )
    .await
}

async fn lock_data_pipe_default(transaction: &mut Transaction<'_, Postgres>) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT pu_datapipe_default_last_value_enable FROM instance_settings WHERE uuid = $1 FOR SHARE",
    )
    .bind(PostgresStore::SETTINGS_UUID)
    .fetch_one(&mut **transaction)
    .await
    .context("Read and lock default DataPipe policy setting")
}

async fn insert_topics(
    transaction: &mut Transaction<'_, Postgres>,
    unit: Uuid,
    creator: Uuid,
    visibility: Visibility,
    topics: Vec<NewTopic>,
    at: NaiveDateTime,
    default_last_value: bool,
) -> Result<()> {
    if topics.is_empty() {
        return Ok(());
    }
    let defaults = TopicPipeDefaults::encode()?;
    let mut uuids = Vec::with_capacity(topics.len());
    let mut directions = Vec::with_capacity(topics.len());
    let mut names = Vec::with_capacity(topics.len());
    let mut pipes = Vec::with_capacity(topics.len());
    for topic in topics {
        uuids.push(Uuid::new_v4());
        directions.push(topic.direction.as_wire());
        names.push(topic.name);
        pipes.push(
            (topic.reserved || default_last_value)
                .then(|| defaults.get(topic.default_pipe))
                .transpose()?,
        );
    }
    sqlx::query(
        "INSERT INTO units_io (uuid, type, topic_name, is_data_pipe_active, data_pipe_yml,
                  visibility_level, is_rewritable_input, create_datetime,
                  last_update_datetime, data_pipe_status, creator_uuid, unit_uuid)
         SELECT uuid, direction, name, pipe IS NOT NULL, pipe, $5, false, $6, $6, $7, $8, $9
         FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[]) AS topics(uuid, direction, name, pipe)",
    ).bind(uuids).bind(directions).bind(names).bind(pipes).bind(visibility.as_wire())
        .bind(at).bind("Inactive").bind(creator).bind(unit)
        .execute(&mut **transaction).await.context("Insert UnitIOs")?;
    Ok(())
}

pub(super) struct TopicPipeDefaults {
    reserved_input: String,
    text: String,
    number: String,
    time_window: String,
}

impl TopicPipeDefaults {
    pub(super) fn encode() -> Result<Self> {
        let last_value = |kind| {
            serde_json::to_string(&DataPipeConfig::default_last_value_with_limit(kind, None))
                .context("Encode default LastValue DataPipe configuration")
        };
        Ok(Self {
            reserved_input: serde_json::to_string(&DataPipeConfig::default_last_value())
                .context("Encode default DataPipe configuration for reserved inputs")?,
            text: last_value(ValueType::Text)?,
            number: last_value(ValueType::Number)?,
            time_window: serde_json::to_string(&DataPipeConfig::default_log_window())
                .context("Encode default TimeWindow DataPipe configuration")?,
        })
    }

    pub(super) fn get(&self, policy: DefaultPipe) -> Result<Cow<'_, str>> {
        Ok(match policy {
            DefaultPipe::ReservedInput => Cow::Borrowed(&self.reserved_input),
            DefaultPipe::LastValue(ValueType::Text, None) => Cow::Borrowed(&self.text),
            DefaultPipe::LastValue(ValueType::Number, None) => Cow::Borrowed(&self.number),
            DefaultPipe::LastValue(kind, max_chars) => Cow::Owned(
                serde_json::to_string(&DataPipeConfig::default_last_value_with_limit(
                    kind, max_chars,
                ))
                .context("Encode bounded LastValue DataPipe configuration")?,
            ),
            DefaultPipe::TimeWindow => Cow::Borrowed(&self.time_window),
        })
    }
}

#[derive(Serialize)]
struct TagTopic<'a> {
    tag_uuid: Uuid,
    name: &'a str,
    direction: &'static str,
    reserved: bool,
    default_pipe: Cow<'a, str>,
}

pub(super) async fn sync_replaced_tag_topics(
    transaction: &mut Transaction<'_, Postgres>,
    repo_uuid: Uuid,
    replaced_manifests: &[(Uuid, String)],
    topics_by_tag: &HashMap<String, Arc<[NewTopic]>>,
    at: NaiveDateTime,
) -> Result<()> {
    let defaults = TopicPipeDefaults::encode()?;
    let mut tag_uuids = Vec::new();
    let mut declarations = Vec::new();
    for (tag_uuid, tag_name) in replaced_manifests {
        let Some(topics) = topics_by_tag.get(tag_name) else {
            continue;
        };
        tag_uuids.push(*tag_uuid);
        for topic in topics.iter() {
            declarations.push(TagTopic {
                tag_uuid: *tag_uuid,
                name: &topic.name,
                direction: topic.direction.as_wire(),
                reserved: topic.reserved,
                default_pipe: defaults.get(topic.default_pipe)?,
            });
        }
    }
    if tag_uuids.is_empty() {
        return Ok(());
    }
    let default_last_value = lock_data_pipe_default(transaction).await?;

    const TOPICS: &str = concat!(
        "WITH affected_units AS MATERIALIZED (
            SELECT unit.uuid, unit.creator_uuid, unit.visibility_level, tag.uuid AS tag_uuid
            FROM units AS unit JOIN repository_tags AS tag
                ON tag.repo_uuid = unit.repo_uuid AND tag.uuid = ",
        selected_unit_tag_uuid!(),
        "
            WHERE unit.repo_uuid = $1 AND tag.uuid = ANY($2::uuid[])
            ORDER BY unit.uuid FOR UPDATE OF unit
         ), declarations AS (
            SELECT * FROM jsonb_to_recordset($3::jsonb) AS topic(
                tag_uuid uuid, name text, direction text, reserved boolean, default_pipe text
            )
         ) "
    );
    let mut delete = QueryBuilder::new(TOPICS);
    delete
        .push(
            "DELETE FROM units_io AS io USING affected_units AS unit
         WHERE io.unit_uuid = unit.uuid AND NOT EXISTS (
            SELECT 1 FROM declarations AS topic WHERE topic.tag_uuid = unit.tag_uuid
                AND topic.name = io.topic_name AND topic.direction = io.type
         )",
        )
        .build()
        .bind(repo_uuid)
        .bind(&tag_uuids)
        .bind(Json(&declarations))
        .execute(&mut **transaction)
        .await
        .context("Remove obsolete topics from replaced manifests")?;

    let mut insert = QueryBuilder::new(TOPICS);
    insert.push(
        "INSERT INTO units_io (uuid, type, topic_name, is_data_pipe_active, data_pipe_yml,
             visibility_level, is_rewritable_input, create_datetime,
             last_update_datetime, data_pipe_status, creator_uuid, unit_uuid)
         SELECT gen_random_uuid(), topic.direction, topic.name,
             defaults.pipe IS NOT NULL, defaults.pipe,
             unit.visibility_level, false, $4, $4, 'Inactive', unit.creator_uuid, unit.uuid
         FROM affected_units AS unit JOIN declarations AS topic ON topic.tag_uuid = unit.tag_uuid
         CROSS JOIN LATERAL (
             SELECT CASE WHEN topic.reserved OR $5::boolean
                         THEN topic.default_pipe
                    END AS pipe
         ) AS defaults
         WHERE NOT EXISTS (SELECT 1 FROM units_io AS io WHERE io.unit_uuid = unit.uuid AND io.topic_name = topic.name)",
    )
    .build()
    .bind(repo_uuid)
    .bind(tag_uuids)
    .bind(Json(declarations))
    .bind(at)
    .bind(default_last_value)
    .execute(&mut **transaction)
    .await
    .context("Insert new topics from replaced manifests")?;
    Ok(())
}
