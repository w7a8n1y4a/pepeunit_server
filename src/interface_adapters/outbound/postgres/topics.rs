use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use sqlx::{Executor, FromRow, Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

use super::PostgresStore;
use super::device_visibility::{input_allows_link, linked_to_owned_output};
use super::listing::{append_page, counted_page, search_patterns, sort_direction};
use super::units::UnitRow;
use crate::entities::devices::topics::{Direction, UnitIo, Visibility};
use crate::entities::identity::Agent;
use crate::entities::telemetry::{
    data_pipe::{DataPipeConfig, Policy},
    logs::{LogOutput, LogSamples, LogTopic},
};
use crate::use_cases::devices::access::{MqttTopicAccess, MqttTopics, TopicOwner};
use crate::use_cases::devices::messages::{InputStateStore, MqttPayloadLimit};
use crate::use_cases::devices::unit::unit_not_found;
use crate::use_cases::devices::unit_io::{
    PendingUnitIoSettings, UnitIoFilter, UnitIoSettings, UnitIoSettingsStore, UnitIoStore,
    unit_io_not_found,
};
use crate::use_cases::devices::unit_logs::UnitLogTopics;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::pagination::{Page, Paged};
use crate::use_cases::telemetry::pipe_documents::PipeSettingsStore;

#[derive(sqlx::FromRow)]
pub(super) struct UnitIoDetailsRow {
    uuid: Uuid,
    direction: String,
    visibility_level: String,
    is_rewritable_input: bool,
    topic_name: String,
    last_update_datetime: NaiveDateTime,
    is_data_pipe_active: bool,
    data_pipe_yml: Option<String>,
    data_pipe_status: Option<String>,
    data_pipe_error: Option<String>,
    create_datetime: NaiveDateTime,
    state: Option<String>,
    last_message_error: Option<String>,
    unit_uuid: Uuid,
    creator_uuid: Uuid,
}

#[derive(FromRow)]
struct LogTopicRow {
    uuid: Uuid,
    unit_uuid: Uuid,
    data_pipe_yml: String,
    state: Option<String>,
    last_update_datetime: NaiveDateTime,
}

impl LogTopicRow {
    fn into_topic(self) -> Option<LogTopic> {
        let config: DataPipeConfig = serde_json::from_str(&self.data_pipe_yml).ok()?;
        let samples = match config.policy() {
            Policy::TimeWindow => LogSamples::TimeWindow,
            Policy::NRecords => LogSamples::NRecords,
            Policy::LastValue => LogSamples::LastValue {
                state: self.state?,
                at: self.last_update_datetime.and_utc(),
            },
            Policy::Aggregation => return None,
        };
        Some(LogTopic {
            unit_uuid: self.unit_uuid,
            unit_io_uuid: self.uuid,
            samples,
        })
    }
}

impl UnitLogTopics for PostgresStore {
    async fn log_topics(&self, units: &[Uuid]) -> Result<Vec<LogTopic>> {
        let rows: Vec<LogTopicRow> = sqlx::query_as(
            "SELECT uuid, unit_uuid, data_pipe_yml, state, last_update_datetime FROM units_io
             WHERE unit_uuid = ANY($1) AND type = $2 AND topic_name = $3 AND data_pipe_yml IS NOT NULL",
        )
        .bind(units)
        .bind(Direction::Output.as_wire())
        .bind(LogOutput::TOPIC)
        .fetch_all(&self.pool)
        .await
        .context("Read Unit log DataPipe outputs")?;
        Ok(rows
            .into_iter()
            .filter_map(LogTopicRow::into_topic)
            .collect())
    }
}

impl PostgresStore {
    pub async fn log_output_uuid(&self, unit: Uuid) -> Result<Option<Uuid>> {
        sqlx::query_scalar(
            "SELECT uuid FROM units_io WHERE unit_uuid = $1 AND type = $2 AND topic_name = $3",
        )
        .bind(unit)
        .bind(Direction::Output.as_wire())
        .bind(LogOutput::TOPIC)
        .fetch_optional(&self.pool)
        .await
        .context("Find the Unit log output")
    }

    pub async fn clear_log_state(&self, uuid: Uuid) -> Result<()> {
        sqlx::query("UPDATE units_io SET state = NULL WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Clear the last value of the Unit log output")?;
        Ok(())
    }
}

impl UnitIoDetailsRow {
    pub const DETAIL_SELECT: &str = "SELECT io.uuid, io.type AS direction, io.visibility_level,
        io.is_rewritable_input, io.topic_name, io.last_update_datetime,
        io.is_data_pipe_active, io.data_pipe_yml, io.data_pipe_status, io.data_pipe_error,
        io.create_datetime, io.state, io.last_message_error, io.unit_uuid, io.creator_uuid
        FROM units_io AS io";

    async fn for_uuid<'e>(
        executor: impl Executor<'e, Database = Postgres>,
        uuid: Uuid,
    ) -> Result<Option<UnitIo>> {
        let mut query = QueryBuilder::new(Self::DETAIL_SELECT);
        query.push(" WHERE io.uuid = ").push_bind(uuid);
        let row = query
            .build_query_as::<Self>()
            .fetch_optional(executor)
            .await
            .context("Read UnitIO")?;
        row.map(UnitIo::try_from).transpose()
    }

    fn apply_filter(
        query: &mut QueryBuilder<Postgres>,
        filter: &UnitIoFilter,
        viewer: &Agent,
        search: &[String],
        reserved_inputs: &[String],
    ) {
        query
            .push(" WHERE io.type = ANY(")
            .push_bind(&filter.directions)
            .push(")");
        if !search.is_empty() {
            query
                .push(" AND io.topic_name ILIKE ALL(")
                .push_bind(search)
                .push(")");
        }
        if !filter.uuids.is_empty() {
            query
                .push(" AND io.uuid = ANY(")
                .push_bind(&filter.uuids)
                .push(")");
        }
        if let Some(unit) = filter.unit_uuid {
            query.push(" AND io.unit_uuid = ").push_bind(unit);
        }
        if filter.dashboard_source {
            let Agent::User(user) = viewer else {
                query.push(" AND FALSE");
                return;
            };
            query
                .push(" AND io.is_data_pipe_active AND io.data_pipe_yml IS NOT NULL AND io.creator_uuid = ")
                .push_bind(user.uuid);
        }
        let Some(output) = filter.output_uuid else {
            if let Agent::Unit(unit) = viewer {
                query.push(" AND io.unit_uuid = ").push_bind(*unit);
            }
            return;
        };
        query
            .push(" AND EXISTS (SELECT 1 FROM links
             JOIN units_io AS linked_output ON linked_output.uuid = links.output_uuid
             WHERE (links.status IS NULL OR links.status='Active') AND links.input_uuid = io.uuid AND links.output_uuid = ")
            .push_bind(output);
        match viewer {
            Agent::Unit(owner) => {
                query.push(" AND ");
                input_allows_link(query, reserved_inputs);
                query.push(" AND ");
                linked_to_owned_output(query, *owner);
            }
            Agent::User(user) => {
                query
                    .push(" AND (linked_output.creator_uuid = ")
                    .push_bind(user.uuid)
                    .push(" OR io.creator_uuid = ")
                    .push_bind(user.uuid)
                    .push(")");
            }
            _ => {
                query.push(" AND FALSE");
            }
        }
        query.push(")");
    }
}

impl TryFrom<UnitIoDetailsRow> for UnitIo {
    type Error = anyhow::Error;

    fn try_from(row: UnitIoDetailsRow) -> Result<Self> {
        let visibility_level =
            Visibility::from_wire(&row.visibility_level).context("Invalid UnitIO visibility")?;
        Ok(Self {
            uuid: row.uuid,
            direction: Direction::from_wire(&row.direction).context("Invalid UnitIO direction")?,
            visibility_level,
            is_rewritable_input: row.is_rewritable_input,
            topic_name: row.topic_name,
            last_update_datetime: row.last_update_datetime,
            is_data_pipe_active: row.is_data_pipe_active,
            data_pipe_yml: row.data_pipe_yml,
            data_pipe_status: row.data_pipe_status,
            data_pipe_error: row.data_pipe_error,
            create_datetime: row.create_datetime,
            state: row.state,
            last_message_error: row.last_message_error,
            unit_uuid: row.unit_uuid,
            creator_uuid: row.creator_uuid,
        })
    }
}

impl MqttTopics for PostgresStore {
    fn calibration_topic(&self, uuid: Uuid) -> bool {
        self.resources.probe(uuid).is_some()
    }
    async fn topic_access(&self, uuid: Uuid, unit: Option<Uuid>) -> Result<MqttTopicAccess> {
        let (unit_exists, owner_uuid, direction): (bool, Option<Uuid>, Option<String>) =
            sqlx::query_as(
                "SELECT $2::uuid IS NULL OR EXISTS (SELECT 1 FROM units WHERE uuid = $2),
                        topic.unit_uuid, topic.type::text
                 FROM (SELECT 1) AS request
                 LEFT JOIN units_io AS topic ON topic.uuid = $1",
            )
            .bind(uuid)
            .bind(unit)
            .fetch_one(&self.pool)
            .await
            .context("Read Unit and UnitIO for MQTT authorization")?;
        let owner = if let (true, Some(direction)) = (unit_exists, direction) {
            Some(TopicOwner {
                unit_uuid: owner_uuid.context("UnitIO has no owning Unit")?,
                direction: Direction::from_wire(&direction).context("Invalid UnitIO direction")?,
            })
        } else {
            None
        };
        Ok(MqttTopicAccess { unit_exists, owner })
    }
}

impl UnitIoStore for PostgresStore {
    fn billing_allows(&self, user_uuid: Uuid) -> bool {
        PostgresStore::billing_allows(self, user_uuid)
    }

    fn delivered_external_output(&self, user_uuid: Uuid, unit_io_uuid: Uuid) {
        use crate::use_cases::telemetry::resources::{
            MessageCounts, RecordTraffic, ResourceIncrement,
        };
        self.resources.record(ResourceIncrement {
            user_uuid,
            unit_io_uuid,
            at: chrono::Utc::now(),
            messages: MessageCounts {
                external_out: 1,
                ..Default::default()
            },
            ..Default::default()
        });
    }
    async fn unit_io(&self, uuid: Uuid) -> Result<Option<UnitIo>> {
        UnitIoDetailsRow::for_uuid(&self.pool, uuid).await
    }

    async fn list_unit_ios(
        &self,
        filter: &UnitIoFilter,
        viewer: &Agent,
        reserved_inputs: &[String],
        page: Page,
    ) -> Result<Paged<UnitIo>> {
        let search = search_patterns(&filter.search);
        let direction = sort_direction(filter.order);
        let mut query = QueryBuilder::new(
            "WITH matching AS NOT MATERIALIZED (SELECT io.uuid, io.create_datetime FROM units_io AS io",
        );
        UnitIoDetailsRow::apply_filter(&mut query, filter, viewer, &search, reserved_inputs);
        query
            .push(
                ") SELECT totals.total_count, page.*
            FROM (SELECT count(*) AS total_count FROM matching) AS totals LEFT JOIN (",
            )
            .push(UnitIoDetailsRow::DETAIL_SELECT)
            .push(" JOIN (SELECT uuid FROM matching ORDER BY create_datetime ")
            .push(direction);
        append_page(&mut query, page);
        query
            .push(") AS selected ON io.uuid = selected.uuid) AS page ON TRUE ORDER BY page.create_datetime ")
            .push(direction);
        let rows = query
            .build()
            .fetch_all(&self.pool)
            .await
            .context("List matching UnitIOs")?;
        counted_page(rows, |row| UnitIoDetailsRow::from_row(row)?.try_into())
    }
}

impl PipeSettingsStore for PostgresStore {
    async fn store_pipe_config(&self, uuid: Uuid, text: &str) -> Result<bool> {
        let result = sqlx::query("UPDATE units_io SET data_pipe_yml = $2 WHERE uuid = $1")
            .bind(uuid)
            .bind(text)
            .execute(&self.pool)
            .await
            .context("Store DataPipe configuration")?;
        Ok(result.rows_affected() != 0)
    }
}

pub struct LockedUnitIoSettings {
    transaction: Transaction<'static, Postgres>,
    uuid: Uuid,
}

impl UnitIoSettingsStore for PostgresStore {
    type Pending = LockedUnitIoSettings;

    async fn lock_unit_io_settings(
        &self,
        unit: Uuid,
        uuid: Uuid,
    ) -> Result<Self::Pending, ApplicationError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin UnitIO settings change")?;
        UnitRow::for_uuid(&mut *transaction, unit, true)
            .await?
            .ok_or_else(unit_not_found)?;
        UnitIoDetailsRow::for_uuid(&mut *transaction, uuid)
            .await?
            .filter(|io| io.unit_uuid == unit)
            .ok_or_else(unit_io_not_found)?;
        Ok(LockedUnitIoSettings { transaction, uuid })
    }
}

impl PendingUnitIoSettings for LockedUnitIoSettings {
    async fn commit(
        mut self,
        settings: &UnitIoSettings,
        updated_at: NaiveDateTime,
    ) -> Result<Option<UnitIo>> {
        let changed = sqlx::query(
            "UPDATE units_io SET is_rewritable_input = COALESCE($2, is_rewritable_input),
             is_data_pipe_active = COALESCE($3, is_data_pipe_active),
             last_update_datetime = $4
             WHERE uuid = $1",
        )
        .bind(self.uuid)
        .bind(settings.is_rewritable_input)
        .bind(settings.is_data_pipe_active)
        .bind(updated_at)
        .execute(&mut *self.transaction)
        .await
        .context("Update UnitIO settings")?;
        if changed.rows_affected() == 0 {
            return Ok(None);
        }
        let row = UnitIoDetailsRow::for_uuid(&mut *self.transaction, self.uuid).await?;
        self.transaction.commit().await?;
        Ok(row)
    }
}

impl MqttPayloadLimit for PostgresStore {
    async fn mqtt_payload_kib(&self) -> Result<i32> {
        sqlx::query_scalar("SELECT pu_mqtt_max_payload_size FROM instance_settings WHERE uuid = $1")
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&self.pool)
            .await
            .context("Read MQTT payload size limit")
    }
}

impl InputStateStore for PostgresStore {
    async fn store_input_state(
        &self,
        uuid: Uuid,
        state: &str,
        updated: NaiveDateTime,
    ) -> Result<Option<UnitIo>> {
        let mut transaction = self.pool.begin().await?;
        let changed = sqlx::query(
            "UPDATE units_io SET state = $2, last_update_datetime = $3 WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(state)
        .bind(updated)
        .execute(&mut *transaction)
        .await
        .context("Store input state")?;
        if changed.rows_affected() == 0 {
            return Ok(None);
        }
        let row = UnitIoDetailsRow::for_uuid(&mut *transaction, uuid).await?;
        transaction.commit().await?;
        Ok(row)
    }
}
