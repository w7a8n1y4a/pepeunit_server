use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use serde::{Deserialize, de::value::StrDeserializer};
use serde_json::Value;
use sqlx::{Executor, Postgres, QueryBuilder};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::{
    topics::Visibility,
    unit::{FirmwareUpdateStatus, Unit, UnitTelemetry},
};
use crate::use_cases::devices::unit::{StoredUnitState, UnitCatalog, UnitOwners, UnitStateStore};

#[derive(sqlx::FromRow)]
pub(super) struct UnitRow {
    uuid: Uuid,
    icon_uuid: Uuid,
    visibility_level: String,
    name: String,
    create_datetime: NaiveDateTime,
    is_auto_update_unit: bool,
    is_compilable_unit: bool,
    is_only_tag_update: bool,
    target_firmware_platform: Option<String>,
    target_branch: String,
    target_commit: Option<String>,
    unit_state_dict: Option<String>,
    current_commit_version: Option<String>,
    last_update_datetime: NaiveDateTime,
    creator_uuid: Uuid,
    repo_uuid: Uuid,
    cipher_env_dict: Option<String>,
    firmware_update_status: Option<String>,
    firmware_update_error: Option<String>,
    last_firmware_update_datetime: Option<NaiveDateTime>,
}

impl UnitRow {
    pub const DETAIL_SELECT: &str = "SELECT unit.uuid, unit.icon_uuid, unit.visibility_level, unit.name,
        unit.create_datetime, unit.is_auto_update_unit, unit.is_compilable_unit, unit.is_only_tag_update,
        unit.target_firmware_platform, unit.target_branch, unit.target_commit, unit.unit_state_dict,
        unit.current_commit_version, unit.last_update_datetime, unit.creator_uuid, unit.repo_uuid, unit.cipher_env_dict,
        unit.firmware_update_status, unit.firmware_update_error, unit.last_firmware_update_datetime
        FROM units AS unit";

    pub fn uuid(&self) -> Uuid {
        self.uuid
    }

    pub(super) async fn for_uuid<'e>(
        executor: impl Executor<'e, Database = Postgres>,
        uuid: Uuid,
        lock: bool,
    ) -> Result<Option<Unit>> {
        let mut query = QueryBuilder::new(Self::DETAIL_SELECT);
        query.push(" WHERE unit.uuid = ").push_bind(uuid);
        if lock {
            query.push(" FOR UPDATE");
        }
        let row = query
            .build_query_as::<Self>()
            .fetch_optional(executor)
            .await
            .context("Read Unit")?;
        row.map(Unit::try_from).transpose()
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct UnitStateFields {
    ifconfig: Value,
    millis: Value,
    mem_free: Value,
    mem_alloc: Value,
    freq: Value,
    statvfs: Value,
    pu_commit_version: Value,
}

impl TryFrom<UnitRow> for Unit {
    type Error = anyhow::Error;

    fn try_from(row: UnitRow) -> Result<Self> {
        let visibility_level =
            Visibility::from_wire(&row.visibility_level).context("Invalid Unit visibility")?;
        let firmware_update_status = row
            .firmware_update_status
            .as_deref()
            .map(|status| {
                FirmwareUpdateStatus::deserialize(StrDeserializer::<serde::de::value::Error>::new(
                    status,
                ))
            })
            .transpose()
            .context("Invalid Unit firmware update status")?;
        Ok(Self {
            uuid: row.uuid,
            icon_uuid: row.icon_uuid,
            visibility_level,
            name: row.name,
            create_datetime: row.create_datetime,
            is_auto_update_unit: row.is_auto_update_unit,
            is_compilable_unit: row.is_compilable_unit,
            is_only_tag_update: row.is_only_tag_update,
            target_firmware_platform: row.target_firmware_platform,
            target_branch: row.target_branch,
            target_commit: row.target_commit,
            unit_state: row
                .unit_state_dict
                .as_deref()
                .and_then(UnitStateFields::decode),
            current_commit_version: row.current_commit_version,
            last_update_datetime: row.last_update_datetime,
            creator_uuid: row.creator_uuid,
            repo_uuid: row.repo_uuid,
            cipher_env_dict: row.cipher_env_dict,
            firmware_update_status,
            firmware_update_error: row.firmware_update_error,
            last_firmware_update_datetime: row.last_firmware_update_datetime,
        })
    }
}

impl UnitStateFields {
    fn decode(state: &str) -> Option<UnitTelemetry> {
        if !state.trim_start().starts_with('{') {
            return None;
        }
        let fields: Self = serde_json::from_str(state).ok()?;
        Some(UnitTelemetry {
            ifconfig: Self::array(fields.ifconfig),
            millis: Self::number(&fields.millis),
            mem_free: Self::number(&fields.mem_free),
            mem_alloc: Self::number(&fields.mem_alloc),
            freq: Self::number(&fields.freq),
            statvfs: Self::array(fields.statvfs),
            pu_commit_version: match fields.pu_commit_version {
                Value::String(version) => Some(version),
                _ => None,
            },
        })
    }

    fn number(value: &Value) -> Option<f64> {
        match value {
            Value::Bool(value) => Some(f64::from(u8::from(*value))),
            _ => value.as_f64(),
        }
    }

    fn array(value: Value) -> Vec<Value> {
        match value {
            Value::Array(items) => items,
            _ => Vec::new(),
        }
    }
}

impl UnitCatalog for PostgresStore {
    async fn unit(&self, uuid: Uuid) -> Result<Option<Unit>> {
        UnitRow::for_uuid(&self.pool, uuid, false).await
    }
}

impl UnitStateStore for PostgresStore {
    async fn state_storage(&self, uuid: Uuid) -> Result<Option<StoredUnitState>> {
        let row: Option<(Uuid, Option<String>)> =
            sqlx::query_as("SELECT creator_uuid, cipher_state_storage FROM units WHERE uuid = $1")
                .bind(uuid)
                .fetch_optional(&self.pool)
                .await
                .context("Read encrypted Unit state")?;
        Ok(row.map(|(creator, ciphertext)| StoredUnitState {
            creator,
            ciphertext,
        }))
    }

    async fn put_state_storage(
        &self,
        uuid: Uuid,
        ciphertext: Option<&str>,
        at: NaiveDateTime,
    ) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE units
             SET cipher_state_storage = $2, last_update_datetime = GREATEST(last_update_datetime, $3)
             WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(ciphertext)
        .bind(at)
        .execute(&self.pool)
        .await
        .context("Store encrypted Unit state")?;
        Ok(updated.rows_affected() != 0)
    }

    async fn cipher_max_length(&self) -> Result<i32> {
        sqlx::query_scalar(
            "SELECT pu_instance_cipher_max_length FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read the encryption content limit")
    }
}

impl UnitOwners for PostgresStore {
    async fn unit_owner(&self, uuid: Uuid) -> Result<Option<Uuid>> {
        sqlx::query_scalar("SELECT creator_uuid FROM units WHERE uuid = $1")
            .bind(uuid)
            .fetch_optional(&self.pool)
            .await
            .context("Read Unit owner")
    }

    async fn unit_name(&self, uuid: Uuid) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT name FROM units WHERE uuid = $1")
            .bind(uuid)
            .fetch_optional(&self.pool)
            .await
            .context("Read Unit name")
    }
}
