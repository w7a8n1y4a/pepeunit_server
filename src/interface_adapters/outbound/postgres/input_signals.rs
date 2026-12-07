use anyhow::{Context, Result};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::input_signal::InputSignal;
use crate::use_cases::devices::input_signals::{InputSignalStore, SignalOwner, SignalWrite};
use crate::use_cases::pagination::{Page, Paged};

#[derive(sqlx::FromRow)]
struct SignalRow {
    uuid: Uuid,
    name: String,
    payload: String,
}

impl From<SignalRow> for InputSignal {
    fn from(row: SignalRow) -> Self {
        Self {
            uuid: row.uuid,
            name: row.name,
            payload: row.payload,
        }
    }
}

impl InputSignalStore for PostgresStore {
    async fn input_signals(&self, owner: SignalOwner, page: Page) -> Result<Paged<InputSignal>> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *transaction)
            .await?;
        let total_count = sqlx::query_scalar(
            "SELECT count(*) FROM unit_input_signals WHERE input_uuid = $1 AND user_uuid = $2",
        )
        .bind(owner.input)
        .bind(owner.user)
        .fetch_one(&mut *transaction)
        .await
        .context("Count saved input signals")?;
        let rows = sqlx::query_as::<_, SignalRow>(
            "SELECT uuid, name, payload FROM unit_input_signals
             WHERE input_uuid = $1 AND user_uuid = $2 ORDER BY uuid OFFSET $3 LIMIT $4",
        )
        .bind(owner.input)
        .bind(owner.user)
        .bind(page.offset)
        .bind(page.limit)
        .fetch_all(&mut *transaction)
        .await
        .context("List saved input signals")?;
        transaction.commit().await?;
        Ok(Paged {
            total_count,
            items: rows.into_iter().map(InputSignal::from).collect(),
        })
    }

    async fn input_signal(&self, owner: SignalOwner, uuid: Uuid) -> Result<Option<InputSignal>> {
        let row = sqlx::query_as::<_, SignalRow>(
            "SELECT uuid, name, payload FROM unit_input_signals
             WHERE input_uuid = $1 AND user_uuid = $2 AND uuid = $3",
        )
        .bind(owner.input)
        .bind(owner.user)
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Read saved input signal")?;
        Ok(row.map(InputSignal::from))
    }

    async fn save_input_signal(
        &self,
        owner: SignalOwner,
        signal: InputSignal,
        mode: SignalWrite,
    ) -> Result<Option<InputSignal>> {
        let sql = match mode {
            SignalWrite::Create => {
                "INSERT INTO unit_input_signals (input_uuid, user_uuid, uuid, name, payload)
                 SELECT $1, $2, $3, $4, $5 FROM units_io WHERE uuid = $1 AND type = 'Input'
                 ON CONFLICT (uuid) DO UPDATE SET name = unit_input_signals.name
                 WHERE unit_input_signals.input_uuid = $1 AND unit_input_signals.user_uuid = $2
                 RETURNING uuid, name, payload"
            }
            SignalWrite::Update => {
                "UPDATE unit_input_signals SET name = $4, payload = $5
                 WHERE input_uuid = $1 AND user_uuid = $2 AND uuid = $3
                 RETURNING uuid, name, payload"
            }
        };
        let row = sqlx::query_as::<_, SignalRow>(sql)
            .bind(owner.input)
            .bind(owner.user)
            .bind(signal.uuid)
            .bind(signal.name)
            .bind(signal.payload)
            .fetch_optional(&self.pool)
            .await
            .context("Save input signal")?;
        Ok(row.map(InputSignal::from))
    }

    async fn remove_input_signal(&self, owner: SignalOwner, uuid: Uuid) -> Result<bool> {
        let result = sqlx::query(
            "DELETE FROM unit_input_signals WHERE input_uuid = $1 AND user_uuid = $2 AND uuid = $3",
        )
        .bind(owner.input)
        .bind(owner.user)
        .bind(uuid)
        .execute(&self.pool)
        .await
        .context("Delete saved input signal")?;
        Ok(result.rows_affected() != 0)
    }
}
