use anyhow::{Context, Result};
use sqlx::{Executor, Postgres};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::topics::TopicLink;
use crate::use_cases::devices::links::{LinkEndpoints, LinkStore, link_exists};
use crate::use_cases::devices::unit_io::unit_io_not_found;
use crate::use_cases::errors::ApplicationError;

impl LinkStore for PostgresStore {
    async fn contains_link(&self, endpoints: LinkEndpoints) -> Result<bool> {
        contains_link(&self.pool, endpoints).await
    }

    async fn create_link(&self, link: TopicLink) -> Result<TopicLink, ApplicationError> {
        let endpoints = LinkEndpoints {
            output_uuid: link.output_uuid,
            input_uuid: link.input_uuid,
        };
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin UnitIO link creation")?;
        let locked: Vec<Uuid> = sqlx::query_scalar(
            "SELECT uuid FROM units_io
             WHERE uuid = ANY($1) ORDER BY uuid FOR UPDATE",
        )
        .bind([endpoints.output_uuid, endpoints.input_uuid].as_slice())
        .fetch_all(&mut *transaction)
        .await
        .context("Lock link endpoints")?;
        if locked.len() != 2 {
            return Err(unit_io_not_found().into());
        }
        if contains_link(&mut *transaction, endpoints).await? {
            return Err(link_exists().into());
        }
        sqlx::query("INSERT INTO links (uuid, output_uuid, input_uuid, creator_uuid) VALUES ($1, $2, $3, $4)")
            .bind(link.uuid)
            .bind(link.output_uuid)
            .bind(link.input_uuid)
            .bind(link.creator_uuid)
            .execute(&mut *transaction)
            .await
            .context("Insert UnitIO link")?;
        transaction
            .commit()
            .await
            .context("Commit UnitIO link creation")?;
        Ok(link)
    }

    async fn find_link(&self, endpoints: LinkEndpoints) -> Result<Option<TopicLink>> {
        let row: Option<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT uuid, creator_uuid FROM links WHERE output_uuid = $1 AND input_uuid = $2
               AND status IS DISTINCT FROM 'Deleted'",
        )
        .bind(endpoints.output_uuid)
        .bind(endpoints.input_uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Find UnitIO link")?;
        Ok(row.map(|(uuid, creator_uuid)| TopicLink {
            uuid,
            creator_uuid,
            output_uuid: endpoints.output_uuid,
            input_uuid: endpoints.input_uuid,
        }))
    }

    async fn remove_link(&self, uuid: Uuid) -> Result<()> {
        sqlx::query(
            "WITH signed AS (
                UPDATE links SET status = 'Deleted' WHERE uuid = $1 AND status IN ('Pending', 'Active')
             )
             DELETE FROM links WHERE uuid = $1 AND proposal_uuid IS NULL",
        )
        .bind(uuid)
        .execute(&self.pool)
        .await
        .context("Remove UnitIO link")?;
        Ok(())
    }
}

async fn contains_link<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    endpoints: LinkEndpoints,
) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM links WHERE output_uuid = $1 AND input_uuid = $2
                        AND status IS DISTINCT FROM 'Deleted')",
    )
    .bind(endpoints.output_uuid)
    .bind(endpoints.input_uuid)
    .fetch_one(executor)
    .await
    .context("Check for an existing UnitIO link")
}
