use anyhow::{Context, Result};
use sqlx::{Executor, Postgres};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::devices::topics::{LinkUsage, TopicLink};
use crate::use_cases::devices::links::{LinkEndpoints, LinkStore};
use crate::use_cases::devices::unit_io::unit_io_not_found;
use crate::use_cases::errors::ApplicationError;

impl LinkStore for PostgresStore {
    async fn connection_usage(&self, endpoints: LinkEndpoints) -> Result<LinkUsage> {
        link_usage(&self.pool, endpoints).await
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
        let capacities: Vec<(Uuid, i32)> = sqlx::query_as(
            "SELECT uuid, max_connections FROM units_io
             WHERE uuid = ANY($1) ORDER BY uuid FOR UPDATE",
        )
        .bind([endpoints.output_uuid, endpoints.input_uuid].as_slice())
        .fetch_all(&mut *transaction)
        .await
        .context("Lock link endpoints")?;
        let cap = |uuid| {
            capacities
                .iter()
                .find(|(node, _)| *node == uuid)
                .map(|(_, cap)| *cap)
                .ok_or_else(unit_io_not_found)
        };
        endpoints.check_usage(
            link_usage(&mut *transaction, endpoints).await?,
            cap(endpoints.input_uuid)?,
            cap(endpoints.output_uuid)?,
        )?;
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
            "SELECT uuid, creator_uuid FROM links WHERE output_uuid = $1 AND input_uuid = $2",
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
        sqlx::query("DELETE FROM links WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Remove UnitIO link")?;
        Ok(())
    }
}

async fn link_usage<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    endpoints: LinkEndpoints,
) -> Result<LinkUsage> {
    let (incoming, outgoing, exists) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM links WHERE input_uuid = $1),
                (SELECT count(*) FROM links WHERE output_uuid = $2),
                EXISTS (SELECT 1 FROM links WHERE input_uuid = $1 AND output_uuid = $2)",
    )
    .bind(endpoints.input_uuid)
    .bind(endpoints.output_uuid)
    .fetch_one(executor)
    .await
    .context("Count connections at link endpoints")?;
    Ok(LinkUsage {
        incoming,
        outgoing,
        exists,
    })
}
