use anyhow::{Context, Result, ensure};
use chrono::{NaiveDateTime, Utc};
use sqlx::{Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::identity::icons::{IconContent, IconMetadata, IconTarget, IconTargetKind};
use crate::use_cases::identity::icons::{IconReplacements, IconStore, LockedIconTarget};

pub struct IconReplacement {
    target: IconTarget,
    creator: Option<Uuid>,
    previous: Uuid,
    transaction: Transaction<'static, Postgres>,
}

impl IconStore for PostgresStore {
    async fn icon_contents(&self, uuids: &[Uuid]) -> Result<Vec<(Uuid, IconContent)>> {
        let rows: Vec<(Uuid, Vec<u8>, String)> = sqlx::query_as(
            "SELECT uuid, image_bin, image_hash FROM icons
             WHERE uuid = ANY($1) AND octet_length(image_bin) <= $2",
        )
        .bind(uuids)
        .bind(i32::try_from(IconContent::MAX_BYTES)?)
        .fetch_all(&self.pool)
        .await
        .context("Read icon content")?;
        Ok(rows
            .into_iter()
            .map(|(uuid, png, image_hash)| (uuid, IconContent { png, image_hash }))
            .collect())
    }
}

impl IconReplacements for PostgresStore {
    type Locked = IconReplacement;

    async fn lock_icon_target(&self, target: IconTarget) -> Result<Option<Self::Locked>> {
        if target.kind == IconTargetKind::Instance && target.uuid != Self::SETTINGS_UUID {
            return Ok(None);
        }
        let (table, creator) = target_columns(target.kind);
        let mut transaction = self.pool.begin().await?;
        let mut query = QueryBuilder::new("SELECT icon_uuid, ");
        query
            .push(creator)
            .push(" FROM ")
            .push(table)
            .push(" WHERE uuid = ")
            .push_bind(target.uuid)
            .push(" FOR UPDATE");
        let locked: Option<(Uuid, Option<Uuid>)> = query
            .build_query_as()
            .fetch_optional(&mut *transaction)
            .await
            .context("Lock icon target")?;
        let Some((previous, creator)) = locked else {
            transaction.rollback().await?;
            return Ok(None);
        };
        Ok(Some(IconReplacement {
            target,
            creator,
            previous,
            transaction,
        }))
    }
}

impl LockedIconTarget for IconReplacement {
    fn creator(&self) -> Option<Uuid> {
        self.creator
    }

    async fn replace(mut self, image: IconContent) -> Result<IconMetadata> {
        let metadata = stage_icon(&mut self.transaction, image, Utc::now().naive_utc()).await?;
        let (table, _) = target_columns(self.target.kind);
        let mut update = QueryBuilder::new("UPDATE ");
        update
            .push(table)
            .push(" SET icon_uuid = ")
            .push_bind(metadata.uuid)
            .push(" WHERE uuid = ")
            .push_bind(self.target.uuid);
        let changed = update
            .build()
            .execute(&mut *self.transaction)
            .await
            .context("Install replacement icon")?;
        ensure!(
            changed.rows_affected() == 1,
            "Locked icon target disappeared"
        );
        sqlx::query("DELETE FROM icons WHERE uuid = $1")
            .bind(self.previous)
            .execute(&mut *self.transaction)
            .await
            .context("Remove replaced icon")?;
        self.transaction
            .commit()
            .await
            .context("Commit icon replacement")?;
        Ok(metadata)
    }
}

pub(super) async fn stage_icon(
    transaction: &mut Transaction<'_, Postgres>,
    image: IconContent,
    create_datetime: NaiveDateTime,
) -> Result<IconMetadata> {
    let uuid = Uuid::new_v4();
    let size = i32::try_from(image.png.len())?;
    sqlx::query(
        "INSERT INTO icons (uuid, image_bin, create_datetime, size, image_hash)
                 VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(uuid)
    .bind(image.png)
    .bind(create_datetime)
    .bind(size)
    .bind(&image.image_hash)
    .execute(&mut **transaction)
    .await
    .context("Store icon content")?;
    Ok(IconMetadata {
        uuid,
        size,
        image_hash: image.image_hash,
        create_datetime,
    })
}

fn target_columns(kind: IconTargetKind) -> (&'static str, &'static str) {
    match kind {
        IconTargetKind::User => ("users", "NULL::uuid"),
        IconTargetKind::Unit => ("units", "creator_uuid"),
        IconTargetKind::Instance => ("instance_settings", "NULL::uuid"),
    }
}
