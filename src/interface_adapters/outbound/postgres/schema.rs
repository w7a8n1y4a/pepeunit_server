use anyhow::{Context, Result, ensure};
use chrono::Utc;
use sqlx::{Connection, Postgres, Transaction, pool::PoolConnection};

use super::{PostgresStore, icons::stage_icon};
use crate::interface_adapters::outbound::{documents::images::PngIcons, migrations::Revision};
use crate::use_cases::identity::icons::IconImages;

pub(crate) struct PostgresMigrations(PoolConnection<Postgres>);

impl PostgresStore {
    pub(crate) async fn postgres_migrations(&self) -> Result<PostgresMigrations> {
        const LOCK: i64 = i64::from_be_bytes(*b"pepeutpg");
        let lock = self
            .migration_lock(LOCK)
            .await
            .context("Lock PostgreSQL migrations")?;
        Ok(PostgresMigrations(lock))
    }
}

impl PostgresMigrations {
    const REVISIONS: &[Revision] = include!(concat!(env!("OUT_DIR"), "/postgres_migrations.rs"));

    pub async fn upgrade(&mut self, domain: Option<&str>) -> Result<Vec<&'static str>> {
        let applied = self.applied_count().await?;
        let mut upgraded = Vec::new();
        for (index, revision) in Self::REVISIONS.iter().enumerate().skip(applied) {
            revision.validate()?;
            let mut transaction = self.0.begin().await?;
            sqlx::raw_sql(revision.up)
                .execute(&mut *transaction)
                .await
                .with_context(|| format!("Upgrade PostgreSQL migration {}", revision.id))?;
            if index == 0 {
                let domain =
                    domain.context("PU_DOMAIN is required to create the initial instance icon")?;
                Self::initialize_instance(&mut transaction, domain).await?;
            }
            sqlx::query("INSERT INTO public.schema_migrations (id) VALUES ($1)")
                .bind(revision.id)
                .execute(&mut *transaction)
                .await
                .context("Record PostgreSQL migration")?;
            transaction
                .commit()
                .await
                .context("Commit PostgreSQL migration")?;
            upgraded.push(revision.id);
        }
        Ok(upgraded)
    }

    pub async fn head(&mut self) -> Result<Option<&'static str>> {
        Ok(self
            .applied_count()
            .await?
            .checked_sub(1)
            .map(|index| Self::REVISIONS[index].id))
    }

    pub async fn rollback(&mut self) -> Result<&'static str> {
        let index = self
            .applied_count()
            .await?
            .checked_sub(1)
            .context("No PostgreSQL migrations have been applied")?;
        let revision = &Self::REVISIONS[index];
        revision.validate()?;
        let mut transaction = self.0.begin().await?;
        sqlx::raw_sql(revision.down)
            .execute(&mut *transaction)
            .await
            .with_context(|| format!("Roll back PostgreSQL migration {}", revision.id))?;
        let deleted = sqlx::query("DELETE FROM public.schema_migrations WHERE id = $1")
            .bind(revision.id)
            .execute(&mut *transaction)
            .await
            .context("Update PostgreSQL migration history")?;
        ensure!(
            deleted.rows_affected() == 1,
            "PostgreSQL migration history changed"
        );
        transaction
            .commit()
            .await
            .context("Commit PostgreSQL rollback")?;
        Ok(revision.id)
    }

    async fn applied_count(&mut self) -> Result<usize> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS public.schema_migrations (
                id text PRIMARY KEY,
                applied_at timestamptz NOT NULL DEFAULT now()
            )",
        )
        .execute(&mut *self.0)
        .await
        .context("Create PostgreSQL migration history")?;
        let applied: Vec<String> =
            sqlx::query_scalar("SELECT id FROM public.schema_migrations ORDER BY id COLLATE \"C\"")
                .fetch_all(&mut *self.0)
                .await
                .context("Read PostgreSQL migration history")?;
        ensure!(
            applied.len() <= Self::REVISIONS.len(),
            "PostgreSQL has migrations newer than this binary"
        );
        for (id, revision) in applied.iter().zip(Self::REVISIONS) {
            revision.verify_id(id)?;
        }
        Ok(applied.len())
    }

    async fn initialize_instance(
        transaction: &mut Transaction<'_, Postgres>,
        domain: &str,
    ) -> Result<()> {
        let image = PngIcons.generate(domain.to_owned()).await?;
        let icon = stage_icon(transaction, image, Utc::now().naive_utc()).await?;
        sqlx::query("INSERT INTO public.instance_settings (uuid, icon_uuid) VALUES ($1, $2)")
            .bind(PostgresStore::SETTINGS_UUID)
            .bind(icon.uuid)
            .execute(&mut **transaction)
            .await
            .context("Seed instance settings")?;
        Ok(())
    }

    pub async fn release(self) -> Result<()> {
        self.0
            .close()
            .await
            .context("Release the PostgreSQL migration lock")
    }
}
