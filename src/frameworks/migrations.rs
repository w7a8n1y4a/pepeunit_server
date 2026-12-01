use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;

use super::{migration_files::Backend, settings::DatabaseEnvironment};
use crate::interface_adapters::outbound::{clickhouse::ClickHouseStore, postgres::PostgresStore};

#[derive(Clone, Copy)]
pub enum Target {
    Both,
    Postgres,
    ClickHouse,
}

pub struct Migrations;

impl Target {
    pub fn parse(argument: Option<&OsStr>) -> Result<Self> {
        match argument {
            None => Ok(Self::Both),
            Some(value) if value == "both" => Ok(Self::Both),
            Some(value) if value == "postgres" => Ok(Self::Postgres),
            Some(value) if value == "clickhouse" => Ok(Self::ClickHouse),
            _ => bail!("Migration target must be both, postgres, or clickhouse"),
        }
    }

    fn backends(self) -> &'static [Backend] {
        match self {
            Self::Both => &Backend::ALL,
            Self::Postgres => &[Backend::Postgres],
            Self::ClickHouse => &[Backend::ClickHouse],
        }
    }
}

impl Migrations {
    pub fn create(name: &str, target: Target) -> Result<()> {
        ensure!(
            Backend::valid_name(name),
            "Use a lowercase snake_case migration name with up to 64 characters"
        );
        let project = Path::new(".");
        let manifest = OpenOptions::new()
            .read(true)
            .write(true)
            .open(project.join("Cargo.toml"))
            .context("Run migration-create from the writable project root")?;
        manifest.lock().context("Lock migration file creation")?;
        let timestamp = Utc::now().format(Backend::TIMESTAMP_FORMAT).to_string();
        let id = format!("{timestamp}_{name}");
        let mut paths = Vec::new();
        for &backend in target.backends() {
            let directory = project.join(backend.directory());
            let existing = backend.sources(project)?;
            ensure!(
                existing
                    .last()
                    .is_none_or(|entry| timestamp.as_str() >= &entry[..Backend::TIMESTAMP_LENGTH]),
                "A later migration already exists in {}",
                directory.display()
            );
            paths.extend([
                backend.file(project, &id, "up"),
                backend.file(project, &id, "down"),
            ]);
        }
        let mut created = Vec::new();
        for path in &paths {
            if let Err(error) = OpenOptions::new().create_new(true).write(true).open(path) {
                for &previous in &created {
                    fs::remove_file(previous).with_context(|| {
                        format!("Clean up incomplete migration at {previous:?}")
                    })?;
                }
                return Err(error).with_context(|| format!("Create {}", path.display()));
            }
            created.push(path);
        }
        for path in created {
            println!("Created {}", path.display());
        }
        Ok(())
    }

    pub async fn upgrade(target: Target) -> Result<()> {
        let postgres = PostgresStore::connect(&DatabaseEnvironment::postgres_dsn()?, 2).await?;
        if matches!(target, Target::Both | Target::Postgres) {
            let domain = DatabaseEnvironment::migration_domain();
            let applied = Self::upgrade_postgres(&postgres, domain.as_deref()).await?;
            Self::report_upgrades("PostgreSQL", &applied);
        }
        if matches!(target, Target::Both | Target::ClickHouse) {
            let clickhouse = DatabaseEnvironment::clickhouse_dsn()?;
            let applied = Self::upgrade_clickhouse(&postgres, &clickhouse).await?;
            Self::report_upgrades("ClickHouse", &applied);
        }
        Ok(())
    }

    pub async fn rollback(target: Target) -> Result<()> {
        let postgres = PostgresStore::connect(&DatabaseEnvironment::postgres_dsn()?, 2).await?;
        match target {
            Target::Postgres => {
                let mut schema = postgres.postgres_migrations().await?;
                let result = schema.rollback().await;
                let release = schema.release().await;
                println!("Rolled back PostgreSQL migration {}", result?);
                release?;
            }
            Target::ClickHouse => {
                let dsn = DatabaseEnvironment::clickhouse_dsn()?;
                let lock = postgres.lock_clickhouse_migrations().await?;
                let revision = ClickHouseStore::new(&dsn)?.rollback_schema().await?;
                lock.close()
                    .await
                    .context("Release the ClickHouse migration lock")?;
                println!("Rolled back ClickHouse migration {revision}");
            }
            Target::Both => {
                Self::rollback_latest(&postgres, &DatabaseEnvironment::clickhouse_dsn()?).await?
            }
        }
        Ok(())
    }

    pub async fn upgrade_postgres(
        postgres: &PostgresStore,
        domain: Option<&str>,
    ) -> Result<Vec<&'static str>> {
        let mut schema = postgres.postgres_migrations().await?;
        let result = schema.upgrade(domain).await;
        let release = schema.release().await;
        let applied = result?;
        release?;
        Ok(applied)
    }

    pub async fn upgrade_clickhouse(
        postgres: &PostgresStore,
        dsn: &str,
    ) -> Result<Vec<&'static str>> {
        let lock = postgres.lock_clickhouse_migrations().await?;
        let applied = ClickHouseStore::new(dsn)?.upgrade_schema().await?;
        lock.close()
            .await
            .context("Release the ClickHouse migration lock")?;
        Ok(applied)
    }

    async fn rollback_latest(postgres: &PostgresStore, clickhouse_dsn: &str) -> Result<()> {
        let mut pg = postgres.postgres_migrations().await?;
        let lock = postgres.lock_clickhouse_migrations().await?;
        let ch = ClickHouseStore::new(clickhouse_dsn)?.migrations().await?;
        let pg_head = pg.head().await?;
        let ch_head = ch.head().await?;
        let latest = pg_head
            .max(ch_head)
            .context("No migrations have been applied")?;
        if pg_head == Some(latest) {
            println!("Rolled back PostgreSQL migration {}", pg.rollback().await?);
        }
        if ch_head == Some(latest) {
            println!("Rolled back ClickHouse migration {}", ch.rollback().await?);
        }
        pg.release().await?;
        lock.close()
            .await
            .context("Release the ClickHouse migration lock")?;
        Ok(())
    }

    fn report_upgrades(database: &str, applied: &[&str]) {
        if !applied.is_empty() {
            println!("Applied {database} migrations: {}", applied.join(", "));
        }
    }
}
