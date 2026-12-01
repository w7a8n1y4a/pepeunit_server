use anyhow::{Context, Result, bail, ensure};
use klickhouse::{Client, QueryBuilder, Row};
use regex::Regex;

use super::{ClickHouseStore, NativeConnection};
use crate::interface_adapters::outbound::migrations::Revision;

#[derive(Row)]
struct MigrationRow {
    id: String,
    state: u8,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum MigrationState {
    Applying = 1,
    Applied,
    Reverting,
}

struct History {
    applied: usize,
    interrupted: Option<MigrationState>,
}

pub(crate) struct ClickHouseMigrations {
    client: Client,
    tokens: Regex,
}

impl ClickHouseStore {
    pub(crate) async fn migrations(&self) -> Result<ClickHouseMigrations> {
        let database = &self.connection.options.default_database;
        let primary = self.connection.migration_client("").await?;
        let escaped = database.replace('\\', "\\\\").replace('"', "\"\"");
        primary
            .execute(format!("CREATE DATABASE IF NOT EXISTS \"{escaped}\""))
            .await
            .context("Create ClickHouse database")?;
        drop(primary);
        let client = self.connection.migration_client(database).await?;
        client
            .execute(ClickHouseMigrations::CREATE_HISTORY)
            .await
            .context("Create ClickHouse migration history")?;
        Ok(ClickHouseMigrations {
            client,
            tokens: Regex::new(ClickHouseMigrations::STATEMENT_TOKENS)
                .context("Compile ClickHouse migration tokenizer")?,
        })
    }

    pub async fn upgrade_schema(&self) -> Result<Vec<&'static str>> {
        self.migrations().await?.upgrade().await
    }

    pub async fn rollback_schema(&self) -> Result<&'static str> {
        self.migrations().await?.rollback().await
    }
}

impl NativeConnection {
    async fn migration_client(&self, database: &str) -> Result<Client> {
        let mut options = self.options.clone();
        options.default_database = database.to_owned();
        options.settings.shift_remove("max_execution_time");
        Client::connect((&*self.host, self.port), options)
            .await
            .context("Connect to ClickHouse for migrations")
    }
}

impl ClickHouseMigrations {
    const REVISIONS: &[Revision] = include!(concat!(env!("OUT_DIR"), "/clickhouse_migrations.rs"));
    const CREATE_HISTORY: &str = "CREATE TABLE IF NOT EXISTS schema_migrations
        (id String, state UInt8) ENGINE = MergeTree ORDER BY id";
    const READ_HISTORY: &str = "SELECT id, state FROM schema_migrations ORDER BY id";
    const WRITE_HISTORY: &str = "INSERT INTO schema_migrations (id, state) FORMAT Native";
    const STATEMENT_TOKENS: &str = r#"(?s)--[^\n]*|/\*.*?\*/|'(?:\\.|''|[^'\\])*'|"(?:(?:\\.)|""|[^"\\])*"|`(?:\\.|``|[^`\\])*`|;"#;

    pub async fn upgrade(&self) -> Result<Vec<&'static str>> {
        let mut history = self.history().await?;
        ensure!(
            history.interrupted != Some(MigrationState::Reverting),
            "Complete the interrupted ClickHouse rollback before upgrading"
        );
        let mut upgraded = Vec::new();
        for revision in &Self::REVISIONS[history.applied..] {
            self.run_script(
                revision,
                revision.up,
                MigrationState::Applying,
                history.interrupted.take().is_some(),
            )
            .await?;
            self.set_state(revision.id, MigrationState::Applied).await?;
            upgraded.push(revision.id);
        }
        Ok(upgraded)
    }

    pub async fn head(&self) -> Result<Option<&'static str>> {
        let history = self.history().await?;
        ensure!(
            history.interrupted != Some(MigrationState::Applying),
            "Complete the interrupted ClickHouse upgrade before rolling back"
        );
        Ok(history
            .applied
            .checked_sub(1)
            .map(|index| Self::REVISIONS[index].id))
    }

    pub async fn rollback(&self) -> Result<&'static str> {
        let history = self.history().await?;
        ensure!(
            history.interrupted != Some(MigrationState::Applying),
            "Complete the interrupted ClickHouse upgrade before rolling back"
        );
        let index = history
            .applied
            .checked_sub(1)
            .context("No ClickHouse migrations have been applied")?;
        let revision = &Self::REVISIONS[index];
        self.run_script(
            revision,
            revision.down,
            MigrationState::Reverting,
            history.interrupted.is_some(),
        )
        .await?;
        self.client
            .execute(
                QueryBuilder::new(
                    "ALTER TABLE schema_migrations DELETE WHERE id = $1 SETTINGS mutations_sync = 2",
                )
                .arg(revision.id),
            )
            .await
            .context("Remove the rolled-back ClickHouse migration")?;
        Ok(revision.id)
    }

    async fn run_script(
        &self,
        revision: &Revision,
        script: &str,
        direction: MigrationState,
        resume: bool,
    ) -> Result<()> {
        revision.validate()?;
        let statements = self.statements(script);
        ensure!(
            !statements.is_empty(),
            "Migration {} contains no SQL",
            revision.id
        );
        if !resume {
            if direction == MigrationState::Applying {
                self.client
                    .insert_native_block(
                        Self::WRITE_HISTORY,
                        vec![MigrationRow {
                            id: revision.id.to_owned(),
                            state: direction as u8,
                        }],
                    )
                    .await
                    .context("Record the pending ClickHouse migration")?;
            } else {
                self.set_state(revision.id, direction).await?;
            }
        }
        for (index, statement) in statements.into_iter().enumerate() {
            self.client.execute(statement).await.with_context(|| {
                format!(
                    "Run ClickHouse migration {}, statement {}",
                    revision.id,
                    index + 1
                )
            })?;
        }
        Ok(())
    }

    async fn set_state(&self, id: &str, state: MigrationState) -> Result<()> {
        self.client
            .execute(
                QueryBuilder::new(
                    "ALTER TABLE schema_migrations UPDATE state = $1 WHERE id = $2 SETTINGS mutations_sync = 2",
                )
                .arg(state as u8)
                .arg(id),
            )
            .await
            .context("Update ClickHouse migration state")
    }

    async fn history(&self) -> Result<History> {
        let rows: Vec<MigrationRow> = self
            .client
            .query_collect(Self::READ_HISTORY)
            .await
            .context("Read ClickHouse migration history")?;
        ensure!(
            rows.len() <= Self::REVISIONS.len(),
            "ClickHouse migration history contains unexpected rows"
        );
        let mut applied = 0;
        let mut interrupted = None;
        for (row, revision) in rows.iter().zip(Self::REVISIONS) {
            revision.verify_id(&row.id)?;
            let state = MigrationState::parse(row.state)?;
            ensure!(
                interrupted.is_none(),
                "Unexpected ClickHouse migration order at {}",
                row.id
            );
            if state != MigrationState::Applying {
                applied += 1;
            }
            if matches!(state, MigrationState::Applying | MigrationState::Reverting) {
                interrupted = Some(state);
            }
        }
        Ok(History {
            applied,
            interrupted,
        })
    }

    fn statements<'a>(&self, script: &'a str) -> Vec<&'a str> {
        let mut statements = Vec::new();
        let mut start = 0;
        let mut previous = 0;
        let mut has_sql = false;
        for token in self.tokens.find_iter(script) {
            has_sql |= !script[previous..token.start()].trim().is_empty();
            match token.as_str() {
                ";" => {
                    if has_sql {
                        statements.push(script[start..token.start()].trim());
                    }
                    start = token.end();
                    has_sql = false;
                }
                comment if comment.starts_with("--") || comment.starts_with("/*") => {}
                _ => has_sql = true,
            }
            previous = token.end();
        }
        if has_sql || !script[previous..].trim().is_empty() {
            statements.push(script[start..].trim());
        }
        statements
    }
}

impl MigrationState {
    fn parse(state: u8) -> Result<Self> {
        match state {
            1 => Ok(Self::Applying),
            2 => Ok(Self::Applied),
            3 => Ok(Self::Reverting),
            _ => bail!("Invalid ClickHouse migration state {state}"),
        }
    }
}
