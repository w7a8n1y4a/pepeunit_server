use std::time::Duration;

use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use indexmap::IndexMap;
use serde::{Deserialize, de::value::StrDeserializer};
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{PostgresStore, icons::stage_icon};
use crate::entities::devices::manifest::ManifestSearch;
use crate::entities::identity::icons::IconContent;
use crate::entities::repositories::{
    FirmwarePlatform, FirmwareReleases, GitCredentials, GitPlatform, RepoStatus, Repository,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::pagination::{Page, Paged, SortOrder};
use crate::use_cases::repositories::mutation::{
    GitHostingRuntime, GitHostingSettings, NewRepository, RepositoryMutations,
    RepositorySyncLimits, RepositorySyncUpdate, SyncClaim,
};
use crate::use_cases::repositories::{
    CatalogRow, GitRuntime, PendingRepositoryRemoval, RepositoryCatalog, RepositoryFilter,
    RepositoryRemovals,
};

type StoredFirmwareReleases = IndexMap<String, Vec<(String, String)>>;

impl RepositoryMutations for PostgresStore {
    async fn url_is_used(&self, url: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM repo WHERE repository_url = $1)")
            .bind(url)
            .fetch_one(&self.pool)
            .await
            .context("Check unique repository URL")
    }

    async fn insert_repository(
        &self,
        repo: NewRepository,
        icon: IconContent,
    ) -> Result<Option<Repository>> {
        let mut transaction = self.pool.begin().await?;
        let icon = stage_icon(&mut transaction, icon, chrono::Utc::now().naive_utc()).await?;
        let inserted = sqlx::query(
            "INSERT INTO repo (uuid, icon_uuid, platform, repository_url, is_public_repository,
                          cipher_credentials_private_repository, local_repository_size, is_have_front_unit_yml,
                          create_datetime, last_update_datetime, creator_uuid)
             VALUES ($1, $2, $3, $4, $5, $6, 0, false, $7, $7, $8)
             ON CONFLICT (repository_url) DO NOTHING",
        ).bind(repo.uuid).bind(icon.uuid).bind(repo.platform.as_wire()).bind(&repo.url).bind(repo.public)
            .bind(&repo.credentials).bind(repo.at).bind(repo.creator).execute(&mut *transaction).await.context("Register Git repository")?;
        if inserted.rows_affected() == 0 {
            transaction.rollback().await?;
            return Ok(None);
        }
        transaction.commit().await?;
        Ok(Some(Repository {
            uuid: repo.uuid,
            icon_uuid: icon.uuid,
            platform: repo.platform,
            repository_url: repo.url,
            is_public_repository: repo.public,
            cipher_credentials_private_repository: repo.credentials,
            local_repository_size: 0,
            is_have_front_unit_yml: false,
            front_unit_yml_search: None,
            sync_status: None,
            sync_error: None,
            sync_last_datetime: None,
            create_datetime: repo.at,
            last_update_datetime: repo.at,
            creator_uuid: Some(repo.creator),
        }))
    }

    async fn put_credentials(&self, uuid: Uuid, before: Option<&str>, after: &str) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE repo SET cipher_credentials_private_repository = $3
             WHERE uuid = $1 AND cipher_credentials_private_repository IS NOT DISTINCT FROM $2",
        )
        .bind(uuid)
        .bind(before)
        .bind(after)
        .execute(&self.pool)
        .await
        .context("Store repository credentials")?;
        Ok(result.rows_affected() == 1)
    }

    async fn repository_sync_limits(&self) -> Result<RepositorySyncLimits> {
        let (interval, maximum_mebibytes): (i32, i32) = sqlx::query_as(
            "SELECT pu_instance_repo_min_interval_sync, pu_instance_repo_max_size FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read repository sync limits")?;
        Ok(RepositorySyncLimits {
            minimum_seconds: interval.into(),
            maximum_mebibytes,
        })
    }

    async fn claim_repository_sync(
        &self,
        uuid: Uuid,
        now: NaiveDateTime,
        cutoff: NaiveDateTime,
    ) -> Result<SyncClaim> {
        let mut transaction = self.pool.begin().await?;
        let current: Option<(Option<String>, Option<NaiveDateTime>)> = sqlx::query_as(
            "SELECT sync_status, sync_last_datetime FROM repo WHERE uuid = $1 FOR UPDATE",
        )
        .bind(uuid)
        .fetch_optional(&mut *transaction)
        .await
        .context("Lock repository sync status")?;
        let status = RepoStatus::Processing.as_wire();
        let Some((current, started)) = current else {
            transaction.rollback().await?;
            return Ok(SyncClaim::Missing);
        };
        if current.as_deref() == Some(status)
            && let Some(started) = started.filter(|started| *started >= cutoff)
        {
            transaction.rollback().await?;
            return Ok(SyncClaim::Busy(started));
        }
        sqlx::query("UPDATE repo SET sync_status = $2, sync_last_datetime = $3, sync_error = NULL WHERE uuid = $1")
            .bind(uuid).bind(status).bind(now).execute(&mut *transaction).await.context("Start repository sync")?;
        transaction.commit().await?;
        Ok(SyncClaim::Started)
    }

    async fn finish_repository_sync(
        &self,
        uuid: Uuid,
        started: NaiveDateTime,
        update: RepositorySyncUpdate,
        error: Option<String>,
    ) -> Result<()> {
        let status = if error.is_some() {
            RepoStatus::Error
        } else {
            RepoStatus::Updated
        };
        let replace_releases = update.fetched_releases.is_some();
        let releases_data = update
            .fetched_releases
            .filter(|releases| !releases.is_empty())
            .map(encode_firmware_releases)
            .transpose()?;
        sqlx::query(
            "UPDATE repo SET releases_data = CASE WHEN $3 THEN $4 ELSE releases_data END,
                    local_repository_size = $5, is_have_front_unit_yml = $6,
                    front_unit_yml_search = $7, sync_status = $8, sync_error = $9
             WHERE uuid = $1 AND sync_last_datetime = $2",
        )
        .bind(uuid)
        .bind(started)
        .bind(replace_releases)
        .bind(releases_data)
        .bind(update.local_size)
        .bind(update.has_manifest)
        .bind(update.search.map(Json))
        .bind(status.as_wire())
        .bind(error)
        .execute(&self.pool)
        .await
        .context("Complete repository sync")?;
        Ok(())
    }

    async fn repository_ids(&self) -> Result<Vec<Uuid>> {
        sqlx::query_scalar("SELECT uuid FROM repo")
            .fetch_all(&self.pool)
            .await
            .context("Read repository IDs")
    }
}

fn encode_firmware_releases(releases: FirmwareReleases) -> Result<String> {
    let stored: StoredFirmwareReleases = releases
        .into_iter()
        .map(|(tag, platforms)| {
            let platforms = platforms
                .into_iter()
                .map(|platform| (platform.name, platform.link))
                .collect();
            (tag, platforms)
        })
        .collect();
    serde_json::to_string(&stored).context("Encode repository releases")
}

impl GitHostingRuntime for PostgresStore {
    async fn git_hosting_settings(&self) -> Result<GitHostingSettings> {
        let (timeout, connect, username, pat_token): (f64, f64, String, String) = sqlx::query_as(
            "SELECT pu_instance_http_timeout, pu_instance_http_connect_timeout,
                pu_instance_github_token_name, pu_instance_github_token_pat
             FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read Git hosting settings")?;
        Ok(GitHostingSettings {
            timeout: Duration::try_from_secs_f64(timeout)?,
            connect_timeout: Duration::try_from_secs_f64(connect)?,
            github: GitCredentials {
                username,
                pat_token,
            },
        })
    }
}

#[derive(sqlx::FromRow)]
struct RepositoryRow {
    uuid: Uuid,
    icon_uuid: Uuid,
    platform: String,
    repository_url: String,
    is_public_repository: bool,
    cipher_credentials_private_repository: Option<String>,
    releases_data: Option<String>,
    local_repository_size: i32,
    is_have_front_unit_yml: bool,
    front_unit_yml_search: Option<Json<Option<ManifestSearch>>>,
    sync_status: Option<String>,
    sync_error: Option<String>,
    sync_last_datetime: Option<NaiveDateTime>,
    create_datetime: NaiveDateTime,
    last_update_datetime: NaiveDateTime,
    creator_uuid: Option<Uuid>,
    child_unit_count: i64,
}

impl RepositoryRow {
    const SELECT: &str = "SELECT repo.uuid, repo.icon_uuid, repo.platform, repo.repository_url,
            repo.is_public_repository, repo.cipher_credentials_private_repository,
            repo.releases_data, repo.local_repository_size, repo.is_have_front_unit_yml,
            repo.front_unit_yml_search, repo.sync_status, repo.sync_error, repo.sync_last_datetime,
            repo.create_datetime, repo.last_update_datetime, repo.creator_uuid,
            (SELECT count(*) FROM units WHERE units.repo_uuid = repo.uuid) AS child_unit_count
        FROM repo";

    fn filter(query: &mut QueryBuilder<Postgres>, filters: &RepositoryFilter, search: &[String]) {
        query
            .push(" WHERE (cardinality(")
            .push_bind(&filters.uuids)
            .push("::uuid[]) = 0 OR repo.uuid = ANY(")
            .push_bind(&filters.uuids)
            .push(")) AND (")
            .push_bind(filters.creator_uuid)
            .push("::uuid IS NULL OR repo.creator_uuid = ")
            .push_bind(filters.creator_uuid)
            .push(") AND (")
            .push_bind(filters.public)
            .push("::boolean IS NULL OR repo.is_public_repository = ")
            .push_bind(filters.public)
            .push(") AND (")
            .push_bind(filters.has_manifest)
            .push("::boolean IS NULL OR repo.is_have_front_unit_yml = ")
            .push_bind(filters.has_manifest)
            .push(") AND NOT EXISTS (SELECT 1 FROM unnest(")
            .push_bind(search)
            .push(
                "::text[]) AS term(pattern) WHERE (
                repo.repository_url ILIKE term.pattern
                OR repo.front_unit_yml_search->>'type' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'execution_type' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'name' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'platforms' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'description' ILIKE term.pattern
            ) IS NOT TRUE)",
            );
    }

    fn order(query: &mut QueryBuilder<Postgres>, filters: &RepositoryFilter) {
        let direction = |order| match order {
            SortOrder::Ascending => " ASC",
            SortOrder::Descending => " DESC",
        };
        query
            .push(" ORDER BY repo.create_datetime")
            .push(direction(filters.creation))
            .push(", repo.last_update_datetime")
            .push(direction(filters.update));
        if let Some(order) = filters.url {
            query.push(", repo.repository_url").push(direction(order));
        }
    }
}

impl TryFrom<RepositoryRow> for CatalogRow {
    type Error = anyhow::Error;

    fn try_from(row: RepositoryRow) -> Result<Self> {
        let platform = GitPlatform::deserialize(StrDeserializer::<serde::de::value::Error>::new(
            &row.platform,
        ))
        .context("Decode stored Git platform")?;
        let sync_status = row
            .sync_status
            .as_deref()
            .map(|value| {
                RepoStatus::deserialize(StrDeserializer::<serde::de::value::Error>::new(value))
            })
            .transpose()
            .context("Decode repository sync status")?;
        Ok(Self {
            repository: Repository {
                uuid: row.uuid,
                icon_uuid: row.icon_uuid,
                platform,
                repository_url: row.repository_url,
                is_public_repository: row.is_public_repository,
                cipher_credentials_private_repository: row.cipher_credentials_private_repository,
                local_repository_size: row.local_repository_size,
                is_have_front_unit_yml: row.is_have_front_unit_yml,
                front_unit_yml_search: row.front_unit_yml_search.and_then(|value| value.0),
                sync_status,
                sync_error: row.sync_error,
                sync_last_datetime: row.sync_last_datetime,
                create_datetime: row.create_datetime,
                last_update_datetime: row.last_update_datetime,
                creator_uuid: row.creator_uuid,
            },
            releases_data: row.releases_data,
            child_unit_count: row.child_unit_count,
        })
    }
}

impl RepositoryCatalog for PostgresStore {
    async fn find(&self, uuid: Uuid) -> Result<Option<CatalogRow>> {
        let mut query = QueryBuilder::new(RepositoryRow::SELECT);
        query.push(" WHERE repo.uuid = ").push_bind(uuid);
        let row = query
            .build_query_as::<RepositoryRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Read repository")?;
        row.map(CatalogRow::try_from).transpose()
    }

    async fn list(&self, filter: &RepositoryFilter, page: Page) -> Result<Paged<CatalogRow>> {
        let search: Vec<_> = filter
            .search
            .split_whitespace()
            .map(|word| format!("%{word}%"))
            .collect();
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM repo");
        RepositoryRow::filter(&mut count, filter, &search);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count filtered repositories")?;
        let mut query = QueryBuilder::new(RepositoryRow::SELECT);
        RepositoryRow::filter(&mut query, filter, &search);
        RepositoryRow::order(&mut query, filter);
        query
            .push(" OFFSET ")
            .push_bind(page.offset)
            .push(" LIMIT ")
            .push_bind(page.limit);
        let rows = query
            .build_query_as::<RepositoryRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List repositories")?;
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(CatalogRow::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    fn firmware_releases(
        &self,
        row: &CatalogRow,
    ) -> Result<Option<FirmwareReleases>, ApplicationError> {
        let Some(text) = row.releases_data.as_deref().filter(|text| !text.is_empty()) else {
            return Ok(None);
        };
        let stored: StoredFirmwareReleases = match serde_json::from_str(text) {
            Ok(releases) => releases,
            Err(error) if error.is_syntax() || error.is_eof() => {
                return Err(Fault::json_invalid(
                    ErrorCode::RepoReleasesJsonInvalid,
                    "Data releases for compile repo is invalid",
                )
                .into());
            }
            Err(error) => {
                return Err(anyhow::Error::new(error)
                    .context("Decode firmware release platforms")
                    .into());
            }
        };
        let releases = stored
            .into_iter()
            .map(|(tag, platforms)| {
                let platforms = platforms
                    .into_iter()
                    .map(|(name, link)| FirmwarePlatform { name, link })
                    .collect();
                (tag, platforms)
            })
            .collect();
        Ok(Some(releases))
    }
}

impl GitRuntime for PostgresStore {
    async fn http_timeout(&self) -> Result<f64> {
        sqlx::query_scalar("SELECT pu_instance_http_timeout FROM instance_settings WHERE uuid = $1")
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&self.pool)
            .await
            .context("Read Git HTTP timeout")
    }
}

pub struct LockedRepository {
    uuid: Uuid,
    creator: Option<Uuid>,
    transaction: Transaction<'static, Postgres>,
}

impl RepositoryRemovals for PostgresStore {
    type Pending = LockedRepository;

    async fn lock_for_removal(&self, uuid: Uuid) -> Result<Option<LockedRepository>> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *transaction)
            .await?;
        let creator =
            sqlx::query_scalar("SELECT creator_uuid FROM repo WHERE uuid = $1 FOR UPDATE")
                .bind(uuid)
                .fetch_optional(&mut *transaction)
                .await
                .context("Lock repository for removal")?;
        Ok(creator.map(|creator| LockedRepository {
            uuid,
            creator,
            transaction,
        }))
    }
}

impl PendingRepositoryRemoval for LockedRepository {
    fn creator(&self) -> Option<Uuid> {
        self.creator
    }

    async fn contains_units(&mut self) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM units WHERE repo_uuid = $1)")
            .bind(self.uuid)
            .fetch_one(&mut *self.transaction)
            .await
            .context("Check repository units before deletion")
    }

    async fn stage_delete(&mut self) -> Result<()> {
        sqlx::query("DELETE FROM repo WHERE uuid = $1")
            .bind(self.uuid)
            .execute(&mut *self.transaction)
            .await
            .context("Delete repository")?;
        Ok(())
    }

    async fn commit(self) -> Result<()> {
        self.transaction
            .commit()
            .await
            .context("Commit repository deletion")
    }
}
