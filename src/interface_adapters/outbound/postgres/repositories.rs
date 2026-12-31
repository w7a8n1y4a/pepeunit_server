use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Utc};
use serde::{Deserialize, de::value::StrDeserializer};
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{
    PostgresStore,
    icons::stage_icon,
    listing::{append_page, search_patterns, sort_direction},
    unit_management::sync_replaced_tag_topics,
};
use crate::entities::devices::manifest::ManifestSearch;
use crate::entities::identity::icons::IconContent;
use crate::entities::repositories::{
    FirmwareAsset, GitCredentials, GitPlatform, RepoStatus, Repository, RepositoryReleaseSummary,
    RepositoryTag, TagSummary,
};
use crate::use_cases::pagination::{Page, Paged};
use crate::use_cases::repositories::mutation::{
    GitHostingRuntime, GitHostingSettings, NewRepository, RepositoryMutations,
    RepositorySyncUpdate, SyncClaim, SyncedTag,
};
use crate::use_cases::repositories::{
    CatalogRow, GitRuntime, PendingRepositoryRemoval, RepositoryBranchRead, RepositoryCatalog,
    RepositoryFilter, RepositoryRemovals, RepositoryTags, TagFilter,
};
use crate::use_cases::telemetry::configuration::TagManifestKey;

pub(super) const TAG_BATCH_SIZE: usize = 100;

pub(super) fn insert_tags<'a>(
    repo: Uuid,
    tags: impl IntoIterator<Item = (&'a [u8], &'a [String], &'a SyncedTag)>,
) -> QueryBuilder<Postgres> {
    let mut insert = QueryBuilder::new(
        "INSERT INTO repository_tags
         (repo_uuid, tag_name, available_branches, unit_yml_file, release_publish_datetime, assets) ",
    );
    insert.push_values(tags, |mut row, (manifest, branches, tag)| {
        row.push_bind(repo)
            .push_bind(&tag.tag_name)
            .push_bind(branches)
            .push_bind(manifest)
            .push_bind(tag.release_publish_datetime)
            .push_bind(tag.assets.as_ref().map(Json));
    });
    insert
}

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
                          cipher_credentials_private_repository, is_have_front_unit_yml,
                          create_datetime, last_update_datetime, creator_uuid)
             VALUES ($1, $2, $3, $4, $5, $6, false, $7, $7, $8)
             ON CONFLICT (repository_url) DO NOTHING",
        )
        .bind(repo.uuid)
        .bind(icon.uuid)
        .bind(repo.platform.as_wire())
        .bind(&repo.url)
        .bind(repo.public)
        .bind(&repo.credentials)
        .bind(repo.at)
        .bind(repo.creator)
        .execute(&mut *transaction)
        .await
        .context("Register Git repository")?;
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
            is_creation_blocked: false,
            cipher_credentials_private_repository: repo.credentials,
            branches: Vec::new(),
            is_have_front_unit_yml: false,
            front_unit_yml_search: None,
            latest_release: None,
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

    async fn minimum_sync_interval(&self) -> Result<i64> {
        let seconds: i32 = sqlx::query_scalar(
            "SELECT pu_instance_repo_min_interval_sync FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read repository sync interval")?;
        Ok(seconds.into())
    }

    async fn claim_repository_sync(
        &self,
        uuid: Uuid,
        now: NaiveDateTime,
        cutoff: NaiveDateTime,
    ) -> Result<SyncClaim> {
        let current: Option<SyncClaimRow> = sqlx::query_as(
            "WITH current AS MATERIALIZED (
                 SELECT * FROM repo WHERE uuid = $1 FOR UPDATE
             ), claimed AS (
                 UPDATE repo SET sync_status = $2, sync_last_datetime = $3, sync_error = NULL
                 FROM current WHERE repo.uuid = current.uuid
                   AND (current.sync_status IS DISTINCT FROM $2 OR current.sync_last_datetime IS NULL
                        OR current.sync_last_datetime < $4)
                 RETURNING repo.uuid
             )
             SELECT current.*, 0::bigint AS child_unit_count, EXISTS (SELECT 1 FROM claimed) AS claimed
             FROM current",
        )
        .bind(uuid)
        .bind(RepoStatus::Processing.as_wire())
        .bind(now)
        .bind(cutoff)
        .fetch_optional(&self.pool)
        .await
        .context("Claim repository synchronization")?;
        let Some(row) = current else {
            return Ok(SyncClaim::Missing);
        };
        if !row.claimed {
            return Ok(SyncClaim::Busy(
                row.repository
                    .sync_last_datetime
                    .context("Read active repository sync time")?,
            ));
        }
        Ok(SyncClaim::Started(Box::new(
            CatalogRow::try_from(row.repository)?.repository,
        )))
    }

    async fn finish_repository_sync(
        &self,
        uuid: Uuid,
        started: NaiveDateTime,
        update: Option<RepositorySyncUpdate>,
        error: Option<String>,
    ) -> Result<bool> {
        let mut transaction = self.pool.begin().await?;
        let status = if update.is_some() {
            RepoStatus::Updated
        } else {
            RepoStatus::Error
        };
        let matched = sqlx::query(
            "UPDATE repo SET sync_status = $3, sync_error = $4
             WHERE uuid = $1 AND sync_last_datetime = $2",
        )
        .bind(uuid)
        .bind(started)
        .bind(status.as_wire())
        .bind(error)
        .execute(&mut *transaction)
        .await
        .context("Complete repository sync")?;
        let mut reload = false;
        if matched.rows_affected() != 0
            && let Some(update) = update
        {
            let tags: Vec<_> = update
                .snapshot
                .tag_groups
                .iter()
                .filter_map(|group| Some((group.unit_yml_file.as_deref()?, group)))
                .flat_map(|(manifest, group)| {
                    group
                        .tags
                        .iter()
                        .map(move |tag| (manifest, group.available_branches.as_slice(), tag))
                })
                .collect();
            let has_units: bool = sqlx::query_scalar(
                "UPDATE repo SET branches = $2, front_unit_yml_search = $3,
                    is_have_front_unit_yml = $4, latest_release = $5 WHERE uuid = $1
                 RETURNING EXISTS (SELECT 1 FROM units WHERE repo_uuid = $1)",
            )
            .bind(uuid)
            .bind(update.snapshot.branches)
            .bind(update.search.as_ref().map(Json))
            .bind(!tags.is_empty())
            .bind(update.latest_release.as_ref().map(Json))
            .fetch_one(&mut *transaction)
            .await?;
            let tag_names: Vec<_> = tags
                .iter()
                .map(|(_, _, tag)| tag.tag_name.as_str())
                .collect();
            if has_units {
                sqlx::query(
                "UPDATE units AS unit SET target_firmware_asset = NULL,
                     firmware_update_status = CASE WHEN unit.firmware_update_status = 'RequestSent'
                                                   THEN NULL ELSE unit.firmware_update_status END,
                     firmware_request_automatic = CASE WHEN unit.firmware_update_status = 'RequestSent'
                                                        THEN false ELSE unit.firmware_request_automatic END,
                     last_firmware_update_datetime = CASE WHEN unit.firmware_update_status = 'RequestSent'
                                                         THEN NULL ELSE unit.last_firmware_update_datetime END
                 FROM repository_tags AS tag
                 WHERE unit.repo_uuid = $1 AND unit.target_repository_tag_uuid = tag.uuid
                   AND tag.repo_uuid = unit.repo_uuid AND NOT (tag.tag_name = ANY($2))
                   AND (unit.target_firmware_asset IS NOT NULL OR unit.firmware_update_status = 'RequestSent')",
            )
            .bind(uuid)
            .bind(&tag_names)
            .execute(&mut *transaction)
                .await?;
            }
            let removed = sqlx::query(
                "DELETE FROM repository_tags WHERE repo_uuid = $1 AND NOT (tag_name = ANY($2))",
            )
            .bind(uuid)
            .bind(tag_names)
            .execute(&mut *transaction)
            .await?;
            reload = has_units && removed.rows_affected() > 0;
            let mut replaced_manifests = Vec::new();
            for tags in tags.chunks(TAG_BATCH_SIZE) {
                let mut insert = insert_tags(uuid, tags.iter().copied());
                insert.push(
                    " ON CONFLICT (repo_uuid, tag_name) DO UPDATE
                      SET available_branches = excluded.available_branches,
                          unit_yml_file = excluded.unit_yml_file,
                          release_publish_datetime = excluded.release_publish_datetime, assets = excluded.assets
                      WHERE (repository_tags.available_branches, repository_tags.unit_yml_file,
                             repository_tags.release_publish_datetime, repository_tags.assets) IS DISTINCT FROM
                            (excluded.available_branches, excluded.unit_yml_file,
                             excluded.release_publish_datetime, excluded.assets)",
                );
                if has_units {
                    insert.push(" RETURNING WITH (OLD AS previous, NEW AS synced) synced.uuid, synced.tag_name,
                        previous.uuid IS NOT NULL AND previous.unit_yml_file IS DISTINCT FROM synced.unit_yml_file");
                    let written = insert
                        .build_query_as::<(Uuid, String, bool)>()
                        .fetch_all(&mut *transaction)
                        .await?;
                    reload |= !written.is_empty();
                    replaced_manifests.extend(written.into_iter().filter_map(
                        |(uuid, tag_name, replaced)| replaced.then_some((uuid, tag_name)),
                    ));
                } else {
                    insert.build().execute(&mut *transaction).await?;
                }
            }
            sync_replaced_tag_topics(
                &mut transaction,
                uuid,
                &replaced_manifests,
                &update.topics_by_tag,
                started,
            )
            .await?;
        }
        transaction
            .commit()
            .await
            .context("Publish repository versions")?;
        Ok(reload)
    }

    async fn repository_addresses(&self) -> Result<Vec<(Uuid, String)>> {
        sqlx::query_as("SELECT uuid, repository_url FROM repo ORDER BY uuid")
            .fetch_all(&self.pool)
            .await
            .context("Read repository addresses")
    }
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

#[derive(Deserialize, sqlx::FromRow)]
struct RepositoryRow {
    uuid: Uuid,
    icon_uuid: Uuid,
    platform: String,
    repository_url: String,
    is_public_repository: bool,
    is_creation_blocked: bool,
    cipher_credentials_private_repository: Option<String>,
    branches: Vec<String>,
    is_have_front_unit_yml: bool,
    front_unit_yml_search: Option<Json<Option<StoredManifestSearch>>>,
    latest_release: Option<Json<RepositoryReleaseSummary>>,
    sync_status: Option<String>,
    sync_error: Option<String>,
    sync_last_datetime: Option<NaiveDateTime>,
    create_datetime: NaiveDateTime,
    last_update_datetime: NaiveDateTime,
    creator_uuid: Option<Uuid>,
    child_unit_count: i64,
}

#[derive(sqlx::FromRow)]
struct SyncClaimRow {
    #[sqlx(flatten)]
    repository: RepositoryRow,
    claimed: bool,
}

#[derive(Deserialize)]
struct StoredManifestSearch {
    #[serde(rename = "type")]
    unit_type: String,
    name: String,
    platforms: Vec<String>,
    description: String,
}

impl From<StoredManifestSearch> for ManifestSearch {
    fn from(search: StoredManifestSearch) -> Self {
        Self {
            unit_type: search.unit_type,
            name: search.name,
            platforms: search.platforms,
            description: search.description,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_legacy_search_metadata_without_relaxing_manifest_validation() -> Result<()> {
        let legacy = serde_json::json!({
            "type": "sensor",
            "name": "Meter",
            "platforms": ["linux"],
            "description": "Test firmware",
            "execution_type": "interpreted",
        });
        let cached: Option<StoredManifestSearch> = serde_json::from_value(legacy.clone())?;
        let search = ManifestSearch::from(cached.context("Cached metadata")?);
        assert_eq!(
            serde_json::to_value(search)?,
            serde_json::json!({
                "type": "sensor",
                "name": "Meter",
                "platforms": ["linux"],
                "description": "Test firmware",
            })
        );
        assert!(serde_json::from_value::<ManifestSearch>(legacy).is_err());
        assert!(
            serde_json::from_value::<Option<StoredManifestSearch>>(serde_json::Value::Null)?
                .is_none()
        );
        Ok(())
    }
}

impl RepositoryRow {
    const SELECT: &str = "SELECT repo.uuid, repo.icon_uuid, repo.platform, repo.repository_url,
            repo.is_public_repository,repo.is_creation_blocked, repo.cipher_credentials_private_repository,
            repo.branches, repo.is_have_front_unit_yml,
            repo.front_unit_yml_search, repo.latest_release, repo.sync_status, repo.sync_error, repo.sync_last_datetime,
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
                OR repo.front_unit_yml_search->>'name' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'platforms' ILIKE term.pattern
                OR repo.front_unit_yml_search->>'description' ILIKE term.pattern
            ) IS NOT TRUE)",
            );
    }

    fn order(query: &mut QueryBuilder<Postgres>, filters: &RepositoryFilter) {
        if let Some(order) = filters.child_unit_count {
            query
                .push(" ORDER BY child_unit_count ")
                .push(sort_direction(order))
                .push(", repo.repository_url ASC, repo.uuid");
            return;
        }
        query
            .push(" ORDER BY repo.create_datetime ")
            .push(sort_direction(filters.creation))
            .push(", repo.last_update_datetime ")
            .push(sort_direction(filters.update));
        if let Some(order) = filters.url {
            query
                .push(", repo.repository_url ")
                .push(sort_direction(order));
        }
        query.push(", repo.uuid");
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
                is_creation_blocked: row.is_creation_blocked,
                cipher_credentials_private_repository: row.cipher_credentials_private_repository,
                branches: row.branches,
                is_have_front_unit_yml: row.is_have_front_unit_yml,
                front_unit_yml_search: row
                    .front_unit_yml_search
                    .and_then(|value| value.0.map(ManifestSearch::from)),
                latest_release: row.latest_release.map(|value| value.0),
                sync_status,
                sync_error: row.sync_error,
                sync_last_datetime: row.sync_last_datetime,
                create_datetime: row.create_datetime,
                last_update_datetime: row.last_update_datetime,
                creator_uuid: row.creator_uuid,
            },
            child_unit_count: row.child_unit_count,
        })
    }
}

impl RepositoryCatalog for PostgresStore {
    async fn block_creation(&self, uuid: Uuid, blocked: bool) -> Result<bool> {
        Ok(
            sqlx::query("UPDATE repo SET is_creation_blocked=$2 WHERE uuid=$1")
                .bind(uuid)
                .bind(blocked)
                .execute(&self.pool)
                .await?
                .rows_affected()
                == 1,
        )
    }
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
        let search = search_patterns(&filter.search);
        let mut query = QueryBuilder::new(
            "WITH filtered AS MATERIALIZED (
                SELECT repo.uuid, repo.create_datetime, repo.last_update_datetime, repo.repository_url",
        );
        if filter.child_unit_count.is_some() {
            query.push(", (SELECT count(*) FROM units WHERE units.repo_uuid = repo.uuid) AS child_unit_count");
        }
        query.push(" FROM repo");
        RepositoryRow::filter(&mut query, filter, &search);
        query.push("), page AS (SELECT uuid FROM filtered AS repo");
        RepositoryRow::order(&mut query, filter);
        append_page(&mut query, page);
        query
            .push(") SELECT (SELECT count(*) FROM filtered), COALESCE((SELECT jsonb_agg(listed_repo) FROM (")
            .push(RepositoryRow::SELECT)
            .push(" JOIN page ON page.uuid = repo.uuid");
        RepositoryRow::order(&mut query, filter);
        query.push(") AS listed_repo), '[]'::jsonb)");
        let (total_count, Json(rows)) = query
            .build_query_as::<(i64, Json<Vec<RepositoryRow>>)>()
            .fetch_one(&self.pool)
            .await
            .context("List repositories")?;
        let items = rows
            .into_iter()
            .map(CatalogRow::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }
}

#[derive(sqlx::FromRow)]
struct TagDetailsRow {
    uuid: Uuid,
    tag_name: String,
    available_branches: Vec<String>,
    unit_yml_file: Vec<u8>,
    release_publish_datetime: Option<chrono::DateTime<Utc>>,
    assets: Option<Json<Vec<FirmwareAsset>>>,
    revision: String,
}

impl From<TagDetailsRow> for RepositoryTag {
    fn from(row: TagDetailsRow) -> Self {
        Self {
            uuid: row.uuid,
            tag_name: row.tag_name,
            available_branches: row.available_branches,
            unit_yml_file: row.unit_yml_file,
            release_publish_datetime: row.release_publish_datetime,
            assets: row.assets.map_or_else(Vec::new, |assets| assets.0),
            revision: row.revision,
        }
    }
}

impl PostgresStore {
    pub(crate) async fn tagged_manifests(
        &self,
        keys: &[TagManifestKey],
    ) -> Result<Vec<(TagManifestKey, Vec<u8>)>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let repositories: Vec<_> = keys.iter().map(|key| key.repo_uuid).collect();
        let tags: Vec<_> = keys.iter().map(|key| key.tag_uuid).collect();
        let revisions: Vec<_> = keys.iter().map(|key| key.revision.as_str()).collect();
        let rows: Vec<(Uuid, Uuid, String, Vec<u8>)> = sqlx::query_as(
            "SELECT wanted.repo_uuid, wanted.tag_uuid, wanted.revision, tag.unit_yml_file
             FROM unnest($1::uuid[], $2::uuid[], $3::text[]) AS wanted(repo_uuid, tag_uuid, revision)
             JOIN repository_tags AS tag ON tag.repo_uuid = wanted.repo_uuid
                AND tag.uuid = wanted.tag_uuid AND tag.xmin::text = wanted.revision",
        )
        .bind(repositories)
        .bind(tags)
        .bind(revisions)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(repo_uuid, tag_uuid, revision, content)| {
                (
                    TagManifestKey {
                        repo_uuid,
                        tag_uuid,
                        revision,
                    },
                    content,
                )
            })
            .collect())
    }
}

impl RepositoryTags for PostgresStore {
    async fn tags(
        &self,
        uuid: Uuid,
        filter: &TagFilter,
        page: Page,
    ) -> Result<Option<RepositoryBranchRead<Paged<TagSummary>>>> {
        let result: Option<(bool, i64, Json<Vec<TagSummary>>)> = sqlx::query_as(
            "WITH filtered AS MATERIALIZED (
                 SELECT uuid, tag_name, release_publish_datetime,
                        COALESCE(release_publish_datetime <= now(), false) AS has_release
                 FROM repository_tags
                 WHERE repo_uuid = $1
                   AND ($2::text IS NULL OR $2 = ANY(available_branches))
                   AND (NOT $3 OR release_publish_datetime <= now())
                   AND tag_name ILIKE ALL($4::text[])
             ), page AS MATERIALIZED (
                 SELECT * FROM filtered
                 ORDER BY has_release DESC, release_publish_datetime DESC NULLS LAST, tag_name COLLATE \"C\"
                 OFFSET $5 LIMIT $6
             ), summaries AS (
                 SELECT page.*, tag.available_branches,
                        CASE WHEN page.has_release
                             THEN COALESCE(jsonb_array_length(tag.assets), 0) ELSE 0 END AS asset_count
                 FROM page JOIN repository_tags AS tag ON tag.repo_uuid = $1 AND tag.uuid = page.uuid
             )
             SELECT ($2::text IS NULL OR $2 = ANY(repo.branches)),
                    (SELECT count(*) FROM filtered),
                    COALESCE((SELECT jsonb_agg(summaries ORDER BY has_release DESC,
                                release_publish_datetime DESC NULLS LAST, tag_name COLLATE \"C\") FROM summaries), '[]'::jsonb)
             FROM repo WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(filter.branch.as_deref())
        .bind(filter.releases_only)
        .bind(search_patterns(&filter.search))
        .bind(page.offset)
        .bind(page.limit)
        .fetch_optional(&self.pool)
        .await?;
        Ok(result.map(
            |(branch_exists, total_count, Json(items))| RepositoryBranchRead {
                branch_exists,
                data: Paged { total_count, items },
            },
        ))
    }

    async fn tag(&self, repo_uuid: Uuid, tag_uuid: Uuid) -> Result<Option<RepositoryTag>> {
        let row: Option<TagDetailsRow> = sqlx::query_as(
            "SELECT uuid, tag_name, available_branches, unit_yml_file,
                    release_publish_datetime, assets, xmin::text AS revision
             FROM repository_tags WHERE repo_uuid = $1 AND uuid = $2",
        )
        .bind(repo_uuid)
        .bind(tag_uuid)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(RepositoryTag::from))
    }

    async fn latest_release(
        &self,
        repo_uuid: Uuid,
        branch: &str,
        asset_name: &str,
    ) -> Result<Option<RepositoryTag>> {
        let row: Option<TagDetailsRow> = sqlx::query_as(concat!(
            "SELECT uuid, tag_name, available_branches, unit_yml_file, release_publish_datetime,
                    assets, xmin::text AS revision
             FROM repository_tags WHERE repo_uuid = $1
               AND uuid = ",
            latest_release_tag_uuid!("$1", "$2", "$3")
        ))
        .bind(repo_uuid)
        .bind(branch)
        .bind(asset_name)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(RepositoryTag::from))
    }

    async fn asset_names(
        &self,
        repo_uuid: Uuid,
        branch: &str,
        tag_uuid: Option<Uuid>,
    ) -> Result<Option<RepositoryBranchRead<Vec<String>>>> {
        let result: Option<(bool, Vec<String>)> = sqlx::query_as(
            "SELECT $2 = ANY(repo.branches), ARRAY(
                SELECT DISTINCT asset->>'name' AS name FROM repository_tags
                CROSS JOIN LATERAL jsonb_array_elements(assets) AS asset
                WHERE repo_uuid = $1 AND $2 = ANY(available_branches)
                  AND ($3::uuid IS NULL OR uuid = $3) AND release_publish_datetime <= now()
                ORDER BY name
             ) FROM repo WHERE uuid = $1",
        )
        .bind(repo_uuid)
        .bind(branch)
        .bind(tag_uuid)
        .fetch_optional(&self.pool)
        .await?;
        Ok(result.map(|(branch_exists, data)| RepositoryBranchRead {
            branch_exists,
            data,
        }))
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
