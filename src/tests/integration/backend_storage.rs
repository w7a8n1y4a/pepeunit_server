use std::{
    collections::BTreeMap,
    env,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::entities::{
    devices::{
        manifest::Manifest,
        topics::{Direction, TopicLink, Visibility},
        unit::{UnitId, UnitStatusFilter},
    },
    federation::PeerTrust,
    identity::{
        Agent, MAX_USER_SESSION_SECONDS, UserAgent, UserRole, UserStatus,
        accounts::{AccessChange, UserProfile},
    },
    notifications::{ActivityNotice, activity::BackendErrorGroup},
    operations::{OperationKind, OperationStatus},
    repositories::{FirmwareAsset, GitCredentials, GitPlatform, RepoStatus, Repository},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::{
    inbound::presentation::notifications::RenderNotification,
    instance_settings::SettingsDocuments,
    outbound::{
        documents::{images::PngIcons, unit_manifest::UnitManifestRepository},
        postgres::PostgresStore,
        processor_configuration::PostgresDefinitions,
        redis::{RedisChallenges, RedisTelegramLinks, notifications::RedisNotifications},
        security::{
            jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, signatures::Mldsa87,
        },
    },
};
use crate::use_cases::{
    dashboards::{
        DashboardFilter, DashboardStore, DashboardUpdate,
        management::{CreateDashboard, ListDashboards, ReadDashboard},
    },
    devices::{
        links::{
            CompareLinkContracts, CreateLink, LinkEndpoints, LinkStore, ReadLinkEndpoints,
            RemoveLink,
        },
        unit_io::{ChangeUnitIoSettings, ListUnitIos, UnitIoFilter, UnitIoSettings},
        unit_list::{IncludedIo, ListUnits, ReadUnitOverview, UnitListFilter},
        unit_management::{ProcessorNotifier, ReadSelectedManifest, RemoveUnit, UnitHistory},
    },
    errors::{ApplicationError, Fault},
    federation::{
        ReadPeerAddresses, ReadPeers,
        collection::PeerCollections,
        management::{ChangePeerTrust, ReadPeer, RegisterPeer},
    },
    identity::{
        AgentTokens, OwnerAccount,
        accounts::AssignInstanceOwner,
        icons::{IconImages, ReadIcon, ReadIcons},
        login::{AuthenticateUser, IssueLoginChallenge},
        registration::{AccountAccess, ChangeAccountAccess, RefreshAccountMenu, RegisterUser},
        telegram::{OfferTelegramVerification, TelegramAccounts, VerifyTelegramAccount},
    },
    instances::{
        InstanceDescriptor, PublicationStore, PublishInstance,
        manage::{ChangeInstanceSettings, InstanceSettingsChanges},
        monitoring::{ReadInstanceMetrics, collection::ResourceQuotasStore},
        public_dashboard::{
            DashboardFederationStore, DashboardVersionHistory, ReadPublicDashboard,
        },
    },
    notifications::{
        NotificationCursor, NotificationStream,
        delivery::{
            DeleteExpiredDataPipeAlerts, DeliverPendingNotifications, TelegramAlertText,
            TelegramAlerts,
        },
        reports::{BackendErrorLogs, GenerateScheduledNotifications, UnitErrorLogs},
    },
    operations::{
        CreateOperation, FinishOperation, OperationJournal,
        api_e2e_cleanup::{ApiE2eNames, ClearApiE2eData, TestAccountCleanup},
        restart::RecordInstanceStarted,
    },
    pagination::{PageRequest, SortOrder},
    repositories::mutation::{
        GitHosting, NewRepository, RefreshRepository, RepositoryJob, RepositoryMutations,
        RepositorySnapshot, TaggedManifestReader,
    },
    repositories::{ListFirmwareAssets, ReadRepository, RepositoryTags},
    telemetry::process_message::UnitState,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDate, TimeDelta, TimeZone, Utc};
use openssl::{
    pkey::{KeyType, PKey, Private},
    rand::rand_bytes,
    sign::Signer,
};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::process::Command;
use tokio::sync::Barrier;
use url::Url;
use uuid::Uuid;

#[path = "account_migration.rs"]
pub(super) mod account_migration;
#[path = "data_pipe_regression.rs"]
pub(super) mod data_pipe_regression;
#[path = "emqx.rs"]
pub(super) mod emqx;
#[path = "federation_grpc.rs"]
pub(super) mod federation_grpc;
#[path = "federation_links.rs"]
pub(super) mod federation_links;
#[path = "firmware_regression.rs"]
pub(super) mod firmware_regression;
#[path = "telegram_language.rs"]
pub(super) mod telegram_language;

pub(in crate::tests::integration) mod accounts;
pub(in crate::tests::integration) mod billing;
pub(in crate::tests::integration) mod dashboards;
pub(in crate::tests::integration) mod ethereum;
pub(in crate::tests::integration) mod notifications;
pub(in crate::tests::integration) mod publication;
pub(in crate::tests::integration) mod reports;
pub(in crate::tests::integration) mod repositories;
pub(in crate::tests::integration) mod settings;
pub(in crate::tests::integration) mod unit_search;
pub(in crate::tests::integration) mod units;

struct TestDatabase {
    store: PostgresStore,
    sql: PgPool,
    postgres: Url,
    redis: String,
}

impl TestDatabase {
    const DOMAIN: &str = "backend:5000";
    const SECRET: &str = "pepeunit-isolated-signing-key";

    async fn new() -> Result<Self> {
        let database = Self::empty().await?;
        database.migrate("migration-upgrade").await?;
        Ok(database)
    }

    async fn empty() -> Result<Self> {
        let base = env::var("PEPEUNIT_TEST_POSTGRES_URL")?;
        let mut url = Url::parse(&base)?;
        ensure!(
            url.host_str() == Some("postgres") && url.path() == "/pepeunit_test",
            "Use the isolated PostgreSQL service"
        );
        let redis = env::var("PEPEUNIT_TEST_REDIS_URL")?;
        let database = format!("pepeunit_rust_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&base).await?;
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {database}")))
            .execute(&admin)
            .await?;
        admin.close().await;
        url.set_path(&database);
        let store = PostgresStore::connect(url.as_str(), 4).await?;
        let sql = PgPool::connect(url.as_str()).await?;
        Ok(Self {
            store,
            sql,
            postgres: url,
            redis,
        })
    }

    async fn migrate(&self, command: &str) -> Result<String> {
        let migrated = Command::new(env::current_exe()?)
            .args([command, "postgres"])
            .env("PU_POSTGRES_DATABASE_URL", self.postgres.as_str())
            .env("PU_DOMAIN", Self::DOMAIN)
            .output()
            .await?;
        ensure!(
            migrated.status.success(),
            "{command} failed: {}",
            String::from_utf8_lossy(&migrated.stderr)
        );
        Ok(String::from_utf8(migrated.stdout)?)
    }

    async fn revision(&self) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT id FROM schema_migrations ORDER BY id DESC LIMIT 1")
                .fetch_optional(&self.sql)
                .await?,
        )
    }

    fn key() -> Result<PKey<Private>> {
        let mut seed = [0; 32];
        rand_bytes(&mut seed)?;
        Ok(PKey::private_key_from_seed(
            None,
            KeyType::ML_DSA_87,
            None,
            &seed,
        )?)
    }

    async fn register(&self, key: &PKey<Private>) -> Result<UserProfile, ApplicationError> {
        let enrollment = RegisterUser {
            store: self.store.clone(),
            signatures: Mldsa87,
            images: PngIcons,
        };
        let public = key.raw_public_key().context("Export the test public key")?;
        enrollment
            .execute(&Agent::Bot, &STANDARD.encode(public))
            .await
    }

    async fn local_repo(&self, creator: Uuid) -> Result<Uuid> {
        let repo = Uuid::new_v4();
        sqlx::query("INSERT INTO repo (uuid, icon_uuid, platform, repository_url, is_public_repository,
                     branches, is_have_front_unit_yml, create_datetime, last_update_datetime, creator_uuid)
                     VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), 'Github', $3,
                     true, ARRAY['main'], false, now(), now(), $2)")
            .bind(repo).bind(creator).bind("https://github.com/w7a8n1y4a/github_unit_pub_test.git")
            .execute(&self.sql).await?;
        Ok(repo)
    }

    async fn local_unit(
        &self,
        creator: Uuid,
        repo: Uuid,
        name: &str,
        visibility: Visibility,
    ) -> Result<Uuid> {
        const MANIFEST: &[u8] = b"contract_version: v1\nsearch: {name: fixture, type: sensor, description: Test Unit, platforms: [linux]}\n";
        let unit = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO repository_tags (repo_uuid, tag_name, available_branches, unit_yml_file)
                     VALUES ($1, 'fixture', ARRAY['main'], $2) ON CONFLICT DO NOTHING",
        )
        .bind(repo)
        .bind(MANIFEST)
        .execute(&self.sql)
        .await?;
        sqlx::query("INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                     is_auto_update_unit, target_branch, target_repository_tag_uuid, target_firmware_asset,
                     last_update_datetime, creator_uuid, repo_uuid)
                     VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), $3, $4, now(), false, 'main',
                     (SELECT uuid FROM repository_tags WHERE repo_uuid = $5 AND tag_name = 'fixture'),
                     NULL, now(), $2, $5)")
            .bind(unit).bind(creator).bind(visibility.as_wire()).bind(name).bind(repo)
            .execute(&self.sql).await?;
        Ok(unit)
    }

    async fn repository_tag(
        &self,
        repo: Uuid,
        tag: &str,
        content: &str,
        assets: &[FirmwareAsset],
    ) -> Result<Uuid> {
        Ok(sqlx::query_scalar(
            "INSERT INTO repository_tags (repo_uuid, tag_name, available_branches, unit_yml_file,
                                          release_publish_datetime, assets)
             VALUES ($1, $2, ARRAY['main'], $3, now(), $4) ON CONFLICT (repo_uuid, tag_name)
             DO UPDATE SET unit_yml_file = excluded.unit_yml_file, available_branches = excluded.available_branches,
                           release_publish_datetime = excluded.release_publish_datetime, assets = excluded.assets
             RETURNING uuid",
        ).bind(repo).bind(tag).bind(content.as_bytes()).bind(sqlx::types::Json(assets)).fetch_one(&self.sql).await?)
    }

    async fn local_io(
        &self,
        unit: Uuid,
        name: &str,
        direction: Direction,
        visibility: Visibility,
        order: i64,
    ) -> Result<Uuid> {
        let uuid = Uuid::new_v4();
        let at = DateTime::from_timestamp(order, 0)
            .context("Invalid test timestamp")?
            .naive_utc();
        sqlx::query(
            "INSERT INTO units_io (uuid, type, visibility_level, is_rewritable_input, topic_name,
                                    create_datetime, creator_uuid, unit_uuid)
             SELECT $1, $2, $3, false, $4, $5, creator_uuid, uuid FROM units WHERE uuid = $6",
        )
        .bind(uuid)
        .bind(direction.as_wire())
        .bind(visibility.as_wire())
        .bind(name)
        .bind(at)
        .bind(unit)
        .execute(&self.sql)
        .await?;
        Ok(uuid)
    }

    async fn local_link(&self, creator: Uuid, output: Uuid, input: Uuid) -> Result<()> {
        sqlx::query("INSERT INTO links (uuid, output_uuid, input_uuid, creator_uuid) VALUES ($1, $2, $3, $4)")
            .bind(Uuid::new_v4())
            .bind(output)
            .bind(input)
            .bind(creator)
            .execute(&self.sql)
            .await?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct NoProcessor;

impl ProcessorNotifier for NoProcessor {
    async fn reload(&self) {}
}

struct NoTelegram;

impl TelegramAlerts for NoTelegram {
    async fn enqueue(&self, _: String, _: TelegramAlertText) {
        panic!("No Telegram delivery is expected with an unlinked account");
    }
}
