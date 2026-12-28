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
        icons::IconImages,
        login::{AuthenticateUser, IssueLoginChallenge},
        registration::{AccountAccess, ChangeAccountAccess, RefreshAccountMenu, RegisterUser},
        telegram::{OfferTelegramVerification, TelegramAccounts, VerifyTelegramAccount},
    },
    instances::{
        InstanceDescriptor, PublicationStore, PublishInstance,
        manage::{ChangeInstanceSettings, InstanceSettingsChanges},
        monitoring::collection::ResourceQuotasStore,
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

async fn unit_io_lists_metadata_and_filters_linked_inputs_before_paginating() -> Result<()> {
    use crate::use_cases::devices::unit_io::ReadUnitIo;

    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let viewer = database.register(&TestDatabase::key()?).await?.uuid;
    let creator_agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let viewer_agent = Agent::User(UserAgent {
        uuid: viewer,
        role: UserRole::Owner,
    });
    let repo = database.local_repo(creator).await?;
    let source = database
        .local_unit(viewer, repo, "source", Visibility::Private)
        .await?;
    let sink = database
        .local_unit(creator, repo, "sink", Visibility::Public)
        .await?;
    let output = database
        .local_io(source, "counter", Direction::Output, Visibility::Private, 0)
        .await?;
    let mut inputs = Vec::new();
    for (index, (name, visibility, linked)) in [
        ("hidden_target", Visibility::Private, true),
        ("internal_target", Visibility::Internal, true),
        ("granted_target", Visibility::Private, true),
        ("public_target", Visibility::Public, true),
        ("reserved_target", Visibility::Public, true),
        ("unlinked_target", Visibility::Public, false),
        ("other", Visibility::Public, true),
    ]
    .into_iter()
    .enumerate()
    {
        let input = database
            .local_io(sink, name, Direction::Input, visibility, index as i64 + 1)
            .await?;
        if linked {
            database.local_link(viewer, output, input).await?;
        }
        inputs.push(input);
    }
    let [hidden, internal, granted, public, reserved, unlinked, _] =
        inputs.try_into().expect("Seven test inputs");
    let list = ListUnitIos {
        units: database.store.clone(),
        reserved_inputs: Arc::from(["reserved_target".to_owned()]),
    };
    let filter = |output_uuid| UnitIoFilter {
        uuids: vec![],
        unit_uuid: Some(sink),
        output_uuid,
        dashboard_source: false,
        search: "target".into(),
        directions: vec![Direction::Input.as_wire().to_owned()],
        order: SortOrder::Ascending,
    };
    for (agent, output_or_all, expected) in [
        (
            &viewer_agent,
            Some(output),
            vec![hidden, internal, granted, public, reserved],
        ),
        (
            &viewer_agent,
            None,
            vec![hidden, internal, granted, public, reserved, unlinked],
        ),
        (
            &Agent::Unit(source),
            Some(output),
            vec![hidden, internal, granted, public],
        ),
        (&Agent::Unit(source), None, vec![]),
    ] {
        for (offset, limit) in [(0, 0), (0, 10), (1, 1), (10, 1)] {
            let page = list
                .execute(
                    agent,
                    filter(output_or_all),
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(limit.into()),
                    },
                    10,
                )
                .await?;
            assert_eq!(page.total_count, expected.len() as i64);
            assert_eq!(
                page.items.into_iter().map(|io| io.uuid).collect::<Vec<_>>(),
                expected
                    .iter()
                    .copied()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .collect::<Vec<_>>()
            );
        }
    }
    assert!(
        list.execute(&Agent::Bot, filter(None), PageRequest::default(), 10)
            .await
            .is_err()
    );
    let read = ReadUnitIo(database.store.clone());
    for uuid in [hidden, granted, public] {
        assert_eq!(read.summary(&viewer_agent, uuid).await?.uuid, uuid);
        assert!(read.summary(&Agent::Unit(source), uuid).await.is_err());
        assert_eq!(read.execute(&creator_agent, uuid).await?.uuid, uuid);
        assert!(matches!(read.execute(&viewer_agent, uuid).await,
            Err(ApplicationError::Fault(error)) if error.code == ErrorCode::AccessNotCreator));
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct NoProcessor;

impl ProcessorNotifier for NoProcessor {
    async fn reload(&self) {}
}

struct UnitHistoryProbe {
    topics: Vec<Uuid>,
    available: bool,
}

impl UnitHistory for UnitHistoryProbe {
    async fn clear(&self, topics: &[Uuid]) -> Result<()> {
        let sorted = |ids: &[Uuid]| {
            let mut ids = ids.to_vec();
            ids.sort_unstable();
            ids
        };
        assert_eq!(sorted(topics), sorted(&self.topics));
        ensure!(self.available, "Simulated ClickHouse outage");
        Ok(())
    }
}

async fn api_e2e_cleanup_removes_previous_run_data_and_preserves_ordinary_resources() -> Result<()>
{
    const RUN: &str = "00dcf1d";
    const PROBE: &str = "http://api-e2e-00dcf1d.test:1/api/v1/instance";
    const OTHER_RUN: &str = "http://api-e2e-54f20d1.test:1/api/v1/instance";
    const CURRENT: &str = "http://api-e2e-0edcc90.test:1/api/v1/instance";
    const ORDINARY: &str = "http://api-e2e-00dcf1d.test:8000/api/v1/instance";

    let database = TestDatabase::new().await?;
    let owner = database.register(&TestDatabase::key()?).await?.uuid;
    AssignInstanceOwner(database.store.clone())
        .execute(owner)
        .await?;
    let fixture = database.register(&TestDatabase::key()?).await?;
    let other_fixture = database.register(&TestDatabase::key()?).await?;
    let regular = database.register(&TestDatabase::key()?).await?.uuid;
    for (uuid, login) in [
        (owner, "api_e2e_00dcf1d_o000"),
        (fixture.uuid, "api_e2e_00dcf1d_u001"),
        (other_fixture.uuid, "api_e2e_00dcf1d_u002"),
        (regular, "regular_user"),
    ] {
        sqlx::query("UPDATE users SET login = $2 WHERE uuid = $1")
            .bind(uuid)
            .bind(login)
            .execute(&database.sql)
            .await?;
    }
    let repo = database.local_repo(fixture.uuid).await?;
    let unit = database
        .local_unit(fixture.uuid, repo, "fixture", Visibility::Private)
        .await?;
    let other_unit = database
        .local_unit(other_fixture.uuid, repo, "fixture", Visibility::Private)
        .await?;
    for (update, uuid) in [
        ("UPDATE repo SET icon_uuid = $2 WHERE uuid = $1", repo),
        ("UPDATE units SET icon_uuid = $2 WHERE uuid = $1", unit),
        (
            "UPDATE units SET icon_uuid = $2 WHERE uuid = $1",
            other_unit,
        ),
    ] {
        let icon: Uuid = sqlx::query_scalar(
            "INSERT INTO icons (uuid, image_bin, create_datetime, size, image_hash)
             SELECT gen_random_uuid(), image_bin, create_datetime, size, image_hash
             FROM icons WHERE uuid = $1 RETURNING uuid",
        )
        .bind(fixture.icon_uuid)
        .fetch_one(&database.sql)
        .await?;
        sqlx::query(update)
            .bind(uuid)
            .bind(icon)
            .execute(&database.sql)
            .await?;
    }
    let topic = database
        .local_io(unit, "out", Direction::Output, Visibility::Private, 1)
        .await?;
    let other_topic = database
        .local_io(other_unit, "out", Direction::Output, Visibility::Private, 1)
        .await?;
    sqlx::query(
        "INSERT INTO peers (uuid, url, trust_status, consecutive_success_count, create_datetime)
         SELECT gen_random_uuid(), url, 'Trust', 0, now() FROM unnest($1::text[]) AS urls(url)",
    )
    .bind([PROBE, OTHER_RUN, CURRENT, ORDINARY].as_slice())
    .execute(&database.sql)
    .await?;
    let cleanup = ClearApiE2eData::new(Arc::new(TestAccountCleanup {
        store: database.store.clone(),
        history: UnitHistoryProbe {
            topics: vec![topic, other_topic],
            available: true,
        },
        notifier: NoProcessor,
        names: ApiE2eNames::new(CURRENT.into())?,
    }));
    let peers = || {
        sqlx::query_scalar::<_, String>("SELECT url FROM peers ORDER BY url")
            .fetch_all(&database.sql)
    };
    let owner_agent = Agent::User(UserAgent {
        uuid: owner,
        role: UserRole::Owner,
    });

    cleanup.execute(&owner_agent, Some(RUN)).await?;
    assert_eq!(peers().await?, [ORDINARY, CURRENT, OTHER_RUN]);

    cleanup.execute(&owner_agent, None).await?;
    cleanup.execute(&owner_agent, None).await?;
    assert_eq!(peers().await?, [ORDINARY, CURRENT]);
    let (fixture_exists, repository_exists, unit_exists, preserved_users): (bool, bool, bool, i64) =
        sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM users WHERE uuid = ANY($1)),
                    EXISTS(SELECT 1 FROM repo WHERE uuid = $2),
                    EXISTS(SELECT 1 FROM units WHERE uuid = ANY($3)),
                    (SELECT count(*) FROM users WHERE uuid IN ($4, $5))",
        )
        .bind([fixture.uuid, other_fixture.uuid].as_slice())
        .bind(repo)
        .bind([unit, other_unit].as_slice())
        .bind(owner)
        .bind(regular)
        .fetch_one(&database.sql)
        .await?;
    assert_eq!(
        (
            fixture_exists,
            repository_exists,
            unit_exists,
            preserved_users
        ),
        (false, false, false, 2)
    );
    Ok(())
}

async fn unit_removal_rolls_back_after_history_failure_and_can_be_retried() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "cleanup", Visibility::Public)
        .await?;
    let icon = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO icons (uuid, image_bin, create_datetime, size, image_hash)
         SELECT $2, image_bin, icons.create_datetime, size, image_hash
         FROM units JOIN icons ON icons.uuid = units.icon_uuid WHERE units.uuid = $1",
    )
    .bind(unit)
    .bind(icon)
    .execute(&database.sql)
    .await?;
    sqlx::query("UPDATE units SET icon_uuid = $2 WHERE uuid = $1")
        .bind(unit)
        .bind(icon)
        .execute(&database.sql)
        .await?;
    let topic = database
        .local_io(unit, "out", Direction::Output, Visibility::Public, 1)
        .await?;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let removal = RemoveUnit {
        store: database.store.clone(),
        history: UnitHistoryProbe {
            topics: vec![topic],
            available: false,
        },
        notifier: NoProcessor,
    };

    let failure = removal
        .execute(&agent, UnitId(unit))
        .await
        .expect_err("History is unavailable");
    assert!(
        matches!(&failure, ApplicationError::Internal(error) if error.to_string().contains("Simulated ClickHouse outage")),
        "{failure:?}"
    );
    let remaining = || {
        sqlx::query_as::<_, (bool, bool, bool)>(
            "SELECT EXISTS (SELECT 1 FROM units WHERE uuid = $1),
                    EXISTS (SELECT 1 FROM units_io WHERE uuid = $2),
                    EXISTS (SELECT 1 FROM icons WHERE uuid = $3)",
        )
        .bind(unit)
        .bind(topic)
        .bind(icon)
        .fetch_one(&database.sql)
    };
    assert_eq!(remaining().await?, (true, true, true));

    let retry = RemoveUnit {
        store: PostgresStore::connect(database.postgres.as_str(), 2).await?,
        history: UnitHistoryProbe {
            available: true,
            ..removal.history
        },
        notifier: NoProcessor,
    };
    retry.execute(&agent, UnitId(unit)).await?;
    assert_eq!(remaining().await?, (false, false, false));
    assert!(matches!(
        retry.execute(&agent, UnitId(unit)).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UnitNotFound
    ));
    Ok(())
}

async fn unit_io_settings_lock_parent_and_require_creator() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "visibility", Visibility::Public)
        .await?;
    let io = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;

    let mut parent = database.sql.begin().await?;
    let parent_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *parent)
        .await?;
    sqlx::query("UPDATE units SET visibility_level = $2 WHERE uuid = $1")
        .bind(unit)
        .bind(Visibility::Private.as_wire())
        .execute(&mut *parent)
        .await?;

    let change = ChangeUnitIoSettings {
        store: database.store.clone(),
        notifier: NoProcessor,
    };
    let update = change.execute(
        &agent,
        io,
        UnitIoSettings {
            is_data_pipe_active: Some(true),
            ..Default::default()
        },
    );
    tokio::pin!(update);
    let wait_for_parent = async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
                 AND $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(parent_pid)
            .fetch_one(&database.sql)
            .await?;
            if blocked {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = &mut update => anyhow::bail!("UnitIO settings completed while the parent was locked: {:?}", result.err()),
        result = tokio::time::timeout(Duration::from_secs(5), wait_for_parent) => result??,
    }
    parent.commit().await?;
    assert!(update.await?.is_data_pipe_active);
    let other = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    assert!(
        matches!(change.execute(&other,io,UnitIoSettings{is_data_pipe_active:Some(false),..Default::default()}).await,
        Err(ApplicationError::Fault(fault)) if fault.code==ErrorCode::AccessNotCreator)
    );
    let (visibility, pipe_active): (String, bool) = sqlx::query_as(
        "SELECT visibility_level, is_data_pipe_active FROM units_io WHERE uuid = $1",
    )
    .bind(io)
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(visibility, Visibility::Private.as_wire());
    assert!(pipe_active);
    Ok(())
}

struct RacingManifests {
    reader: Arc<UnitManifestRepository>,
    contenders: Barrier,
}

impl TaggedManifestReader for RacingManifests {
    async fn parse(&self, bytes: Vec<u8>) -> Result<Manifest, ApplicationError> {
        let manifest = self.reader.parse(bytes).await?;
        self.contenders.wait().await;
        Ok(manifest)
    }
}

async fn links_can_exceed_ten_connections_and_concurrent_duplicates_still_fail() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "test-unit", Visibility::Private)
        .await?;
    database
        .repository_tag(
            repo,
            "fixture",
            r#"
contract_version: v1
search:
  name: link-fixture
  description: Test concurrent links
  type: sensor
  platforms: [linux]
input:
  command: {type: int}
output:
  reading: {type: int}
"#,
            &[],
        )
        .await?;
    let input = database
        .local_io(unit, "command", Direction::Input, Visibility::Private, 0)
        .await?;
    let output = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;
    for index in 0..10 {
        let other_input = database
            .local_io(
                unit,
                &format!("input_{index}"),
                Direction::Input,
                Visibility::Private,
                0,
            )
            .await?;
        let other_output = database
            .local_io(
                unit,
                &format!("output_{index}"),
                Direction::Output,
                Visibility::Private,
                0,
            )
            .await?;
        for (output_uuid, input_uuid) in [(other_output, input), (output, other_input)] {
            database
                .store
                .create_link(TopicLink {
                    uuid: Uuid::new_v4(),
                    output_uuid,
                    input_uuid,
                    creator_uuid: creator,
                })
                .await?;
        }
    }

    let create = CreateLink {
        endpoints: ReadLinkEndpoints {
            store: database.store.clone(),
            reserved_inputs: Arc::from([]),
        },
        compare: Arc::new(CompareLinkContracts {
            store: database.store.clone(),
            selected: ReadSelectedManifest {
                tags: database.store.clone(),
                documents: RacingManifests {
                    reader: Arc::new(UnitManifestRepository::new()?),
                    contenders: Barrier::new(2),
                },
            },
            definitions: PostgresDefinitions::new(database.store.clone())?,
        }),
        notifier: NoProcessor,
    };
    let endpoints = LinkEndpoints {
        output_uuid: output,
        input_uuid: input,
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            create.execute(&agent, endpoints),
            create.execute(&agent, endpoints)
        )
    })
    .await
    .context("Both link requests must reach the write")?;
    let (created, rejected) = match (first, second) {
        (Ok(link), Err(error)) | (Err(error), Ok(link)) => (link, error),
        _ => anyhow::bail!("Expected exactly one successful link under contention"),
    };
    assert!(
        matches!(&rejected, ApplicationError::Fault(error) if error.code == ErrorCode::LinkExists),
        "{rejected:?}"
    );
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE input_uuid = $1),
                count(*) FILTER (WHERE output_uuid = $2),
                count(*) FILTER (WHERE input_uuid = $1 AND output_uuid = $2)
         FROM links",
    )
    .bind(input)
    .bind(output)
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(counts, (11, 11, 1));
    assert_eq!(
        database
            .store
            .find_link(endpoints)
            .await?
            .map(|link| link.uuid),
        Some(created.uuid)
    );

    RemoveLink {
        store: database.store.clone(),
        notifier: NoProcessor,
    }
    .execute(&agent, endpoints)
    .await?;
    assert!(database.store.find_link(endpoints).await?.is_none());
    sqlx::query("INSERT INTO links (uuid, output_uuid, input_uuid) VALUES ($1, $2, $3)")
        .bind(Uuid::new_v4())
        .bind(output)
        .bind(input)
        .execute(&database.sql)
        .await?;
    let duplicate =
        tokio::time::timeout(Duration::from_secs(5), create.execute(&agent, endpoints)).await?;
    assert!(matches!(
        duplicate,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::LinkExists
    ));
    Ok(())
}

async fn unit_metadata_is_searchable_and_status_filters_are_creator_only() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let viewer = database.register(&TestDatabase::key()?).await?.uuid;
    let creator_agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let owner = Agent::User(UserAgent {
        uuid: viewer,
        role: UserRole::Owner,
    });
    let repo = database.local_repo(creator).await?;
    let hidden = database
        .local_unit(creator, repo, "hidden", Visibility::Private)
        .await?;
    let visible = database
        .local_unit(creator, repo, "public", Visibility::Public)
        .await?;
    let internal = database
        .local_unit(creator, repo, "internal", Visibility::Internal)
        .await?;
    let granted = database
        .local_unit(creator, repo, "granted", Visibility::Private)
        .await?;

    sqlx::query(
        "UPDATE units SET firmware_update_status = 'Error', unit_state_dict = $2 WHERE uuid = $1",
    )
    .bind(hidden)
    .bind(r#"{"pu_tag_version":"v1","memory":{"ram_free":10,"ram_size":100}}"#)
    .execute(&database.sql)
    .await?;
    let overview = ReadUnitOverview(&database.store);
    let mine = overview.execute(&creator_agent).await?;
    assert_eq!(mine.total, 4);
    assert_eq!(mine.update_failed, 1);
    assert_eq!(mine.low_memory, 1);
    assert_eq!(mine.memory_reporting, 1);
    assert_eq!(mine.offline, 0);
    assert_eq!(mine.needs_attention, 1);
    assert_eq!(mine.attention.first().map(|unit| unit.uuid), Some(hidden));
    assert_eq!(overview.execute(&owner).await?.total, 0);

    let update = database
        .repository_tag(
            repo,
            "update",
            "updated manifest",
            &[FirmwareAsset {
                name: "linux".into(),
                url: "https://example.test/update/linux".into(),
            }],
        )
        .await?;
    sqlx::query(
        "UPDATE units SET current_repository_tag_uuid = target_repository_tag_uuid,
         target_repository_tag_uuid = $2, target_firmware_asset = 'linux'
         WHERE uuid = ANY($1)",
    )
    .bind([hidden, internal])
    .bind(update)
    .execute(&database.sql)
    .await?;
    sqlx::query(
        "UPDATE units SET current_repository_tag_uuid = target_repository_tag_uuid WHERE uuid = $1",
    )
    .bind(visible)
    .execute(&database.sql)
    .await?;
    let now = Utc::now();
    for (unit_uuid, tag_name, age_minutes) in [
        (hidden, "fixture", 61),
        (internal, "fixture", 59),
        (internal, "fixture", 61),
        (granted, "unknown", 61),
    ] {
        database
            .store
            .update_unit_state(UnitState {
                unit_uuid,
                json: &serde_json::json!({"pu_tag_version": tag_name}).to_string(),
                tag_name,
                at: now,
                received_at: now - TimeDelta::minutes(age_minutes),
                firmware_wait: TimeDelta::minutes(1),
            })
            .await?;
    }
    database.store.touch_unit(granted, now).await?;
    sqlx::query("UPDATE units SET unit_state_dict = $2 WHERE uuid = $1")
        .bind(visible)
        .bind(r#"{"pu_tag_version":"fixture","memory":{"ram_free":10,"ram_size":100}}"#)
        .execute(&database.sql)
        .await?;

    let firmware = overview.execute(&creator_agent).await?;
    assert_eq!(firmware.updates_available, 2);
    assert_eq!(firmware.update_failed, 1);
    assert_eq!(firmware.offline, 2);
    assert_eq!(firmware.status_needs_attention, 3);
    assert_eq!(firmware.low_memory, 1);
    assert_eq!(firmware.memory_reporting, 1);
    assert_eq!(firmware.needs_attention, 2);
    assert_eq!(
        firmware
            .attention
            .iter()
            .map(|unit| (unit.uuid, unit.update_failed, unit.low_memory))
            .collect::<Vec<_>>(),
        vec![(hidden, true, false), (visible, false, true)],
    );

    let list = ListUnits {
        units: database.store.clone(),
        reserved_inputs: Arc::from([]),
    };
    let filter = || UnitListFilter {
        uuids: vec![hidden, visible, internal, granted],
        creator: None,
        dashboard_shared: false,
        repo: None,
        auto_update: None,
        status: None,
        visibility: [
            Visibility::Public,
            Visibility::Internal,
            Visibility::Private,
        ]
        .into_iter()
        .map(|visibility| visibility.as_wire().to_owned())
        .collect(),
        search: String::new(),
        create_order: SortOrder::Ascending,
        update_order: SortOrder::Ascending,
        name_order: SortOrder::Ascending,
        included_io: IncludedIo::Omit,
    };
    assert!(
        list.execute(&Agent::Bot, filter(), PageRequest::default(), 100)
            .await
            .is_err()
    );
    for (agent, expected) in [
        (&owner, vec![hidden, visible, internal, granted]),
        (&creator_agent, vec![hidden, visible, internal, granted]),
    ] {
        for offset in 0..=expected.len() {
            let result = list
                .execute(
                    agent,
                    filter(),
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(1.into()),
                    },
                    100,
                )
                .await?;
            assert_eq!(result.total_count, expected.len() as i64);
            assert_eq!(
                result.items.first().map(|row| row.unit.uuid),
                expected.get(offset).copied()
            );
        }
    }
    for (agent, state, expected) in [
        (&owner, UnitStatusFilter::NeedsAttention, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::NeedsAttention,
            vec![hidden, internal, granted],
        ),
        (&owner, UnitStatusFilter::UpdateAvailable, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::UpdateAvailable,
            vec![hidden, internal],
        ),
        (&owner, UnitStatusFilter::UpdateFailed, vec![]),
        (&creator_agent, UnitStatusFilter::UpdateFailed, vec![hidden]),
        (&owner, UnitStatusFilter::UpToDate, vec![]),
        (&owner, UnitStatusFilter::Offline, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::Offline,
            vec![hidden, granted],
        ),
        (&owner, UnitStatusFilter::Unknown, vec![]),
    ] {
        for offset in 0..=expected.len() {
            let result = list
                .execute(
                    agent,
                    UnitListFilter {
                        status: Some(state),
                        ..filter()
                    },
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(1.into()),
                    },
                    100,
                )
                .await?;
            assert_eq!(result.total_count, expected.len() as i64);
            assert_eq!(
                result.items.first().map(|row| row.unit.uuid),
                expected.get(offset).copied()
            );
        }
    }
    sqlx::query("UPDATE units SET create_datetime = $2 WHERE uuid = $1")
        .bind(visible)
        .bind((now - TimeDelta::minutes(61)).naive_utc())
        .execute(&database.sql)
        .await?;
    database.store.touch_unit(visible, now).await?;
    let up_to_date = list
        .execute(
            &creator_agent,
            UnitListFilter {
                status: Some(UnitStatusFilter::UpToDate),
                ..filter()
            },
            PageRequest::default(),
            100,
        )
        .await?;
    assert_eq!(up_to_date.total_count, 1);
    assert_eq!(up_to_date.items[0].unit.uuid, visible);
    assert!(up_to_date.items[0].unit.is_offline);
    sqlx::query(
        "UPDATE units SET firmware_update_status = 'RequestSent',
            last_firmware_update_datetime = $2 WHERE uuid = ANY($1)",
    )
    .bind([visible, internal, granted])
    .bind((now - TimeDelta::minutes(1)).naive_utc())
    .execute(&database.sql)
    .await?;
    let pending = overview.execute(&creator_agent).await?;
    assert_eq!(pending.offline, 3);
    assert_eq!(pending.updates_available, 1);
    assert_eq!(pending.status_needs_attention, 3);
    for (status, expected) in [
        (UnitStatusFilter::Offline, vec![visible, hidden, granted]),
        (UnitStatusFilter::Updating, vec![internal]),
    ] {
        let results = list
            .execute(
                &creator_agent,
                UnitListFilter {
                    status: Some(status),
                    ..filter()
                },
                PageRequest::default(),
                100,
            )
            .await?;
        assert_eq!(results.total_count, expected.len() as i64);
        assert_eq!(
            results
                .items
                .into_iter()
                .map(|row| row.unit.uuid)
                .collect::<Vec<_>>(),
            expected,
        );
    }

    let visible_output = database
        .local_io(
            visible,
            "visible-output",
            Direction::Output,
            Visibility::Public,
            1,
        )
        .await?;
    let private_output = database
        .local_io(
            visible,
            "private-output",
            Direction::Output,
            Visibility::Private,
            2,
        )
        .await?;
    for offset in 0..=1 {
        let mut with_outputs = filter();
        with_outputs.included_io = IncludedIo::Matching {
            uuids: Vec::new(),
            directions: vec![Direction::Output.as_wire().to_owned()],
        };
        let result = list
            .execute(
                &owner,
                with_outputs,
                PageRequest {
                    offset: Some(offset.into()),
                    limit: Some(1.into()),
                },
                100,
            )
            .await?;
        assert_eq!(result.total_count, 1);
        assert_eq!(
            result.items.first().map(|row| (
                row.unit.uuid,
                row.unit_ios.iter().map(|io| io.uuid).collect::<Vec<_>>()
            )),
            (offset == 0).then(|| (visible, vec![visible_output, private_output]))
        );
    }
    let page = list
        .execute(
            &owner,
            filter(),
            PageRequest {
                offset: Some(0.into()),
                limit: Some(100.into()),
            },
            100,
        )
        .await?;
    assert_eq!(page.total_count, 4);
    let metrics = database.store.public_metrics().await?;
    assert_eq!(
        (metrics.user_count, metrics.repo_count, metrics.unit_count),
        (2, 1, 4)
    );
    Ok(())
}

#[derive(Default)]
struct ReportLogs {
    clean: bool,
    count_calls: AtomicUsize,
    unavailable_unit: Option<Uuid>,
}

impl BackendErrorLogs for ReportLogs {
    async fn error_groups(&self, _: usize) -> Result<Vec<BackendErrorGroup>> {
        Ok(vec![BackendErrorGroup {
            count: if self.clean { 0 } else { 1 },
            message: "Failed to write".into(),
        }])
    }
}

impl UnitErrorLogs for ReportLogs {
    async fn unit_error_counts(
        &self,
        topics: &[crate::entities::telemetry::logs::LogTopic],
        _: DateTime<Utc>,
        _: DateTime<Utc>,
    ) -> Result<std::collections::HashMap<Uuid, i64>> {
        self.count_calls.fetch_add(1, Ordering::Relaxed);
        ensure!(
            !topics
                .iter()
                .any(|topic| Some(topic.unit_uuid) == self.unavailable_unit),
            "Unit logs are unavailable",
        );
        Ok(topics
            .iter()
            .map(|topic| (topic.unit_uuid, if self.clean { 0 } else { 3 }))
            .collect())
    }
}

async fn scheduled_reports_are_delivered_once_per_recipient_and_slot() -> Result<()> {
    let database = TestDatabase::new().await?;
    let admin = database.register(&TestDatabase::key()?).await?.uuid;
    let user = database.register(&TestDatabase::key()?).await?.uuid;
    let blocked = database.register(&TestDatabase::key()?).await?.uuid;
    sqlx::query("UPDATE users SET role = 'Admin' WHERE uuid = $1")
        .bind(admin)
        .execute(&database.sql)
        .await?;
    sqlx::query("UPDATE users SET status = 'Blocked' WHERE uuid = $1")
        .bind(blocked)
        .execute(&database.sql)
        .await?;
    sqlx::query("UPDATE notification_settings SET is_scheduled_alert_enable = true, scheduled_notification_time = '10:15'")
        .execute(&database.sql).await?;
    let repo = database.local_repo(user).await?;
    let unit = database
        .local_unit(user, repo, "sensor", Visibility::Private)
        .await?;
    let admin_unit = database
        .local_unit(admin, repo, "admin-sensor", Visibility::Private)
        .await?;
    database
        .local_unit(user, repo, "no-logs", Visibility::Private)
        .await?;
    for unit in [unit, admin_unit] {
        database
            .local_io(unit, "log", Direction::Output, Visibility::Private, 1)
            .await?;
    }
    sqlx::query("UPDATE units_io SET data_pipe_yml = $1 WHERE unit_uuid = ANY($2)")
        .bind(serde_json::to_string(
            &crate::entities::telemetry::data_pipe::DataPipeConfig::default_log_window(),
        )?)
        .bind([admin_unit, unit])
        .execute(&database.sql)
        .await?;

    let reports = GenerateScheduledNotifications {
        store: database.store.clone(),
        backend_logs: ReportLogs::default(),
        unit_logs: ReportLogs::default(),
    };
    let slot = Utc
        .with_ymd_and_hms(2026, 12, 1, 10, 15, 0)
        .single()
        .context("Scheduled UTC minute")?;
    reports.execute(slot - TimeDelta::minutes(1)).await?;
    tokio::try_join!(
        reports.execute(slot),
        reports.execute(slot + TimeDelta::seconds(1))
    )?;
    let rows: Vec<(Uuid, String, serde_json::Value)> =
        sqlx::query_as("SELECT user_uuid, type, data FROM notifications ORDER BY type")
            .fetch_all(&database.sql)
            .await?;
    assert_eq!(reports.unit_logs.count_calls.load(Ordering::Relaxed), 2);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (rows[0].0, rows[0].1.as_str()),
        (admin, ActivityNotice::InstanceDailyState.as_wire())
    );
    let unit_reports: BTreeMap<_, _> = rows
        .iter()
        .filter(|row| row.1 == ActivityNotice::UnitDailySummary.as_wire())
        .map(|row| (row.0, &row.2["units"]))
        .collect();
    assert_eq!(
        unit_reports[&user],
        &serde_json::json!([
            {"unit_name": "sensor", "error_count": 3}
        ]),
    );
    assert_eq!(
        unit_reports[&admin],
        &serde_json::json!([{"unit_name": "admin-sensor", "error_count": 3}]),
    );

    let clean = GenerateScheduledNotifications {
        store: database.store.clone(),
        backend_logs: ReportLogs {
            clean: true,
            ..Default::default()
        },
        unit_logs: ReportLogs {
            clean: true,
            ..Default::default()
        },
    };
    let quiet_day = slot + TimeDelta::days(2);
    clean.execute(quiet_day).await?;
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM notifications WHERE create_datetime = $1")
            .bind(quiet_day.naive_utc())
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(count, 0);
    let partial = GenerateScheduledNotifications {
        unit_logs: ReportLogs {
            unavailable_unit: Some(admin_unit),
            ..Default::default()
        },
        ..reports
    };
    let next_day = slot + TimeDelta::days(1);
    partial.execute(next_day).await?;
    assert_eq!(partial.unit_logs.count_calls.load(Ordering::Relaxed), 3);
    let notified: Vec<Uuid> = sqlx::query_scalar(
        "SELECT user_uuid FROM notifications WHERE create_datetime = $1 AND type = $2",
    )
    .bind(next_day.naive_utc())
    .bind(ActivityNotice::UnitDailySummary.as_wire())
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(notified, [user]);
    Ok(())
}

async fn peer_management_filters_blocked_peers_before_counting_and_paging() -> Result<()> {
    let database = TestDatabase::new().await?;
    let actor = |role| {
        Agent::User(UserAgent {
            uuid: Uuid::new_v4(),
            role,
        })
    };
    let owner = actor(UserRole::Owner);
    let admin = actor(UserRole::Admin);
    let user = actor(UserRole::User);
    let register = RegisterPeer(database.store.clone());
    let change = ChangePeerTrust(database.store.clone());
    let read = ReadPeer(database.store.clone());
    let list = ReadPeers(database.store.clone());
    let addresses = ReadPeerAddresses(database.store.clone());
    let page = |offset: i32| PageRequest {
        offset: Some(offset.into()),
        limit: Some(1.into()),
    };
    let statuses = PeerTrust::ALL.map(|status| status.as_wire().to_owned());
    assert!(register.execute(&user, "https://a.example").await.is_err());
    let first = register.execute(&admin, "https://A.example/").await?;
    assert_eq!(first.url, "https://a.example");
    assert_eq!(first.trust_status, PeerTrust::New);
    assert!(register.execute(&owner, &first.url).await.is_err());
    let blocked = register.execute(&owner, "https://b.example").await?;
    let last = register.execute(&admin, "https://c.example").await?;
    assert!(
        change
            .execute(
                &admin,
                blocked.uuid,
                PeerTrust::Blocking,
                None,
                Some("Other")
            )
            .await
            .is_err()
    );
    assert!(
        change
            .execute(&owner, blocked.uuid, PeerTrust::Blocking, None, None)
            .await
            .is_err()
    );
    change
        .execute(
            &owner,
            blocked.uuid,
            PeerTrust::Blocking,
            None,
            Some("Other"),
        )
        .await?;
    sqlx::query("UPDATE peers SET last_collection_error='Diagnostic' WHERE uuid=$1")
        .bind(first.uuid)
        .execute(&database.sql)
        .await?;
    assert!(read.execute(&user, blocked.uuid).await.is_err());
    assert_eq!(
        read.execute(&admin, blocked.uuid)
            .await?
            .block_reason
            .as_deref(),
        Some("Other")
    );
    assert_eq!(
        read.execute(&admin, first.uuid)
            .await?
            .last_collection_error
            .as_deref(),
        Some("Diagnostic")
    );
    assert!(
        read.execute(&user, first.uuid)
            .await?
            .last_collection_error
            .is_none()
    );
    assert!(
        list.execute(&Agent::Bot, &statuses, page(0), 50)
            .await
            .is_err()
    );
    let visible = list.execute(&user, &statuses, page(1), 50).await?;
    assert_eq!(visible.total_count, 2);
    assert_eq!(visible.items[0].uuid, last.uuid);
    let all = list.execute(&admin, &statuses, page(1), 50).await?;
    assert_eq!(all.total_count, 3);
    assert_eq!(all.items[0].uuid, blocked.uuid);
    let urls = addresses.execute(page(1), 50).await?;
    assert_eq!(urls.total_count, 2);
    assert_eq!(urls.items, [last.url]);
    assert!(database.store.trusted_peers().await?.is_empty());
    Ok(())
}

async fn counts_successfully_collected_peer_versions_without_the_local_address() -> Result<()> {
    const LOCAL: &str = "https://local.test/api/v1/instance";
    let database = TestDatabase::new().await?;
    for (host, trust, status, version) in [
        ("local", "Trust", "Success", "1.6.0"),
        ("first", "Trust", "Success", "1.6.0"),
        ("second", "Trust", "Success", "1.6.0"),
        ("third", "Trust", "Success", "1.7.0"),
        ("down", "Trust", "Timeout", "1.7.0"),
        ("blocked", "Blocking", "Success", "1.7.0"),
        ("pending", "Pending", "Success", "1.7.0"),
        ("no-version", "Trust", "Success", ""),
    ] {
        sqlx::query(
            "INSERT INTO peers (uuid, url, trust_status, last_collection_status, state,
             consecutive_success_count, create_datetime)
             VALUES ($1, $2, $3, $4, $5, 0, $6)",
        )
        .bind(Uuid::new_v4())
        .bind(format!("https://{host}.test/api/v1/instance"))
        .bind(trust)
        .bind(status)
        .bind(sqlx::types::Json(serde_json::json!({"version": version})))
        .bind(Utc::now().naive_utc())
        .execute(&database.sql)
        .await?;
    }
    assert_eq!(
        database.store.active_peer_version_counts(LOCAL).await?,
        [("1.6.0".to_owned(), 2), ("1.7.0".to_owned(), 1)].into()
    );
    Ok(())
}

async fn stores_only_the_latest_observation_for_each_retained_utc_day() -> Result<()> {
    let database = TestDatabase::new().await?;
    let today: NaiveDate =
        sqlx::query_scalar("SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date")
            .fetch_one(&database.sql)
            .await?;
    let yesterday = today - TimeDelta::days(1);
    let first = today - TimeDelta::days(89);
    let expired = first - TimeDelta::days(1);
    let observation = |day: NaiveDate, hour| day.and_hms_opt(hour, 0, 0).unwrap().and_utc();
    let previous = BTreeMap::from([("1.5.0".to_owned(), 2)]);
    for day in [yesterday, expired, first] {
        sqlx::query(
            "INSERT INTO federation_version_days (day, observed_at, counts) VALUES ($1, $2, $3)",
        )
        .bind(day)
        .bind(observation(day, 12))
        .bind(sqlx::types::Json(&previous))
        .execute(&database.sql)
        .await?;
    }
    let old = BTreeMap::from([("1.5.0".to_owned(), 1), ("1.6.0".to_owned(), 1)]);
    let latest = BTreeMap::from([("1.6.0".to_owned(), 3)]);
    for (day, hour, counts) in [
        (yesterday, 18, &latest),
        (today, 8, &old),
        (today, 18, &latest),
        (today, 12, &old),
    ] {
        database
            .store
            .record_version_day(observation(day, hour), counts, first)
            .await?;
    }
    let rows = database.store.version_days(expired, today).await?;
    assert_eq!(
        rows.into_iter()
            .map(|row| (row.date, row.counts))
            .collect::<Vec<_>>(),
        [
            (first, previous.clone()),
            (yesterday, previous),
            (today, latest)
        ]
    );
    assert_eq!(
        database
            .store
            .version_days(yesterday, yesterday)
            .await?
            .len(),
        1
    );
    Ok(())
}

async fn stores_hourly_device_counts_from_recently_successful_trusted_peers() -> Result<()> {
    let database = TestDatabase::new().await?;
    let through = Utc::now()
        .date_naive()
        .and_hms_opt(9, 0, 0)
        .unwrap()
        .and_utc()
        - TimeDelta::days(2);
    let since = through - TimeDelta::hours(24);
    let first_metrics = serde_json::json!({
        "metrics": {"unit_count": 2, "user_count": 5, "unit_io_count": 7, "link_count": 13}
    });
    let second_metrics = serde_json::json!({
        "metrics": {"unit_count": 3, "user_count": 4, "unit_io_count": 11, "link_count": 17}
    });
    let malformed = serde_json::json!({
        "metrics": {
            "unit_count": 1.25,
            "user_count": "90",
            "unit_io_count": -2,
            "link_count": u64::MAX,
        }
    });
    for (host, trust, status, success_at, state) in [
        (
            "first",
            "Trust",
            "Success",
            Some(since),
            Some(&first_metrics),
        ),
        (
            "last",
            "Trust",
            "Timeout",
            Some(through),
            Some(&second_metrics),
        ),
        (
            "invalid",
            "Trust",
            "Success",
            Some(through),
            Some(&malformed),
        ),
        ("absent", "Trust", "Success", Some(through), None),
        (
            "pending",
            "Pending",
            "Success",
            Some(through),
            Some(&first_metrics),
        ),
        (
            "blocked",
            "Blocking",
            "Success",
            Some(through),
            Some(&first_metrics),
        ),
        (
            "expired",
            "Trust",
            "Success",
            Some(since - TimeDelta::microseconds(1)),
            Some(&first_metrics),
        ),
        (
            "future",
            "Trust",
            "Success",
            Some(through + TimeDelta::microseconds(1)),
            Some(&first_metrics),
        ),
        ("never", "Trust", "Error", None, Some(&first_metrics)),
    ] {
        sqlx::query(
            "INSERT INTO peers (uuid, url, trust_status, last_collection_status,
             last_success_datetime, state, consecutive_success_count, create_datetime)
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7)",
        )
        .bind(Uuid::new_v4())
        .bind(format!("https://{host}.test/api/v1/instance"))
        .bind(trust)
        .bind(status)
        .bind(success_at.map(|at| at.naive_utc()))
        .bind(state.map(sqlx::types::Json))
        .bind(since.naive_utc())
        .execute(&database.sql)
        .await?;
    }
    let metrics = database
        .store
        .active_peer_metrics(since, through, None)
        .await?;
    assert_eq!(
        (
            metrics.instances,
            metrics.devices,
            metrics.users,
            metrics.links
        ),
        (4, 5, 9, 30)
    );

    let first = through - TimeDelta::hours(167);
    let expired = first - TimeDelta::hours(1);
    for (hour, count, cutoff) in [
        (expired, 3, expired),
        (through, metrics.devices, first),
        (first, 4, first),
        (through, 99, first),
    ] {
        database
            .store
            .record_device_hour(hour, count, cutoff)
            .await?;
    }
    let history = database.store.device_history(expired, through).await?;
    assert_eq!(
        history
            .into_iter()
            .map(|point| (point.timestamp, point.count))
            .collect::<Vec<_>>(),
        [(first, 4), (through, 5)]
    );

    const LOCAL: &str = "https://local.test/api/v1/instance";
    let mut snapshot = PublishInstance::new(
        database.store.clone(),
        InstanceDescriptor {
            version: "1.6.0",
            license: "",
            swagger: String::new(),
            mqtt_host: "local.test".into(),
            mqtt_port: 1883,
            mqtt_secure: false,
        },
        LOCAL.into(),
    )
    .execute()
    .await?;
    let response = serde_json::to_value(&snapshot.instance)?;
    for field in ["name", "description", "telegram_bot"] {
        assert!(response.get(field).is_none());
    }
    assert!(!snapshot.instance.image_bin.is_empty());
    snapshot.instance.feature_flags.pu_ff_federation_enable = true;
    let dashboard = || ReadPublicDashboard::new(database.store.clone(), LOCAL.into());
    assert_eq!(
        dashboard()
            .execute(&snapshot)
            .await?
            .statistics
            .connections_percent,
        None
    );

    sqlx::query(
        "UPDATE peers SET last_success_datetime = $1
         WHERE url IN ('https://first.test/api/v1/instance', 'https://last.test/api/v1/instance')",
    )
    .bind((Utc::now() - TimeDelta::minutes(1)).naive_utc())
    .execute(&database.sql)
    .await?;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.devices, 5);
    assert_eq!(report.statistics.connections_percent, Some(600.0));

    snapshot.instance.metrics.unit_count = 10;
    sqlx::query(
        "INSERT INTO peers (uuid, url, trust_status, last_collection_status,
         last_success_datetime, state, consecutive_success_count, create_datetime)
         VALUES ($1, $2, 'Trust', 'Success', $3, $4, 1, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(LOCAL)
    .bind((Utc::now() - TimeDelta::minutes(1)).naive_utc())
    .bind(sqlx::types::Json(&first_metrics))
    .execute(&database.sql)
    .await?;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.devices, 15);
    assert_eq!(report.instances[0].unit_count, Some(10));

    snapshot.instance.feature_flags.pu_ff_federation_enable = false;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.active_instances, 1);
    assert_eq!(report.statistics.devices, 10);
    assert_eq!(report.instances.len(), 1);
    Ok(())
}

async fn postgres_migrations_initialize_roll_back_and_recreate_the_schema() -> Result<()> {
    let database = TestDatabase::empty().await?;
    let output = database.migrate("migration-upgrade").await?;
    let head = database
        .revision()
        .await?
        .context("The schema has a migration revision")?;
    assert!(output.contains(&head));
    assert!(database.migrate("migration-upgrade").await?.is_empty());
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'schema_migrations'
         ORDER BY ordinal_position",
    )
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(columns, ["id", "applied_at"]);
    let (hash, interval, http_limit_mode): (String, i32, String) = sqlx::query_as(
        "SELECT image_hash, pu_datapipe_buffer_flush_interval, pu_http_limit_mode FROM icons
         JOIN instance_settings ON icons.uuid = instance_settings.icon_uuid",
    )
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(
        hash,
        PngIcons
            .generate(TestDatabase::DOMAIN.to_owned())
            .await?
            .image_hash
    );
    assert_eq!(interval, 5);
    assert_eq!(http_limit_mode, "enforce");

    for revision in output
        .lines()
        .filter_map(|line| line.strip_prefix("Applied PostgreSQL migrations: "))
        .flat_map(|line| line.rsplit(", "))
    {
        assert_eq!(database.revision().await?.as_deref(), Some(revision));
        assert!(
            database
                .migrate("migration-rollback")
                .await?
                .contains(revision)
        );
    }
    assert_eq!(database.revision().await?, None);
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename",
    )
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(tables, ["schema_migrations"]);
    assert_eq!(database.migrate("migration-upgrade").await?, output);

    sqlx::query("UPDATE schema_migrations SET id = 'unknown_revision' WHERE id = $1")
        .bind(&head)
        .execute(&database.sql)
        .await?;
    let error = database
        .migrate("migration-upgrade")
        .await
        .expect_err("An unknown revision must still be rejected");
    assert!(format!("{error:#}").contains("Unexpected migration unknown_revision"));
    Ok(())
}

async fn log_datapipe_migration_enables_missing_configs_and_preserves_custom_pipes() -> Result<()> {
    const MIGRATION: &str = "2026_12_07_00_15_unit_logs_datapipe";
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(user).await?;
    while database
        .revision()
        .await?
        .as_deref()
        .is_some_and(|revision| revision >= MIGRATION)
    {
        database.migrate("migration-rollback").await?;
    }
    let unit = database
        .local_unit(user, repo, "log-default", Visibility::Private)
        .await?;
    let custom_unit = database
        .local_unit(user, repo, "log-custom", Visibility::Private)
        .await?;
    let log = database
        .local_io(unit, "log", Direction::Output, Visibility::Private, 1)
        .await?;
    let custom = database
        .local_io(
            custom_unit,
            "log",
            Direction::Output,
            Visibility::Private,
            1,
        )
        .await?;
    let other = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 2)
        .await?;
    let config = serde_json::to_string(
        &crate::entities::telemetry::data_pipe::DataPipeConfig::default_last_value(),
    )?;
    sqlx::query(
        "UPDATE units_io SET is_data_pipe_active = false, data_pipe_yml = $1 WHERE uuid = $2",
    )
    .bind(&config)
    .bind(custom)
    .execute(&database.sql)
    .await?;
    database.migrate("migration-upgrade").await?;
    let sql = &database.sql;
    let read = move |uuid| async move {
        sqlx::query_as::<_, (bool, Option<String>)>(
            "SELECT is_data_pipe_active, data_pipe_yml FROM units_io WHERE uuid = $1",
        )
        .bind(uuid)
        .fetch_one(sql)
        .await
    };
    let (active, stored) = read(log).await?;
    assert!(active);
    let stored: crate::entities::telemetry::data_pipe::DataPipeConfig =
        serde_json::from_str(&stored.context("Default log DataPipe configuration")?)?;
    assert_eq!(
        serde_json::to_value(stored)?,
        serde_json::to_value(
            crate::entities::telemetry::data_pipe::DataPipeConfig::default_log_window()
        )?
    );
    assert_eq!(read(custom).await?, (false, Some(config)));
    assert_eq!(read(other).await?, (false, None));
    Ok(())
}

async fn dashboards_apply_creator_uniqueness_and_ownership() -> Result<()> {
    let database = TestDatabase::new().await?;
    let alice = database.register(&TestDatabase::key()?).await?;
    let bob = database.register(&TestDatabase::key()?).await?;
    let creator = alice.uuid;
    let alice_agent = Agent::User(UserAgent {
        uuid: creator,
        role: alice.role,
    });
    let bob_agent = Agent::User(UserAgent {
        uuid: bob.uuid,
        role: bob.role,
    });
    let dashboards = CreateDashboard(database.store.clone());
    let dashboard = dashboards.execute(&alice_agent, "dashboard".into()).await?;
    let duplicate = dashboards
        .execute(&alice_agent, dashboard.name.clone())
        .await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DashboardNameNotUnique)
    );
    let _shared_name = dashboards
        .execute(&bob_agent, dashboard.name.clone())
        .await?;
    database
        .store
        .update_dashboard(
            dashboard.uuid,
            creator,
            DashboardUpdate {
                name: dashboard.name.clone(),
                revision: dashboard.revision,
                time_range_seconds: dashboard.time_range_seconds,
                refresh_seconds: dashboard.refresh_seconds,
                tiles: vec![serde_json::from_value(serde_json::json!({
                    "uuid": Uuid::new_v4(),
                    "title": "Saved chart",
                    "type": "timeseries",
                    "x": -8, "y": 1, "w": 6, "h": 4,
                    "colors": {"start": "#008877", "end": "#33CCAA"},
                    "sources": [],
                }))?],
            },
        )
        .await?;
    sqlx::query(
        "INSERT INTO dashboard_panels (uuid, type, title, create_datetime, dashboard_uuid)
         VALUES ($1, 'bargauge', 'Legacy gauge', $2, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(Utc::now().naive_utc())
    .bind(dashboard.uuid)
    .execute(&database.sql)
    .await?;
    let list = ListDashboards(database.store.clone());
    for (offset, expected) in [(0, Some(dashboard.uuid)), (1, None)] {
        let page = list
            .execute(
                &alice_agent,
                DashboardFilter {
                    search: "DASH BOARD".into(),
                    order: SortOrder::Ascending,
                },
                PageRequest {
                    offset: Some(offset.into()),
                    limit: Some(1.into()),
                },
                10,
            )
            .await?;
        assert_eq!(page.total_count, 1);
        let ids: Vec<_> = page.items.iter().map(|item| item.dashboard.uuid).collect();
        assert_eq!(ids.as_slice(), expected.as_slice());
        if let Some(item) = page.items.first() {
            assert!(item.dashboard.tiles.is_empty());
            assert_eq!(
                serde_json::to_value(&item.preview)?,
                serde_json::json!([
                    {"type": "timeseries", "x": -8, "y": 1, "w": 6, "h": 4,
                        "colors": {"start": "#008877", "end": "#33CCAA"}},
                    {"type": "bargauge", "x": 2, "y": -1, "w": 4, "h": 3},
                ])
            );
        }
    }

    let read = ReadDashboard(database.store.clone());
    assert!(read.execute(&alice_agent, dashboard.uuid).await.is_ok());
    assert!(read.execute(&bob_agent, dashboard.uuid).await.is_err());
    Ok(())
}

async fn registration_quota_serializes_writes_and_owner_assignment_is_atomic() -> Result<()> {
    let database = TestDatabase::new().await?;
    let previous = database.register(&TestDatabase::key()?).await?;
    let assign = AssignInstanceOwner(database.store.clone());
    assert_eq!(assign.execute(previous.uuid).await?.role, UserRole::Owner);
    let failure = assign.execute(Uuid::new_v4()).await;
    assert!(
        matches!(failure, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UserNotFound)
    );
    assert_eq!(database.store.owner_uuid().await?, Some(previous.uuid));

    sqlx::query("UPDATE instance_settings SET pu_instance_user_max_count = 2")
        .execute(&database.sql)
        .await?;
    let first = TestDatabase::key()?;
    let second = TestDatabase::key()?;
    let (first, second) = tokio::join!(database.register(&first), database.register(&second));
    let (replacement, rejected) = match (first, second) {
        (Ok(account), Err(error)) | (Err(error), Ok(account)) => (account, error),
        _ => anyhow::bail!("Expected one registration at the persisted quota"),
    };
    assert!(
        matches!(rejected, ApplicationError::Fault(error) if error.code == ErrorCode::UserCountLimit)
    );
    assign.execute(replacement.uuid).await?;
    assert_eq!(database.store.owner_uuid().await?, Some(replacement.uuid));
    let previous_role: String = sqlx::query_scalar("SELECT role FROM users WHERE uuid = $1")
        .bind(previous.uuid)
        .fetch_one(&database.sql)
        .await?;
    assert_eq!(previous_role, UserRole::User.as_wire());
    Ok(())
}

struct NoAccountMenu;

impl RefreshAccountMenu for NoAccountMenu {
    fn schedule_refresh(&self, _: &UserProfile) {}
}

async fn account_access_protects_the_instance_owner() -> Result<()> {
    let database = TestDatabase::new().await?;
    let owner = database.register(&TestDatabase::key()?).await?;
    let admin = database.register(&TestDatabase::key()?).await?;
    let assign = AssignInstanceOwner(database.store.clone());
    assign.execute(owner.uuid).await?;
    let owner_agent = Agent::User(UserAgent {
        uuid: owner.uuid,
        role: UserRole::Owner,
    });
    let admin_agent = Agent::User(UserAgent {
        uuid: admin.uuid,
        role: UserRole::Admin,
    });
    let access = ChangeAccountAccess {
        store: database.store.clone(),
        menu: NoAccountMenu,
    };
    access
        .execute(&owner_agent, admin.uuid, AccessChange::GrantAdmin)
        .await?;
    for (actor, change) in [
        (&owner_agent, AccessChange::GrantAdmin),
        (&owner_agent, AccessChange::RevokeAdmin),
        (&owner_agent, AccessChange::Block),
        (&admin_agent, AccessChange::Block),
    ] {
        let result = access.execute(actor, owner.uuid, change).await;
        assert!(matches!(result, Err(ApplicationError::Fault(error))
            if error.code == ErrorCode::AccessRoleNotAllowed));
        assert!(
            database
                .store
                .set_access(owner.uuid, change)
                .await?
                .is_none()
        );
    }
    assert_eq!(database.store.owner_uuid().await?, Some(owner.uuid));

    let blocked = access
        .execute(&owner_agent, admin.uuid, AccessChange::Block)
        .await?;
    assert!(matches!(blocked.status, UserStatus::Blocked));
    assert!(assign.execute(admin.uuid).await.is_err());
    assert_eq!(database.store.owner_uuid().await?, Some(owner.uuid));
    access
        .execute(&owner_agent, admin.uuid, AccessChange::Unblock)
        .await?;
    sqlx::query("UPDATE users SET status = $1 WHERE uuid = $2")
        .bind(UserStatus::Blocked.as_wire())
        .bind(owner.uuid)
        .execute(&database.sql)
        .await?;
    let recovered = access
        .execute(&admin_agent, owner.uuid, AccessChange::Unblock)
        .await?;
    assert!(matches!(recovered.status, UserStatus::Active));
    assert_eq!(recovered.role, UserRole::Owner);
    Ok(())
}

async fn auth_challenges_and_telegram_codes_are_consumed_once() -> Result<()> {
    let database = TestDatabase::new().await?;
    let key = TestDatabase::key()?;
    let profile = database.register(&key).await?;
    let agent = Agent::User(UserAgent {
        uuid: profile.uuid,
        role: profile.role,
    });
    let pending = RedisChallenges::new(&database.redis)?;
    let tokens = JwtTokens::new(TestDatabase::SECRET)?;
    let issue_challenge = IssueLoginChallenge {
        accounts: database.store.clone(),
        tokens: tokens.clone(),
        pending: pending.clone(),
        domain: TestDatabase::DOMAIN.into(),
    };
    let challenge = issue_challenge
        .execute(&Agent::Bot, &profile.hash_public_key)
        .await?;
    let signature = STANDARD
        .encode(Signer::new_without_digest(&key)?.sign_oneshot_to_vec(challenge.as_bytes())?);
    let authentication = AuthenticateUser {
        accounts: database.store.clone(),
        tokens: tokens.clone(),
        pending,
        signature: Mldsa87,
        domain: TestDatabase::DOMAIN.into(),
    };
    let default_lifetime: i32 =
        sqlx::query_scalar("SELECT pu_instance_user_auth_token_expiration FROM instance_settings")
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(default_lifetime, MAX_USER_SESSION_SECONDS);
    sqlx::query("UPDATE instance_settings SET pu_instance_user_auth_token_expiration = 2678400")
        .execute(&database.sql)
        .await?;
    let earliest = Utc::now() + TimeDelta::seconds(i64::from(MAX_USER_SESSION_SECONDS) - 1);
    let (first, second) = tokio::join!(
        authentication.execute(&Agent::Bot, &challenge, &signature),
        authentication.execute(&Agent::Bot, &challenge, &signature),
    );
    let (issued, rejected) = match (first, second) {
        (Ok(token), Err(error)) | (Err(error), Ok(token)) => (token, error),
        _ => anyhow::bail!("Expected just one valid login"),
    };
    assert!(
        matches!(rejected, ApplicationError::Fault(error) if error.code == ErrorCode::AccessChallengeUsedOrExpired)
    );
    assert!(tokens.verify(&issued, earliest).is_ok());
    let latest = Utc::now() + TimeDelta::seconds(i64::from(MAX_USER_SESSION_SECONDS));
    assert!(matches!(tokens.verify(&issued, latest), Err(error)
        if error.code == ErrorCode::AccessTokenExpired));

    let challenge = issue_challenge
        .execute(&Agent::Bot, &profile.hash_public_key)
        .await?;
    let signature = STANDARD
        .encode(Signer::new_without_digest(&key)?.sign_oneshot_to_vec(challenge.as_bytes())?);
    database
        .store
        .set_access(profile.uuid, AccessChange::Block)
        .await?;
    let rejected = authentication
        .execute(&Agent::Bot, &challenge, &signature)
        .await;
    assert!(matches!(rejected, Err(ApplicationError::Fault(error))
        if error.code == ErrorCode::AccessAgentBlockedOrNotFound));
    database
        .store
        .set_access(profile.uuid, AccessChange::Unblock)
        .await?;

    sqlx::query("UPDATE instance_settings SET pu_ff_telegram_bot_enable = true, pu_telegram_bot_link = 'https://t.me/test_bot'")
        .execute(&database.sql).await?;
    let codes = RedisTelegramLinks::new(&database.redis)?;
    let verification = OfferTelegramVerification {
        runtime: database.store.clone(),
        codes: codes.clone(),
    }
    .execute(&agent)
    .await?;
    let verify = VerifyTelegramAccount {
        accounts: database.store.clone(),
        codes,
    };
    let verified = verify.execute("12345678", &verification.code).await?;
    assert_eq!(verified.telegram_chat_id.as_deref(), Some("12345678"));
    let repeated = verify.execute("12345679", &verification.code).await;
    assert!(
        matches!(repeated, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UserVerificationCodeNotFound)
    );
    assert_eq!(
        database
            .store
            .account_by_chat("12345678")
            .await?
            .context("Missing linked account")?
            .uuid,
        profile.uuid
    );
    Ok(())
}

async fn repository_snapshot_selects_releases_by_publication_and_confirms_reported_tags()
-> Result<()> {
    use crate::entities::devices::firmware::FirmwareTag;
    use crate::entities::telemetry::data_pipe::{DataPipeConfig, ValueType};
    use crate::use_cases::devices::firmware::update::{FirmwareRequestOrigin, FirmwareUpdateStore};
    use crate::use_cases::devices::unit::UnitCatalog;
    use crate::use_cases::devices::unit_management::{ListUnitTopics, new_topics};
    use crate::use_cases::pagination::Page;
    use crate::use_cases::repositories::TagFilter;
    use crate::use_cases::repositories::mutation::{
        RepositorySyncUpdate, RepositoryTagGroup, SyncClaim, SyncedTag,
    };

    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database.local_repo(user.uuid).await?;
    let now = Utc::now();
    let release = |tag_name: &str, hours: i64, asset_name: &str, url: &str| SyncedTag {
        tag_name: tag_name.into(),
        release_publish_datetime: Some(now + TimeDelta::hours(hours)),
        assets: Some(vec![FirmwareAsset {
            name: asset_name.into(),
            url: url.into(),
        }]),
    };
    let group = |branch: &str, unit_yml_file: &[u8], tags| RepositoryTagGroup {
        available_branches: vec![branch.into()],
        unit_yml_file: Some(unit_yml_file.to_vec()),
        tags,
    };
    let update = RepositorySyncUpdate {
        snapshot: RepositorySnapshot {
            branches: vec!["main".into(), "test".into()],
            tag_groups: vec![
                group(
                    "main",
                    b"fixture",
                    vec![
                        release("v2-rc", -3, "linux.zip", "https://example.test/rc.zip"),
                        release("v2", -2, "linux.zip", "https://example.test/stable.zip"),
                        release(
                            "v2-alias",
                            -2,
                            "linux.zip",
                            "https://example.test/alias.zip",
                        ),
                        release("future", 1, "linux.zip", "https://example.test/future.zip"),
                    ],
                ),
                group(
                    "test",
                    b"fixture",
                    vec![release(
                        "test/v3",
                        -1,
                        "linux.zip",
                        "https://example.test/side.zip",
                    )],
                ),
                group(
                    "main",
                    b"fixture",
                    vec![release("v3", -1, "arm.zip", "https://example.test/arm.zip")],
                ),
                group(
                    "main",
                    b"fixture",
                    vec![SyncedTag {
                        tag_name: "dev".into(),
                        release_publish_datetime: None,
                        assets: None,
                    }],
                ),
                RepositoryTagGroup {
                    available_branches: vec!["main".into()],
                    unit_yml_file: None,
                    tags: vec![release(
                        "invalid",
                        -1,
                        "linux.zip",
                        "https://example.test/invalid.zip",
                    )],
                },
            ],
        },
        search: None,
        latest_release: None,
        topics_by_tag: Default::default(),
    };
    let started = now.naive_utc();
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, started, started)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, started, Some(update), None)
        .await?;

    let selected = database
        .store
        .latest_release(repo, "main", "linux.zip")
        .await?
        .context("Latest published tag")?;
    assert_eq!(selected.tag_name, "v2");
    assert_eq!(selected.assets[0].url, "https://example.test/stable.zip");
    let listing = database
        .store
        .tags(
            repo,
            &TagFilter {
                branch: Some("main".into()),
                releases_only: false,
                search: "v2".into(),
            },
            Page {
                offset: 0,
                limit: 5,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(listing.total_count, 3);
    assert_eq!(listing.items[0].tag_name, "v2");
    let candidate = listing
        .items
        .iter()
        .find(|tag| tag.tag_name == "v2-rc")
        .unwrap();
    let pinned = database
        .store
        .tag(repo, candidate.uuid)
        .await?
        .context("Manually selected tag")?;
    assert_eq!(pinned.assets[0].url, "https://example.test/rc.zip");
    let catalogue = TagFilter {
        branch: Some("main".into()),
        releases_only: false,
        search: String::new(),
    };
    let all = database
        .store
        .tags(
            repo,
            &catalogue,
            Page {
                offset: 0,
                limit: 10,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(all.total_count, 6);
    assert!(
        all.items
            .iter()
            .any(|tag| tag.tag_name == "dev" && !tag.has_release)
    );
    assert!(!all.items.iter().any(|tag| tag.tag_name == "invalid"));
    let releases = database
        .store
        .tags(
            repo,
            &TagFilter {
                releases_only: true,
                ..catalogue
            },
            Page {
                offset: 10,
                limit: 1,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(releases.total_count, 4);
    assert!(releases.items.is_empty());
    assert!(
        database
            .store
            .latest_release(Uuid::new_v4(), "main", "linux.zip")
            .await?
            .is_none()
    );

    let unit = database
        .local_unit(user.uuid, repo, "pinned-unit", Visibility::Private)
        .await?;
    let reading = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 1)
        .await?;
    let removed = database
        .local_io(unit, "old_input", Direction::Input, Visibility::Private, 2)
        .await?;
    for (name, available) in [
        ("future", false),
        ("v3", false),
        ("dev", false),
        ("v2", true),
    ] {
        let entry = all
            .items
            .iter()
            .find(|tag| tag.tag_name == name)
            .context("Fixture tag")?;
        let tag = database
            .store
            .tag(repo, entry.uuid)
            .await?
            .context("Pinned tag")?;
        sqlx::query(
            "UPDATE units SET target_repository_tag_uuid = $2,
                target_firmware_asset = 'linux.zip' WHERE uuid = $1",
        )
        .bind(unit)
        .bind(tag.uuid)
        .execute(&database.sql)
        .await?;
        let configured = database.store.unit(unit).await?.context("Existing Unit")?;
        assert_eq!(configured.selected_repository_tag_uuid, Some(tag.uuid));
        assert_eq!(configured.selected_asset_available, available, "{name}");
        assert_eq!(
            database
                .store
                .start_firmware_request(
                    &configured,
                    &FirmwareTag::from(&tag),
                    started,
                    FirmwareRequestOrigin::Manual,
                )
                .await?,
            available,
            "{name}",
        );
    }
    for (tag, tag_uuid, status) in [
        ("v2-rc", candidate.uuid, "RequestSent"),
        ("v2", selected.uuid, "Success"),
    ] {
        database
            .store
            .update_unit_state(UnitState {
                unit_uuid: unit,
                json: &serde_json::json!({"pu_tag_version": tag}).to_string(),
                tag_name: tag,
                at: now,
                received_at: now,
                firmware_wait: TimeDelta::minutes(1),
            })
            .await?;
        let current = database.store.unit(unit).await?.context("Existing Unit")?;
        assert_eq!(current.current_repository_tag_uuid, Some(tag_uuid));
        assert_eq!(current.current_tag_name.as_deref(), Some(tag));
        assert_eq!(current.selected_repository_tag_uuid, Some(selected.uuid));
        assert_eq!(current.firmware_update_status.unwrap().as_wire(), status);
    }

    const MOVED_YAML: &str = "contract_version: v1\nsearch: {name: moved, type: sensor, description: New contract, platforms: [linux]}\ninput:\n  new_input: {type: int}\noutput:\n  reading: {type: int}\n";
    let documents = Arc::new(UnitManifestRepository::new()?);
    let moved = |yaml: &str| -> Result<RepositorySyncUpdate> {
        let manifest = documents.read(yaml.as_bytes())?;
        Ok(RepositorySyncUpdate {
            snapshot: RepositorySnapshot {
                branches: vec!["test".into()],
                tag_groups: vec![group(
                    "test",
                    yaml.as_bytes(),
                    vec![release(
                        "v2",
                        -2,
                        "linux.zip",
                        "https://example.test/replacement.zip",
                    )],
                )],
            },
            search: None,
            latest_release: None,
            topics_by_tag: [("v2".into(), new_topics(&manifest).into())].into(),
        })
    };
    let set_last_value = async |enabled| {
        sqlx::query("UPDATE instance_settings SET pu_datapipe_default_last_value_enable = $1")
            .bind(enabled)
            .execute(&database.sql)
            .await
    };
    let read_pipe = async |topic: &str| {
        sqlx::query_as::<_, (bool, Option<serde_json::Value>)>(
            "SELECT is_data_pipe_active, data_pipe_yml::jsonb FROM units_io
             WHERE unit_uuid = $1 AND topic_name = $2",
        )
        .bind(unit)
        .bind(topic)
        .fetch_one(&database.sql)
        .await
    };
    set_last_value(false).await?;
    let retag_at = started + TimeDelta::minutes(1);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, retag_at, retag_at)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, retag_at, Some(moved(MOVED_YAML)?), None)
        .await?;
    let updated = database
        .store
        .tag(repo, selected.uuid)
        .await?
        .context("Existing tag")?;
    assert_ne!(updated.revision, selected.revision);
    assert_eq!(updated.unit_yml_file, MOVED_YAML.as_bytes());
    assert_eq!(updated.available_branches, ["test"]);
    assert_eq!(
        updated.assets[0].url,
        "https://example.test/replacement.zip"
    );
    assert!(database.store.tag(repo, candidate.uuid).await?.is_none());
    let agent = Agent::User(UserAgent {
        uuid: user.uuid,
        role: UserRole::User,
    });
    let unit_topics = ListUnitTopics {
        store: database.store.clone(),
        selected: ReadSelectedManifest {
            tags: database.store.clone(),
            documents: documents.clone(),
        },
        domain: TestDatabase::DOMAIN.into(),
    };
    let topics = unit_topics.execute(&agent, unit).await?;
    assert_eq!(
        topics.output["reading"].topic,
        format!("{}/{reading}", TestDatabase::DOMAIN)
    );
    assert!(topics.input.contains_key("new_input"));
    assert!(!topics.input.contains_key("old_input"));
    assert_eq!(read_pipe("new_input").await?, (false, None));
    assert_eq!(
        read_pipe("state").await?,
        (
            true,
            Some(serde_json::to_value(DataPipeConfig::default_log_window())?)
        )
    );
    assert_eq!(
        read_pipe("update").await?,
        (
            true,
            Some(serde_json::to_value(DataPipeConfig::default_last_value())?)
        )
    );
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM units_io WHERE uuid = $1)")
            .bind(removed)
            .fetch_one(&database.sql)
            .await?
    );

    set_last_value(true).await?;
    let extended_at = retag_at + TimeDelta::seconds(30);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, extended_at, extended_at)
            .await?,
        SyncClaim::Started(_)
    ));
    let extended_yaml = format!("{MOVED_YAML}  new_output: {{type: float}}\n");
    database
        .store
        .finish_repository_sync(repo, extended_at, Some(moved(&extended_yaml)?), None)
        .await?;
    assert_eq!(read_pipe("new_input").await?, (false, None));
    assert_eq!(
        read_pipe("new_output").await?,
        (
            true,
            Some(serde_json::to_value(
                DataPipeConfig::default_last_value_for(ValueType::Number)
            )?)
        )
    );

    sqlx::query("UPDATE units SET firmware_update_status = 'RequestSent', last_firmware_update_datetime = $2 WHERE uuid = $1")
        .bind(unit).bind(retag_at).execute(&database.sql).await?;

    let new_snapshot = RepositorySyncUpdate {
        snapshot: RepositorySnapshot {
            branches: vec!["main".into()],
            tag_groups: Vec::new(),
        },
        search: None,
        latest_release: None,
        topics_by_tag: Default::default(),
    };
    let next = retag_at + TimeDelta::minutes(1);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, next, next)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, next, Some(new_snapshot), None)
        .await?;
    assert!(
        database
            .store
            .latest_release(repo, "main", "linux.zip")
            .await?
            .is_none()
    );
    let current = database.store.unit(unit).await?.unwrap();
    assert_eq!(current.target_repository_tag_uuid, None);
    assert_eq!(current.current_repository_tag_uuid, None);
    assert_eq!(current.selected_repository_tag_uuid, None);
    assert_eq!(current.target_firmware_asset, None);
    assert!(current.firmware_update_status.is_none());
    assert!(!current.selected_asset_available);
    assert!(database.store.tag(repo, selected.uuid).await?.is_none());
    assert!(
        matches!(unit_topics.execute(&agent, unit).await, Err(ApplicationError::Fault(fault))
        if fault.code == ErrorCode::GitRepoVersionMissing)
    );
    Ok(())
}

struct UnavailableGitHost;

struct VersionCatalogFixture;

impl GitHosting for VersionCatalogFixture {
    async fn validate_credentials(&self, _: GitPlatform, _: &str, _: &GitCredentials) -> bool {
        unreachable!("The fixture repository is public");
    }

    async fn snapshot(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        use crate::use_cases::repositories::mutation::{RepositoryTagGroup, SyncedTag};
        let now = Utc::now();
        let group = |name: &str, hours: Option<i64>, asset_count: usize, unit_yml_file| {
            RepositoryTagGroup {
                available_branches: vec!["main".into()],
                unit_yml_file,
                tags: vec![SyncedTag {
                    tag_name: name.into(),
                    release_publish_datetime: hours.map(|hours| now + TimeDelta::hours(hours)),
                    assets: hours.map(|_| {
                        (0..asset_count)
                            .map(|index| FirmwareAsset {
                                name: format!("program-{index}.zip"),
                                url: format!("https://example.test/{name}/{index}"),
                            })
                            .collect()
                    }),
                }],
            }
        };
        let manifest = |name: &str, additional_search_fields: &str| {
            Some(format!(
            "contract_version: v1\nsearch: {{name: {name}, type: sensor, description: Test firmware, platforms: [linux]{additional_search_fields}}}\n"
        ).into_bytes())
        };
        Ok(RepositorySnapshot {
            branches: vec!["main".into()],
            tag_groups: vec![
                group("v3-bad", Some(-1), 1, Some(b"not a manifest".to_vec())),
                group("v2-empty", Some(-2), 0, manifest("empty-release", "")),
                group("dev", None, 0, manifest("development", "")),
                group(
                    "v1-good",
                    Some(-3),
                    2,
                    manifest("published-firmware", ", execution_type: interpreted"),
                ),
                group("missing", None, 0, None),
            ],
        })
    }
}

async fn repository_catalog_versions_use_the_same_manifest_for_search_and_the_release_summary()
-> Result<()> {
    use crate::use_cases::pagination::Page;
    use crate::use_cases::repositories::mutation::SyncClaim;
    use crate::use_cases::repositories::{RepositoryCatalog, RepositoryFilter};

    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database.local_repo(user.uuid).await?;
    let refresh = RefreshRepository {
        store: database.store.clone(),
        platforms: VersionCatalogFixture,
        vault: EncryptedRepositoryVault::new(None),
        manifests: Arc::new(UnitManifestRepository::new()?),
        notifier: NoProcessor,
    };
    assert!(matches!(
        refresh.execute(repo, Some(user.uuid)).await?,
        RepoStatus::Updated
    ));
    sqlx::query(
        "UPDATE repo
         SET front_unit_yml_search = front_unit_yml_search || '{\"execution_type\": \"interpreted\"}'::jsonb
         WHERE uuid = $1",
    )
    .bind(repo)
    .execute(&database.sql)
    .await?;
    let filter = RepositoryFilter {
        uuids: vec![repo],
        creator_uuid: None,
        public: None,
        has_manifest: Some(true),
        search: "published-firmware".into(),
        creation: SortOrder::Descending,
        update: SortOrder::Descending,
        url: None,
        child_unit_count: None,
    };
    let page = database
        .store
        .list(
            &filter,
            Page {
                offset: 0,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(page.total_count, 1);
    let details = &page.items[0].repository;
    let release = details
        .latest_release
        .as_ref()
        .context("Repo release summary")?;
    assert_eq!(release.tag_name, "v1-good");
    assert_eq!(release.asset_count, 2);
    let search = details
        .front_unit_yml_search
        .as_ref()
        .context("Search metadata")?;
    assert_eq!(search.name, "published-firmware");
    assert_eq!(search.unit_type, "sensor");
    assert_eq!(search.platforms, ["linux"]);
    assert_eq!(search.description, "Test firmware");
    let details = database
        .store
        .find(repo)
        .await?
        .context("Repository details")?;
    assert_eq!(
        details.repository.front_unit_yml_search.unwrap().name,
        search.name
    );
    let now = Utc::now().naive_utc();
    let SyncClaim::Started(snapshot) = database.store.claim_repository_sync(repo, now, now).await?
    else {
        anyhow::bail!("The stored search metadata must not block synchronization");
    };
    assert_eq!(snapshot.front_unit_yml_search.unwrap().name, search.name);
    let other = RepositoryFilter {
        search: "development".into(),
        ..filter
    };
    let page = database
        .store
        .list(
            &other,
            Page {
                offset: 0,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(page.total_count, 0);
    assert!(page.items.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM repository_tags WHERE repo_uuid = $1")
            .bind(repo)
            .fetch_one(&database.sql)
            .await?,
        3
    );
    sqlx::query("UPDATE repo SET repository_url = $1 WHERE uuid = $2")
        .bind("https://github.com/w7a8n1y4a/first-alphabetically.git")
        .bind(repo)
        .execute(&database.sql)
        .await?;
    let popular = database.local_repo(user.uuid).await?;
    database
        .local_unit(user.uuid, popular, "repo-order-unit", Visibility::Public)
        .await?;
    let by_units = RepositoryFilter {
        uuids: vec![repo, popular],
        has_manifest: None,
        search: String::new(),
        child_unit_count: Some(SortOrder::Descending),
        ..other
    };
    for (offset, expected) in [(0, popular), (1, repo)] {
        let page = database
            .store
            .list(&by_units, Page { offset, limit: 1 })
            .await?;
        assert_eq!(page.total_count, 2);
        assert_eq!(page.items[0].repository.uuid, expected);
    }
    Ok(())
}

impl UnavailableGitHost {
    const TIMEOUT: &str = "External Git platform request timed out";
}

impl GitHosting for UnavailableGitHost {
    async fn validate_credentials(&self, _: GitPlatform, _: &str, _: &GitCredentials) -> bool {
        unreachable!("Public repository synchronization does not validate credentials");
    }

    async fn snapshot(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        Err(Fault::git_platform_invalid(ErrorCode::GitPlatformTimeout, Self::TIMEOUT).into())
    }
}

async fn repository_sync_failure_persists_the_error_and_terminal_notice() -> Result<()> {
    const URL: &str = "https://git.pepemoss.com/pepe/pepeunit/units/gitlab_unit_pub_test.git";
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database
        .store
        .insert_repository(
            NewRepository {
                uuid: Uuid::new_v4(),
                creator: user.uuid,
                platform: GitPlatform::Gitlab,
                url: URL.into(),
                public: true,
                credentials: None,
                at: Utc::now().naive_utc(),
            },
            PngIcons.generate(URL.into()).await?,
        )
        .await?
        .context("Insert the firmware repository")?;
    sqlx::query("UPDATE repo SET branches = ARRAY['main'] WHERE uuid = $1")
        .bind(repo.uuid)
        .execute(&database.sql)
        .await?;
    let tag_uuid = database
        .repository_tag(
            repo.uuid,
            "v2",
            "retained manifest",
            &[FirmwareAsset {
                name: "linux".into(),
                url: "https://example.test/v2/linux".into(),
            }],
        )
        .await?;
    let refresh = RefreshRepository {
        store: database.store.clone(),
        platforms: UnavailableGitHost,
        vault: EncryptedRepositoryVault::new(None),
        manifests: Arc::new(UnitManifestRepository::new()?),
        notifier: NoProcessor,
    };
    let kind = OperationKind::UpdateRepo;
    let task = CreateOperation(database.store.clone())
        .execute(user.uuid, kind)
        .await?;
    let outcome = refresh
        .run_job(RepositoryJob::One {
            uuid: repo.uuid,
            requester: Some(user.uuid),
        })
        .await;
    assert!(matches!(
        &outcome,
        Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoSyncFailed
    ));
    FinishOperation(database.store.clone())
        .execute(task, outcome)
        .await?;

    let (status, error): (String, String) =
        sqlx::query_as("SELECT sync_status, sync_error FROM repo WHERE uuid = $1")
            .bind(repo.uuid)
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(status, RepoStatus::Error.as_wire());
    assert!(error.contains(UnavailableGitHost::TIMEOUT));
    let agent = Agent::User(UserAgent {
        uuid: user.uuid,
        role: UserRole::User,
    });
    let details = ReadRepository(database.store.clone())
        .execute(&agent, repo.uuid)
        .await?;
    assert_eq!(details.repository.branches, ["main"]);
    let assets = ListFirmwareAssets(database.store.clone())
        .execute(&agent, repo.uuid, "main", Some(tag_uuid))
        .await?;
    assert_eq!(assets, ["linux"]);
    let saved = database
        .store
        .tag(repo.uuid, tag_uuid)
        .await?
        .context("Existing tag")?;
    assert_eq!(saved.unit_yml_file, b"retained manifest");
    assert_eq!(saved.assets[0].url, "https://example.test/v2/linux");
    let notice: String = sqlx::query_scalar(
        "SELECT data->>'result' FROM notifications
         WHERE user_uuid = $1 AND type = $2 AND data->>'status' = $3",
    )
    .bind(user.uuid)
    .bind(kind.as_wire())
    .bind(OperationStatus::Error.as_wire())
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(notice, error);
    Ok(())
}

struct NoTelegram;

impl TelegramAlerts for NoTelegram {
    async fn enqueue(&self, _: String, _: TelegramAlertText) {
        panic!("No Telegram delivery is expected with an unlinked account");
    }
}

async fn retired_operation_notices_do_not_break_firmware_history() -> Result<()> {
    use crate::use_cases::notifications::{
        ListNotifications, MarkAllNotificationsRead, NotificationFilter, ReadNotification,
    };

    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let agent = Agent::User(UserAgent {
        uuid: user.uuid,
        role: UserRole::User,
    });
    let fleet = OperationKind::UpdateAllUnitsFirmware.as_wire();
    let retired = "RetiredOperation";
    let legacy = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO notifications(uuid, create_datetime, type, data, user_uuid, is_read, is_processed, small_text, table_text)
         VALUES ($1, now(), $2, '{}', $3, false, true, 'old', 'old'),
                (gen_random_uuid(), now() - interval '1 minute', $4, '{}', $3, false, true, 'fleet', 'fleet')",
    )
    .bind(legacy)
    .bind(retired)
    .bind(user.uuid)
    .bind(fleet)
    .execute(&database.sql)
    .await?;
    let page = ListNotifications(database.store.clone())
        .execute(
            &agent,
            NotificationFilter {
                is_read: None,
                kinds: vec![retired.into(), fleet.into()],
            },
            PageRequest {
                offset: None,
                limit: Some(1.into()),
            },
            10,
        )
        .await?;
    assert_eq!(page.total_count, 1);
    assert_eq!(page.items[0].kind.as_wire(), fleet);
    assert!(matches!(
        ReadNotification(database.store.clone()).execute(&agent, legacy).await,
        Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::NotificationNotFound
    ));
    assert_eq!(
        MarkAllNotificationsRead(database.store.clone())
            .execute(&agent)
            .await?,
        1
    );
    let read: bool = sqlx::query_scalar("SELECT is_read FROM notifications WHERE uuid=$1")
        .bind(legacy)
        .fetch_one(&database.sql)
        .await?;
    assert!(!read);
    Ok(())
}

async fn export_delivery_sends_only_one_complete_key_to_the_linked_chat() -> Result<()> {
    #[derive(Default)]
    struct Chat(std::sync::Mutex<Vec<(String, String)>>);

    impl TelegramAlerts for Chat {
        async fn enqueue(&self, chat: String, text: TelegramAlertText) {
            self.0.lock().unwrap().push((chat, text.render(48)));
        }
    }

    let db = TestDatabase::new().await?;
    let user = db.register(&TestDatabase::key()?).await?;
    sqlx::query("UPDATE users SET telegram_chat_id='12345' WHERE uuid=$1")
        .bind(user.uuid)
        .execute(&db.sql)
        .await?;
    let delivery = DeliverPendingNotifications {
        store: db.store.clone(),
        renderer: RenderNotification,
        publisher: RedisNotifications::new(&db.redis)?,
        telegram: Chat::default(),
    };
    let start = CreateOperation(db.store.clone());
    let finish = crate::use_cases::account_migration::FinishTransfer(db.store.clone());
    let task = start
        .execute(user.uuid, OperationKind::ExportAccount)
        .await?;
    let key = "1234abcd".repeat(8);
    finish.execute(task, Ok(key.clone())).await?;
    delivery.execute().await?;
    delivery.execute().await?;
    assert_eq!(
        *delivery.telegram.0.lock().unwrap(),
        vec![(
            "12345".into(),
            format!("ExportAccount: Success: Key: <code>{key}</code>")
        )]
    );
    let failed = start
        .execute(user.uuid, OperationKind::ExportAccount)
        .await?;
    finish
        .execute(failed, Err("Download interrupted".into()))
        .await?;
    delivery.execute().await?;
    {
        let messages = delivery.telegram.0.lock().unwrap();
        assert_eq!(messages.len(), 2);
        assert!(messages[1].1.contains("Download interrupted"));
        assert!(!messages[1].1.contains(&key));
    }
    sqlx::query(
        "UPDATE notification_settings SET is_telegram_alert_enable=false WHERE user_uuid=$1",
    )
    .bind(user.uuid)
    .execute(&db.sql)
    .await?;
    sqlx::query("UPDATE users SET language='ru' WHERE uuid=$1")
        .bind(user.uuid)
        .execute(&db.sql)
        .await?;
    let muted = start
        .execute(user.uuid, OperationKind::ExportAccount)
        .await?;
    finish.execute(muted, Ok(key.clone())).await?;
    delivery.execute().await?;
    assert_eq!(delivery.telegram.0.lock().unwrap().len(), 2);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notifications WHERE user_uuid=$1 AND is_processed AND table_text LIKE '%' || $2 || '%'")
        .bind(user.uuid).bind(&key).fetch_one(&db.sql).await?;
    assert_eq!(count, 2);
    let reports: Vec<String> = sqlx::query_scalar(
        "SELECT table_text FROM notifications WHERE user_uuid=$1 AND data->>'status'='Success' ORDER BY create_datetime")
        .bind(user.uuid).fetch_all(&db.sql).await?;
    assert_eq!(reports.len(), 2);
    assert!(reports[0].contains("Result"));
    assert!(reports[1].contains("Результат"));
    let previous_key = "deadbeef".repeat(8);
    sqlx::query(
        "INSERT INTO notifications(uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
         SELECT gen_random_uuid(), now(), 'ExportAccount', data, $1, false, false
         FROM (VALUES (jsonb_build_object('status', 'Running')),
                      (jsonb_build_object('key', $2::text)),
                      (jsonb_build_object('status', 'Success'))) AS pending(data)",
    )
    .bind(user.uuid).bind(&previous_key).execute(&db.sql).await?;
    delivery.execute().await?;
    let visible: Vec<String> = sqlx::query_scalar(
        "SELECT table_text FROM notifications WHERE is_processed AND table_text IS NOT NULL AND NOT data ? 'result'")
        .fetch_all(&db.sql).await?;
    assert_eq!(visible.len(), 1);
    assert!(visible[0].contains(&previous_key));
    assert_eq!(delivery.telegram.0.lock().unwrap().len(), 2);
    Ok(())
}

async fn pending_notifications_skip_locked_rows_and_keep_terminal_reports() -> Result<()> {
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let start = CreateOperation(database.store.clone());
    let task = start
        .execute(user.uuid, OperationKind::IntegrationTests)
        .await?;
    let running: (String, i64) = sqlx::query_as(
        "SELECT status, (SELECT count(*) FROM notifications) FROM operation_tasks WHERE uuid=$1",
    )
    .bind(task)
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(running, ("Running".into(), 0));
    let output = "API E2E output used by the instance Owner\n".repeat(256);
    FinishOperation(database.store.clone())
        .execute(task, Ok(output.clone()))
        .await?;
    let another = start.execute(user.uuid, OperationKind::UpdateRepo).await?;
    database
        .store
        .finish_operation(
            another,
            Err("Failed to sync".into()),
            Utc::now().naive_utc(),
        )
        .await?;
    let mut lock = database.sql.begin().await?;
    let blocked: Uuid =
        sqlx::query_scalar("SELECT uuid FROM notifications WHERE data->>'status' = $1 FOR UPDATE")
            .bind(OperationStatus::Success.as_wire())
            .fetch_one(&mut *lock)
            .await?;
    let feed = RedisNotifications::new(&database.redis)?;
    let mut subscription = feed.subscribe(user.uuid, Duration::from_secs(5)).await?;
    let delivery = DeliverPendingNotifications {
        store: database.store.clone(),
        renderer: RenderNotification,
        publisher: feed,
        telegram: NoTelegram,
    };
    tokio::time::timeout(Duration::from_secs(2), delivery.execute()).await??;
    let initial = subscription
        .next()
        .await?
        .context("Missing failed operation notification")?;
    assert!(initial.table_text.contains("Error"));
    assert!(initial.table_text.contains("Failed to sync"));
    assert_ne!(initial.uuid, blocked);
    lock.rollback().await?;
    delivery.execute().await?;
    let finished = subscription
        .next()
        .await?
        .context("Missing completed operation notification")?;
    assert_eq!(finished.uuid, blocked);
    assert!(
        finished
            .big_text
            .context("Missing the full notification body")?
            .contains(&output)
    );
    let reboot = start
        .execute(user.uuid, OperationKind::RebootInstance)
        .await?;
    let restart = RecordInstanceStarted(database.store.clone());
    restart.execute().await?;
    restart.execute().await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notifications WHERE type = $1 AND data->>'status' = $2",
    )
    .bind(OperationKind::RebootInstance.as_wire())
    .bind(OperationStatus::Success.as_wire())
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(count, 1);
    let status: String = sqlx::query_scalar("SELECT status FROM operation_tasks WHERE uuid = $1")
        .bind(reboot)
        .fetch_one(&database.sql)
        .await?;
    assert_eq!(status, OperationStatus::Success.as_wire());

    let before = Utc::now().naive_utc() - TimeDelta::days(91);
    let alert = ActivityNotice::DataPipeAlert.as_wire();
    sqlx::query("INSERT INTO notifications (uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
                 SELECT gen_random_uuid(), $1, $2, '{}'::json, $3, false, false FROM generate_series(1, 1001)")
        .bind(before).bind(alert).bind(user.uuid).execute(&database.sql).await?;
    let old = database
        .store
        .start_operation(user.uuid, OperationKind::UpdateRepo, before)
        .await?;
    database
        .store
        .finish_operation(old, Ok("Synced".into()), before)
        .await?;
    assert_eq!(
        DeleteExpiredDataPipeAlerts(database.store.clone())
            .execute()
            .await?,
        1001
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM notifications WHERE create_datetime <= $1")
            .bind(before)
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(count, 1);
    Ok(())
}

async fn enabling_default_last_value_fills_empty_pipes_without_replacing_configs() -> Result<()> {
    use crate::entities::telemetry::data_pipe::{DataPipeConfig, ValueType};

    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let owner = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::Owner,
    });
    let change = ChangeInstanceSettings {
        store: database.store.clone(),
        documents: SettingsDocuments::new()?,
        notifier: NoProcessor,
    };
    let flag = |enabled: bool| {
        InstanceSettingsChanges(
            [(
                "pu_datapipe_default_last_value_enable".into(),
                enabled.into(),
            )]
            .into_iter()
            .collect(),
        )
    };
    change.execute(&owner, flag(false)).await?;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "pipe-defaults", Visibility::Private)
        .await?;
    database
        .repository_tag(
            repo,
            "fixture",
            "contract_version: v1
search: {name: fixture, type: sensor, description: Test Unit, platforms: [linux]}
input:
  title: {type: string, max_bytes: 1024}
output:
  count: {type: int}
  kept: {type: int}
  paused: {type: string, max_bytes: 1024}
  snapshot: {type: object, extra: true}
  bytes: {type: bytes, max_bytes: 1024}
",
            &[],
        )
        .await?;

    let mut ids = Vec::new();
    for (name, direction) in [
        ("title", Direction::Input),
        ("count", Direction::Output),
        ("kept", Direction::Output),
        ("paused", Direction::Output),
        ("snapshot", Direction::Output),
        ("bytes", Direction::Output),
        ("state", Direction::Output),
        ("log", Direction::Output),
        ("reset", Direction::Input),
    ] {
        ids.push(
            database
                .local_io(unit, name, direction, Visibility::Private, 1)
                .await?,
        );
    }
    let [
        title,
        count,
        kept,
        paused,
        snapshot,
        bytes,
        state,
        log,
        reset,
    ]: [Uuid; 9] = ids.try_into().expect("Default DataPipe fixtures");
    let configured = serde_json::to_string(&DataPipeConfig::default_log_window())?;
    for (io, active) in [(kept, true), (paused, false)] {
        sqlx::query(
            "UPDATE units_io SET is_data_pipe_active = $2, data_pipe_yml = $3 WHERE uuid = $1",
        )
        .bind(io)
        .bind(active)
        .bind(&configured)
        .execute(&database.sql)
        .await?;
    }
    let sql = &database.sql;
    let read = move |uuid| async move {
        sqlx::query_as::<_, (bool, Option<String>)>(
            "SELECT is_data_pipe_active, data_pipe_yml FROM units_io WHERE uuid = $1",
        )
        .bind(uuid)
        .fetch_one(sql)
        .await
    };
    assert_eq!(read(title).await?, (false, None));
    assert_eq!(read(count).await?, (false, None));
    change.execute(&owner, flag(true)).await?;

    for (io, config) in [
        (
            title,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, Some(1024)),
        ),
        (
            snapshot,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, None),
        ),
        (
            bytes,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, Some(1368)),
        ),
        (
            count,
            DataPipeConfig::default_last_value_for(ValueType::Number),
        ),
        (state, DataPipeConfig::default_log_window()),
        (log, DataPipeConfig::default_log_window()),
        (
            reset,
            DataPipeConfig::default_last_value_for(ValueType::Text),
        ),
    ] {
        assert_eq!(
            read(io).await?,
            (true, Some(serde_json::to_string(&config)?))
        );
    }
    assert_eq!(read(kept).await?, (true, Some(configured.clone())));
    assert_eq!(read(paused).await?, (false, Some(configured)));
    let title_before = read(title).await?;
    change.execute(&owner, flag(false)).await?;
    assert_eq!(read(title).await?, title_before);
    change.execute(&owner, flag(true)).await?;
    assert_eq!(read(title).await?, title_before);
    Ok(())
}

async fn stores_network_interfaces_for_the_next_resource_collection() -> Result<()> {
    const FIELD: &str = "pu_instance_network_interfaces";
    let database = TestDatabase::new().await?;
    let owner = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let change = ChangeInstanceSettings {
        store: database.store.clone(),
        documents: SettingsDocuments::new()?,
        notifier: NoProcessor,
    };
    let interfaces = |value: &str| {
        InstanceSettingsChanges(
            [(FIELD.into(), serde_json::Value::from(value))]
                .into_iter()
                .collect(),
        )
    };
    assert!(
        database
            .store
            .resource_quotas()
            .await?
            .network_interfaces
            .is_empty()
    );

    let updated = change.execute(&owner, interfaces("ens3, vlan10 ")).await?;
    assert_eq!(serde_json::to_value(updated)?[FIELD], "ens3,vlan10");
    assert_eq!(
        database.store.resource_quotas().await?.network_interfaces,
        ["ens3", "vlan10"]
    );

    let error = change
        .execute(&owner, interfaces("ens3, /etc"))
        .await
        .err()
        .context("Invalid interface names must be rejected")?;
    assert_eq!(
        error.error_code(),
        Some(ErrorCode::InstanceSettingsInvalid.number())
    );
    assert_eq!(
        database.store.resource_quotas().await?.network_interfaces,
        ["ens3", "vlan10"]
    );

    change.execute(&owner, interfaces("")).await?;
    assert!(
        database
            .store
            .resource_quotas()
            .await?
            .network_interfaces
            .is_empty()
    );
    Ok(())
}

cases! {
    async api_e2e_cleanup_removes_previous_run_data_and_preserves_ordinary_resources,
    async unit_io_lists_metadata_and_filters_linked_inputs_before_paginating,
    async unit_removal_rolls_back_after_history_failure_and_can_be_retried,
    async unit_io_settings_lock_parent_and_require_creator,
    async links_can_exceed_ten_connections_and_concurrent_duplicates_still_fail,
    async unit_metadata_is_searchable_and_status_filters_are_creator_only,
    async scheduled_reports_are_delivered_once_per_recipient_and_slot,
    async peer_management_filters_blocked_peers_before_counting_and_paging,
    async counts_successfully_collected_peer_versions_without_the_local_address,
    async stores_only_the_latest_observation_for_each_retained_utc_day,
    async stores_hourly_device_counts_from_recently_successful_trusted_peers,
    async postgres_migrations_initialize_roll_back_and_recreate_the_schema,
    async enabling_default_last_value_fills_empty_pipes_without_replacing_configs,
    async stores_network_interfaces_for_the_next_resource_collection,
    async log_datapipe_migration_enables_missing_configs_and_preserves_custom_pipes,
    async dashboards_apply_creator_uniqueness_and_ownership,
    async registration_quota_serializes_writes_and_owner_assignment_is_atomic,
    async account_access_protects_the_instance_owner,
    async auth_challenges_and_telegram_codes_are_consumed_once,
    async repository_snapshot_selects_releases_by_publication_and_confirms_reported_tags,
    async repository_catalog_versions_use_the_same_manifest_for_search_and_the_release_summary,
    async repository_sync_failure_persists_the_error_and_terminal_notice,
    async retired_operation_notices_do_not_break_firmware_history,
    async export_delivery_sends_only_one_complete_key_to_the_linked_chat,
    async pending_notifications_skip_locked_rows_and_keep_terminal_reports,
}
