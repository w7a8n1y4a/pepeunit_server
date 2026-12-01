use std::{env, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use openssl::{
    pkey::{KeyType, PKey, Private},
    rand::rand_bytes,
    sign::Signer,
};
use pepeunit::entities::{
    dashboards::{PanelType, PanelUnitIoOptions},
    devices::topics::Visibility,
    identity::permissions::PermissionEntity,
    identity::{Agent, UserAgent, UserRole, accounts::UserProfile},
    notifications::{ActivityNotice, activity::BackendErrorGroup},
    operations::{OperationKind, OperationStatus},
    repositories::{GitCredentials, GitPlatform, RepoStatus, Repository},
    shared::error_code::ErrorCode,
};
use pepeunit::interface_adapters::{
    inbound::presentation::notifications::RenderNotification,
    outbound::{
        documents::{images::PngIcons, unit_manifest::UnitManifestRepository},
        git::GitWorktrees,
        grafana::{GrafanaApi, GrafanaEnvironment},
        postgres::PostgresStore,
        redis::{
            RedisChallenges, RedisTelegramLinks, grafana::RedisGrafanaAccess,
            notifications::RedisNotifications,
        },
        security::{
            jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, signatures::Mldsa87,
        },
    },
};
use pepeunit::use_cases::{
    dashboards::{
        AttachPanelUnitIo,
        management::{
            CreateDashboard, CreateDashboardPanel, LinkPanelUnitIo, NewDashboardPanel,
            ReadDashboardPanels, UnlinkPanelUnitIo,
        },
    },
    devices::unit_list::{IncludedIo, ListUnits, UnitListFilter},
    errors::{ApplicationError, Fault},
    identity::{
        OwnerAccount,
        accounts::AssignInstanceOwner,
        grafana::{IssueGrafanaTicket, RedeemGrafanaTicket},
        icons::IconImages,
        login::{AuthenticateUser, IssueLoginChallenge},
        permissions::{GrantRequest, GrantResourcePermission, RevokeResourcePermission},
        registration::RegisterUser,
        telegram::{OfferTelegramVerification, TelegramAccounts, VerifyTelegramAccount},
    },
    instances::PublicationStore,
    notifications::{
        NotificationCursor, NotificationStream,
        delivery::{DeleteExpiredDataPipeAlerts, DeliverPendingNotifications, TelegramAlerts},
        reports::{BackendErrorLogs, GenerateScheduledNotifications, UnitErrorLogs},
    },
    operations::{
        CreateOperation, FinishOperation, OperationJournal, restart::RecordInstanceStarted,
    },
    pagination::{PageRequest, SortOrder},
    repositories::mutation::{
        GitHosting, NewRepository, RefreshRepository, ReleaseAssets, RepositoryJob,
        RepositoryMutations,
    },
};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::process::Command;
use url::Url;
use uuid::Uuid;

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
        sqlx::query("UPDATE instance_settings SET pu_ff_grafana_integration_enable = false")
            .execute(&database.sql)
            .await?;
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
        let migrated = Command::new(env!("CARGO_BIN_EXE_pepeunit"))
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
            grafana: GrafanaApi::new(
                GrafanaEnvironment {
                    url: String::new(),
                    datasource: String::new(),
                    health: String::new(),
                    admin: String::new(),
                    password: String::new(),
                },
                self.store.clone(),
            ),
        };
        let public = key.raw_public_key().context("Export the test public key")?;
        enrollment
            .execute(&Agent::Bot, &STANDARD.encode(public))
            .await
    }

    async fn local_repo(&self, creator: Uuid) -> Result<Uuid> {
        let repo = Uuid::new_v4();
        sqlx::query("INSERT INTO repo (uuid, icon_uuid, platform, repository_url, is_public_repository,
                     local_repository_size, is_have_front_unit_yml, create_datetime, last_update_datetime, creator_uuid)
                     VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), 'Github', $3,
                     true, 0, false, now(), now(), $2)")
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
        let unit = Uuid::new_v4();
        sqlx::query("INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                     is_auto_update_unit, is_compilable_unit, is_only_tag_update, target_branch, last_update_datetime, creator_uuid, repo_uuid)
                     VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), $3, $4, now(),
                     true, false, false, 'main', now(), $2, $5)")
            .bind(unit).bind(creator).bind(visibility.as_wire()).bind(name).bind(repo)
            .execute(&self.sql).await?;
        Ok(unit)
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn unit_visibility_and_explicit_grants_filter_the_count_before_pagination() -> Result<()> {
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

    let grant = |agent_uuid| GrantRequest {
        agent_uuid,
        agent_type: PermissionEntity::User,
        resource_uuid: granted,
        resource_type: PermissionEntity::Unit,
    };
    let permissions = GrantResourcePermission(database.store.clone());
    assert!(matches!(permissions.execute(&owner, grant(viewer)).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::AccessNotCreator));
    assert!(
        matches!(permissions.execute(&creator_agent, grant(creator)).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::PermissionExists)
    );
    let revoke = RevokeResourcePermission(database.store.clone());
    assert!(
        matches!(revoke.execute(&creator_agent, creator, granted).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::PermissionNotFound)
    );
    permissions.execute(&creator_agent, grant(viewer)).await?;

    let list = ListUnits {
        units: database.store.clone(),
        reserved_inputs: Arc::from([]),
    };
    let filter = || UnitListFilter {
        uuids: vec![hidden, visible, internal, granted],
        creator: None,
        repo: Some(repo),
        auto_update: None,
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
    for (agent, expected) in [
        (&Agent::Bot, vec![visible]),
        (&owner, vec![visible, internal, granted]),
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
    revoke.execute(&owner, viewer, granted).await?;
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
    assert_eq!(page.total_count, 2);
    let metrics = database.store.public_metrics().await?;
    assert_eq!(
        (metrics.user_count, metrics.repo_count, metrics.unit_count),
        (2, 1, 1)
    );
    Ok(())
}

struct ReportLogs;

impl BackendErrorLogs for ReportLogs {
    async fn error_groups(&self, _: usize) -> Result<Vec<BackendErrorGroup>> {
        Ok(vec![])
    }
}

impl UnitErrorLogs for ReportLogs {
    async fn unit_error_counts(
        &self,
        units: &[Uuid],
        _: DateTime<Utc>,
        _: DateTime<Utc>,
    ) -> Result<std::collections::HashMap<Uuid, i64>> {
        Ok(units.iter().map(|unit| (*unit, 3)).collect())
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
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
    database
        .local_unit(user, repo, "sensor", Visibility::Private)
        .await?;

    let reports = GenerateScheduledNotifications {
        store: database.store.clone(),
        backend_logs: ReportLogs,
        unit_logs: ReportLogs,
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
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].0, rows[0].1.as_str()),
        (admin, ActivityNotice::InstanceDailyState.as_wire())
    );
    assert_eq!(
        (rows[1].0, rows[1].1.as_str()),
        (user, ActivityNotice::UnitDailySummary.as_wire())
    );
    assert_eq!(rows[1].2["units"][0]["unit_name"], "sensor");
    assert_eq!(rows[1].2["units"][0]["error_count"], 3);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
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
    let (hash, interval): (String, i32) = sqlx::query_as(
        "SELECT image_hash, pu_datapipe_buffer_flush_interval FROM icons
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

#[tokio::test]
#[ignore = "requires disposable PostgreSQL and ClickHouse"]
async fn dashboards_apply_creator_uniqueness_and_the_persisted_panel_limit() -> Result<()> {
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
    sqlx::query(
        "UPDATE instance_settings SET pu_ff_grafana_integration_enable = true,
        pu_datapipe_limit_unit_io_per_one_panel = 1",
    )
    .execute(&database.sql)
    .await?;
    let dashboards = CreateDashboard(database.store.clone());
    let dashboard = dashboards.execute(&alice_agent, "dashboard".into()).await?;
    let duplicate = dashboards
        .execute(&alice_agent, dashboard.name.clone())
        .await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::GrafanaNameNotUnique)
    );
    let another = dashboards.execute(&alice_agent, "other".into()).await?;
    let shared_name = dashboards
        .execute(&bob_agent, dashboard.name.clone())
        .await?;
    let panels = CreateDashboardPanel(database.store.clone());
    let new_panel = |dashboard_uuid| NewDashboardPanel {
        dashboard_uuid,
        title: "sensor".into(),
        kind: PanelType::TimeSeries,
    };
    let panel = panels
        .execute(&alice_agent, new_panel(dashboard.uuid))
        .await?
        .panel;
    let duplicate = panels.execute(&alice_agent, new_panel(another.uuid)).await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::GrafanaTitleNotUnique)
    );
    let shared_title = panels
        .execute(&bob_agent, new_panel(shared_name.uuid))
        .await?;
    assert_eq!(shared_title.panel.creator_uuid, Some(bob.uuid));

    let (repo, unit, first, second) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    let mut transaction = database.sql.begin().await?;
    sqlx::query("INSERT INTO repo (uuid, icon_uuid, platform, repository_url, is_public_repository,
                 local_repository_size, is_have_front_unit_yml, create_datetime, last_update_datetime, creator_uuid)
                 VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), 'Github', $3,
                 true, 0, false, now(), now(), $2)")
        .bind(repo).bind(creator).bind("https://github.com/w7a8n1y4a/github_unit_pub_test.git")
        .execute(&mut *transaction).await?;
    sqlx::query("INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                 is_auto_update_unit, is_compilable_unit, is_only_tag_update, target_branch, last_update_datetime, creator_uuid, repo_uuid)
                 VALUES ($1, (SELECT icon_uuid FROM users WHERE uuid = $2), 'Private', 'controller', now(),
                 true, false, false, 'main', now(), $2, $3)")
        .bind(unit).bind(creator).bind(repo).execute(&mut *transaction).await?;
    for (io, name) in [(first, "first"), (second, "second")] {
        sqlx::query("INSERT INTO units_io (uuid, type, topic_name, is_data_pipe_active,
                     visibility_level, is_rewritable_input, max_connections, create_datetime,
                     last_update_datetime, data_pipe_status, creator_uuid, unit_uuid)
                     VALUES ($1, 'Output', $2, false, 'Private', false, 1, now(), now(), 'Inactive', $3, $4)")
            .bind(io).bind(name).bind(creator).bind(unit).execute(&mut *transaction).await?;
    }
    transaction.commit().await?;

    let link = LinkPanelUnitIo(database.store.clone());
    let attachment = |unit_io_uuid| AttachPanelUnitIo {
        unit_io_uuid,
        panel_uuid: panel.uuid,
        options: PanelUnitIoOptions {
            is_last_data: false,
            is_forced_to_json: false,
        },
    };
    link.execute(&alice_agent, attachment(first)).await?;
    let over_limit = link.execute(&alice_agent, attachment(second)).await;
    assert!(
        matches!(over_limit, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::GrafanaPanelUnitIoLimit)
    );
    let read = ReadDashboardPanels(database.store.clone());
    let views = read.execute(&alice_agent, dashboard.uuid).await?;
    assert_eq!(views.len(), 1);
    assert_eq!(
        views[0]
            .unit_ios
            .iter()
            .map(|entry| entry.unit_io.uuid)
            .collect::<Vec<_>>(),
        [first]
    );
    UnlinkPanelUnitIo(database.store.clone())
        .execute(&alice_agent, first, panel.uuid)
        .await?;
    assert!(
        read.execute(&alice_agent, dashboard.uuid).await?[0]
            .unit_ios
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL, Redis and ClickHouse"]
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

#[tokio::test]
#[ignore = "requires disposable PostgreSQL, Redis and ClickHouse"]
async fn auth_challenges_grafana_tickets_and_telegram_codes_are_consumed_once() -> Result<()> {
    let database = TestDatabase::new().await?;
    let key = TestDatabase::key()?;
    let profile = database.register(&key).await?;
    let agent = Agent::User(UserAgent {
        uuid: profile.uuid,
        role: profile.role,
    });
    let pending = RedisChallenges::new(&database.redis)?;
    let tokens = JwtTokens::new(TestDatabase::SECRET)?;
    let challenge = IssueLoginChallenge {
        accounts: database.store.clone(),
        tokens: tokens.clone(),
        pending: pending.clone(),
        domain: TestDatabase::DOMAIN.into(),
    }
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
    let (first, second) = tokio::join!(
        authentication.execute(&Agent::Bot, &challenge, &signature),
        authentication.execute(&Agent::Bot, &challenge, &signature),
    );
    let rejected = match (first, second) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => error,
        _ => anyhow::bail!("Expected just one valid login"),
    };
    assert!(
        matches!(rejected, ApplicationError::Fault(error) if error.code == ErrorCode::AccessChallengeUsedOrExpired)
    );

    sqlx::query("UPDATE instance_settings SET pu_ff_grafana_integration_enable = true, pu_ff_telegram_bot_enable = true, pu_telegram_bot_link = 'https://t.me/test_bot'")
        .execute(&database.sql).await?;
    let tickets = RedisGrafanaAccess::new(&database.redis)?;
    let issued = IssueGrafanaTicket {
        runtime: database.store.clone(),
        tokens,
        tickets: tickets.clone(),
    }
    .execute(&agent, Some("/grafana/".into()))
    .await?;
    let redeem = RedeemGrafanaTicket {
        runtime: database.store.clone(),
        tickets,
    };
    let (first, second) = tokio::join!(
        redeem.execute(&issued.ticket),
        redeem.execute(&issued.ticket)
    );
    let (first, second) = (first?, second?);
    assert_ne!(first.is_some(), second.is_some());
    assert_eq!(
        first
            .or(second)
            .context("No redeemed ticket")?
            .path
            .as_deref(),
        Some("/grafana/")
    );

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

struct UnavailableGitHost;

impl UnavailableGitHost {
    const TIMEOUT: &str = "External Git platform request timed out";
}

impl GitHosting for UnavailableGitHost {
    async fn validate_credentials(&self, _: GitPlatform, _: &str, _: &GitCredentials) -> bool {
        unreachable!("Public repository synchronization does not validate credentials");
    }

    async fn remote_size(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<i64, ApplicationError> {
        Err(Fault::git_platform_invalid(ErrorCode::GitPlatformTimeout, Self::TIMEOUT).into())
    }

    async fn releases(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<ReleaseAssets, ApplicationError> {
        unreachable!("Synchronization stopped at the unavailable Git platform");
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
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
    let cache = tempfile::tempdir()?;
    let vault = EncryptedRepositoryVault::new(None);
    let refresh = RefreshRepository {
        store: database.store.clone(),
        platforms: UnavailableGitHost,
        worktree: GitWorktrees::new(cache.path().into(), database.store.clone(), vault.clone()),
        vault,
        manifests: Arc::new(UnitManifestRepository::new()?),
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
    async fn enqueue(&self, _: String, _: String) {
        panic!("No Telegram delivery is expected with an unlinked account");
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL, Redis and ClickHouse"]
async fn pending_notifications_skip_locked_rows_and_keep_terminal_reports() -> Result<()> {
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let start = CreateOperation(database.store.clone());
    let task = start
        .execute(user.uuid, OperationKind::IntegrationTests)
        .await?;
    let output = "API E2E output used by the instance Owner\n".repeat(256);
    FinishOperation(database.store.clone())
        .execute(task, Ok(output.clone()))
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
        .context("Missing initial operation notification")?;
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
    database
        .store
        .start_operation(user.uuid, OperationKind::UpdateRepo, before)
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
