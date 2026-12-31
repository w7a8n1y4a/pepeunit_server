use std::sync::Arc;

use super::{NoProcessor, TestDatabase};
use crate::{
    entities::{
        account_migration::ArchiveRepo,
        devices::topics::{Direction, Visibility},
        identity::{Agent, UserAgent, UserRole},
        language::Language,
        operations::OperationKind,
        repositories::{FirmwareAsset, GitCredentials, RepositoryId},
        shared::error_code::ErrorCode,
    },
    interface_adapters::outbound::{
        documents::{
            account_archive::AccountDocuments, images::PngIcons,
            unit_manifest::UnitManifestRepository,
        },
        processor_configuration::PostgresDefinitions,
        security::{
            jwt::JwtTokens, repository_vault::EncryptedRepositoryVault,
            text_cipher::AesGcmTextCipher,
        },
    },
    use_cases::{
        account_migration::{
            ArchiveGit, EncryptedArchive, Export, ExportAccount, FinishTransfer, Import,
            ImportAccount, ReserveMigration, StartTransfer,
        },
        dashboards::{DashboardStore, DashboardUpdate, management::CreateDashboard},
        devices::{
            environment::{
                ClearEnvironmentOverride, FirmwareEnvironment, ReadUnitEnvironment,
                SaveEnvironmentOverride, SaveUnitEnvironment, UnitEnvironments,
            },
            unit::UnitStateCipher,
            unit_management::{
                CreateUnit, NewUnitCommand, ReadSelectedManifest, UnitManagementStore,
            },
        },
        errors::{ApplicationError, Fault},
        identity::accounts::{ChangeProfile, ProfileChanges, ReadUser},
        notifications::{ChangeNotificationSettings, ChangePreferences},
        repositories::{
            RepositoryCredentialVault,
            mutation::{RepositorySnapshot, RepositoryTagGroup, SyncedTag},
        },
    },
};
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::json;
use uuid::Uuid;

const MANIFEST: &str = r#"
contract_version: v1
search: {name: fixture, type: sensor, description: Test Unit, platforms: [linux]}
env:
  LIMIT: {type: int, min: 0, max: 10, default: 4}
input:
  command: {type: int}
output:
  reading: {type: int}
"#;

struct FixtureGit;

fn firmware(url: &str) -> FirmwareAsset {
    FirmwareAsset {
        name: "linux.zip".into(),
        url: url.into(),
    }
}

impl ArchiveGit for FixtureGit {
    async fn read_repo(&self, repo: &ArchiveRepo) -> Result<RepositorySnapshot, ApplicationError> {
        if repo.url == "https://github.com/example/limited.git" {
            return Err(Fault::git_platform_invalid(
                ErrorCode::GitPlatformRateLimit,
                "Untrusted upstream detail with sample-token",
            )
            .into());
        }
        Ok(RepositorySnapshot {
            branches: vec!["main".into()],
            tag_groups: vec![RepositoryTagGroup {
                available_branches: vec!["main".into()],
                unit_yml_file: Some(MANIFEST.as_bytes().to_vec()),
                tags: vec![
                    SyncedTag {
                        tag_name: "v1".into(),
                        release_publish_datetime: Some(
                            chrono::Utc::now() - chrono::TimeDelta::days(1),
                        ),
                        assets: Some(vec![firmware("https://example.test/updated.zip")]),
                    },
                    SyncedTag {
                        tag_name: "v2".into(),
                        release_publish_datetime: Some(chrono::Utc::now()),
                        assets: Some(vec![]),
                    },
                ],
            }],
        })
    }

    async fn check_asset(
        &self,
        _: &ArchiveRepo,
        asset: &FirmwareAsset,
    ) -> Result<(), ApplicationError> {
        assert_eq!(asset.name, "linux.zip");
        assert_eq!(asset.url, "https://example.test/updated.zip");
        Ok(())
    }
}

async fn account_export_keeps_units_tags_and_dashboard_sources_separate() -> Result<()> {
    let db = TestDatabase::new().await?;
    let owner = db.register(&TestDatabase::key()?).await?.uuid;
    let other = db.register(&TestDatabase::key()?).await?.uuid;
    let actor = Agent::User(UserAgent {
        uuid: owner,
        role: UserRole::User,
    });
    let first = db.local_repo(owner).await?;
    sqlx::query(
        "UPDATE repo SET repository_url = 'https://github.com/example/first.git' WHERE uuid = $1",
    )
    .bind(first)
    .execute(&db.sql)
    .await?;
    let second = db.local_repo(owner).await?;
    let one = db
        .local_unit(owner, first, "first", Visibility::Private)
        .await?;
    let empty = db
        .local_unit(owner, first, "empty", Visibility::Private)
        .await?;
    let two = db
        .local_unit(owner, second, "second", Visibility::Private)
        .await?;
    db.local_unit(other, second, "another user", Visibility::Private)
        .await?;
    db.repository_tag(first, "unused", MANIFEST, &[]).await?;
    let input = db
        .local_io(one, "command", Direction::Input, Visibility::Private, 1)
        .await?;
    let output = db
        .local_io(two, "reading", Direction::Output, Visibility::Private, 2)
        .await?;
    sqlx::query(
        "INSERT INTO unit_input_signals (uuid, input_uuid, user_uuid, name, payload)
         VALUES (gen_random_uuid(), $1, $2, 'mine', '7'), (gen_random_uuid(), $1, $3, 'foreign', '9')",
    ).bind(input).bind(owner).bind(other).execute(&db.sql).await?;
    let board = CreateDashboard(db.store.clone())
        .execute(&actor, "Readings".into())
        .await?;
    db.store.update_dashboard(board.uuid, owner, DashboardUpdate {
        name: board.name,
        revision: board.revision,
        time_range_seconds: board.time_range_seconds,
        refresh_seconds: board.refresh_seconds,
        tiles: vec![serde_json::from_value(json!({
            "uuid": Uuid::new_v4(), "title": "Chart", "type": "timeseries",
            "x": -8, "y": 1, "w": 6, "h": 4,
            "sources": [{"unit_io_uuid": output, "last_only": true, "field_path": "temperature"}],
        }))?],
    }).await?;
    sqlx::query(
        "INSERT INTO dashboards (uuid, name, create_datetime, creator_uuid)
         SELECT gen_random_uuid(), 'board-' || n, now(), $1 FROM generate_series(1, 32) n",
    )
    .bind(owner)
    .execute(&db.sql)
    .await?;
    let slot = ReserveMigration::default().execute(&actor)?;
    let export = ExportAccount {
        store: db.store,
        archive: AccountDocuments,
        cipher: None::<AesGcmTextCipher>,
        vault: EncryptedRepositoryVault::new(None),
    }
    .execute(&slot)
    .await?;
    let archive = AccountDocuments::decode(&export.file, &export.key)?;
    assert_eq!(archive.repositories.len(), 2);
    assert_eq!(archive.units.len(), 3);
    for unit in &archive.units {
        let repo = archive
            .repositories
            .iter()
            .find(|repo| repo.uuid == unit.repo)
            .context("Unit repository")?;
        assert_eq!(repo.tags.len(), 1);
        assert_eq!(repo.tags[0].uuid, unit.selected_tag);
        match unit.uuid {
            id if id == empty => assert!(unit.unit_ios.is_empty()),
            id if id == one => {
                assert_eq!(unit.unit_ios.len(), 1);
                assert_eq!(unit.unit_ios[0].uuid, input);
                assert_eq!(unit.unit_ios[0].signals.len(), 1);
                assert_eq!(unit.unit_ios[0].signals[0].name, "mine");
            }
            id => {
                assert_eq!(id, two);
                assert_eq!(unit.unit_ios.len(), 1);
                assert_eq!(unit.unit_ios[0].uuid, output);
                assert!(unit.unit_ios[0].signals.is_empty());
            }
        }
    }
    assert_eq!(archive.dashboards.len(), 33);
    assert!(
        archive
            .dashboards
            .windows(2)
            .all(|pair| pair[0].uuid < pair[1].uuid)
    );
    for item in archive.dashboards {
        if item.uuid == board.uuid {
            assert_eq!(item.tiles.len(), 1);
            let source = &item.tiles[0].sources[0];
            assert_eq!(source.unit_io_uuid, output);
            assert!(source.last_only);
            assert_eq!(source.field_path.as_deref(), Some("temperature"));
        } else {
            assert!(item.tiles.is_empty());
        }
    }
    Ok(())
}

async fn account_migration_restores_private_settings_links_and_a_one_time_environment() -> Result<()>
{
    let db = TestDatabase::new().await?;
    let owner = db.register(&TestDatabase::key()?).await?.uuid;
    let recipient = db.register(&TestDatabase::key()?).await?.uuid;
    let agent = |uuid| {
        Agent::User(UserAgent {
            uuid,
            role: UserRole::User,
        })
    };
    let source = agent(owner);
    let target = agent(recipient);
    let read = ReadUser(db.store.clone());
    let change = ChangeProfile(db.store.clone());
    let profile = read.execute(&source, owner).await?;
    let destination = read.execute(&target, recipient).await?;
    assert_ne!(profile.hash_public_key, destination.hash_public_key);
    assert_eq!((profile.language, profile.time_zone), (None, None));
    assert_eq!(profile.font.as_deref(), Some("gost_type_b"));
    change
        .execute(
            &source,
            owner,
            ProfileChanges {
                login: Some("transfer-user".into()),
                language: Some("ru".into()),
                time_zone: Some(-570),
                font: Some("fira_code".into()),
            },
        )
        .await?;
    let other = read.execute(&target, owner).await?;
    assert_eq!(
        (other.language, other.time_zone, other.font),
        (None, None, None)
    );
    let dashboard = CreateDashboard(db.store.clone())
        .execute(&source, "readings".into())
        .await?;
    let repo = db.local_repo(owner).await?;
    let tag = db
        .repository_tag(
            repo,
            "v1",
            MANIFEST,
            &[firmware("https://example.test/original.zip")],
        )
        .await?;
    let current = db.repository_tag(repo, "v2", MANIFEST, &[]).await?;
    let cipher = Some(AesGcmTextCipher::new(&STANDARD.encode([1u8; 32]))?);
    let target_cipher = Some(AesGcmTextCipher::new(&STANDARD.encode([2u8; 32]))?);
    let vault = EncryptedRepositoryVault::new(cipher.clone());
    let manifests = Arc::new(UnitManifestRepository::new()?);
    let selected = || ReadSelectedManifest {
        tags: db.store.clone(),
        documents: manifests.clone(),
    };
    let unit = CreateUnit {
        store: db.store.clone(),
        selected: selected(),
        images: PngIcons,
        vault: vault.clone(),
        notifier: NoProcessor,
    }
    .execute(
        &source,
        NewUnitCommand {
            repository: RepositoryId(repo),
            visibility_level: Visibility::Private,
            name: "source".into(),
            target_branch: "main".into(),
            repository_tag_uuid: Some(tag),
            is_auto_update_unit: false,
            target_firmware_asset: Some("linux.zip".into()),
        },
    )
    .await?
    .uuid;
    let pins = db.store.topic_uuids(unit).await?;
    let input = pins[&(Direction::Input, "command".into())];
    let output = pins[&(Direction::Output, "reading".into())];
    db.local_link(owner, output, input).await?;
    sqlx::query(
        "INSERT INTO unit_input_signals(uuid,input_uuid,user_uuid,name,payload)
                 VALUES(gen_random_uuid(),$1,$2,'set','7')",
    )
    .bind(input)
    .bind(owner)
    .execute(&db.sql)
    .await?;
    sqlx::query("UPDATE units SET cipher_state_storage=$2, unit_state_dict=$3, current_repository_tag_uuid=$4 WHERE uuid=$1")
        .bind(unit)
        .bind(cipher.encrypt("saved-state")?)
        .bind(r#"{"pu_tag_version":"v2"}"#)
        .bind(current)
        .execute(&db.sql)
        .await?;
    let environments = |domain: &str, cipher, credentials| {
        Arc::new(UnitEnvironments {
            store: db.store.clone(),
            selected: selected(),
            cipher,
            credentials,
            instance: FirmwareEnvironment {
                domain: domain.into(),
                http_type: "https",
                mqtt_host: "emqx".into(),
                mqtt_port: 1883,
            },
        })
    };
    let from = environments(
        TestDatabase::DOMAIN,
        cipher.clone(),
        JwtTokens::new(TestDatabase::SECRET)?,
    );
    let to = environments(
        "new.example.test",
        target_cipher.clone(),
        JwtTokens::new(TestDatabase::SECRET)?,
    );
    SaveUnitEnvironment(from.clone())
        .execute(&source, unit, r#"{"LIMIT":7}"#)
        .await?;
    let old = ReadUnitEnvironment(from.clone())
        .execute_file(&source, unit)
        .await?;
    let slots = ReserveMigration::default();
    let start = StartTransfer(db.store.clone());
    let finish = FinishTransfer(db.store.clone());
    let export = slots.execute(&source)?;
    ChangeNotificationSettings(db.store.clone())
        .execute(
            &source,
            ChangePreferences {
                is_scheduled_alert_enable: Some(false),
                is_data_pipe_alert_enable: Some(false),
                is_telegram_alert_enable: Some(false),
                ..Default::default()
            },
        )
        .await?;
    let failed = ExportAccount {
        store: db.store.clone(),
        archive: AccountDocuments,
        cipher: target_cipher.clone(),
        vault: vault.clone(),
    }
    .execute(&export)
    .await
    .err()
    .context("A different storage key must not open the saved environment")?
    .to_string();
    assert_eq!(
        failed,
        "Unit source — Could not decrypt the saved environment"
    );
    assert!(
        Language::Ru
            .transfer_detail(&failed)
            .contains("расшифровать")
    );
    let task = start.execute(&export, OperationKind::ExportAccount).await?;
    let EncryptedArchive { file, key } = ExportAccount {
        store: db.store.clone(),
        archive: AccountDocuments,
        cipher,
        vault,
    }
    .execute(&export)
    .await?;
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM notifications WHERE type='ExportAccount'")
            .fetch_one(&db.sql)
            .await?;
    assert_eq!(count, 0);
    finish.execute(task, Ok(key)).await?;
    finish.execute(task, Err("Duplicate finish".into())).await?;
    drop(export);
    let reports: Vec<(Uuid,String,String)> = sqlx::query_as(
        "SELECT user_uuid, data->>'status',data->>'result' FROM notifications WHERE type='ExportAccount'",
    ).fetch_all(&db.sql).await?;
    assert_eq!(reports.len(), 1);
    let (export_recipient, status, key) = reports.into_iter().next().unwrap();
    assert_eq!(export_recipient, owner);
    assert_eq!(status, "Success");
    let mut snapshot = AccountDocuments::decode(&file, &key)?;
    assert_eq!(snapshot.profile.language.as_deref(), Some("ru"));
    assert_eq!(snapshot.profile.time_zone, Some(-570));
    assert_eq!(snapshot.profile.font.as_deref(), Some("fira_code"));
    assert!(!snapshot.profile.scheduled);
    assert!(!snapshot.profile.data_pipe_alert);
    assert!(!snapshot.profile.telegram_alert);
    assert_eq!(
        serde_json::to_value(&snapshot.repositories[0].tags)?,
        json!([{"uuid":tag,"name":"v1"},{"uuid":current,"name":"v2"}])
    );
    assert_eq!(snapshot.units[0].asset.as_deref(), Some("linux.zip"));
    assert!(!serde_json::to_string(&snapshot)?.contains(&owner.to_string()));
    assert!(!serde_json::to_string(&snapshot)?.contains("PU_AUTH_TOKEN"));
    assert_eq!(snapshot.units[0].storage.as_deref(), Some("saved-state"));
    assert_eq!(snapshot.links.len(), 1);
    assert_eq!(snapshot.dashboards[0].uuid, dashboard.uuid);
    let logged: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM operation_tasks WHERE result LIKE '%' || $1::text || '%')",
    )
    .bind(&key)
    .fetch_one(&db.sql)
    .await?;
    assert!(!logged);
    let importer = ImportAccount {
        store: db.store.clone(),
        archive: AccountDocuments,
        vault: EncryptedRepositoryVault::new(target_cipher.clone()),
        git: FixtureGit,
        manifests: manifests.clone(),
        environments: to.clone(),
        images: PngIcons,
        definitions: PostgresDefinitions::new(db.store.clone())?,
        notifier: NoProcessor,
    };
    let slot = slots.execute(&target)?;
    let import = start.execute(&slot, OperationKind::ImportAccount).await?;
    let mut foreign = AccountDocuments::decode(&file, &key)?;
    for io in &mut foreign.units[0].unit_ios {
        if io.uuid == input {
            io.uuid = Uuid::new_v4();
        }
    }
    let forged = AccountDocuments::encode(&foreign)?;
    let error = importer
        .execute(&slot, import, forged.file, forged.key)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("link input is missing from the archive")
    );
    let other_slot = slots.execute(&source)?;
    let error = importer
        .execute(&other_slot, import, file.clone(), key.clone())
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "Invalid import task");
    drop(other_slot);
    let mut broken = AccountDocuments::decode(&file, &key)?;
    broken.repositories[0].tags[0].name = "retired".into();
    let mut limited = AccountDocuments::decode(&file, &key)?;
    let mut second = limited.repositories.remove(0);
    second.uuid = Uuid::new_v4();
    second.url = "https://github.com/example/limited.git".into();
    for tag in &mut second.tags {
        tag.uuid = Uuid::new_v4();
    }
    let mut second_unit = limited.units.remove(0);
    second_unit.repo = second.uuid;
    broken.units.push(second_unit);
    broken.repositories.push(second);
    let bad = AccountDocuments::encode(&broken)?;
    let report = importer
        .execute(&slot, import, bad.file, bad.key)
        .await
        .unwrap_err()
        .to_string();
    let issues: Vec<_> = report.lines().collect();
    assert_eq!(issues.len(), 2);
    assert!(issues[0].contains(&snapshot.repositories[0].url));
    assert!(issues[0].contains("tag retired") && issues[0].contains("no longer available"));
    assert!(issues[1].contains("example/limited.git") && issues[1].contains("rate limit"));
    assert!(!issues[1].contains("retired") && !report.contains("sample-token"));
    let russian = Language::Ru.transfer_detail(&report);
    assert!(russian.contains("тег retired") && russian.contains("лимит запросов"));
    assert!(!russian.contains("sample-token"));
    for (field, replacement) in [
        ("/format_version", json!(999)),
        ("/profile/schedule", json!("27:93")),
        ("/profile/language", json!("RU")),
        ("/profile/time_zone", json!(15)),
        ("/profile/font", json!("unsupported")),
        ("/repositories/0/tags/0/name", json!("missing")),
        ("/repositories/0/tags/0/name", json!("")),
        ("/repositories/0/tags/0/name", json!("v2")),
        ("/units/0/branch", json!("missing")),
        ("/units/0/unit_ios/0/topic", json!("missing")),
        ("/units/0/unit_ios/0/uuid", json!(unit)),
        ("/units/0/current_tag", json!(Uuid::new_v4())),
        ("/units/0/environment", json!(r#"{"LIMIT":11}"#)),
        ("/units/0/environment", json!(r#"{"PU_ENCRYPT_KEY":"bad"}"#)),
        ("/units/0/asset", json!("missing")),
        ("/links/0/output", json!(input)),
        ("/links/0/input", json!(Uuid::new_v4())),
    ] {
        let mut document = serde_json::to_value(&snapshot)?;
        *document.pointer_mut(field).expect("Existing archive field") = replacement;
        let check_limit = document["units"][0]["environment"] == r#"{"LIMIT":11}"#;
        let invalid = AccountDocuments::encode(&serde_json::from_value(document)?)?;
        let error = importer
            .execute(&slot, import, invalid.file, invalid.key)
            .await
            .unwrap_err();
        assert_eq!(
            error.error_code(),
            Some(ErrorCode::AccountArchiveInvalid.number()),
            "Invalid {field} was accepted"
        );
        if field == "/units/0/asset" {
            let report = error.to_string();
            assert!(report.contains(&snapshot.repositories[0].url));
            assert!(report.contains("tag v1, asset missing"));
            assert!(report.contains("Release asset is missing"));
        }
        if field == "/units/0/environment" {
            let report = error.to_string();
            assert!(report.starts_with("Unit source — "));
            assert!(!report.contains("bad") && !report.contains("PU_ENCRYPT_KEY"));
            if check_limit {
                assert!(report.contains(".env LIMIT: Use a value within"));
                assert!(!report.contains("11"));
            }
        }
    }
    let changed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM units WHERE creator_uuid=$1) OR EXISTS(SELECT 1 FROM dashboards WHERE creator_uuid=$1)")
        .bind(recipient).fetch_one(&db.sql).await?;
    assert!(!changed);
    sqlx::query("UPDATE repo SET is_creation_blocked=true WHERE uuid=$1")
        .bind(repo)
        .execute(&db.sql)
        .await?;
    let blocked = importer
        .execute(&slot, import, file.clone(), key.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(blocked.contains(&snapshot.repositories[0].url) && blocked.contains("blocked"));
    sqlx::query("UPDATE repo SET is_creation_blocked=false WHERE uuid=$1")
        .bind(repo)
        .execute(&db.sql)
        .await?;
    importer
        .execute(&slot, import, file.clone(), key.clone())
        .await?;
    let status: String = sqlx::query_scalar("SELECT status FROM operation_tasks WHERE uuid=$1")
        .bind(import)
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(status, "Success");
    let restored = read.execute(&target, recipient).await?;
    let original = read.execute(&source, owner).await?;
    assert_eq!(restored.login.as_deref(), Some("transfer-user"));
    assert_eq!(restored.login, original.login);
    assert_eq!(original.public_key, profile.public_key);
    assert_eq!(restored.public_key, destination.public_key);
    assert_eq!(restored.language.as_deref(), Some("ru"));
    assert_eq!(restored.time_zone, Some(-570));
    assert_eq!(restored.font.as_deref(), Some("fira_code"));
    let (new, storage): (Uuid, String) = sqlx::query_as(
        "SELECT uuid,cipher_state_storage FROM units WHERE creator_uuid=$1 AND name='source'",
    )
    .bind(recipient)
    .fetch_one(&db.sql)
    .await?;
    assert_ne!(new, unit);
    let selected: (Uuid, Uuid, String, String, String) = sqlx::query_as(
        "SELECT t.uuid, u.current_repository_tag_uuid, u.target_firmware_asset, t.assets->0->>'url', r.latest_release->>'tag_name'
         FROM units u JOIN repository_tags t ON t.uuid=u.target_repository_tag_uuid
         JOIN repo r ON u.repo_uuid=r.uuid
         WHERE u.uuid=$1",
    )
    .bind(new)
    .fetch_one(&db.sql)
    .await?;
    assert_eq!(
        selected,
        (
            tag,
            current,
            "linux.zip".into(),
            "https://example.test/updated.zip".into(),
            "v1".into(),
        )
    );
    let restored_dashboard: Uuid =
        sqlx::query_scalar("SELECT uuid FROM dashboards WHERE creator_uuid=$1 AND name='readings'")
            .bind(recipient)
            .fetch_one(&db.sql)
            .await?;
    assert_ne!(restored_dashboard, dashboard.uuid);
    let report: String = sqlx::query_scalar("SELECT unit_state_dict FROM units WHERE uuid=$1")
        .bind(new)
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(snapshot.units[0].state.as_deref(), Some(report.as_str()));
    assert_eq!(target_cipher.decrypt(&storage)?, "saved-state");
    let restored = ReadUnitEnvironment(to.clone())
        .execute_file(&target, new)
        .await?;
    assert_eq!(restored.0["LIMIT"], 7);
    assert_eq!(restored.0["PU_DOMAIN"], "new.example.test");
    assert_ne!(restored.0["PU_AUTH_TOKEN"], old.0["PU_AUTH_TOKEN"]);
    assert_eq!(restored.0["PU_SECRET_KEY"], old.0["PU_SECRET_KEY"]);
    assert_eq!(restored.0["PU_ENCRYPT_KEY"], old.0["PU_ENCRYPT_KEY"]);
    let (new_output, new_input): (Uuid, Uuid) = sqlx::query_as(
        "SELECT l.output_uuid,l.input_uuid FROM links l
         JOIN units_io o ON o.uuid=l.output_uuid JOIN units_io i ON i.uuid=l.input_uuid
         JOIN unit_input_signals s ON s.input_uuid=i.uuid AND s.user_uuid=l.creator_uuid
         WHERE l.creator_uuid=$1 AND o.unit_uuid=$2 AND i.unit_uuid=$2 AND s.payload='7'
           AND NOT o.is_data_pipe_active AND NOT i.is_data_pipe_active",
    )
    .bind(recipient)
    .bind(new)
    .fetch_one(&db.sql)
    .await?;
    assert_ne!(new_input, input);
    assert_ne!(new_output, output);
    let icon: Uuid = sqlx::query_scalar("SELECT icon_uuid FROM users WHERE uuid=$1")
        .bind(recipient)
        .fetch_one(&db.sql)
        .await?;
    sqlx::query(
        "UPDATE notification_settings SET scheduled_notification_time='13:43' WHERE user_uuid=$1",
    )
    .bind(recipient)
    .execute(&db.sql)
    .await?;
    let retry = start.execute(&slot, OperationKind::ImportAccount).await?;
    let conflict = importer
        .execute(&slot, retry, file, key)
        .await
        .unwrap_err()
        .to_string();
    assert!(conflict.starts_with("Unit source — ") && conflict.contains("Rename"));
    assert!(
        Language::Ru
            .transfer_detail(&conflict)
            .contains("Переименуйте")
    );
    finish.execute(retry, Err(conflict)).await?;
    snapshot.units[0].name = "renamed".into();
    let board = AccountDocuments::encode(&snapshot)?;
    let duplicate = start.execute(&slot, OperationKind::ImportAccount).await?;
    let conflict = importer
        .execute(&slot, duplicate, board.file, board.key)
        .await
        .unwrap_err()
        .to_string();
    assert!(conflict.starts_with("Dashboard readings — ") && conflict.contains("Rename"));
    assert!(
        Language::Ru
            .transfer_detail(&conflict)
            .contains("Дашборд readings")
    );
    finish.execute(duplicate, Err(conflict)).await?;
    let (unchanged_icon, schedule, status):(Uuid,String,String)=sqlx::query_as(
        "SELECT u.icon_uuid, n.scheduled_notification_time,t.status FROM users u JOIN notification_settings n ON n.user_uuid=u.uuid
        JOIN operation_tasks t ON t.creator_uuid=u.uuid WHERE t.uuid=$1 AND u.uuid=$2")
        .bind(retry).bind(recipient).fetch_one(&db.sql).await?;
    assert_eq!(unchanged_icon, icon);
    assert_eq!(schedule, "13:43");
    assert_eq!(status, "Error");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM units WHERE creator_uuid=$1")
        .bind(recipient)
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(count, 1);

    snapshot.repositories[0].url = "https://github.com/example/private.git".into();
    snapshot.repositories[0].public = false;
    snapshot.repositories[0].credentials = Some(GitCredentials {
        username: "fixture".into(),
        pat_token: "sample-token".into(),
    });
    snapshot.dashboards.clear();
    snapshot.profile.language = None;
    snapshot.profile.time_zone = None;
    snapshot.profile.font = None;
    snapshot.units[0].name = "private".into();
    let private = AccountDocuments::encode(&snapshot)?;
    let private_task = start.execute(&slot, OperationKind::ImportAccount).await?;
    importer
        .execute(&slot, private_task, private.file, private.key)
        .await?;
    let profile = read.execute(&target, recipient).await?;
    assert_eq!(profile.language.as_deref(), Some("ru"));
    assert_eq!(profile.time_zone, Some(-570));
    assert_eq!(profile.font.as_deref(), Some("fira_code"));
    let private_cipher:String=sqlx::query_scalar("SELECT cipher_credentials_private_repository FROM repo WHERE repository_url=$1 AND creator_uuid=$2")
        .bind(&snapshot.repositories[0].url).bind(recipient).fetch_one(&db.sql).await?;
    assert!(!private_cipher.contains("sample-token"));
    let credentials = importer
        .vault
        .open(Some(&private_cipher))?
        .for_user(recipient)
        .unwrap();
    assert_eq!(credentials.credentials.pat_token, "sample-token");

    let upload = SaveEnvironmentOverride(from.clone());
    let download = ReadUnitEnvironment(from.clone());
    let clear = ClearEnvironmentOverride(db.store.clone());
    let replacement = restored.to_string();
    let device = Agent::Unit(unit);
    assert!(
        upload
            .execute(&target, unit, replacement.clone().into_bytes())
            .await
            .is_err()
    );
    assert!(
        upload
            .execute(&source, unit, b"bad".to_vec())
            .await
            .is_err()
    );
    upload
        .execute(&source, unit, replacement.clone().into_bytes())
        .await?;
    let wrong_version = replacement.replace("PU_TAG_VERSION=v1\n", "PU_TAG_VERSION=v2\n");
    let rejected = upload
        .execute(&source, unit, wrong_version.into_bytes())
        .await;
    assert!(
        matches!(rejected, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UnitEnvOverrideInvalid)
    );
    assert_ne!(download.download(&source, unit).await?, replacement);
    assert!(download.download(&Agent::Unit(new), unit).await.is_err());
    let (first, second) = tokio::try_join!(
        download.download(&device, unit),
        download.download(&device, unit)
    )?;
    assert_ne!(first == replacement, second == replacement);
    upload
        .execute(&source, unit, replacement.clone().into_bytes())
        .await?;
    clear.execute(&source, unit).await?;
    assert_ne!(download.download(&device, unit).await?, replacement);
    Ok(())
}

cases! {
    async account_export_keeps_units_tags_and_dashboard_sources_separate,
    async account_migration_restores_private_settings_links_and_a_one_time_environment,
}
