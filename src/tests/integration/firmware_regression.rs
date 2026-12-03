use std::{
    env,
    sync::{Arc, Mutex},
};

use crate::entities::{
    devices::{
        topics::{Direction, MqttQos, Visibility},
        unit::UnitRevision,
    },
    identity::{Agent, UserAgent, UserRole},
    repositories::RepositoryId,
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{images::PngIcons, unit_manifest::UnitManifestRepository},
    git::GitWorktrees,
    security::{
        jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, text_cipher::AesGcmTextCipher,
    },
};
use crate::use_cases::{
    devices::{
        environment::{
            FirmwareEnvironment, ReadUnitEnvironment, ResetUnitEnvironment, SaveUnitEnvironment,
            UnitEnvironments,
        },
        firmware::{
            commands::SendUnitCommand,
            revisions::{ChangeFirmware, FirmwareRevisions, PreviewFirmwareChange},
        },
        messages::SendDeviceMessage,
        unit::UnitCatalog,
        unit_management::{CreateUnit, NewUnitCommand, ReadSelectedManifest, UnitManagementStore},
    },
    errors::{ApplicationError, Fault},
};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Value, json};

use super::{NoProcessor, TestDatabase, commit_manifest, init_worktree};

#[derive(Default)]
struct FirmwareMessages(Mutex<Vec<(String, Bytes, MqttQos)>>);

impl SendDeviceMessage for FirmwareMessages {
    async fn send(&self, topic: &str, payload: Bytes, qos: MqttQos) -> Result<(), Fault> {
        self.0
            .lock()
            .unwrap()
            .push((topic.to_owned(), payload, qos));
        Ok(())
    }
}

async fn firmware_revision_commits_the_environment_and_topics_before_publishing() -> Result<()> {
    const MANIFEST: &str = r#"
contract_version: v1
search:
  name: firmware-fixture
  description: Test firmware revision
  type: sensor
  execution_type: interpreted
  platforms: [linux]
env:
  LIMIT: {type: int, min: 0, max: 10, default: 4}
input:
  old_input: {type: int}
output:
  reading: {type: int}
"#;
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let cache = tempfile::tempdir()?;
    let worktree = init_worktree(cache.path(), repo)?;
    let initial = commit_manifest(&worktree, "Initial firmware", MANIFEST)?;
    let target = commit_manifest(
        &worktree,
        "Replace the input",
        &MANIFEST.replace("old_input", "new_input"),
    )?;
    let cipher = Some(AesGcmTextCipher::new(&STANDARD.encode([7u8; 32]))?);
    let vault = EncryptedRepositoryVault::new(cipher.clone());
    let manifests = Arc::new(UnitManifestRepository::new()?);
    let selected = || ReadSelectedManifest {
        worktrees: GitWorktrees::new(
            cache.path().to_path_buf(),
            database.store.clone(),
            vault.clone(),
        ),
        documents: manifests.clone(),
    };
    let creation = CreateUnit {
        store: database.store.clone(),
        selected: selected(),
        images: PngIcons,
        vault: vault.clone(),
        notifier: NoProcessor,
    };
    let data = || NewUnitCommand {
        repository: RepositoryId(repo),
        visibility_level: Visibility::Public,
        name: "original".into(),
        target_branch: "main".into(),
        target_commit: Some(initial.clone()),
        is_auto_update_unit: false,
        is_only_tag_update: false,
        target_firmware_platform: None,
    };
    let unit = creation.execute(&agent, data()).await?.uuid;
    let duplicate = creation.execute(&agent, data()).await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UnitNameNotUnique)
    );

    let topics = database.store.topic_uuids(unit).await?;
    let output = topics[&(Direction::Output, "reading".into())];
    let input = topics[&(Direction::Input, "old_input".into())];
    database.local_link(creator, output, input).await?;
    let environments = Arc::new(UnitEnvironments {
        store: database.store.clone(),
        selected: selected(),
        cipher,
        credentials: JwtTokens::new(TestDatabase::SECRET)?,
        instance: FirmwareEnvironment {
            domain: TestDatabase::DOMAIN.into(),
            http_type: "http",
            app_prefix: "/pepeunit".into(),
            api_prefix: "/api/v1".into(),
            mqtt_host: "emqx".into(),
            mqtt_port: 1883,
        },
    });
    let save = SaveUnitEnvironment(environments.clone());
    save.execute(&agent, unit, r#"{"LIMIT":7}"#).await?;
    let before = database.store.unit(unit).await?.context("Test Unit")?;
    let invalid = save.execute(&agent, unit, r#"{"LIMIT":11}"#).await;
    assert!(
        matches!(invalid, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::GitRepoEnvJsonInvalid)
    );
    assert_eq!(
        database.store.unit(unit).await?.unwrap().cipher_env_dict,
        before.cipher_env_dict
    );

    let revisions = Arc::new(FirmwareRevisions {
        environments: environments.clone(),
        commands: Arc::new(SendUnitCommand {
            store: database.store.clone(),
            selected: selected(),
            logs: ClickHouseStore::new(&env::var("PEPEUNIT_TEST_CLICKHOUSE_URL")?)?,
            publisher: FirmwareMessages::default(),
            domain: TestDatabase::DOMAIN.into(),
        }),
        notifier: NoProcessor,
    });
    let change = ChangeFirmware(revisions.clone());
    let requested = UnitRevision {
        target_commit: Some(target.clone()),
        visibility_level: Some(Visibility::Private),
        ..Default::default()
    };
    let preview = PreviewFirmwareChange(revisions.clone())
        .execute(&agent, unit, requested.clone())
        .await?;
    assert_eq!(preview.selected_commit, initial);
    assert_eq!(preview.target_commit, target);
    assert_eq!(
        serde_json::to_value(preview.warnings)?,
        json!([{"kind": "removed", "path": ["input", "old_input"]}])
    );

    sqlx::query("ALTER TABLE units_io ADD CONSTRAINT fixture_reject_input CHECK (topic_name <> 'new_input')")
        .execute(&database.sql).await?;
    let rejected = change.execute(&agent, unit, requested.clone()).await;
    assert!(
        matches!(&rejected, Err(ApplicationError::Internal(error)) if format!("{error:#}").contains("fixture_reject_input"))
    );
    let rollback = database.store.unit(unit).await?.unwrap();
    assert_eq!(rollback.target_commit.as_deref(), Some(initial.as_str()));
    assert_eq!(rollback.visibility_level.as_wire(), "Public");
    assert_eq!(rollback.cipher_env_dict, before.cipher_env_dict);
    assert!(database.store.topic_uuids(unit).await? == topics);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM links")
            .fetch_one(&database.sql)
            .await?,
        1
    );
    assert!(revisions.commands.publisher.0.lock().unwrap().is_empty());

    sqlx::query("ALTER TABLE units_io DROP CONSTRAINT fixture_reject_input")
        .execute(&database.sql)
        .await?;
    let updated = change.execute(&agent, unit, requested).await?;
    assert_eq!(updated.target_commit.as_deref(), Some(target.as_str()));
    assert_eq!(updated.visibility_level.as_wire(), "Private");
    assert_eq!(
        serde_json::to_value(updated.firmware_update_status)?,
        "RequestSent"
    );
    let after = database.store.topic_uuids(unit).await?;
    assert_eq!(after[&(Direction::Output, "reading".into())], output);
    assert!(after.contains_key(&(Direction::Input, "new_input".into())));
    assert!(!after.contains_key(&(Direction::Input, "old_input".into())));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM links")
            .fetch_one(&database.sql)
            .await?,
        0
    );
    {
        let messages = revisions.commands.publisher.0.lock().unwrap();
        let [(topic, payload, MqttQos::AtLeastOnce)] = &messages[..] else {
            anyhow::bail!("Expected exactly one QoS 1 firmware command");
        };
        assert_eq!(
            topic,
            &format!(
                "{}/{}",
                TestDatabase::DOMAIN,
                after[&(Direction::Input, "update".into())]
            )
        );
        assert_eq!(
            serde_json::from_slice::<Value>(payload)?,
            json!({"command": "Update", "pu_commit_version": target})
        );
    }
    let read = ReadUnitEnvironment(environments);
    let saved = read.execute(&agent, unit).await?.0;
    assert_eq!(saved["LIMIT"], 7);
    assert_eq!(saved["PU_COMMIT_VERSION"], target);
    ResetUnitEnvironment(database.store.clone())
        .execute(&agent, unit)
        .await?;
    let reset = read.execute(&agent, unit).await?.0;
    assert_eq!(reset["LIMIT"], 4);
    assert_ne!(reset["PU_SECRET_KEY"], saved["PU_SECRET_KEY"]);
    assert_eq!(reset["PU_COMMIT_VERSION"], target);
    Ok(())
}

cases! {
    async firmware_revision_commits_the_environment_and_topics_before_publishing,
}
