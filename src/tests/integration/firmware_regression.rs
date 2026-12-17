use std::sync::{Arc, Mutex};

use crate::entities::{
    devices::{
        topics::{Direction, MqttQos, Visibility},
        unit::UnitRevision,
    },
    identity::{Agent, UserAgent, UserRole},
    repositories::{FirmwareAsset, RepositoryId},
    shared::error_code::ErrorCode,
    telemetry::data_pipe::{DataPipeConfig, ValueType},
};
use crate::interface_adapters::outbound::{
    documents::{images::PngIcons, unit_manifest::UnitManifestRepository},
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
            revisions::{
                ChangeFirmware, FirmwareRevisions, PreviewFirmwareChange, UpdateUnitFleet,
            },
            update::SendFirmwareUpdate,
        },
        messages::SendDeviceMessage,
        unit::{ReadUnit, UnitCatalog},
        unit_management::{
            CreateUnit, ListUnitTopics, NewUnitCommand, ReadSelectedManifest,
            ReadUnitDocumentation, UnitManagementStore,
        },
    },
    errors::{ApplicationError, Fault},
};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Value, json};

use super::{NoProcessor, TestDatabase};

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
  platforms: [linux]
docs:
  installation: Install firmware v1.
  algorithm: Read firmware v1.
  schema: {link: https://example.test/wiring.svg}
env:
  LIMIT: {type: int, min: 0, max: 10, default: 4}
input:
  old_input: {type: int}
output:
  reading: {type: int}
  note: {type: string, codec: utf8, max_bytes: 1024}
"#;
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let initial = String::from("v1");
    let target = String::from("v2");
    let initial_tag = database
        .repository_tag(repo, &initial, MANIFEST, &[])
        .await?;
    sqlx::query(
        "UPDATE repository_tags SET release_publish_datetime = NULL, assets = NULL WHERE uuid = $1",
    )
    .bind(initial_tag)
    .execute(&database.sql)
    .await?;
    let target_tag = database
        .repository_tag(
            repo,
            &target,
            &MANIFEST
                .replace("old_input", "new_input")
                .replace("firmware v1", "firmware v2"),
            &[FirmwareAsset {
                name: "linux".into(),
                url: "https://example.test/linux".into(),
            }],
        )
        .await?;
    let cipher = Some(AesGcmTextCipher::new(&STANDARD.encode([7u8; 32]))?);
    let vault = EncryptedRepositoryVault::new(cipher.clone());
    let manifests = Arc::new(UnitManifestRepository::new()?);
    let selected = || ReadSelectedManifest {
        tags: database.store.clone(),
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
        repository_tag_uuid: Some(initial_tag),
        is_auto_update_unit: false,
        target_firmware_asset: None,
    };
    let read_pipe = async |unit, topic: &str| {
        sqlx::query_as::<_, (bool, Option<Value>)>(
            "SELECT is_data_pipe_active, data_pipe_yml::jsonb FROM units_io
             WHERE unit_uuid = $1 AND topic_name = $2",
        )
        .bind(unit)
        .bind(topic)
        .fetch_one(&database.sql)
        .await
    };
    let set_last_value = async |enabled| {
        sqlx::query("UPDATE instance_settings SET pu_datapipe_default_last_value_enable = $1")
            .bind(enabled)
            .execute(&database.sql)
            .await
    };
    set_last_value(true).await?;
    let created = creation.execute(&agent, data()).await?;
    assert!(!created.selected_asset_available);
    assert_eq!(created.selected_repository_tag_uuid, Some(initial_tag));
    let unit = created.uuid;
    let text_pipe = serde_json::to_value(DataPipeConfig::default_last_value())?;
    let note_pipe = serde_json::to_value(DataPipeConfig::default_last_value_with_limit(
        ValueType::Text,
        Some(1024),
    ))?;
    let number_pipe =
        serde_json::to_value(DataPipeConfig::default_last_value_for(ValueType::Number))?;
    assert_eq!(number_pipe["active_period"]["type"], "Permanent");
    assert_eq!(number_pipe["processing_policy"]["policy_type"], "LastValue");
    assert_eq!(number_pipe["filters"]["type_input_value"], "Number");
    assert_eq!(text_pipe["filters"]["type_input_value"], "Text");
    for topic in ["old_input", "reading"] {
        assert_eq!(
            read_pipe(unit, topic).await?,
            (true, Some(number_pipe.clone()))
        );
    }
    assert_eq!(read_pipe(unit, "note").await?, (true, Some(note_pipe)));
    let window = serde_json::to_value(DataPipeConfig::default_log_window())?;
    assert_eq!(window["active_period"]["type"], "Permanent");
    assert_eq!(window["processing_policy"]["policy_type"], "TimeWindow");
    assert_eq!(window["processing_policy"]["time_window_size"], 86_400);
    let assert_service_pipes = async |unit| -> Result<()> {
        for topic in ["state", "log"] {
            assert_eq!(read_pipe(unit, topic).await?, (true, Some(window.clone())));
        }
        for topic in [
            "update",
            "env_update",
            "io_topics_update",
            "log_sync",
            "reset",
        ] {
            assert_eq!(
                read_pipe(unit, topic).await?,
                (true, Some(text_pipe.clone()))
            );
        }
        Ok(())
    };
    assert_service_pipes(unit).await?;
    let mut custom_pipe = number_pipe.clone();
    custom_pipe["filters"]["max_rate"] = json!(17);
    sqlx::query(
        "UPDATE units_io SET is_data_pipe_active = false, data_pipe_yml = $2
         WHERE unit_uuid = $1 AND topic_name = 'reading'",
    )
    .bind(unit)
    .bind(custom_pipe.to_string())
    .execute(&database.sql)
    .await?;
    set_last_value(false).await?;
    let without_defaults = creation
        .execute(
            &agent,
            NewUnitCommand {
                name: "without-defaults".into(),
                ..data()
            },
        )
        .await?
        .uuid;
    for topic in ["old_input", "reading", "note"] {
        assert_eq!(read_pipe(without_defaults, topic).await?, (false, None));
    }
    assert_service_pipes(without_defaults).await?;
    let documentation = ReadUnitDocumentation {
        unit: ReadUnit(database.store.clone()),
        selected: selected(),
    };
    let (tag, docs) = documentation
        .execute(&Agent::Bot, unit)
        .await?
        .context("Public documentation for the selected initial version")?;
    assert_eq!(tag.uuid, initial_tag);
    assert_eq!(docs.installation.as_deref(), Some("Install firmware v1."));
    assert_eq!(docs.algorithm.as_deref(), Some("Read firmware v1."));
    let duplicate = creation.execute(&agent, data()).await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UnitNameNotUnique)
    );

    let topics = database.store.topic_uuids(unit).await?;
    let output = topics[&(Direction::Output, "reading".into())];
    let io_topics = ListUnitTopics {
        store: database.store.clone(),
        selected: selected(),
        domain: TestDatabase::DOMAIN.into(),
    }
    .execute(&agent, unit)
    .await?;
    assert_eq!(
        io_topics.output["reading"].topic,
        format!("{}/{output}", TestDatabase::DOMAIN)
    );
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
            mqtt_host: "emqx".into(),
            mqtt_port: 1883,
        },
    });
    let save = SaveUnitEnvironment(environments.clone());
    let env = ReadUnitEnvironment(environments.clone())
        .execute_file(&agent, unit)
        .await?;
    assert_eq!(env.0["PU_TAG_VERSION"], initial);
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
        firmware_update: Arc::new(SendFirmwareUpdate {
            store: database.store.clone(),
            selected: selected(),
            publisher: FirmwareMessages::default(),
            domain: TestDatabase::DOMAIN.into(),
            api_base_url: format!("https://{}/api/v1", TestDatabase::DOMAIN),
        }),
        notifier: NoProcessor,
    });
    let change = ChangeFirmware(revisions.clone());
    let requested = UnitRevision {
        repository_tag_uuid: Some(target_tag),
        target_firmware_asset: Some(Some("linux".into())),
        visibility_level: Some(Visibility::Private),
        ..Default::default()
    };
    let preview = PreviewFirmwareChange(revisions.clone())
        .execute(&agent, unit, requested.clone())
        .await?;
    assert_eq!(preview.selected_tag_name.as_deref(), Some(initial.as_str()));
    assert_eq!(preview.target_tag_name, target);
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
    assert_eq!(rollback.target_repository_tag_uuid, Some(initial_tag));
    assert_eq!(rollback.visibility_level.as_wire(), "Public");
    assert_eq!(rollback.cipher_env_dict, before.cipher_env_dict);
    assert!(database.store.topic_uuids(unit).await? == topics);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM links")
            .fetch_one(&database.sql)
            .await?,
        1
    );
    assert!(
        revisions
            .firmware_update
            .publisher
            .0
            .lock()
            .unwrap()
            .is_empty()
    );

    sqlx::query("ALTER TABLE units_io DROP CONSTRAINT fixture_reject_input")
        .execute(&database.sql)
        .await?;
    let updated = change.execute(&agent, unit, requested).await?;
    assert_eq!(updated.target_repository_tag_uuid, Some(target_tag));
    assert_eq!(updated.visibility_level.as_wire(), "Private");
    let denied = documentation.execute(&Agent::Bot, unit).await;
    assert!(matches!(denied, Err(ApplicationError::Fault(error))
        if error.code == ErrorCode::AccessVisibilityLevelNotAllowed));
    let (tag, docs) = documentation
        .execute(&agent, unit)
        .await?
        .context("Creator's documentation for the selected target version")?;
    assert_eq!(tag.uuid, target_tag);
    assert_eq!(docs.installation.as_deref(), Some("Install firmware v2."));
    assert_eq!(docs.algorithm.as_deref(), Some("Read firmware v2."));
    assert_eq!(
        docs.schema.as_ref().map(|schema| schema.link.as_str()),
        Some("https://example.test/wiring.svg"),
    );
    assert_eq!(
        serde_json::to_value(updated.firmware_update_status)?,
        "RequestSent"
    );
    let after = database.store.topic_uuids(unit).await?;
    assert_eq!(after[&(Direction::Output, "reading".into())], output);
    assert_eq!(
        read_pipe(unit, "reading").await?,
        (false, Some(custom_pipe.clone()))
    );
    assert_eq!(read_pipe(unit, "new_input").await?, (false, None));
    assert!(after.contains_key(&(Direction::Input, "new_input".into())));
    assert!(!after.contains_key(&(Direction::Input, "old_input".into())));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM links")
            .fetch_one(&database.sql)
            .await?,
        0
    );
    {
        let messages = revisions.firmware_update.publisher.0.lock().unwrap();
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
            json!({"command": "Update", "pu_tag_version": target, "asset_name": "linux",
                "asset_url": format!("https://{}/api/v1/units/{unit}/firmware/asset?repository_tag_uuid={target_tag}&asset_name=linux", TestDatabase::DOMAIN)})
        );
    }
    let read = ReadUnitEnvironment(environments);
    let saved = read.execute(&agent, unit).await?.0;
    assert_eq!(saved["LIMIT"], 7);
    assert_eq!(saved["PU_TAG_VERSION"], target);
    ResetUnitEnvironment(database.store.clone())
        .execute(&agent, unit)
        .await?;
    let reset = read.execute(&agent, unit).await?.0;
    assert_eq!(reset["LIMIT"], 4);
    assert_ne!(reset["PU_SECRET_KEY"], saved["PU_SECRET_KEY"]);
    assert_eq!(reset["PU_TAG_VERSION"], target);

    let no_asset = UnitRevision {
        repository_tag_uuid: Some(initial_tag),
        target_firmware_asset: Some(None),
        ..Default::default()
    };
    set_last_value(true).await?;
    let local = change.execute(&agent, unit, no_asset).await?;
    assert_eq!(local.selected_repository_tag_uuid, Some(initial_tag));
    assert_eq!(local.target_firmware_asset, None);
    assert!(local.firmware_update_status.is_none());
    assert_eq!(
        read_pipe(unit, "reading").await?,
        (false, Some(custom_pipe))
    );
    assert_eq!(
        read_pipe(unit, "old_input").await?,
        (true, Some(number_pipe))
    );
    assert_eq!(
        revisions.firmware_update.publisher.0.lock().unwrap().len(),
        1
    );

    let mut automatic = data();
    automatic.name = "automatic".into();
    automatic.is_auto_update_unit = true;
    assert!(matches!(creation.execute(&agent, automatic).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::GitRepoAssetNotFound));
    let mut automatic = data();
    automatic.name = "automatic".into();
    automatic.is_auto_update_unit = true;
    automatic.target_firmware_asset = Some("linux".into());
    let automatic = creation.execute(&agent, automatic).await?;
    assert_eq!(automatic.selected_repository_tag_uuid, Some(target_tag));
    assert_eq!(
        UpdateUnitFleet(revisions.clone()).execute().await?,
        "Updated 1, failed 0"
    );
    assert_eq!(
        revisions.firmware_update.publisher.0.lock().unwrap().len(),
        2
    );
    Ok(())
}

cases! {
    async firmware_revision_commits_the_environment_and_topics_before_publishing,
}
