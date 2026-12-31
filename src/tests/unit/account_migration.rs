use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::json;
use std::collections::HashMap;
use uuid::Uuid;

use crate::{
    entities::{
        account_migration::{AccountArchive, ArchiveBoard, Profile},
        dashboards::Dashboard,
        devices::environment::DeviceEnvironment,
        identity::{Agent, UserAgent, UserRole},
        language::Language,
        shared::error_code::ErrorCode,
    },
    interface_adapters::outbound::documents::account_archive::AccountDocuments,
    use_cases::account_migration::{
        ReserveMigration, RestorePlan, dashboard_issue, repository_issue, transfer_failure,
        validate_upload,
    },
};

fn sample() -> AccountArchive {
    AccountArchive {
        format_version: AccountArchive::VERSION,
        profile: Profile {
            login: Some("test-user".into()),
            language: None,
            time_zone: None,
            font: None,
            icon: String::new(),
            scheduled: false,
            schedule: "0 0 * * *".into(),
            data_pipe_alert: true,
            telegram_alert: false,
        },
        repositories: vec![],
        units: vec![],
        links: vec![],
        dashboards: vec![],
    }
}

fn account_archive_preserves_font_and_reads_legacy_profiles() -> Result<()> {
    let mut source = sample();
    let legacy = serde_json::to_value(&source)?;
    assert!(legacy["profile"].get("font").is_none());
    let restored: AccountArchive = serde_json::from_value(legacy)?;
    assert_eq!(restored.profile.font, None);
    source.profile.font = Some("gost_type_a".into());
    let archive = AccountDocuments::encode(&source)?;
    let restored = AccountDocuments::decode(&archive.file, &archive.key)?;
    assert_eq!(restored.profile.font.as_deref(), Some("gost_type_a"));
    Ok(())
}

fn account_migration_archive_authenticates_the_complete_document() -> Result<()> {
    let source = sample();
    let first = AccountDocuments::encode(&source)?;
    let second = AccountDocuments::encode(&source)?;
    assert_ne!(first.key, second.key);
    assert_ne!(first.file, second.file);
    validate_upload(&first.file, &first.key)?;
    let account = AccountDocuments::decode(&first.file, &first.key)?;
    assert_eq!(
        serde_json::to_value(account)?,
        serde_json::to_value(source)?
    );
    assert!(AccountDocuments::decode(&first.file, &second.key).is_err());
    let mut broken = first.file.clone();
    for index in [0, broken.len() / 2, broken.len() - 1] {
        broken[index] ^= 1;
        assert!(AccountDocuments::decode(&broken, &first.key).is_err());
        broken[index] ^= 1;
    }
    broken.push(0);
    assert!(AccountDocuments::decode(&broken, &first.key).is_err());
    assert!(AccountDocuments::decode(&first.file[..first.file.len() - 1], &first.key).is_err());
    Ok(())
}

fn account_migration_marks_external_dashboard_sources_for_rebinding() -> Result<()> {
    let mut account = sample();
    let external = Uuid::new_v4();
    let tile = serde_json::from_value(json!({
        "uuid":Uuid::new_v4(),"title":"Temperature","type":"stat",
        "x":0,"y":0,"w":5,"h":3,"sources":[{"unit_io_uuid":external,"last_only":false}]
    }))?;
    account.dashboards.push(ArchiveBoard {
        uuid: Uuid::new_v4(),
        name: "Status".into(),
        time_range_seconds: 3600,
        refresh_seconds: 30,
        tiles: vec![tile],
    });
    account.detach_external_sources();
    account.detach_external_sources();
    let tile = &account.dashboards[0].tiles[0];
    assert!(tile.validate(3).is_ok());
    assert_eq!(tile.pending_bindings.len(), 1);
    assert_eq!(tile.pending_bindings[0].key, tile.sources[0].unit_io_uuid);
    assert_ne!(tile.pending_bindings[0].key, external);
    Ok(())
}

fn account_migration_reports_safe_localized_details() -> Result<()> {
    let archive = AccountDocuments::encode(&sample())?;
    let other = AccountDocuments::encode(&sample())?;
    let failure = AccountDocuments::decode(&archive.file, &other.key)
        .err()
        .context("Accepted a different export key")?;
    let message = failure.to_string();
    assert!(message.contains("same export"));
    assert!(!message.contains(&other.key) && !message.contains(&archive.key));
    assert!(
        Language::Ru
            .transfer_detail(&message)
            .contains("при одном и том же экспорте")
    );
    let bad_key = validate_upload(&archive.file, "short").unwrap_err();
    let empty = validate_upload(&[], &archive.key).unwrap_err();
    assert_ne!(bad_key.message, empty.message);
    for fault in [bad_key, empty] {
        assert_eq!(
            Language::En.transfer_detail(&fault.message),
            fault.message.as_ref()
        );
        assert_ne!(
            Language::Ru.transfer_detail(&fault.message),
            fault.message.as_ref()
        );
    }
    let repository = repository_issue(
        "Repository test",
        Some(&archive.key),
        Some("file?token=sample-token"),
        "Release asset is missing",
    );
    let dashboard = dashboard_issue(
        "https://name:sample-token@example.test",
        Uuid::new_v4(),
        "Invalid dashboard source",
    );
    let detail = format!("{repository}\n{dashboard}");
    for language in [Language::En, Language::Ru] {
        let report = language.transfer_detail(&detail);
        assert_eq!(report.lines().count(), 2);
        assert!(!report.contains("sample-token") && !report.contains(&archive.key));
    }
    let failure = transfer_failure(
        anyhow::anyhow!("SQL connection error with sample-token").into(),
        "Could not restore the account data",
    );
    assert_eq!(failure.code, ErrorCode::AccountArchiveUnavailable);
    assert!(!failure.message.contains("sample-token"));
    Ok(())
}

fn account_migration_remaps_only_local_dashboard_destinations() -> Result<()> {
    let old = Uuid::new_v4();
    let new = Uuid::new_v4();
    let child = Uuid::new_v4();
    let remapped_child = Uuid::new_v4();
    let external = format!("https://example.org/units/{old}");
    let mut board = Dashboard::new("status".into(), Uuid::new_v4(), Utc::now().naive_utc());
    for url in [
        format!("/units/{old}?id={child}"),
        format!("#tile={child}"),
        external.clone(),
    ] {
        board.tiles.push(serde_json::from_value(json!({
            "uuid":Uuid::new_v4(),"title":"Open","type":"link","x":0,"y":0,"w":4,"h":3,"sources":[],
            "link":{"url":url}
        }))?);
    }
    RestorePlan::resolve_dashboard_links(
        std::slice::from_mut(&mut board),
        &HashMap::from([(old, new), (child, remapped_child)]),
    );
    let urls = board
        .tiles
        .into_iter()
        .filter_map(|tile| tile.link.map(|link| link.url))
        .collect::<Vec<_>>();
    assert_eq!(
        urls,
        [
            format!("/units/{new}?id={remapped_child}"),
            format!("#tile={remapped_child}"),
            external
        ]
    );
    Ok(())
}

fn account_migration_archive_limits_plaintext_and_ciphertext() -> Result<()> {
    let mut source = sample();
    source.profile.icon = "x".repeat(AccountArchive::MAX_BYTES);
    assert!(AccountDocuments::encode(&source).is_err());
    let key = "f".repeat(64);
    assert_eq!(
        validate_upload(&vec![0; AccountArchive::MAX_BYTES + 1], &key)
            .unwrap_err()
            .code,
        ErrorCode::AccountArchiveTooLarge
    );
    for (file, bad_key) in [
        (&[][..], key),
        (&[1][..], "g".repeat(64)),
        (&[1], "d".repeat(63)),
    ] {
        assert_eq!(
            validate_upload(file, &bad_key).unwrap_err().code,
            ErrorCode::AccountArchiveInvalid
        );
    }
    Ok(())
}

fn account_migration_claims_one_slot_per_user_and_ten_per_instance() -> Result<()> {
    let agent = || {
        Agent::User(UserAgent {
            uuid: Uuid::new_v4(),
            role: UserRole::User,
        })
    };
    let slots = ReserveMigration::default();
    assert!(slots.execute(&Agent::Bot).is_err());
    assert!(slots.execute(&Agent::Unit(Uuid::new_v4())).is_err());
    let user = agent();
    let slot = slots.execute(&user)?;
    let active = (0..9)
        .map(|_| slots.execute(&agent()))
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        matches!(slots.execute(&user),Err(fault) if fault.code==ErrorCode::AccountMigrationAlreadyRunning)
    );
    assert!(
        matches!(slots.execute(&agent()),Err(fault) if fault.code==ErrorCode::InstanceMigrationLimitExceeded)
    );
    drop(slot);
    let next = slots.execute(&user)?;
    drop((active, next));
    Ok(())
}

fn unit_environment_override_requires_a_complete_canonical_file() -> Result<()> {
    let env=DeviceEnvironment(json!({"PU_DOMAIN":"new.test","PU_AUTH_TOKEN":"jwt.token.here","LIMIT":7,"OPTIONS":{"pass":"q'\\⚙","flag":true},"OPTIONAL":null}).as_object().unwrap().clone());
    let text = env.to_string();
    assert_eq!(
        DeviceEnvironment::from_file(&text)
            .context("valid override")?
            .0,
        env.0
    );
    for invalid in [
        String::new(),
        "PU_DOMAIN=example.test\n".into(),
        format!("{text}PU_DOMAIN=twice.test\n"),
        format!("{text}OPTIONS='broken\n"),
        format!("{text}invalid\n"),
    ] {
        assert!(DeviceEnvironment::from_file(&invalid).is_none());
    }
    Ok(())
}

unit_cases! {
    sync account_archive_preserves_font_and_reads_legacy_profiles,
    sync account_migration_archive_authenticates_the_complete_document,
    sync account_migration_archive_limits_plaintext_and_ciphertext,
    sync account_migration_reports_safe_localized_details,
    sync account_migration_marks_external_dashboard_sources_for_rebinding,
    sync account_migration_remaps_only_local_dashboard_destinations,
    sync account_migration_claims_one_slot_per_user_and_ten_per_instance,
    sync unit_environment_override_requires_a_complete_canonical_file,
}
