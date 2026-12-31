use crate::entities::language::Language;
use anyhow::Result;
use serde_json::json;

use crate::{
    entities::{notifications::NotificationKind, operations::OperationKind},
    interface_adapters::inbound::presentation::notifications::RenderNotification,
    use_cases::notifications::delivery::{NotificationRenderer, TelegramAlertText},
};

const EXPORT: NotificationKind = NotificationKind::Operation(OperationKind::ExportAccount);

fn calibration_failures_explain_the_stage_in_the_recipient_language() -> Result<()> {
    let kind = NotificationKind::Operation(OperationKind::Calibration);
    let result = "Could not start the calibration worker. Calibration value unchanged.";
    let payload = json!({"status":"Error", "result":result});
    for (language, reason, unchanged) in [
        (
            Language::Ru,
            "Не удалось запустить процесс калибровки",
            "Значение Q не изменено",
        ),
        (
            Language::En,
            "Could not start the calibration worker",
            "Calibration value unchanged",
        ),
    ] {
        let text = RenderNotification.render(language, kind, &payload, 128)?;
        let cells = text
            .table
            .lines()
            .filter_map(|line| line.split('|').nth(2))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            cells.contains(reason) && cells.contains(unchanged),
            "{cells}"
        );
    }
    assert_eq!(
        Language::Ru.operation_result(
            OperationKind::Calibration,
            "Calibration failed. Previous capacity retained."
        ),
        "Ошибка калибровки. Значение Q не изменено."
    );
    Ok(())
}

fn account_export_key_is_one_complete_result_without_a_body() -> Result<()> {
    let key = "0123456789abcdef".repeat(4);
    let payload = json!({
        "status": "Success", "result": key,
        "start_datetime": "2026-12-01T10:00:00", "finish_datetime": "2026-12-01T10:01:00"
    });
    let text = RenderNotification.render(Language::En, EXPORT, &payload, 96)?;
    assert_eq!(text.small, "ExportAccount: Success");
    assert!(text.table.contains("Export Account"));
    assert!(text.table.contains("Status"));
    assert!(text.table.contains("Success"));
    assert!(text.table.contains("2026-12-01 10:00:00"));
    assert!(text.table.contains("2026-12-01 10:01:00"));
    assert_eq!(text.table.matches(&key).count(), 1);
    assert!(
        text.table
            .lines()
            .any(|line| line.contains("Result") && line.contains(&key))
    );
    assert!(text.body.is_none());
    assert_eq!(
        TelegramAlertText::ExportKey(Language::En, key.clone()).render(8),
        format!("ExportAccount: Success: Key: <code>{key}</code>")
    );
    assert_eq!(TelegramAlertText::Message("normal".into()).render(3), "no…");
    Ok(())
}

fn import_error_keeps_each_repository_and_reason_in_its_own_result() -> Result<()> {
    let kind = NotificationKind::Operation(OperationKind::ImportAccount);
    let details = (1..=12)
        .map(|n| {
            format!("https://example.test/owner/project-{n}.git — Git hosting request timed out")
        })
        .collect::<Vec<_>>()
        .join("\n");
    let text = RenderNotification.render(
        Language::En,
        kind,
        &json!({"status":"Error","result":details}),
        128,
    )?;
    assert_eq!(text.small, "ImportAccount: Error");
    assert!(text.table.contains("Error"));
    assert_eq!(text.table.matches("| Result").count(), 12);
    for n in 1..=12 {
        assert!(text.table.contains(&format!("project-{n}.git")));
    }
    assert_eq!(text.table.matches("timed out").count(), 12);
    assert!(text.body.is_none());
    Ok(())
}

fn telegram_alerts_command_is_available_to_every_active_account() -> Result<()> {
    use crate::entities::identity::UserRole;
    use crate::interface_adapters::inbound::telegram::protocol::{BotCommand, TelegramCommand};
    use crate::use_cases::identity::telegram::MenuAccess;

    for (role, blocked) in [
        (None, false),
        (None, true),
        (Some(UserRole::User), false),
        (Some(UserRole::Admin), false),
        (Some(UserRole::Owner), false),
    ] {
        let commands = BotCommand::for_access(&MenuAccess {
            user: role.map(|role| crate::entities::identity::UserAgent {
                uuid: uuid::Uuid::nil(),
                role,
            }),
            blocked,
            language: Default::default(),
        });
        assert_eq!(
            commands
                .iter()
                .any(|entry| matches!(entry.command, TelegramCommand::Alerts)),
            role.is_some()
        );
    }
    Ok(())
}

fn notices_use_the_recipient_language_and_preserve_machine_output() -> Result<()> {
    use crate::entities::notifications::ActivityNotice;
    assert_eq!(Language::from_code(None), Language::En);
    assert_eq!(Language::from_code(Some("other")), Language::En);
    let resources = json!({"metrics":{"CPU":97.5,"PostgreSQL":92.5,"ClickHouse":96.0,"Network speed":95.0},
        "limits":{"PostgreSQL":10737418240_u64,"ClickHouse":2147483648_u64,"Network speed":104857600_u64}});
    let kind = NotificationKind::Activity(ActivityNotice::InstanceResourceLimit);
    let text = RenderNotification.render(Language::Ru, kind, &resources, 70)?;
    assert!(text.small.contains("CPU: 97,5%") && text.small.contains("порог 90%"));
    let chat = text.telegram.unwrap();
    assert!(chat.contains("PostgreSQL: 92,5% (9,25 из 10,00 ГиБ)"));
    assert!(chat.contains("ClickHouse: 96,0% (1,92 из 2,00 ГиБ)"));
    assert!(chat.contains("95,00 из 100,00 МиБ/с"));
    let english = RenderNotification.render(Language::En, kind, &resources, 80)?;
    assert!(english.table.contains("9.25 of 10.00 GiB"));
    let legacy =
        RenderNotification.render(Language::En, kind, &json!({"metrics":{"RAM":92.25}}), 80)?;
    assert!(legacy.small.contains("above the 90% threshold"));
    let key = "a4".repeat(32);
    let text = RenderNotification.render(
        Language::Ru,
        EXPORT,
        &json!({"status":"Success","result":key}),
        96,
    )?;
    assert_eq!(text.small, "Экспорт аккаунта: Успешно");
    assert!(
        text.table
            .lines()
            .any(|line| line.contains("Результат") && line.contains(&key))
    );
    let tests = "Test input <a>\nPASS case";
    let log = RenderNotification.render(
        Language::Ru,
        NotificationKind::Operation(OperationKind::IntegrationTests),
        &json!({"status":"Success","result":tests}),
        96,
    )?;
    assert_eq!(log.body.as_deref(), Some(tests));
    assert!(log.table.contains("Успешно"));
    Ok(())
}

fn pending_instance_notice_uses_a_fingerprint_without_a_link() -> Result<()> {
    let kind = NotificationKind::from_wire("FederationPending").unwrap();
    let hash = format!("abcdef0{}7654321", "1".repeat(50));
    let data = json!({"instance_key_hash":hash,"url":"https://peer.example"});
    for (lang, title, action) in [
        (Language::En, "New instance detected", "Moderation"),
        (Language::Ru, "Обнаружен новый инстанс", "Модерация"),
    ] {
        let text = RenderNotification.render(lang, kind, &data, 48)?;
        assert_eq!(text.small, format!("{title} abcdef0…7654321"));
        for content in [text.table, text.telegram.unwrap()] {
            assert!(content.contains(action) && content.contains("abcdef0…7654321"));
            assert!(!content.contains("peer.example"));
        }
        assert!(text.body.is_none());
        assert!(
            crate::entities::notifications::NotificationContext::from_payload(kind, &data)
                .is_none()
        );
    }
    Ok(())
}

unit_cases! {
    sync calibration_failures_explain_the_stage_in_the_recipient_language,
    sync pending_instance_notice_uses_a_fingerprint_without_a_link,
    sync notices_use_the_recipient_language_and_preserve_machine_output,
    sync telegram_alerts_command_is_available_to_every_active_account,
    sync account_export_key_is_one_complete_result_without_a_body,
    sync import_error_keeps_each_repository_and_reason_in_its_own_result,
}
