use anyhow::Result;
use serde_json::json;

use crate::{
    entities::{notifications::NotificationKind, operations::OperationKind},
    interface_adapters::inbound::presentation::{
        notifications::RenderNotification, table::MonospaceTable,
    },
    use_cases::notifications::delivery::NotificationRenderer,
};

const EXPORT: NotificationKind = NotificationKind::Operation(OperationKind::ExportAccount);

fn account_export_key_is_one_complete_result_without_a_body() -> Result<()> {
    let key = "0123456789abcdef".repeat(4);
    let title = "Account Export Key";
    let expected = MonospaceTable::render(&[["Result".into(), key.clone()]], title, [None, None]);
    for payload in [
        json!({"key": key}),
        json!({"key": key, "filename": "pepeunit-legacy.tar.gz.cms"}),
    ] {
        let text = RenderNotification.render(EXPORT, &payload, 128)?;
        assert_eq!(text.small, title);
        assert_eq!(text.table, expected);
        assert!(text.body.is_none());
    }
    Ok(())
}

fn account_export_completion_keeps_the_operation_status() -> Result<()> {
    let text = RenderNotification.render(EXPORT, &json!({"status": "Success"}), 128)?;
    assert_eq!(text.small, "ExportAccount: Success");
    assert!(text.table.contains("Status"));
    assert!(text.table.contains("Success"));
    assert!(text.body.is_none());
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
    let text = RenderNotification.render(kind, &json!({"status":"Error","result":details}), 128)?;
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
        let commands = BotCommand::for_access(&MenuAccess { role, blocked });
        assert_eq!(
            commands
                .iter()
                .any(|entry| matches!(entry.command, TelegramCommand::Alerts)),
            role.is_some()
        );
    }
    Ok(())
}

unit_cases! {
    sync telegram_alerts_command_is_available_to_every_active_account,
    sync account_export_key_is_one_complete_result_without_a_body,
    sync account_export_completion_keeps_the_operation_status,
    sync import_error_keeps_each_repository_and_reason_in_its_own_result,
}
