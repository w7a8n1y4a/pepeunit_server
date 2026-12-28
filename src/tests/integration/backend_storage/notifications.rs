use super::*;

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

cases! {
    async retired_operation_notices_do_not_break_firmware_history,
    async export_delivery_sends_only_one_complete_key_to_the_linked_chat,
    async pending_notifications_skip_locked_rows_and_keep_terminal_reports,
}
