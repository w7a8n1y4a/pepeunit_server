use super::*;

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

cases! {
    async scheduled_reports_are_delivered_once_per_recipient_and_slot,
}
