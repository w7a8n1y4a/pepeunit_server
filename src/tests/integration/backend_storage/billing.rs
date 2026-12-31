use super::*;
use crate::entities::billing::Rate;
use crate::use_cases::{
    billing::{Accounts, Announce, GiveBonus, History, Ledger, ReadHistory, SavePreferences},
    instances::metering::{HourUsage, UserUsage},
    pagination::Page,
};
use chrono::DurationRound;
use serde_json::json;

fn usage(user_uuid: Uuid) -> HourUsage {
    HourUsage {
        minute_multipliers: [Some(1.); 60],
        users: vec![UserUsage {
            user_uuid,
            weighted_messages: 1800,
            stored_bytes: 50_000_000,
        }],
    }
}

async fn billing_closes_once_and_uses_a_single_user_limit() -> Result<()> {
    let db = TestDatabase::new().await?;
    let owner_uuid = db.register(&TestDatabase::key()?).await?.uuid;
    let owner = Agent::User(UserAgent {
        uuid: owner_uuid,
        role: UserRole::Owner,
    });
    let id = db.register(&TestDatabase::key()?).await?.uuid;
    let user = Agent::User(UserAgent {
        uuid: id,
        role: UserRole::User,
    });
    let store = &db.store;
    assert!(!store.instance_settings().await?.is_billing_initialized);
    let defaults: Vec<String> =
        sqlx::query_scalar("SELECT pu_billing_eth_rpc_urls FROM instance_settings")
            .fetch_one(&db.sql)
            .await?;
    let hosts = defaults
        .iter()
        .filter(|url| url.starts_with("https://"))
        .filter_map(|url| crate::entities::ethereum::rpc_host(url))
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(hosts.len(), 10);
    assert_eq!(hosts.len(), defaults.len());
    let change = ChangeInstanceSettings {
        store: store.clone(),
        documents: SettingsDocuments::new()?,
        notifier: NoProcessor,
    };
    let patch = |v: serde_json::Value| InstanceSettingsChanges(v.as_object().unwrap().clone());
    let billing = json!({
        "pu_ff_billing_enable":true,"pu_ff_registration_enable":false,
        "pu_billing_resource_price":"2400","pu_billing_daily_bonus_credits":"7",
        "pu_billing_eth_address":"0x1111111111111111111111111111111111111111",
        "pu_billing_eth_rpc_urls":["http://127.0.0.1:1","http://127.0.0.2:1"],
        "pu_instance_pg_size_limit":50000000000i64,
        "pu_instance_cc_size_limit":50000000000i64,
    });
    assert!(
        change
            .execute(&owner, patch(billing.clone()))
            .await
            .is_err()
    );
    use crate::entities::operations::calibration::{
        CalibrationReport, CalibrationStep, StopReason,
    };
    let job = CreateOperation(store.clone())
        .execute(owner_uuid, OperationKind::Calibration)
        .await?;
    let mut report = CalibrationReport::default();
    report.steps.push(CalibrationStep {
        messages_per_second: 500,
        ..Default::default()
    });
    report.finish(StopReason::MqttDelivery);
    store.finish_calibration(job, &report).await?;
    let history = store.calibration_history().await?;
    assert_eq!(history.calibrated_ops_per_second, Some(1000));
    assert_eq!(history.runs.len(), 1);
    assert_eq!(history.runs[0].operation_uuid, job);
    assert_eq!(
        history.runs[0].report.stop_reason,
        Some(StopReason::MqttDelivery)
    );
    assert_eq!(history.runs[0].finished_at, history.calibrated_at);
    report.finish(StopReason::Save);
    assert!(store.finish_calibration(job, &report).await.is_err());
    assert_eq!(
        store.calibration_history().await?.calibrated_ops_per_second,
        Some(1000)
    );
    for urls in [
        json!(["https://one.example"]),
        json!(["https://one.example/a", "https://ONE.example.:9443/b"]),
    ] {
        let mut invalid = billing.clone();
        invalid["pu_billing_eth_rpc_urls"] = urls;
        assert!(change.execute(&owner, patch(invalid)).await.is_err());
    }
    change.execute(&owner, patch(billing)).await?;
    let initial = store.instance_settings().await?;
    assert_eq!(initial.billing_daily_bonus_wei.as_deref(), Some("7"));
    assert!(initial.billing_message_price_wei.is_none());
    assert!(
        matches!(db.register(&TestDatabase::key()?).await,Err(ApplicationError::Fault(e)) if e.code==ErrorCode::RegistrationClosed)
    );
    let balance = store.balance(id).await?;
    assert_eq!(balance.billing_daily_limit_wei, "7");
    assert_eq!(balance.bonus_balance_wei, "7");
    assert!(balance.is_billing_bonus_only && store.billing_allows(id));
    sqlx::query("INSERT INTO billing_eth_deposits VALUES(1,'first',1,'hash','from','to',100,now(),$1),(1,'other',1,'hash','other','to',1000,now(),NULL)").bind(id).execute(&db.sql).await?;
    let prefs = SavePreferences(store.clone());
    prefs.execute(&user, false, "14".into()).await?;
    let today = Utc::now().duration_trunc(TimeDelta::days(1))?;
    let hour = today - TimeDelta::hours(3);
    sqlx::query(
        "UPDATE billing_schedule SET next_hour=$1,last_bonus_day=($1 AT TIME ZONE 'UTC')::date",
    )
    .bind(hour)
    .execute(&db.sql)
    .await?;
    store.open_hour(hour).await?;
    store.save_minute(hour, Rate::PRECISION as i64).await?;
    let saved: String = sqlx::query_scalar(
        "SELECT trim_scale(minute_multipliers[1])::text FROM billing_rate_hours WHERE hour_utc=$1",
    )
    .bind(hour)
    .fetch_one(&db.sql)
    .await?;
    assert_eq!(saved, "1");
    let minutes = || vec![Some(Rate::PRECISION as i64); 60];
    let (a, b) = tokio::join!(
        store.settle(hour, usage(id), minutes()),
        store.settle(hour, usage(id), minutes())
    );
    a?;
    b?;
    let balance = store.balance(id).await?;
    assert_eq!(balance.bonus_balance_wei, "0");
    assert_eq!(balance.main_balance_wei, "97");
    let prices = store.instance_settings().await?;
    assert!(prices.is_billing_initialized);
    assert_eq!(prices.billing_message_price_wei.as_deref(), Some("10"));
    assert_eq!(prices.billing_storage_price_wei.as_deref(), Some("100"));
    assert_eq!(prices.billing_daily_bonus_wei.as_deref(), Some("7"));
    let next = hour + TimeDelta::hours(1);
    store.open_hour(next).await?;
    store.settle(next, usage(id), minutes()).await?;
    assert_eq!(store.balance(id).await?.main_balance_wei, "93");
    let next = next + TimeDelta::hours(1);
    store.open_hour(next).await?;
    store.settle(next, usage(id), vec![None; 60]).await?;
    let history = ReadHistory(store.clone());
    let rows = history
        .execute(
            &user,
            History::Hours,
            Page {
                limit: 20,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["calculated_wei"], "0");
    assert_eq!(rows[1]["main_debit_wei"], "4");
    assert_eq!(rows[2]["bonus_debit_wei"], "7");
    assert_eq!(rows[2]["main_debit_wei"], "3");
    let incoming = history
        .execute(
            &user,
            History::Deposits,
            Page {
                limit: 20,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(incoming.len(), 1);
    assert_eq!(incoming[0]["amount_wei"], "100");
    store.replenish(today).await?;
    assert_eq!(store.balance(id).await?.bonus_balance_wei, "7");
    store.open_hour(today).await?;
    store.settle(today, usage(id), minutes()).await?;
    store.replenish(today).await?;
    let balance = store.balance(id).await?;
    assert_eq!(balance.bonus_balance_wei, "0");
    assert_eq!(balance.spent_today_wei, "10");
    assert_eq!(balance.main_balance_wei, "90");
    prefs.execute(&user, false, "9".into()).await?;
    assert!(!store.billing_allows(id));
    let bonus = GiveBonus(store.clone());
    assert!(bonus.execute(&user, id, "20".into()).await.is_err());
    bonus.execute(&owner, id, "20".into()).await?;
    assert!(!store.billing_allows(id));
    prefs.execute(&user, false, "11".into()).await?;
    assert!(store.billing_allows(id));
    change
        .execute(&owner, patch(json!({"pu_billing_resource_price":"2401"})))
        .await?;
    assert!(store.balance(id).await?.is_billing_bonus_only);
    prefs.execute(&user, true, "0".into()).await?;
    assert!(!store.billing_allows(id));
    store.replenish(today + TimeDelta::days(1)).await?;
    assert_eq!(store.balance(id).await?.bonus_balance_wei, "20");
    let mut disabling = db.sql.begin().await?;
    sqlx::query("UPDATE instance_settings SET pu_ff_billing_enable=false")
        .execute(&mut *disabling)
        .await?;
    let writes = async {
        tokio::join!(
            prefs.execute(&user, false, "71".into()),
            bonus.execute(&owner, id, "25".into())
        )
    };
    tokio::pin!(writes);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut writes)
            .await
            .is_err()
    );
    disabling.commit().await?;
    let (saved, granted) = writes.await;
    assert!(
        matches!(saved, Err(ApplicationError::Fault(e)) if e.code == ErrorCode::FeatureDisabled)
    );
    assert!(
        matches!(granted, Err(ApplicationError::Fault(e)) if e.code == ErrorCode::FeatureDisabled)
    );
    sqlx::query("UPDATE instance_settings SET pu_ff_billing_enable=true")
        .execute(&db.sql)
        .await?;
    change
        .execute(&owner, patch(json!({"pu_ff_billing_enable":false})))
        .await?;
    assert!(store.billing_allows(id));
    let archive = store.instance_settings().await?;
    assert!(archive.is_billing_initialized);
    assert!(!archive.flags.pu_ff_billing_enable);
    assert!(archive.billing_daily_bonus_wei.is_none());
    assert!(
        archive.billing_message_price_wei.is_none() && archive.billing_storage_price_wei.is_none()
    );
    assert!(
        matches!(prefs.execute(&user, false, "77".into()).await, Err(ApplicationError::Fault(e)) if e.code == ErrorCode::FeatureDisabled)
    );
    assert!(
        matches!(bonus.execute(&owner, id, "24".into()).await, Err(ApplicationError::Fault(e)) if e.code == ErrorCode::FeatureDisabled)
    );
    let balance = store.balance(id).await?;
    assert!(!balance.is_billing_enabled);
    assert!(balance.is_billing_bonus_only);
    assert_eq!(balance.billing_daily_limit_wei, "0");
    assert_eq!(balance.bonus_balance_wei, "20");
    assert_eq!(
        history
            .execute(
                &user,
                History::Deposits,
                Page {
                    limit: 20,
                    offset: 0
                }
            )
            .await?,
        incoming
    );
    Announce(store.clone())
        .execute(&owner, "Planned maintenance".into())
        .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM notifications WHERE type='OwnerAnnouncement'"
        )
        .fetch_one(&db.sql)
        .await?,
        2
    );
    Ok(())
}

cases! {async billing_closes_once_and_uses_a_single_user_limit,}
