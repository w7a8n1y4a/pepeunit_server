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
    assert_eq!(hosts.len(), 4);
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
    assert_eq!(balance.base_message_price_wei.as_deref(), Some("10"));
    assert_eq!(balance.base_storage_price_wei.as_deref(), Some("100"));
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
    assert!(balance.base_message_price_wei.is_none());
    assert!(balance.base_storage_price_wei.is_none());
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

async fn billing_history_filters_before_count_and_preserves_signed_adjustments() -> Result<()> {
    use crate::use_cases::{billing::transactions::*, pagination::SortOrder};
    let db = TestDatabase::new().await?;
    let owner_uuid = db.register(&TestDatabase::key()?).await?.uuid;
    let user_uuid = db.register(&TestDatabase::key()?).await?.uuid;
    let owner = Agent::User(UserAgent {
        uuid: owner_uuid,
        role: UserRole::Owner,
    });
    let user = Agent::User(UserAgent {
        uuid: user_uuid,
        role: UserRole::User,
    });
    let admin = Agent::User(UserAgent {
        uuid: owner_uuid,
        role: UserRole::Admin,
    });
    sqlx::query(
        "UPDATE instance_settings SET pu_ff_billing_enable=true,pu_billing_resource_price=2400,
            pu_billing_eth_address='0x1111111111111111111111111111111111111111',
            pu_billing_calibrated_ops_per_second=1000, pu_billing_calibrated_at=now(),
            pu_instance_pg_size_limit=50000000000, pu_instance_cc_size_limit=50000000000",
    )
    .execute(&db.sql)
    .await?;
    sqlx::query("UPDATE users SET login='Alice',billing_daily_limit_wei=100,is_billing_bonus_only=false WHERE uuid=$1")
        .bind(user_uuid).execute(&db.sql).await?;
    sqlx::query(
        "INSERT INTO billing_eth_deposits VALUES
        (1,'aaa',1,'hash','old','to',100,now(),$1),
        (1,'payment-bbb',2,'hash','new','to',2,now(),$1),
        (1,'ccc',3,'hash','new','to',9007199254740993,now(),NULL)",
    )
    .bind(user_uuid)
    .execute(&db.sql)
    .await?;

    let credit = GiveBonus(db.store.clone());
    for invalid in ["0", "-0", "--1", "-01", "-1.2", "-"] {
        assert!(
            credit
                .execute(&owner, owner_uuid, invalid.into())
                .await
                .is_err()
        );
    }
    assert!(
        credit
            .execute(&admin, user_uuid, "-1".into())
            .await
            .is_err()
    );
    credit.execute(&owner, owner_uuid, "2".into()).await?;
    credit.execute(&owner, owner_uuid, "-5".into()).await?;
    assert_eq!(db.store.balance(owner_uuid).await?.bonus_balance_wei, "-3");
    credit.execute(&owner, user_uuid, "-10".into()).await?;
    let hour = Utc::now().duration_trunc(TimeDelta::hours(1))?;
    sqlx::query("UPDATE billing_schedule SET next_hour=$1")
        .bind(hour)
        .execute(&db.sql)
        .await?;
    db.store.open_hour(hour).await?;
    db.store
        .settle(
            hour,
            usage(user_uuid),
            vec![Some(Rate::PRECISION as i64); 60],
        )
        .await?;
    db.store.open_hour(hour + TimeDelta::hours(1)).await?;
    db.store
        .settle(hour + TimeDelta::hours(1), usage(user_uuid), vec![None; 60])
        .await?;
    let balance = db.store.balance(user_uuid).await?;
    assert_eq!(balance.main_balance_wei, "92");
    assert_eq!(balance.bonus_balance_wei, "-10");

    use crate::use_cases::identity::accounts::{ListUsers, UserFilter};
    use crate::use_cases::pagination::PageRequest;
    AssignInstanceOwner(db.store.clone())
        .execute(owner_uuid)
        .await?;
    let list = ListUsers(db.store.clone());
    let stale_owner = Agent::User(UserAgent {
        uuid: user_uuid,
        role: UserRole::Owner,
    });
    for (reader, visible) in [
        (&owner, true),
        (&admin, false),
        (&user, false),
        (&stale_owner, false),
    ] {
        let page = list
            .execute(
                reader,
                UserFilter {
                    uuids: vec![owner_uuid, user_uuid],
                    search: String::new(),
                    roles: vec!["User".into(), "Owner".into()],
                    statuses: vec!["Active".into()],
                    order: SortOrder::Ascending,
                },
                PageRequest::default(),
                10,
            )
            .await?;
        assert_eq!(page.total_count, 2);
        assert_eq!(page.items.len(), 2);
        for entry in page.items {
            assert_eq!(entry.balance.is_some(), visible);
            if let Some(funds) = entry.balance {
                let actual = db.store.balance(entry.profile.uuid).await?;
                assert_eq!(funds.bonus_balance_wei, actual.bonus_balance_wei);
                assert_eq!(funds.main_balance_wei, actual.main_balance_wei);
            }
        }
    }

    let hash: String = sqlx::query_scalar("SELECT hash_public_key FROM users WHERE uuid=$1")
        .bind(user_uuid)
        .fetch_one(&db.sql)
        .await?;
    let mark = format!("{}-{}", &hash[..6], &hash[hash.len() - 6..]);
    let history = ReadTransactions(db.store.clone());
    let query = |kind, group_by| TransactionFilter {
        kind,
        group_by,
        group: None,
        search: String::new(),
        sort: SortBy::Amount,
        order: SortOrder::Descending,
    };
    let page = || Page {
        offset: 0,
        limit: 10,
    };
    let deposits = || query(TransactionKind::Deposits, GroupBy::None);
    assert!(
        history
            .execute(&user, true, deposits(), page())
            .await
            .is_err()
    );
    let result = history
        .execute(
            &user,
            false,
            deposits(),
            Page {
                offset: 1,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(result.total_count, 2);
    assert_eq!(result.items[0].amount_wei, "2");
    let all = history.execute(&admin, true, deposits(), page()).await?;
    assert_eq!(all.total_count, 3);
    assert_eq!(all.items[0].amount_wei, "9007199254740993");
    assert_eq!(all.items[0].user_uuid, None);
    for (search, count) in [
        ("ALICE", 2),
        (mark.as_str(), 2),
        ("old", 1),
        ("PAYMENT-BBB", 1),
        ("new", 2),
        ("%", 0),
    ] {
        let result = history
            .execute(
                &owner,
                true,
                TransactionFilter {
                    search: search.into(),
                    ..deposits()
                },
                Page {
                    limit: 1,
                    offset: 10,
                },
            )
            .await?;
        assert_eq!(result.total_count, count);
        assert!(result.items.is_empty());
    }
    for (group_by, expected) in [
        (GroupBy::Wallet, "9007199254740995"),
        (GroupBy::User, "102"),
    ] {
        let groups = history
            .execute(
                &admin,
                true,
                query(TransactionKind::Deposits, group_by),
                page(),
            )
            .await?;
        assert_eq!(groups.total_count, 2);
        let group = groups
            .items
            .iter()
            .find(|g| g.operation_count == 2)
            .unwrap();
        assert_eq!(group.amount_wei, expected);
        let detail = history
            .execute(
                &owner,
                true,
                TransactionFilter {
                    group: group.group_key.clone(),
                    group_by,
                    ..deposits()
                },
                page(),
            )
            .await?;
        assert_eq!(detail.total_count, 2);
        assert!(
            detail.items.iter().all(
                |r| r.group_key.is_none() && matches!(r.details, Some(Details::Deposit { .. }))
            )
        );
    }
    for (account, instance) in [(&user, false), (&admin, true)] {
        for group in [GroupBy::None, GroupBy::Day] {
            let debits = history
                .execute(
                    account,
                    instance,
                    query(TransactionKind::Hours, group),
                    page(),
                )
                .await?;
            assert_eq!(debits.total_count, 1);
            assert_eq!(debits.items[0].operation_count, 1);
            assert_eq!(debits.items[0].amount_wei, "10");
        }
    }
    let changes = history
        .execute(
            &owner,
            false,
            query(TransactionKind::Bonuses, GroupBy::None),
            page(),
        )
        .await?;
    assert_eq!(changes.total_count, 2);
    assert_eq!(changes.items[1].amount_wei, "-5");
    Ok(())
}

cases! {async billing_closes_once_and_uses_a_single_user_limit, async billing_history_filters_before_count_and_preserves_signed_adjustments,}
