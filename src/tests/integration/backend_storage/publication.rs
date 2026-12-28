use super::*;

async fn peer_management_filters_blocked_peers_before_counting_and_paging() -> Result<()> {
    let database = TestDatabase::new().await?;
    let actor = |role| {
        Agent::User(UserAgent {
            uuid: Uuid::new_v4(),
            role,
        })
    };
    let owner = actor(UserRole::Owner);
    let admin = actor(UserRole::Admin);
    let user = actor(UserRole::User);
    let register = RegisterPeer(database.store.clone());
    let change = ChangePeerTrust(database.store.clone());
    let read = ReadPeer(database.store.clone());
    let list = ReadPeers(database.store.clone());
    let addresses = ReadPeerAddresses(database.store.clone());
    let page = |offset: i32| PageRequest {
        offset: Some(offset.into()),
        limit: Some(1.into()),
    };
    let statuses = PeerTrust::ALL.map(|status| status.as_wire().to_owned());
    assert!(register.execute(&user, "https://a.example").await.is_err());
    let first = register.execute(&admin, "https://A.example/").await?;
    assert_eq!(first.url, "https://a.example");
    assert_eq!(first.trust_status, PeerTrust::New);
    assert!(register.execute(&owner, &first.url).await.is_err());
    let blocked = register.execute(&owner, "https://b.example").await?;
    let last = register.execute(&admin, "https://c.example").await?;
    assert!(
        change
            .execute(
                &admin,
                blocked.uuid,
                PeerTrust::Blocking,
                None,
                Some("Other")
            )
            .await
            .is_err()
    );
    assert!(
        change
            .execute(&owner, blocked.uuid, PeerTrust::Blocking, None, None)
            .await
            .is_err()
    );
    change
        .execute(
            &owner,
            blocked.uuid,
            PeerTrust::Blocking,
            None,
            Some("Other"),
        )
        .await?;
    sqlx::query("UPDATE peers SET last_collection_error='Diagnostic' WHERE uuid=$1")
        .bind(first.uuid)
        .execute(&database.sql)
        .await?;
    assert!(read.execute(&user, blocked.uuid).await.is_err());
    assert_eq!(
        read.execute(&admin, blocked.uuid)
            .await?
            .block_reason
            .as_deref(),
        Some("Other")
    );
    assert_eq!(
        read.execute(&admin, first.uuid)
            .await?
            .last_collection_error
            .as_deref(),
        Some("Diagnostic")
    );
    assert!(
        read.execute(&user, first.uuid)
            .await?
            .last_collection_error
            .is_none()
    );
    assert!(
        list.execute(&Agent::Bot, &statuses, page(0), 50)
            .await
            .is_err()
    );
    let visible = list.execute(&user, &statuses, page(1), 50).await?;
    assert_eq!(visible.total_count, 2);
    assert_eq!(visible.items[0].uuid, last.uuid);
    let all = list.execute(&admin, &statuses, page(1), 50).await?;
    assert_eq!(all.total_count, 3);
    assert_eq!(all.items[0].uuid, blocked.uuid);
    let urls = addresses.execute(page(1), 50).await?;
    assert_eq!(urls.total_count, 2);
    assert_eq!(urls.items, [last.url]);
    assert!(database.store.trusted_peers().await?.is_empty());
    Ok(())
}

async fn counts_successfully_collected_peer_versions_without_the_local_address() -> Result<()> {
    const LOCAL: &str = "https://local.test/api/v1/instance";
    let database = TestDatabase::new().await?;
    for (host, trust, status, version) in [
        ("local", "Trust", "Success", "1.6.0"),
        ("first", "Trust", "Success", "1.6.0"),
        ("second", "Trust", "Success", "1.6.0"),
        ("third", "Trust", "Success", "1.7.0"),
        ("down", "Trust", "Timeout", "1.7.0"),
        ("blocked", "Blocking", "Success", "1.7.0"),
        ("pending", "Pending", "Success", "1.7.0"),
        ("no-version", "Trust", "Success", ""),
    ] {
        sqlx::query(
            "INSERT INTO peers (uuid, url, trust_status, last_collection_status, state,
             consecutive_success_count, create_datetime)
             VALUES ($1, $2, $3, $4, $5, 0, $6)",
        )
        .bind(Uuid::new_v4())
        .bind(format!("https://{host}.test/api/v1/instance"))
        .bind(trust)
        .bind(status)
        .bind(sqlx::types::Json(serde_json::json!({"version": version})))
        .bind(Utc::now().naive_utc())
        .execute(&database.sql)
        .await?;
    }
    assert_eq!(
        database.store.active_peer_version_counts(LOCAL).await?,
        [("1.6.0".to_owned(), 2), ("1.7.0".to_owned(), 1)].into()
    );
    Ok(())
}

async fn stores_only_the_latest_observation_for_each_retained_utc_day() -> Result<()> {
    let database = TestDatabase::new().await?;
    let today: NaiveDate =
        sqlx::query_scalar("SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date")
            .fetch_one(&database.sql)
            .await?;
    let yesterday = today - TimeDelta::days(1);
    let first = today - TimeDelta::days(89);
    let expired = first - TimeDelta::days(1);
    let observation = |day: NaiveDate, hour| day.and_hms_opt(hour, 0, 0).unwrap().and_utc();
    let previous = BTreeMap::from([("1.5.0".to_owned(), 2)]);
    for day in [yesterday, expired, first] {
        sqlx::query(
            "INSERT INTO federation_version_days (day, observed_at, counts) VALUES ($1, $2, $3)",
        )
        .bind(day)
        .bind(observation(day, 12))
        .bind(sqlx::types::Json(&previous))
        .execute(&database.sql)
        .await?;
    }
    let old = BTreeMap::from([("1.5.0".to_owned(), 1), ("1.6.0".to_owned(), 1)]);
    let latest = BTreeMap::from([("1.6.0".to_owned(), 3)]);
    for (day, hour, counts) in [
        (yesterday, 18, &latest),
        (today, 8, &old),
        (today, 18, &latest),
        (today, 12, &old),
    ] {
        database
            .store
            .record_version_day(observation(day, hour), counts, first)
            .await?;
    }
    let rows = database.store.version_days(expired, today).await?;
    assert_eq!(
        rows.into_iter()
            .map(|row| (row.date, row.counts))
            .collect::<Vec<_>>(),
        [
            (first, previous.clone()),
            (yesterday, previous),
            (today, latest)
        ]
    );
    assert_eq!(
        database
            .store
            .version_days(yesterday, yesterday)
            .await?
            .len(),
        1
    );
    Ok(())
}

async fn publication_keeps_latest_test_and_restart_results_independent() -> Result<()> {
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(user).await?;
    sqlx::query("UPDATE repo SET is_public_repository = false WHERE uuid = $1")
        .bind(repo)
        .execute(&database.sql)
        .await?;
    let metrics = ReadInstanceMetrics::new(database.store.clone());
    assert_eq!(metrics.execute(true).await?.repo_count, 0);
    assert_eq!(metrics.execute(false).await?.repo_count, 1);
    let mut publisher = PublishInstance::new(
        database.store.clone(),
        InstanceDescriptor {
            version: "1.7.0",
            license: "",
            swagger: String::new(),
            mqtt_host: "local.test".into(),
            mqtt_port: 1883,
            mqtt_secure: false,
        },
        "https://local.test".into(),
    );
    let empty = publisher.execute().await?.instance.state;
    assert!(empty.last_successful_start_datetime.is_none());
    assert!(empty.integration_tests_datetime.is_none());
    let restart = Utc::now().date_naive().and_hms_opt(1, 0, 0).unwrap();
    let tests = restart + TimeDelta::hours(1);
    sqlx::query(
        "INSERT INTO operation_tasks (uuid, creator_uuid, task_type, status, create_datetime, start_datetime, finish_datetime, result)
         VALUES (gen_random_uuid(), $1, 'RebootInstance', 'Success', $2, $2, $2, NULL),
                (gen_random_uuid(), $1, 'IntegrationTests', 'Success', $2, $2, $2, NULL),
                (gen_random_uuid(), $1, 'IntegrationTests', 'Error', $3, $3, $3, '=== 3 passed, 1 failed in 2s ==='),
                (gen_random_uuid(), $1, 'IntegrationTests', 'Running', $3, NULL, NULL, NULL)",
    ).bind(user).bind(restart).bind(tests).execute(&database.sql).await?;
    let state = publisher.execute().await?.instance.state;
    assert_eq!(
        state.last_successful_start_datetime,
        Some(restart.and_utc())
    );
    assert_eq!(state.integration_tests_datetime, Some(tests.and_utc()));
    assert_eq!(state.integration_tests_success_percentage, Some(75.0));
    assert!(matches!(
        state.integration_tests_status,
        Some(crate::entities::instances::IntegrationTestsStatus::Warning)
    ));
    database
        .store
        .start_operation(user, OperationKind::RebootInstance, tests)
        .await?;
    let state = publisher.execute().await?.instance.state;
    assert!(state.last_successful_start_datetime.is_none());
    assert_eq!(state.integration_tests_success_percentage, Some(75.0));
    Ok(())
}

async fn stores_hourly_device_counts_from_recently_successful_trusted_peers() -> Result<()> {
    let database = TestDatabase::new().await?;
    let through = Utc::now()
        .date_naive()
        .and_hms_opt(9, 0, 0)
        .unwrap()
        .and_utc()
        - TimeDelta::days(2);
    let since = through - TimeDelta::hours(24);
    let first_metrics = serde_json::json!({
        "metrics": {"unit_count": 2, "user_count": 5, "unit_io_count": 7, "link_count": 13}
    });
    let second_metrics = serde_json::json!({
        "metrics": {"unit_count": 3, "user_count": 4, "unit_io_count": 11, "link_count": 17}
    });
    let malformed = serde_json::json!({
        "metrics": {
            "unit_count": 1.25,
            "user_count": "90",
            "unit_io_count": -2,
            "link_count": u64::MAX,
        }
    });
    for (host, trust, status, success_at, state) in [
        (
            "first",
            "Trust",
            "Success",
            Some(since),
            Some(&first_metrics),
        ),
        (
            "last",
            "Trust",
            "Timeout",
            Some(through),
            Some(&second_metrics),
        ),
        (
            "invalid",
            "Trust",
            "Success",
            Some(through),
            Some(&malformed),
        ),
        ("absent", "Trust", "Success", Some(through), None),
        (
            "pending",
            "Pending",
            "Success",
            Some(through),
            Some(&first_metrics),
        ),
        (
            "blocked",
            "Blocking",
            "Success",
            Some(through),
            Some(&first_metrics),
        ),
        (
            "expired",
            "Trust",
            "Success",
            Some(since - TimeDelta::microseconds(1)),
            Some(&first_metrics),
        ),
        (
            "future",
            "Trust",
            "Success",
            Some(through + TimeDelta::microseconds(1)),
            Some(&first_metrics),
        ),
        ("never", "Trust", "Error", None, Some(&first_metrics)),
    ] {
        sqlx::query(
            "INSERT INTO peers (uuid, url, trust_status, last_collection_status,
             last_success_datetime, state, consecutive_success_count, create_datetime)
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7)",
        )
        .bind(Uuid::new_v4())
        .bind(format!("https://{host}.test/api/v1/instance"))
        .bind(trust)
        .bind(status)
        .bind(success_at.map(|at| at.naive_utc()))
        .bind(state.map(sqlx::types::Json))
        .bind(since.naive_utc())
        .execute(&database.sql)
        .await?;
    }
    let metrics = database
        .store
        .active_peer_metrics(since, through, None)
        .await?;
    assert_eq!(
        (
            metrics.instances,
            metrics.devices,
            metrics.users,
            metrics.links
        ),
        (4, 5, 9, 30)
    );

    let first = through - TimeDelta::hours(167);
    let expired = first - TimeDelta::hours(1);
    for (hour, count, cutoff) in [
        (expired, 3, expired),
        (through, metrics.devices, first),
        (first, 4, first),
        (through, 99, first),
    ] {
        database
            .store
            .record_device_hour(hour, count, cutoff)
            .await?;
    }
    let history = database.store.device_history(expired, through).await?;
    assert_eq!(
        history
            .into_iter()
            .map(|point| (point.timestamp, point.count))
            .collect::<Vec<_>>(),
        [(first, 4), (through, 5)]
    );

    const LOCAL: &str = "https://local.test/api/v1/instance";
    let mut snapshot = PublishInstance::new(
        database.store.clone(),
        InstanceDescriptor {
            version: "1.6.0",
            license: "",
            swagger: String::new(),
            mqtt_host: "local.test".into(),
            mqtt_port: 1883,
            mqtt_secure: false,
        },
        LOCAL.into(),
    )
    .execute()
    .await?;
    let response = serde_json::to_value(&snapshot.instance)?;
    for field in ["name", "description", "telegram_bot"] {
        assert!(response.get(field).is_none());
    }
    assert!(!snapshot.instance.image_bin.is_empty());
    snapshot.instance.feature_flags.pu_ff_federation_enable = true;
    let dashboard = || ReadPublicDashboard::new(database.store.clone(), LOCAL.into());
    assert_eq!(
        dashboard()
            .execute(&snapshot)
            .await?
            .statistics
            .connections_percent,
        None
    );

    sqlx::query(
        "UPDATE peers SET last_success_datetime = $1
         WHERE url IN ('https://first.test/api/v1/instance', 'https://last.test/api/v1/instance')",
    )
    .bind((Utc::now() - TimeDelta::minutes(1)).naive_utc())
    .execute(&database.sql)
    .await?;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.devices, 5);
    assert_eq!(report.statistics.connections_percent, Some(600.0));

    snapshot.instance.metrics.unit_count = 10;
    sqlx::query(
        "INSERT INTO peers (uuid, url, trust_status, last_collection_status,
         last_success_datetime, state, consecutive_success_count, create_datetime)
         VALUES ($1, $2, 'Trust', 'Success', $3, $4, 1, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(LOCAL)
    .bind((Utc::now() - TimeDelta::minutes(1)).naive_utc())
    .bind(sqlx::types::Json(&first_metrics))
    .execute(&database.sql)
    .await?;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.devices, 15);
    assert_eq!(report.instances[0].unit_count, Some(10));

    snapshot.instance.feature_flags.pu_ff_federation_enable = false;
    let report = dashboard().execute(&snapshot).await?;
    assert_eq!(report.statistics.active_instances, 1);
    assert_eq!(report.statistics.devices, 10);
    assert_eq!(report.instances.len(), 1);
    Ok(())
}

cases! {
    async peer_management_filters_blocked_peers_before_counting_and_paging,
    async counts_successfully_collected_peer_versions_without_the_local_address,
    async stores_only_the_latest_observation_for_each_retained_utc_day,
    async publication_keeps_latest_test_and_restart_results_independent,
    async stores_hourly_device_counts_from_recently_successful_trusted_peers,
}
