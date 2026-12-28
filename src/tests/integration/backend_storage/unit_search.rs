use super::*;

async fn unit_metadata_is_searchable_and_status_filters_are_creator_only() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let viewer = database.register(&TestDatabase::key()?).await?.uuid;
    let creator_agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let owner = Agent::User(UserAgent {
        uuid: viewer,
        role: UserRole::Owner,
    });
    let repo = database.local_repo(creator).await?;
    let hidden = database
        .local_unit(creator, repo, "hidden", Visibility::Private)
        .await?;
    let visible = database
        .local_unit(creator, repo, "public", Visibility::Public)
        .await?;
    let internal = database
        .local_unit(creator, repo, "internal", Visibility::Internal)
        .await?;
    let granted = database
        .local_unit(creator, repo, "granted", Visibility::Private)
        .await?;

    sqlx::query(
        "UPDATE units SET firmware_update_status = 'Error', unit_state_dict = $2 WHERE uuid = $1",
    )
    .bind(hidden)
    .bind(r#"{"pu_tag_version":"v1","memory":{"ram_free":10,"ram_size":100}}"#)
    .execute(&database.sql)
    .await?;
    let overview = ReadUnitOverview(&database.store);
    let mine = overview.execute(&creator_agent).await?;
    assert_eq!(mine.total, 4);
    assert_eq!(mine.update_failed, 1);
    assert_eq!(mine.low_memory, 1);
    assert_eq!(mine.memory_reporting, 1);
    assert_eq!(mine.offline, 0);
    assert_eq!(mine.needs_attention, 1);
    assert_eq!(mine.attention.first().map(|unit| unit.uuid), Some(hidden));
    assert_eq!(overview.execute(&owner).await?.total, 0);

    let update = database
        .repository_tag(
            repo,
            "update",
            "updated manifest",
            &[FirmwareAsset {
                name: "linux".into(),
                url: "https://example.test/update/linux".into(),
            }],
        )
        .await?;
    sqlx::query(
        "UPDATE units SET current_repository_tag_uuid = target_repository_tag_uuid,
         target_repository_tag_uuid = $2, target_firmware_asset = 'linux'
         WHERE uuid = ANY($1)",
    )
    .bind([hidden, internal])
    .bind(update)
    .execute(&database.sql)
    .await?;
    sqlx::query(
        "UPDATE units SET current_repository_tag_uuid = target_repository_tag_uuid WHERE uuid = $1",
    )
    .bind(visible)
    .execute(&database.sql)
    .await?;
    let now = Utc::now();
    for (unit_uuid, tag_name, age_minutes) in [
        (hidden, "fixture", 61),
        (internal, "fixture", 59),
        (internal, "fixture", 61),
        (granted, "unknown", 61),
    ] {
        database
            .store
            .update_unit_state(UnitState {
                unit_uuid,
                json: &serde_json::json!({"pu_tag_version": tag_name}).to_string(),
                tag_name,
                at: now,
                received_at: now - TimeDelta::minutes(age_minutes),
                firmware_wait: TimeDelta::minutes(1),
            })
            .await?;
    }
    database.store.touch_unit(granted, now).await?;
    sqlx::query("UPDATE units SET unit_state_dict = $2 WHERE uuid = $1")
        .bind(visible)
        .bind(r#"{"pu_tag_version":"fixture","memory":{"ram_free":10,"ram_size":100}}"#)
        .execute(&database.sql)
        .await?;

    let firmware = overview.execute(&creator_agent).await?;
    assert_eq!(firmware.updates_available, 2);
    assert_eq!(firmware.update_failed, 1);
    assert_eq!(firmware.offline, 2);
    assert_eq!(firmware.status_needs_attention, 3);
    assert_eq!(firmware.low_memory, 1);
    assert_eq!(firmware.memory_reporting, 1);
    assert_eq!(firmware.needs_attention, 2);
    assert_eq!(
        firmware
            .attention
            .iter()
            .map(|unit| (unit.uuid, unit.update_failed, unit.low_memory))
            .collect::<Vec<_>>(),
        vec![(hidden, true, false), (visible, false, true)],
    );

    let list = ListUnits {
        units: database.store.clone(),
        reserved_inputs: Arc::from([]),
    };
    let filter = || UnitListFilter {
        uuids: vec![hidden, visible, internal, granted],
        creator: None,
        dashboard_shared: false,
        repo: None,
        auto_update: None,
        status: None,
        visibility: [
            Visibility::Public,
            Visibility::Internal,
            Visibility::Private,
        ]
        .into_iter()
        .map(|visibility| visibility.as_wire().to_owned())
        .collect(),
        search: String::new(),
        create_order: SortOrder::Ascending,
        update_order: SortOrder::Ascending,
        name_order: SortOrder::Ascending,
        included_io: IncludedIo::Omit,
    };
    assert!(
        list.execute(&Agent::Bot, filter(), PageRequest::default(), 100)
            .await
            .is_err()
    );
    for (agent, expected) in [
        (&owner, vec![hidden, visible, internal, granted]),
        (&creator_agent, vec![hidden, visible, internal, granted]),
    ] {
        for offset in 0..=expected.len() {
            let result = list
                .execute(
                    agent,
                    filter(),
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(1.into()),
                    },
                    100,
                )
                .await?;
            assert_eq!(result.total_count, expected.len() as i64);
            assert_eq!(
                result.items.first().map(|row| row.unit.uuid),
                expected.get(offset).copied()
            );
        }
    }
    for (agent, state, expected) in [
        (&owner, UnitStatusFilter::NeedsAttention, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::NeedsAttention,
            vec![hidden, internal, granted],
        ),
        (&owner, UnitStatusFilter::UpdateAvailable, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::UpdateAvailable,
            vec![hidden, internal],
        ),
        (&owner, UnitStatusFilter::UpdateFailed, vec![]),
        (&creator_agent, UnitStatusFilter::UpdateFailed, vec![hidden]),
        (&owner, UnitStatusFilter::UpToDate, vec![]),
        (&owner, UnitStatusFilter::Offline, vec![]),
        (
            &creator_agent,
            UnitStatusFilter::Offline,
            vec![hidden, granted],
        ),
        (&owner, UnitStatusFilter::Unknown, vec![]),
    ] {
        for offset in 0..=expected.len() {
            let result = list
                .execute(
                    agent,
                    UnitListFilter {
                        status: Some(state),
                        ..filter()
                    },
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(1.into()),
                    },
                    100,
                )
                .await?;
            assert_eq!(result.total_count, expected.len() as i64);
            assert_eq!(
                result.items.first().map(|row| row.unit.uuid),
                expected.get(offset).copied()
            );
        }
    }
    sqlx::query("UPDATE units SET create_datetime = $2 WHERE uuid = $1")
        .bind(visible)
        .bind((now - TimeDelta::minutes(61)).naive_utc())
        .execute(&database.sql)
        .await?;
    database.store.touch_unit(visible, now).await?;
    let up_to_date = list
        .execute(
            &creator_agent,
            UnitListFilter {
                status: Some(UnitStatusFilter::UpToDate),
                ..filter()
            },
            PageRequest::default(),
            100,
        )
        .await?;
    assert_eq!(up_to_date.total_count, 1);
    assert_eq!(up_to_date.items[0].unit.uuid, visible);
    assert!(up_to_date.items[0].unit.is_offline);
    sqlx::query(
        "UPDATE units SET firmware_update_status = 'RequestSent',
            last_firmware_update_datetime = $2 WHERE uuid = ANY($1)",
    )
    .bind([visible, internal, granted])
    .bind((now - TimeDelta::minutes(1)).naive_utc())
    .execute(&database.sql)
    .await?;
    let pending = overview.execute(&creator_agent).await?;
    assert_eq!(pending.offline, 3);
    assert_eq!(pending.updates_available, 1);
    assert_eq!(pending.status_needs_attention, 3);
    for (status, expected) in [
        (UnitStatusFilter::Offline, vec![visible, hidden, granted]),
        (UnitStatusFilter::Updating, vec![internal]),
    ] {
        let results = list
            .execute(
                &creator_agent,
                UnitListFilter {
                    status: Some(status),
                    ..filter()
                },
                PageRequest::default(),
                100,
            )
            .await?;
        assert_eq!(results.total_count, expected.len() as i64);
        assert_eq!(
            results
                .items
                .into_iter()
                .map(|row| row.unit.uuid)
                .collect::<Vec<_>>(),
            expected,
        );
    }

    let visible_output = database
        .local_io(
            visible,
            "visible-output",
            Direction::Output,
            Visibility::Public,
            1,
        )
        .await?;
    let private_output = database
        .local_io(
            visible,
            "private-output",
            Direction::Output,
            Visibility::Private,
            2,
        )
        .await?;
    for offset in 0..=1 {
        let mut with_outputs = filter();
        with_outputs.included_io = IncludedIo::Matching {
            uuids: Vec::new(),
            directions: vec![Direction::Output.as_wire().to_owned()],
        };
        let result = list
            .execute(
                &owner,
                with_outputs,
                PageRequest {
                    offset: Some(offset.into()),
                    limit: Some(1.into()),
                },
                100,
            )
            .await?;
        assert_eq!(result.total_count, 1);
        assert_eq!(
            result.items.first().map(|row| (
                row.unit.uuid,
                row.unit_ios.iter().map(|io| io.uuid).collect::<Vec<_>>()
            )),
            (offset == 0).then(|| (visible, vec![visible_output, private_output]))
        );
    }
    let page = list
        .execute(
            &owner,
            filter(),
            PageRequest {
                offset: Some(0.into()),
                limit: Some(100.into()),
            },
            100,
        )
        .await?;
    assert_eq!(page.total_count, 4);
    let metrics = database.store.public_metrics().await?;
    assert_eq!(
        (metrics.user_count, metrics.repo_count, metrics.unit_count),
        (2, 1, 4)
    );
    Ok(())
}

cases! {
    async unit_metadata_is_searchable_and_status_filters_are_creator_only,
}
