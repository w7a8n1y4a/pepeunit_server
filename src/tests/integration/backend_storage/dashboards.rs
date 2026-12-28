use super::*;

async fn dashboards_apply_creator_uniqueness_and_ownership() -> Result<()> {
    let database = TestDatabase::new().await?;
    let alice = database.register(&TestDatabase::key()?).await?;
    let bob = database.register(&TestDatabase::key()?).await?;
    let creator = alice.uuid;
    let alice_agent = Agent::User(UserAgent {
        uuid: creator,
        role: alice.role,
    });
    let bob_agent = Agent::User(UserAgent {
        uuid: bob.uuid,
        role: bob.role,
    });
    let dashboards = CreateDashboard(database.store.clone());
    let dashboard = dashboards.execute(&alice_agent, "dashboard".into()).await?;
    let duplicate = dashboards
        .execute(&alice_agent, dashboard.name.clone())
        .await;
    assert!(
        matches!(duplicate, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DashboardNameNotUnique)
    );
    let _shared_name = dashboards
        .execute(&bob_agent, dashboard.name.clone())
        .await?;
    database
        .store
        .update_dashboard(
            dashboard.uuid,
            creator,
            DashboardUpdate {
                name: dashboard.name.clone(),
                revision: dashboard.revision,
                time_range_seconds: dashboard.time_range_seconds,
                refresh_seconds: dashboard.refresh_seconds,
                tiles: vec![serde_json::from_value(serde_json::json!({
                    "uuid": Uuid::new_v4(),
                    "title": "Saved chart",
                    "type": "timeseries",
                    "x": -8, "y": 1, "w": 6, "h": 4,
                    "colors": {"start": "#008877", "end": "#33CCAA"},
                    "sources": [],
                }))?],
            },
        )
        .await?;
    sqlx::query(
        "INSERT INTO dashboard_panels (uuid, type, title, create_datetime, dashboard_uuid)
         VALUES ($1, 'bargauge', 'Legacy gauge', $2, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(Utc::now().naive_utc())
    .bind(dashboard.uuid)
    .execute(&database.sql)
    .await?;
    let list = ListDashboards(database.store.clone());
    for (offset, expected) in [(0, Some(dashboard.uuid)), (1, None)] {
        let page = list
            .execute(
                &alice_agent,
                DashboardFilter {
                    search: "DASH BOARD".into(),
                    order: SortOrder::Ascending,
                },
                PageRequest {
                    offset: Some(offset.into()),
                    limit: Some(1.into()),
                },
                10,
            )
            .await?;
        assert_eq!(page.total_count, 1);
        let ids: Vec<_> = page.items.iter().map(|item| item.dashboard.uuid).collect();
        assert_eq!(ids.as_slice(), expected.as_slice());
        if let Some(item) = page.items.first() {
            assert!(item.dashboard.tiles.is_empty());
            assert_eq!(
                serde_json::to_value(&item.preview)?,
                serde_json::json!([
                    {"type": "timeseries", "x": -8, "y": 1, "w": 6, "h": 4,
                        "colors": {"start": "#008877", "end": "#33CCAA"}},
                    {"type": "bargauge", "x": 2, "y": -1, "w": 4, "h": 3},
                ])
            );
        }
    }

    let another = dashboards
        .execute(&alice_agent, "second dashboard".into())
        .await?;
    let page = list
        .execute(
            &alice_agent,
            DashboardFilter {
                search: "dashboard".into(),
                order: SortOrder::Descending,
            },
            PageRequest {
                offset: None,
                limit: Some(0.into()),
            },
            10,
        )
        .await?;
    assert_eq!(page.total_count, 2);
    assert!(page.items.is_empty());
    let page = list
        .execute(
            &alice_agent,
            DashboardFilter {
                search: "dashboard".into(),
                order: SortOrder::Descending,
            },
            PageRequest::default(),
            10,
        )
        .await?;
    assert_eq!(page.total_count, 2);
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].dashboard.uuid, another.uuid);
    assert!(page.items[0].preview.is_empty());
    assert_eq!(page.items[1].preview.len(), 2);
    let read = ReadDashboard(database.store.clone());
    assert_eq!(
        read.execute(&alice_agent, dashboard.uuid)
            .await?
            .tiles
            .len(),
        2
    );
    assert!(read.execute(&bob_agent, dashboard.uuid).await.is_err());
    Ok(())
}

cases! {
    async dashboards_apply_creator_uniqueness_and_ownership,
}
