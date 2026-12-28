use super::*;

async fn postgres_migrations_initialize_roll_back_and_recreate_the_schema() -> Result<()> {
    let database = TestDatabase::empty().await?;
    let output = database.migrate("migration-upgrade").await?;
    let head = database
        .revision()
        .await?
        .context("The schema has a migration revision")?;
    assert!(output.contains(&head));
    assert!(database.migrate("migration-upgrade").await?.is_empty());
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'schema_migrations'
         ORDER BY ordinal_position",
    )
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(columns, ["id", "applied_at"]);
    let (hash, interval, http_limit_mode): (String, i32, String) = sqlx::query_as(
        "SELECT image_hash, pu_datapipe_buffer_flush_interval, pu_http_limit_mode FROM icons
         JOIN instance_settings ON icons.uuid = instance_settings.icon_uuid",
    )
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(
        hash,
        PngIcons
            .generate(TestDatabase::DOMAIN.to_owned())
            .await?
            .image_hash
    );
    assert_eq!(interval, 5);
    assert_eq!(http_limit_mode, "enforce");

    for revision in output
        .lines()
        .filter_map(|line| line.strip_prefix("Applied PostgreSQL migrations: "))
        .flat_map(|line| line.rsplit(", "))
    {
        assert_eq!(database.revision().await?.as_deref(), Some(revision));
        assert!(
            database
                .migrate("migration-rollback")
                .await?
                .contains(revision)
        );
    }
    assert_eq!(database.revision().await?, None);
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename",
    )
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(tables, ["schema_migrations"]);
    assert_eq!(database.migrate("migration-upgrade").await?, output);

    sqlx::query("UPDATE schema_migrations SET id = 'unknown_revision' WHERE id = $1")
        .bind(&head)
        .execute(&database.sql)
        .await?;
    let error = database
        .migrate("migration-upgrade")
        .await
        .expect_err("An unknown revision must still be rejected");
    assert!(format!("{error:#}").contains("Unexpected migration unknown_revision"));
    Ok(())
}

async fn log_datapipe_migration_enables_missing_configs_and_preserves_custom_pipes() -> Result<()> {
    const MIGRATION: &str = "2026_12_07_00_15_unit_logs_datapipe";
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(user).await?;
    while database
        .revision()
        .await?
        .as_deref()
        .is_some_and(|revision| revision >= MIGRATION)
    {
        database.migrate("migration-rollback").await?;
    }
    let unit = database
        .local_unit(user, repo, "log-default", Visibility::Private)
        .await?;
    let custom_unit = database
        .local_unit(user, repo, "log-custom", Visibility::Private)
        .await?;
    let log = database
        .local_io(unit, "log", Direction::Output, Visibility::Private, 1)
        .await?;
    let custom = database
        .local_io(
            custom_unit,
            "log",
            Direction::Output,
            Visibility::Private,
            1,
        )
        .await?;
    let other = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 2)
        .await?;
    let config = serde_json::to_string(
        &crate::entities::telemetry::data_pipe::DataPipeConfig::default_last_value(),
    )?;
    sqlx::query(
        "UPDATE units_io SET is_data_pipe_active = false, data_pipe_yml = $1 WHERE uuid = $2",
    )
    .bind(&config)
    .bind(custom)
    .execute(&database.sql)
    .await?;
    database.migrate("migration-upgrade").await?;
    let sql = &database.sql;
    let read = move |uuid| async move {
        sqlx::query_as::<_, (bool, Option<String>)>(
            "SELECT is_data_pipe_active, data_pipe_yml FROM units_io WHERE uuid = $1",
        )
        .bind(uuid)
        .fetch_one(sql)
        .await
    };
    let (active, stored) = read(log).await?;
    assert!(active);
    let stored: crate::entities::telemetry::data_pipe::DataPipeConfig =
        serde_json::from_str(&stored.context("Default log DataPipe configuration")?)?;
    assert_eq!(
        serde_json::to_value(stored)?,
        serde_json::to_value(
            crate::entities::telemetry::data_pipe::DataPipeConfig::default_log_window()
        )?
    );
    assert_eq!(read(custom).await?, (false, Some(config)));
    assert_eq!(read(other).await?, (false, None));
    Ok(())
}

async fn enabling_default_last_value_fills_empty_pipes_without_replacing_configs() -> Result<()> {
    use crate::entities::telemetry::data_pipe::{DataPipeConfig, ValueType};

    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let owner = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::Owner,
    });
    let change = ChangeInstanceSettings {
        store: database.store.clone(),
        documents: SettingsDocuments::new()?,
        notifier: NoProcessor,
    };
    let flag = |enabled: bool| {
        InstanceSettingsChanges(
            [(
                "pu_datapipe_default_last_value_enable".into(),
                enabled.into(),
            )]
            .into_iter()
            .collect(),
        )
    };
    change.execute(&owner, flag(false)).await?;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "pipe-defaults", Visibility::Private)
        .await?;
    database
        .repository_tag(
            repo,
            "fixture",
            "contract_version: v1
search: {name: fixture, type: sensor, description: Test Unit, platforms: [linux]}
input:
  title: {type: string, max_bytes: 1024}
output:
  count: {type: int}
  kept: {type: int}
  paused: {type: string, max_bytes: 1024}
  snapshot: {type: object, extra: true}
  bytes: {type: bytes, max_bytes: 1024}
",
            &[],
        )
        .await?;

    let mut ids = Vec::new();
    for (name, direction) in [
        ("title", Direction::Input),
        ("count", Direction::Output),
        ("kept", Direction::Output),
        ("paused", Direction::Output),
        ("snapshot", Direction::Output),
        ("bytes", Direction::Output),
        ("state", Direction::Output),
        ("log", Direction::Output),
        ("reset", Direction::Input),
    ] {
        ids.push(
            database
                .local_io(unit, name, direction, Visibility::Private, 1)
                .await?,
        );
    }
    let [
        title,
        count,
        kept,
        paused,
        snapshot,
        bytes,
        state,
        log,
        reset,
    ]: [Uuid; 9] = ids.try_into().expect("Default DataPipe fixtures");
    let configured = serde_json::to_string(&DataPipeConfig::default_log_window())?;
    for (io, active) in [(kept, true), (paused, false)] {
        sqlx::query(
            "UPDATE units_io SET is_data_pipe_active = $2, data_pipe_yml = $3 WHERE uuid = $1",
        )
        .bind(io)
        .bind(active)
        .bind(&configured)
        .execute(&database.sql)
        .await?;
    }
    let sql = &database.sql;
    let read = move |uuid| async move {
        sqlx::query_as::<_, (bool, Option<String>)>(
            "SELECT is_data_pipe_active, data_pipe_yml FROM units_io WHERE uuid = $1",
        )
        .bind(uuid)
        .fetch_one(sql)
        .await
    };
    assert_eq!(read(title).await?, (false, None));
    assert_eq!(read(count).await?, (false, None));
    sqlx::query(
        "WITH tags AS (
            INSERT INTO repository_tags (repo_uuid, tag_name, available_branches, unit_yml_file)
            SELECT repo_uuid, 'batch-' || n, available_branches,
                   CASE WHEN n = 34 THEN 'invalid'::bytea ELSE unit_yml_file END
            FROM repository_tags CROSS JOIN generate_series(1, 35) AS series(n)
            WHERE repo_uuid = $1 AND tag_name = 'fixture' RETURNING uuid, tag_name
         ), devices AS (
            INSERT INTO units (uuid, icon_uuid, visibility_level, name, create_datetime,
                               is_auto_update_unit, target_branch, target_repository_tag_uuid,
                               last_update_datetime, creator_uuid, repo_uuid)
            SELECT gen_random_uuid(), u.icon_uuid, u.visibility_level, t.tag_name, now(),
                   false, 'main', CASE WHEN t.tag_name <> 'batch-35' THEN t.uuid END,
                   now(), u.creator_uuid, u.repo_uuid
            FROM units u CROSS JOIN tags t WHERE u.uuid = $2 RETURNING uuid, creator_uuid
         )
         INSERT INTO units_io (uuid, type, visibility_level, is_rewritable_input, topic_name,
                               create_datetime, creator_uuid, unit_uuid)
         SELECT gen_random_uuid(), 'Output', 'Private', false, 'count', now(), creator_uuid, uuid
         FROM devices",
    )
    .bind(repo)
    .bind(unit)
    .execute(&database.sql)
    .await?;
    change.execute(&owner, flag(true)).await?;

    let batch: Vec<(String, bool, Option<String>)> = sqlx::query_as(
        "SELECT u.name, io.is_data_pipe_active, io.data_pipe_yml
         FROM units_io io JOIN units u ON u.uuid = io.unit_uuid WHERE u.name LIKE 'batch-%'",
    )
    .fetch_all(&database.sql)
    .await?;
    assert_eq!(batch.len(), 35);
    for (name, active, config) in batch {
        let expected = match name.as_str() {
            "batch-34" | "batch-35" => ValueType::Text,
            _ => ValueType::Number,
        };
        assert!(active);
        assert_eq!(
            config,
            Some(serde_json::to_string(
                &DataPipeConfig::default_last_value_with_limit(expected, None)
            )?),
            "{name}"
        );
    }

    for (io, config) in [
        (
            title,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, Some(1024)),
        ),
        (
            snapshot,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, None),
        ),
        (
            bytes,
            DataPipeConfig::default_last_value_with_limit(ValueType::Text, Some(1368)),
        ),
        (
            count,
            DataPipeConfig::default_last_value_for(ValueType::Number),
        ),
        (state, DataPipeConfig::default_log_window()),
        (log, DataPipeConfig::default_log_window()),
        (
            reset,
            DataPipeConfig::default_last_value_for(ValueType::Text),
        ),
    ] {
        assert_eq!(
            read(io).await?,
            (true, Some(serde_json::to_string(&config)?))
        );
    }
    assert_eq!(read(kept).await?, (true, Some(configured.clone())));
    assert_eq!(read(paused).await?, (false, Some(configured)));
    let title_before = read(title).await?;
    change.execute(&owner, flag(false)).await?;
    assert_eq!(read(title).await?, title_before);
    change.execute(&owner, flag(true)).await?;
    assert_eq!(read(title).await?, title_before);
    Ok(())
}

async fn stores_network_interfaces_for_the_next_resource_collection() -> Result<()> {
    const FIELD: &str = "pu_instance_network_interfaces";
    let database = TestDatabase::new().await?;
    let owner = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let change = ChangeInstanceSettings {
        store: database.store.clone(),
        documents: SettingsDocuments::new()?,
        notifier: NoProcessor,
    };
    let interfaces = |value: &str| {
        InstanceSettingsChanges(
            [(FIELD.into(), serde_json::Value::from(value))]
                .into_iter()
                .collect(),
        )
    };
    assert!(
        database
            .store
            .resource_quotas()
            .await?
            .network_interfaces
            .is_empty()
    );

    let updated = change.execute(&owner, interfaces("ens3, vlan10 ")).await?;
    assert_eq!(serde_json::to_value(updated)?[FIELD], "ens3,vlan10");
    assert_eq!(
        database.store.resource_quotas().await?.network_interfaces,
        ["ens3", "vlan10"]
    );

    let error = change
        .execute(&owner, interfaces("ens3, /etc"))
        .await
        .err()
        .context("Invalid interface names must be rejected")?;
    assert_eq!(
        error.error_code(),
        Some(ErrorCode::InstanceSettingsInvalid.number())
    );
    assert_eq!(
        database.store.resource_quotas().await?.network_interfaces,
        ["ens3", "vlan10"]
    );

    change.execute(&owner, interfaces("")).await?;
    assert!(
        database
            .store
            .resource_quotas()
            .await?
            .network_interfaces
            .is_empty()
    );
    Ok(())
}

cases! {
    async postgres_migrations_initialize_roll_back_and_recreate_the_schema,
    async enabling_default_last_value_fills_empty_pipes_without_replacing_configs,
    async stores_network_interfaces_for_the_next_resource_collection,
    async log_datapipe_migration_enables_missing_configs_and_preserves_custom_pipes,
}
