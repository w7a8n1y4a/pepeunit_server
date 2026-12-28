use super::*;

async fn unit_io_lists_metadata_and_filters_linked_inputs_before_paginating() -> Result<()> {
    use crate::use_cases::devices::unit_io::ReadUnitIo;

    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let viewer = database.register(&TestDatabase::key()?).await?.uuid;
    let creator_agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let viewer_agent = Agent::User(UserAgent {
        uuid: viewer,
        role: UserRole::Owner,
    });
    let repo = database.local_repo(creator).await?;
    let source = database
        .local_unit(viewer, repo, "source", Visibility::Private)
        .await?;
    let sink = database
        .local_unit(creator, repo, "sink", Visibility::Public)
        .await?;
    let output = database
        .local_io(source, "counter", Direction::Output, Visibility::Private, 0)
        .await?;
    let mut inputs = Vec::new();
    for (index, (name, visibility, linked)) in [
        ("hidden_target", Visibility::Private, true),
        ("internal_target", Visibility::Internal, true),
        ("granted_target", Visibility::Private, true),
        ("public_target", Visibility::Public, true),
        ("reserved_target", Visibility::Public, true),
        ("unlinked_target", Visibility::Public, false),
        ("other", Visibility::Public, true),
    ]
    .into_iter()
    .enumerate()
    {
        let input = database
            .local_io(sink, name, Direction::Input, visibility, index as i64 + 1)
            .await?;
        if linked {
            database.local_link(viewer, output, input).await?;
        }
        inputs.push(input);
    }
    let [hidden, internal, granted, public, reserved, unlinked, _] =
        inputs.try_into().expect("Seven test inputs");
    let list = ListUnitIos {
        units: database.store.clone(),
        reserved_inputs: Arc::from(["reserved_target".to_owned()]),
    };
    let filter = |output_uuid| UnitIoFilter {
        uuids: vec![],
        unit_uuid: Some(sink),
        output_uuid,
        dashboard_source: false,
        search: "target".into(),
        directions: vec![Direction::Input.as_wire().to_owned()],
        order: SortOrder::Ascending,
    };
    for (agent, output_or_all, expected) in [
        (
            &viewer_agent,
            Some(output),
            vec![hidden, internal, granted, public, reserved],
        ),
        (
            &viewer_agent,
            None,
            vec![hidden, internal, granted, public, reserved, unlinked],
        ),
        (
            &Agent::Unit(source),
            Some(output),
            vec![hidden, internal, granted, public],
        ),
        (&Agent::Unit(source), None, vec![]),
    ] {
        for (offset, limit) in [(0, 0), (0, 10), (1, 1), (10, 1)] {
            let page = list
                .execute(
                    agent,
                    filter(output_or_all),
                    PageRequest {
                        offset: Some(offset.into()),
                        limit: Some(limit.into()),
                    },
                    10,
                )
                .await?;
            assert_eq!(page.total_count, expected.len() as i64);
            assert_eq!(
                page.items.into_iter().map(|io| io.uuid).collect::<Vec<_>>(),
                expected
                    .iter()
                    .copied()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .collect::<Vec<_>>()
            );
        }
    }
    assert!(
        list.execute(&Agent::Bot, filter(None), PageRequest::default(), 10)
            .await
            .is_err()
    );
    let read = ReadUnitIo(database.store.clone());
    for uuid in [hidden, granted, public] {
        assert_eq!(read.summary(&viewer_agent, uuid).await?.uuid, uuid);
        assert!(read.summary(&Agent::Unit(source), uuid).await.is_err());
        assert_eq!(read.execute(&creator_agent, uuid).await?.uuid, uuid);
        assert!(matches!(read.execute(&viewer_agent, uuid).await,
            Err(ApplicationError::Fault(error)) if error.code == ErrorCode::AccessNotCreator));
    }
    Ok(())
}

struct UnitHistoryProbe {
    topics: Vec<Uuid>,
    available: bool,
}

impl UnitHistory for UnitHistoryProbe {
    async fn clear(&self, topics: &[Uuid]) -> Result<()> {
        let sorted = |ids: &[Uuid]| {
            let mut ids = ids.to_vec();
            ids.sort_unstable();
            ids
        };
        assert_eq!(sorted(topics), sorted(&self.topics));
        ensure!(self.available, "Simulated ClickHouse outage");
        Ok(())
    }
}

async fn api_e2e_cleanup_removes_previous_run_data_and_preserves_ordinary_resources() -> Result<()>
{
    const RUN: &str = "00dcf1d";
    const PROBE: &str = "http://api-e2e-00dcf1d.test:1/api/v1/instance";
    const OTHER_RUN: &str = "http://api-e2e-54f20d1.test:1/api/v1/instance";
    const CURRENT: &str = "http://api-e2e-0edcc90.test:1/api/v1/instance";
    const ORDINARY: &str = "http://api-e2e-00dcf1d.test:8000/api/v1/instance";

    let database = TestDatabase::new().await?;
    let owner = database.register(&TestDatabase::key()?).await?.uuid;
    AssignInstanceOwner(database.store.clone())
        .execute(owner)
        .await?;
    let fixture = database.register(&TestDatabase::key()?).await?;
    let other_fixture = database.register(&TestDatabase::key()?).await?;
    let regular = database.register(&TestDatabase::key()?).await?.uuid;
    for (uuid, login) in [
        (owner, "api_e2e_00dcf1d_o000"),
        (fixture.uuid, "api_e2e_00dcf1d_u001"),
        (other_fixture.uuid, "api_e2e_00dcf1d_u002"),
        (regular, "regular_user"),
    ] {
        sqlx::query("UPDATE users SET login = $2 WHERE uuid = $1")
            .bind(uuid)
            .bind(login)
            .execute(&database.sql)
            .await?;
    }
    let repo = database.local_repo(fixture.uuid).await?;
    let unit = database
        .local_unit(fixture.uuid, repo, "fixture", Visibility::Private)
        .await?;
    let other_unit = database
        .local_unit(other_fixture.uuid, repo, "fixture", Visibility::Private)
        .await?;
    for (update, uuid) in [
        ("UPDATE repo SET icon_uuid = $2 WHERE uuid = $1", repo),
        ("UPDATE units SET icon_uuid = $2 WHERE uuid = $1", unit),
        (
            "UPDATE units SET icon_uuid = $2 WHERE uuid = $1",
            other_unit,
        ),
    ] {
        let icon: Uuid = sqlx::query_scalar(
            "INSERT INTO icons (uuid, image_bin, create_datetime, size, image_hash)
             SELECT gen_random_uuid(), image_bin, create_datetime, size, image_hash
             FROM icons WHERE uuid = $1 RETURNING uuid",
        )
        .bind(fixture.icon_uuid)
        .fetch_one(&database.sql)
        .await?;
        sqlx::query(update)
            .bind(uuid)
            .bind(icon)
            .execute(&database.sql)
            .await?;
    }
    let topic = database
        .local_io(unit, "out", Direction::Output, Visibility::Private, 1)
        .await?;
    let other_topic = database
        .local_io(other_unit, "out", Direction::Output, Visibility::Private, 1)
        .await?;
    sqlx::query(
        "INSERT INTO peers (uuid, url, trust_status, consecutive_success_count, create_datetime)
         SELECT gen_random_uuid(), url, 'Trust', 0, now() FROM unnest($1::text[]) AS urls(url)",
    )
    .bind([PROBE, OTHER_RUN, CURRENT, ORDINARY].as_slice())
    .execute(&database.sql)
    .await?;
    let cleanup = ClearApiE2eData::new(Arc::new(TestAccountCleanup {
        store: database.store.clone(),
        history: UnitHistoryProbe {
            topics: vec![topic, other_topic],
            available: true,
        },
        notifier: NoProcessor,
        names: ApiE2eNames::new(CURRENT.into())?,
    }));
    let peers = || {
        sqlx::query_scalar::<_, String>("SELECT url FROM peers ORDER BY url")
            .fetch_all(&database.sql)
    };
    let owner_agent = Agent::User(UserAgent {
        uuid: owner,
        role: UserRole::Owner,
    });

    cleanup.execute(&owner_agent, Some(RUN)).await?;
    assert_eq!(peers().await?, [ORDINARY, CURRENT, OTHER_RUN]);

    cleanup.execute(&owner_agent, None).await?;
    cleanup.execute(&owner_agent, None).await?;
    assert_eq!(peers().await?, [ORDINARY, CURRENT]);
    let (fixture_exists, repository_exists, unit_exists, preserved_users): (bool, bool, bool, i64) =
        sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM users WHERE uuid = ANY($1)),
                    EXISTS(SELECT 1 FROM repo WHERE uuid = $2),
                    EXISTS(SELECT 1 FROM units WHERE uuid = ANY($3)),
                    (SELECT count(*) FROM users WHERE uuid IN ($4, $5))",
        )
        .bind([fixture.uuid, other_fixture.uuid].as_slice())
        .bind(repo)
        .bind([unit, other_unit].as_slice())
        .bind(owner)
        .bind(regular)
        .fetch_one(&database.sql)
        .await?;
    assert_eq!(
        (
            fixture_exists,
            repository_exists,
            unit_exists,
            preserved_users
        ),
        (false, false, false, 2)
    );
    Ok(())
}

async fn unit_removal_rolls_back_after_history_failure_and_can_be_retried() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "cleanup", Visibility::Public)
        .await?;
    let icon = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO icons (uuid, image_bin, create_datetime, size, image_hash)
         SELECT $2, image_bin, icons.create_datetime, size, image_hash
         FROM units JOIN icons ON icons.uuid = units.icon_uuid WHERE units.uuid = $1",
    )
    .bind(unit)
    .bind(icon)
    .execute(&database.sql)
    .await?;
    sqlx::query("UPDATE units SET icon_uuid = $2 WHERE uuid = $1")
        .bind(unit)
        .bind(icon)
        .execute(&database.sql)
        .await?;
    let topic = database
        .local_io(unit, "out", Direction::Output, Visibility::Public, 1)
        .await?;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let removal = RemoveUnit {
        store: database.store.clone(),
        history: UnitHistoryProbe {
            topics: vec![topic],
            available: false,
        },
        notifier: NoProcessor,
    };

    let failure = removal
        .execute(&agent, UnitId(unit))
        .await
        .expect_err("History is unavailable");
    assert!(
        matches!(&failure, ApplicationError::Internal(error) if error.to_string().contains("Simulated ClickHouse outage")),
        "{failure:?}"
    );
    let remaining = || {
        sqlx::query_as::<_, (bool, bool, bool)>(
            "SELECT EXISTS (SELECT 1 FROM units WHERE uuid = $1),
                    EXISTS (SELECT 1 FROM units_io WHERE uuid = $2),
                    EXISTS (SELECT 1 FROM icons WHERE uuid = $3)",
        )
        .bind(unit)
        .bind(topic)
        .bind(icon)
        .fetch_one(&database.sql)
    };
    assert_eq!(remaining().await?, (true, true, true));

    let retry = RemoveUnit {
        store: PostgresStore::connect(database.postgres.as_str(), 2).await?,
        history: UnitHistoryProbe {
            available: true,
            ..removal.history
        },
        notifier: NoProcessor,
    };
    retry.execute(&agent, UnitId(unit)).await?;
    assert_eq!(remaining().await?, (false, false, false));
    assert!(matches!(
        retry.execute(&agent, UnitId(unit)).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UnitNotFound
    ));
    Ok(())
}

async fn unit_io_settings_lock_parent_and_require_creator() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "visibility", Visibility::Public)
        .await?;
    let io = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;

    let mut parent = database.sql.begin().await?;
    let parent_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *parent)
        .await?;
    sqlx::query("UPDATE units SET visibility_level = $2 WHERE uuid = $1")
        .bind(unit)
        .bind(Visibility::Private.as_wire())
        .execute(&mut *parent)
        .await?;

    let change = ChangeUnitIoSettings {
        store: database.store.clone(),
        notifier: NoProcessor,
    };
    let update = change.execute(
        &agent,
        io,
        UnitIoSettings {
            is_data_pipe_active: Some(true),
            ..Default::default()
        },
    );
    tokio::pin!(update);
    let wait_for_parent = async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
                 AND $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(parent_pid)
            .fetch_one(&database.sql)
            .await?;
            if blocked {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = &mut update => anyhow::bail!("UnitIO settings completed while the parent was locked: {:?}", result.err()),
        result = tokio::time::timeout(Duration::from_secs(5), wait_for_parent) => result??,
    }
    parent.commit().await?;
    assert!(update.await?.is_data_pipe_active);
    let other = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    assert!(
        matches!(change.execute(&other,io,UnitIoSettings{is_data_pipe_active:Some(false),..Default::default()}).await,
        Err(ApplicationError::Fault(fault)) if fault.code==ErrorCode::AccessNotCreator)
    );
    let (visibility, pipe_active): (String, bool) = sqlx::query_as(
        "SELECT visibility_level, is_data_pipe_active FROM units_io WHERE uuid = $1",
    )
    .bind(io)
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(visibility, Visibility::Private.as_wire());
    assert!(pipe_active);
    Ok(())
}

struct RacingManifests {
    reader: Arc<UnitManifestRepository>,
    contenders: Barrier,
}

impl TaggedManifestReader for RacingManifests {
    async fn parse(&self, bytes: Vec<u8>) -> Result<Manifest, ApplicationError> {
        let manifest = self.reader.parse(bytes).await?;
        self.contenders.wait().await;
        Ok(manifest)
    }
}

async fn links_can_exceed_ten_connections_and_concurrent_duplicates_still_fail() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "test-unit", Visibility::Private)
        .await?;
    database
        .repository_tag(
            repo,
            "fixture",
            r#"
contract_version: v1
search:
  name: link-fixture
  description: Test concurrent links
  type: sensor
  platforms: [linux]
input:
  command: {type: int}
output:
  reading: {type: int}
"#,
            &[],
        )
        .await?;
    let input = database
        .local_io(unit, "command", Direction::Input, Visibility::Private, 0)
        .await?;
    let output = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;
    for index in 0..10 {
        let other_input = database
            .local_io(
                unit,
                &format!("input_{index}"),
                Direction::Input,
                Visibility::Private,
                0,
            )
            .await?;
        let other_output = database
            .local_io(
                unit,
                &format!("output_{index}"),
                Direction::Output,
                Visibility::Private,
                0,
            )
            .await?;
        for (output_uuid, input_uuid) in [(other_output, input), (output, other_input)] {
            database
                .store
                .create_link(TopicLink {
                    uuid: Uuid::new_v4(),
                    output_uuid,
                    input_uuid,
                    creator_uuid: creator,
                })
                .await?;
        }
    }

    let create = CreateLink {
        endpoints: ReadLinkEndpoints {
            store: database.store.clone(),
            reserved_inputs: Arc::from([]),
        },
        compare: Arc::new(CompareLinkContracts {
            store: database.store.clone(),
            selected: ReadSelectedManifest {
                tags: database.store.clone(),
                documents: RacingManifests {
                    reader: Arc::new(UnitManifestRepository::new()?),
                    contenders: Barrier::new(2),
                },
            },
            definitions: PostgresDefinitions::new(database.store.clone())?,
        }),
        notifier: NoProcessor,
    };
    let endpoints = LinkEndpoints {
        output_uuid: output,
        input_uuid: input,
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            create.execute(&agent, endpoints),
            create.execute(&agent, endpoints)
        )
    })
    .await
    .context("Both link requests must reach the write")?;
    let (created, rejected) = match (first, second) {
        (Ok(link), Err(error)) | (Err(error), Ok(link)) => (link, error),
        _ => anyhow::bail!("Expected exactly one successful link under contention"),
    };
    assert!(
        matches!(&rejected, ApplicationError::Fault(error) if error.code == ErrorCode::LinkExists),
        "{rejected:?}"
    );
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE input_uuid = $1),
                count(*) FILTER (WHERE output_uuid = $2),
                count(*) FILTER (WHERE input_uuid = $1 AND output_uuid = $2)
         FROM links",
    )
    .bind(input)
    .bind(output)
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(counts, (11, 11, 1));
    assert_eq!(
        database
            .store
            .find_link(endpoints)
            .await?
            .map(|link| link.uuid),
        Some(created.uuid)
    );

    RemoveLink {
        store: database.store.clone(),
        notifier: NoProcessor,
    }
    .execute(&agent, endpoints)
    .await?;
    assert!(database.store.find_link(endpoints).await?.is_none());
    sqlx::query("INSERT INTO links (uuid, output_uuid, input_uuid) VALUES ($1, $2, $3)")
        .bind(Uuid::new_v4())
        .bind(output)
        .bind(input)
        .execute(&database.sql)
        .await?;
    let duplicate =
        tokio::time::timeout(Duration::from_secs(5), create.execute(&agent, endpoints)).await?;
    assert!(matches!(
        duplicate,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::LinkExists
    ));
    Ok(())
}

cases! {
    async api_e2e_cleanup_removes_previous_run_data_and_preserves_ordinary_resources,
    async unit_io_lists_metadata_and_filters_linked_inputs_before_paginating,
    async unit_removal_rolls_back_after_history_failure_and_can_be_retried,
    async unit_io_settings_lock_parent_and_require_creator,
    async links_can_exceed_ten_connections_and_concurrent_duplicates_still_fail,
}
