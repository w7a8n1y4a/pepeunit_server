use super::*;

async fn repository_snapshot_selects_releases_by_publication_and_confirms_reported_tags()
-> Result<()> {
    use crate::entities::devices::firmware::FirmwareTag;
    use crate::entities::telemetry::data_pipe::{DataPipeConfig, ValueType};
    use crate::use_cases::devices::firmware::update::{FirmwareRequestOrigin, FirmwareUpdateStore};
    use crate::use_cases::devices::unit::UnitCatalog;
    use crate::use_cases::devices::unit_management::{ListUnitTopics, new_topics};
    use crate::use_cases::pagination::Page;
    use crate::use_cases::repositories::TagFilter;
    use crate::use_cases::repositories::mutation::{
        RepositorySyncUpdate, RepositoryTagGroup, SyncClaim, SyncedTag,
    };

    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database.local_repo(user.uuid).await?;
    let now = Utc::now();
    let release = |tag_name: &str, hours: i64, asset_name: &str, url: &str| SyncedTag {
        tag_name: tag_name.into(),
        release_publish_datetime: Some(now + TimeDelta::hours(hours)),
        assets: Some(vec![FirmwareAsset {
            name: asset_name.into(),
            url: url.into(),
        }]),
    };
    let group = |branch: &str, unit_yml_file: &[u8], tags| RepositoryTagGroup {
        available_branches: vec![branch.into()],
        unit_yml_file: Some(unit_yml_file.to_vec()),
        tags,
    };
    let update = RepositorySyncUpdate {
        snapshot: RepositorySnapshot {
            branches: vec!["main".into(), "test".into()],
            tag_groups: vec![
                group(
                    "main",
                    b"fixture",
                    vec![
                        release("v2-rc", -3, "linux.zip", "https://example.test/rc.zip"),
                        release("v2", -2, "linux.zip", "https://example.test/stable.zip"),
                        release(
                            "v2-alias",
                            -2,
                            "linux.zip",
                            "https://example.test/alias.zip",
                        ),
                        release("future", 1, "linux.zip", "https://example.test/future.zip"),
                    ],
                ),
                group(
                    "test",
                    b"fixture",
                    vec![release(
                        "test/v3",
                        -1,
                        "linux.zip",
                        "https://example.test/side.zip",
                    )],
                ),
                group(
                    "main",
                    b"fixture",
                    vec![release("v3", -1, "arm.zip", "https://example.test/arm.zip")],
                ),
                group(
                    "main",
                    b"fixture",
                    vec![SyncedTag {
                        tag_name: "dev".into(),
                        release_publish_datetime: None,
                        assets: None,
                    }],
                ),
                RepositoryTagGroup {
                    available_branches: vec!["main".into()],
                    unit_yml_file: None,
                    tags: vec![release(
                        "invalid",
                        -1,
                        "linux.zip",
                        "https://example.test/invalid.zip",
                    )],
                },
            ],
        },
        search: None,
        latest_release: None,
        topics_by_tag: Default::default(),
    };
    let started = now.naive_utc();
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, started, started)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, started, Some(update), None)
        .await?;

    let selected = database
        .store
        .latest_release(repo, "main", "linux.zip")
        .await?
        .context("Latest published tag")?;
    assert_eq!(selected.tag_name, "v2");
    assert_eq!(selected.assets[0].url, "https://example.test/stable.zip");
    let listing = database
        .store
        .tags(
            repo,
            &TagFilter {
                branch: Some("main".into()),
                releases_only: false,
                search: "v2".into(),
            },
            Page {
                offset: 0,
                limit: 5,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(listing.total_count, 3);
    assert_eq!(listing.items[0].tag_name, "v2");
    let candidate = listing
        .items
        .iter()
        .find(|tag| tag.tag_name == "v2-rc")
        .unwrap();
    let pinned = database
        .store
        .tag(repo, candidate.uuid)
        .await?
        .context("Manually selected tag")?;
    assert_eq!(pinned.assets[0].url, "https://example.test/rc.zip");
    let catalogue = TagFilter {
        branch: Some("main".into()),
        releases_only: false,
        search: String::new(),
    };
    let all = database
        .store
        .tags(
            repo,
            &catalogue,
            Page {
                offset: 0,
                limit: 10,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(all.total_count, 6);
    assert!(
        all.items
            .iter()
            .any(|tag| tag.tag_name == "dev" && !tag.has_release)
    );
    assert!(!all.items.iter().any(|tag| tag.tag_name == "invalid"));
    let releases = database
        .store
        .tags(
            repo,
            &TagFilter {
                releases_only: true,
                ..catalogue
            },
            Page {
                offset: 10,
                limit: 1,
            },
        )
        .await?
        .context("Existing repo")?
        .data;
    assert_eq!(releases.total_count, 4);
    assert!(releases.items.is_empty());
    assert!(
        database
            .store
            .latest_release(Uuid::new_v4(), "main", "linux.zip")
            .await?
            .is_none()
    );

    let unit = database
        .local_unit(user.uuid, repo, "pinned-unit", Visibility::Private)
        .await?;
    let reading = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 1)
        .await?;
    let removed = database
        .local_io(unit, "old_input", Direction::Input, Visibility::Private, 2)
        .await?;
    for (name, available) in [
        ("future", false),
        ("v3", false),
        ("dev", false),
        ("v2", true),
    ] {
        let entry = all
            .items
            .iter()
            .find(|tag| tag.tag_name == name)
            .context("Fixture tag")?;
        let tag = database
            .store
            .tag(repo, entry.uuid)
            .await?
            .context("Pinned tag")?;
        sqlx::query(
            "UPDATE units SET target_repository_tag_uuid = $2,
                target_firmware_asset = 'linux.zip' WHERE uuid = $1",
        )
        .bind(unit)
        .bind(tag.uuid)
        .execute(&database.sql)
        .await?;
        let configured = database.store.unit(unit).await?.context("Existing Unit")?;
        assert_eq!(configured.selected_repository_tag_uuid, Some(tag.uuid));
        assert_eq!(configured.selected_asset_available, available, "{name}");
        assert_eq!(
            database
                .store
                .start_firmware_request(
                    &configured,
                    &FirmwareTag::from(&tag),
                    started,
                    FirmwareRequestOrigin::Manual,
                )
                .await?,
            available,
            "{name}",
        );
    }
    for (tag, tag_uuid, status) in [
        ("v2-rc", candidate.uuid, "RequestSent"),
        ("v2", selected.uuid, "Success"),
    ] {
        database
            .store
            .update_unit_state(UnitState {
                unit_uuid: unit,
                json: &serde_json::json!({"pu_tag_version": tag}).to_string(),
                tag_name: tag,
                at: now,
                received_at: now,
                firmware_wait: TimeDelta::minutes(1),
            })
            .await?;
        let current = database.store.unit(unit).await?.context("Existing Unit")?;
        assert_eq!(current.current_repository_tag_uuid, Some(tag_uuid));
        assert_eq!(current.current_tag_name.as_deref(), Some(tag));
        assert_eq!(current.selected_repository_tag_uuid, Some(selected.uuid));
        assert_eq!(current.firmware_update_status.unwrap().as_wire(), status);
    }

    const MOVED_YAML: &str = "contract_version: v1\nsearch: {name: moved, type: sensor, description: New contract, platforms: [linux]}\ninput:\n  new_input: {type: int}\noutput:\n  reading: {type: int}\n";
    let documents = Arc::new(UnitManifestRepository::new()?);
    let moved = |yaml: &str| -> Result<RepositorySyncUpdate> {
        let manifest = documents.read(yaml.as_bytes())?;
        Ok(RepositorySyncUpdate {
            snapshot: RepositorySnapshot {
                branches: vec!["test".into()],
                tag_groups: vec![group(
                    "test",
                    yaml.as_bytes(),
                    vec![release(
                        "v2",
                        -2,
                        "linux.zip",
                        "https://example.test/replacement.zip",
                    )],
                )],
            },
            search: None,
            latest_release: None,
            topics_by_tag: [("v2".into(), new_topics(&manifest).into())].into(),
        })
    };
    let set_last_value = async |enabled| {
        sqlx::query("UPDATE instance_settings SET pu_datapipe_default_last_value_enable = $1")
            .bind(enabled)
            .execute(&database.sql)
            .await
    };
    let read_pipe = async |topic: &str| {
        sqlx::query_as::<_, (bool, Option<serde_json::Value>)>(
            "SELECT is_data_pipe_active, data_pipe_yml::jsonb FROM units_io
             WHERE unit_uuid = $1 AND topic_name = $2",
        )
        .bind(unit)
        .bind(topic)
        .fetch_one(&database.sql)
        .await
    };
    set_last_value(false).await?;
    let retag_at = started + TimeDelta::minutes(1);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, retag_at, retag_at)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, retag_at, Some(moved(MOVED_YAML)?), None)
        .await?;
    let updated = database
        .store
        .tag(repo, selected.uuid)
        .await?
        .context("Existing tag")?;
    assert_ne!(updated.revision, selected.revision);
    assert_eq!(updated.unit_yml_file, MOVED_YAML.as_bytes());
    assert_eq!(updated.available_branches, ["test"]);
    assert_eq!(
        updated.assets[0].url,
        "https://example.test/replacement.zip"
    );
    assert!(database.store.tag(repo, candidate.uuid).await?.is_none());
    let agent = Agent::User(UserAgent {
        uuid: user.uuid,
        role: UserRole::User,
    });
    let unit_topics = ListUnitTopics {
        store: database.store.clone(),
        selected: ReadSelectedManifest {
            tags: database.store.clone(),
            documents: documents.clone(),
        },
        domain: TestDatabase::DOMAIN.into(),
    };
    let topics = unit_topics.execute(&agent, unit).await?;
    assert_eq!(
        topics.output["reading"].topic,
        format!("{}/{reading}", TestDatabase::DOMAIN)
    );
    assert!(topics.input.contains_key("new_input"));
    assert!(!topics.input.contains_key("old_input"));
    assert_eq!(read_pipe("new_input").await?, (false, None));
    assert_eq!(
        read_pipe("state").await?,
        (
            true,
            Some(serde_json::to_value(DataPipeConfig::default_log_window())?)
        )
    );
    assert_eq!(
        read_pipe("update").await?,
        (
            true,
            Some(serde_json::to_value(DataPipeConfig::default_last_value())?)
        )
    );
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM units_io WHERE uuid = $1)")
            .bind(removed)
            .fetch_one(&database.sql)
            .await?
    );

    set_last_value(true).await?;
    let extended_at = retag_at + TimeDelta::seconds(30);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, extended_at, extended_at)
            .await?,
        SyncClaim::Started(_)
    ));
    let extended_yaml = format!("{MOVED_YAML}  new_output: {{type: float}}\n");
    database
        .store
        .finish_repository_sync(repo, extended_at, Some(moved(&extended_yaml)?), None)
        .await?;
    assert_eq!(read_pipe("new_input").await?, (false, None));
    assert_eq!(
        read_pipe("new_output").await?,
        (
            true,
            Some(serde_json::to_value(
                DataPipeConfig::default_last_value_for(ValueType::Number)
            )?)
        )
    );

    sqlx::query("UPDATE units SET firmware_update_status = 'RequestSent', last_firmware_update_datetime = $2 WHERE uuid = $1")
        .bind(unit).bind(retag_at).execute(&database.sql).await?;

    let new_snapshot = RepositorySyncUpdate {
        snapshot: RepositorySnapshot {
            branches: vec!["main".into()],
            tag_groups: Vec::new(),
        },
        search: None,
        latest_release: None,
        topics_by_tag: Default::default(),
    };
    let next = retag_at + TimeDelta::minutes(1);
    assert!(matches!(
        database
            .store
            .claim_repository_sync(repo, next, next)
            .await?,
        SyncClaim::Started(_)
    ));
    database
        .store
        .finish_repository_sync(repo, next, Some(new_snapshot), None)
        .await?;
    assert!(
        database
            .store
            .latest_release(repo, "main", "linux.zip")
            .await?
            .is_none()
    );
    let current = database.store.unit(unit).await?.unwrap();
    assert_eq!(current.target_repository_tag_uuid, None);
    assert_eq!(current.current_repository_tag_uuid, None);
    assert_eq!(current.selected_repository_tag_uuid, None);
    assert_eq!(current.target_firmware_asset, None);
    assert!(current.firmware_update_status.is_none());
    assert!(!current.selected_asset_available);
    assert!(database.store.tag(repo, selected.uuid).await?.is_none());
    assert!(
        matches!(unit_topics.execute(&agent, unit).await, Err(ApplicationError::Fault(fault))
        if fault.code == ErrorCode::GitRepoVersionMissing)
    );
    Ok(())
}

struct UnavailableGitHost;

struct VersionCatalogFixture;

impl GitHosting for VersionCatalogFixture {
    async fn validate_credentials(&self, _: GitPlatform, _: &str, _: &GitCredentials) -> bool {
        unreachable!("The fixture repository is public");
    }

    async fn snapshot(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        use crate::use_cases::repositories::mutation::{RepositoryTagGroup, SyncedTag};
        let now = Utc::now();
        let group = |name: &str, hours: Option<i64>, asset_count: usize, unit_yml_file| {
            RepositoryTagGroup {
                available_branches: vec!["main".into()],
                unit_yml_file,
                tags: vec![SyncedTag {
                    tag_name: name.into(),
                    release_publish_datetime: hours.map(|hours| now + TimeDelta::hours(hours)),
                    assets: hours.map(|_| {
                        (0..asset_count)
                            .map(|index| FirmwareAsset {
                                name: format!("program-{index}.zip"),
                                url: format!("https://example.test/{name}/{index}"),
                            })
                            .collect()
                    }),
                }],
            }
        };
        let manifest = |name: &str, additional_search_fields: &str| {
            Some(format!(
            "contract_version: v1\nsearch: {{name: {name}, type: sensor, description: Test firmware, platforms: [linux]{additional_search_fields}}}\n"
        ).into_bytes())
        };
        Ok(RepositorySnapshot {
            branches: vec!["main".into()],
            tag_groups: vec![
                group("v3-bad", Some(-1), 1, Some(b"not a manifest".to_vec())),
                group("v2-empty", Some(-2), 0, manifest("empty-release", "")),
                group("dev", None, 0, manifest("development", "")),
                group(
                    "v1-good",
                    Some(-3),
                    2,
                    manifest("published-firmware", ", execution_type: interpreted"),
                ),
                group("missing", None, 0, None),
            ],
        })
    }
}

async fn repository_catalog_versions_use_the_same_manifest_for_search_and_the_release_summary()
-> Result<()> {
    use crate::use_cases::pagination::Page;
    use crate::use_cases::repositories::mutation::SyncClaim;
    use crate::use_cases::repositories::{RepositoryCatalog, RepositoryFilter};

    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database.local_repo(user.uuid).await?;
    let refresh = RefreshRepository {
        store: database.store.clone(),
        platforms: VersionCatalogFixture,
        vault: EncryptedRepositoryVault::new(None),
        manifests: Arc::new(UnitManifestRepository::new()?),
        notifier: NoProcessor,
    };
    assert!(matches!(
        refresh.execute(repo, Some(user.uuid)).await?,
        RepoStatus::Updated
    ));
    sqlx::query(
        "UPDATE repo
         SET front_unit_yml_search = front_unit_yml_search || '{\"execution_type\": \"interpreted\"}'::jsonb
         WHERE uuid = $1",
    )
    .bind(repo)
    .execute(&database.sql)
    .await?;
    let filter = RepositoryFilter {
        uuids: vec![repo],
        creator_uuid: None,
        public: None,
        has_manifest: Some(true),
        search: "published-firmware".into(),
        creation: SortOrder::Descending,
        update: SortOrder::Descending,
        url: None,
        child_unit_count: None,
    };
    let page = database
        .store
        .list(
            &filter,
            Page {
                offset: 0,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(page.total_count, 1);
    let details = &page.items[0].repository;
    let release = details
        .latest_release
        .as_ref()
        .context("Repo release summary")?;
    assert_eq!(release.tag_name, "v1-good");
    assert_eq!(release.asset_count, 2);
    let search = details
        .front_unit_yml_search
        .as_ref()
        .context("Search metadata")?;
    assert_eq!(search.name, "published-firmware");
    assert_eq!(search.unit_type, "sensor");
    assert_eq!(search.platforms, ["linux"]);
    assert_eq!(search.description, "Test firmware");
    let details = database
        .store
        .find(repo)
        .await?
        .context("Repository details")?;
    assert_eq!(
        details.repository.front_unit_yml_search.unwrap().name,
        search.name
    );
    let now = Utc::now().naive_utc();
    let SyncClaim::Started(snapshot) = database.store.claim_repository_sync(repo, now, now).await?
    else {
        anyhow::bail!("The stored search metadata must not block synchronization");
    };
    assert_eq!(snapshot.front_unit_yml_search.unwrap().name, search.name);
    let other = RepositoryFilter {
        search: "development".into(),
        ..filter
    };
    let page = database
        .store
        .list(
            &other,
            Page {
                offset: 0,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(page.total_count, 0);
    assert!(page.items.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM repository_tags WHERE repo_uuid = $1")
            .bind(repo)
            .fetch_one(&database.sql)
            .await?,
        3
    );
    sqlx::query("UPDATE repo SET repository_url = $1 WHERE uuid = $2")
        .bind("https://github.com/w7a8n1y4a/first-alphabetically.git")
        .bind(repo)
        .execute(&database.sql)
        .await?;
    let popular = database.local_repo(user.uuid).await?;
    database
        .local_unit(user.uuid, popular, "repo-order-unit", Visibility::Public)
        .await?;
    let by_units = RepositoryFilter {
        uuids: vec![repo, popular],
        has_manifest: None,
        search: String::new(),
        child_unit_count: Some(SortOrder::Descending),
        ..other
    };
    for (offset, expected) in [(0, popular), (1, repo)] {
        let page = database
            .store
            .list(&by_units, Page { offset, limit: 1 })
            .await?;
        assert_eq!(page.total_count, 2);
        assert_eq!(page.items[0].repository.uuid, expected);
    }
    Ok(())
}

impl UnavailableGitHost {
    const TIMEOUT: &str = "External Git platform request timed out";
}

impl GitHosting for UnavailableGitHost {
    async fn validate_credentials(&self, _: GitPlatform, _: &str, _: &GitCredentials) -> bool {
        unreachable!("Public repository synchronization does not validate credentials");
    }

    async fn snapshot(
        &self,
        _: &Repository,
        _: Option<&GitCredentials>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        Err(Fault::git_platform_invalid(ErrorCode::GitPlatformTimeout, Self::TIMEOUT).into())
    }
}

async fn repository_sync_failure_persists_the_error_and_terminal_notice() -> Result<()> {
    const URL: &str = "https://git.pepemoss.com/pepe/pepeunit/units/gitlab_unit_pub_test.git";
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    let repo = database
        .store
        .insert_repository(
            NewRepository {
                uuid: Uuid::new_v4(),
                creator: user.uuid,
                platform: GitPlatform::Gitlab,
                url: URL.into(),
                public: true,
                credentials: None,
                at: Utc::now().naive_utc(),
            },
            PngIcons.generate(URL.into()).await?,
        )
        .await?
        .context("Insert the firmware repository")?;
    sqlx::query("UPDATE repo SET branches = ARRAY['main'] WHERE uuid = $1")
        .bind(repo.uuid)
        .execute(&database.sql)
        .await?;
    let tag_uuid = database
        .repository_tag(
            repo.uuid,
            "v2",
            "retained manifest",
            &[FirmwareAsset {
                name: "linux".into(),
                url: "https://example.test/v2/linux".into(),
            }],
        )
        .await?;
    let refresh = RefreshRepository {
        store: database.store.clone(),
        platforms: UnavailableGitHost,
        vault: EncryptedRepositoryVault::new(None),
        manifests: Arc::new(UnitManifestRepository::new()?),
        notifier: NoProcessor,
    };
    let kind = OperationKind::UpdateRepo;
    let task = CreateOperation(database.store.clone())
        .execute(user.uuid, kind)
        .await?;
    let mut targets = crate::entities::operations::OperationTargets::default();
    let outcome = refresh
        .run_job(
            RepositoryJob::One {
                uuid: repo.uuid,
                requester: Some(user.uuid),
                repository_url: repo.repository_url,
            },
            &mut targets,
        )
        .await;
    assert!(matches!(
        &outcome,
        Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoSyncFailed
    ));
    FinishOperation(database.store.clone())
        .execute_with_targets(task, outcome, targets)
        .await?;

    let (status, error): (String, String) =
        sqlx::query_as("SELECT sync_status, sync_error FROM repo WHERE uuid = $1")
            .bind(repo.uuid)
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(status, RepoStatus::Error.as_wire());
    assert!(error.contains(UnavailableGitHost::TIMEOUT));
    let agent = Agent::User(UserAgent {
        uuid: user.uuid,
        role: UserRole::User,
    });
    let details = ReadRepository(database.store.clone())
        .execute(&agent, repo.uuid)
        .await?;
    assert_eq!(details.repository.branches, ["main"]);
    let assets = ListFirmwareAssets(database.store.clone())
        .execute(&agent, repo.uuid, "main", Some(tag_uuid))
        .await?;
    assert_eq!(assets, ["linux"]);
    let saved = database
        .store
        .tag(repo.uuid, tag_uuid)
        .await?
        .context("Existing tag")?;
    assert_eq!(saved.unit_yml_file, b"retained manifest");
    assert_eq!(saved.assets[0].url, "https://example.test/v2/linux");
    let notice: serde_json::Value = sqlx::query_scalar(
        "SELECT data FROM notifications
         WHERE user_uuid = $1 AND type = $2 AND data->>'status' = $3",
    )
    .bind(user.uuid)
    .bind(kind.as_wire())
    .bind(OperationStatus::Error.as_wire())
    .fetch_one(&database.sql)
    .await?;
    assert_eq!(notice["result"], error);
    assert_eq!(notice["targets"]["items"][0]["repository_url"], URL);
    assert_eq!(
        notice["targets"]["items"][0]["repository_uuid"],
        repo.uuid.to_string()
    );
    Ok(())
}

cases! {
    async repository_snapshot_selects_releases_by_publication_and_confirms_reported_tags,
    async repository_catalog_versions_use_the_same_manifest_for_search_and_the_release_summary,
    async repository_sync_failure_persists_the_error_and_terminal_notice,
}
