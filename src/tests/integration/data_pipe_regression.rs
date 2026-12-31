use std::{collections::HashMap, env, fs::File, sync::Arc};

use crate::entities::{
    devices::topics::{Direction, Visibility},
    identity::{Agent, UserAgent, UserRole},
    instances::PublicSettings,
    shared::error_code::ErrorCode,
    telemetry::{
        data_pipe::{Alert, AlertTarget, DataPipeConfig, PipeState, Policy},
        samples::StoredSample,
    },
};
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{
        data_pipe_config::YamlDataPipe, sample_csv::DataPipeCsv,
        unit_manifest::UnitManifestRepository,
    },
    postgres::PostgresStore,
};
use crate::use_cases::{
    devices::{
        access::MqttTopics,
        unit_io::{ChangeUnitIoSettings, ReadUnitIo, UnitIoSettings},
        unit_management::ReadSelectedManifest,
    },
    errors::ApplicationError,
    pagination::PageRequest,
    telemetry::{
        buffers::{
            AggregationRecord, FlushMode, FlushTelemetry, LastValue, Record, TelemetryStorage,
            WindowRecord,
        },
        pipe_documents::{
            DataPipeDocuments, DownloadDataPipeConfig, PipeConfiguration, PreviewDataPipeConfig,
            ReadDataPipeOptions, SaveDataPipeConfig,
        },
        process_message::TelemetryWrite,
        resources::{RecordTraffic, ResourceIncrement},
        sample_archives::{ExportDataPipeSamples, ImportDataPipeSamples},
        samples::{ClearDataPipeSamples, ReadDataPipeSamples, SampleFilter},
    },
};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use chrono::{TimeDelta, Timelike, Utc};
use serde_json::json;
use uuid::Uuid;

use super::{NoProcessor, TestDatabase};

struct LastValueStorage(PostgresStore);

struct NoTraffic;

impl RecordTraffic for NoTraffic {
    fn record(&self, _: ResourceIncrement) {}
}

impl TelemetryStorage for LastValueStorage {
    async fn last_values(&self, values: &HashMap<Uuid, LastValue>) -> Result<()> {
        self.0.store_last_values(values).await
    }

    async fn records(&self, _: Uuid, _: &[Record]) -> Result<()> {
        bail!("Unexpected NRecords write")
    }

    async fn window(&self, _: Uuid, _: &[WindowRecord]) -> Result<()> {
        bail!("Unexpected TimeWindow write")
    }

    async fn aggregation(&self, _: Uuid, _: &[AggregationRecord]) -> Result<()> {
        bail!("Unexpected Aggregation write")
    }

    async fn alerts(&self, _: &[Alert]) -> Result<()> {
        bail!("Unexpected alert write")
    }
}

async fn default_last_value_persists_json_within_its_character_and_rate_limits() -> Result<()> {
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "last-value", Visibility::Private)
        .await?;
    let io = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;
    let target = AlertTarget {
        unit_io_uuid: io,
        unit_uuid: unit,
        creator_uuid: creator,
        unit_name: "last-value".into(),
        topic_name: "reading".into(),
    };
    let config = DataPipeConfig::default_last_value();
    let mut state = PipeState::default();
    let at = Utc::now().with_nanosecond(0).context("A whole second")?;
    let first = json!({"state": "a".repeat(488)}).to_string();
    let second = json!({"state": "é".repeat(488)}).to_string();
    let too_long = json!({"state": "é".repeat(489)}).to_string();
    assert_eq!(first.len(), 500);
    assert_eq!(second.chars().count(), 500);
    assert!(second.len() > 500);
    assert_eq!(too_long.chars().count(), 501);

    let mut flush = FlushTelemetry::new(LastValueStorage(database.store.clone()), NoTraffic);
    let read = ReadUnitIo(database.store.clone());
    let actor = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    assert!(read.execute(&Agent::Unit(unit), io).await.is_err());
    for (offset, value, accepted) in [
        (0, first.as_str(), true),
        (4, second.as_str(), false),
        (5, too_long.as_str(), false),
        (5, second.as_str(), true),
    ] {
        let at = at + TimeDelta::seconds(offset);
        let result = config.process(
            &target,
            &mut state,
            &Bytes::copy_from_slice(value.as_bytes()),
            false,
            at,
        )?;
        assert_eq!(result.is_some(), accepted);
        if let Some(result) = result {
            flush
                .pending
                .add(TelemetryWrite::Sample(io, creator, result.sample));
            assert!(!flush.pending.prepare(FlushMode::Batch(100)));
            assert!(flush.pending.prepare(FlushMode::Periodic));
            flush.execute().await?;
        }

        let row = read.execute(&actor, io).await?;
        let expected = if accepted { value } else { first.as_str() };
        assert_eq!(row.state.as_deref(), Some(expected));
        let expected_at = if accepted {
            at
        } else {
            at - TimeDelta::seconds(offset)
        };
        assert_eq!(row.last_update_datetime, expected_at.naive_utc());
    }
    Ok(())
}

async fn invalid_data_pipe_config_and_csv_keep_the_previous_configuration_and_history() -> Result<()>
{
    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let agent = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "pipe-unit", Visibility::Public)
        .await?;
    let io = database
        .local_io(unit, "reading", Direction::Output, Visibility::Public, 0)
        .await?;
    database
        .repository_tag(
            repo,
            "fixture",
            r#"
contract_version: v1
search:
  name: pipe-fixture
  description: Test DataPipe history
  type: sensor
  execution_type: interpreted
  platforms: [linux]
output:
  reading: {type: int, min: 0, max: 100}
"#,
            &[],
        )
        .await?;
    let directory = tempfile::tempdir()?;
    let documents = YamlDataPipe::new(directory.path().to_path_buf())?;
    let configs = Arc::new(PipeConfiguration {
        store: database.store.clone(),
        read: ReadUnitIo(database.store.clone()),
        selected: ReadSelectedManifest {
            tags: database.store.clone(),
            documents: Arc::new(UnitManifestRepository::new()?),
        },
        documents: documents.clone(),
    });
    let save = SaveDataPipeConfig {
        configs: configs.clone(),
        notifier: NoProcessor,
    };
    let read = ReadUnitIo(database.store.clone());
    let valid = include_bytes!("../api_e2e/data/datapipe/data_pipe_n_records.yaml");
    let inactive = save.execute(&agent, io, valid.to_vec()).await;
    assert!(
        matches!(inactive, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DatapipeNotActive)
    );
    let options = ReadDataPipeOptions(configs.clone())
        .execute(&agent, io)
        .await?;
    let options = serde_json::to_value(options)?;
    assert_eq!(options["value_type"], "int");
    assert_eq!(options["numeric_filter_range"]["max"], 100);
    ChangeUnitIoSettings {
        store: database.store.clone(),
        notifier: NoProcessor,
    }
    .execute(
        &agent,
        io,
        UnitIoSettings {
            is_data_pipe_active: Some(true),
            ..Default::default()
        },
    )
    .await?;
    let preview = PreviewDataPipeConfig(configs);
    assert!(
        preview
            .execute(&agent, Some(io), valid.to_vec())
            .await?
            .is_empty()
    );
    save.execute(&agent, io, valid.to_vec()).await?;
    let saved = read
        .execute(&agent, io)
        .await?
        .data_pipe_yml
        .context("Stored DataPipe configuration")?;
    let bad = b"active_period: {}\nfilters: wrong\nprocessing_policy: {}";
    assert!(
        !preview
            .execute(&agent, Some(io), bad.to_vec())
            .await?
            .is_empty()
    );
    let invalid = save.execute(&agent, io, bad.to_vec()).await;
    assert!(
        matches!(invalid, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DatapipeConfigInvalid)
    );
    assert_eq!(
        read.execute(&agent, io).await?.data_pipe_yml.as_deref(),
        Some(saved.as_str())
    );
    assert!(documents.load(&saved)?.policy() == Policy::NRecords);
    let downloaded = DownloadDataPipeConfig {
        store: database.store.clone(),
        documents: documents.clone(),
    }
    .execute(&agent, io)
    .await?;
    let decoded = documents.decode(std::fs::read(&downloaded)?).await?;
    assert!(
        matches!(decoded.as_ref(), crate::use_cases::telemetry::pipe_documents::ConfigDocument::Parsed(config) if config.policy() == Policy::NRecords)
    );

    let history = ClickHouseStore::new(&env::var("PEPEUNIT_TEST_CLICKHOUSE_URL")?)?;
    history.upgrade_schema().await?;
    let csv = DataPipeCsv {
        directory: directory.path().to_path_buf(),
        minimum_window: PublicSettings::TIME_WINDOW_SIZES[0],
    };
    let import = ImportDataPipeSamples {
        maximum_rows: 100_000,
        units: database.store.clone(),
        history: history.clone(),
        documents: documents.clone(),
        csv: csv.clone(),
    };
    let export = ExportDataPipeSamples {
        maximum_rows: 100_000,
        units: database.store.clone(),
        history: history.clone(),
        documents,
        csv,
    };
    let empty = export.execute(&agent, io).await;
    assert!(
        matches!(empty, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DatapipeNoData)
    );
    let time = Utc::now().with_nanosecond(0).context("Second precision")?;
    let first = (time - TimeDelta::seconds(30)).to_rfc3339();
    let second = (time - TimeDelta::seconds(20)).to_rfc3339();
    let archive = |first: &str, second: &str| {
        format!("state,create_datetime\n10,{first}\n20,{second}\n").into_bytes()
    };
    import.execute(&agent, io, archive(&first, &second)).await?;
    let malformed = import.execute(&agent, io, archive(&second, &first)).await;
    assert!(
        matches!(malformed, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DatapipeCsvNotMonotonic)
    );
    let source = Agent::Unit(unit);
    let read = ReadDataPipeSamples {
        maximum_days: 365,
        units: database.store.clone(),
        history: history.clone(),
    };
    let mut filter = SampleFilter::latest(io, Policy::NRecords);
    filter.relative_time = Some("1h".into());
    let page = read
        .execute(
            &source,
            filter,
            PageRequest {
                offset: Some(1.into()),
                limit: Some(1.into()),
            },
            10,
        )
        .await?;
    assert_eq!(page.total_count, 2);
    let [StoredSample::NRecords { record, max_count }] = &page.items[..] else {
        anyhow::bail!("Expected one NRecords sample");
    };
    assert_eq!((record.unit_io_uuid, *max_count), (io, 100));
    assert_eq!(record.state.parse::<f64>()?, 10.0);
    assert_eq!(record.created, (time - TimeDelta::seconds(30)).naive_utc());
    let mut invalid_filter = SampleFilter::latest(io, Policy::NRecords);
    invalid_filter.relative_time = Some("1q".into());
    let invalid = read
        .execute(&agent, invalid_filter, PageRequest::default(), 10)
        .await;
    assert!(
        matches!(invalid, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::DatapipeRelativeTimeInvalid)
    );

    let zipped = export.execute(&source, io).await?;
    let mut zipped = zip::ZipArchive::new(File::open(&zipped)?)?;
    assert_eq!(zipped.len(), 1);
    let mut csv = csv::Reader::from_reader(zipped.by_index(0)?);
    let header = csv.headers()?.clone();
    assert_eq!(&header[0], "unit_io_uuid");
    assert_eq!(&header[1], "state");
    let rows = csv.records().collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][1].parse::<f64>()?, 10.0);
    assert_eq!(rows[1][1].parse::<f64>()?, 20.0);
    let clear = ClearDataPipeSamples {
        units: database.store.clone(),
        history,
    };
    let unauthorized = clear.execute(&source, io).await;
    assert!(
        matches!(unauthorized, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::AccessAgentTypeNotAllowed)
    );
    clear.execute(&agent, io).await?;
    let cleared = read
        .execute(
            &agent,
            SampleFilter::latest(io, Policy::NRecords),
            PageRequest::default(),
            10,
        )
        .await?;
    assert_eq!(cleared.total_count, 0);
    assert!(cleared.items.is_empty());
    Ok(())
}

async fn meter_hour_captures_payer_and_storage_once_and_replays_missing_minutes() -> Result<()> {
    use crate::entities::instances::monitoring::InstanceResourceSample;
    use crate::entities::telemetry::data_pipe::{
        AggregatedPoint, Aggregation, StatePoint, ValueType,
    };
    use crate::use_cases::instances::{
        metering::{MeterHour, MeteredHistory, ReadLoad},
        monitoring::collection::WriteResourceHistory,
    };
    use crate::use_cases::telemetry::resources::{MessageCounts, ResourceWindow};
    use chrono::DurationRound;

    let database = TestDatabase::new().await?;
    let creator = database.register(&TestDatabase::key()?).await?.uuid;
    let previous = database.register(&TestDatabase::key()?).await?.uuid;
    let repo = database.local_repo(creator).await?;
    let unit = database
        .local_unit(creator, repo, "metering", Visibility::Private)
        .await?;
    let output = database
        .local_io(unit, "reading", Direction::Output, Visibility::Private, 0)
        .await?;
    let input = database
        .local_io(unit, "standby", Direction::Input, Visibility::Private, 0)
        .await?;
    sqlx::query("UPDATE units_io SET state = '☃' WHERE uuid=$1")
        .bind(input)
        .execute(&database.sql)
        .await?;
    let mut url = url::Url::parse(&env::var("PEPEUNIT_TEST_CLICKHOUSE_URL")?)?;
    anyhow::ensure!(
        url.host_str() == Some("clickhouse") && url.path() == "/pepeunit_test",
        "Use isolated ClickHouse"
    );
    let admin = ClickHouseStore::new(url.as_str())?
        .open_native_client()
        .await?;
    let name = format!("pepeunit_meter_{}", Uuid::new_v4().simple());
    url.set_path(&name);
    let result = async {
        let history = ClickHouseStore::new(url.as_str())?;
        history.upgrade_schema().await?;
        let today = Utc::now().duration_trunc(TimeDelta::days(1))?;
        let start = today - TimeDelta::hours(2);
        let point = |value| StatePoint {
            value: Bytes::from_static(value),
            kind: ValueType::Number,
            at: start,
        };
        history
            .insert_records(
                Uuid::new_v4(),
                &[Record {
                    user_uuid: creator,
                    unit_io_uuid: output,
                    point: point(b"42"),
                    max_count: 10,
                }],
            )
            .await?;
        history
            .insert_window(
                Uuid::new_v4(),
                &[WindowRecord {
                    user_uuid: creator,
                    unit_io_uuid: output,
                    point: point(b"2345"),
                    expires_at: today + TimeDelta::days(1),
                }],
            )
            .await?;
        history
            .insert_aggregation(
                Uuid::new_v4(),
                &[AggregationRecord {
                    user_uuid: creator,
                    unit_io_uuid: output,
                    point: AggregatedPoint {
                        start,
                        end: start + TimeDelta::minutes(1),
                        calculated_at: start + TimeDelta::minutes(2),
                        value: 2.5,
                        seconds: 60,
                        function: Aggregation::Avg,
                    },
                }],
            )
            .await?;
        for (minute, cpu_percent, is_calibration) in [
            (-1, 60.0, false),
            (0, 100.0, false),
            (1, 100.0, true),
            (10, 95.0, false),
        ] {
            history
                .append_resource_sample(InstanceResourceSample {
                    create_datetime: start + TimeDelta::minutes(minute),
                    cpu_percent,
                    pu_instance_network_speed_limit: 1000,
                    pu_instance_network_monthly_traffic_limit: 1_000_000_000,
                    pu_instance_network_traffic_reset_day: 1,
                    pu_instance_pg_size_limit: 100,
                    pu_instance_cc_size_limit: 200,
                    is_calibration,
                    ..Default::default()
                })
                .await?;
        }
        let rows = [ResourceWindow {
            unit_io_uuid: output,
            start,
            user_uuid: previous,
            messages: MessageCounts {
                local_in: 1,
                local_out: 2,
                external_in: 3,
                external_out: 4,
            },
            ..Default::default()
        }];
        let token = Uuid::new_v4();
        history.insert_resources(token, &rows).await?;
        history.insert_resources(token, &rows).await?;
        database.store.resources.record(ResourceIncrement {
            user_uuid: creator,
            unit_io_uuid: output,
            at: start + TimeDelta::minutes(4),
            messages: MessageCounts {
                local_out: 3,
                ..Default::default()
            },
            ..Default::default()
        });
        let meter = MeterHour {
            store: database.store.clone(),
            history: history.clone(),
        };
        let usage = meter.execute(start).await?;
        assert_eq!(usage.users.len(), 2);
        let old = usage
            .users
            .iter()
            .find(|row| row.user_uuid == previous)
            .context("Old owner")?;
        assert_eq!((old.weighted_messages, old.stored_bytes), (17, 0));
        let current = usage
            .users
            .iter()
            .find(|row| row.user_uuid == creator)
            .context("Current owner")?;
        assert_eq!((current.weighted_messages, current.stored_bytes), (3, 17));
        assert_eq!(usage.minute_multipliers.iter().flatten().count(), 2);
        assert_eq!(usage.minute_multipliers[0], Some(32_f64.powf(0.25)));
        assert_eq!(usage.minute_multipliers[1], None);
        assert_eq!(usage.minute_multipliers[10], Some(32.0));
        assert_eq!(history.storage_snapshot(start).await?.len(), 2);
        sqlx::query("DELETE FROM units_io WHERE uuid=$1")
            .bind(output)
            .execute(&database.sql)
            .await?;
        let replay = meter.execute(start).await?;
        assert_eq!(
            replay
                .users
                .iter()
                .map(|user| user.stored_bytes)
                .sum::<u64>(),
            17
        );
        let idle = meter.execute(start + TimeDelta::hours(1)).await?;
        assert!(idle.minute_multipliers.iter().all(Option::is_none));
        assert_eq!(idle.users.len(), 1);
        assert_eq!(
            (idle.users[0].weighted_messages, idle.users[0].stored_bytes),
            (0, 3)
        );
        let preview = ReadLoad { history }.preview(today).await?;
        assert_eq!(preview.len(), 3);
        assert_eq!(
            preview
                .iter()
                .map(|usage| usage.weighted_messages)
                .sum::<u64>(),
            20
        );
        assert_eq!(
            preview.iter().map(|usage| usage.stored_bytes).sum::<u64>(),
            20
        );
        assert_eq!(preview[2].multiplier, 0.0);
        let mut probe = database.store.start_probe(8, 4)?;
        assert!(!database.store.billing_allows(creator));
        assert!(database.store.start_probe(8, 4).is_err());
        let routes = probe.routes().to_vec();
        assert_eq!(routes.len(), 4);
        for route in &routes {
            assert!(database.store.calibration_topic(route.output));
            assert!(database.store.calibration_topic(route.input));
        }
        assert!(!database.store.calibration_topic(output));
        let record = |unit_io_uuid| {
            database.store.resources.record(ResourceIncrement {
                unit_io_uuid,
                user_uuid: database.store.resources.probe_user(),
                messages: MessageCounts {
                    local_out: 1,
                    ..Default::default()
                },
                written_samples: 1,
                ..Default::default()
            });
        };
        record(routes[0].output);
        assert_eq!(probe.counts(), (0, 1, 1));
        probe.renew()?;
        assert!(!database.store.billing_allows(creator));
        assert!(database.store.start_probe(8, 4).is_err());
        assert_eq!(probe.routes().len(), 4);
        for route in &routes {
            assert!(!database.store.calibration_topic(route.output));
            assert!(!database.store.calibration_topic(route.input));
            record(route.output);
        }
        assert_eq!(probe.counts(), (0, 0, 0));
        let renewed = probe.routes().to_vec();
        for route in &renewed {
            assert!(database.store.calibration_topic(route.output));
            assert!(database.store.calibration_topic(route.input));
            record(route.output);
        }
        assert_eq!(probe.counts(), (0, 4, 4));
        drop(probe);
        assert!(database.store.billing_allows(creator));
        for route in &renewed {
            assert!(!database.store.calibration_topic(route.output));
            assert!(!database.store.calibration_topic(route.input));
        }

        use crate::use_cases::billing::{Accounts,CloseHour,Ledger,RecordMinute};
        sqlx::raw_sql(
            "UPDATE instance_settings SET pu_ff_billing_enable=true,pu_billing_resource_price=2400,
             pu_billing_daily_bonus_credits=3,pu_billing_calibrated_ops_per_second=1,pu_billing_calibrated_at=now(),
             pu_billing_eth_address='0x1111111111111111111111111111111111111111',
             pu_billing_eth_rpc_urls=ARRAY['http://127.0.0.1:1','http://127.0.0.2:1'],
             pu_instance_pg_size_limit=5000,pu_instance_cc_size_limit=5000;
             UPDATE users SET is_billing_initialized=true, bonus_balance_wei=3,
                 billing_daily_limit_wei=100, is_billing_bonus_only=false;"
        ).execute(&database.sql).await?;
        sqlx::query("UPDATE billing_schedule SET next_hour=$1,last_bonus_day=($1 AT TIME ZONE 'UTC')::date")
            .bind(start).execute(&database.sql).await?;
        sqlx::query("INSERT INTO billing_eth_deposits VALUES(1,'credit',1,'hash','from','to',100,now(),$1)")
            .bind(creator).execute(&database.sql).await?;
        let yesterday=today-TimeDelta::hours(1);
        for at in [yesterday,today] {
            database.store.open_hour(at).await?;
            meter.history.append_resource_sample(InstanceResourceSample {
                create_datetime:at,cpu_percent:50.,
                pu_instance_network_speed_limit:1000,pu_instance_network_monthly_traffic_limit:1_000_000_000,
                pu_instance_network_traffic_reset_day:1,
                pu_instance_pg_size_limit:5000,pu_instance_cc_size_limit:5000,
                ..Default::default()
            }).await?;
            RecordMinute{ledger:database.store.clone(),load:ReadLoad{history:meter.history.clone()}}.execute(at).await?;
        }
        sqlx::query("UPDATE instance_settings SET pu_billing_daily_bonus_credits=0")
            .execute(&database.sql).await?;
        let recovery=CloseHour{ledger:database.store.clone(),meter};
        for _ in 0..2 {
            recovery.execute(today+TimeDelta::hours(1),false).await?;
            let balance=database.store.balance(creator).await?;
            assert_eq!(balance.bonus_balance_wei,"0");
            assert_eq!(balance.spent_today_wei,"3");
            assert_eq!(balance.main_balance_wei,"100");
        }
        let debits:Vec<(String,String)>=sqlx::query_as(
            "SELECT bonus_debit_wei::text,main_debit_wei::text FROM billing_user_hours WHERE user_uuid=$1 ORDER BY hour_utc"
        ).bind(creator).fetch_all(&database.sql).await?;
        assert_eq!(debits,vec![("3".into(),"0".into());2]);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let cleanup = admin
        .execute(format!("DROP DATABASE IF EXISTS {name} SYNC"))
        .await;
    result?;
    cleanup?;
    Ok(())
}

cases! {
    async meter_hour_captures_payer_and_storage_once_and_replays_missing_minutes,
    async default_last_value_persists_json_within_its_character_and_rate_limits,
    async invalid_data_pipe_config_and_csv_keep_the_previous_configuration_and_history,
}
