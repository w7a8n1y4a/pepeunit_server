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
            false,
        )?;
        assert_eq!(result.is_some(), accepted);
        if let Some(result) = result {
            flush.pending.add(TelemetryWrite::Sample(io, result.sample));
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

cases! {
    async default_last_value_persists_json_within_its_character_and_rate_limits,
    async invalid_data_pipe_config_and_csv_keep_the_previous_configuration_and_history,
}
