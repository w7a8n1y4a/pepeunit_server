use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::entities::devices::payload::Rejection;
use crate::entities::telemetry::data_pipe::Alert;
use crate::entities::telemetry::logs::UnitLog;
use crate::frameworks::settings::{DataPipeEnvironment, PipeRuntimeSettings};
use crate::frameworks::{lifecycle, resource_meter::ResourceMeter};
use crate::interface_adapters::inbound::mqtt::{BrokerSettings, MqttPublisher};
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::interface_adapters::outbound::postgres::{DataPipeSettingsRow, PostgresStore};
use crate::interface_adapters::outbound::processor_configuration::CachedGitDefinitions;
use crate::interface_adapters::outbound::redis::ConfigurationSignals;
use crate::interface_adapters::outbound::routing_meter::RoutingMeter;
use crate::interface_adapters::outbound::security::jwt::JwtTokens;
use crate::interface_adapters::outbound::telemetry_spool::{SpoolReplay, TelemetrySpool};
use crate::use_cases::telemetry::buffers::{
    AggregationRecord, FlushMode, FlushTelemetry, LastValue, Record, TelemetryStorage, WindowRecord,
};
use crate::use_cases::telemetry::configuration::{
    PipeConfigurations, RefreshConfiguration, Snapshot,
};
use crate::use_cases::telemetry::process_message::{
    IncomingMessage, MessageEffect, MessagePorts, OutgoingMessage, ProcessMessage, TelemetryWrite,
    UnitState,
};
use crate::use_cases::telemetry::resources::RecordTraffic;

pub struct DataPipe {
    pub environment: DataPipeEnvironment,
    pub postgres: PostgresStore,
    pub tokens: JwtTokens,
    pub routing_meter: RoutingMeter,
}

struct LiveConfiguration {
    snapshot: ArcSwap<Snapshot>,
    pipes: ArcSwap<PipeConfigurations>,
    enabled: AtomicBool,
}

struct ProcessorIo {
    postgres: PostgresStore,
    logs: ClickHouseStore,
    publisher: MqttPublisher,
    effects: mpsc::Sender<TelemetryRequest>,
    resources: ResourceMeter,
    routing_meter: RoutingMeter,
}

struct ProcessorPorts {
    io: Arc<ProcessorIo>,
    confirmations: Mutex<VecDeque<oneshot::Receiver<()>>>,
}

pub(crate) struct TelemetryRequest {
    write: TelemetryWrite,
    accepted: oneshot::Sender<()>,
}

impl TelemetryRequest {
    pub(crate) fn new(write: TelemetryWrite) -> (Self, oneshot::Receiver<()>) {
        let (accepted, confirmed) = oneshot::channel();
        (Self { write, accepted }, confirmed)
    }
}

struct TelemetryBatch {
    writes: Vec<TelemetryWrite>,
    confirmations: Vec<oneshot::Sender<()>>,
}

struct TelemetryInput {
    inbox: mpsc::Receiver<TelemetryRequest>,
    received: Vec<TelemetryRequest>,
    delayed: Option<TelemetryBatch>,
    closed: bool,
}

impl TelemetryInput {
    async fn receive(&mut self) -> bool {
        self.closed = self
            .inbox
            .recv_many(&mut self.received, DataPipe::RECEIVE_BATCH_SIZE)
            .await
            == 0;
        !self.closed
    }

    async fn stage(&mut self, spool: &mut TelemetrySpool) -> Result<Option<Vec<TelemetryWrite>>> {
        let TelemetryBatch {
            writes,
            confirmations,
        } = self.delayed.take().unwrap_or_else(|| {
            let (writes, confirmations) = self
                .received
                .drain(..)
                .map(|request| (request.write, request.accepted))
                .unzip();
            TelemetryBatch {
                writes,
                confirmations,
            }
        });
        let (writes, accepted) = spool.append(writes).await?;
        if !accepted {
            self.delayed = Some(TelemetryBatch {
                writes,
                confirmations,
            });
            return Ok(None);
        }
        for confirmed in confirmations {
            let _ = confirmed.send(());
        }
        Ok(Some(writes))
    }
}

struct Storage {
    postgres: PostgresStore,
    clickhouse: ClickHouseStore,
}

impl DataPipe {
    const MAX_SHARDS: usize = 32;
    const INBOX_CAPACITY: usize = 1024;
    const EFFECT_CAPACITY: usize = 8192;
    const RECEIVE_BATCH_SIZE: usize = 256;
    const RECONNECT_DELAY: Duration = Duration::from_secs(1);
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(8);

    const RESTART_DELAY: Duration = Duration::from_secs(5);

    pub async fn serve(&self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            if let Err(error) = self.run_session(shutdown.child_token()).await {
                tracing::error!(%error, "Restart DataPipe after a failure");
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = sleep(Self::RESTART_DELAY) => {}
                }
            }
        }
    }

    async fn run_session(&self, shutdown: CancellationToken) -> Result<()> {
        let scheduler_threads = std::thread::available_parallelism().map_or(1, usize::from);
        let shards = scheduler_threads.min(Self::MAX_SHARDS);
        let (clickhouse, settings, signals, refresh, configuration) = tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            result = self.connect() => result?,
        };
        let postgres = self.postgres.clone();
        let runtime = PipeRuntimeSettings::from_row(&settings)?;
        let token = self.tokens.issue_backend(&self.environment.domain)?;

        let broker = BrokerSettings {
            domain: &self.environment.domain,
            host: &self.environment.mqtt_endpoint.host,
            port: self.environment.mqtt_endpoint.port,
            keep_alive: runtime.keep_alive,
            token: &token,
        };
        let (subscriber, publisher, publish_connection) = broker.connections()?;
        let publisher_shutdown = CancellationToken::new();
        let resource_shutdown = CancellationToken::new();
        let resources = ResourceMeter::new(runtime.batch_size);
        let metrics_storage = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        let log_storage = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        let maintenance_storage = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        let spool = tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            result = TelemetrySpool::open(self.environment.repo_cache.clone(), self.environment.domain.clone()) => result?,
        };
        let (effects, effect_inbox) = mpsc::channel(Self::EFFECT_CAPACITY);
        let io = Arc::new(ProcessorIo {
            postgres: postgres.clone(),
            logs: log_storage,
            publisher,
            effects,
            resources: resources.clone(),
            routing_meter: self.routing_meter.clone(),
        });
        let runtime = Arc::new(runtime);
        let mut workers = JoinSet::new();
        let mut inboxes = Vec::with_capacity(shards);
        for _ in 0..shards {
            let (sender, inbox) = mpsc::channel(Self::INBOX_CAPACITY);
            inboxes.push(sender);
            workers.spawn(Self::process(
                inbox,
                Arc::clone(&io),
                Arc::clone(&configuration),
                Arc::clone(&runtime),
            ));
        }
        drop(io);

        let mut writer = tokio::spawn(Self::write_effects(
            effect_inbox,
            spool,
            Storage {
                postgres: postgres.clone(),
                clickhouse,
            },
            resources.clone(),
            runtime.batch_size,
            runtime.flush_interval,
        ));
        let mut meter = tokio::spawn(resources.serve(
            metrics_storage,
            runtime.flush_interval,
            resource_shutdown.clone(),
        ));
        let mut publish_worker = tokio::spawn(publish_connection.run(publisher_shutdown.clone()));
        let mut ingress = tokio::spawn(subscriber.run(inboxes, shutdown.clone()));
        let (changes, change_inbox) = mpsc::channel(1);
        let mut maintenance = JoinSet::new();
        maintenance.spawn(Self::read_signals(
            signals,
            self.environment.redis_dsn.clone(),
            changes,
            shutdown.clone(),
        ));
        maintenance.spawn(Self::reload_configuration(
            refresh,
            configuration.clone(),
            runtime.clone(),
            change_inbox,
            shutdown.clone(),
        ));
        maintenance.spawn(Self::watch_runtime(
            postgres,
            configuration,
            settings,
            shutdown.clone(),
        ));
        maintenance.spawn(Self::clean_records(
            maintenance_storage,
            runtime.cleanup_interval,
            shutdown.clone(),
        ));
        tracing::info!(
            workers = shards,
            buffer_size = runtime.batch_size,
            flush_interval_seconds = runtime.flush_interval.as_secs(),
            "DataPipe started"
        );

        let mut writer_exited = false;
        let mut publisher_exited = false;
        let mut meter_exited = false;
        let mut ingress_exited = false;
        let result = tokio::select! {
            () = shutdown.cancelled() => Ok(()),
            result = maintenance.join_next() => {
                if shutdown.is_cancelled() { Ok(()) } else { Self::task_exit(result, "DataPipe maintenance") }
            },
            result = workers.join_next() => Self::task_exit(result, "DataPipe processing worker"),
            result = &mut writer => {
                writer_exited = true;
                Self::task_exit(Some(result), "DataPipe writer")
            }
            result = &mut meter => {
                meter_exited = true;
                Self::task_exit(Some(result.map(|()| Ok(()))), "UnitIO resource writer")
            }
            result = &mut publish_worker => {
                publisher_exited = true;
                Self::task_exit(Some(result), "DataPipe publisher")
            }
            result = &mut ingress => {
                ingress_exited = true;
                Self::task_exit(Some(result), "DataPipe ingress")
            }
        };

        shutdown.cancel();
        if timeout(Self::SHUTDOWN_TIMEOUT, async {
            if !ingress_exited {
                let _ = (&mut ingress).await;
            }
            while let Some(result) = workers.join_next().await {
                if let Err(error) = result {
                    tracing::error!(%error, "DataPipe processing worker failed during shutdown");
                }
            }
            publisher_shutdown.cancel();
            if !writer_exited {
                let _ = (&mut writer).await;
            }
            resource_shutdown.cancel();
            if !meter_exited {
                let _ = (&mut meter).await;
            }
            if !publisher_exited {
                let _ = (&mut publish_worker).await;
            }
            while maintenance.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tracing::warn!("DataPipe shutdown timed out");
            ingress.abort();
            writer.abort();
            publish_worker.abort();
            meter.abort();
            workers.abort_all();
            maintenance.abort_all();
        }
        result
    }

    async fn connect(
        &self,
    ) -> Result<(
        ClickHouseStore,
        DataPipeSettingsRow,
        ConfigurationSignals,
        RefreshConfiguration<PostgresStore, CachedGitDefinitions>,
        Arc<LiveConfiguration>,
    )> {
        let settings = self.postgres.data_pipe_settings().await?;
        let clickhouse = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        clickhouse.check().await?;
        let signals = ConfigurationSignals::connect(&self.environment.redis_dsn).await?;
        let refresh = RefreshConfiguration {
            database: self.postgres.clone(),
            definitions: CachedGitDefinitions::new(self.environment.repo_cache.clone())?,
        };
        let pipes = refresh.active_pipes(&PipeConfigurations::new()).await?;
        let snapshot = refresh.execute(&Snapshot::default()).await?;
        let configuration = Arc::new(LiveConfiguration {
            snapshot: ArcSwap::from_pointee(snapshot),
            pipes: ArcSwap::from_pointee(pipes),
            enabled: AtomicBool::new(settings.enabled),
        });
        Ok((clickhouse, settings, signals, refresh, configuration))
    }

    async fn process(
        mut inbox: mpsc::Receiver<IncomingMessage>,
        io: Arc<ProcessorIo>,
        configuration: Arc<LiveConfiguration>,
        runtime: Arc<PipeRuntimeSettings>,
    ) -> Result<()> {
        let ports = ProcessorPorts {
            io,
            confirmations: Mutex::new(VecDeque::with_capacity(ProcessorPorts::CONFIRMATION_LIMIT)),
        };
        let mut processor = ProcessMessage::new(&ports, &runtime.processing);
        let mut batch = Vec::with_capacity(Self::RECEIVE_BATCH_SIZE);
        while inbox.recv_many(&mut batch, Self::RECEIVE_BATCH_SIZE).await != 0 {
            for message in batch.drain(..) {
                let snapshot = configuration.snapshot.load_full();
                let pipes = configuration
                    .enabled
                    .load(Ordering::Relaxed)
                    .then(|| configuration.pipes.load_full());
                let uuid = message.unit_io_uuid;
                if let Err(error) = processor
                    .execute(&snapshot, pipes.as_deref(), message)
                    .await
                {
                    tracing::debug!(%uuid, %error, "Cannot process UnitIO message");
                }
            }
        }
        ports.drain().await
    }

    pub(crate) async fn write_effects<S: TelemetryStorage, M: RecordTraffic>(
        inbox: mpsc::Receiver<TelemetryRequest>,
        (mut spool, replay): (TelemetrySpool, SpoolReplay),
        storage: S,
        traffic: M,
        batch_size: usize,
        flush_interval: Duration,
    ) -> Result<()> {
        let mut ticker = lifecycle::interval(flush_interval);
        let mut flush = FlushTelemetry::new(storage, traffic, replay.pending);
        let mut input = TelemetryInput {
            inbox,
            received: Vec::with_capacity(Self::RECEIVE_BATCH_SIZE),
            delayed: None,
            closed: false,
        };
        Self::flush_spool(
            &mut flush,
            &mut spool,
            &mut input,
            FlushMode::Periodic,
            replay.queued,
        )
        .await?;
        loop {
            if input.closed {
                return Self::flush_spool(
                    &mut flush,
                    &mut spool,
                    &mut input,
                    FlushMode::Periodic,
                    Vec::new(),
                )
                .await;
            }
            let ready = if input.delayed.is_some() {
                true
            } else {
                tokio::select! {
                    _ = ticker.tick() => false,
                    ready = input.receive() => ready,
                }
            };
            let mut mode = FlushMode::Periodic;
            if ready && let Some(writes) = input.stage(&mut spool).await? {
                for write in writes {
                    flush.pending.add(write);
                }
                mode = FlushMode::Batch(batch_size);
            }
            Self::flush_spool(&mut flush, &mut spool, &mut input, mode, Vec::new()).await?;
            if input.delayed.is_some() {
                sleep(Self::RECONNECT_DELAY).await;
            }
        }
    }

    async fn flush_spool<S: TelemetryStorage, M: RecordTraffic>(
        flush: &mut FlushTelemetry<S, M>,
        spool: &mut TelemetrySpool,
        input: &mut TelemetryInput,
        mode: FlushMode,
        mut queued: Vec<TelemetryWrite>,
    ) -> Result<()> {
        if flush.pending.prepare(mode) {
            spool.checkpoint(&flush.pending).await?;
        }
        if flush.pending.prepared() {
            {
                let store = async {
                    while let Err(error) = flush.execute().await {
                        tracing::warn!(error = %format_args!("{error:#}"), "Retrying DataPipe flush");
                        sleep(Self::RECONNECT_DELAY).await;
                    }
                };
                tokio::pin!(store);
                loop {
                    tokio::select! {
                        biased;
                        () = &mut store => break,
                        ready = input.receive(), if !input.closed && input.delayed.is_none() => {
                            if ready && let Some(writes) = input.stage(spool).await? {
                                queued.extend(writes);
                            }
                        }
                    }
                }
            }
            for write in queued {
                flush.pending.add(write);
            }
            spool.checkpoint(&flush.pending).await?;
        } else if matches!(mode, FlushMode::Periodic) && spool.has_appended() {
            spool.checkpoint(&flush.pending).await?;
        }
        Ok(())
    }

    async fn read_signals(
        mut redis: ConfigurationSignals,
        dsn: String,
        changes: mpsc::Sender<usize>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        loop {
            let result = tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                result = redis.next() => result,
            };
            match result {
                Ok(0) => {}
                Ok(count) => {
                    tokio::select! {
                        () = shutdown.cancelled() => return Ok(()),
                        result = changes.send(count) => {
                            result.context("Configuration reloader stopped")?;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(error = %format_args!("{error:#}"), "Cannot read DataPipe configuration signals");
                    loop {
                        let connection = tokio::select! {
                            () = shutdown.cancelled() => return Ok(()),
                            result = async {
                                sleep(Self::RECONNECT_DELAY).await;
                                ConfigurationSignals::connect(&dsn).await
                            } => result,
                        };
                        match connection {
                            Ok(mut connection) => {
                                connection.resume_from(&redis);
                                redis = connection;
                                break;
                            }
                            Err(error) => tracing::warn!(%error, "Cannot reconnect to Redis"),
                        }
                    }
                }
            }
        }
    }

    async fn reload_configuration(
        refresh: RefreshConfiguration<PostgresStore, CachedGitDefinitions>,
        configuration: Arc<LiveConfiguration>,
        runtime: Arc<PipeRuntimeSettings>,
        mut changes: mpsc::Receiver<usize>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut timed = lifecycle::interval(runtime.config_interval);
        let mut debounce = lifecycle::interval(runtime.flush_interval);
        let mut pending: usize = 0;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                _ = timed.tick() => {}
                _ = debounce.tick() => { if pending == 0 { continue; } }
                count = changes.recv() => {
                    let count = count.context("Configuration signals stopped")?;
                    pending = pending.saturating_add(count);
                    if pending < runtime.batch_size { continue; }
                }
            };
            let pipes = configuration.pipes.load_full();
            let snapshot = configuration.snapshot.load_full();
            let (pipes, snapshot) = tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                result = async {
                    tokio::join!(refresh.active_pipes(&pipes), refresh.execute(&snapshot))
                } => result,
            };
            let mut succeeded = true;
            match pipes {
                Ok(pipes) => configuration.pipes.store(Arc::new(pipes)),
                Err(error) => {
                    succeeded = false;
                    tracing::error!(%error, "Cannot reload DataPipe configurations");
                }
            }
            match snapshot {
                Ok(snapshot) => configuration.snapshot.store(Arc::new(snapshot)),
                Err(error) => {
                    succeeded = false;
                    tracing::error!(%error, "Cannot reload MessageProcessor snapshot");
                }
            }
            if succeeded {
                pending = 0;
            }
        }
    }

    async fn watch_runtime(
        postgres: PostgresStore,
        configuration: Arc<LiveConfiguration>,
        original: DataPipeSettingsRow,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut ticker = lifecycle::interval(PipeRuntimeSettings::REFRESH_INTERVAL);
        loop {
            let next = tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                result = async {
                    ticker.tick().await;
                    postgres.data_pipe_settings().await
                } => result,
            };
            let next = match next {
                Ok(next) => next,
                Err(error) => {
                    tracing::warn!(%error, "Cannot reload DataPipe runtime settings");
                    continue;
                }
            };
            configuration.enabled.store(next.enabled, Ordering::Relaxed);
            if PipeRuntimeSettings::restart_required(&original, &next) {
                tracing::info!("DataPipe runtime changed, requesting restart");
                shutdown.cancel();
                return Ok(());
            }
        }
    }

    async fn clean_records(
        store: ClickHouseStore,
        interval: Duration,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut ticker = lifecycle::interval(interval);
        loop {
            let result = tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                result = async {
                    ticker.tick().await;
                    store.clean_n_last_records().await
                } => result,
            };
            if let Err(error) = result {
                tracing::error!(%error, "Cannot clean DataPipe NRecords");
            }
        }
    }

    fn task_exit(
        result: Option<Result<Result<()>, tokio::task::JoinError>>,
        name: &str,
    ) -> Result<()> {
        match result {
            Some(Ok(Err(error))) => Err(error).with_context(|| format!("{name} failed")),
            Some(Err(error)) => Err(error).with_context(|| format!("{name} failed")),
            _ => Err(anyhow!("{name} stopped unexpectedly")),
        }
    }
}

impl ProcessorPorts {
    const CONFIRMATION_LIMIT: usize = 64;

    async fn stage(&self, write: TelemetryWrite) -> Result<()> {
        let (request, confirmed) = TelemetryRequest::new(write);
        self.io
            .effects
            .send(request)
            .await
            .context("DataPipe writer stopped")?;
        let oldest = {
            let mut pending = self
                .confirmations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            pending.push_back(confirmed);
            if pending.len() >= Self::CONFIRMATION_LIMIT {
                pending.pop_front()
            } else {
                None
            }
        };
        if let Some(confirmed) = oldest {
            confirmed.await.context("DataPipe write was not staged")?;
        }
        Ok(())
    }

    async fn drain(self) -> Result<()> {
        let pending = self
            .confirmations
            .into_inner()
            .unwrap_or_else(|error| error.into_inner());
        for confirmed in pending {
            confirmed.await.context("DataPipe write was not staged")?;
        }
        Ok(())
    }
}

impl MessagePorts for ProcessorPorts {
    async fn effect(&self, event: MessageEffect) -> Result<()> {
        match event {
            MessageEffect::Resource(increment) => {
                self.io.resources.record(increment);
                Ok(())
            }
            MessageEffect::Persist(write) => self.stage(write).await,
        }
    }

    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        let timing = message.routing_timestamp;
        self.io.publisher.publish(message).await?;
        if let Some(timing) = timing {
            self.io
                .routing_meter
                .record(timing.run, timing.received.elapsed());
        }
        Ok(())
    }

    async fn reject(&self, unit_io_uuid: Uuid, reason: &Rejection) -> Result<()> {
        self.io
            .postgres
            .set_last_message_error(unit_io_uuid, reason)
            .await
    }

    async fn update_state(&self, state: UnitState<'_>) -> Result<()> {
        self.io.postgres.update_unit_state(state).await
    }

    async fn store_logs(&self, logs: &[UnitLog]) -> Result<()> {
        self.io.logs.insert_logs(logs).await
    }

    async fn touch_unit(&self, unit_uuid: Uuid, at: DateTime<Utc>) -> Result<()> {
        self.io.postgres.touch_unit(unit_uuid, at).await
    }
}

impl TelemetryStorage for Storage {
    async fn last_values(&self, values: &std::collections::HashMap<Uuid, LastValue>) -> Result<()> {
        self.postgres.store_last_values(values).await
    }

    async fn records(&self, token: Uuid, records: &[Record]) -> Result<()> {
        self.clickhouse.insert_records(token, records).await
    }

    async fn window(&self, token: Uuid, records: &[WindowRecord]) -> Result<()> {
        self.clickhouse.insert_window(token, records).await
    }

    async fn aggregation(&self, token: Uuid, records: &[AggregationRecord]) -> Result<()> {
        self.clickhouse.insert_aggregation(token, records).await
    }

    async fn alerts(&self, alerts: &[Alert]) -> Result<()> {
        self.postgres.store_alerts(alerts).await
    }
}
