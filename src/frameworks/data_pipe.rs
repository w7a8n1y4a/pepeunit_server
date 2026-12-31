use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow};
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod log_reset;
use self::log_reset::LogCutoffs;
pub(crate) use self::log_reset::{
    DeviceLogHistory, LogHistoryWriter, LogResetRequest, WriteRequest,
};

use crate::entities::devices::payload::Rejection;
use crate::entities::telemetry::data_pipe::Alert;
use crate::frameworks::lifecycle;
use crate::frameworks::settings::{DataPipeEnvironment, PipeRuntimeSettings};
use crate::interface_adapters::inbound::mqtt::{
    BrokerSettings, MqttPublisher, QueuedMessage, metrics::MqttMetrics,
};
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::interface_adapters::outbound::postgres::{DataPipeSettingsRow, PostgresStore};
use crate::interface_adapters::outbound::processor_configuration::PostgresDefinitions;
use crate::interface_adapters::outbound::redis::ConfigurationSignals;
use crate::interface_adapters::outbound::routing_meter::RoutingMeter;
use crate::interface_adapters::outbound::security::jwt::JwtTokens;
use crate::use_cases::telemetry::buffers::{
    AggregationRecord, FlushMode, FlushTelemetry, LastValue, Record, TelemetryStorage, WindowRecord,
};
use crate::use_cases::telemetry::configuration::{
    PipeConfigurations, RefreshConfiguration, Snapshot,
};
use crate::use_cases::telemetry::process_message::{
    MessageEffect, MessagePorts, OutgoingMessage, ProcessMessage, UnitState,
};
use crate::use_cases::telemetry::resources::{RecordTraffic, ResourceMeter};

pub struct DataPipe {
    pub(crate) external_links: crate::frameworks::link_jobs::LinkQueue,
    pub environment: DataPipeEnvironment,
    pub postgres: PostgresStore,
    pub tokens: JwtTokens,
    pub routing_meter: RoutingMeter,
    pub mqtt_metrics: Arc<MqttMetrics>,
    pub(crate) log_writer: LogHistoryWriter,
}

struct LiveConfiguration {
    snapshot: ArcSwap<Snapshot>,
    pipes: ArcSwap<PipeConfigurations>,
    enabled: AtomicBool,
}

struct ProcessorIo {
    external_links: crate::frameworks::link_jobs::LinkQueue,
    postgres: PostgresStore,
    publisher: MqttPublisher,
    effects: mpsc::Sender<WriteRequest>,
    resources: ResourceMeter,
    routing_meter: RoutingMeter,
    mqtt_metrics: Arc<MqttMetrics>,
}

struct Storage {
    postgres: PostgresStore,
    records: ClickHouseStore,
    window: ClickHouseStore,
    aggregation: ClickHouseStore,
}

impl DataPipe {
    const SHARDS_PER_RUNTIME_THREAD: usize = 4;
    const MAX_SHARDS: usize = 64;
    const INBOX_CAPACITY_PER_SHARD: usize = 1024;
    const MAX_INBOX_CAPACITY: usize = 32 * Self::INBOX_CAPACITY_PER_SHARD;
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

    pub(crate) fn worker_count() -> usize {
        let scheduler_threads = std::thread::available_parallelism().map_or(1, usize::from);
        (scheduler_threads * Self::SHARDS_PER_RUNTIME_THREAD).min(Self::MAX_SHARDS)
    }

    async fn run_session(&self, shutdown: CancellationToken) -> Result<()> {
        let shards = Self::worker_count();
        let inbox_capacity =
            (shards * Self::INBOX_CAPACITY_PER_SHARD).min(Self::MAX_INBOX_CAPACITY);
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
        let resources = postgres.resources.clone();
        let storage = Storage {
            postgres: postgres.clone(),
            records: clickhouse,
            window: ClickHouseStore::new(&self.environment.clickhouse_dsn)?,
            aggregation: ClickHouseStore::new(&self.environment.clickhouse_dsn)?,
        };
        let metrics_storage = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        let maintenance_storage = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        let (effects, effect_inbox) = mpsc::channel(Self::EFFECT_CAPACITY);
        self.log_writer.set_writer(Some(effects.clone()));
        resources.set_writer(Some(Arc::new(self.log_writer.clone())));
        let io = Arc::new(ProcessorIo {
            external_links: self.external_links.clone(),
            postgres: postgres.clone(),
            publisher,
            effects,
            resources: resources.clone(),
            routing_meter: self.routing_meter.clone(),
            mqtt_metrics: self.mqtt_metrics.clone(),
        });
        let runtime = Arc::new(runtime);
        let mut workers = JoinSet::new();
        let mut inboxes = Vec::with_capacity(shards);
        for _ in 0..shards {
            let (sender, inbox) = mpsc::unbounded_channel();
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
            storage,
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
        let mut ingress = tokio::spawn(subscriber.run(
            inboxes,
            inbox_capacity,
            self.mqtt_metrics.clone(),
            shutdown.clone(),
        ));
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

        self.postgres.resources.set_writer(None);
        self.log_writer.set_writer(None);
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
        RefreshConfiguration<PostgresStore, PostgresDefinitions>,
        Arc<LiveConfiguration>,
    )> {
        let settings = self.postgres.data_pipe_settings().await?;
        let clickhouse = ClickHouseStore::new(&self.environment.clickhouse_dsn)?;
        clickhouse.check().await?;
        let signals = ConfigurationSignals::connect(&self.environment.redis_dsn).await?;
        let refresh = RefreshConfiguration {
            database: self.postgres.clone(),
            definitions: PostgresDefinitions::new(self.postgres.clone())?,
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
        mut inbox: mpsc::UnboundedReceiver<QueuedMessage>,
        io: Arc<ProcessorIo>,
        configuration: Arc<LiveConfiguration>,
        runtime: Arc<PipeRuntimeSettings>,
    ) -> Result<()> {
        let mut processor = ProcessMessage::new(io.as_ref(), &runtime.processing);
        let mut active_probe = std::sync::Weak::new();
        let mut calibration = ProcessMessage::new(io.as_ref(), &runtime.processing);
        let mut batch = Vec::with_capacity(Self::RECEIVE_BATCH_SIZE);
        while inbox.recv_many(&mut batch, Self::RECEIVE_BATCH_SIZE).await != 0 {
            for queued in batch.drain(..) {
                let mut message = queued.into_message();
                if let Some(timing) = &mut message.routing_timestamp {
                    timing.processing_started = Instant::now();
                }
                if let Some(probe) = io.resources.probe(message.unit_io_uuid) {
                    if active_probe.as_ptr() != Arc::as_ptr(&probe) {
                        active_probe = Arc::downgrade(&probe);
                        calibration = ProcessMessage::new(io.as_ref(), &runtime.processing);
                    }
                    if let Err(error) = calibration
                        .execute(&probe.snapshot, Some(&probe.pipes), message)
                        .await
                    {
                        tracing::debug!(%error, "Cannot process calibration sample");
                    }
                    continue;
                }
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
        Ok(())
    }

    pub(crate) async fn write_effects<S: TelemetryStorage, M: RecordTraffic>(
        mut inbox: mpsc::Receiver<WriteRequest>,
        storage: S,
        traffic: M,
        batch_size: usize,
        flush_interval: Duration,
    ) -> Result<()> {
        let mut ticker = lifecycle::interval(flush_interval);
        let mut flush = FlushTelemetry::new(storage, traffic);
        let mut log_cutoffs = LogCutoffs::default();
        let mut received = Vec::with_capacity(Self::RECEIVE_BATCH_SIZE);
        let read_ahead_limit = inbox.max_capacity();
        let mut closed = false;
        loop {
            if closed && received.is_empty() {
                break;
            }
            let mode = tokio::select! {
                biased;
                _ = ticker.tick() => FlushMode::Periodic,
                () = std::future::ready(()), if !received.is_empty() => FlushMode::Batch(batch_size),
                count = inbox.recv_many(&mut received, Self::RECEIVE_BATCH_SIZE), if !closed => {
                    closed = count == 0;
                    FlushMode::Batch(batch_size)
                }
            };
            for request in received.drain(..) {
                match request {
                    WriteRequest::Persist(write) if log_cutoffs.accepts(&write) => {
                        flush.pending.add(write);
                    }
                    WriteRequest::Persist(_) => {}
                    WriteRequest::Flush(completed) => {
                        if flush.pending.prepare(FlushMode::Periodic) {
                            Self::flush_pending(&mut flush).await;
                        }
                        let _ = completed.send(());
                    }
                    WriteRequest::ClearLogs(reset) => {
                        log_cutoffs.clear(reset, &mut flush.pending).await;
                    }
                }
            }
            if flush.pending.prepare(mode) {
                let mut commit = std::pin::pin!(Self::flush_pending(&mut flush));
                loop {
                    let remaining = read_ahead_limit - received.len();
                    tokio::select! {
                        biased;
                        () = &mut commit => break,
                        count = inbox.recv_many(&mut received, remaining), if !closed && remaining != 0 => {
                            closed = count == 0;
                        }
                    }
                }
            }
        }
        if flush.pending.prepare(FlushMode::Periodic) {
            Self::flush_pending(&mut flush).await;
        }
        Ok(())
    }

    async fn flush_pending<S: TelemetryStorage, M: RecordTraffic>(
        flush: &mut FlushTelemetry<S, M>,
    ) {
        while let Err(error) = flush.execute().await {
            tracing::warn!(error = %format_args!("{error:#}"), "Retrying DataPipe flush");
            sleep(Self::RECONNECT_DELAY).await;
        }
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
        refresh: RefreshConfiguration<PostgresStore, PostgresDefinitions>,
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

impl MessagePorts for ProcessorIo {
    fn billing_allows(&self, user_uuid: Uuid) -> bool {
        self.postgres.billing_allows(user_uuid)
    }
    async fn external(
        &self,
        delivery: crate::use_cases::federation::delivery::Dispatch,
    ) -> Result<()> {
        use crate::use_cases::federation::links::LinkStore;
        let target = delivery.destination.clone();
        if let Err(error) = self.external_links.enqueue(delivery) {
            if let Some(link) = self
                .postgres
                .proposal(&target.peer, target.proposal)
                .await?
            {
                self.postgres
                    .delivery_result(link.uuid, Some("BufferFull"))
                    .await?;
            }
            return Err(error);
        }
        Ok(())
    }
    async fn effect(&self, event: MessageEffect) -> Result<()> {
        match event {
            MessageEffect::Resource(increment) => {
                self.resources.record(increment);
                Ok(())
            }
            MessageEffect::Persist(write) => self
                .effects
                .send(WriteRequest::Persist(write))
                .await
                .context("DataPipe writer stopped"),
        }
    }

    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        let timing = message.routing_timestamp;
        let publishing_started = timing.map(|_| Instant::now());
        self.publisher.publish(message).await?;
        self.mqtt_metrics.forwarded();
        if let Some((timing, publishing_started)) = timing.zip(publishing_started) {
            let finished = Instant::now();
            self.routing_meter.record(
                timing.run,
                finished - timing.received,
                timing.processing_started - timing.received,
                finished - publishing_started,
            );
        }
        Ok(())
    }

    fn record_forwarding(&self, elapsed: Duration, succeeded: bool) {
        self.mqtt_metrics.record_forwarding(elapsed, succeeded);
    }

    async fn reject(&self, unit_io_uuid: Uuid, reason: &Rejection) -> Result<()> {
        self.postgres
            .set_last_message_error(unit_io_uuid, reason)
            .await
    }

    async fn update_state(&self, state: UnitState<'_>) -> Result<()> {
        self.postgres.update_unit_state(state).await
    }

    async fn touch_unit(&self, unit_uuid: Uuid, at: DateTime<Utc>) -> Result<()> {
        self.postgres.touch_unit(unit_uuid, at).await
    }
}

impl TelemetryStorage for Storage {
    async fn last_values(&self, values: &std::collections::HashMap<Uuid, LastValue>) -> Result<()> {
        self.postgres.store_last_values(values).await
    }

    async fn records(&self, token: Uuid, records: &[Record]) -> Result<()> {
        self.records.insert_records(token, records).await
    }

    async fn window(&self, token: Uuid, records: &[WindowRecord]) -> Result<()> {
        self.window.insert_window(token, records).await
    }

    async fn aggregation(&self, token: Uuid, records: &[AggregationRecord]) -> Result<()> {
        self.aggregation.insert_aggregation(token, records).await
    }

    async fn alerts(&self, alerts: &[Alert]) -> Result<()> {
        self.postgres.store_alerts(alerts).await
    }
}
