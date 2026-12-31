use super::{data_pipe::DataPipe, settings::MqttEndpoint};
use crate::entities::{
    operations::{
        OperationKind, OperationStatus,
        calibration::{
            CalibrationHistory, CalibrationLimits, CalibrationReport, CalibrationRun,
            CalibrationStep, StopReason,
        },
    },
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::inbound::mqtt::{BrokerSettings, ROUTING_RUN_PROPERTY};
use crate::interface_adapters::outbound::{
    emqx::{BrokerCounters, EmqxManagement, Management},
    monitoring::linux::LinuxResources,
    postgres::{PostgresStore, metering::CalibrationProbe},
    routing_meter::RoutingMeter,
    security::jwt::JwtTokens,
};
use crate::use_cases::{
    billing::Calibration,
    errors::{ApplicationError, Fault},
    instances::monitoring::collection::ResourceQuotasStore,
    operations::CreateOperation,
    telemetry::{configuration::ProbeRoute, routing_timing::RoutingTimings},
};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use futures_util::{
    future::try_join_all,
    stream::{FuturesUnordered, StreamExt},
};
use rumqttc::{
    AsyncClient, Event, EventLoop, Incoming, Publish, PublishOptions, PublishProperties, QoS,
    SubscribeReasonCode,
};
use serde::{Deserialize, Serialize};
use std::{io::Read, path::PathBuf, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct CalibrationJobs {
    pub limits: Option<CalibrationLimits>,
    pub emqx: EmqxManagement,
    pub active: Arc<arc_swap::ArcSwapOption<CalibrationRun>>,
    pub routing_meter: RoutingMeter,
    pub store: PostgresStore,
    pub tasks: TaskTracker,
    pub shutdown: CancellationToken,
    pub domain: String,
    pub endpoint: MqttEndpoint,
    pub proc_root: PathBuf,
    pub tokens: JwtTokens,
}

#[derive(Serialize, Deserialize)]
struct Stage {
    host: String,
    port: u16,
    domain: String,
    routes: Vec<ProbeRoute>,
    timing: Uuid,
    token: String,
    window: usize,
    rate: u64,
    offset: u64,
}

#[derive(Serialize, Deserialize)]
struct Delivery {
    elapsed_ms: u64,
    complete: bool,
    sent: u64,
    received: u64,
    max_lag_ms: u64,
}

struct TimingSample<'a> {
    meter: &'a RoutingMeter,
    id: Uuid,
}

impl<'a> TimingSample<'a> {
    fn start(meter: &'a RoutingMeter) -> Self {
        let id = Uuid::new_v4();
        meter.start(id);
        Self { meter, id }
    }

    fn record(&self, step: &mut CalibrationStep) {
        if let Some(timing) = self.meter.read(self.id) {
            step.routing_samples = Some(timing.samples);
            step.queue_p95_upper_micros = timing.queue_p95_upper_micros;
            step.publish_p95_upper_micros = timing.publish_p95_upper_micros;
        }
    }
}

impl Drop for TimingSample<'_> {
    fn drop(&mut self) {
        self.meter.remove(self.id);
    }
}

impl Calibration for CalibrationJobs {
    fn running(&self) -> bool {
        self.store.is_calibration()
    }
    async fn history(&self) -> Result<CalibrationHistory> {
        let active = self.active.load_full();
        let mut history = self.store.calibration_history().await?;
        if let Some(run) = active {
            history.include_active(&run);
        }
        history.is_calibrating |= self.running();
        Ok(history)
    }

    async fn start(&self, owner: Uuid) -> Result<Uuid, ApplicationError> {
        if !self.store.data_pipe_settings().await?.enabled {
            return Err(Fault::instance_invalid(
                ErrorCode::InstanceSettingsInvalid,
                "Enable DataPipe before calibration",
            )
            .into());
        }
        let limits = self.limits.ok_or_else(|| Fault::instance_invalid(
            ErrorCode::InstanceSettingsInvalid, "Calibration requires MQTT QoS 1, a free client slot and at least one connection and message per second",
        ))?;
        let mut probe = self
            .store
            .start_probe(DataPipe::worker_count(), limits.routes)
            .map_err(|_| {
                Fault::operation_task_invalid(
                    ErrorCode::OperationTaskCooldown,
                    "Calibration is unavailable or already running",
                )
            })?;
        let started_at = Utc::now();
        let id = CreateOperation(self.store.clone())
            .execute(owner, OperationKind::Calibration)
            .await?;
        let mut run = CalibrationRun {
            operation_uuid: id,
            status: OperationStatus::Running,
            started_at,
            finished_at: None,
            report: CalibrationReport {
                route_count: probe.routes().len(),
                mqtt_queue_limit: Some(limits.queue),
                mqtt_window: Some(limits.window),
                mqtt_rate_limit: Some(limits.rate),
                ..Default::default()
            },
        };
        self.active.store(Some(Arc::new(run.clone())));
        let jobs = self.clone();
        drop(self.tasks.spawn(async move {
            let result = tokio::select! {
                () = jobs.shutdown.cancelled() => Ok(StopReason::Interrupted),
                result = jobs.run(&mut probe, &mut run, limits) => result,
            };
            let reason = result.unwrap_or_else(|error| {
                tracing::warn!(operation=%id, error=%format_args!("{error:#}"), "Calibration failed");
                error.downcast_ref::<StopReason>().copied().unwrap_or(StopReason::Unknown)
            });
            run.report.finish(reason);
            if let Err(error) = jobs.store.finish_calibration(id, &run.report).await {
                tracing::error!(operation=%id, %error, "Could not save calibration");
                run.report.finish(StopReason::Save);
                if let Err(error) = jobs.store.finish_calibration(id, &run.report).await {
                    tracing::error!(operation=%id, %error, "Cannot finish calibration operation");
                }
            }
            jobs.active.store(None);
            drop(probe);
        }));
        Ok(id)
    }
}

impl CalibrationJobs {
    const METRICS_TIMEOUT: Duration = Duration::from_secs(1);

    async fn broker_counters(api: &mut Option<Management<'_>>) -> Option<BrokerCounters> {
        match timeout(Self::METRICS_TIMEOUT, api.as_ref()?.counters()).await {
            Ok(Ok(counters)) => Some(counters),
            _ => {
                *api = None;
                None
            }
        }
    }

    async fn run(
        &self,
        probe: &mut CalibrationProbe,
        run: &mut CalibrationRun,
        mqtt: CalibrationLimits,
    ) -> Result<StopReason> {
        let limits = self
            .store
            .resource_quotas()
            .await
            .context(StopReason::Limits)?;
        run.report.network_limit_bytes_per_second = Some(limits.network_bytes_per_second);
        let mut broker = timeout(Self::METRICS_TIMEOUT, self.emqx.observe())
            .await
            .ok()
            .and_then(Result::ok);
        let mut before = Self::broker_counters(&mut broker).await;
        let mut monitor = LinuxResources::new(self.proc_root.clone());
        let mut offset = 0;
        monitor
            .probe(&limits.network_interfaces)
            .await
            .context(StopReason::Measurement)?;
        loop {
            let (rate, window) = match run.report.next_attempt(mqtt) {
                Ok(attempt) => attempt,
                Err(reason) => return Ok(reason),
            };
            if run
                .report
                .steps
                .last()
                .is_some_and(|step| step.stop_reason.is_some())
            {
                probe.renew().context(StopReason::Datapipe)?;
                offset = 0;
            }
            let timing = TimingSample::start(&self.routing_meter);
            let stage = Stage {
                host: self.endpoint.host.clone(),
                port: self.endpoint.port,
                domain: self.domain.clone(),
                routes: probe.routes().to_vec(),
                timing: timing.id,
                window,
                token: self
                    .tokens
                    .issue_backend_session(&self.domain, Utc::now().timestamp() + 60)
                    .context(StopReason::Mqtt)?,
                rate,
                offset,
            };
            let mut step = CalibrationStep {
                messages_per_second: rate,
                mqtt_window: Some(window),
                expected_messages: rate * CalibrationReport::SECONDS,
                ..Default::default()
            };
            let start = Instant::now();
            let outcome = stage.exercise(probe, &mut step).await;
            let (delivered, processed, stored) = probe.counts();
            step.processed_messages = processed.saturating_sub(offset);
            step.delivered_messages = delivered.saturating_sub(offset);
            step.stored_messages = stored.saturating_sub(offset);
            step.duration_ms = start.elapsed().as_millis() as u64;
            timing.record(&mut step);
            let sample = monitor
                .probe(&limits.network_interfaces)
                .await
                .context(StopReason::Measurement)
                .and_then(|usage| usage.context(StopReason::Measurement));
            if let Ok(usage) = &sample {
                let network = usage.network_rx_bytes_per_second + usage.network_tx_bytes_per_second;
                step.cpu_percent = Some(usage.cpu_percent);
                step.ram_percent = Some(usage.ram_percent);
                step.network_percent =
                    Some(100. * network / limits.network_bytes_per_second as f64);
                step.network_bytes_per_second = Some(network);
            }
            let after = Self::broker_counters(&mut broker).await;
            if let Some(delta) = after
                .zip(before)
                .and_then(|(end, start)| end.difference(start))
            {
                step.mqtt_queue_full_drops = delta.delivery_queue_full;
                step.mqtt_quota_drops = Some(delta.quota_exceeded);
                if let Some(elapsed) = step.mqtt_elapsed_ms.filter(|ms| *ms > 0) {
                    let interval = if step.mqtt_received_messages == Some(step.expected_messages) {
                        elapsed.max(CalibrationReport::SECONDS * 1000)
                    } else {
                        elapsed
                    };
                    step.mqtt_broker_sent_per_second =
                        Some(delta.sent as f64 * 1000. / interval as f64);
                }
            }
            before = after;
            let result = outcome.and_then(|limit| match limit {
                Some(reason) => Ok(Some(reason)),
                None => sample.map(|_| step.resource_limit(run.report.resource_limit_percent)),
            });
            step.stop_reason = match &result {
                Ok(reason) => *reason,
                Err(error) => Some(
                    error
                        .downcast_ref::<StopReason>()
                        .copied()
                        .unwrap_or(StopReason::Unknown),
                ),
            };
            offset += step.expected_messages;
            run.report.steps.push(step);
            result?;
            self.active.store(Some(Arc::new(run.clone())));
        }
    }
}

impl Stage {
    const DRAIN_MS: u64 = 900;
    const MAX_LAG_MS: u64 = 500;
    const FINISH_GRACE_MS: u64 = CalibrationReport::SECONDS * 10;
    const TIMING_INTERVAL: u64 = 67;

    async fn exercise(
        &self,
        probe: &CalibrationProbe,
        step: &mut CalibrationStep,
    ) -> Result<Option<StopReason>> {
        let delivery = timeout(Duration::from_secs(15), self.execute())
            .await
            .context(StopReason::MqttTimeout)??;
        step.mqtt_elapsed_ms = Some(delivery.elapsed_ms);
        step.mqtt_sent_messages = Some(delivery.sent);
        step.mqtt_received_messages = Some(delivery.received);
        step.mqtt_max_lag_ms = Some(delivery.max_lag_ms);
        if !delivery.complete
            || delivery.elapsed_ms > CalibrationReport::SECONDS * 1000 + Self::FINISH_GRACE_MS
        {
            return Ok(Some(StopReason::MqttDelivery));
        }
        let expected = self.offset + step.expected_messages;
        let start = Instant::now();
        let drained = timeout(Duration::from_millis(Self::DRAIN_MS), async {
            loop {
                probe.flush().await?;
                if probe.counts() == (expected, expected, expected) {
                    return Ok::<_, anyhow::Error>(());
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        step.datapipe_wait_ms = Some(start.elapsed().as_millis() as u64);
        match drained {
            Ok(result) => result.context(StopReason::Datapipe).map(|()| None),
            Err(_) => {
                let (delivered, processed, _) = probe.counts();
                if delivered != expected || processed != expected {
                    Ok(Some(StopReason::ProcessingTimeout))
                } else {
                    Ok(Some(StopReason::DatapipeTimeout))
                }
            }
        }
    }

    async fn execute(&self) -> Result<Delivery> {
        let mut child = super::lifecycle::child_command()
            .context(StopReason::Launch)?
            .arg("calibration-worker")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context(StopReason::Launch)?;
        let mut stdin = child.stdin.take().context(StopReason::Launch)?;
        stdin
            .write_all(&serde_json::to_vec(self)?)
            .await
            .context(StopReason::Launch)?;
        drop(stdin);
        let output = child.wait_with_output().await.context(StopReason::Mqtt)?;
        ensure!(output.status.success(), StopReason::Mqtt);
        serde_json::from_slice(&output.stdout).context(StopReason::Mqtt)
    }

    async fn connect_route(&self, input: &str) -> Result<(AsyncClient, EventLoop)> {
        let (client, mut events) = BrokerSettings {
            host: &self.host,
            port: self.port,
            domain: &self.domain,
            token: &self.token,
            keep_alive: 20,
        }
        .calibration_client()?;
        loop {
            match events.poll().await? {
                Event::Incoming(Incoming::ConnAck(_)) => {
                    client.try_subscribe(input, QoS::AtLeastOnce)?;
                }
                Event::Incoming(Incoming::SubAck(ack)) => {
                    ensure!(
                        ack.return_codes == [SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                        "Calibration subscription rejected"
                    );
                    return Ok((client, events));
                }
                _ => {}
            }
        }
    }

    async fn next_reply(
        route: usize,
        events: &mut EventLoop,
    ) -> Result<(usize, &mut EventLoop, Publish)> {
        loop {
            if let Event::Incoming(Incoming::Publish(packet)) = events.poll().await? {
                return Ok((route, events, packet));
            }
        }
    }

    async fn generate(self) -> Result<Delivery> {
        ensure!(
            (1..=CalibrationLimits::MAX_RATE).contains(&self.rate)
                && (1..=1024).contains(&self.window),
            "Invalid calibration rate"
        );
        ensure!(!self.routes.is_empty(), "Missing calibration routes");
        let routes = self
            .routes
            .iter()
            .map(|route| {
                (
                    format!("{}/{}", self.domain, route.output),
                    format!("{}/{}", self.domain, route.input),
                )
            })
            .collect::<Vec<_>>();
        let (clients, mut connections): (Vec<_>, Vec<_>) =
            try_join_all(routes.iter().map(|(_, input)| self.connect_route(input)))
                .await?
                .into_iter()
                .unzip();
        let start = Instant::now();
        let total = self.rate * CalibrationReport::SECONDS;
        let mut sent = 0;
        let window = tokio::sync::Semaphore::new(self.window);
        let producer = async {
            for id in 1..=total {
                let scheduled = start + Duration::from_secs_f64((id - 1) as f64 / self.rate as f64);
                if scheduled > Instant::now() {
                    sleep_until(scheduled).await;
                }
                window.acquire().await?.forget();
                let mut publish = PublishOptions::at_least_once();
                if (id - 1).is_multiple_of(Self::TIMING_INTERVAL) {
                    publish = publish.properties(PublishProperties {
                        user_properties: vec![(
                            ROUTING_RUN_PROPERTY.to_owned(),
                            self.timing.to_string(),
                        )],
                        ..Default::default()
                    });
                }
                let route = (id - 1) as usize % routes.len();
                let (output, _) = &routes[route];
                clients[route]
                    .publish(
                        output.clone(),
                        (self.offset + id).to_string().into_bytes(),
                        publish,
                    )
                    .await?;
                sent += 1;
            }
            Ok::<_, anyhow::Error>(())
        };
        let mut count = 0;
        let mut max_lag = 0.0_f64;
        let lag_ms = |received: u64| {
            (start.elapsed().as_secs_f64() - received as f64 / self.rate as f64) * 1000.
        };
        let consumer = async {
            let mut seen = vec![false; total as usize];
            let mut replies = connections
                .iter_mut()
                .enumerate()
                .map(|(route, events)| Self::next_reply(route, events))
                .collect::<FuturesUnordered<_>>();
            while count < total {
                let (route, events, packet) = replies
                    .next()
                    .await
                    .context("Missing calibration connections")??;
                replies.push(Self::next_reply(route, events));
                let n = std::str::from_utf8(&packet.payload)?.parse::<u64>()?;
                ensure!(
                    n > self.offset && n <= self.offset + total,
                    "Unexpected calibration sequence"
                );
                let index = (n - self.offset - 1) as usize;
                let (_, input) = &routes[route];
                ensure!(
                    index % routes.len() == route && packet.topic.as_ref() == input.as_bytes(),
                    "Unexpected calibration input"
                );
                if !std::mem::replace(&mut seen[index], true) {
                    count += 1;
                    window.add_permits(1);
                }
                max_lag = max_lag.max(lag_ms(count));
                ensure!(max_lag <= Self::MAX_LAG_MS as f64, StopReason::MqttDelivery);
            }
            Ok::<_, anyhow::Error>(())
        };
        let complete = match timeout(
            Duration::from_millis(CalibrationReport::SECONDS * 1000 + Self::MAX_LAG_MS + 50),
            async { tokio::try_join!(producer, consumer) },
        )
        .await
        {
            Ok(Ok(_)) => true,
            Ok(Err(error)) if error.downcast_ref() == Some(&StopReason::MqttDelivery) => false,
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                max_lag = max_lag.max(lag_ms(count));
                false
            }
        };
        Ok(Delivery {
            elapsed_ms: start.elapsed().as_millis() as u64,
            complete,
            sent,
            received: count,
            max_lag_ms: max_lag.ceil() as u64,
        })
    }
}

pub(super) fn worker() -> Result<()> {
    let mut buffer = Vec::new();
    std::io::stdin().take(16384).read_to_end(&mut buffer)?;
    let stage: Stage = serde_json::from_slice(&buffer)?;
    let delivery = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(stage.generate())?;
    println!("{}", serde_json::to_string(&delivery)?);
    Ok(())
}
