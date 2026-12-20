use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use chrono::{SecondsFormat, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Method, StatusCode};
use serde_json::json;
use tokio::{
    sync::Mutex,
    task::JoinSet,
    time::{Instant, sleep_until, timeout, timeout_at},
};
use uuid::Uuid;

use super::{
    Cleanup, LOAD_REPORT_INTERVAL, Run,
    client::{Account, Api, Repo},
    devices::Device,
    mqtt::{Topic, UnitConnection, UnitPublisher, UnitReceiver},
};
use crate::entities::telemetry::data_pipe::Policy;
use crate::frameworks::{lifecycle, settings::MqttLoadEnvironment};
use crate::interface_adapters::{
    inbound::http::routing_timing,
    outbound::emqx::{BrokerCounters, Management},
};
use crate::use_cases::telemetry::routing_timing::RoutingTiming;

#[path = "mqtt_profile.rs"]
mod profile;
#[path = "mqtt_routing.rs"]
mod routing;
#[path = "../unit/mqtt_load.rs"]
pub(in crate::tests) mod tests;
#[path = "mqtt_verification.rs"]
mod verification;

use profile::{Profile, UnitPlan};
use routing::RoutingReport;
use verification::{IsolatedCounters, Output, Samples, Traffic};

pub(crate) struct MqttLoad;

struct PreparedUnit {
    plan: UnitPlan,
    device: Device,
    output: Topic,
    input: Option<Topic>,
}

struct ConnectedUnit {
    plan: UnitPlan,
    output: Topic,
    input: Option<Topic>,
    connection: UnitConnection,
    warmup_writes: u64,
}

#[derive(Clone, Copy)]
struct PublishWindow {
    start: Instant,
    end: Instant,
    units: usize,
    routing_run: Uuid,
}

struct Pacer {
    interval: Duration,
    next: Mutex<Instant>,
}

#[derive(Default)]
struct Results {
    queued: [u64; Policy::ALL.len()],
    written: [u64; Policy::ALL.len()],
    completed: usize,
    traffic: [Traffic; Policy::ALL.len()],
    samples: [Samples; Policy::ALL.len()],
    routing: RoutingReport,
    routing_timing: Option<RoutingTiming>,
    routed_ingress: [u64; Policy::ALL.len()],
    direct_queued: u64,
    direct_written: u64,
    broker: Option<BrokerCounters>,
    setup: Duration,
    publishing: Duration,
    drain: Duration,
    verification: Duration,
    cleanup: Duration,
}

impl MqttLoad {
    const REPOSITORY: &str = "https://git.pepemoss.com/pepe/pepeunit/units/universal_test_unit.git";
    const SETUP_WORKERS: usize = 32;
    const SETUP_TIMEOUT: Duration = Duration::from_secs(480);
    const HTTP_REQUEST_INTERVAL: Duration = Duration::from_millis(3);
    const UNIT_SETUP_REQUESTS: u32 = 5;
    const UNIT_SETUP_INTERVAL: Duration =
        Self::HTTP_REQUEST_INTERVAL.saturating_mul(Self::UNIT_SETUP_REQUESTS);
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(45);
    const WARMUP_INTERVAL: Duration = Duration::from_millis(2);
    const WARMUP: Bytes = Bytes::from_static(br#"{"readings":[0]}"#);

    pub async fn execute(
        api: Api,
        backend: String,
        environment: MqttLoadEnvironment,
    ) -> Result<()> {
        let profile = Profile::new(
            environment.units,
            environment.messages_per_second,
            environment.duration,
        )?;
        profile.print(&api, Self::REPOSITORY);
        let start = Instant::now();
        let mut results = Results::default();
        let result = async {
            println!("[setup] Reading instance capabilities");
            let run = Run::with_tokens(api, String::new(), backend).await?;
            ensure!(
                run.feature("pu_ff_datapipe_enable"),
                "Enable DataPipe on the test instance"
            );
            let settings = &run.instance["settings"];
            let interval = profile.connection_interval(settings)?;
            let windows = settings["pu_time_window_sizes"]
                .as_array()
                .context("Missing DataPipe time windows")?;
            ensure!(
                windows.iter().any(|value| value.as_u64() == Some(Profile::AGGREGATION_SECONDS)),
                "The MQTT load requires the {}s Aggregation window",
                Profile::AGGREGATION_SECONDS
            );
            let verification_budget = Self::DRAIN_TIMEOUT + verification::CHECK_TIMEOUT;
            let required_window = (profile.duration + verification_budget)
                .as_secs()
                .max(Profile::MIN_WINDOW_SECONDS);
            let time_window = windows
                .iter()
                .filter_map(serde_json::Value::as_u64)
                .filter(|&seconds| seconds >= required_window)
                .min()
                .with_context(|| {
                    format!("PU_TEST_LOAD_MQTT_DURATION requires a DataPipe retention window of at least {required_window}s")
                })?;
            let outcome = Self::run(
                &run,
                &profile,
                &environment,
                interval,
                time_window,
                &mut results,
                start,
            )
            .await;
            println!("[cleanup] Removing the test account and its resources");
            let cleanup_started = Instant::now();
            let cleanup = run.clean_load().await;
            results.cleanup = cleanup_started.elapsed();
            if let Err(error) = &cleanup {
                eprintln!("[cleanup] {error:#}");
            }
            outcome.and(cleanup)
        }
        .await;
        let elapsed = start.elapsed();
        if results.setup.is_zero() {
            results.setup = elapsed.saturating_sub(results.cleanup);
        }
        results.print(&profile, elapsed, result.is_ok());
        result
    }

    async fn run(
        run: &Run,
        profile: &Profile,
        environment: &MqttLoadEnvironment,
        interval: Duration,
        time_window: u64,
        results: &mut Results,
        started: Instant,
    ) -> Result<()> {
        let routing_run = Uuid::new_v4();
        let timing_path = routing_timing::path(routing_run);
        run.track(Cleanup::RoutingTiming(routing_run));
        Api::expect(
            run.api
                .request(Method::PUT, &timing_path, Some(&run.backend)),
            StatusCode::NO_CONTENT,
        )
        .await
        .context("Start server-side MQTT routing timing")?;
        println!("[setup] Registering a test account and synchronizing the firmware repository");
        let user = run.account('l').await?;
        let repo = run
            .repo(&user.token, Self::REPOSITORY, "Gitlab", None)
            .await?;
        let prepared = timeout(
            Self::SETUP_TIMEOUT,
            Self::prepare(run, &user, &repo, profile, time_window),
        )
        .await
        .context("MQTT test fixture setup timed out")??;
        let baseline_environment = prepared
            .first()
            .context("Missing baseline environment")?
            .device
            .environment
            .clone();
        println!(
            "[setup] MQTT broker {} port {} | Keepalive {}s",
            Api::field(&baseline_environment, "PU_MQTT_HOST")?,
            baseline_environment["PU_MQTT_PORT"],
            baseline_environment["PU_MQTT_KEEPALIVE"],
        );
        let pacer = Pacer::new(interval);
        let connect_timeout = interval * prepared.len() as u32 + Duration::from_secs(90);
        let mut devices = timeout(connect_timeout, Self::connect(prepared, &pacer))
            .await
            .context("MQTT test connection setup timed out")??;

        Self::warm_outputs(&mut devices, profile).await?;

        let outputs: Vec<_> = devices
            .iter()
            .map(|device| Output {
                uuid: device.output.uuid.clone(),
                unit: device.plan,
                warmup_writes: device.warmup_writes,
            })
            .collect();
        let baselines: Vec<_> = profile
            .links
            .iter()
            .filter(|link| link.baseline)
            .map(|&link| {
                let input = devices[link.target]
                    .input
                    .clone()
                    .context("Missing baseline Input")?;
                Ok::<_, anyhow::Error>((link, input))
            })
            .collect::<Result<_>>()?;
        pacer.wait().await;
        let baseline = UnitConnection::connect_as(&baseline_environment, &run.backend)
            .await
            .context("Connect the direct MQTT baseline")?;
        for (_, input) in &baselines {
            baseline.publish(input, routing::DIRECT_WARMUP).await?;
        }
        let direct_warmup = baselines.len() as u64;

        let storage = match environment.isolated_storage.as_deref() {
            Some(dsn) => Some(IsolatedCounters::connect(dsn).await?),
            None => None,
        };
        let broker = Self::broker_snapshot(environment).await;
        let start = Instant::now() + Duration::from_secs(1);
        let window = PublishWindow {
            start,
            end: start + profile.duration,
            units: devices.len(),
            routing_run,
        };
        results.setup = start - started;
        let (published, direct) = tokio::join!(
            Self::publish_all(devices, window, results),
            routing::send_baseline(baseline, baselines, window),
        );
        published?;
        let (direct_queued, direct_written) = direct.context("Publish direct MQTT baseline")?;
        results.direct_queued = direct_queued;
        results.direct_written = direct_written
            .checked_sub(direct_warmup)
            .context("Direct MQTT write count is smaller than warmup traffic")?;
        let verification_started = Instant::now();
        if let Some((broker, before)) = broker {
            match broker.counters().await {
                Ok(after) => results.broker = after.difference(before),
                Err(error) => eprintln!("[verify] EMQX counters unavailable: {error:#}"),
            }
        }
        println!(
            "[verify] Checking MQTT ingress, DataPipe writes, and stored values for all four policies"
        );
        let expected_routes = profile.forwarded();
        let read_pacer = Pacer::new(Self::HTTP_REQUEST_INTERVAL);
        let (ingress, samples, ()) = tokio::join!(
            verification::wait_for_ingress(
                run,
                &user,
                &outputs,
                storage.as_ref(),
                results.routed_ingress,
                &mut results.traffic,
                &read_pacer,
            ),
            verification::wait_for_samples(run, &user, &outputs, &mut results.samples, &read_pacer),
            async {
                if let Ok(Some(timing)) = Self::read_routing_timing(run, &timing_path).await
                    && timing.samples >= expected_routes
                {
                    Results::print_routing_timing(timing, expected_routes);
                }
            },
        );
        let timing = Self::read_routing_timing(run, &timing_path).await;
        results.verification = verification_started.elapsed();
        results.routing_timing = timing?;
        ingress.context("Verify MQTT ingress and DataPipe writes")?;
        samples.context("Verify stored DataPipe samples")?;
        results.check(profile, storage.is_some())
    }

    async fn read_routing_timing(run: &Run, path: &str) -> Result<Option<RoutingTiming>> {
        let response = Api::expect(
            run.api.request(Method::GET, path, Some(&run.backend)),
            StatusCode::OK,
        )
        .await
        .context("Read server-side MQTT routing timing")?;
        response
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode server-side MQTT routing timing")
    }

    async fn prepare(
        run: &Run,
        user: &Account,
        repo: &Repo,
        profile: &Profile,
        time_window: u64,
    ) -> Result<Vec<PreparedUnit>> {
        println!(
            "[setup] Creating {} Units and configuring DataPipe",
            profile.units.len()
        );
        let unit_pacer = &Pacer::new(Self::UNIT_SETUP_INTERVAL);
        let mut setups = stream::iter(profile.units.iter().map(|&plan| async move {
            unit_pacer.wait().await;
            let name = plan.name(&run.id);
            let row = run
                .named_unit(user, repo, "Private", &name)
                .await
                .with_context(|| format!("Create MQTT load Unit {}", plan.index + 1))?;
            let device = Device::configure(&run.api, &user.token, &row).await?;
            let output = device.topic("output", plan.output())?;
            let input = plan
                .incoming
                .map(|_| device.topic("input", "temperature_kelvin"))
                .transpose()?;
            Run::configure_pipe(
                &run.api,
                &user.token,
                &output.uuid,
                plan.config(time_window),
            )
            .await?;
            Ok::<_, anyhow::Error>(PreparedUnit {
                plan,
                device,
                output,
                input,
            })
        }))
        .buffered(Self::SETUP_WORKERS);
        let mut devices = Vec::with_capacity(profile.units.len());
        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        while devices.len() < profile.units.len() {
            tokio::select! {
                unit = setups.try_next() => devices.push(unit?.context("Missing prepared Unit")?),
                _ = ticker.tick() => println!("[setup] Units ready {}/{}", devices.len(), profile.units.len()),
            }
        }

        println!(
            "[setup] Creating {} typed Output → Input links",
            profile.links.len()
        );
        {
            let link_pacer = Pacer::new(Self::HTTP_REQUEST_INTERVAL);
            let mut links = stream::iter(profile.links.iter().map(|link| async {
                let source = &devices[link.source].output;
                let input = devices[link.target]
                    .input
                    .as_ref()
                    .context("Missing typed Input")?;
                link_pacer.wait().await;
                Api::expect(
                    run.api
                        .request(Method::POST, "/io-links", Some(&user.token))
                        .json(&json!({"output_uuid": source.uuid, "input_uuid": input.uuid})),
                    StatusCode::CREATED,
                )
                .await?
                .bytes()
                .await?;
                Ok::<_, anyhow::Error>(())
            }))
            .buffer_unordered(Self::SETUP_WORKERS);
            let mut created = 0;
            let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
            while created < profile.links.len() {
                tokio::select! {
                    link = links.try_next() => { link?.context("Missing typed link result")?; created += 1; }
                    _ = ticker.tick() => println!("[setup] Links ready {created}/{}", profile.links.len()),
                }
            }
        }
        Ok(devices)
    }

    async fn connect(prepared: Vec<PreparedUnit>, pacer: &Pacer) -> Result<Vec<ConnectedUnit>> {
        let total = prepared.len();
        println!("[setup] Connecting {total} load clients to MQTT");
        let mut connections = stream::iter(prepared.into_iter().map(|unit| async move {
            pacer.wait().await;
            let connection = UnitConnection::connect(&unit.device.environment)
                .await
                .with_context(|| {
                    format!("Connect MQTT load Unit {} of {total}", unit.plan.index + 1)
                })?;
            if let Some(input) = &unit.input {
                connection.subscribe(input).await?;
            }
            Ok::<_, anyhow::Error>(ConnectedUnit {
                plan: unit.plan,
                output: unit.output,
                input: unit.input,
                connection,
                warmup_writes: 0,
            })
        }))
        .buffered(Self::SETUP_WORKERS);
        let mut devices = Vec::with_capacity(total);
        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        while devices.len() < total {
            tokio::select! {
                device = connections.try_next() => devices.push(device?.context("Missing MQTT load client")?),
                _ = ticker.tick() => println!("[setup] MQTT clients connected {}/{total}", devices.len()),
            }
        }
        println!("[setup] MQTT clients connected {total}/{total}");
        Ok(devices)
    }

    async fn warm_outputs(devices: &mut [ConnectedUnit], profile: &Profile) -> Result<()> {
        let pacer = &Pacer::new(Self::WARMUP_INTERVAL);
        Self::warm_routes(devices, profile, pacer).await?;
        println!(
            "[setup] Warming {} remaining MQTT outputs",
            devices.len() - profile.links.len(),
        );
        stream::iter(devices.iter_mut().filter(|device| !device.plan.source).map(
            |device| async move {
                pacer.wait().await;
                let probe = if device.plan.text() {
                    Bytes::from_static(br#""0""#)
                } else {
                    Bytes::from_static(b"0")
                };
                device
                    .connection
                    .publish(&device.output, probe)
                    .await
                    .with_context(|| format!("Warm up MQTT output {}", device.output.name))?;
                device.warmup_writes = 1;
                Ok::<_, anyhow::Error>(())
            },
        ))
        .buffer_unordered(Self::SETUP_WORKERS)
        .try_collect::<()>()
        .await
    }

    async fn warm_routes(
        devices: &mut [ConnectedUnit],
        profile: &Profile,
        pacer: &Pacer,
    ) -> Result<()> {
        println!("[setup] Checking {} typed MQTT routes", profile.links.len());
        let mut endpoints: Vec<_> = devices.iter_mut().map(Some).collect();
        let mut routes = stream::iter(profile.links.iter().map(|link| {
            let source = endpoints[link.source].take();
            let target = endpoints[link.target].take();
            async move {
                pacer.wait().await;
                let source = source.context("Missing warmup Output Unit")?;
                let target = target.context("Missing warmup Input Unit")?;
                let input = target.input.as_ref().context("Missing warmup Input")?;
                source.warmup_writes = source
                    .connection
                    .wait_for_route(
                        &source.output,
                        &mut target.connection,
                        input,
                        Self::WARMUP,
                        routing::is_warmup,
                    )
                    .await
                    .with_context(|| format!("Warm up the typed MQTT route to {}", input.name))?;
                Ok::<_, anyhow::Error>(())
            }
        }))
        .buffer_unordered(Self::SETUP_WORKERS);
        let total = profile.links.len();
        let mut warmed = 0;
        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        while warmed < total {
            tokio::select! {
                route = routes.try_next() => { route?.context("Missing MQTT route result")?; warmed += 1; }
                _ = ticker.tick() => println!("[setup] MQTT routes ready {warmed}/{total}"),
            }
        }
        println!("[setup] MQTT routes ready {total}/{total}");
        Ok(())
    }

    async fn publish_all(
        devices: Vec<ConnectedUnit>,
        window: PublishWindow,
        results: &mut Results,
    ) -> Result<()> {
        let starts_at = Utc::now() + window.start.saturating_duration_since(Instant::now());
        println!(
            "[load] Publishing on {} MQTT connections | Scheduled start {}",
            devices.len(),
            starts_at.to_rfc3339_opts(SecondsFormat::Millis, true),
        );
        let counters: Arc<[AtomicU64; Policy::ALL.len()]> =
            Arc::new(std::array::from_fn(|_| AtomicU64::new(0)));
        let mut publishers = JoinSet::new();
        for mut device in devices {
            let counters = Arc::clone(&counters);
            publishers.spawn(async move {
                let slot = device.plan.index % Policy::ALL.len();
                let report = if let Some(link) = device.plan.incoming {
                    let (publisher, incoming) = device.connection.split();
                    let input = device.input.as_ref().context("Missing MQTT Input")?;
                    let (sent, received) = tokio::join!(
                        Self::publish(
                            publisher,
                            &device.output,
                            device.plan,
                            window,
                            &counters[slot]
                        ),
                        routing::receive(incoming, input, link, window),
                    );
                    sent?;
                    Some((link.source % Policy::ALL.len(), received?))
                } else {
                    let (publisher, _) = device.connection.split();
                    Self::publish(
                        publisher,
                        &device.output,
                        device.plan,
                        window,
                        &counters[slot],
                    )
                    .await?;
                    None
                };
                sleep_until(window.end).await;
                let written = device.connection.disconnect_counted().await?;
                let written = written
                    .checked_sub(device.warmup_writes)
                    .context("MQTT write count is smaller than warmup traffic")?;
                Ok::<_, anyhow::Error>((slot, written, report))
            });
        }

        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        let mut previous = (window.start, 0);
        let mut closed = false;
        let outcome = timeout_at(window.end + Self::DRAIN_TIMEOUT, async {
            while !publishers.is_empty() {
                tokio::select! {
                    Some(result) = publishers.join_next() => {
                        let (slot, written, report) = result??;
                        results.written[slot] += written;
                        results.completed += 1;
                        if let Some((source_policy, report)) = report {
                            results.routed_ingress[source_policy] += report.delivered();
                            results.routing.add(report);
                        }
                    }
                    _ = sleep_until(window.end), if !closed => {
                        closed = true;
                        println!("[drain] Publish window closed; waiting for MQTT clients to finish");
                    }
                    _ = ticker.tick(), if !closed => {
                        let now = Instant::now();
                        if now > window.start {
                            let written = counters.iter().map(|count| count.load(Ordering::Relaxed)).sum::<u64>();
                            let rate = (written - previous.1) as f64 / (now - previous.0).as_secs_f64();
                            println!("[load] {:.1}s | {} writes | {:.2} msg/s | {} active clients", (now - window.start).as_secs_f64(), written, rate, publishers.len());
                            previous = (now, written);
                        }
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        }).await
            .context("MQTT publishers timed out")
            .and_then(|outcome| outcome);
        if outcome.is_err() {
            publishers.shutdown().await;
        }
        let finished = Instant::now();
        results.publishing = finished
            .min(window.end)
            .saturating_duration_since(window.start);
        results.drain = finished.saturating_duration_since(window.end);
        results.queued = counters
            .each_ref()
            .map(|counter| counter.load(Ordering::Relaxed));
        outcome
    }

    async fn publish(
        publisher: UnitPublisher<'_>,
        output: &Topic,
        plan: UnitPlan,
        window: PublishWindow,
        queued: &AtomicU64,
    ) -> Result<()> {
        let publisher = if plan.source {
            publisher.with_routing_run(window.routing_run)
        } else {
            publisher
        };
        let scheduled = timeout_at(window.end, async {
            for sequence in 0..plan.messages {
                sleep_until(window.slot(sequence, plan.messages, plan.index)).await;
                let now = Instant::now();
                if now >= window.end {
                    break;
                }
                let payload = plan.publish(sequence, now - window.start);
                if sequence + 1 == plan.messages {
                    let notice = publisher.enqueue_tracked(output, payload).await?;
                    queued.fetch_add(1, Ordering::Relaxed);
                    return Ok::<_, anyhow::Error>(Some(notice));
                }
                publisher.enqueue(output, payload).await?;
                queued.fetch_add(1, Ordering::Relaxed);
            }
            Ok(None)
        })
        .await;
        if let Ok(result) = scheduled
            && let Some(notice) = result?
        {
            UnitConnection::confirm(notice).await?;
        }
        Ok(())
    }

    async fn broker_snapshot(
        environment: &MqttLoadEnvironment,
    ) -> Option<(Management<'_>, BrokerCounters)> {
        let result = async {
            let configuration = environment
                .management
                .as_ref()
                .map_err(|error| anyhow::anyhow!("{error:#}"))?;
            let broker = configuration.observe().await?;
            let before = broker.counters().await?;
            Ok::<_, anyhow::Error>((broker, before))
        }
        .await;
        match result {
            Ok(snapshot) => Some(snapshot),
            Err(error) => {
                eprintln!("[setup] EMQX counters unavailable: {error:#}");
                None
            }
        }
    }
}

impl PublishWindow {
    const HEADROOM: Duration = Duration::from_secs(1);

    fn slot(self, sequence: u64, expected: u64, index: usize) -> Instant {
        let duration = self.end - self.start;
        let paced = duration - Self::HEADROOM.min(duration / 100);
        let phase = index as f64 / self.units as f64;
        self.start + paced.mul_f64((sequence as f64 + phase) / expected as f64)
    }
}

impl Pacer {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            next: Mutex::new(Instant::now()),
        }
    }

    async fn wait(&self) {
        let mut next = self.next.lock().await;
        sleep_until(*next).await;
        *next = Instant::now() + self.interval;
    }
}

impl Results {
    fn check(&self, profile: &Profile, isolated: bool) -> Result<()> {
        let mut failures = Vec::new();
        for (slot, policy) in Policy::ALL.into_iter().enumerate() {
            let target = profile.policy_targets[slot];
            let name = policy.as_wire();
            let sent = self.written[slot];
            let inbound = self.traffic[slot];
            if self.queued[slot] != target || sent != target {
                failures.push(format!(
                    "{name} queued {} and wrote {sent} of {target} planned messages",
                    self.queued[slot]
                ));
            }
            if inbound.received < verification::required_ingress(target, isolated) {
                failures.push(format!(
                    "{name} processor received {} of {target} messages",
                    inbound.received
                ));
            }
            if verification::writes_history(policy) && inbound.written_samples() != target {
                failures.push(format!(
                    "{name} committed {} of {target} samples",
                    inbound.written_samples()
                ));
            }
            let outputs = profile
                .units
                .iter()
                .filter(|unit| unit.policy == policy)
                .count() as u64;
            if self.samples[slot].verified != outputs {
                failures.push(format!(
                    "{name} data fully verified on {} of {outputs} outputs",
                    self.samples[slot].verified
                ));
            }
        }
        if self.direct_queued != profile.baseline() || self.direct_written != profile.baseline() {
            failures.push(format!(
                "Direct baseline queued {} and wrote {} of {} messages",
                self.direct_queued,
                self.direct_written,
                profile.baseline()
            ));
        }
        self.routing
            .failures(profile.forwarded(), profile.baseline(), &mut failures);
        let expected_routes = profile.forwarded();
        match self.routing_timing {
            Some(timing) if timing.samples != expected_routes => failures.push(format!(
                "Server measured {} of {expected_routes} routed messages",
                timing.samples
            )),
            Some(timing) if !timing.meets_budget() => failures.push(format!(
                "Server routing p95 exceeds {:.2} ms",
                RoutingTiming::BUDGET_MICROS as f64 / 1_000.0
            )),
            None => failures.push("Server routing timing is unavailable".into()),
            Some(_) => {}
        }
        ensure!(
            failures.is_empty(),
            "MQTT load targets missed\n  {}",
            failures.join("\n  ")
        );
        Ok(())
    }

    fn print(&self, profile: &Profile, elapsed: Duration, success: bool) {
        let status = if success { "PASSED" } else { "FAILED" };
        let seconds = self.publishing.as_secs_f64();
        println!(
            "\nMQTT load results | {status} | {:.2}s total",
            elapsed.as_secs_f64()
        );
        println!(
            "Setup {:.2}s | Publishing {seconds:.2}s | Drain {:.2}s | Verification {:.2}s | Cleanup {:.2}s",
            self.setup.as_secs_f64(),
            self.drain.as_secs_f64(),
            self.verification.as_secs_f64(),
            self.cleanup.as_secs_f64()
        );
        println!(
            "Load clients completed {}/{}",
            self.completed,
            profile.units.len()
        );
        println!(
            "Planned messages {} | Target rate {} msg/s",
            profile.target(),
            profile.rate
        );
        let written = self.written.iter().sum::<u64>();
        let rate = if seconds > 0.0 {
            written as f64 / seconds
        } else {
            0.0
        };
        println!("Client publishes on wire {written} | {rate:.2} msg/s");
        println!(
            "\n{:<12} {:>10} {:>10} {:>10} {:>10} {:>10} {:>13}",
            "Policy", "Planned", "On wire", "Ingress", "With data", "Verified", "Verified rows"
        );
        for (slot, policy) in Policy::ALL.into_iter().enumerate() {
            println!(
                "{:<12} {:>10} {:>10} {:>10} {:>10} {:>10} {:>13}",
                policy.as_wire(),
                profile.policy_targets[slot],
                self.written[slot],
                self.traffic[slot].received,
                self.samples[slot].seen,
                self.samples[slot].verified,
                self.samples[slot].verified_rows,
            );
        }
        self.routing.print(profile.duration);
        if let Some(timing) = self.routing_timing {
            Self::print_routing_timing(timing, profile.forwarded());
        }
        if let Some(broker) = self.broker {
            println!(
                "\nEMQX across the window | Received {} | Published {} | Sent {} | Quota drops {} | Denied {} | Delivery drops {} | No subscribers {}",
                broker.received,
                broker.published,
                broker.sent,
                broker.quota_exceeded,
                broker.publish_denied,
                broker.delivery_dropped,
                broker.no_subscriber
            );
            let reasons = [
                ("Queue full", broker.delivery_queue_full),
                ("QoS 0", broker.delivery_qos0),
                ("Expired", broker.delivery_expired),
                ("No local", broker.delivery_no_local),
            ];
            if reasons.iter().any(|(_, count)| count.is_some()) {
                let reasons = reasons.map(|(label, count)| {
                    let value = count.map_or_else(|| "—".to_owned(), |count| count.to_string());
                    format!("{label} {value}")
                });
                println!("EMQX delivery drop reasons | {}", reasons.join(" | "));
            }
        }
    }

    fn print_routing_timing(timing: RoutingTiming, expected: u64) {
        if let Some(p95) = timing.p95_upper_micros {
            println!(
                "Server routing p95 ≤ {:.3} ms | Budget {:.2} ms | Samples {}/{expected}",
                p95 as f64 / 1_000.0,
                RoutingTiming::BUDGET_MICROS as f64 / 1_000.0,
                timing.samples,
            );
        } else {
            println!("Server routing samples {}/{expected}", timing.samples);
        }
        if let (Some(queue), Some(publish)) = (
            timing.queue_p95_upper_micros,
            timing.publish_p95_upper_micros,
        ) {
            println!(
                "Server routing phases | Worker queue p95 ≤ {:.3} ms | MQTT publish p95 ≤ {:.3} ms",
                queue as f64 / 1_000.0,
                publish as f64 / 1_000.0,
            );
        }
    }
}
