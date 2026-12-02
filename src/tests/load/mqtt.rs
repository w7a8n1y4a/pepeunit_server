use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use klickhouse::{Client, Row};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use url::Url;
use yaml_rust2::{Yaml, YamlEmitter, YamlLoader};

use super::{
    LOAD_REPORT_INTERVAL, Run,
    client::{Account, Api, Repo},
    devices::Device,
    mqtt::{Topic, UnitConnection},
};
use crate::frameworks::lifecycle;
use crate::frameworks::settings::{ApiE2eEnvironment, MqttLoadEnvironment};
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::interface_adapters::outbound::emqx::{BrokerCounters, Management};
use crate::use_cases::telemetry::resources::ResourceIncrement;

#[path = "mqtt_routing.rs"]
mod routing;

use routing::{Link, RoutingProgress, RoutingReport};

pub(crate) struct MqttLoad;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    LastValue,
    NRecords,
    TimeWindow,
    Aggregation,
}

struct Profile {
    duration: u64,
    units: usize,
    links: usize,
    rps: u64,
    text: bool,
    duplicates: u64,
    message_size: usize,
    policy: Policy,
    workers: usize,
    minimum: u64,
    repo_url: String,
    buffer_qos0: bool,
    isolated_storage: bool,
}

struct LoadDevice {
    connection: UnitConnection,
    output: Topic,
}

#[derive(Clone, Copy)]
struct PublishWindow {
    start: Instant,
    end: Instant,
}

impl PublishWindow {
    const DEADLINE_HEADROOM: Duration = Duration::from_millis(250);

    fn slot(self, sequence: u64, expected: u64, phase: f64) -> Instant {
        let duration = self.end - self.start;
        let paced = duration - Self::DEADLINE_HEADROOM.min(duration / 100);
        self.start + paced.mul_f64((sequence as f64 + phase) / expected as f64)
    }
}

#[derive(Clone, Copy, Default, Row)]
struct Traffic {
    received: u64,
    stored: u64,
}

#[derive(Default)]
struct StorageSamples {
    rows: u64,
    verified_outputs: usize,
}

struct IsolatedStorage {
    client: Client,
    identifiers: String,
}

#[derive(Default)]
struct Results {
    queued: u64,
    written: u64,
    completed: usize,
    traffic: Option<Traffic>,
    samples: Option<StorageSamples>,
    routing: Option<RoutingReport>,
    broker: Option<BrokerCounters>,
    setup: Duration,
    publishing: Duration,
    drain: Duration,
    verification: Duration,
    cleanup: Duration,
}

impl MqttLoad {
    const CHECK_TIMEOUT: Duration = Duration::from_secs(45);
    const SETUP_TIMEOUT: Duration = Duration::from_secs(180);

    pub async fn execute(
        api: Api,
        backend: String,
        environment: MqttLoadEnvironment,
    ) -> Result<()> {
        let profile = Profile::from_env(environment.link_pairs)?;
        profile.print(&api);
        let start = Instant::now();
        let mut results = Results::default();
        let result = async {
            println!("[setup] Reading instance capabilities");
            let run = Run::with_tokens(api, String::new(), backend).await?;
            let outcome = Self::run(&run, &profile, &environment, &mut results, start).await;
            println!("[cleanup] Removing test resources");
            let cleanup_started = Instant::now();
            let cleanup = run.clean_from(0, true).await;
            results.cleanup = cleanup_started.elapsed();
            outcome?;
            cleanup
        }
        .await;
        results.print(&profile, start.elapsed(), result.is_ok());
        result
    }

    async fn run(
        run: &Run,
        profile: &Profile,
        environment: &MqttLoadEnvironment,
        results: &mut Results,
        started: Instant,
    ) -> Result<()> {
        ensure!(
            run.feature("pu_ff_datapipe_enable"),
            "Enable DataPipe on the test instance"
        );
        profile.print_broker_limits(&run.instance["settings"]);
        if profile.buffer_qos0 {
            println!("[setup] Configuring QoS 0 buffering on the test broker");
            Self::buffer_on_disposable_broker().await?;
        }
        println!("[setup] Registering a test account");
        let user = run.account('l').await?;
        println!("[setup] Synchronizing the firmware repository");
        let repo = run
            .repo(&user.token, &profile.repo_url, "Gitlab", None)
            .await?;
        println!(
            "[setup] Creating {} Units and configuring DataPipe",
            profile.units
        );
        let mut setups = stream::iter(
            (0..profile.units).map(|_| Self::device(run, &user, &repo, profile, profile.policy)),
        )
        .buffer_unordered(profile.workers.min(16));
        let prepared = timeout(Self::SETUP_TIMEOUT, async {
            let mut prepared = Vec::with_capacity(profile.units);
            let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
            while prepared.len() < profile.units {
                tokio::select! {
                    device = setups.try_next() => prepared.push(device?.context("Missing load Unit")?),
                    _ = ticker.tick() => println!("[setup] Units ready {}/{}", prepared.len(), profile.units),
                }
            }
            Ok::<_, anyhow::Error>(prepared)
        })
            .await
            .context("MQTT test Unit setup timed out")??;
        println!("[setup] Checking MQTT processing with a probe Unit");
        let (probe, probe_topic) =
            Self::device(run, &user, &repo, profile, Policy::LastValue).await?;
        let probe_connection = UnitConnection::connect(&probe.environment).await?;
        Self::probe(run, &user, &probe_connection, &probe_topic, profile, 1).await?;
        println!(
            "[setup] Preparing {} typed MQTT links and their direct baselines",
            profile.links
        );
        let links = Link::prepare(run, &user, profile.links, profile.workers).await?;
        println!("[setup] Connecting {} load clients to MQTT", prepared.len());
        let mut devices = Vec::with_capacity(prepared.len());
        let mut next_report = Instant::now() + LOAD_REPORT_INTERVAL;
        for (device, output) in prepared {
            let connection = UnitConnection::connect(&device.environment).await?;
            devices.push(LoadDevice { connection, output });
            sleep(Duration::from_millis(25)).await;
            if Instant::now() >= next_report {
                println!(
                    "[setup] MQTT clients connected {}/{}",
                    devices.len(),
                    profile.units
                );
                next_report = Instant::now() + LOAD_REPORT_INTERVAL;
            }
        }
        let uuids = devices
            .iter()
            .map(|device| device.output.uuid.clone())
            .collect::<Vec<_>>();
        let storage = if profile.isolated_storage {
            Some(IsolatedStorage::connect(&uuids).await?)
        } else {
            None
        };
        let broker = Self::broker_snapshot(environment).await;
        let duration = Duration::from_secs(profile.duration);
        let start = Instant::now() + Duration::from_millis(500);
        let window = PublishWindow {
            start,
            end: start + duration,
        };
        results.setup = start - started;
        let progress = Arc::new(RoutingProgress::default());
        let (published, routed) = tokio::join!(
            Self::publish_all(devices, profile, window, results, &progress),
            Self::measure_links(links, profile, window, Arc::clone(&progress)),
        );
        let routed = routed.map(|report| results.routing = Some(report));
        published?;
        let verification_started = window.start + results.publishing + results.drain;
        if let Some((broker, before)) = broker {
            match broker.counters().await {
                Ok(after) => {
                    results.broker = after.difference(before);
                    if results.broker.is_none() {
                        eprintln!("[verify] EMQX counters reset during the test");
                    }
                }
                Err(error) => eprintln!("[verify] EMQX counters unavailable: {error:#}"),
            }
        }
        let evidence = async {
            println!("[verify] Checking the post-load LastValue probe");
            Self::probe(run, &user, &probe_connection, &probe_topic, profile, 2).await?;
            probe_connection.disconnect().await?;
            println!("[verify] Checking processor ingress and DataPipe write counters");
            Self::wait_for_traffic(run, &user, &uuids, storage.as_ref(), profile, results).await?;
            let traffic = results
                .traffic
                .context("No UnitIO resource counters received")?;
            println!(
                "[verify] Reading {} samples through the API",
                profile.policy.as_wire()
            );
            let wait_for_storage = traffic.received >= profile.required_ingress(results.written);
            results.samples =
                Some(Self::read_storage(run, &user, &uuids, profile, wait_for_storage).await?);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        results.verification = verification_started.elapsed();
        evidence?;
        routed.context("Typed MQTT delivery measurement failed")?;
        results.check(profile)?;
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
            Ok(snapshot) => {
                println!("[setup] Reading instance-wide EMQX counters across the publish window");
                Some(snapshot)
            }
            Err(error) => {
                eprintln!("[setup] EMQX counters unavailable: {error:#}");
                None
            }
        }
    }

    async fn measure_links(
        links: Vec<Link>,
        profile: &Profile,
        window: PublishWindow,
        progress: Arc<RoutingProgress>,
    ) -> Result<RoutingReport> {
        let mut tasks = JoinSet::new();
        let expected = profile.rps * profile.duration;
        for (index, link) in links.into_iter().enumerate() {
            let progress = Arc::clone(&progress);
            let phase = index as f64 / profile.links as f64;
            tasks.spawn(async move { link.measure(window, expected, phase, &progress).await });
        }
        let mut report = RoutingReport::default();
        while let Some(result) = tasks.join_next().await {
            report.add(result??);
        }
        Ok(report)
    }

    async fn publish_all(
        devices: Vec<LoadDevice>,
        profile: &Profile,
        window: PublishWindow,
        results: &mut Results,
        progress: &RoutingProgress,
    ) -> Result<()> {
        println!(
            "[load] Publishing {} messages over {}s",
            profile.target(),
            profile.duration
        );
        let expected = profile.rps * profile.duration;
        let mut publishers = JoinSet::new();
        let mut counters = Vec::with_capacity(devices.len());
        for (index, device) in devices.into_iter().enumerate() {
            let values = profile.payloads(index);
            let duplicates = profile.duplicates;
            let phase = index as f64 / profile.units as f64;
            let queued = Arc::new(AtomicU64::new(0));
            publishers.spawn(Self::publish(
                device,
                window,
                phase,
                expected,
                duplicates,
                values,
                queued.clone(),
            ));
            counters.push(queued);
        }
        let accepted = || {
            counters
                .iter()
                .map(|counter| counter.load(Ordering::Relaxed))
                .sum::<u64>()
        };
        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        let mut previous = (window.start, 0);
        let mut closed = false;
        let outcome = timeout_at(window.end + Self::CHECK_TIMEOUT, async {
            while !publishers.is_empty() {
                tokio::select! {
                    Some(result) = publishers.join_next() => {
                        results.written += result??;
                        results.completed += 1;
                    }
                    _ = sleep_until(window.end), if !closed => {
                        closed = true;
                        println!("[drain] Publish window closed after {}s; waiting for MQTT clients to finish", profile.duration);
                    }
                    _ = ticker.tick(), if !closed => {
                        let now = Instant::now();
                        let queued = accepted();
                        let rate = queued.saturating_sub(previous.1) as f64 / (now - previous.0).as_secs_f64();
                        println!("\nMQTT load progress | {:.1}s elapsed", (now - window.start).as_secs_f64());
                        let [direct, routed] = progress.counts();
                        println!("{:>12} {:>12} {:>12} {:>8} {:>12} {:>12}", "Write", "Target", "Msg/s", "Clients", "Direct recv", "Routed recv");
                        println!("{queued:>12} {:>12} {rate:>12.2} {:>8} {direct:>12} {routed:>12}", profile.target(), publishers.len());
                        previous = (now, queued);
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("MQTT publishers timed out")
        .and_then(|outcome| outcome);
        if outcome.is_ok() {
            sleep_until(window.end).await;
        } else {
            publishers.shutdown().await;
        }
        let finished = Instant::now();
        results.publishing = finished
            .min(window.end)
            .saturating_duration_since(window.start);
        results.drain = finished.saturating_duration_since(window.end);
        results.queued = accepted();
        outcome
    }

    async fn device(
        run: &Run,
        user: &Account,
        repo: &Repo,
        profile: &Profile,
        policy: Policy,
    ) -> Result<(Device, Topic)> {
        let row = run.unit(user, repo, "Private").await?;
        let uuid = Api::field(&row, "uuid")?;
        Api::expect(
            run.api
                .request(
                    Method::PATCH,
                    &format!("/units/env/{uuid}"),
                    Some(&user.token),
                )
                .json(&json!({"env_json_string": "{}"})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let device = Device::configure(&run.api, &user.token, &row).await?;
        let output = device.topic(
            "output",
            if profile.text {
                "output_load"
            } else {
                "output_number"
            },
        )?;
        let options = run
            .api
            .get(
                &format!("/unit_ios/get_data_pipe_config_options/{}", output.uuid),
                Some(&user.token),
            )
            .await?;
        let config = profile.configuration(policy, &options)?;
        Run::configure_pipe(&run.api, &user.token, &output.uuid, config).await?;
        Ok((device, output))
    }

    async fn publish(
        device: LoadDevice,
        window: PublishWindow,
        phase: f64,
        expected: u64,
        duplicates: u64,
        values: Vec<Bytes>,
        queued: Arc<AtomicU64>,
    ) -> Result<u64> {
        let scheduled = timeout_at(window.end, async {
            for count in 0..expected {
                sleep_until(window.slot(count, expected, phase)).await;
                if Instant::now() >= window.end {
                    break;
                }
                let sample = values[((count / duplicates) as usize) % values.len()].clone();
                if count + 1 == expected {
                    let notice = device
                        .connection
                        .enqueue_tracked(&device.output, sample)
                        .await?;
                    queued.store(count + 1, Ordering::Relaxed);
                    return Ok::<_, anyhow::Error>(Some(notice));
                }
                device.connection.enqueue(&device.output, sample).await?;
                queued.store(count + 1, Ordering::Relaxed);
            }
            Ok(None)
        })
        .await;
        if let Ok(last) = scheduled
            && let Some(notice) = last?
        {
            UnitConnection::confirm(notice).await?;
        }
        device.connection.disconnect_counted().await
    }

    async fn probe(
        run: &Run,
        user: &Account,
        connection: &UnitConnection,
        output: &Topic,
        profile: &Profile,
        marker: u64,
    ) -> Result<()> {
        let value = if profile.text {
            format!("\"ready-{marker}\"")
        } else {
            marker.to_string()
        };
        Api::wait(
            Self::CHECK_TIMEOUT,
            "The processor did not store the MQTT probe",
            || async {
                connection
                    .publish(output, Bytes::copy_from_slice(value.as_bytes()))
                    .await?;
                run.api
                    .get(&format!("/unit_ios/{}", output.uuid), Some(&user.token))
                    .await
            },
            |row| row["state"] == value,
        )
        .await?;
        Ok(())
    }

    async fn wait_for_traffic(
        run: &Run,
        user: &Account,
        uuids: &[String],
        storage: Option<&IsolatedStorage>,
        profile: &Profile,
        results: &mut Results,
    ) -> Result<()> {
        let deadline = Instant::now() + Self::CHECK_TIMEOUT;
        let mut next_report = Instant::now();
        let expected = results.written;
        loop {
            let Ok(snapshot) = timeout_at(deadline, async {
                match storage {
                    Some(storage) => storage.traffic().await,
                    None => Self::api_traffic(run, user, uuids).await,
                }
            })
            .await
            else {
                return Ok(());
            };
            let sample = snapshot?;
            results.traffic = Some(sample);
            if sample.received >= profile.required_ingress(expected)
                && (!profile.policy.writes_each_message() || sample.written_records() >= expected)
            {
                return Ok(());
            }
            if Instant::now() >= next_report {
                println!(
                    "[verify] Processor ingress {}/{expected}, DataPipe write accounting {} bytes",
                    sample.received, sample.stored
                );
                next_report = Instant::now() + LOAD_REPORT_INTERVAL;
            }
            sleep_until((Instant::now() + Duration::from_millis(500)).min(deadline)).await;
        }
    }

    async fn api_traffic(run: &Run, user: &Account, uuids: &[String]) -> Result<Traffic> {
        let mut queries = stream::iter(uuids.iter().map(|uuid| async move {
            let before = Utc::now();
            let windows = run
                .api
                .get(&format!("/unit_ios/{uuid}/resources"), Some(&user.token))
                .await?;
            let measured_at = before + (Utc::now() - before) / 2;
            let mut traffic = Traffic::default();
            for window in windows.as_array().context("Missing resource windows")? {
                let start =
                    DateTime::parse_from_rfc3339(Api::field(window, "start_window_datetime")?)?
                        .with_timezone(&Utc);
                let end = DateTime::parse_from_rfc3339(Api::field(window, "end_window_datetime")?)?
                    .with_timezone(&Utc);
                let seconds = (measured_at.min(end) - start).as_seconds_f64().max(0.0);
                let rate = window["requests_per_second"]
                    .as_f64()
                    .context("Missing UnitIO rate")?;
                traffic.received += (seconds * rate).round() as u64;
                traffic.stored += window["total_datapipe_bytes_increment"]
                    .as_u64()
                    .context("Missing DataPipe write counter")?;
            }
            Ok::<_, anyhow::Error>(traffic)
        }))
        .buffer_unordered(16);
        let mut total = Traffic::default();
        while let Some(result) = queries.next().await {
            let sample = result?;
            total.received += sample.received;
            total.stored += sample.stored;
        }
        Ok(total)
    }

    async fn read_storage(
        run: &Run,
        user: &Account,
        uuids: &[String],
        profile: &Profile,
        wait: bool,
    ) -> Result<StorageSamples> {
        let timeout = if profile.policy == Policy::Aggregation && wait {
            Self::CHECK_TIMEOUT + Duration::from_secs(60)
        } else {
            Self::CHECK_TIMEOUT
        };
        let deadline = Instant::now() + timeout;
        let mut last = StorageSamples::default();
        let mut next_report = Instant::now() + LOAD_REPORT_INTERVAL;
        loop {
            let read = async {
                let mut queries = stream::iter(uuids.iter().map(|uuid| async move {
                    let page = run
                        .pipe_page(
                            &user.token,
                            uuid,
                            profile.policy.as_wire(),
                            &[("limit", "1")],
                        )
                        .await?;
                    let count = page["count"]
                        .as_u64()
                        .context("Missing stored sample count")?;
                    let verified = page["pipe_data"]
                        .as_array()
                        .context("Missing stored samples")?
                        .first()
                        .is_some_and(|sample| {
                            sample["unit_io_uuid"] == *uuid && profile.valid_sample(sample)
                        });
                    Ok::<_, anyhow::Error>((count, verified))
                }))
                .buffer_unordered(16);
                let mut snapshot = StorageSamples::default();
                while let Some(result) = queries.next().await {
                    let (rows, verified) = result?;
                    snapshot.rows += rows;
                    snapshot.verified_outputs += usize::from(verified);
                }
                Ok::<_, anyhow::Error>(snapshot)
            };
            let Ok(snapshot) = timeout_at(deadline, read).await else {
                return Ok(last);
            };
            last = snapshot?;
            if !wait || last.verified_outputs == uuids.len() {
                return Ok(last);
            }
            if Instant::now() >= next_report {
                println!(
                    "[verify] DataPipe samples confirmed on {}/{} outputs",
                    last.verified_outputs,
                    uuids.len()
                );
                next_report = Instant::now() + LOAD_REPORT_INTERVAL;
            }
            sleep_until((Instant::now() + Duration::from_millis(500)).min(deadline)).await;
        }
    }

    async fn buffer_on_disposable_broker() -> Result<()> {
        ensure!(
            env::var("PU_MQTT_HOST").as_deref() == Ok("emqx")
                && env::var("PU_DOMAIN").as_deref() == Ok(ApiE2eEnvironment::ISOLATED_DOMAIN),
            "MQTT queue tuning requires the disposable broker"
        );
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        let origin = "http://emqx:18083/api/v5";
        let reply: Value = Api::json(client.post(format!("{origin}/login")).json(&json!({
            "username": env::var("PU_MQTT_USERNAME")?, "password": env::var("PU_MQTT_PASSWORD")?,
        })), StatusCode::OK).await?;
        let token = Api::field(&reply, "token")?;
        let path = format!("{origin}/configs/global_zone");
        let mut config = Api::json(client.get(&path).bearer_auth(token), StatusCode::OK).await?;
        config["mqtt"]["mqueue_store_qos0"] = true.into();
        config["mqtt"]["max_mqueue_len"] = 65_536.into();
        config["force_shutdown"]["max_mailbox_size"] = 65_536.into();
        config["force_shutdown"]["max_heap_size"] = "256MB".into();
        Api::expect(
            client.put(&path).bearer_auth(token).json(&config),
            StatusCode::OK,
        )
        .await?;
        Ok(())
    }
}

impl IsolatedStorage {
    async fn connect(uuids: &[String]) -> Result<Self> {
        let dsn = env::var("PU_CLICKHOUSE_DATABASE_URL")
            .context("Set PU_CLICKHOUSE_DATABASE_URL for the disposable load instance")?;
        let url = Url::parse(&dsn)?;
        ensure!(
            url.host_str() == Some("clickhouse") && url.path() == "/pepeunit_test",
            "Direct counter verification requires the isolated ClickHouse"
        );
        let client = ClickHouseStore::new(&dsn)?.open_native_client().await?;
        let identifiers = uuids
            .iter()
            .map(|uuid| Ok(format!("'{}'", uuid::Uuid::parse_str(uuid)?)))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        Ok(Self {
            client,
            identifiers,
        })
    }

    async fn traffic(&self) -> Result<Traffic> {
        let rows = self
            .client
            .query_collect::<Traffic>(format!(
            "SELECT sum(total_requests) AS received, sum(total_datapipe_bytes_increment) AS stored
             FROM unit_io_resources_aggregation WHERE unit_io_uuid IN ({})",
            self.identifiers
        ))
            .await?;
        rows.into_iter()
            .next()
            .context("Missing ClickHouse resource totals")
    }
}

impl Traffic {
    fn written_records(self) -> u64 {
        self.stored / ResourceIncrement::DATA_PIPE_SAMPLE_BYTES
    }
}

impl Results {
    fn check(&self, profile: &Profile) -> Result<()> {
        let target = profile.target();
        let traffic = self.traffic.context("No processor ingress measured")?;
        let samples = self.samples.as_ref().context("No DataPipe history read")?;
        let mut failures = Vec::new();
        if self.queued != target {
            failures.push(format!(
                "MQTT clients accepted {} of {target} planned writes before the deadline",
                self.queued
            ));
        }
        if self.written != self.queued {
            failures.push(format!(
                "MQTT clients wrote {} of {} accepted publishes to their connections",
                self.written, self.queued
            ));
        }
        let required_ingress = profile.required_ingress(self.written);
        if traffic.received < required_ingress {
            failures.push(format!(
                "Processor received {} of {} messages written to MQTT connections ({:.2}%, required at least {required_ingress})",
                traffic.received,
                self.written,
                traffic.received as f64 * 100.0 / self.written as f64,
            ));
        }
        if profile.policy.writes_each_message() {
            let written = traffic.written_records();
            if written < self.written {
                failures.push(format!(
                    "DataPipe committed {written} of {} samples written to MQTT connections",
                    self.written
                ));
            }
            let rate = written as f64 / profile.duration as f64;
            if rate < profile.minimum as f64 {
                failures.push(format!(
                    "DataPipe wrote {rate:.2} rows/s, expected at least {}",
                    profile.minimum
                ));
            }
        }
        if samples.verified_outputs != profile.units {
            failures.push(format!(
                "DataPipe storage verified for {} of {} load outputs",
                samples.verified_outputs, profile.units
            ));
        }
        if profile.policy == Policy::TimeWindow && samples.rows < self.written {
            failures.push(format!(
                "DataPipe retained {} of {} expected samples",
                samples.rows, self.written
            ));
        }
        self.routing
            .as_ref()
            .context("No typed MQTT delivery measurements")?
            .failures(profile.link_target(), &mut failures);
        ensure!(
            failures.is_empty(),
            "MQTT load targets missed\n  {}",
            failures.join("\n  ")
        );
        Ok(())
    }

    fn print(&self, profile: &Profile, elapsed: Duration, success: bool) {
        let status = if success { "PASSED" } else { "FAILED" };
        let duration = self.publishing.as_secs_f64();
        println!(
            "\nMQTT load results | {status} | {:.2}s total",
            elapsed.as_secs_f64()
        );
        println!(
            "Setup {:.2}s | Publishing {:.2}s | Drain {:.2}s | Verification {:.2}s | Cleanup {:.2}s",
            self.setup.as_secs_f64(),
            duration,
            self.drain.as_secs_f64(),
            self.verification.as_secs_f64(),
            self.cleanup.as_secs_f64(),
        );
        println!(
            "Load clients completed {}/{}",
            self.completed, profile.units
        );
        println!("Load rates use the publishing window");
        println!("{:<36} {:>12} {:>12}", "Metric", "Count", "Rate/s");
        Self::row(
            "Planned messages",
            profile.target(),
            profile.duration as f64,
        );
        Self::row("Client writes", self.queued, duration);
        Self::row("Client publishes on wire", self.written, duration);
        if let Some(traffic) = &self.traffic {
            let label = if profile.isolated_storage {
                "Processor ingress (ClickHouse)"
            } else {
                "Processor ingress (estimated)"
            };
            Self::row(label, traffic.received, duration);
            println!(
                "Processor coverage {:.2}% of planned messages",
                traffic.received as f64 * 100.0 / profile.target() as f64
            );
            if profile.policy.writes_each_message() {
                Self::row(
                    "DataPipe committed samples",
                    traffic.written_records(),
                    duration,
                );
            }
        }
        if let Some(samples) = &self.samples {
            println!(
                "DataPipe retained {} samples; typed values read from {}/{} outputs",
                samples.rows, samples.verified_outputs, profile.units
            );
        }
        if let Some(routing) = &self.routing {
            routing.print(duration);
        }
        if let Some(broker) = self.broker {
            println!("\nEMQX counter deltas | all traffic on the broker");
            Self::row("Publishes received", broker.received, duration);
            Self::row("Messages published", broker.published, duration);
            Self::row("Publishes sent to subscribers", broker.sent, duration);
            Self::row("Dropped by quotas", broker.quota_exceeded, duration);
            Self::row(
                "Dropped without subscribers",
                broker.no_subscriber,
                duration,
            );
            Self::row("Denied publishes", broker.publish_denied, duration);
            Self::row("Dropped deliveries", broker.delivery_dropped, duration);
        }
    }

    fn row(label: &str, count: u64, duration: f64) {
        let rate = if duration > 0.0 {
            count as f64 / duration
        } else {
            0.0
        };
        println!("{label:<36} {count:>12} {rate:>12.2}");
    }
}

impl Profile {
    fn print(&self, api: &Api) {
        println!("\nMQTT load profile");
        println!("  API                {}", api.target());
        println!("  Firmware repo      {}", Api::display_url(&self.repo_url));
        println!("  Units              {}", self.units);
        println!(
            "  Typed links        {}, {} msg/s per path (typed and direct)",
            self.links,
            self.rps * self.links as u64
        );
        println!("  Routing budget     +20ms at p95 relative to direct MQTT");
        println!("  Unit setup workers {}", self.workers.min(16));
        println!("  Rate per Unit      {} msg/s", self.rps);
        println!(
            "  Total target rate  {} msg/s",
            self.rps * self.units as u64
        );
        println!("  Duration           {}s", self.duration);
        println!("  DataPipe policy    {:?}", self.policy);
        println!(
            "  Payload type       {}",
            if self.text { "Text" } else { "Number" }
        );
        println!("  Message size       {} B (Text)", self.message_size);
        println!("  Repeats per value  {}", self.duplicates);
        println!("  QoS 0 buffering    {}", self.buffer_qos0);
        println!(
            "  Ingress source     {}",
            if self.isolated_storage {
                "exact ClickHouse totals"
            } else {
                "HTTP estimates (99% minimum coverage)"
            }
        );
        if self.policy.writes_each_message() {
            println!("  Minimum storage    {} rows/s", self.minimum);
        }
    }

    fn target(&self) -> u64 {
        self.rps * self.units as u64 * self.duration
    }

    fn link_target(&self) -> u64 {
        self.rps * self.links as u64 * self.duration
    }

    fn required_ingress(&self, expected: u64) -> u64 {
        if self.isolated_storage {
            expected
        } else {
            expected - expected / 100
        }
    }

    fn print_broker_limits(&self, settings: &Value) {
        if let Some(limit) = settings["pu_mqtt_client_max_messages_rate"].as_str() {
            println!(
                "[setup] Configured broker message limit {limit} per client; target {}/s",
                self.rps
            );
            let (amount, period) = limit.split_once('/').unwrap_or((limit, "s"));
            let seconds = match period {
                "s" => Some(1),
                "m" => Some(60),
                "h" => Some(3600),
                _ => None,
            };
            if let (Ok(amount), Some(seconds)) = (amount.parse::<u64>(), seconds)
                && amount < self.rps * seconds
            {
                eprintln!("[setup] Requested rate exceeds the configured MQTT client limit");
            }
        }
        if let Some(limit) = settings["pu_mqtt_client_max_bytes_rate"].as_str() {
            println!("[setup] Configured broker byte limit {limit} per client");
        }
    }

    fn valid_sample(&self, sample: &Value) -> bool {
        if self.policy == Policy::Aggregation {
            return sample["state"].as_f64().is_some()
                || sample["state"]
                    .as_str()
                    .is_some_and(|value| value.parse::<f64>().is_ok());
        }
        if self.policy.writes_each_message()
            && sample["state_type"] != if self.text { "Text" } else { "Number" }
        {
            return false;
        }
        sample["state"]
            .as_str()
            .and_then(|state| serde_json::from_str::<Value>(state).ok())
            .is_some_and(|state| {
                if self.text {
                    state.is_string()
                } else {
                    state.is_number()
                }
            })
    }

    fn from_env(links: Option<usize>) -> Result<Self> {
        let policy = match env::var("PU_TEST_LOAD_MQTT_POLICY_TYPE")
            .unwrap_or_else(|_| "TimeWindow".into())
            .as_str()
        {
            "LastValue" => Policy::LastValue,
            "NRecords" => Policy::NRecords,
            "TimeWindow" => Policy::TimeWindow,
            "Aggregation" => Policy::Aggregation,
            _ => anyhow::bail!("Invalid PU_TEST_LOAD_MQTT_POLICY_TYPE"),
        };
        let text = match env::var("PU_TEST_LOAD_MQTT_VALUE_TYPE")
            .unwrap_or_else(|_| "Text".into())
            .as_str()
        {
            "Text" => true,
            "Number" => false,
            _ => anyhow::bail!("Invalid PU_TEST_LOAD_MQTT_VALUE_TYPE"),
        };
        let units = Self::number("UNIT_COUNT", 100, 1, 1024)? as usize;
        let profile = Self {
            duration: Self::number("DURATION", 120, 1, 3600)?,
            units,
            links: links.unwrap_or_else(|| units.min(4)),
            rps: Self::number("RPS", 200, 1, 1024)?,
            text,
            duplicates: Self::number("DUPLICATE_COUNT", 10, 1, 32)?,
            message_size: Self::number("MESSAGE_SIZE", 15, 1, 512)? as usize,
            policy,
            workers: Self::number("WORKERS", 10, 1, 128)? as usize,
            minimum: Self::number("MIN_STORED_RPS", 0, 0, u64::MAX)?,
            buffer_qos0: Api::enabled("PU_TEST_LOAD_MQTT_BUFFER_QOS0"),
            isolated_storage: Api::enabled("PEPEUNIT_LOAD_ISOLATED_STORAGE"),
            repo_url: Run::repository_url(
                "PU_TEST_LOAD_MQTT_REPO_URL",
                "https://git.pepemoss.com/pepe/pepeunit/units/universal_load_unit.git",
            ),
        };
        ensure!(
            profile.minimum == 0 || policy.writes_each_message(),
            "A persisted throughput limit requires NRecords or TimeWindow"
        );
        ensure!(
            policy != Policy::Aggregation || !text,
            "Aggregation requires Number payloads"
        );
        Ok(profile)
    }

    fn number(field: &str, default: u64, minimum: u64, maximum: u64) -> Result<u64> {
        let key = format!("PU_TEST_LOAD_MQTT_{field}");
        let value = env::var(&key).map_or(Ok(default), |value| {
            value.parse().with_context(|| format!("Invalid {key}"))
        })?;
        ensure!(
            (minimum..=maximum).contains(&value),
            "{key} must be between {minimum} and {maximum}"
        );
        Ok(value)
    }

    fn configuration(&self, policy: Policy, options: &Value) -> Result<Vec<u8>> {
        let mut documents = YamlLoader::load_from_str(policy.fixture())?;
        let Some(Yaml::Hash(declaration)) = documents.first_mut() else {
            anyhow::bail!("Load fixture must be a YAML mapping");
        };
        let key = |name: &str| Yaml::String(name.to_owned());
        let Some(Yaml::Hash(filters)) = declaration.get_mut(&key("filters")) else {
            anyhow::bail!("Load fixture is missing filters");
        };
        let kind = key(if self.text { "Text" } else { "Number" });
        let input = key("type_input_value");
        let changed = filters.get(&input) != Some(&kind);
        if changed {
            for field in [
                "type_value_filtering",
                "filtering_values",
                "type_value_threshold",
                "threshold_min",
                "threshold_max",
            ] {
                filters.remove(&key(field));
            }
            filters.insert(input, kind);
        }
        let maximum = key("max_size");
        let original = filters
            .get(&maximum)
            .and_then(Yaml::as_i64)
            .context("Load fixture is missing max_size")?;
        filters.insert(
            maximum,
            Yaml::Integer(original.max(self.message_size as i64)),
        );
        if changed {
            declaration.remove(&key("transformations"));
        }
        if policy == Policy::TimeWindow {
            let minimum = self.duration + 2 * MqttLoad::CHECK_TIMEOUT.as_secs();
            let allowed = options["time_window_sizes"]
                .as_array()
                .context("No supported time windows")?;
            let retention = allowed
                .iter()
                .filter_map(Value::as_u64)
                .filter(|&size| size >= minimum)
                .min()
                .context("No window retains the entire MQTT load run")?;
            let Some(Yaml::Hash(processing)) = declaration.get_mut(&key("processing_policy"))
            else {
                anyhow::bail!("Load fixture is missing the processing policy");
            };
            processing.insert(
                key("time_window_size"),
                Yaml::Integer(i64::try_from(retention)?),
            );
        }
        let mut output = String::new();
        YamlEmitter::new(&mut output).dump(&documents[0])?;
        Ok(output.into_bytes())
    }

    fn payloads(&self, client: usize) -> Vec<Bytes> {
        (0..256)
            .map(|index| {
                if self.text {
                    let digits = format!("m{client:x}{index:x}");
                    let mut payload = digits.repeat(self.message_size.div_ceil(digits.len()));
                    payload.truncate(self.message_size);
                    Bytes::from(format!("\"{payload}\""))
                } else {
                    Bytes::from((16 + index % 240).to_string())
                }
            })
            .collect()
    }
}

impl Policy {
    fn writes_each_message(self) -> bool {
        matches!(self, Self::NRecords | Self::TimeWindow)
    }

    fn as_wire(self) -> &'static str {
        match self {
            Self::LastValue => "LastValue",
            Self::NRecords => "NRecords",
            Self::TimeWindow => "TimeWindow",
            Self::Aggregation => "Aggregation",
        }
    }

    fn fixture(self) -> &'static str {
        match self {
            Self::LastValue => include_str!("../data/yaml/load/data_pipe_last_value.yaml"),
            Self::NRecords => include_str!("../data/yaml/load/data_pipe_n_records.yaml"),
            Self::TimeWindow => include_str!("../data/yaml/load/data_pipe_time_window.yaml"),
            Self::Aggregation => include_str!("../data/yaml/load/data_pipe_aggregation.yaml"),
        }
    }
}
