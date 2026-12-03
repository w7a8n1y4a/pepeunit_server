use std::{
    env,
    ffi::OsString,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::stream::{FuturesUnordered, StreamExt};
use reqwest::{Method, StatusCode};
use serde_json::Value;
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout_at},
};

use super::{LOAD_REPORT_INTERVAL, client::Api};
use crate::frameworks::lifecycle;

pub(crate) struct RestLoad;

struct Profile {
    users: usize,
    spawn_rate: u64,
    duration: u64,
}

struct ClientWindow {
    start: Instant,
    steady: Instant,
    end: Instant,
}

type Routes = [Requests; RestLoad::ROUTES.len()];

#[derive(Clone, Copy, Default)]
struct Requests {
    requests: u64,
    errors: u64,
    cancelled: u64,
    latency: Duration,
    minimum: Option<Duration>,
    maximum: Duration,
    buckets: [u64; Requests::BOUNDS_MS.len() + 1],
}

#[derive(Default)]
struct Metrics {
    routes: Mutex<[Routes; 2]>,
    active_users: AtomicUsize,
    sent: AtomicU64,
    skipped: AtomicU64,
}

impl RestLoad {
    const REQUEST_INTERVAL: Duration = Duration::from_secs(1);
    const MAX_IN_FLIGHT_PER_USER: usize = 4;
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
    const ROUTES: [(&str, Option<&str>); 8] = [
        (Api::CURRENT, None),
        ("/error_codes", None),
        ("/peers", Some("peers")),
        ("/peers/urls", Some("urls")),
        ("/peers/repos", Some("repos")),
        ("/repo", Some("repos")),
        ("/units", Some("units")),
        ("/unit_ios", Some("unit_ios")),
    ];

    pub async fn execute(args: &[OsString]) -> Result<()> {
        let profile = Profile::parse(args)?;
        let api = Api::from_env()?;
        let duration = Duration::from_secs(profile.duration);
        let delays = (0..profile.users)
            .map(|index| Duration::from_secs_f64(index as f64 / profile.spawn_rate as f64))
            .take_while(|delay| *delay < duration)
            .collect::<Vec<_>>();
        let clients = delays.len();
        let ramp = if clients == profile.users {
            delays.last().copied().unwrap_or_default()
        } else {
            duration
        };
        profile.print(&api, clients, ramp);
        println!("[setup] Reading the instance pagination limit");
        let instance = api.get(Api::CURRENT, None).await?;
        let maximum = instance["settings"]["pu_instance_max_pagination_size"]
            .as_u64()
            .filter(|&limit| limit > 0)
            .context("Invalid pagination limit")?;
        println!(
            "[load] Starting public GET requests with a page size up to {}",
            maximum.min(100)
        );
        let start = Instant::now();
        let end = start + duration;
        let steady = start + ramp;
        let metrics = Arc::new(Metrics::default());
        let mut users = JoinSet::new();
        for (index, delay) in delays.into_iter().enumerate() {
            users.spawn(Self::user(
                api.clone(),
                index,
                ClientWindow {
                    start: start + delay,
                    steady,
                    end,
                },
                maximum,
                metrics.clone(),
            ));
        }
        let mut ticker = lifecycle::interval(LOAD_REPORT_INTERVAL);
        let mut last_report = (start, 0);
        let result = loop {
            tokio::select! {
                outcome = users.join_next() => match outcome {
                    Some(Ok(())) => {},
                    Some(Err(error)) => break Err(error),
                    None => break Ok(()),
                },
                _ = ticker.tick() => {
                    let now = Instant::now();
                    let observed_at = now.min(end);
                    let elapsed = observed_at.saturating_duration_since(last_report.0);
                    let sent = metrics.sent.load(Ordering::Relaxed);
                    let active = metrics.active_users.load(Ordering::Relaxed);
                    let phase = if now < steady {
                        "ramp-up"
                    } else if now >= end {
                        "drain"
                    } else {
                        "steady"
                    };
                    let rate = (sent - last_report.1) as f64 / elapsed.as_secs_f64().max(0.001);
                    println!("\nREST load progress | {phase} | {active}/{clients} clients active | {rate:.2} req/s sent in the last {:.1}s", elapsed.as_secs_f64());
                    let steady_only = observed_at > steady;
                    let measured_from = if steady_only { steady } else { start };
                    Metrics::print(&metrics.snapshot(steady_only), observed_at - measured_from);
                    last_report = (observed_at, sent);
                }
            }
        };
        if result.is_err() {
            users.shutdown().await;
        }
        let elapsed = start.elapsed();
        let publishing = elapsed.min(duration);
        let drain = elapsed.saturating_sub(duration);
        let steady_time = publishing.saturating_sub(ramp);
        let steady_only = !steady_time.is_zero();
        let measured = if steady_only { steady_time } else { publishing };
        let sent = metrics.sent.load(Ordering::Relaxed);
        let skipped = metrics.skipped.load(Ordering::Relaxed);
        let total =
            metrics
                .snapshot(false)
                .into_iter()
                .fold(Requests::default(), |mut total, row| {
                    total.add(row);
                    total
                });
        println!(
            "\nREST load results | ramp-up {:.2}s | steady {:.2}s | drain {:.2}s",
            publishing.min(ramp).as_secs_f64(),
            steady_time.as_secs_f64(),
            drain.as_secs_f64()
        );
        println!(
            "Full window: {sent} sent ({:.2} req/s), {} completed, {} failed, {} cut off, {skipped} slots skipped",
            sent as f64 / publishing.as_secs_f64().max(0.001),
            total.requests,
            total.errors,
            total.cancelled
        );
        if steady_only {
            println!("Request rates in the table use the steady window");
        }
        Metrics::print(&metrics.snapshot(steady_only), measured);
        let status = if result.is_ok()
            && total.requests > 0
            && total.errors == 0
            && total.cancelled == 0
            && skipped == 0
        {
            "PASSED"
        } else {
            "FAILED"
        };
        println!("REST load {status}");
        result?;
        ensure!(total.requests > 0, "REST load made no HTTP requests");
        ensure!(total.errors == 0, "The REST load produced HTTP errors");
        ensure!(
            total.cancelled == 0,
            "The load deadline cut off {} in-flight HTTP requests",
            total.cancelled
        );
        ensure!(
            skipped == 0,
            "REST load skipped {skipped} request slots while clients were at their in-flight limit"
        );
        Ok(())
    }

    async fn user(
        api: Api,
        index: usize,
        window: ClientWindow,
        maximum: u64,
        metrics: Arc<Metrics>,
    ) {
        sleep_until(window.start).await;
        metrics.active_users.fetch_add(1, Ordering::Relaxed);
        let mut ticker = interval_at(window.start, Self::REQUEST_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut pending = FuturesUnordered::new();
        let mut requests = 0;
        let end = sleep_until(window.end);
        tokio::pin!(end);
        loop {
            tokio::select! {
                biased;
                _ = &mut end => break,
                Some(()) = pending.next(), if !pending.is_empty() => {}
                slot = ticker.tick() => {
                    if pending.len() == Self::MAX_IN_FLIGHT_PER_USER {
                        metrics.skipped.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    pending.push(Self::measure(&api, &metrics, &window, slot, index, requests, maximum));
                    metrics.sent.fetch_add(1, Ordering::Relaxed);
                    requests += 1;
                }
            }
        }
        metrics.active_users.fetch_sub(1, Ordering::Relaxed);
        while pending.next().await.is_some() {}
    }

    async fn measure(
        api: &Api,
        metrics: &Metrics,
        window: &ClientWindow,
        slot: Instant,
        index: usize,
        requests: usize,
        maximum: u64,
    ) {
        let position = (index + requests) % Self::ROUTES.len();
        let (path, _) = Self::ROUTES[position];
        let phase = usize::from(slot >= window.steady);
        let started = Instant::now();
        let result = timeout_at(
            window.end + Self::DRAIN_TIMEOUT,
            Self::request(api, index, requests, maximum),
        )
        .await;
        let Ok(result) = result else {
            metrics.routes.lock().expect("REST metrics lock")[phase][position].cancelled += 1;
            return;
        };
        let latency = started.elapsed();
        let first_failure = metrics.routes.lock().expect("REST metrics lock")[phase][position]
            .record(latency, matches!(result, Ok(true)));
        if first_failure {
            if let Err(error) = result {
                eprintln!("GET {path} failed: {error:#}");
            } else {
                eprintln!("GET {path} returned an invalid response shape");
            }
        }
    }

    async fn request(api: &Api, index: usize, requests: usize, maximum: u64) -> Result<bool> {
        let (path, collection) = Self::ROUTES[(index + requests) % Self::ROUTES.len()];
        match collection {
            None if path == Api::CURRENT => api.get(path, None).await.map(|value| {
                value["settings"]["pu_instance_max_pagination_size"]
                    .as_u64()
                    .is_some_and(|limit| limit > 0)
            }),
            None => api.get(path, None).await.map(|catalog| catalog.is_object()),
            Some(collection) => {
                let limit = 1 + ((index + requests) as u64 % maximum.min(100));
                let mut request = api
                    .request(Method::GET, path, None)
                    .query(&[("limit", limit), ("offset", requests as u64 % 31)]);
                if path.starts_with("/peers") && requests.is_multiple_of(2) {
                    request =
                        request.query(&[("trust_status", "Trust"), ("trust_status", "Pending")]);
                }
                Api::json(request, StatusCode::OK)
                    .await
                    .map(|page| Self::valid_page(&page, path, collection, limit))
            }
        }
    }

    fn valid_page(page: &Value, path: &str, key: &str, limit: u64) -> bool {
        let count = if path.starts_with("/peers") {
            "total_count"
        } else {
            "count"
        };
        page[count]
            .as_u64()
            .zip(page[key].as_array())
            .is_some_and(|(count, rows)| rows.len() as u64 <= count.min(limit))
    }
}

impl Metrics {
    fn snapshot(&self, steady_only: bool) -> Routes {
        let [ramp, mut steady] = *self.routes.lock().expect("REST metrics lock");
        if !steady_only {
            for (total, warmup) in steady.iter_mut().zip(ramp) {
                total.add(warmup);
            }
        }
        steady
    }

    fn print(rows: &Routes, elapsed: Duration) {
        println!(
            "{:<25} {:>9} {:>7} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9}",
            "Request",
            "Requests",
            "Fails",
            "Cut off",
            "Req/s",
            "Avg ms",
            "Min ms",
            "p50 ms",
            "p95 ms",
            "Max ms"
        );
        let mut total = Requests::default();
        for ((path, _), &row) in RestLoad::ROUTES.into_iter().zip(rows) {
            row.print(&format!("GET {path}"), elapsed);
            total.add(row);
        }
        total.print("Total", elapsed);
    }
}

impl Requests {
    const BOUNDS_MS: [u64; 26] = [
        1, 2, 3, 4, 5, 8, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1_000, 1_500,
        2_000, 3_000, 5_000, 8_000, 15_000, 25_000,
    ];

    fn record(&mut self, latency: Duration, success: bool) -> bool {
        self.requests += 1;
        self.errors += u64::from(!success);
        self.latency += latency;
        self.minimum = Some(self.minimum.unwrap_or(latency).min(latency));
        self.maximum = self.maximum.max(latency);
        let bucket =
            Self::BOUNDS_MS.partition_point(|&limit| latency > Duration::from_millis(limit));
        self.buckets[bucket] += 1;
        !success && self.errors == 1
    }

    fn add(&mut self, row: Self) {
        self.requests += row.requests;
        self.errors += row.errors;
        self.cancelled += row.cancelled;
        self.latency += row.latency;
        self.minimum = self.minimum.into_iter().chain(row.minimum).min();
        self.maximum = self.maximum.max(row.maximum);
        for (total, count) in self.buckets.iter_mut().zip(row.buckets) {
            *total += count;
        }
    }

    fn percentile(&self, percentile: u64) -> Duration {
        let mut rank = (self.requests * percentile).div_ceil(100);
        for (bound, count) in Self::BOUNDS_MS.into_iter().zip(self.buckets) {
            if rank <= count {
                return Duration::from_millis(bound).min(self.maximum);
            }
            rank -= count;
        }
        self.maximum
    }

    fn print(&self, name: &str, elapsed: Duration) {
        println!(
            "{name:<25} {:>9} {:>7} {:>9} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>9.2}",
            self.requests,
            self.errors,
            self.cancelled,
            self.requests as f64 / elapsed.as_secs_f64().max(0.001),
            self.latency.as_secs_f64() * 1000.0 / self.requests.max(1) as f64,
            self.minimum.unwrap_or_default().as_secs_f64() * 1000.0,
            self.percentile(50).as_secs_f64() * 1000.0,
            self.percentile(95).as_secs_f64() * 1000.0,
            self.maximum.as_secs_f64() * 1000.0
        );
    }
}

impl Profile {
    fn print(&self, api: &Api, clients: usize, ramp: Duration) {
        println!("\nREST load profile");
        println!("  API                {}", api.target());
        println!("  Peak clients       {clients}/{}", self.users);
        println!("  Client ramp rate   {}/s", self.spawn_rate);
        println!("  Ramp up            {:.2}s", ramp.as_secs_f64());
        println!("  Duration           {}s", self.duration);
        println!(
            "  Request interval   {:.0}s per client",
            RestLoad::REQUEST_INTERVAL.as_secs_f64()
        );
        let routes = RestLoad::ROUTES.map(|(path, _)| path);
        println!("  GET routes         {}", routes.join(", "));
    }

    fn parse(args: &[OsString]) -> Result<Self> {
        let mut profile = Self {
            users: setting("PU_TEST_LOAD_REST_USERS", 400)?,
            spawn_rate: setting("PU_TEST_LOAD_REST_SPAWN_RATE", 10)?,
            duration: setting("PU_TEST_LOAD_REST_DURATION", 120)?,
        };
        let mut args = args.iter();
        while let Some(option) = args.next() {
            match option.to_str() {
                Some("--headless") => {}
                Some("--users" | "-u") => profile.users = number(args.next())?.parse()?,
                Some("--spawn-rate" | "-r") => profile.spawn_rate = number(args.next())?.parse()?,
                Some("--duration" | "-t") => {
                    let value = number(args.next())?;
                    profile.duration = value.strip_suffix('s').unwrap_or(value).parse()?;
                }
                _ => bail!("Unknown REST load option {option:?}"),
            }
        }
        ensure!(
            (1..=4096).contains(&profile.users)
                && profile.spawn_rate > 0
                && (1..=3600).contains(&profile.duration),
            "Invalid REST load profile"
        );
        Ok(profile)
    }
}

fn setting<T: std::str::FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    env::var(key).map_or(Ok(default), |value| {
        value.parse().with_context(|| format!("Invalid {key}"))
    })
}

fn number(argument: Option<&OsString>) -> Result<&str> {
    argument
        .and_then(|value| value.to_str())
        .context("Expected a number")
}
