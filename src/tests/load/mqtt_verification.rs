use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use klickhouse::{Client, Row};
use tokio::time::{Instant, sleep_until, timeout_at};
use url::Url;

use super::{
    Account, Api, LOAD_REPORT_INTERVAL, Pacer, Run,
    profile::{Profile, UnitPlan},
    routing,
};
use crate::entities::telemetry::data_pipe::Policy;
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::use_cases::telemetry::resources::ResourceIncrement;

pub(super) struct Output {
    pub uuid: String,
    pub unit: UnitPlan,
    pub warmup_writes: u64,
}

#[derive(Clone, Copy, Default, Row)]
pub(super) struct Traffic {
    pub received: u64,
    pub stored_bytes: u64,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Samples {
    pub seen: u64,
    pub verified: u64,
    pub verified_rows: u64,
}

pub(super) enum OutputSamples {
    Empty,
    Present,
    Verified(u64),
}

pub(super) struct IsolatedCounters(Client);

pub(super) const CHECK_TIMEOUT: Duration = Duration::from_secs(150);
const READ_WORKERS: usize = 32;
const POLICIES: usize = Policy::ALL.len();

pub(super) async fn wait_for_ingress(
    run: &Run,
    user: &Account,
    outputs: &[Output],
    isolated: Option<&IsolatedCounters>,
    routed_ingress: [u64; POLICIES],
    snapshot: &mut [Traffic; POLICIES],
    pacer: &Pacer,
) -> Result<()> {
    let deadline = Instant::now() + CHECK_TIMEOUT;
    let mut next_report = Instant::now();
    let mut expected = [0; POLICIES];
    let mut warmup = [0; POLICIES];
    for output in outputs {
        let policy = output.unit.index % POLICIES;
        expected[policy] += output.unit.messages;
        if !output.unit.source {
            warmup[policy] += output.warmup_writes;
        }
    }
    loop {
        let read = async {
            match isolated {
                Some(counters) => counters.read(outputs).await,
                None => api_traffic(run, user, outputs, pacer).await,
            }
        };
        let Ok(traffic) = timeout_at(deadline, read).await else {
            return Ok(());
        };
        *snapshot = traffic?;
        let mut ready = true;
        for (index, policy) in Policy::ALL.into_iter().enumerate() {
            snapshot[index].received =
                snapshot[index].received.saturating_sub(warmup[index]) + routed_ingress[index];
            let minimum = required_ingress(expected[index], isolated.is_some());
            ready &= snapshot[index].received >= minimum
                && (!writes_history(policy)
                    || snapshot[index].written_samples() >= expected[index]);
        }
        if ready {
            return Ok(());
        }
        if Instant::now() >= next_report {
            println!(
                "[verify] Processor ingress {}/{}",
                snapshot.iter().map(|traffic| traffic.received).sum::<u64>(),
                expected.iter().sum::<u64>()
            );
            next_report = Instant::now() + LOAD_REPORT_INTERVAL;
        }
        sleep_until((Instant::now() + Duration::from_secs(1)).min(deadline)).await;
    }
}

pub(super) async fn wait_for_samples(
    run: &Run,
    user: &Account,
    outputs: &[Output],
    samples: &mut [Samples; POLICIES],
    pacer: &Pacer,
) -> Result<()> {
    let deadline = Instant::now() + CHECK_TIMEOUT;
    let mut pending: Vec<_> = outputs.iter().map(|output| (output, false)).collect();
    let mut next_report = Instant::now();
    while !pending.is_empty() {
        let mut batch = stream::iter(std::mem::take(&mut pending).into_iter().map(
            |(output, seen)| async move {
                let evidence =
                    verify_output(run, user, output, pacer)
                        .await
                        .with_context(|| {
                            format!(
                                "Check {} output {}",
                                output.unit.policy.as_wire(),
                                output.uuid
                            )
                        })?;
                Ok::<_, anyhow::Error>((output, seen, evidence))
            },
        ))
        .buffer_unordered(READ_WORKERS);
        while let Ok(Some(result)) = timeout_at(deadline, batch.next()).await {
            let (output, mut seen, evidence) = result?;
            let slot = &mut samples[output.unit.index % POLICIES];
            if !slot.record(evidence, &mut seen) {
                pending.push((output, seen));
            }
        }
        if Instant::now() >= deadline {
            return Ok(());
        }
        if !pending.is_empty() {
            if Instant::now() >= next_report {
                println!(
                    "[verify] DataPipe outputs with samples {}/{} | Fully verified {}/{}",
                    samples.iter().map(|slot| slot.seen).sum::<u64>(),
                    outputs.len(),
                    samples.iter().map(|slot| slot.verified).sum::<u64>(),
                    outputs.len(),
                );
                next_report = Instant::now() + LOAD_REPORT_INTERVAL;
            }
            sleep_until((Instant::now() + Duration::from_secs(2)).min(deadline)).await;
        }
    }
    Ok(())
}

async fn verify_output(
    run: &Run,
    user: &Account,
    output: &Output,
    pacer: &Pacer,
) -> Result<OutputSamples> {
    let unit = output.unit;
    if unit.policy == Policy::Aggregation {
        return verify_aggregates(run, user, output, pacer).await;
    }
    pacer.wait().await;
    let page = run
        .pipe_page(
            &user.token,
            &output.uuid,
            unit.policy.as_wire(),
            &[("limit", "1")],
        )
        .await?;
    let count = page["count"]
        .as_u64()
        .context("Missing DataPipe sample count")?;
    let rows = page["pipe_data"]
        .as_array()
        .context("Missing DataPipe sample page")?;
    let Some(last) = rows.first() else {
        return Ok(OutputSamples::Empty);
    };
    if last["unit_io_uuid"] != output.uuid {
        return Ok(OutputSamples::Empty);
    }
    let state = last["state"].as_str().unwrap_or_default();
    let final_message = unit.messages - 1;
    let valid = match unit.policy {
        Policy::LastValue | Policy::TimeWindow => {
            let expected_count = if unit.policy == Policy::TimeWindow {
                unit.messages
            } else {
                1
            };
            let value_matches = if unit.source {
                routing::stored_sequence(state) == Some(final_message)
            } else {
                state == unit.scalar(final_message)
            };
            let kind_matches = unit.policy == Policy::LastValue || last["state_type"] == "Text";
            count == expected_count && value_matches && kind_matches
        }
        Policy::NRecords => {
            (unit.messages.min(Profile::RECORDS)..=unit.messages).contains(&count)
                && last["max_count"].as_u64() == Some(Profile::RECORDS)
                && last["state_type"] == "Number"
                && state == format!("{:.3}", unit.number(final_message) as f64 * 0.7)
        }
        Policy::Aggregation => unreachable!(),
    };
    Ok(if valid {
        OutputSamples::Verified(count)
    } else {
        OutputSamples::Present
    })
}

async fn verify_aggregates(
    run: &Run,
    user: &Account,
    output: &Output,
    pacer: &Pacer,
) -> Result<OutputSamples> {
    let expected = output.unit.messages as f64 * output.unit.number(0) as f64;
    let mut offset = 0;
    let mut sum = 0.0;
    let mut observed = OutputSamples::Empty;
    loop {
        pacer.wait().await;
        let page = run
            .pipe_page(
                &user.token,
                &output.uuid,
                Policy::Aggregation.as_wire(),
                &[
                    ("offset", &offset.to_string()),
                    ("order_by_create_date", "asc"),
                ],
            )
            .await?;
        let count = page["count"]
            .as_u64()
            .context("Missing DataPipe sample count")?;
        let rows = page["pipe_data"]
            .as_array()
            .context("Missing DataPipe sample page")?;
        if rows.is_empty() {
            return Ok(observed);
        }
        for row in rows {
            if row["unit_io_uuid"] != output.uuid {
                return Ok(observed);
            }
            observed = OutputSamples::Present;
            let Some(value) = row["state"]
                .as_f64()
                .or_else(|| row["state"].as_str()?.parse().ok())
            else {
                return Ok(observed);
            };
            if row["aggregation_type"] != "Sum"
                || row["time_window_size"].as_u64() != Some(Profile::AGGREGATION_SECONDS)
            {
                return Ok(observed);
            }
            sum += value;
        }
        offset += rows.len() as u64;
        if offset >= count {
            return Ok(if offset == count && sum == expected {
                OutputSamples::Verified(count)
            } else {
                observed
            });
        }
    }
}

async fn api_traffic(
    run: &Run,
    user: &Account,
    outputs: &[Output],
    pacer: &Pacer,
) -> Result<[Traffic; POLICIES]> {
    let mut requests = stream::iter(outputs.iter().filter(|output| output.needs_counters()).map(
        |output| async move {
            pacer.wait().await;
            let before = Utc::now();
            let page = run
                .api
                .get(
                    &format!("/unit-io/{}/resources", output.uuid),
                    Some(&user.token),
                )
                .await?;
            let measured_at = before + (Utc::now() - before) / 2;
            let mut traffic = Traffic::default();
            for window in page.as_array().context("Missing resource windows")? {
                if !output.unit.source {
                    let start =
                        DateTime::parse_from_rfc3339(Api::field(window, "start_window_datetime")?)?
                            .with_timezone(&Utc);
                    let end =
                        DateTime::parse_from_rfc3339(Api::field(window, "end_window_datetime")?)?
                            .with_timezone(&Utc);
                    let seconds = (measured_at.min(end) - start).as_seconds_f64().max(0.0);
                    let rate = window["requests_per_second"]
                        .as_f64()
                        .context("Missing UnitIO rate")?;
                    traffic.received += (seconds * rate).round() as u64;
                }
                traffic.stored_bytes += window["total_datapipe_bytes_increment"]
                    .as_u64()
                    .context("Missing DataPipe write counter")?;
            }
            Ok::<_, anyhow::Error>((output.unit.index % POLICIES, traffic))
        },
    ))
    .buffer_unordered(READ_WORKERS);
    let mut total = [Traffic::default(); POLICIES];
    while let Some((policy, traffic)) = requests.try_next().await? {
        total[policy].add(traffic);
    }
    Ok(total)
}

impl IsolatedCounters {
    pub async fn connect(dsn: &str) -> Result<Self> {
        let url = Url::parse(dsn)?;
        ensure!(
            url.host_str() == Some("clickhouse") && url.path() == "/pepeunit_test",
            "Direct counter verification requires the isolated ClickHouse"
        );
        Ok(Self(ClickHouseStore::new(dsn)?.open_native_client().await?))
    }

    async fn read(&self, outputs: &[Output]) -> Result<[Traffic; POLICIES]> {
        let mut result = [Traffic::default(); POLICIES];
        for (slot, policy) in Policy::ALL.into_iter().enumerate() {
            for routed in [false, true] {
                let ids = outputs
                    .iter()
                    .filter(|output| {
                        output.unit.policy == policy
                            && output.unit.source == routed
                            && output.needs_counters()
                    })
                    .map(|output| uuid::Uuid::parse_str(&output.uuid))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                for chunk in ids.chunks(4096) {
                    let identifiers = chunk
                        .iter()
                        .map(|id| format!("'{id}'"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let rows = self.0.query_collect::<Traffic>(format!(
                        "SELECT sum(total_requests) AS received, sum(total_datapipe_bytes_increment) AS stored_bytes
                         FROM unit_io_resources_aggregation WHERE unit_io_uuid IN ({identifiers})"
                    )).await?;
                    let mut traffic = rows
                        .into_iter()
                        .next()
                        .context("Missing ClickHouse resource totals")?;
                    if routed {
                        traffic.received = 0;
                    }
                    result[slot].add(traffic);
                }
            }
        }
        Ok(result)
    }
}

impl Output {
    fn needs_counters(&self) -> bool {
        !self.unit.source || writes_history(self.unit.policy)
    }
}

impl Samples {
    pub(super) fn record(&mut self, samples: OutputSamples, seen: &mut bool) -> bool {
        if !*seen && !matches!(samples, OutputSamples::Empty) {
            self.seen += 1;
            *seen = true;
        }
        if let OutputSamples::Verified(rows) = samples {
            self.verified += 1;
            self.verified_rows += rows;
            return true;
        }
        false
    }
}

impl Traffic {
    fn add(&mut self, other: Self) {
        self.received += other.received;
        self.stored_bytes += other.stored_bytes;
    }

    pub fn written_samples(&self) -> u64 {
        self.stored_bytes / ResourceIncrement::DATA_PIPE_SAMPLE_BYTES
    }
}

pub(super) fn writes_history(policy: Policy) -> bool {
    matches!(policy, Policy::NRecords | Policy::TimeWindow)
}

pub(super) fn required_ingress(expected: u64, isolated: bool) -> u64 {
    if isolated {
        expected
    } else {
        expected - expected / 100
    }
}
