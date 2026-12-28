use anyhow::{Context, Result};
use chrono::{DateTime, FixedOffset, NaiveDateTime};
use serde::Deserialize;
use serde_json::{Number, Value};
use uuid::Uuid;

use super::table::MonospaceTable;
use crate::entities::{
    devices::payload::Payload,
    notifications::{
        ActivityNotice, NotificationKind, NotificationUnit,
        activity::{InstanceDailySummary, ResourceLimitReport, UnitDailySummary},
    },
    operations::{OperationKind, OperationStatus, integration_tests::IntegrationTestsStats},
    telemetry::data_pipe::{ListMode, Threshold},
};
use crate::use_cases::notifications::delivery::{NotificationRenderer, NotificationText};

pub struct RenderNotification;

impl NotificationRenderer for RenderNotification {
    fn render(
        &self,
        kind: NotificationKind,
        payload: &Value,
        limit: usize,
    ) -> Result<NotificationText> {
        match kind {
            NotificationKind::Activity(ActivityNotice::InstanceDailyState) => {
                let summary = InstanceDailySummary::deserialize(payload)?;
                Ok(Self::instance_summary(summary))
            }
            NotificationKind::Activity(ActivityNotice::UnitDailySummary) => {
                let summary = UnitDailySummary::deserialize(payload)?;
                Ok(Self::unit_summary(summary))
            }
            NotificationKind::Activity(ActivityNotice::InstanceResourceLimit) => {
                let report = ResourceLimitReport::deserialize(payload)?;
                Ok(Self::resource_report(report, limit))
            }
            NotificationKind::Activity(ActivityNotice::DataPipeAlert) => {
                let alert = DataPipeAlert::deserialize(payload)?;
                alert.render(limit)
            }
            NotificationKind::Activity(ActivityNotice::FederationKeyMismatch) => {
                let url = payload["url"].as_str().unwrap_or_default();
                let hash = payload["instance_key_hash"].as_str().unwrap_or_default();
                Ok(NotificationText {
                    small: short_line("Federation key mismatch", limit),
                    table: MonospaceTable::render(
                        &[row("URL", url), row("Fingerprint", hash)],
                        "Federation key mismatch",
                        Self::NO_WIDTHS,
                    ),
                    body: None,
                })
            }
            NotificationKind::Activity(ActivityNotice::FederationLink) => {
                let status = payload["status"]
                    .as_str()
                    .context("Missing federation link status")?;
                let proposal = payload["proposal_uuid"]
                    .as_str()
                    .context("Missing federation proposal")?;
                let port = payload["unit_io_uuid"].as_str().context("Missing UnitIO")?;
                Ok(NotificationText {
                    small: short_line(status, limit),
                    table: MonospaceTable::render(
                        &[row("UnitIO", port), row("Proposal", proposal)],
                        status,
                        Self::NO_WIDTHS,
                    ),
                    body: None,
                })
            }
            NotificationKind::Activity(ActivityNotice::FirmwareUpdateFailed) => {
                let failure = FirmwareUpdateFailure::deserialize(payload)?;
                Ok(failure.render(limit))
            }
            NotificationKind::Operation(OperationKind::ExportAccount)
                if payload.get("key").is_some() =>
            {
                const TITLE: &str = "Account Export Key";
                let key = payload["key"].as_str().context("Missing export key")?;
                Ok(NotificationText {
                    small: short_line(TITLE, limit),
                    table: MonospaceTable::render(&[row("Result", key)], TITLE, Self::NO_WIDTHS),
                    body: None,
                })
            }
            NotificationKind::Operation(OperationKind::ImportAccount)
                if payload["status"] == "Success" =>
            {
                let report: Value = serde_json::from_str(
                    payload["result"]
                        .as_str()
                        .context("Missing import summary")?,
                )?;
                let rows = [
                    ("Added repositories", "repos_added"),
                    ("Updated repositories", "repos_updated"),
                    ("Units", "units"),
                    ("UnitIO", "unit_ios"),
                    ("Dashboards", "dashboards"),
                    ("Internal links", "links"),
                ]
                .map(|(name, key)| row(name, &report[key]));
                Ok(NotificationText {
                    small: short_line("Account imported", limit),
                    table: MonospaceTable::render(&rows, "Import account", Self::NO_WIDTHS),
                    body: None,
                })
            }
            NotificationKind::Operation(operation) => {
                let alert = OperationAlert::deserialize(payload)?;
                Ok(alert.render(operation, limit))
            }
        }
    }
}

#[derive(Deserialize)]
struct FirmwareUpdateFailure {
    unit: NotificationUnit,
    error: String,
}

impl FirmwareUpdateFailure {
    fn render(self, limit: usize) -> NotificationText {
        let rows = [
            row("Unit", &self.unit.name),
            row("Error", one_line(&self.error)),
        ];
        NotificationText {
            small: short_line(&format!("{} firmware update failed", self.unit.name), limit),
            table: MonospaceTable::render(
                &rows,
                "Firmware update failed",
                RenderNotification::DAILY_WIDTHS,
            ),
            body: None,
        }
    }
}

impl RenderNotification {
    const DAILY_WIDTHS: [Option<usize>; 2] = [Some(8), Some(40)];
    const NO_WIDTHS: [Option<usize>; 2] = [None, None];

    fn instance_summary(summary: InstanceDailySummary) -> NotificationText {
        let total = summary.errors.iter().map(|entry| entry.count).sum();
        let mut rows = vec![row("Count", "Message")];
        rows.extend(summary.errors.into_iter().map(|entry| {
            let message = if entry.message.is_empty() {
                "-".to_owned()
            } else {
                entry.message
            };
            row(entry.count, message)
        }));
        NotificationText {
            small: error_count("Instance", total),
            table: MonospaceTable::render(&rows, "Instance daily summary", Self::DAILY_WIDTHS),
            body: None,
        }
    }

    fn unit_summary(summary: UnitDailySummary) -> NotificationText {
        let total = summary.units.iter().map(|entry| entry.error_count).sum();
        let mut rows = vec![row("Unit name", "Errors")];
        rows.extend(
            summary
                .units
                .into_iter()
                .map(|entry| row(entry.unit_name, entry.error_count)),
        );
        if rows.len() == 1 {
            rows.push(row("-", 0));
        }
        NotificationText {
            small: error_count("Unit", total),
            table: MonospaceTable::render(&rows, "Unit daily summary", Self::NO_WIDTHS),
            body: None,
        }
    }

    fn resource_report(report: ResourceLimitReport, limit: usize) -> NotificationText {
        let mut rows = vec![row("Resource", "Usage")];
        rows.extend(
            report
                .metrics
                .into_iter()
                .map(|(metric, percent)| row(metric.as_ref(), format!("{percent:.1}%"))),
        );
        let description = rows
            .iter()
            .skip(1)
            .map(|[metric, percent]| format!("{metric} {percent}"))
            .collect::<Vec<_>>()
            .join(", ");
        NotificationText {
            small: short_line(&description, limit),
            table: MonospaceTable::render(&rows, "Instance resource limits", Self::NO_WIDTHS),
            body: None,
        }
    }
}

#[derive(Deserialize)]
struct DataPipeAlert {
    value: AlertValue,
    topic_name: Option<String>,
    unit_io_uuid: Option<Uuid>,
    unit_name: Option<String>,
    type_value_filtering: Option<ListMode>,
    filtering_values: Option<Vec<AlertValue>>,
    type_value_threshold: Option<Threshold>,
    threshold_min: Option<f64>,
    threshold_max: Option<f64>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AlertValue {
    Text(String),
    Number(Number),
}

impl AlertValue {
    fn shown(&self, use_precision: bool) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Number(number) if use_precision || Payload::float_number(number) => number
                .as_f64()
                .map_or_else(|| number.to_string(), general_float),
            Self::Number(number) => number.to_string(),
        }
    }

    fn raw(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Number(number) if Payload::float_number(number) => number
                .as_f64()
                .map_or_else(|| number.to_string(), Payload::format_float),
            Self::Number(number) => number.to_string(),
        }
    }
}

impl DataPipeAlert {
    fn render(&self, limit: usize) -> Result<NotificationText> {
        let name = self
            .unit_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or("-");
        let topic = self
            .topic_name
            .as_ref()
            .filter(|name| !name.is_empty())
            .cloned()
            .or_else(|| self.unit_io_uuid.map(|uuid| uuid.to_string()))
            .unwrap_or_else(|| "-".into());
        let checks = self.checks()?;
        let small = short_line(
            &format!("{name}: {} {checks}", self.value.shown(false)),
            limit,
        );
        let rows = [
            row("Unit", name),
            row("Topic", topic),
            row("Value", self.value.raw()),
            row("Check", checks),
        ];
        Ok(NotificationText {
            small,
            table: MonospaceTable::render(
                &rows,
                "Data pipe alert",
                RenderNotification::DAILY_WIDTHS,
            ),
            body: None,
        })
    }

    fn checks(&self) -> Result<String> {
        let mut checks = Vec::new();
        let min = || {
            self.threshold_min
                .map(general_float)
                .context("Missing minimum alert threshold")
        };
        let max = || {
            self.threshold_max
                .map(general_float)
                .context("Missing maximum alert threshold")
        };
        match self.type_value_threshold {
            Some(Threshold::Min) => checks.push(format!(">= {}", min()?)),
            Some(Threshold::Max) => checks.push(format!("<= {}", max()?)),
            Some(Threshold::Range) => checks.push(format!("∈ [{}, {}]", min()?, max()?)),
            None => {}
        }
        if let Some(mode) = self.type_value_filtering {
            let list = self
                .filtering_values
                .as_ref()
                .context("Missing alert filtering values")?;
            let values = list
                .iter()
                .map(|value| value.shown(true))
                .collect::<Vec<_>>()
                .join(", ");
            let prefix = match mode {
                ListMode::Allow => "is",
                ListMode::Deny => "not is",
            };
            checks.push(format!("{prefix} {values}"));
        }
        if checks.is_empty() {
            return Ok("any".into());
        }
        Ok(checks.join(", "))
    }
}

#[derive(Deserialize)]
struct OperationAlert {
    status: OperationStatus,
    start_datetime: Option<DisplayTime>,
    finish_datetime: Option<DisplayTime>,
    result: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum DisplayTime {
    Aware(DateTime<FixedOffset>),
    Naive(NaiveDateTime),
}

impl OperationAlert {
    const WIDTHS: [Option<usize>; 2] = [Some(10), Some(32)];

    fn render(self, operation: OperationKind, limit: usize) -> NotificationText {
        let name = operation.as_wire();
        let mut title = String::new();
        let mut last_lowercase = false;
        for character in name.chars() {
            if last_lowercase && character.is_ascii_uppercase() {
                title.push(' ');
            }
            title.push(character);
            last_lowercase = character.is_ascii_lowercase();
        }
        let result = self.result.filter(|result| !result.is_empty());
        let mut rows = vec![
            row("Status", self.status.as_wire()),
            row("Started", DisplayTime::show(self.start_datetime)),
            row("Finished", DisplayTime::show(self.finish_datetime)),
        ];
        if matches!(operation, OperationKind::ImportAccount)
            && matches!(self.status, OperationStatus::Error)
            && let Some(detail) = result.as_deref()
        {
            rows.extend(detail.lines().map(|line| row("Result", one_line(line))));
            return NotificationText {
                small: short_line("ImportAccount: Error", limit),
                table: MonospaceTable::render(&rows, &title, [Some(10), Some(64)]),
                body: None,
            };
        }
        let summary = result
            .as_deref()
            .and_then(IntegrationTestsStats::parse)
            .and_then(|stats| stats.short_summary());
        let brief = summary
            .as_deref()
            .or_else(|| result.as_deref().filter(|result| !result.contains('\n')))
            .map(one_line)
            .filter(|result| !result.is_empty());
        let small = short_line(
            &format!(
                "{name}: {}",
                brief.as_deref().unwrap_or_else(|| self.status.as_wire())
            ),
            limit,
        );
        if let Some(line) = result
            .as_deref()
            .map(|result| summary.unwrap_or_else(|| IntegrationTestsStats::result_line(result)))
            .map(|line| one_line(&line))
            .filter(|line| !line.is_empty())
        {
            rows.push(row("Result", line));
        }
        let body = matches!(operation, OperationKind::IntegrationTests)
            .then_some(result)
            .flatten();
        NotificationText {
            small,
            table: MonospaceTable::render(&rows, &title, Self::WIDTHS),
            body,
        }
    }
}

impl DisplayTime {
    fn show(time: Option<Self>) -> String {
        match time {
            Some(Self::Aware(time)) => time.naive_local(),
            Some(Self::Naive(time)) => time,
            None => return "-".into(),
        }
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
    }
}

fn row(label: impl ToString, value: impl ToString) -> [String; 2] {
    [label.to_string(), value.to_string()]
}

fn error_count(label: &str, count: i64) -> String {
    let noun = if count == 1 { "error" } else { "errors" };
    format!("{label} has {count} {noun}")
}

fn one_line(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn short_line(value: &str, limit: usize) -> String {
    one_line(value).chars().take(limit).collect()
}

fn general_float(value: f64) -> String {
    const SIGNIFICANT_DIGITS: i32 = 6;
    let scientific = format!("{value:.5e}");
    let Some((digits, exponent)) = scientific.split_once('e') else {
        return value.to_string();
    };
    let exponent: i32 = exponent.parse().expect("Formatted floating point exponent");
    if !(-4..SIGNIFICANT_DIGITS).contains(&exponent) {
        return format!(
            "{}e{exponent:+03}",
            digits.trim_end_matches('0').trim_end_matches('.')
        );
    }
    let decimals = (SIGNIFICANT_DIGITS - exponent - 1) as usize;
    let value = format!("{value:.decimals$}");
    if decimals == 0 {
        value
    } else {
        value.trim_end_matches('0').trim_end_matches('.').to_owned()
    }
}
