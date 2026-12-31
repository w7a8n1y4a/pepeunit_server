use anyhow::{Context, Result};
use chrono::{DateTime, FixedOffset, NaiveDateTime};
use serde::Deserialize;
use serde_json::{Number, Value};
use uuid::Uuid;

use super::table::MonospaceTable;
use crate::entities::{
    devices::payload::Payload,
    instances::monitoring::ResourceMetric,
    language::Language,
    notifications::{
        ActivityNotice, NotificationKind, NotificationUnit,
        activity::{InstanceDailySummary, ResourceLimitReport, UnitDailySummary},
    },
    operations::{
        OperationKind, OperationStatus, OperationTarget, OperationTargets,
        integration_tests::IntegrationTestsStats,
    },
    telemetry::data_pipe::{ListMode, Threshold},
};
use crate::use_cases::{
    federation::protocol::fingerprint_valid,
    notifications::delivery::{NotificationRenderer, NotificationText},
};

pub struct RenderNotification;

pub struct InstanceNotifications {
    pub domain: String,
}

impl NotificationRenderer for InstanceNotifications {
    fn render(
        &self,
        lang: Language,
        kind: NotificationKind,
        payload: &Value,
        limit: usize,
    ) -> Result<NotificationText> {
        let mut text = RenderNotification.render(lang, kind, payload, limit)?;
        if matches!(
            kind,
            NotificationKind::Activity(
                ActivityNotice::InstanceDailyState
                    | ActivityNotice::InstanceResourceLimit
                    | ActivityNotice::OwnerAnnouncement
            ) | NotificationKind::Operation(
                OperationKind::RebootInstance
                    | OperationKind::Calibration
                    | OperationKind::IntegrationTests
            )
        ) {
            let domain = &self.domain;
            let message = text.telegram.as_ref().unwrap_or(&text.small);
            text.telegram = Some(format!("{domain} · {message}"));
            text.small = short_line(&format!("{domain} · {}", text.small), limit);
            text.table = format!("{domain}\n{}", text.table);
        }
        Ok(text)
    }
}

impl NotificationRenderer for RenderNotification {
    fn render(
        &self,
        lang: Language,
        kind: NotificationKind,
        payload: &Value,
        limit: usize,
    ) -> Result<NotificationText> {
        let title = lang.notice_name(kind);
        match kind {
            NotificationKind::Activity(ActivityNotice::OwnerAnnouncement) => {
                let message = payload["message"]
                    .as_str()
                    .context("Missing announcement")?;
                Ok(NotificationText {
                    small: short_line(message, limit),
                    table: title.to_owned(),
                    body: Some(message.into()),
                    telegram: Some(message.into()),
                })
            }
            NotificationKind::Activity(ActivityNotice::InstanceDailyState) => {
                let summary = InstanceDailySummary::deserialize(payload)?;
                Ok(Self::instance_summary(summary, lang, title))
            }
            NotificationKind::Activity(ActivityNotice::UnitDailySummary) => {
                let summary = UnitDailySummary::deserialize(payload)?;
                Ok(Self::unit_summary(summary, lang, title))
            }
            NotificationKind::Activity(ActivityNotice::InstanceResourceLimit) => {
                let report = ResourceLimitReport::deserialize(payload)?;
                Ok(Self::resource_report(report, limit, lang, title))
            }
            NotificationKind::Activity(ActivityNotice::DataPipeAlert) => {
                let alert = DataPipeAlert::deserialize(payload)?;
                alert.render(limit, lang, title)
            }
            NotificationKind::Activity(ActivityNotice::FederationPending) => {
                let hash = payload["instance_key_hash"]
                    .as_str()
                    .filter(|value| fingerprint_valid(value))
                    .context("Invalid instance fingerprint")?;
                let mark = short_fingerprint(hash);
                let domain = peer_domain(payload["url"].as_str().unwrap_or_default());
                let action = lang.federation_pending_action();
                let mut rows = Vec::new();
                if !domain.is_empty() {
                    rows.push(row(lang.text("Instance", "Инстанс"), domain));
                }
                rows.push(row(lang.text("Fingerprint", "Отпечаток"), &mark));
                rows.push(row(lang.text("Action", "Действие"), action));
                let (summary, telegram) = if domain.is_empty() {
                    (
                        format!("{title} {mark}"),
                        format!("{title} {mark}. {action}"),
                    )
                } else {
                    (
                        format!("{domain} · {title}"),
                        format!("{domain} · {title} {mark}. {action}"),
                    )
                };
                Ok(NotificationText {
                    small: short_line(&summary, limit),
                    table: MonospaceTable::render(&rows, title, [Some(18), Some(80)]),
                    body: None,
                    telegram: Some(telegram),
                })
            }
            NotificationKind::Activity(ActivityNotice::FederationKeyMismatch) => {
                let url = payload["url"].as_str().unwrap_or_default();
                let hash = payload["instance_key_hash"].as_str().unwrap_or_default();
                let domain = peer_domain(url);
                let mark = short_fingerprint(hash);
                let label = if domain.is_empty() { &mark } else { domain };
                let action = lang.text(
                    "Verify the fingerprint with the instance owner.",
                    "Сверьте отпечаток с владельцем инстанса.",
                );
                let summary = format!(
                    "{label} · {}",
                    lang.text("Instance key changed", "Ключ инстанса изменился")
                );
                Ok(NotificationText {
                    small: short_line(&summary, limit),
                    table: MonospaceTable::render(
                        &[
                            row("URL", url),
                            row(lang.text("Fingerprint", "Отпечаток"), hash),
                            row(lang.text("Action", "Действие"), action),
                        ],
                        title,
                        Self::NO_WIDTHS,
                    ),
                    body: None,
                    telegram: Some(format!("{summary}. {action}")),
                })
            }
            NotificationKind::Activity(ActivityNotice::FederationLink) => {
                let status = payload["status"]
                    .as_str()
                    .context("Missing federation link status")?;
                let status = match status {
                    "Pending" => lang.text("Pending", "Ожидает подписи"),
                    "Active" => lang.text("Active", "Активна"),
                    _ => status,
                };
                let proposal = payload["proposal_uuid"]
                    .as_str()
                    .context("Missing federation proposal")?;
                let port = payload["unit_io_uuid"].as_str().context("Missing UnitIO")?;
                Ok(NotificationText {
                    small: short_line(status, limit),
                    table: MonospaceTable::render(
                        &[
                            row("UnitIO", port),
                            row(lang.text("Proposal", "Предложение"), proposal),
                        ],
                        status,
                        Self::NO_WIDTHS,
                    ),
                    body: None,
                    telegram: None,
                })
            }
            NotificationKind::Activity(ActivityNotice::FirmwareUpdateFailed) => {
                let failure = FirmwareUpdateFailure::deserialize(payload)?;
                Ok(failure.render(limit, lang, title))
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
                    (
                        lang.text("Added repositories", "Добавлено репозиториев"),
                        "repos_added",
                    ),
                    (
                        lang.text("Updated repositories", "Обновлено репозиториев"),
                        "repos_updated",
                    ),
                    (lang.text("Units", "Аппараты"), "units"),
                    ("UnitIO", "unit_ios"),
                    (lang.text("Dashboards", "Панели"), "dashboards"),
                    (lang.text("Internal links", "Внутренние связи"), "links"),
                ]
                .map(|(name, key)| row(name, &report[key]));
                Ok(NotificationText {
                    small: short_line(lang.text("Account imported", "Аккаунт импортирован"), limit),
                    table: MonospaceTable::render(
                        &rows,
                        lang.text("Import account", title),
                        Self::NO_WIDTHS,
                    ),
                    body: None,
                    telegram: None,
                })
            }
            NotificationKind::Operation(operation) => {
                let alert = OperationAlert::deserialize(payload)?;
                Ok(alert.render(operation, limit, lang, title))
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
    fn render(self, limit: usize, lang: Language, title: &str) -> NotificationText {
        let rows = [
            row(lang.text("Unit", "Аппарат"), &self.unit.name),
            row(
                lang.text("Error", "Ошибка"),
                one_line(&lang.firmware_error(&self.error)),
            ),
        ];
        NotificationText {
            small: short_line(
                &format!(
                    "{} {}",
                    self.unit.name,
                    lang.text("firmware update failed", "— ошибка обновления прошивки")
                ),
                limit,
            ),
            table: MonospaceTable::render(&rows, title, RenderNotification::DAILY_WIDTHS),
            body: None,
            telegram: None,
        }
    }
}

impl RenderNotification {
    const DAILY_WIDTHS: [Option<usize>; 2] = [Some(18), Some(48)];
    const NO_WIDTHS: [Option<usize>; 2] = [None, None];

    fn instance_summary(
        summary: InstanceDailySummary,
        lang: Language,
        title: &str,
    ) -> NotificationText {
        let total = summary.errors.iter().map(|entry| entry.count).sum();
        let mut rows = vec![row(
            lang.text("Count", "Количество"),
            lang.text("Message", "Сообщение"),
        )];
        rows.extend(summary.errors.into_iter().map(|entry| {
            let message = if entry.message.is_empty() {
                "-".to_owned()
            } else {
                lang.diagnostic(&entry.message)
            };
            row(entry.count, message)
        }));
        NotificationText {
            small: error_count(lang, "Instance", "Ошибок инстанса за сутки", total),
            table: MonospaceTable::render(&rows, title, Self::DAILY_WIDTHS),
            body: None,
            telegram: None,
        }
    }

    fn unit_summary(summary: UnitDailySummary, lang: Language, title: &str) -> NotificationText {
        let total = summary.units.iter().map(|entry| entry.error_count).sum();
        let mut rows = vec![row(
            lang.text("Unit name", "Аппарат"),
            lang.text("Errors", "Ошибки"),
        )];
        rows.extend(
            summary
                .units
                .into_iter()
                .map(|entry| row(entry.unit_name, entry.error_count)),
        );
        NotificationText {
            small: error_count(lang, "Unit", "Ошибок аппаратов за сутки", total),
            table: MonospaceTable::render(&rows, title, Self::NO_WIDTHS),
            body: None,
            telegram: None,
        }
    }

    fn resource_report(
        report: ResourceLimitReport,
        limit: usize,
        lang: Language,
        title: &str,
    ) -> NotificationText {
        let mut rows = vec![row(
            lang.text("Resource", "Ресурс"),
            lang.text("Usage", "Использование"),
        )];
        let mut alerts = Vec::new();
        for (metric, percent) in report.metrics {
            let name = lang.metric_name(metric);
            let value = match report.limits.get(&metric).copied().filter(|v| *v > 0) {
                Some(bytes) => {
                    let rate = metric == ResourceMetric::Network;
                    let (factor, unit) = if rate {
                        (1024.0 * 1024.0, lang.text("MiB/s", "МиБ/с"))
                    } else if bytes < (1 << 30) {
                        (1024.0 * 1024.0, lang.text("MiB", "МиБ"))
                    } else {
                        (1024.0 * 1024.0 * 1024.0, lang.text("GiB", "ГиБ"))
                    };
                    let max = bytes as f64 / factor;
                    let used = percent * max / 100.0;
                    format!(
                        "{percent:.1}% ({used:.2} {} {max:.2} {unit})",
                        lang.text("of", "из")
                    )
                }
                None => format!("{percent:.1}%"),
            };
            let value = if lang == Language::Ru {
                value.replace('.', ",")
            } else {
                value
            };
            let threshold = lang.text("above the 90% threshold", "превышен порог 90%");
            alerts.push(format!("{name}: {value} — {threshold}"));
            rows.push(row(name, value));
        }
        let title = format!("{title} — {}", lang.text("above 90%", "выше 90%"));
        NotificationText {
            small: short_line(&alerts.join("; "), limit),
            table: MonospaceTable::render(&rows, &title, Self::NO_WIDTHS),
            body: None,
            telegram: Some(alerts.join("\n")),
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
    fn render(&self, limit: usize, lang: Language, title: &str) -> Result<NotificationText> {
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
        let checks = self.checks(lang)?;
        let small = short_line(
            &format!("{name}: {} {checks}", self.value.shown(false)),
            limit,
        );
        let rows = [
            row(lang.text("Unit", "Аппарат"), name),
            row(lang.text("Topic", "Топик"), topic),
            row(lang.text("Value", "Значение"), self.value.raw()),
            row(lang.text("Check", "Условие"), checks),
        ];
        Ok(NotificationText {
            small,
            table: MonospaceTable::render(&rows, title, RenderNotification::DAILY_WIDTHS),
            body: None,
            telegram: None,
        })
    }

    fn checks(&self, lang: Language) -> Result<String> {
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
                ListMode::Allow => lang.text("is", "в списке"),
                ListMode::Deny => lang.text("not is", "вне списка"),
            };
            checks.push(format!("{prefix} {values}"));
        }
        if checks.is_empty() {
            return Ok(lang.text("any", "любое значение").into());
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
    #[serde(default)]
    targets: OperationTargets,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum DisplayTime {
    Aware(DateTime<FixedOffset>),
    Naive(NaiveDateTime),
}

impl OperationAlert {
    const WIDTHS: [Option<usize>; 2] = [Some(10), Some(32)];

    fn render(
        self,
        operation: OperationKind,
        limit: usize,
        lang: Language,
        title: &str,
    ) -> NotificationText {
        let name = lang.text(operation.as_wire(), title);
        let batch = matches!(
            operation,
            OperationKind::ScanAllPeers | OperationKind::UpdateAllRepos
        );
        let status = if batch
            && !self.targets.items.is_empty()
            && matches!(self.status, OperationStatus::Success)
        {
            lang.text("Completed with errors", "Завершено с ошибками")
        } else {
            lang.operation_status(self.status)
        };
        let result_label = lang.text("Result", "Результат");
        let mut rows = vec![
            row(lang.text("Status", "Статус"), status),
            row(
                lang.text("Started", "Начало"),
                DisplayTime::show(self.start_datetime),
            ),
            row(
                lang.text("Finished", "Окончание"),
                DisplayTime::show(self.finish_datetime),
            ),
        ];
        let result = self.result.filter(|line| !line.is_empty());
        let mut widths = Self::WIDTHS;
        let mut brief = None;
        let mut telegram = None;
        let mut body = None;
        if let Some(result) = result {
            match (operation, self.status) {
                (OperationKind::ExportAccount, OperationStatus::Success) => {
                    rows.push(row(result_label, result));
                    widths = RenderNotification::NO_WIDTHS;
                }
                (OperationKind::ImportAccount | OperationKind::ExportAccount, _) => {
                    let details = lang.transfer_detail(&result);
                    if matches!(operation, OperationKind::ExportAccount) {
                        telegram = Some(format!("{name}: {status}: {details}"));
                    }
                    rows.extend(
                        details
                            .lines()
                            .map(|line| row(result_label, one_line(line))),
                    );
                    widths = [Some(10), Some(80)];
                }
                (OperationKind::IntegrationTests, _) => {
                    let line = IntegrationTestsStats::result_line(&result);
                    rows.push(row(result_label, one_line(&line)));
                    brief = IntegrationTestsStats::parse(&result)
                        .and_then(|stats| stats.short_summary());
                    body = Some(result);
                }
                _ => {
                    let line = lang.operation_result(operation, &result);
                    rows.push(row(result_label, one_line(&line)));
                    if !line.contains('\n') {
                        brief = Some(line);
                    }
                }
            }
        }
        let mut summary = format!("{name}: {}", brief.as_deref().unwrap_or(status));
        if !self.targets.items.is_empty() {
            let caption = if batch {
                format!("{} {}", lang.text("Failed", "Ошибок"), self.targets.count)
            } else {
                lang.target_result(operation, self.status).to_owned()
            };
            let prefix = if !batch && caption.chars().count() + 10 > limit {
                status
            } else {
                &caption
            };
            let room = limit.saturating_sub(prefix.chars().count() + 3);
            let mut lines = vec![if batch {
                format!("{title} · {caption}")
            } else {
                caption.clone()
            }];
            let remaining = self.targets.count.saturating_sub(self.targets.items.len());
            for (index, target) in self.targets.items.into_iter().enumerate() {
                let display = TargetText::new(target, lang, room);
                if index == 0 {
                    summary = format!("{prefix} · {}", display.short);
                }
                rows.push(row(display.label, &display.full));
                lines.push(display.full);
            }
            if remaining > 0 {
                let line = match lang {
                    Language::En => format!("{remaining} more"),
                    Language::Ru => format!("Ещё {remaining}"),
                };
                rows.push(row("", &line));
                lines.push(line);
            }
            if matches!(self.status, OperationStatus::Error)
                && let Some(reason) = brief
            {
                lines.push(reason);
            }
            widths = RenderNotification::NO_WIDTHS;
            telegram = Some(lines.join("\n"));
        }
        NotificationText {
            small: short_line(&summary, limit),
            table: MonospaceTable::render(&rows, title, widths),
            body,
            telegram,
        }
    }
}

fn peer_domain(url: &str) -> &str {
    url.split_once("://")
        .map_or(url, |(_, rest)| rest)
        .split('/')
        .next()
        .unwrap_or_default()
}

fn short_fingerprint(hash: &str) -> String {
    if fingerprint_valid(hash) {
        format!("{}…{}", &hash[..7], &hash[hash.len() - 7..])
    } else {
        String::new()
    }
}

struct TargetText {
    label: &'static str,
    short: String,
    full: String,
}

impl TargetText {
    fn new(target: OperationTarget, lang: Language, room: usize) -> Self {
        match target {
            OperationTarget::Repository {
                repository_uuid,
                repository_url,
            } => {
                let full = if repository_url.is_empty() {
                    repository_uuid.to_string()
                } else {
                    repository_url
                };
                let name = full.strip_suffix(".git").unwrap_or(&full);
                let mut parts = name.rsplit('/');
                let repo = parts.next().unwrap_or(name);
                let short = match parts.next() {
                    Some(owner) if owner.chars().count() + repo.chars().count() < room => {
                        format!("{owner}/{repo}")
                    }
                    _ => repo.to_owned(),
                };
                Self {
                    label: lang.text("Repository", "Репозиторий"),
                    short,
                    full,
                }
            }
            OperationTarget::Peer {
                peer_uuid,
                url,
                instance_key_hash,
            } => {
                let domain = peer_domain(&url);
                let (short, full) = if !domain.is_empty() {
                    (domain.to_owned(), domain.to_owned())
                } else if fingerprint_valid(&instance_key_hash) {
                    (short_fingerprint(&instance_key_hash), instance_key_hash)
                } else {
                    (peer_uuid.to_string(), peer_uuid.to_string())
                };
                Self {
                    label: lang.text("Instance", "Инстанс"),
                    short,
                    full,
                }
            }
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

fn error_count(lang: Language, label: &str, ru: &str, count: i64) -> String {
    if lang == Language::Ru {
        return format!("{ru}: {count}");
    }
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
