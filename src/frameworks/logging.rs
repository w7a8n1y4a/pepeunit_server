use std::{
    borrow::Cow,
    fmt::{self, Write as _},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, bail};
use chrono::Utc;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    EnvFilter, Registry,
    fmt::{FmtContext, FormatEvent, FormatFields, format::Writer},
    layer::SubscriberExt,
    registry::LookupSpan,
    reload,
    util::SubscriberInitExt,
};

use crate::interface_adapters::{
    inbound::{http::access_log, telegram::dispatch::ACCESS_LOG_TARGET},
    outbound::postgres::{LoggingSettingsRow, PostgresStore},
};

use super::lifecycle;

pub(super) struct Logging {
    filter: reload::Handle<EnvFilter, Registry>,
    json: Arc<AtomicBool>,
    settings: LoggingSettingsRow,
}

struct Format(Arc<AtomicBool>);

#[derive(Default)]
struct Fields {
    message: String,
    details: String,
    error_code: Option<u64>,
}

#[derive(Serialize)]
struct JsonEvent<'a> {
    time: &'a str,
    level: &'static str,
    logger: &'static str,
    #[serde(rename = "funcName")]
    function: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_code: Option<u64>,
    message: &'a str,
}

impl Logging {
    const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

    pub(super) async fn install(postgres: &PostgresStore) -> Result<Self> {
        let settings = postgres.logging_settings().await?;
        let json = Arc::new(AtomicBool::new(Self::uses_json(&settings.format)?));
        let (filter, handle) = reload::Layer::new(Self::filter(&settings.min_level)?);
        Registry::default()
            .with(filter)
            .with(tracing_subscriber::fmt::layer().event_format(Format(json.clone())))
            .try_init()?;
        Ok(Self {
            filter: handle,
            json,
            settings,
        })
    }

    pub(super) async fn watch(mut self, postgres: PostgresStore, shutdown: CancellationToken) {
        let mut ticker = lifecycle::interval(Self::REFRESH_INTERVAL);
        loop {
            let result = tokio::select! {
                () = shutdown.cancelled() => return,
                result = async {
                    ticker.tick().await;
                    postgres.logging_settings().await
                } => result,
            };
            match result {
                Ok(settings) if settings != self.settings => {
                    if let Err(error) = self.configure(settings) {
                        tracing::warn!(%error, "Invalid instance logging settings");
                    }
                }
                Err(error) => tracing::warn!(%error, "Cannot reload instance logging settings"),
                _ => {}
            }
        }
    }

    fn configure(&mut self, settings: LoggingSettingsRow) -> Result<()> {
        let json = Self::uses_json(&settings.format)?;
        if settings.min_level != self.settings.min_level {
            self.filter.reload(Self::filter(&settings.min_level)?)?;
        }
        self.json.store(json, Ordering::Relaxed);
        self.settings = settings;
        tracing::info!(format = %self.settings.format, level = %self.settings.min_level, "Applied instance logging settings");
        Ok(())
    }

    fn uses_json(format: &str) -> Result<bool> {
        match format {
            "json" => Ok(true),
            "plain" => Ok(false),
            _ => bail!("Unknown instance log format {format}"),
        }
    }

    fn filter(min_level: &str) -> Result<EnvFilter> {
        let level = match min_level {
            "DEBUG" => "debug",
            "INFO" => "info",
            "WARNING" => "warn",
            "ERROR" => "error",
            "CRITICAL" => "off",
            _ => bail!("Unknown instance log level {min_level}"),
        };
        Ok(EnvFilter::try_new(format!("off,pepeunit={level}"))?)
    }
}

impl<S, N> FormatEvent<S, N> for Format
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        let mut fields = Fields::default();
        event.record(&mut fields);
        fields.message.push_str(&fields.details);
        if let Some(code) = fields.error_code {
            fields.message.insert_str(0, &format!("{code}: "));
        }
        let level = match *meta.level() {
            Level::WARN => "WARNING",
            Level::ERROR => "ERROR",
            Level::INFO => "INFO",
            _ => "DEBUG",
        };
        let time = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
        let function = meta
            .module_path()
            .and_then(|path| path.rsplit("::").next())
            .unwrap_or_default();
        let log = JsonEvent {
            time: &time,
            level,
            logger: match (meta.target(), function) {
                (access_log::TARGET, _) => "http_access",
                (ACCESS_LOG_TARGET, _) => "telegram_access",
                (_, "emqx") => "emqx",
                _ => "data_pipe",
            },
            function,
            error_code: fields.error_code,
            message: &fields.message,
        };
        if self.0.load(Ordering::Relaxed) {
            return writeln!(
                writer,
                "{}",
                serde_json::to_string(&log).map_err(|_| fmt::Error)?
            );
        }
        let message = if log.message.contains(['\r', '\n']) {
            Cow::Owned(log.message.replace('\r', "\\r").replace('\n', "\\n"))
        } else {
            Cow::Borrowed(log.message)
        };
        writeln!(
            writer,
            "{} - {} - {} - {message}",
            log.level, log.time, log.logger
        )
    }
}

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "error_code" {
            self.error_code = Some(value);
        } else {
            self.record_debug(field, &value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.details, " {}={value:?}", field.name());
        }
    }
}
