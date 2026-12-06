use std::{env, net::IpAddr, time::Duration};

use anyhow::{Context, Result, ensure};
use ipnet::IpNet;

use crate::interface_adapters::outbound::emqx::{EmqxEnvironment, EmqxManagement};
use crate::interface_adapters::outbound::grafana::GrafanaEnvironment;
use crate::interface_adapters::outbound::postgres::DataPipeSettingsRow;
use crate::use_cases::devices::environment::FirmwareEnvironment;
use crate::use_cases::telemetry::process_message::ProcessingOptions;

#[derive(Clone)]
pub struct DataPipeEnvironment {
    pub domain: String,
    pub secret: String,
    pub postgres_dsn: String,
    pub clickhouse_dsn: String,
    pub redis_dsn: String,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_endpoint: MqttEndpoint,
}

#[derive(Clone)]
pub struct MqttEndpoint {
    pub host: String,
    pub port: u16,
}

pub struct DatabaseEnvironment {
    pub postgres_dsn: String,
    pub clickhouse_dsn: String,
}

pub struct PipeRuntimeSettings {
    pub flush_interval: Duration,
    pub batch_size: usize,
    pub config_interval: Duration,
    pub keep_alive: u16,
    pub cleanup_interval: Duration,
    pub processing: ProcessingOptions,
}

impl DataPipeEnvironment {
    const DOMAIN: &str = "PU_DOMAIN";
    const SECRET: &str = "PU_SECRET_KEY";
    const REDIS: &str = "PU_REDIS_URL";
    const MQTT_HOST: &str = "PU_MQTT_HOST";
    const MQTT_PORT: &str = "PU_MQTT_PORT";
    const MQTT_INTERNAL_HOST: &str = "PU_MQTT_INTERNAL_HOST";
    const MQTT_INTERNAL_PORT: &str = "PU_MQTT_INTERNAL_PORT";
    const DEFAULT_MQTT_PORT: u16 = 1883;
    const DEFAULT_MQTT_INTERNAL_HOST: &str = "emqx";
    const DEFAULT_REDIS: &str = "redis://redis:6379/0";

    pub fn load() -> Result<Self> {
        let mqtt_port = Self::mqtt_port()?;
        let mqtt_host = Self::required(Self::MQTT_HOST)?;
        let mqtt_endpoint = Self::mqtt_endpoint(mqtt_port)?;
        let databases = DatabaseEnvironment::load()?;
        Ok(Self {
            domain: Self::required(Self::DOMAIN)?,
            secret: Self::required(Self::SECRET)?,
            postgres_dsn: databases.postgres_dsn,
            clickhouse_dsn: databases.clickhouse_dsn,
            redis_dsn: env::var(Self::REDIS).unwrap_or_else(|_| Self::DEFAULT_REDIS.into()),
            mqtt_host,
            mqtt_port,
            mqtt_endpoint,
        })
    }

    fn mqtt_port() -> Result<u16> {
        let mqtt_port = match env::var(Self::MQTT_PORT) {
            Ok(port) => port
                .parse::<u16>()
                .context("PU_MQTT_PORT must be between 1 and 65535")?,
            Err(env::VarError::NotPresent) => Self::DEFAULT_MQTT_PORT,
            Err(error) => return Err(error).context("Read PU_MQTT_PORT"),
        };
        ensure!(mqtt_port != 0, "PU_MQTT_PORT must be between 1 and 65535");
        Ok(mqtt_port)
    }

    fn mqtt_endpoint(public_port: u16) -> Result<MqttEndpoint> {
        let host = Self::optional_nonempty(Self::MQTT_INTERNAL_HOST)?
            .unwrap_or_else(|| Self::DEFAULT_MQTT_INTERNAL_HOST.into());
        let port = Self::optional_nonempty(Self::MQTT_INTERNAL_PORT)?
            .map(|port| port.parse::<u16>())
            .transpose()
            .context("PU_MQTT_INTERNAL_PORT must be between 1 and 65535")?
            .unwrap_or(public_port);
        ensure!(
            port != 0,
            "PU_MQTT_INTERNAL_PORT must be between 1 and 65535"
        );
        Ok(MqttEndpoint { host, port })
    }

    fn optional_nonempty(key: &str) -> Result<Option<String>> {
        match env::var(key) {
            Ok(value) => Ok(Some(value).filter(|value| !value.is_empty())),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(error) => Err(error).with_context(|| format!("Read {key}")),
        }
    }

    fn required(key: &str) -> Result<String> {
        let value = env::var(key).with_context(|| format!("Read {key}"))?;
        ensure!(!value.is_empty(), "{key} is required");
        Ok(value)
    }
}

impl DatabaseEnvironment {
    const POSTGRES: &str = "PU_POSTGRES_DATABASE_URL";
    const CLICKHOUSE: &str = "PU_CLICKHOUSE_DATABASE_URL";

    pub fn load() -> Result<Self> {
        Ok(Self {
            postgres_dsn: Self::postgres_dsn()?,
            clickhouse_dsn: Self::clickhouse_dsn()?,
        })
    }

    pub fn postgres_dsn() -> Result<String> {
        DataPipeEnvironment::required(Self::POSTGRES)
    }

    pub fn clickhouse_dsn() -> Result<String> {
        DataPipeEnvironment::required(Self::CLICKHOUSE)
    }

    pub fn migration_domain() -> Option<String> {
        env::var(DataPipeEnvironment::DOMAIN).ok()
    }
}

impl PipeRuntimeSettings {
    pub const REFRESH_INTERVAL: Duration = Duration::from_secs(5);
    const FIRMWARE_CONFIRMATION_INTERVALS: i64 = 2;

    pub fn from_row(row: &DataPipeSettingsRow) -> Result<Self> {
        let positive = |value: i32, name: &'static str| -> Result<u64> {
            ensure!(value > 0, "{name} must be >= 1");
            Ok(value as u64)
        };
        Ok(Self {
            flush_interval: Duration::from_secs(positive(
                row.buffer_flush_interval,
                "pu_datapipe_buffer_flush_interval",
            )?),
            batch_size: positive(row.buffer_max_size, "pu_datapipe_buffer_max_size")? as usize,
            config_interval: Duration::from_secs(positive(
                row.config_sync_interval,
                "pu_datapipe_config_sync_interval",
            )?),
            keep_alive: positive(row.mqtt_keep_alive, "pu_datapipe_mqtt_keepalive")? as u16,
            cleanup_interval: Duration::from_secs(positive(
                row.cleanup_interval,
                "pu_datapipe_nrecords_cleanup_interval",
            )?),
            processing: ProcessingOptions {
                firmware_wait: chrono::Duration::seconds(
                    i64::from(row.unit_state_send_interval) * Self::FIRMWARE_CONFIRMATION_INTERVALS,
                ),
                log_expiration: chrono::Duration::seconds(i64::from(row.unit_log_expiration)),
                notifications: row.notifications,
            },
        })
    }

    pub fn restart_required(previous: &DataPipeSettingsRow, next: &DataPipeSettingsRow) -> bool {
        previous.buffer_flush_interval != next.buffer_flush_interval
            || previous.buffer_max_size != next.buffer_max_size
            || previous.config_sync_interval != next.config_sync_interval
            || previous.mqtt_keep_alive != next.mqtt_keep_alive
            || previous.cleanup_interval != next.cleanup_interval
            || previous.notifications != next.notifications
            || previous.unit_state_send_interval != next.unit_state_send_interval
            || previous.unit_log_expiration != next.unit_log_expiration
    }
}

#[derive(Clone)]
pub struct HttpEnvironment {
    pub prefix: String,
    pub trusted_proxies: Vec<IpNet>,
    pub domain: String,
    pub encryption_key: Option<String>,
    pub descriptor: crate::use_cases::instances::InstanceDescriptor,
    pub mqtt_endpoint: MqttEndpoint,
    pub firmware: FirmwareEnvironment,
    pub grafana: GrafanaEnvironment,
    pub emqx: EmqxEnvironment,
    pub monitoring: MonitoringEnvironment,
}

#[derive(Default)]
pub(super) struct HttpOverrides {
    pub trusted_proxies: Vec<IpNet>,
    pub mqtt_management_origin: Option<String>,
    pub mqtt_auth_origin: Option<String>,
}

impl HttpOverrides {
    pub fn trust_proxy(&mut self, value: &str) -> Result<()> {
        let network = if let Ok(address) = value.parse::<IpAddr>() {
            IpNet::from(address.to_canonical())
        } else {
            value
                .parse::<IpNet>()
                .context("Invalid trusted proxy address or subnet")?
        };
        ensure!(
            network.prefix_len() > 0,
            "--trusted-proxy requires a specific address or subnet"
        );
        self.trusted_proxies.push(network);
        Ok(())
    }
}

pub(crate) fn http_origin(value: &str) -> Result<url::Url> {
    let url = url::Url::parse(value).context("Parse HTTP origin")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "Expected an HTTP or HTTPS origin"
    );
    Ok(url)
}

#[derive(Clone)]
pub struct MonitoringEnvironment {
    pub logporter_url: String,
    pub loki_url: String,
}

impl MonitoringEnvironment {
    const LOGPORTER: &str = "PU_LOGPORTER_URL";
    const LOKI: &str = "PU_NOTIFICATION_LOKI_URL";

    fn load() -> Result<Self> {
        Ok(Self {
            logporter_url: Self::endpoint(Self::LOGPORTER, "http://logporter:9333")?,
            loki_url: Self::endpoint(Self::LOKI, "http://loki:3100")?,
        })
    }

    fn endpoint(name: &'static str, default: &str) -> Result<String> {
        let url = env::var(name).unwrap_or_else(|_| default.to_owned());
        let parsed = url::Url::parse(&url).with_context(|| format!("Read {name}"))?;
        ensure!(
            matches!(parsed.scheme(), "http" | "https") && parsed.host().is_some(),
            "Invalid {name} endpoint"
        );
        Ok(url)
    }
}

pub struct ApiE2eEnvironment {
    pub domain: String,
    pub base_url: String,
    pub metrics_origin: Option<String>,
    pub clear_after: bool,
    pub repositories: [(&'static str, String); 5],
}

pub(crate) struct MqttLoadEnvironment {
    pub units: usize,
    pub messages_per_second: u64,
    pub duration: Duration,
    pub isolated_storage: Option<String>,
    pub management: Result<EmqxManagement>,
}

impl MqttLoadEnvironment {
    pub(crate) const DEFAULT_UNITS: u64 = 5_000;
    pub(crate) const DEFAULT_RPS: u64 = 20_000;
    pub(crate) const DEFAULT_DURATION_SECONDS: u64 = 120;

    pub fn load() -> Result<Self> {
        let units = Self::number("PU_TEST_LOAD_MQTT_UNIT_COUNT", Self::DEFAULT_UNITS)?;
        let messages_per_second = Self::number("PU_TEST_LOAD_MQTT_RPS", Self::DEFAULT_RPS)?;
        let duration = Duration::from_secs(Self::number(
            "PU_TEST_LOAD_MQTT_DURATION",
            Self::DEFAULT_DURATION_SECONDS,
        )?);
        let isolated_storage = env::var("PEPEUNIT_LOAD_ISOLATED_STORAGE")
            .is_ok_and(|value| {
                matches!(
                    value.to_ascii_lowercase().as_str(),
                    "1" | "true" | "on" | "yes"
                )
            })
            .then(DatabaseEnvironment::clickhouse_dsn)
            .transpose()?;
        let management = (|| {
            let host = DataPipeEnvironment::required(DataPipeEnvironment::MQTT_HOST)?;
            HttpEnvironment::mqtt_management(
                &host,
                HttpEnvironment::secure(HttpEnvironment::MQTT_SECURE)?,
                None,
            )
        })();
        Ok(Self {
            units: usize::try_from(units).context("Invalid PU_TEST_LOAD_MQTT_UNIT_COUNT")?,
            messages_per_second,
            duration,
            isolated_storage,
            management,
        })
    }

    fn number(key: &str, default: u64) -> Result<u64> {
        match env::var(key) {
            Ok(value) => value.parse().with_context(|| format!("Parse {key}")),
            Err(env::VarError::NotPresent) => Ok(default),
            Err(error) => Err(error).with_context(|| format!("Read {key}")),
        }
    }
}

impl ApiE2eEnvironment {
    pub const BASE_URL: &str = "PU_TEST_API_E2E_BASE_URL";
    pub const OWNER_TOKEN: &str = "PU_TEST_API_E2E_OWNER_TOKEN";
    pub const BACKEND_TOKEN: &str = "PU_TEST_API_E2E_BACKEND_TOKEN";
    pub const CLEAR_DATA: &str = "PU_TEST_API_E2E_CLEAR_DATA_AFTER_RUN";
    pub(crate) const ISOLATED_DOMAIN: &str = "nginx";
    const LEGACY_CLEAR_DATA: &str = "PU_TEST_API_E2E_CLEAR_DATA";
    const REPOSITORIES: [&str; 5] = [
        "PU_TEST_API_E2E_UNIVERSAL_REPO_URL",
        "PU_TEST_API_E2E_GITHUB_PUBLIC_REPO_URL",
        "PU_TEST_API_E2E_GITLAB_PUBLIC_REPO_URL",
        "PU_TEST_API_E2E_PRIVATE_REPO_JSON",
        "PU_TEST_API_E2E_ASSET_REPO_JSON",
    ];

    pub fn for_server(server: &HttpEnvironment, port: u16) -> Result<Self> {
        let base_url = format!(
            "{}://{}{}",
            server.firmware.http_type, server.domain, server.prefix
        );
        let mut settings = Self::load(server.domain.clone(), base_url)?;
        settings.metrics_origin = Some(format!("http://127.0.0.1:{port}"));
        Ok(settings)
    }

    pub fn for_command() -> Result<(Self, String)> {
        let domain = DataPipeEnvironment::required(DataPipeEnvironment::DOMAIN)?;
        let scheme = if HttpEnvironment::secure(HttpEnvironment::SECURE)? {
            "https"
        } else {
            "http"
        };
        let app = HttpEnvironment::prefix(HttpEnvironment::APP_PREFIX, "/pepeunit")?;
        let api = HttpEnvironment::prefix(HttpEnvironment::API_PREFIX, "/api/v1")?;
        let base_url = format!("{scheme}://{domain}{app}{api}");
        ensure!(
            env::var(Self::BASE_URL)
                .ok()
                .filter(|url| !url.is_empty())
                .is_none_or(|url| url.trim_end_matches('/') == base_url),
            "Set both explicit API E2E tokens to target a different API URL"
        );
        Ok((
            Self::load(domain, base_url)?,
            DataPipeEnvironment::required(DataPipeEnvironment::SECRET)?,
        ))
    }

    fn load(domain: String, base_url: String) -> Result<Self> {
        let clear_flag = if env::var_os(Self::CLEAR_DATA).is_some() {
            Self::CLEAR_DATA
        } else {
            Self::LEGACY_CLEAR_DATA
        };
        Ok(Self {
            domain,
            base_url,
            metrics_origin: None,
            clear_after: HttpEnvironment::secure(clear_flag)?,
            repositories: Self::REPOSITORIES.map(|name| (name, env::var(name).unwrap_or_default())),
        })
    }
}

impl HttpEnvironment {
    const APP_PREFIX: &str = "PU_APP_PREFIX";
    const API_PREFIX: &str = "PU_API_V1_PREFIX";
    const SECURE: &str = "PU_SECURE";
    const MQTT_SECURE: &str = "PU_MQTT_SECURE";
    const MQTT_API_PORT: &str = "PU_MQTT_API_PORT";
    const MQTT_USERNAME: &str = "PU_MQTT_USERNAME";
    const MQTT_PASSWORD: &str = "PU_MQTT_PASSWORD";
    const MQTT_REDIS_AUTH: &str = "PU_MQTT_REDIS_AUTH_URL";
    const DEFAULT_MQTT_API_PORT: u16 = 18_083;
    const ENCRYPT_KEY: &str = "PU_ENCRYPT_KEY";
    const GRAFANA_USER: &str = "PU_GRAFANA_ADMIN_USER";
    const GRAFANA_PASSWORD: &str = "PU_GRAFANA_ADMIN_PASSWORD";

    pub(super) fn load(network: &DataPipeEnvironment, overrides: HttpOverrides) -> Result<Self> {
        let app = Self::prefix(Self::APP_PREFIX, "/pepeunit")?;
        let api = Self::prefix(Self::API_PREFIX, "/api/v1")?;
        let protocol = if Self::secure(Self::SECURE)? {
            "https"
        } else {
            "http"
        };
        let origin = format!("{protocol}://{}", network.domain);
        let auth_origin = overrides.mqtt_auth_origin.unwrap_or_else(|| origin.clone());
        let mqtt_secure = Self::secure(Self::MQTT_SECURE)?;
        let mqtt_management = Self::mqtt_management(
            &network.mqtt_host,
            mqtt_secure,
            overrides.mqtt_management_origin,
        )?;
        let descriptor = crate::use_cases::instances::InstanceDescriptor {
            name: "pepeunit-backend",
            version: env!("CARGO_PKG_VERSION"),
            description: "Pepeunit - Federated IoT Platform",
            license: "AGPL v3 License",
            swagger: format!("{origin}{app}/docs"),
            grafana: format!("{origin}/grafana/"),
            mqtt_host: network.mqtt_host.clone(),
            mqtt_port: network.mqtt_port,
            mqtt_secure,
        };
        Ok(Self {
            prefix: format!("{app}{api}"),
            trusted_proxies: overrides.trusted_proxies,
            domain: network.domain.clone(),
            encryption_key: env::var(Self::ENCRYPT_KEY).ok(),
            descriptor,
            mqtt_endpoint: network.mqtt_endpoint.clone(),
            monitoring: MonitoringEnvironment::load()?,
            emqx: EmqxEnvironment {
                management: mqtt_management,
                auth_endpoint: format!("{auth_origin}{app}{api}/units/auth?action=${{action}}"),
                secure_auth: auth_origin.starts_with("https://"),
                redis_url: env::var(Self::MQTT_REDIS_AUTH)
                    .ok()
                    .filter(|url| !url.is_empty())
                    .unwrap_or_else(|| network.redis_dsn.clone()),
            },
            grafana: GrafanaEnvironment {
                url: format!("{origin}/grafana"),
                datasource: format!("{origin}{app}{api}/grafana/datasource/"),
                health: format!("{origin}{app}"),
                admin: env::var(Self::GRAFANA_USER).unwrap_or_default(),
                password: env::var(Self::GRAFANA_PASSWORD).unwrap_or_default(),
            },
            firmware: FirmwareEnvironment {
                domain: network.domain.clone(),
                http_type: protocol,
                app_prefix: app,
                api_prefix: api,
                mqtt_host: network.mqtt_host.clone(),
                mqtt_port: network.mqtt_port,
            },
        })
    }

    fn mqtt_management(host: &str, secure: bool, origin: Option<String>) -> Result<EmqxManagement> {
        Ok(EmqxManagement {
            origin: match origin {
                Some(origin) => origin,
                None => Self::mqtt_origin(host, secure)?,
            },
            username: DataPipeEnvironment::required(Self::MQTT_USERNAME)?,
            password: DataPipeEnvironment::required(Self::MQTT_PASSWORD)?,
        })
    }

    fn mqtt_origin(host: &str, secure: bool) -> Result<String> {
        if secure {
            return Ok(format!("https://{host}"));
        }
        let port = match env::var(Self::MQTT_API_PORT) {
            Ok(port) => port
                .parse::<u16>()
                .context("PU_MQTT_API_PORT must be between 1 and 65535")?,
            Err(env::VarError::NotPresent) => Self::DEFAULT_MQTT_API_PORT,
            Err(error) => return Err(error).context("Read PU_MQTT_API_PORT"),
        };
        ensure!(port != 0, "PU_MQTT_API_PORT must be between 1 and 65535");
        Ok(format!("http://{host}:{port}"))
    }

    fn secure(key: &str) -> Result<bool> {
        match env::var(key) {
            Err(env::VarError::NotPresent) => Ok(true),
            Err(error) => Err(error).with_context(|| format!("Read {key}")),
            Ok(value) => match value.to_ascii_lowercase().as_str() {
                "1" | "true" | "t" | "on" | "yes" | "y" => Ok(true),
                "0" | "false" | "f" | "off" | "no" | "n" => Ok(false),
                _ => anyhow::bail!("{key} must be a boolean"),
            },
        }
    }

    fn prefix(key: &str, default: &str) -> Result<String> {
        let value = env::var(key).unwrap_or_else(|_| default.to_owned());
        ensure!(
            value.is_empty()
                || (value.starts_with('/')
                    && !value.ends_with('/')
                    && !value.contains("//")
                    && !value.contains(['?', '#', '{', '}'])),
            "{key} must be an absolute URL path without a trailing slash",
        );
        Ok(value)
    }
}
