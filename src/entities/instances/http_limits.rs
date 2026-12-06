use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HttpLimitMode {
    Observe,
    #[default]
    Enforce,
}

impl HttpLimitMode {
    pub const VALUES: &[&str] = &["observe", "enforce"];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct HttpLimits {
    pub pu_http_limit_mode: HttpLimitMode,
    pub pu_http_global_rps: u32,
    pub pu_http_anonymous_rps: u32,
    pub pu_http_agent_rps: u32,
}

impl HttpLimits {
    pub(crate) const AUTH_RPM: u32 = 30;
    pub(crate) const WRITE_RPS: u32 = 15;
    pub(crate) const HEAVY_RPS: u32 = 8;
    pub(crate) const SERVICE_RPS: u32 = 500;
    pub(crate) const BURST_SECONDS: u32 = 2;
    pub(crate) const MAX_IN_FLIGHT: usize = 512;
    pub(crate) const AUTH_MAX_IN_FLIGHT: usize = 8;
    pub(crate) const HEAVY_MAX_IN_FLIGHT: usize = 8;
    pub(crate) const SERVICE_MAX_IN_FLIGHT: usize = 96;
    pub(crate) const SSE_MAX_CONNECTIONS: usize = 128;
    pub(crate) const SSE_MAX_PER_USER: u32 = 4;
    pub(crate) const JOB_MAX_IN_FLIGHT: usize = 8;
    pub(crate) const JOB_TIMEOUT_SECONDS: u64 = 1800;
    pub(crate) const UPSTREAM_MAX_IN_FLIGHT: usize = 32;
    pub(crate) const UPSTREAM_MAX_PAGES: usize = 128;
    pub(crate) const JSON_MAX_BYTES: usize = 2 * 1024 * 1024;
    pub(crate) const UPLOAD_MAX_BYTES: usize = 50 * 1024 * 1024;
    pub(crate) const FILE_MAX_BYTES: usize = 256 * 1024 * 1024;
    pub(crate) const EXPORT_MAX_ROWS: u32 = 100_000;
    pub(crate) const HISTORY_MAX_DAYS: u32 = 365;
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            pu_http_limit_mode: HttpLimitMode::default(),
            pu_http_global_rps: 2000,
            pu_http_anonymous_rps: 30,
            pu_http_agent_rps: 60,
        }
    }
}
