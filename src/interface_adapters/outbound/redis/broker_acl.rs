use anyhow::{Context, Result, bail};
use redis::{AsyncCommands, AsyncConnectionConfig, ConnectionAddr, IntoConnectionInfo};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::entities::devices::topics::MqttAction;
use crate::use_cases::instances::HttpTimeouts;

#[derive(Serialize)]
pub struct BrokerAcl {
    enable: bool,
    server: String,
    redis_type: &'static str,
    pool_size: usize,
    username: String,
    password: String,
    database: i64,
    auto_reconnect: bool,
    ssl: TransportSecurity,
    cmd: String,
}

#[derive(Serialize)]
struct TransportSecurity {
    enable: bool,
}

impl BrokerAcl {
    const PREFIX: &str = "mqtt_acl";
    const POOL_SIZE: usize = 8;

    pub async fn prepare(
        backend_url: &str,
        broker_url: &str,
        domain: &str,
        token: &str,
        timeouts: HttpTimeouts,
    ) -> Result<Self> {
        let broker = broker_url
            .into_connection_info()
            .context("Parse EMQX Redis ACL connection")?;
        let credentials = broker.redis_settings();
        let database = credentials.db();
        let (host, port, secure) = match broker.addr() {
            ConnectionAddr::Tcp(host, port) => (host, *port, false),
            ConnectionAddr::TcpTls { host, port, .. } => (host, *port, true),
            _ => bail!("EMQX authorization requires a TCP Redis connection"),
        };
        let server = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let backend = backend_url
            .into_connection_info()
            .context("Parse backend Redis connection")?;
        let selected = backend.redis_settings().clone().set_db(database);
        let client = redis::Client::open(backend.set_redis_settings(selected))?;
        let connection_settings = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(timeouts.connect))
            .set_response_timeout(Some(timeouts.request));
        let mut connection = client
            .get_multiplexed_async_connection_with_config(&connection_settings)
            .await
            .context("Connect to Redis for the broker ACL")?;
        let namespace = format!("{}:{:x}", Self::PREFIX, Sha256::digest(token.as_bytes()));
        let _: i64 = connection
            .hset(
                format!("{namespace}:{token}"),
                format!("eq {domain}/+"),
                MqttAction::SUBSCRIBE,
            )
            .await
            .context("Persist the DataPipe subscription ACL")?;
        Ok(Self {
            enable: true,
            server,
            redis_type: "single",
            pool_size: Self::POOL_SIZE,
            username: credentials.username().unwrap_or_default().to_owned(),
            password: credentials.password().unwrap_or_default().to_owned(),
            database,
            auto_reconnect: true,
            ssl: TransportSecurity { enable: secure },
            cmd: format!("HGETALL {namespace}:${{username}}"),
        })
    }
}
