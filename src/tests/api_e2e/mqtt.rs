use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use rumqttc::{
    AsyncClient, Broker, Event, Incoming, MqttOptions, NetworkOptions, Outgoing, Publish,
    PublishNotice, PublishOptions, PublishProperties, QoS, SubscribeReasonCode, Transport,
};
use serde_json::Value;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout},
};
use uuid::Uuid;
use yaml_rust2::YamlLoader;

use super::client::Api;
use crate::entities::devices::environment::RuntimeVariable;
use crate::interface_adapters::inbound::mqtt::ROUTING_RUN_PROPERTY;

#[derive(Clone)]
pub(super) struct Topic {
    pub name: String,
    pub uuid: String,
    pub qos: QoS,
}

pub(super) struct UnitConnection {
    client: AsyncClient,
    pub received: UnitReceiver,
    task: JoinHandle<Result<u64>>,
}

pub(super) struct UnitReceiver {
    inbox: mpsc::Receiver<Publish>,
    client_id: String,
    failure: Arc<OnceLock<String>>,
}

pub(super) struct UnitPublisher<'a> {
    client: &'a AsyncClient,
    task: &'a JoinHandle<Result<u64>>,
    properties: Option<PublishProperties>,
}

impl Topic {
    pub fn decode(document: &str, direction: &str, name: &str) -> Result<Self> {
        let docs = YamlLoader::load_from_str(document)?;
        let document = docs.first().context("Missing IO topic document")?;
        let entry = &document[direction][name];
        let name = entry["topic"]
            .as_str()
            .context("Missing advertised MQTT topic")?
            .to_owned();
        let uuid = name
            .rsplit('/')
            .next()
            .context("Missing UnitIO UUID")?
            .to_owned();
        Uuid::parse_str(&uuid).context("Read UnitIO UUID from topic")?;
        let qos = match entry["qos"].as_i64().unwrap_or(0) {
            0 => QoS::AtMostOnce,
            1 => QoS::AtLeastOnce,
            2 => QoS::ExactlyOnce,
            _ => anyhow::bail!("Invalid advertised MQTT QoS"),
        };
        Ok(Self { name, uuid, qos })
    }
}

impl UnitConnection {
    const TIMEOUT: Duration = Duration::from_secs(12);
    const ROUTE_PROBE_INTERVAL: Duration = Duration::from_millis(500);
    const MAX_IN_FLIGHT: u16 = 32;
    const REQUESTS: usize = 256;
    const INBOX: usize = 256;

    pub async fn connect(environment: &Value) -> Result<Self> {
        Self::connect_as(environment, Api::field(environment, "PU_AUTH_TOKEN")?).await
    }

    pub async fn connect_as(environment: &Value, token: &str) -> Result<Self> {
        let host = Api::field(environment, "PU_MQTT_HOST")?;
        let port = Self::environment_number(environment, RuntimeVariable::MqttPort)?;
        let keep_alive = Self::environment_number(environment, RuntimeVariable::MqttKeepalive)?;
        let client_id = Uuid::new_v4().to_string();
        let mut options = MqttOptions::new(client_id.clone(), Broker::tcp(host, port));
        let mut network = NetworkOptions::new();
        network.set_tcp_nodelay(true);
        options
            .set_credentials(token.to_owned(), Vec::<u8>::new())
            .set_network_options(network)
            .set_outgoing_inflight_upper_limit(Self::MAX_IN_FLIGHT)
            .set_keep_alive(keep_alive)
            .set_connect_timeout(Self::TIMEOUT)
            .set_clean_start(true);
        if port == 8883 || Api::enabled("PU_TEST_MQTT_TLS") {
            options.set_transport(Transport::try_tls_with_default_config()?);
        }
        let (client, mut events) = AsyncClient::builder(options)
            .capacity(Self::REQUESTS)
            .try_build()?;
        let (ready, connected) = oneshot::channel();
        let (inbox, messages) = mpsc::channel(Self::INBOX);
        let failure = Arc::new(OnceLock::new());
        let task_failure = Arc::clone(&failure);
        let task = tokio::spawn(async move {
            let connected = events.poll().await;
            let result = match connected {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => Ok(()),
                Ok(_) => Err(anyhow::anyhow!("Expected MQTT CONNACK")),
                Err(error) => Err(error.into()),
            };
            if result.is_err() {
                let _ = ready.send(result);
                return Ok(0);
            }
            let _ = ready.send(result);
            let connected_at = Instant::now();
            let mut ping_requests = 0;
            let mut ping_responses = 0;
            let result: Result<u64> = async {
                let mut written = 0;
                loop {
                    match events.poll().await? {
                        Event::Incoming(Incoming::Publish(message)) => {
                            inbox
                                .try_send(message)
                                .context("Deliver MQTT test message to the client")?;
                        }
                        Event::Outgoing(Outgoing::PingReq) => ping_requests += 1,
                        Event::Incoming(Incoming::PingResp) => ping_responses += 1,
                        Event::Outgoing(Outgoing::Publish(_)) => written += 1,
                        Event::Outgoing(Outgoing::Disconnect) => return Ok(written),
                        _ => {}
                    }
                }
            }
            .await;
            if let Err(error) = &result {
                let _ = task_failure.set(format!(
                    "after {:.2}s, PINGREQ {ping_requests}, PINGRESP {ping_responses}: {error:#}",
                    connected_at.elapsed().as_secs_f64()
                ));
            }
            result
        });
        let connection = Self {
            client,
            received: UnitReceiver {
                inbox: messages,
                client_id,
                failure,
            },
            task,
        };
        timeout(Self::TIMEOUT, connected)
            .await
            .context("MQTT connection timed out")??
            .context("Connect test Unit to MQTT")?;
        Ok(connection)
    }

    fn environment_number(environment: &Value, variable: RuntimeVariable) -> Result<u16> {
        let name = variable.name();
        environment[name].as_u64().map_or_else(
            || {
                Api::field(environment, name)?
                    .parse()
                    .with_context(|| format!("Parse {name}"))
            },
            |value| u16::try_from(value).with_context(|| format!("Parse {name}")),
        )
    }

    pub async fn subscribe(&self, topic: &Topic) -> Result<()> {
        let notice = self
            .client
            .subscribe_tracked(topic.name.clone(), QoS::AtLeastOnce)
            .await?;
        let ack = timeout(Self::TIMEOUT, notice.wait_async())
            .await
            .context("MQTT subscription timed out")??;
        ensure!(
            ack.return_codes
                .iter()
                .all(|code| matches!(code, SubscribeReasonCode::Success(_))),
            "Broker rejected the MQTT subscription"
        );
        Ok(())
    }

    pub async fn publish(&self, topic: &Topic, data: Bytes) -> Result<()> {
        Self::confirm(self.enqueue_tracked(topic, data).await?).await
    }

    pub async fn receive_matching(
        &mut self,
        topic: &Topic,
        wait: Duration,
        accept: impl Fn(&Bytes) -> bool,
    ) -> Result<Option<Bytes>> {
        timeout(wait, async {
            loop {
                let message = self.received.recv().await?;
                if message.topic.as_ref() == topic.name.as_bytes() && accept(&message.payload) {
                    return Ok(Some(message.payload));
                }
            }
        })
        .await
        .unwrap_or(Ok(None))
    }

    pub async fn expect_message(
        &mut self,
        topic: &Topic,
        accept: impl Fn(&Bytes) -> bool,
    ) -> Result<Bytes> {
        self.receive_matching(topic, Api::EVENT_TIMEOUT, accept)
            .await?
            .with_context(|| format!("No matching MQTT message on {}", topic.name))
    }

    pub async fn wait_for_route(
        &self,
        output: &Topic,
        target: &mut Self,
        input: &Topic,
        probe: Bytes,
        accept: impl Fn(&Bytes) -> bool,
    ) -> Result<u64> {
        timeout(Api::EVENT_TIMEOUT, async {
            let mut writes = 0;
            loop {
                self.publish(output, probe.clone()).await?;
                writes += 1;
                if target
                    .receive_matching(input, Self::ROUTE_PROBE_INTERVAL, &accept)
                    .await?
                    .is_some()
                {
                    return Ok(writes);
                }
            }
        })
        .await
        .with_context(|| format!("MQTT route to {} did not become ready", input.name))?
    }

    pub async fn enqueue_tracked(&self, topic: &Topic, data: Bytes) -> Result<PublishNotice> {
        self.publisher().enqueue_tracked(topic, data).await
    }

    pub async fn confirm(notice: PublishNotice) -> Result<()> {
        timeout(Self::TIMEOUT, notice.wait_completion_async())
            .await
            .context("MQTT publish timed out")??;
        Ok(())
    }

    pub async fn enqueue(&self, topic: &Topic, data: Bytes) -> Result<()> {
        self.publisher().enqueue(topic, data).await
    }

    fn publisher(&self) -> UnitPublisher<'_> {
        UnitPublisher {
            client: &self.client,
            task: &self.task,
            properties: None,
        }
    }

    pub fn split(&mut self) -> (UnitPublisher<'_>, &mut UnitReceiver) {
        let publisher = UnitPublisher {
            client: &self.client,
            task: &self.task,
            properties: None,
        };
        (publisher, &mut self.received)
    }

    pub async fn disconnect(self) -> Result<()> {
        self.disconnect_counted().await.map(|_| ())
    }

    pub async fn disconnect_counted(mut self) -> Result<u64> {
        self.client.disconnect().await?;
        timeout(Self::TIMEOUT, &mut self.task)
            .await
            .context("Drain MQTT connection")?
            .context("Join MQTT connection")?
    }
}

impl UnitReceiver {
    pub async fn recv(&mut self) -> Result<Publish> {
        self.inbox.recv().await.with_context(|| {
            let reason = self
                .failure
                .get()
                .map_or("event loop stopped", String::as_str);
            format!("MQTT client {} disconnected: {reason}", self.client_id)
        })
    }
}

impl UnitPublisher<'_> {
    pub fn with_routing_run(mut self, run: Uuid) -> Self {
        self.properties = Some(PublishProperties {
            user_properties: vec![(ROUTING_RUN_PROPERTY.to_owned(), run.to_string())],
            ..PublishProperties::default()
        });
        self
    }

    pub async fn enqueue_tracked(&self, topic: &Topic, data: Bytes) -> Result<PublishNotice> {
        Ok(self
            .client
            .publish_tracked(topic.name.clone(), data, self.options(topic.qos))
            .await?)
    }

    pub async fn enqueue(&self, topic: &Topic, data: Bytes) -> Result<()> {
        ensure!(
            !self.task.is_finished(),
            "MQTT connection exited during the test"
        );
        self.client
            .publish(topic.name.clone(), data, self.options(topic.qos))
            .await?;
        Ok(())
    }

    fn options(&self, qos: QoS) -> PublishOptions {
        let options = PublishOptions::new(qos);
        match &self.properties {
            Some(properties) => options.properties(properties.clone()),
            None => options,
        }
    }
}

impl Drop for UnitConnection {
    fn drop(&mut self) {
        self.task.abort();
    }
}
