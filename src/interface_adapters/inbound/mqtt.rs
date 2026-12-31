pub mod metrics;

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use chrono::Utc;
use rumqttc::{
    AsyncClient, Broker, Event, EventLoop, Incoming, MqttOptions, NetworkOptions, Outgoing,
    Publish, PublishOptions, PublishProperties, QoS, SubscribeReasonCode,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use self::metrics::MqttMetrics;
use crate::entities::devices::topics::MqttQos;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::errors::Fault;
use crate::use_cases::telemetry::configuration::processing_worker;
use crate::use_cases::telemetry::process_message::{IncomingMessage, OutgoingMessage};
use crate::use_cases::telemetry::routing_timing::RoutingTimestamp;

pub const ROUTING_RUN_PROPERTY: &str = "pepeunit-routing-run";
const EXTERNAL_INPUT_PROPERTY: &str = "pepeunit-external-input";

pub struct BrokerSettings<'a> {
    pub domain: &'a str,
    pub host: &'a str,
    pub port: u16,
    pub keep_alive: u16,
    pub token: &'a str,
}

#[derive(Default)]
pub(crate) struct PublishReceipts(HashMap<u16, u64>);

impl PublishReceipts {
    pub(crate) fn repeated(&mut self, packet: &Publish) -> bool {
        if packet.pkid == 0 {
            return false;
        }
        let fingerprint = self.0.hasher().hash_one((&packet.topic, &packet.payload));
        self.0.insert(packet.pkid, fingerprint) == Some(fingerprint) && packet.dup
    }
}

pub struct MqttSubscriber {
    domain: Arc<str>,
    client: AsyncClient,
    connection: EventLoop,
}

pub(crate) struct QueuedMessage {
    message: IncomingMessage,
    _slot: OwnedSemaphorePermit,
}

impl QueuedMessage {
    pub(crate) fn into_message(self) -> IncomingMessage {
        self.message
    }
}

#[derive(Clone)]
pub struct MqttPublisher {
    domain: Arc<str>,
    client: AsyncClient,
    online: watch::Receiver<bool>,
}

pub struct PublishConnection {
    client: AsyncClient,
    connection: EventLoop,
    online: watch::Sender<bool>,
}

impl BrokerSettings<'_> {
    const SESSION_SECONDS: u32 = 24 * 60 * 60;
    const REQUEST_CAPACITY: usize = 256;
    const ROUTING_REQUEST_BATCH: usize = 16;
    const READ_BATCH_SIZE: usize = 128;
    const RECEIVE_BUFFER: u32 = 1024 * 1024;
    const INITIAL_RECONNECT_DELAY: Duration = Duration::from_millis(100);
    const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(5);
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
    const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(2);

    pub fn connections(&self) -> Result<(MqttSubscriber, MqttPublisher, PublishConnection)> {
        let domain: Arc<str> = Arc::from(self.domain);
        let mut subscribe = self.options(domain.to_string());
        let mut network = subscribe.network_options();
        network.set_tcp_recv_buffer_size(Self::RECEIVE_BUFFER);
        subscribe
            .set_network_options(network)
            .set_session_expiry_interval(Some(Self::SESSION_SECONDS))
            .set_read_batch_size(Self::READ_BATCH_SIZE);
        let (client, connection) = AsyncClient::builder(subscribe)
            .capacity(Self::REQUEST_CAPACITY)
            .try_build()?;
        let subscriber = MqttSubscriber {
            domain: Arc::clone(&domain),
            client,
            connection,
        };
        let (publisher, publish_connection) =
            self.publisher_with_batch(Self::ROUTING_REQUEST_BATCH)?;
        Ok((subscriber, publisher, publish_connection))
    }

    pub fn publisher(&self) -> Result<(MqttPublisher, PublishConnection)> {
        self.publisher_with_batch(1)
    }

    pub(crate) fn calibration_client(&self) -> Result<(AsyncClient, EventLoop)> {
        let mut options = self.options(Uuid::new_v4().simple().to_string());
        options
            .set_outgoing_inflight_upper_limit(
                crate::entities::instances::RuntimePublicSettings::MQTT_MAX_INFLIGHT,
            )
            .set_max_request_batch(Self::ROUTING_REQUEST_BATCH)
            .set_read_batch_size(Self::READ_BATCH_SIZE);
        Ok(AsyncClient::builder(options)
            .capacity(Self::REQUEST_CAPACITY)
            .try_build()?)
    }

    fn publisher_with_batch(&self, batch: usize) -> Result<(MqttPublisher, PublishConnection)> {
        let mut publish = self.options(Uuid::new_v4().simple().to_string());
        publish.set_max_request_batch(batch);
        let (client, connection) = AsyncClient::builder(publish)
            .capacity(Self::REQUEST_CAPACITY)
            .try_build()?;
        let (online, updates) = watch::channel(false);
        let publisher = MqttPublisher {
            domain: Arc::from(self.domain),
            client: client.clone(),
            online: updates,
        };
        let publish_connection = PublishConnection {
            client,
            connection,
            online,
        };
        Ok((publisher, publish_connection))
    }

    fn options(&self, id: String) -> MqttOptions {
        let mut options = MqttOptions::new(id, Broker::tcp(self.host, self.port));
        let mut network = NetworkOptions::new();
        network.set_tcp_nodelay(true);
        options
            .set_network_options(network)
            .set_credentials(self.token.to_owned(), Vec::<u8>::new())
            .set_keep_alive(self.keep_alive)
            .set_connect_timeout(Self::REQUEST_TIMEOUT)
            .set_unlimited_incoming_packet_size()
            .set_clean_start(true);
        options
    }
}

impl MqttSubscriber {
    const BACKPRESSURE_REPORT_INTERVAL: Duration = Duration::from_secs(5);

    pub(crate) async fn run(
        mut self,
        workers: Vec<mpsc::UnboundedSender<QueuedMessage>>,
        capacity: usize,
        metrics: Arc<MqttMetrics>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        ensure!(
            !workers.is_empty(),
            "MQTT subscriber requires a processing worker"
        );
        let slots = Arc::new(Semaphore::new(capacity));
        let filter = format!("{}/+", self.domain);
        let mut subscribe_by = None;
        let mut retry_delay = BrokerSettings::INITIAL_RECONNECT_DELAY;
        let mut queue_full = 0_u64;
        let mut receipts = PublishReceipts::default();
        let mut report_at = Instant::now();
        loop {
            let event = tokio::select! {
                () = shutdown.cancelled() => break,
                () = Self::subscription_deadline(subscribe_by) => {
                    self.connection.clean();
                    subscribe_by = None;
                    tracing::warn!(%filter, "MQTT subscription acknowledgement timed out");
                    if !Self::retry(&shutdown, &mut retry_delay).await {
                        break;
                    }
                    continue;
                }
                event = self.connection.poll() => event,
            };
            match event {
                Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                    tracing::info!(%filter, session_present = ack.session_present, "Connected MQTT subscriber");
                    if !ack.session_present {
                        receipts.0.clear();
                    }
                    self.connection.options.set_clean_start(false);
                    self.client
                        .try_subscribe(filter.clone(), QoS::AtLeastOnce)?;
                    subscribe_by = Some(Instant::now() + BrokerSettings::REQUEST_TIMEOUT);
                }
                Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                    subscribe_by = None;
                    if ack.return_codes == [SubscribeReasonCode::Success(QoS::AtLeastOnce)] {
                        retry_delay = BrokerSettings::INITIAL_RECONNECT_DELAY;
                        tracing::info!(%filter, "Subscribed to UnitIO messages");
                    } else {
                        self.connection.clean();
                        tracing::warn!(%filter, result = ?ack.return_codes, "MQTT subscription rejected");
                        if !Self::retry(&shutdown, &mut retry_delay).await {
                            break;
                        }
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(packet))) => {
                    metrics.received();
                    if receipts.repeated(&packet) {
                        continue;
                    }
                    if let Some(message) = self.decode(packet) {
                        let index = processing_worker(message.unit_io_uuid, workers.len());
                        let slot = match Arc::clone(&slots).try_acquire_owned() {
                            Ok(slot) => slot,
                            Err(_) => {
                                queue_full += 1;
                                let now = Instant::now();
                                if now >= report_at {
                                    tracing::warn!(
                                        queue_full,
                                        "MQTT ingest waited for shared processing capacity"
                                    );
                                    queue_full = 0;
                                    report_at = now + Self::BACKPRESSURE_REPORT_INTERVAL;
                                }
                                tokio::select! {
                                    () = shutdown.cancelled() => break,
                                    result = Arc::clone(&slots).acquire_owned() => {
                                        result.context("MQTT processing capacity closed")?
                                    },
                                }
                            }
                        };
                        workers[index]
                            .send(QueuedMessage {
                                message,
                                _slot: slot,
                            })
                            .context("UnitIO processing worker stopped")?;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    subscribe_by = None;
                    tracing::warn!(%filter, %error, retry_in_ms = retry_delay.as_millis() as u64, "MQTT subscriber disconnected");
                    if !Self::retry(&shutdown, &mut retry_delay).await {
                        break;
                    }
                }
            }
        }
        Self::disconnect(&self.client, &mut self.connection).await;
        Ok(())
    }

    fn decode(&self, packet: Publish) -> Option<IncomingMessage> {
        let routing_timestamp = packet
            .properties
            .as_ref()
            .and_then(|properties| {
                properties
                    .user_properties
                    .iter()
                    .find(|(key, _)| key == ROUTING_RUN_PROPERTY)
            })
            .and_then(|(_, value)| Uuid::try_parse(value).ok())
            .map(RoutingTimestamp::new);
        let (domain, address) = std::str::from_utf8(&packet.topic).ok()?.split_once('/')?;
        let unit_io_uuid = Uuid::try_parse(address).ok()?;
        if domain != &*self.domain
            || unit_io_uuid
                .as_hyphenated()
                .encode_lower(&mut Uuid::encode_buffer())
                != address
        {
            return None;
        }
        let is_external = packet.properties.as_ref().is_some_and(|properties| {
            properties
                .user_properties
                .iter()
                .any(|(key, value)| key == EXTERNAL_INPUT_PROPERTY && value == "1")
        });
        Some(IncomingMessage {
            is_external,
            unit_io_uuid,
            wire: packet.payload,
            received_at: Utc::now(),
            routing_timestamp,
        })
    }

    async fn subscription_deadline(deadline: Option<Instant>) {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    }

    async fn retry(shutdown: &CancellationToken, retry_delay: &mut Duration) -> bool {
        let delay = *retry_delay;
        *retry_delay = (delay * 2).min(BrokerSettings::MAX_RECONNECT_DELAY);
        tokio::select! {
            () = shutdown.cancelled() => false,
            () = sleep(delay) => true,
        }
    }

    async fn disconnect(client: &AsyncClient, connection: &mut EventLoop) {
        if client.try_disconnect().is_err() {
            return;
        }
        let _ = timeout(BrokerSettings::DISCONNECT_TIMEOUT, async {
            while let Ok(event) = connection.poll().await {
                if event == Event::Outgoing(Outgoing::Disconnect) {
                    break;
                }
            }
        })
        .await;
    }
}

impl MqttPublisher {
    pub async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        ensure!(*self.online.borrow(), "MQTT publisher is disconnected");
        let qos = match message.qos {
            0 => PublishOptions::at_most_once(),
            1 => PublishOptions::at_least_once(),
            _ => bail!("invalid Input QoS"),
        };
        let qos = if message.is_external {
            qos.properties(PublishProperties {
                user_properties: vec![(EXTERNAL_INPUT_PROPERTY.into(), "1".into())],
                ..Default::default()
            })
        } else {
            qos
        };
        let topic = format!("{}/{}", self.domain, message.unit_io_uuid);
        timeout(BrokerSettings::REQUEST_TIMEOUT, async {
            let notice = self
                .client
                .publish_tracked(topic, message.wire, qos)
                .await?;
            notice
                .wait_completion_async()
                .await
                .context("MQTT publish was rejected")
        })
        .await
        .context("MQTT publish timed out")??;
        Ok(())
    }
}

impl SendDeviceMessage for MqttPublisher {
    fn check_connected(&self, topic: &str) -> Result<(), Fault> {
        if !*self.online.borrow() {
            return Err(Fault::mqtt_invalid(
                ErrorCode::MqttPublishDisconnected,
                format!("Cannot publish to {topic}: MQTT client is disconnected"),
            ));
        }
        Ok(())
    }

    async fn send(&self, topic: &str, payload: Bytes, qos: MqttQos) -> Result<(), Fault> {
        self.check_connected(topic)?;
        let qos = match qos {
            MqttQos::AtMostOnce => PublishOptions::at_most_once(),
            MqttQos::AtLeastOnce => PublishOptions::at_least_once(),
        };
        self.client
            .try_publish(topic, payload, qos)
            .map_err(|error| {
                Fault::mqtt_invalid(
                    ErrorCode::MqttPublishFailed,
                    format!("Cannot publish to {topic}: {error}"),
                )
            })
    }
}

impl PublishConnection {
    pub async fn run(mut self, shutdown: CancellationToken) -> Result<()> {
        let mut retry_delay = BrokerSettings::INITIAL_RECONNECT_DELAY;
        loop {
            let event = tokio::select! {
                () = shutdown.cancelled() => break,
                event = self.connection.poll() => event,
            };
            match event {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    retry_delay = BrokerSettings::INITIAL_RECONNECT_DELAY;
                    self.online.send_replace(true);
                }
                Ok(_) => {}
                Err(error) => {
                    self.online.send_replace(false);
                    tracing::warn!(%error, "MQTT publisher disconnected");
                    if !MqttSubscriber::retry(&shutdown, &mut retry_delay).await {
                        break;
                    }
                }
            }
        }
        self.online.send_replace(false);
        MqttSubscriber::disconnect(&self.client, &mut self.connection).await;
        Ok(())
    }
}
