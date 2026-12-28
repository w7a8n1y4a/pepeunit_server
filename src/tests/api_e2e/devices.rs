use std::{collections::BTreeMap, io::Cursor, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::time::timeout;
use yaml_rust2::YamlLoader;

use super::{
    Run,
    client::{Account, Api},
    mqtt::{Topic, UnitConnection},
};

pub(super) struct Device {
    pub uuid: String,
    pub environment: Value,
    topics: String,
}

impl Device {
    pub async fn configure(api: &Api, token: &str, unit: &Value) -> Result<Self> {
        let uuid = Api::field(unit, "uuid")?.to_owned();
        let environment = api.get(&format!("/units/{uuid}/env"), Some(token)).await?;
        let result = Api::expect(
            api.request(Method::GET, &format!("/units/{uuid}/topics"), Some(token)),
            StatusCode::OK,
        )
        .await?;
        Ok(Self {
            uuid,
            environment,
            topics: result.text().await?,
        })
    }

    pub fn token(&self) -> Result<&str> {
        Api::field(&self.environment, "PU_AUTH_TOKEN")
    }

    pub fn topic(&self, direction: &str, name: &str) -> Result<Topic> {
        Topic::decode(&self.topics, direction, name)
            .with_context(|| format!("Read {direction} topic {name}"))
    }

    pub async fn dotenv(api: &Api, token: &str, uuid: &str) -> Result<BTreeMap<String, String>> {
        let response = Api::expect(
            api.request(Method::GET, &format!("/units/{uuid}/env"), Some(token))
                .header("accept", "text/plain"),
            StatusCode::OK,
        )
        .await?;
        Ok(
            dotenvy::from_read_iter(Cursor::new(response.bytes().await?))
                .collect::<Result<_, _>>()?,
        )
    }

    pub async fn asset(token: &str, asset_url: &str) -> Result<Bytes> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut response = client.get(asset_url).bearer_auth(token).send().await?;
        if response.status().is_redirection() {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .context("Missing firmware redirect URL")?
                .to_str()?;
            response = reqwest::get(response.url().join(location)?).await?;
        }
        ensure!(
            response.status() == StatusCode::OK,
            "Release asset download failed with {}",
            response.status()
        );
        Ok(response.bytes().await?)
    }

    pub(super) async fn request_firmware_update(&self, api: &Api, user: &str) -> Result<()> {
        Api::expect(
            api.request(
                Method::POST,
                &format!("/units/{}/firmware/update", self.uuid),
                Some(user),
            ),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Ok(())
    }

    async fn publish(api: &Api, token: &str, topic: &Topic, state: &str) -> Result<()> {
        Api::expect(
            api.request(
                Method::POST,
                &format!("/unit-io/{}/messages", topic.uuid),
                Some(token),
            )
            .json(&json!({"state": state})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn update(
        &self,
        api: &Api,
        connection: &UnitConnection,
        tag_name: &str,
        expected: &str,
    ) -> Result<()> {
        let state = self.topic("output", "state")?;
        let report = json!({
            "pu_tag_version": tag_name,
            "time": {"uptime": 1000, "current_datetime": 1767323045000_i64},
            "memory": {"ram_free": 16384, "ram_size": 32768, "flash_free": 65536, "flash_size": 131072},
            "network": {"ip": "192.0.2.2", "netmask": "255.255.255.0", "gateway": "192.0.2.1"},
            "cpu": {"frequency": 48000000, "cores": 2}
        });
        let payload = Bytes::from(serde_json::to_vec(&report)?);
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Device state was not stored",
            || async {
                connection.publish(&state, payload.clone()).await?;
                api.get(&format!("/units/{}", self.uuid), Some(self.token()?))
                    .await
            },
            |row| {
                row["unit_state"]["pu_tag_version"] == expected
                    && ["time", "memory", "network", "cpu"]
                        .into_iter()
                        .all(|block| row["unit_state"][block] == report[block])
            },
        )
        .await?;
        Ok(())
    }
}

impl Run {
    pub(super) async fn check_device(&self) -> Result<()> {
        let user = self.account('d').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let row = self.unit(&user, &repo, "Public").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let control = device.topic("input", "control")?;
        let schema = self
            .api
            .get(
                &format!("/unit-io/{}/schema", control.uuid),
                Some(&user.token),
            )
            .await?;
        let declaration = YamlLoader::load_from_str(Api::field(&schema, "yaml")?)?;
        let value_type = YamlLoader::load_from_str(Api::field(&schema, "value_type_yaml")?)?;
        ensure!(
            declaration.len() == 1
                && declaration[0]
                    .as_hash()
                    .is_some_and(|topics| topics.len() == 1)
                && declaration[0]["control"]["type"].as_str() == Some("object")
                && declaration[0]["control"]["variants"]["set"]["value"]["type"].as_str()
                    == Some("int"),
            "Expected one named control topic with its nested type"
        );
        ensure!(
            value_type.len() == 1
                && value_type[0]["type"].as_str() == Some("object")
                && value_type[0]["variants"]["set"]["value"]["max"].as_i64() == Some(10),
            "Expected the full control value type with its nested constraint"
        );
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let missing_broker_proof = Api::json(
            self.api
                .request(Method::POST, "/mqtt/auth", None)
                .query(&[("action", "connect")])
                .json(&json!({"token": device.token()?})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            missing_broker_proof == json!({"result": "deny"}),
            "The MQTT connection callback must verify the broker"
        );
        let binary = device.topic("input", "binary_input")?;
        connection.subscribe(&binary).await?;
        let sample = Bytes::from_static(b"\x00\xff\x80\r\n");
        let encoded = STANDARD.encode(&sample);
        let check = format!("/unit-io/{}/messages/validate", binary.uuid);
        Api::expect(
            self.api
                .request(Method::POST, &check, Some(&user.token))
                .json(&json!({"state": encoded})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        if let Ok(message) = timeout(Duration::from_millis(500), connection.received.recv()).await {
            message?;
            anyhow::bail!("State preview published MQTT data");
        }
        let write = format!("/unit-io/{}/state", binary.uuid);
        self.receive_after(
            &mut connection,
            &binary,
            || async {
                Api::json(
                    self.api
                        .request(Method::PATCH, &write, Some(&user.token))
                        .json(&json!({"state": encoded})),
                    StatusCode::OK,
                )
                .await?;
                Ok(())
            },
            |data| data == &sample,
        )
        .await?;
        let read = self
            .api
            .get(&format!("/unit-io/{}", binary.uuid), Some(&user.token))
            .await?;
        ensure!(
            read["state"] == encoded,
            "MQTT input did not persist wire format"
        );
        let transient = Bytes::from_static(b"\x00\xfe");
        let transient_encoded = STANDARD.encode(&transient);
        self.receive_after(
            &mut connection,
            &binary,
            || Device::publish(&self.api, &user.token, &binary, &transient_encoded),
            |data| data == &transient,
        )
        .await?;
        let after = self
            .api
            .get(&format!("/unit-io/{}", binary.uuid), Some(&user.token))
            .await?;
        ensure!(
            after["state"] == encoded,
            "Publishing a signal changed stored state"
        );
        for (topic, state, code) in [
            ("binary_input", "not base64!", "UNIT_IO_STATE_INVALID"),
            ("control", "{", "UNIT_IO_STATE_JSON_INVALID"),
            (
                "control",
                "{\"action\":\"set\",\"value\":11}",
                "UNIT_IO_STATE_INVALID",
            ),
            (
                "control",
                "{\"action\":\"missing\"}",
                "UNIT_IO_STATE_INVALID",
            ),
            ("bounded_counter", "11", "UNIT_IO_STATE_INVALID"),
        ] {
            let input = device.topic("input", topic)?;
            for (method, path) in [
                (
                    Method::POST,
                    format!("/unit-io/{}/messages/validate", input.uuid),
                ),
                (Method::PATCH, format!("/unit-io/{}/state", input.uuid)),
                (Method::POST, format!("/unit-io/{}/messages", input.uuid)),
            ] {
                Api::expect_error(
                    self.api
                        .request(method, &path, Some(&user.token))
                        .json(&json!({"state": state})),
                    StatusCode::UNPROCESSABLE_ENTITY,
                    code,
                )
                .await?;
            }
        }
        let output = device.topic("output", "output_counter")?;
        let domain = Api::field(&device.environment, "PU_DOMAIN")?;
        let foreign = format!("foreign.invalid/{}", binary.uuid);
        let wildcard = format!("{domain}/+");
        for (action, topic, result) in [
            ("subscribe", binary.name.as_str(), "allow"),
            ("publish", output.name.as_str(), "allow"),
            ("publish", binary.name.as_str(), "deny"),
            ("subscribe", output.name.as_str(), "deny"),
            ("subscribe", wildcard.as_str(), "deny"),
            ("publish", foreign.as_str(), "deny"),
        ] {
            let reply = Api::json(
                self.api
                    .request(Method::POST, "/mqtt/auth", None)
                    .query(&[("action", action)])
                    .json(&json!({"token": device.token()?, "topic": topic})),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                reply == json!({"result": result}),
                "Unexpected MQTT authorization for {action}"
            );
        }
        device
            .update(&self.api, &connection, &repo.tag, &repo.tag)
            .await?;
        let state = format!("/units/{}/storage", device.uuid);
        let ciphertext = "dGVzdC12YWx1ZQ==";
        Api::expect(
            self.api
                .request(Method::PUT, &state, Some(device.token()?))
                .json(&json!({"state": ciphertext})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            self.api.get(&state, Some(&user.token)).await? == ciphertext,
            "Ciphertext did not round-trip"
        );
        Api::expect_error(
            self.api.request(Method::GET, &state, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;

        let reset = device.topic("input", "reset")?;
        connection.subscribe(&reset).await?;
        self.receive_after(
            &mut connection,
            &reset,
            || Device::publish(&self.api, &user.token, &reset, r#"{"command":"Reset"}"#),
            |data| {
                serde_json::from_slice::<Value>(data).is_ok_and(|value| value["command"] == "Reset")
            },
        )
        .await?;
        self.check_device_logs(&device, &user, &other, &mut connection)
            .await?;
        connection.disconnect().await?;
        Ok(())
    }

    async fn check_device_logs(
        &self,
        device: &Device,
        user: &Account,
        other: &Account,
        connection: &mut UnitConnection,
    ) -> Result<()> {
        let sync = device.topic("input", "log_sync")?;
        connection.subscribe(&sync).await?;
        let output = device.topic("output", "log")?;
        let topic = self
            .api
            .get(&format!("/unit-io/{}", output.uuid), Some(&user.token))
            .await?;
        let config: Value = serde_json::from_str(Api::field(&topic, "data_pipe_yml")?)?;
        ensure!(
            topic["is_data_pipe_active"] == true,
            "The log DataPipe was not enabled"
        );
        ensure!(
            config["processing_policy"]["policy_type"] == "TimeWindow"
                && config["processing_policy"]["time_window_size"] == 86400
                && config["filters"]["max_rate"] == 0
                && config["filters"]["max_size"] == 0
                && config["filters"]["last_unique_check"] == false,
            "The log DataPipe did not use an unrestricted daily window"
        );
        if !self.feature("pu_ff_datapipe_enable") {
            return Ok(());
        }
        let device_token = device.token()?;
        let logs = ["Debug", "Info", "Warning", "Error", "Critical"].map(|level| {
            json!({
                "text": format!("api-e2e {level} {}", self.id), "level": level,
                "create_datetime": Utc::now().to_rfc3339(),
            })
        });
        let payload = Bytes::from(serde_json::to_vec(&logs)?);
        for _ in 0..2 {
            connection.publish(&output, payload.clone()).await?;
        }
        let request = |token| {
            self.api
                .request(Method::GET, "/unit-logs", Some(token))
                .query(&[("uuid", &device.uuid)])
        };
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Device logs did not reach ClickHouse",
            || Api::json(request(&user.token), StatusCode::OK),
            |page| {
                page["count"] == logs.len() * 2
                    && page["unit_logs"].as_array().is_some_and(|rows| {
                        logs.iter().all(|expected| {
                            rows.iter().any(|row| {
                                row["text"] == expected["text"] && row["level"] == expected["level"]
                            })
                        })
                    })
            },
        )
        .await?;
        Api::expect_error(
            request(&other.token),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let window = self
            .pipe_page(device_token, &output.uuid, "TimeWindow", &[])
            .await
            .context("Read the DataPipe TimeWindow for the device log output")?;
        ensure!(
            window["count"] == 2,
            "Both log batches must be present in DataPipe history"
        );
        let state = device.topic("output", "state")?;
        let state_history = Api::wait(
            Api::EVENT_TIMEOUT,
            "The separate state output has no DataPipe history",
            || self.pipe_page(device_token, &state.uuid, "TimeWindow", &[]),
            |page| page["count"].as_u64().is_some_and(|count| count > 0),
        )
        .await?;
        let command = r#"{"command":"LogSync"}"#;
        let messages = format!("/unit-io/{}/messages", sync.uuid);
        Api::expect_error(
            self.api
                .request(Method::POST, &messages, Some(&other.token))
                .json(&json!({"state": command})),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        Api::expect(
            self.api
                .request(
                    Method::POST,
                    &format!("{messages}/validate"),
                    Some(&user.token),
                )
                .json(&json!({"state": command})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            self.pipe_page(device_token, &output.uuid, "TimeWindow", &[])
                .await?
                == window,
            "A denied or validation-only LogSync changed log history"
        );
        self.receive_after(
            connection,
            &sync,
            || Device::publish(&self.api, &user.token, &sync, command),
            |data| {
                serde_json::from_slice::<Value>(data)
                    .is_ok_and(|value| value["command"] == "LogSync")
            },
        )
        .await?;
        ensure!(
            self.pipe_page(device_token, &output.uuid, "TimeWindow", &[])
                .await?
                == json!({"count": 0, "pipe_data": []}),
            "LogSync must clear log DataPipe history before the MQTT command reaches the device"
        );
        ensure!(
            Api::json(request(&user.token), StatusCode::OK).await?
                == json!({"count": 0, "unit_logs": []}),
            "The Unit log API exposed old messages after LogSync"
        );
        ensure!(
            self.pipe_page(device_token, &state.uuid, "TimeWindow", &[])
                .await?
                == state_history,
            "LogSync changed the separate state output history"
        );

        let device_time = "2024-02-12T19:25:43.123+03:00";
        let replay = [
            json!({"level": "Info", "text": "Replay with no device time"}),
            json!({"level": "Debug", "text": "Replay with device time", "create_datetime": device_time}),
            json!({"level": "Warning", "text": "Replay with invalid device time", "create_datetime": "invalid"}),
            json!({"level": "Error", "text": "Replay with unsynced device clock", "create_datetime": "1970-01-01T00:00:01Z"}),
        ];
        connection
            .publish(&output, Bytes::from(serde_json::to_vec(&replay)?))
            .await?;
        let stored = Api::wait(
            Api::EVENT_TIMEOUT,
            "The replay batch did not reach LogSync DataPipe history",
            || self.pipe_page(device_token, &output.uuid, "TimeWindow", &[]),
            |page| page["count"] == 1,
        )
        .await?;
        let batch = &stored["pipe_data"][0];
        let received = DateTime::parse_from_rfc3339(Api::field(batch, "create_datetime")?)?;
        let entries: Vec<Value> = serde_json::from_str(Api::field(batch, "state")?)?;
        let page = Api::json(request(&user.token), StatusCode::OK).await?;
        let rows = page["unit_logs"]
            .as_array()
            .context("Read replay log rows")?;
        ensure!(
            entries.len() == replay.len()
                && rows.len() == replay.len()
                && page["count"] == replay.len(),
            "Log history must contain only the replayed messages"
        );
        let expected_times = [
            received,
            DateTime::parse_from_rfc3339(device_time)?,
            received + TimeDelta::seconds(2),
            received + TimeDelta::seconds(3),
        ];
        let descending_positions = [2, 3, 1, 0];
        for (index, expected) in replay.iter().enumerate() {
            for entry in [&entries[index], &rows[descending_positions[index]]] {
                let recorded = Api::field(entry, "create_datetime")?;
                ensure!(
                    entry["text"] == expected["text"]
                        && entry["level"] == expected["level"]
                        && recorded.ends_with('Z')
                        && DateTime::parse_from_rfc3339(recorded)?.timestamp_millis()
                            == expected_times[index].timestamp_millis(),
                    "Unexpected timestamp or order for replay entry {index}: {entry}"
                );
            }
        }
        let export = Api::expect(
            self.api.request(
                Method::GET,
                &format!("/unit-logs/{}/export", device.uuid),
                Some(device_token),
            ),
            StatusCode::OK,
        )
        .await?
        .text()
        .await?;
        ensure!(
            replay.iter().all(|entry| entry["text"]
                .as_str()
                .is_some_and(|message| export.contains(message)))
                && !logs.iter().any(|entry| entry["text"]
                    .as_str()
                    .is_some_and(|message| export.contains(message))),
            "Log export must contain only the replayed messages"
        );
        Ok(())
    }

    pub(super) async fn receive_after<F, Fut>(
        &self,
        connection: &mut UnitConnection,
        topic: &Topic,
        trigger: F,
        accept: impl Fn(&Bytes) -> bool,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        trigger().await?;
        connection.expect_message(topic, accept).await?;
        Ok(())
    }
}
