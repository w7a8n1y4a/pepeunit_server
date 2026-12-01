use std::{
    collections::BTreeMap,
    io::{Cursor, Read},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{TimeDelta, Timelike, Utc};
use flate2::read::ZlibDecoder;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout};
use uuid::Uuid;

use super::{
    Run,
    client::{Account, Api},
    mqtt::{Topic, UnitConnection},
};

pub(super) const PREVIOUS_FIRMWARE: &str = "33f1f77f31a60d108611608deb8b51f448f66aa4";

pub(super) struct Device {
    pub uuid: String,
    pub environment: Value,
    topics: String,
}

impl Device {
    pub async fn configure(api: &Api, token: &str, unit: &Value) -> Result<Self> {
        let uuid = Api::field(unit, "uuid")?.to_owned();
        let environment = api.get(&format!("/units/env/{uuid}"), Some(token)).await?;
        let result = Api::expect(
            api.request(
                Method::GET,
                &format!("/units/io_topics/{uuid}"),
                Some(token),
            ),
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

    pub async fn install(
        api: &Api,
        owner: &str,
        uuid: &str,
        format: &str,
    ) -> Result<BTreeMap<String, String>> {
        let archive = Api::expect(
            api.request(
                Method::GET,
                &format!("/units/firmware/{format}/{uuid}"),
                Some(owner),
            ),
            StatusCode::OK,
        )
        .await?
        .bytes()
        .await?;
        let mut manifest = false;
        let mut environment = Vec::new();
        if format == "zip" {
            let mut zip = zip::ZipArchive::new(Cursor::new(archive))?;
            for index in 0..zip.len() {
                let mut file = zip.by_index(index)?;
                let name = file
                    .enclosed_name()
                    .and_then(|path| path.file_name().map(|name| name.to_os_string()));
                match name.as_deref().and_then(|name| name.to_str()) {
                    Some("unit.yml") => manifest = true,
                    Some(".env") => {
                        file.read_to_end(&mut environment)?;
                    }
                    _ => {}
                }
            }
        } else {
            let source = Cursor::new(archive);
            let reader: Box<dyn Read> = if format == "tgz" {
                Box::new(ZlibDecoder::new(source))
            } else {
                Box::new(source)
            };
            let mut tar = tar::Archive::new(reader);
            for entry in tar.entries()? {
                let mut file = entry?;
                match file.path()?.file_name().and_then(|name| name.to_str()) {
                    Some("unit.yml") => manifest = true,
                    Some(".env") => {
                        file.read_to_end(&mut environment)?;
                    }
                    _ => {}
                }
            }
        }
        ensure!(
            manifest && !environment.is_empty(),
            "Firmware archive is missing unit.yml or .env"
        );
        Ok(dotenvy::from_read_iter(Cursor::new(environment)).collect::<Result<_, _>>()?)
    }

    pub(super) async fn command(&self, api: &Api, user: &str, command: &str) -> Result<()> {
        Api::expect(
            api.request(
                Method::POST,
                &format!("/units/send_command_to_input_base_topic/{}", self.uuid),
                Some(user),
            )
            .query(&[("command", command)]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Ok(())
    }

    async fn update(
        &self,
        api: &Api,
        connection: &UnitConnection,
        device_commit: &str,
        expected: &str,
    ) -> Result<()> {
        let state = self.topic("output", "state")?;
        let payload = Bytes::from(serde_json::to_vec(
            &json!({"pu_commit_version": device_commit, "millis": 1000}),
        )?);
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Device state was not stored",
            || async {
                connection.publish(&state, payload.clone()).await?;
                api.get(&format!("/units/{}", self.uuid), Some(self.token()?))
                    .await
            },
            |row| row["current_commit_version"] == expected,
        )
        .await?;
        Ok(())
    }
}

impl Run {
    pub(super) async fn check_units(&self) -> Result<()> {
        let user = self.account('u').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let name = self.name('x');
        let body = Self::unit_body(&repo, &name, "Public");
        let row = self.create("/units", &user.token, &body).await?;
        let uuid = Api::field(&row, "uuid")?;
        let path = format!("/units/{uuid}");
        ensure!(
            row["creator_uuid"] == user.uuid && row["repo_uuid"] == repo.uuid,
            "Unit references wrong resources"
        );
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_NAME_NOT_UNIQUE",
        )
        .await?;
        let duplicate_name = self.create("/units", &other.token, &body).await?;
        ensure!(
            duplicate_name["uuid"] != uuid,
            "Unit names must be unique per creator"
        );
        ensure!(
            self.api.get(&path, None).await?["name"] == name,
            "Public unit cannot be read"
        );
        for token in [&other.token, &self.owner] {
            Api::expect_error(
                self.api
                    .request(Method::PATCH, &path, Some(token))
                    .json(&json!({"name": self.name('v')})),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
            Api::expect_error(
                self.api.request(Method::DELETE, &path, Some(token)),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
        }
        for (updates, code) in [
            (json!({"name": "bad unit"}), "UNIT_NAME_INVALID"),
            (
                json!({"target_commit": ""}),
                "UNIT_MANUAL_UPDATE_BRANCH_COMMIT",
            ),
        ] {
            let mut invalid = body.clone();
            invalid
                .as_object_mut()
                .context("Unit request")?
                .extend(updates.as_object().context("Invalid fixture")?.clone());
            Api::expect_error(
                self.api
                    .request(Method::POST, "/units", Some(&user.token))
                    .json(&invalid),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        for archive in ["tgz", "tar", "zip"] {
            let installed = Device::install(&self.api, &user.token, uuid, archive).await?;
            ensure!(
                installed.get("PU_COMMIT_VERSION") == Some(&repo.commit)
                    && installed
                        .get("PU_AUTH_TOKEN")
                        .is_some_and(|value| !value.is_empty()),
                "Invalid archived firmware environment"
            );
        }
        for (parameter, code) in [
            ("wbits", "UNIT_WBITS_INVALID"),
            ("level", "UNIT_LEVEL_INVALID"),
        ] {
            Api::expect_error(
                self.api
                    .request(
                        Method::GET,
                        &format!("/units/firmware/tgz/{uuid}"),
                        Some(&user.token),
                    )
                    .query(&[(parameter, 99)]),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        let env_path = format!("/units/env/{uuid}");
        let original = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            original["TEST_PROFILE"] == json!({"label": "station", "limits": [0, 100]}),
            "Manifest defaults are missing"
        );
        Api::expect_error(
            self.api.request(Method::GET, &env_path, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let profile = json!({"label": "a\"'\\\nβ", "limits": [2, 5]});
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": json!({"TEST_PROFILE": profile}).to_string()})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            self.api.get(&env_path, Some(&user.token)).await?["TEST_PROFILE"] == profile,
            "The unit environment did not round-trip"
        );
        Ok(())
    }

    pub(super) async fn check_permissions(&self) -> Result<()> {
        let user = self.account('p').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let row = self.unit(&user, &repo, "Private").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let output = device.topic("output", "output_counter")?;
        for (id, resource, list) in [
            (device.uuid.as_str(), "Unit", "/units"),
            (output.uuid.as_str(), "UnitIO", "/unit_ios"),
        ] {
            let endpoint = format!("{list}/{id}");
            let grant_path = "/permission";
            let body = json!({"resource_type": resource, "resource_uuid": id, "agent_type": "User", "agent_uuid": other.uuid});
            ensure!(
                self.api.get(&endpoint, Some(device.token()?)).await?["uuid"] == id,
                "Unit could not read its own resource"
            );
            for token in [&other.token, &self.owner] {
                Api::expect_error(
                    self.api.request(Method::GET, &endpoint, Some(token)),
                    StatusCode::FORBIDDEN,
                    "ACCESS_PRIVATE_VISIBILITY",
                )
                .await?;
                Api::expect_error(
                    self.api
                        .request(Method::POST, grant_path, Some(token))
                        .json(&body),
                    StatusCode::FORBIDDEN,
                    "ACCESS_NOT_CREATOR",
                )
                .await?;
            }
            for (field, value, code) in [
                ("agent_type", "UnitIO", "PERMISSION_AGENT_TYPE_INVALID"),
                ("resource_type", "User", "PERMISSION_RESOURCE_TYPE_INVALID"),
                ("agent_uuid", user.uuid.as_str(), "PERMISSION_EXISTS"),
            ] {
                let mut invalid = body.clone();
                invalid[field] = json!(value);
                Api::expect_error(
                    self.api
                        .request(Method::POST, grant_path, Some(&user.token))
                        .json(&invalid),
                    StatusCode::UNPROCESSABLE_ENTITY,
                    code,
                )
                .await?;
            }
            let permission = Api::json(
                self.api
                    .request(Method::POST, grant_path, Some(&user.token))
                    .json(&body),
                StatusCode::CREATED,
            )
            .await?;
            ensure!(
                permission["agent_uuid"] == other.uuid && permission["resource_uuid"] == id,
                "Wrong permission granted"
            );
            Api::expect_error(
                self.api
                    .request(Method::POST, grant_path, Some(&user.token))
                    .json(&body),
                StatusCode::UNPROCESSABLE_ENTITY,
                "PERMISSION_EXISTS",
            )
            .await?;
            let listing = Api::json(
                self.api
                    .request(
                        Method::GET,
                        "/permission/get_resource_agents",
                        Some(&user.token),
                    )
                    .query(&[
                        ("resource_type", resource),
                        ("resource_uuid", id),
                        ("limit", "0"),
                    ]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                listing == json!({"count": 1, "permissions": []}),
                "Permission count must be calculated before pagination"
            );
            ensure!(
                self.api.get(&endpoint, Some(&other.token)).await?["uuid"] == id,
                "Grant did not allow reading"
            );
            let delete = format!("{grant_path}/{}", Api::field(&permission, "uuid")?);
            Api::expect(
                self.api
                    .request(Method::DELETE, &delete, Some(&other.token))
                    .query(&[("agent_uuid", other.uuid.as_str()), ("resource_uuid", id)]),
                StatusCode::NO_CONTENT,
            )
            .await?;
            Api::expect_error(
                self.api.request(Method::GET, &endpoint, Some(&other.token)),
                StatusCode::FORBIDDEN,
                "ACCESS_PRIVATE_VISIBILITY",
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn check_device(&self) -> Result<()> {
        let user = self.account('d').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let row = self.unit(&user, &repo, "Public").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let binary = device.topic("input", "binary_input")?;
        connection.subscribe(&binary).await?;
        let sample = Bytes::from_static(b"\x00\xff\x80\r\n");
        let encoded = STANDARD.encode(&sample);
        let check = format!("/unit_ios/check_input_state/{}", binary.uuid);
        Api::expect(
            self.api
                .request(Method::POST, &check, Some(&user.token))
                .json(&json!({"state": encoded})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            timeout(Duration::from_millis(500), connection.received.recv())
                .await
                .is_err(),
            "State preview published MQTT data"
        );
        let write = format!("/unit_ios/set_state_input/{}", binary.uuid);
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
            .get(&format!("/unit_ios/{}", binary.uuid), Some(&user.token))
            .await?;
        ensure!(
            read["state"] == encoded,
            "MQTT input did not persist wire format"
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
            for (method, endpoint) in [
                (Method::POST, "check_input_state"),
                (Method::PATCH, "set_state_input"),
            ] {
                Api::expect_error(
                    self.api
                        .request(
                            method,
                            &format!("/unit_ios/{endpoint}/{}", input.uuid),
                            Some(&user.token),
                        )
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
                    .request(Method::POST, "/units/auth", None)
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
            .update(&self.api, &connection, &repo.commit, &repo.commit)
            .await?;
        let state = format!("/units/get_state_storage/{}", device.uuid);
        let write = format!("/units/set_state_storage/{}", device.uuid);
        let ciphertext = "dGVzdC12YWx1ZQ==";
        Api::expect(
            self.api
                .request(Method::POST, &write, Some(device.token()?))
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
            || device.command(&self.api, &user.token, "Reset"),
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
        self.receive_after(
            connection,
            &sync,
            || device.command(&self.api, &user.token, "LogSync"),
            |data| {
                serde_json::from_slice::<Value>(data)
                    .is_ok_and(|value| value["command"] == "LogSync")
            },
        )
        .await?;
        let logs = ["Debug", "Info", "Warning", "Error", "Critical"].map(|level| {
            json!({
                "text": format!("api-e2e {level} {}", self.id), "level": level,
                "create_datetime": Utc::now().to_rfc3339(),
            })
        });
        let output = device.topic("output", "log")?;
        connection
            .publish(&output, Bytes::from(serde_json::to_vec(&logs)?))
            .await?;
        let request = |token| {
            self.api
                .request(Method::GET, "/units/log_list/", Some(token))
                .query(&[("uuid", &device.uuid)])
        };
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Device logs did not reach ClickHouse",
            || Api::json(request(&user.token), StatusCode::OK),
            |page| {
                page["unit_logs"].as_array().is_some_and(|rows| {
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
        let export = Api::expect(
            self.api.request(
                Method::GET,
                &format!("/units/logs/{}", device.uuid),
                Some(device.token()?),
            ),
            StatusCode::OK,
        )
        .await?
        .text()
        .await?;
        ensure!(
            logs.iter().all(|entry| entry["text"]
                .as_str()
                .is_some_and(|message| export.contains(message))),
            "Log export lost device messages"
        );
        Ok(())
    }

    pub(super) async fn check_data_pipe(&self) -> Result<()> {
        let user = self.account('p').await?;
        let repo = self.universal(&user.token).await?;
        let unit = self.unit(&user, &repo, "Public").await?;
        let device = Device::configure(&self.api, &user.token, &unit).await?;
        let connection = UnitConnection::connect(&device.environment).await?;
        for (policy, name, config, message, stored, kind) in [
            (
                "NRecords",
                "output_counter",
                include_bytes!("data/datapipe/data_pipe_n_records.yaml").as_slice(),
                b"100".as_slice(),
                "70.000",
                "Number",
            ),
            (
                "TimeWindow",
                "text_output",
                include_bytes!("data/datapipe/data_pipe_time_window.yaml").as_slice(),
                br#""live-green""#.as_slice(),
                "\"live-green\"",
                "Text",
            ),
            (
                "Aggregation",
                "output_counter",
                include_bytes!("data/datapipe/data_pipe_mqtt_aggregation.yaml").as_slice(),
                b"123".as_slice(),
                "61.5",
                "Number",
            ),
        ] {
            let output = device.topic("output", name)?;
            Self::configure_pipe(&self.api, &user.token, &output.uuid, config.to_vec()).await?;
            let page = Api::wait(
                Duration::from_secs(95),
                &format!("MQTT data did not reach the DataPipe {policy} storage"),
                || async {
                    connection
                        .publish(&output, Bytes::from_static(message))
                        .await?;
                    self.pipe_page(device.token()?, &output.uuid, policy, &[])
                        .await
                },
                |page| {
                    page["pipe_data"].as_array().is_some_and(|rows| {
                        rows.iter().any(|row| {
                            row["unit_io_uuid"] == output.uuid
                                && if policy == "Aggregation" {
                                    row["state"].as_f64() == Some(61.5)
                                        || row["state"]
                                            .as_str()
                                            .is_some_and(|state| state.parse::<f64>() == Ok(61.5))
                                } else {
                                    row["state"] == stored && row["state_type"] == kind
                                }
                        })
                    })
                },
            )
            .await?;
            ensure!(
                page["count"].as_u64().is_some_and(|count| count > 0),
                "DataPipe count is invalid"
            );
        }
        connection.disconnect().await?;
        Ok(())
    }

    pub(super) async fn check_last_value(&self) -> Result<()> {
        let user = self.account('l').await?;
        let repo = self.universal(&user.token).await?;
        let row = self.unit(&user, &repo, "Private").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let output = device.topic("output", "text_output")?;
        Self::configure_pipe(
            &self.api,
            &user.token,
            &output.uuid,
            include_bytes!("data/datapipe/data_pipe_last_value.yaml").to_vec(),
        )
        .await?;
        let connection = UnitConnection::connect(&device.environment).await?;
        let path = format!("/unit_ios/{}", output.uuid);
        let read = || self.api.get(&path, Some(&user.token));
        let ready = json!(format!("ready-{}", self.id)).to_string();
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The MessageProcessor did not load the LastValue configuration",
            || async {
                connection
                    .publish(&output, Bytes::copy_from_slice(ready.as_bytes()))
                    .await?;
                read().await
            },
            |row| row["state"] == ready,
        )
        .await?;

        for label in ["first", "second"] {
            let expected = json!(format!("{label}-{}", self.id)).to_string();
            connection
                .publish(&output, Bytes::copy_from_slice(expected.as_bytes()))
                .await?;
            Api::wait(
                Api::EVENT_TIMEOUT,
                "A single MQTT publication did not update LastValue",
                read,
                |row| row["uuid"] == output.uuid && row["state"] == expected,
            )
            .await?;
        }
        connection.disconnect().await
    }

    pub(super) async fn configure_pipe(
        api: &Api,
        token: &str,
        uuid: &str,
        config: Vec<u8>,
    ) -> Result<()> {
        Api::json(
            api.request(Method::PATCH, &format!("/unit_ios/{uuid}"), Some(token))
                .json(&json!({"is_data_pipe_active": true})),
            StatusCode::OK,
        )
        .await?;
        Api::expect(
            api.upload(
                "/unit_ios/set_data_pipe_config",
                Some(token),
                "data",
                "config.yml",
                config,
            )
            .query(&[("uuid", uuid)]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn pipe_page(
        &self,
        token: &str,
        uuid: &str,
        policy: &str,
        filters: &[(&str, &str)],
    ) -> Result<Value> {
        Api::json(
            self.api
                .request(Method::GET, "/unit_ios/get_data_pipe_data/", Some(token))
                .query(&[("uuid", uuid), ("type", policy)])
                .query(filters),
            StatusCode::OK,
        )
        .await
    }

    pub(super) async fn check_csv(&self) -> Result<()> {
        let user = self.account('p').await?;
        let other = self.account('o').await?;
        for (config, valid) in [
            (
                include_bytes!("data/datapipe/data_pipe_alerts.yaml").as_slice(),
                true,
            ),
            (
                include_bytes!("data/datapipe/data_pipe_alerts_text.yaml").as_slice(),
                true,
            ),
            (
                include_bytes!("data/datapipe/data_pipe_alerts_any.yaml").as_slice(),
                true,
            ),
            (
                include_bytes!("data/datapipe/data_pipe_bad.yaml").as_slice(),
                false,
            ),
            (
                include_bytes!("data/datapipe/data_pipe_alerts_bad.yaml").as_slice(),
                false,
            ),
            (
                include_bytes!("data/datapipe/data_pipe_alerts_mismatch.yaml").as_slice(),
                false,
            ),
        ] {
            let page = Api::json(
                self.api.upload(
                    "/unit_ios/check_data_pipe_config",
                    Some(&user.token),
                    "data",
                    "config.yml",
                    config.to_vec(),
                ),
                StatusCode::OK,
            )
            .await?;
            let errors = page
                .as_array()
                .context("Missing DataPipe validation results")?;
            ensure!(
                errors.is_empty() == valid
                    && errors.iter().all(|error| error["stage"].is_string()
                        && error["message"].is_string()
                        && error["error_code"].is_number()),
                "Invalid DataPipe configuration result"
            );
        }
        let repo = self.universal(&user.token).await?;
        let unit = self.unit(&user, &repo, "Public").await?;
        let device = Device::configure(&self.api, &user.token, &unit).await?;
        for (policy, name, config) in [
            (
                "Aggregation",
                "output_counter",
                include_bytes!("data/datapipe/data_pipe_aggregation.yaml").as_slice(),
            ),
            (
                "NRecords",
                "output_counter",
                include_bytes!("data/datapipe/data_pipe_n_records.yaml").as_slice(),
            ),
            (
                "TimeWindow",
                "text_output",
                include_bytes!("data/datapipe/data_pipe_time_window.yaml").as_slice(),
            ),
        ] {
            let topic = device.topic("output", name)?;
            let uuid = &topic.uuid;
            Self::configure_pipe(&self.api, &user.token, uuid, config.to_vec()).await?;
            let now = Utc::now()
                .naive_utc()
                .with_second(0)
                .context("Use minute boundaries for CSV sample windows")?;
            let mut csv = csv::Writer::from_writer(Vec::new());
            let aggregate = policy == "Aggregation";
            let mut headers = vec!["state", "create_datetime"];
            if aggregate {
                headers.extend(["start_window_datetime", "end_window_datetime"]);
            }
            csv.write_record(headers)?;
            let samples = if policy == "TimeWindow" {
                ["\"green\"", "\"blue\""]
            } else {
                ["4", "6"]
            };
            for (value, delta) in samples.into_iter().zip([2, 1]) {
                let time = now - TimeDelta::minutes(delta);
                let mut record = vec![
                    value.to_owned(),
                    time.format("%Y-%m-%dT%H:%M:%S").to_string(),
                ];
                if aggregate {
                    record.extend([
                        (time - TimeDelta::minutes(1))
                            .format("%Y-%m-%dT%H:%M:%S")
                            .to_string(),
                        record[1].clone(),
                    ]);
                }
                csv.write_record(record)?;
            }
            Api::expect(
                self.api
                    .upload(
                        "/unit_ios/set_data_pipe_data_csv",
                        Some(&user.token),
                        "data",
                        "records.csv",
                        csv.into_inner()?,
                    )
                    .query(&[("uuid", uuid)]),
                StatusCode::NO_CONTENT,
            )
            .await?;
            let page = self.pipe_page(device.token()?, uuid, policy, &[]).await?;
            let data = page["pipe_data"]
                .as_array()
                .context("Missing DataPipe records")?;
            ensure!(
                page["count"] == 2
                    && data.len() == 2
                    && data.iter().all(|row| row["unit_io_uuid"] == *uuid),
                "CSV import did not persist two samples"
            );
            let later = self
                .pipe_page(
                    &user.token,
                    uuid,
                    policy,
                    &[("limit", "1"), ("offset", "1")],
                )
                .await?;
            ensure!(
                later == json!({"count": 2, "pipe_data": [data[1]]}),
                "DataPipe pagination returned the wrong sample"
            );
            let query = self
                .api
                .request(
                    Method::GET,
                    "/unit_ios/get_data_pipe_data/",
                    Some(&other.token),
                )
                .query(&[("uuid", uuid.as_str()), ("type", policy)]);
            Api::expect_error(query, StatusCode::FORBIDDEN, "ACCESS_NOT_CREATOR").await?;
            let export = Api::expect(
                self.api.request(
                    Method::GET,
                    &format!("/unit_ios/get_data_pipe_data_csv/{uuid}"),
                    Some(device.token()?),
                ),
                StatusCode::OK,
            )
            .await?
            .bytes()
            .await?;
            let mut archive = zip::ZipArchive::new(Cursor::new(export))?;
            ensure!(
                archive.len() == 1
                    && csv::Reader::from_reader(archive.by_index(0)?)
                        .records()
                        .collect::<Result<Vec<_>, _>>()?
                        .len()
                        == 2,
                "CSV export has the wrong number of records"
            );
            Api::expect(
                self.api.request(
                    Method::DELETE,
                    &format!("/unit_ios/delete_data_pipe_data/{uuid}"),
                    Some(&user.token),
                ),
                StatusCode::NO_CONTENT,
            )
            .await?;
            Api::wait(
                Api::EVENT_TIMEOUT,
                "DataPipe rows were not purged",
                || self.pipe_page(&user.token, uuid, policy, &[]),
                |row| row["count"] == 0,
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn check_links(&self) -> Result<()> {
        let user = self.account('l').await?;
        let repo = self.universal(&user.token).await?;
        let public = self.unit(&user, &repo, "Public").await?;
        let private = self.unit(&user, &repo, "Private").await?;
        let source = Device::configure(&self.api, &user.token, &public).await?;
        let target = Device::configure(&self.api, &user.token, &private).await?;
        let direct = target.topic("input", "bounded_counter")?;
        let route = source.topic("output", "variable_counter")?;
        let bad = source.topic("output", "text_output")?;
        let pair = json!({"output_uuid": route.uuid, "input_uuid": direct.uuid});
        let incorrect = json!({"output_uuid": bad.uuid, "input_uuid": direct.uuid});
        let preview = "/unit_ios/check_link_compatibility";
        let check = |data: &Value| {
            self.api
                .request(Method::POST, preview, Some(&user.token))
                .json(data)
        };
        let result = Api::json(check(&pair), StatusCode::OK).await?;
        ensure!(
            result["depends_on_value"] == true && result["issue"].is_null(),
            "Expected runtime link validation"
        );
        let result = Api::json(check(&incorrect), StatusCode::OK).await?;
        ensure!(
            result["compatible"] == false && result["issue"] == "type",
            "Incompatible link type was not rejected"
        );
        let create = |data: &Value| {
            self.api
                .request(Method::POST, "/unit_ios/create_link", Some(&user.token))
                .json(data)
        };
        Api::expect_error(
            create(&incorrect),
            StatusCode::UNPROCESSABLE_ENTITY,
            "LINK_INCOMPATIBLE",
        )
        .await?;
        Api::json(create(&pair), StatusCode::CREATED).await?;
        Api::expect_error(
            create(&pair),
            StatusCode::UNPROCESSABLE_ENTITY,
            "LINK_EXISTS",
        )
        .await?;

        let publish = source.topic("output", "temperature_celsius")?;
        let from = UnitConnection::connect(&source.environment).await?;
        let mut to = UnitConnection::connect(&target.environment).await?;
        let input = target.topic("input", "temperature_kelvin")?;
        Api::json(
            create(&json!({"output_uuid": publish.uuid, "input_uuid": input.uuid})),
            StatusCode::CREATED,
        )
        .await?;
        to.subscribe(&input).await?;
        wait_for_route(
            &from,
            &publish,
            &mut to,
            &input,
            Bytes::from_static(br#"{"readings":[2]}"#),
            |message| {
                serde_json::from_slice::<Value>(message)
                    .is_ok_and(|value| value["readings"] == json!([275.15]))
            },
        )
        .await?;
        self.receive_after(
            &mut to,
            &input,
            || from.publish(&publish, Bytes::from_static(br#"{"readings":[0,25.5]}"#)),
            |data| {
                serde_json::from_slice::<Value>(data)
                    .is_ok_and(|message| message["readings"] == json!([273.15, 298.65]))
            },
        )
        .await?;
        to.disconnect().await?;
        from.disconnect().await?;
        Ok(())
    }

    pub(super) async fn check_link_chain(&self) -> Result<()> {
        let user = self.account('l').await?;
        let repo = self.universal(&user.token).await?;
        let source = Device::configure(
            &self.api,
            &user.token,
            &self.unit(&user, &repo, "Private").await?,
        )
        .await?;
        let relay = Device::configure(
            &self.api,
            &user.token,
            &self.unit(&user, &repo, "Private").await?,
        )
        .await?;
        let sink = Device::configure(
            &self.api,
            &user.token,
            &self.unit(&user, &repo, "Private").await?,
        )
        .await?;
        let source_out = source.topic("output", "binary_output")?;
        let source_in = source.topic("input", "binary_input")?;
        let relay_in = relay.topic("input", "binary_input")?;
        let relay_out = relay.topic("output", "binary_output")?;
        let sink_in = sink.topic("input", "binary_input")?;
        let create = |output: &Topic, input: &Topic| {
            self.api
                .request(Method::POST, "/unit_ios/create_link", Some(&user.token))
                .json(&json!({"output_uuid": output.uuid, "input_uuid": input.uuid}))
        };
        Api::json(create(&source_out, &relay_in), StatusCode::CREATED).await?;
        Api::json(create(&relay_out, &sink_in), StatusCode::CREATED).await?;

        let mut from = UnitConnection::connect(&source.environment).await?;
        let mut middle = UnitConnection::connect(&relay.environment).await?;
        let mut to = UnitConnection::connect(&sink.environment).await?;
        from.subscribe(&source_in).await?;
        middle.subscribe(&relay_in).await?;
        to.subscribe(&sink_in).await?;
        let probe = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
        wait_for_route(
            &from,
            &source_out,
            &mut middle,
            &relay_in,
            probe.clone(),
            |data| data == &probe,
        )
        .await?;
        wait_for_route(
            &middle,
            &relay_out,
            &mut to,
            &sink_in,
            probe.clone(),
            |data| data == &probe,
        )
        .await?;

        let expected = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
        from.publish(&source_out, expected.clone()).await?;
        let received = middle
            .expect_message(&relay_in, |data| data == &expected)
            .await?;
        middle.publish(&relay_out, received).await?;
        to.expect_message(&sink_in, |data| data == &expected)
            .await?;

        Api::expect(
            self.api
                .request(Method::DELETE, "/unit_ios/delete_link", Some(&user.token))
                .query(&[
                    ("output_uuid", &relay_out.uuid),
                    ("input_uuid", &sink_in.uuid),
                ]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Api::json(create(&relay_out, &source_in), StatusCode::CREATED).await?;
        wait_for_route(
            &middle,
            &relay_out,
            &mut from,
            &source_in,
            probe.clone(),
            |data| data == &probe,
        )
        .await?;

        let after_delete = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
        from.publish(&source_out, after_delete.clone()).await?;
        let received = middle
            .expect_message(&relay_in, |data| data == &after_delete)
            .await?;
        middle.publish(&relay_out, received).await?;
        from.expect_message(&source_in, |data| data == &after_delete)
            .await?;
        ensure!(
            to.receive_matching(&sink_in, Duration::from_secs(1), |data| data
                == &after_delete)
                .await?
                .is_none(),
            "The MessageProcessor routed a publication through the deleted link"
        );
        tokio::try_join!(from.disconnect(), middle.disconnect(), to.disconnect())?;
        Ok(())
    }

    pub(super) async fn check_fleet(&self) -> Result<()> {
        const PRIOR: &str = PREVIOUS_FIRMWARE;
        let user = self.account('f').await?;
        let admin = self.admin().await?;
        let mut repo = self.universal(&user.token).await?;
        repo.commit = PRIOR.into();
        let mut devices = Vec::new();
        for only_tags in [false, true] {
            let row = self.unit(&user, &repo, "Private").await?;
            let device = Device::configure(&self.api, &user.token, &row).await?;
            let path = format!("/units/{}", device.uuid);
            let installed = Device::install(&self.api, &user.token, &device.uuid, "tgz").await?;
            ensure!(
                installed
                    .get("PU_COMMIT_VERSION")
                    .is_some_and(|commit| commit == PRIOR),
                "The fleet fixture did not install the previous commit"
            );
            Api::json(
                self.api
                    .request(Method::PATCH, &path, Some(&user.token))
                    .json(&json!({
                        "is_auto_update_unit": true, "is_only_tag_update": only_tags,
                    })),
                StatusCode::OK,
            )
            .await?;
            let version = self
                .api
                .get(
                    &format!("/units/get_selected_version/{}", device.uuid),
                    Some(&user.token),
                )
                .await?;
            let commit = Api::field(&version, "commit")?.to_owned();
            ensure!(
                commit != PRIOR && (!only_tags || version["tag"].is_string()),
                "Fleet selected an invalid firmware version"
            );
            let connection = UnitConnection::connect(&device.environment).await?;
            let update = device.topic("input", "update")?;
            connection.subscribe(&update).await?;
            device.update(&self.api, &connection, PRIOR, PRIOR).await?;
            devices.push((device, connection, update, commit));
        }
        Api::expect(
            self.api
                .request(Method::POST, "/units/bulk_update", Some(&admin.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        for (device, mut connection, update, commit) in devices {
            self.receive_after(
                &mut connection,
                &update,
                || async { Ok(()) },
                |payload| {
                    serde_json::from_slice::<Value>(payload)
                        .is_ok_and(|message| message["pu_commit_version"] == commit)
                },
            )
            .await?;
            let installed = Device::install(&self.api, &user.token, &device.uuid, "tgz").await?;
            ensure!(
                installed.get("PU_COMMIT_VERSION") == Some(&commit),
                "Fleet firmware archive contains the wrong commit"
            );
            device
                .update(&self.api, &connection, &commit, &commit)
                .await?;
            connection.disconnect().await?;
        }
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

async fn wait_for_route(
    source: &UnitConnection,
    output: &Topic,
    sink: &mut UnitConnection,
    input: &Topic,
    probe: Bytes,
    accept: impl Fn(&Bytes) -> bool,
) -> Result<()> {
    let deadline = Instant::now() + Api::EVENT_TIMEOUT;
    loop {
        source.publish(output, probe.clone()).await?;
        if sink
            .receive_matching(input, Duration::from_millis(500), &accept)
            .await?
            .is_some()
        {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "MQTT route to {} did not become ready",
            input.name
        );
    }
}

impl Run {
    pub(super) async fn check_compiled_firmware(&self) -> Result<super::Outcome> {
        let raw = std::env::var("PU_TEST_API_E2E_COMPILED_REPO_JSON").unwrap_or_default();
        if raw.trim().is_empty() {
            return Ok(super::Outcome::Skipped(
                "compiled firmware fixture is not configured",
            ));
        }
        let spec: Value = serde_json::from_str(&raw).context("Read compiled firmware fixture")?;
        let spec: Value = match spec.as_str() {
            Some(encoded) => {
                serde_json::from_str(encoded).context("Read compiled firmware fixture")?
            }
            None => spec,
        };
        let user = self.account('c').await?;
        let mut repo = self
            .repo(
                &user.token,
                Api::field(&spec, "url")?,
                Api::field(&spec, "git_platform")?,
                None,
            )
            .await?;
        repo.commit = Api::field(&spec, "tagged_commit")?.to_owned();
        repo.branch = Api::field(&spec, "branch")?.to_owned();
        let tag = Api::field(&spec, "tag")?;
        let platform = Api::field(&spec, "firmware_platform")?;
        let asset = Api::field(&spec, "asset_url")?;
        let platforms = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repo/available_platforms/{}", repo.uuid),
                    Some(&user.token),
                )
                .query(&[("branch", repo.branch.as_str()), ("target_tag", tag)]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            platforms
                .as_array()
                .is_some_and(|values| values.contains(&json!({"name": platform, "link": asset}))),
            "Compiled release is missing its platform asset"
        );

        let mut body = Self::unit_body(&repo, &self.name('c'), "Private");
        body["target_firmware_platform"] = json!("missing-platform");
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_PLATFORM_NOT_FOUND",
        )
        .await?;
        body["target_firmware_platform"] = json!(platform);
        body["target_commit"] = spec["untagged_commit"].clone();
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_COMMIT_WITHOUT_TAG",
        )
        .await?;
        body["target_commit"] = json!(repo.commit);
        let unit = self.create("/units", &user.token, &body).await?;
        ensure!(
            unit["is_compilable_unit"] == true && unit["target_firmware_platform"] == platform,
            "Compiled unit stored the wrong platform"
        );
        let uuid = Api::field(&unit, "uuid")?;
        let zip_path = format!("/units/firmware/zip/{uuid}");
        Api::expect_error(
            self.api.request(Method::GET, &zip_path, Some(&user.token)),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_ENV_UNRESOLVED",
        )
        .await?;
        let required = spec["required_env"]
            .as_object()
            .context("Missing required_env in compiled fixture")?;
        Api::expect(
            self.api
                .request(
                    Method::PATCH,
                    &format!("/units/env/{uuid}"),
                    Some(&user.token),
                )
                .json(&json!({"env_json_string": serde_json::to_string(required)?})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let archive = Api::expect(
            self.api.request(Method::GET, &zip_path, Some(&user.token)),
            StatusCode::OK,
        )
        .await?
        .bytes()
        .await?;
        let mut archive = zip::ZipArchive::new(Cursor::new(archive))?;
        ensure!(
            archive.len() == 1,
            "Compiled firmware archive must only contain its environment"
        );
        let mut file = archive.by_name(".env")?;
        let mut env = Vec::new();
        file.read_to_end(&mut env)?;
        let environment: BTreeMap<_, _> =
            dotenvy::from_read_iter(Cursor::new(env)).collect::<Result<_, _>>()?;
        ensure!(
            environment.get("PU_COMMIT_VERSION") == Some(&repo.commit),
            "Compiled firmware environment has the wrong commit"
        );
        let device = Device::configure(&self.api, &user.token, &unit).await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let update = device.topic("input", "update")?;
        connection.subscribe(&update).await?;
        let expected = json!({"command": "Update", "pu_commit_version": repo.commit, "compiled_firmware_link": asset});
        self.receive_after(
            &mut connection,
            &update,
            || device.command(&self.api, &user.token, "Update"),
            |data| serde_json::from_slice::<Value>(data).is_ok_and(|value| value == expected),
        )
        .await?;
        connection.disconnect().await?;
        Ok(super::Outcome::Passed)
    }
}
