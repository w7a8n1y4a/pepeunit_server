use std::{collections::BTreeMap, io::Cursor, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use reqwest::{Method, StatusCode, header};
use serde_json::{Value, json};
use tokio::time::timeout;
use uuid::Uuid;
use yaml_rust2::YamlLoader;

use super::{
    Cleanup, Run,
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
        let overview = self.api.get("/units/overview", Some(&user.token)).await?;
        ensure!(
            overview["total"] == 1
                && overview["memory_reporting"] == 0
                && overview["updates_available"] == 0
                && overview["offline"] == 0
                && overview["status_needs_attention"] == 0
                && overview["attention"] == json!([]),
            "Unit overview did not scope metrics to the signed-in user"
        );
        let firmware_filter = self
            .api
            .get(
                &format!("/units?creator_uuid={}&status=unknown&limit=1", user.uuid),
                Some(&user.token),
            )
            .await?;
        ensure!(
            firmware_filter["count"] == 1 && firmware_filter["units"][0]["uuid"] == uuid,
            "Firmware state filter must scope results before pagination"
        );
        ensure!(
            self.api.get(&path, Some(&other.token)).await?["name"] == name,
            "Unit summary cannot be read"
        );
        let documentation = self
            .api
            .get(&format!("{path}/firmware/documentation"), Some(&user.token))
            .await?;
        ensure!(
            documentation["repository_tag_uuid"] == repo.tag_uuid
                && !Api::field(&documentation, "revision")?.is_empty(),
            "Firmware documentation did not identify the selected version"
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
                json!({"target_firmware_asset": ""}),
                "GIT_REPO_ASSET_NOT_FOUND",
            ),
            (
                json!({"repository_tag_uuid": null}),
                "GIT_REPO_VERSION_MISSING",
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
        let installed = Device::dotenv(&self.api, &user.token, uuid).await?;
        ensure!(
            installed.get("PU_TAG_VERSION") == Some(&repo.tag)
                && installed
                    .get("PU_AUTH_TOKEN")
                    .is_some_and(|value| !value.is_empty()),
            "Invalid environment for the selected tag"
        );
        let device = Device::configure(&self.api, &user.token, &row).await?;
        device.topic("input", "update")?;
        Api::expect_error(
            self.api
                .request(
                    Method::GET,
                    &format!("/units/{uuid}/firmware/asset"),
                    Some(&user.token),
                )
                .query(&[
                    ("repository_tag_uuid", repo.tag_uuid.as_str()),
                    ("asset_name", "missing.zip"),
                ]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_ASSET_NOT_FOUND",
        )
        .await?;
        let env_path = format!("/units/{uuid}/env");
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
        let schema_path = format!("{env_path}/schema");
        let schema = self.api.get(&schema_path, Some(&user.token)).await?;
        let yaml = YamlLoader::load_from_str(Api::field(&schema, "env_yml")?)?;
        ensure!(
            yaml[0]["env"]["TEST_PROFILE"]["type"].as_str() == Some("object"),
            "Environment schema did not describe the selected tag"
        );
        Api::expect_error(
            self.api
                .request(Method::GET, &schema_path, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let invalid =
            json!({"TEST_PROFILE": {"label": "station", "limits": [0, 100], "unknown_one": 42}});
        let problem: Value = Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": invalid.to_string()})),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        ensure!(
            problem["error_code"] == 385_118
                && problem["environment_issue"]
                    == json!({"path": ["TEST_PROFILE", "unknown_one"], "reason": "unknown"}),
            "Environment update did not identify the unknown nested field"
        );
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
        let editor = |token: &str| {
            self.api
                .request(Method::GET, &env_path, Some(token))
                .header(header::ACCEPT, "text/x-dotenv")
        };
        let edit = |token: &str| {
            self.api
                .request(Method::PATCH, &env_path, Some(token))
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        };
        for request in [editor(&other.token), edit(&other.token).body("bad")] {
            Api::expect_error(request, StatusCode::FORBIDDEN, "ACCESS_NOT_CREATOR").await?;
        }
        let response = Api::expect(editor(&user.token), StatusCode::OK).await?;
        ensure!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_some_and(|v| v == "text/x-dotenv; charset=utf-8")
                && response
                    .headers()
                    .get(header::CACHE_CONTROL)
                    .is_some_and(|v| v == "private, no-store")
                && !response.headers().contains_key(header::CONTENT_DISPOSITION),
            "The .env template must be private editable text"
        );
        let draft = response.text().await?;
        ensure!(
            draft
                .lines()
                .any(|line| line.starts_with("TEST_PROFILE='{")),
            "The .env template omitted the nested profile"
        );
        Api::expect(edit(&user.token).body(draft), StatusCode::NO_CONTENT).await?;
        let invalid =
            "TEST_PROFILE='{\"label\":\"test\",\"limits\":[3,4]}'\nPU_SECRET_KEY=\"unfinished";
        let error: Value = Api::expect(
            edit(&user.token).body(invalid),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        ensure!(
            error["error_code"] == 385_118
                && error["environment_issue"]["reason"] == "syntax"
                && error["environment_issue"]["line"] == 2
                && error["environment_issue"]["path"] == json!(["PU_SECRET_KEY"])
                && !error.to_string().contains("unfinished"),
            "The .env parser must report the line without exposing a credential"
        );
        let invalid = "PU_MIN_LOG_LEVEL=Debug\nTEST_PROFILE={\"label\":\"test\",\"limits\":[3,4],\"unknown_one\":42}";
        let error: Value = Api::expect(
            edit(&user.token).body(invalid),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        let after = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            error["environment_issue"]
                == json!({"path":["TEST_PROFILE","unknown_one"],"reason":"unknown"})
                && after["TEST_PROFILE"] == profile
                && after["PU_MIN_LOG_LEVEL"] == original["PU_MIN_LOG_LEVEL"],
            "Invalid .env edits changed settings or lost the validation path"
        );
        Api::expect(
            edit(&user.token).body("# draft\r\n\r\nPU_MIN_LOG_LEVEL = Debug\r\n"),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let after = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            after["PU_MIN_LOG_LEVEL"] == "Debug" && after["TEST_PROFILE"] == profile,
            "The .env patch did not preserve omitted settings"
        );
        Api::expect(
            self.api.request(Method::DELETE, &path, Some(&user.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        self.cleanup.lock().expect("Test cleanup lock").retain(|record| {
            !matches!(record, Cleanup::Resource { path: tracked, token } if tracked == &path && token == &user.token)
        });
        Api::expect_error(
            self.api.request(Method::GET, &path, Some(&user.token)),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_NOT_FOUND",
        )
        .await?;
        Ok(())
    }

    pub(super) async fn check_permissions(&self) -> Result<()> {
        let user = self.account('p').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let row = self.unit(&user, &repo, "Private").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        for path in self.account_read_paths()? {
            Api::expect_error(
                self.api.request(Method::GET, &path, Some(device.token()?)),
                StatusCode::FORBIDDEN,
                "ACCESS_AGENT_TYPE_NOT_ALLOWED",
            )
            .await?;
        }
        let output = device.topic("output", "output_counter")?;
        let unit_fields = [
            "uuid",
            "icon_uuid",
            "name",
            "create_datetime",
            "creator_uuid",
            "is_offline",
            "last_update_datetime",
            "unit_ios",
        ];
        let io_fields = ["uuid", "unit_uuid", "creator_uuid", "topic_name", "type"];
        let summary = |record: &Value, fields: &[&str]| {
            record.as_object().is_some_and(|object| {
                object.len() == fields.len() && fields.iter().all(|key| object.contains_key(*key))
            })
        };
        for (id, list, items, private, fields) in [
            (
                device.uuid.as_str(),
                "/units",
                "units",
                "firmware/documentation",
                &unit_fields[..],
            ),
            (
                output.uuid.as_str(),
                "/unit-io",
                "unit_ios",
                "schema",
                &io_fields[..],
            ),
        ] {
            let path = format!("{list}/{id}");
            let listing = |token: Option<&str>| {
                self.api
                    .request(Method::GET, list, token)
                    .query(&[("uuids", id), ("limit", "1")])
            };
            for request in [listing(None), self.api.request(Method::GET, &path, None)] {
                Api::expect_error(
                    request,
                    StatusCode::FORBIDDEN,
                    "ACCESS_AGENT_TYPE_NOT_ALLOWED",
                )
                .await?;
            }
            let owner = self.api.get(&path, Some(&user.token)).await?;
            ensure!(
                owner["uuid"] == id && owner.get("visibility_level").is_none(),
                "Creator received an outdated response"
            );
            let sensitive = if items == "units" {
                "unit_state"
            } else {
                "state"
            };
            ensure!(
                owner.get(sensitive).is_some(),
                "Creator cannot inspect state"
            );
            let details = self
                .api
                .get(&format!("{path}/{private}"), Some(&user.token))
                .await?;
            ensure!(details.is_object(), "Missing owner details");
            ensure!(
                self.api.get(&path, Some(device.token()?)).await?["uuid"] == id,
                "Device cannot read its own information"
            );
            for token in [&other.token, &self.owner] {
                let card = self.api.get(&path, Some(token)).await?;
                ensure!(
                    card["uuid"] == id && summary(&card, fields),
                    "Unexpected fields in another user's {items} summary"
                );
                let page = Api::json(listing(Some(token)), StatusCode::OK).await?;
                ensure!(
                    page["count"] == 1
                        && page[items][0]["uuid"] == id
                        && summary(&page[items][0], fields),
                    "Unexpected {items} list summary"
                );
                Api::expect_error(
                    self.api
                        .request(Method::GET, &format!("{path}/{private}"), Some(token)),
                    StatusCode::FORBIDDEN,
                    "ACCESS_NOT_CREATOR",
                )
                .await?;
            }
        }
        let included = Api::json(
            self.api
                .request(Method::GET, "/units", Some(&other.token))
                .query(&[
                    ("uuids", device.uuid.as_str()),
                    ("is_include_output_unit_ios", "true"),
                    ("unit_io_uuids", output.uuid.as_str()),
                ]),
            StatusCode::OK,
        )
        .await?;
        let io = &included["units"][0]["unit_ios"][0];
        ensure!(
            io["uuid"] == output.uuid && summary(io, &io_fields),
            "Embedded UnitIO is missing or discloses state"
        );
        for token in [&other.token, &self.owner] {
            Api::expect_error(
                self.api
                    .request(
                        Method::PATCH,
                        &format!("/unit-io/{}", output.uuid),
                        Some(token),
                    )
                    .json(&json!({"is_data_pipe_active":true})),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
            Api::expect_error(
                self.api.request(
                    Method::GET,
                    &format!("/units/{}/topics", device.uuid),
                    Some(token),
                ),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
        }
        Api::expect(self.api.request(Method::POST,"/permissions",Some(&user.token))
            .json(&json!({"resource_type":"UnitIO","resource_uuid":output.uuid,"agent_type":"User","agent_uuid":other.uuid})),
            StatusCode::NOT_FOUND).await?;
        let target_row = self.unit(&other, &repo, "Private").await?;
        let target = Device::configure(&self.api, &other.token, &target_row).await?;
        let input = target.topic("input", "binary_input")?;
        let output = device.topic("output", "binary_output")?;
        Api::expect_error(
            self.api
                .request(Method::POST, "/io-links", Some(&user.token))
                .json(&json!({"input_uuid":input.uuid,"output_uuid":output.uuid})),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let instance = self
            .api
            .get("/federation/summary", Some(&user.token))
            .await?;
        let fingerprint = Api::field(&instance, "instance_key_hash")?;
        let links = "/federation/links";
        let draft=Api::json(self.api.request(Method::POST,&format!("{links}/prepare"),Some(&user.token)).json(&json!({
            "output_uuid":output.uuid,
            "input":{"instance_key_hash":fingerprint,"unit_uuid":target.uuid,"unit_io_uuid":input.uuid,"owner_key_hash":""}
        })),StatusCode::OK).await?;
        let payload = Api::field(&draft, "payload")?;
        let contract: Value = serde_json::from_str(payload)?;
        ensure!(
            contract["output"]["owner_key_hash"] == user.key.hash
                && contract["input"]["owner_key_hash"] == other.key.hash
                && contract["output"]["instance_key_hash"] == fingerprint
                && contract["input"]["instance_key_hash"] == fingerprint,
            "Prepared link endpoints do not identify their actual owners"
        );
        let proof = user.key.sign(payload)?;
        let propose = || {
            self.api
                .request(Method::POST, links, Some(&user.token))
                .json(&json!({"payload":payload,"signature":proof}))
        };
        let sent = Api::json(propose(), StatusCode::CREATED).await?;
        let uuid = Api::field(&sent, "uuid")?;
        ensure!(
            sent["status"] == "Pending"
                && sent["type"] == "Internal"
                && sent["direction"] == "Output",
            "Invalid proposal state"
        );
        let pending = Api::json(
            self.api
                .request(Method::GET, links, Some(&other.token))
                .query(&[
                    ("unit_io_uuid", input.uuid.as_str()),
                    ("status", "Pending"),
                    ("type", "Internal"),
                    ("search_string", Api::field(&row, "name")?),
                ]),
            StatusCode::OK,
        )
        .await?;
        let received = &pending["links"][0];
        ensure!(
            pending["count"] == 1
                && received["uuid"] == uuid
                && received["direction"] == "Input"
                && received["output_unit_name"] == row["name"]
                && received["input_unit_name"] == target_row["name"]
                && received["output_topic_name"] == "binary_output"
                && received["input_topic_name"] == "binary_input"
                && received["payload"] == payload
                && received["output_signature"] == proof
                && received["output_public_key"] == user.key.public_key,
            "Invalid received proposal"
        );
        let search = |token: &str, name: &str| {
            self.api.request(Method::GET, links, Some(token)).query(&[
                ("search_string", name),
                ("unit_io_uuid", input.uuid.as_str()),
            ])
        };
        let needle = Api::field(&target_row, "name")?.to_uppercase();
        for request in [
            search(&self.owner, &needle),
            search(&user.token, "no-such-unit"),
        ] {
            let result = Api::json(request, StatusCode::OK).await?;
            ensure!(
                result == json!({"count":0,"links":[]}),
                "Link search exposed an unrelated connection"
            );
        }
        let accept = |signature: &str| {
            self.api
                .request(
                    Method::POST,
                    &format!("{links}/{uuid}/accept"),
                    Some(&other.token),
                )
                .json(&json!({"signature":signature}))
        };
        Api::expect_error(
            accept(&proof),
            StatusCode::FORBIDDEN,
            "ACCESS_SIGNATURE_MISMATCH",
        )
        .await?;
        let signature = other.key.sign(payload)?;
        let result = Api::json(accept(&signature), StatusCode::OK).await?;
        ensure!(
            result["status"] == "Active" && result["input_signature"] == signature,
            "Missing acceptance proof"
        );
        let active = Api::json(
            search(&user.token, &needle).query(&[("status", "Active")]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            active["count"] == 1
                && active["links"][0]["uuid"] == uuid
                && active["links"][0]["input_unit_name"] == target_row["name"],
            "The output owner could not find a connection by its input Unit name"
        );
        let from = UnitConnection::connect(&device.environment).await?;
        let mut to = UnitConnection::connect(&target.environment).await?;
        to.subscribe(&input).await?;
        let wire = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
        from.wait_for_route(&output, &mut to, &input, wire.clone(), |message| {
            message == &wire
        })
        .await?;
        tokio::try_join!(from.disconnect(), to.disconnect())?;
        Api::expect(
            self.api.request(
                Method::DELETE,
                &format!("{links}/{uuid}"),
                Some(&other.token),
            ),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Api::expect_error(propose(), StatusCode::UNPROCESSABLE_ENTITY, "LINK_EXISTS").await?;
        let deleted = Api::json(search(&user.token, &needle), StatusCode::OK).await?;
        ensure!(
            deleted == json!({"count":0,"links":[]}),
            "Link search returned a deleted connection"
        );
        Ok(())
    }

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
        let path = format!("/unit-io/{}", output.uuid);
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
            api.request(Method::PATCH, &format!("/unit-io/{uuid}"), Some(token))
                .json(&json!({"is_data_pipe_active": true})),
            StatusCode::OK,
        )
        .await?;
        Api::expect(
            api.upload(
                Method::PUT,
                &format!("/data-pipes/{uuid}/config"),
                Some(token),
                "data",
                "config.yml",
                config,
            )
            .await?,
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
                .request(
                    Method::GET,
                    &format!("/data-pipes/{uuid}/samples"),
                    Some(token),
                )
                .query(&[("type", policy)])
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
                self.api
                    .upload(
                        Method::POST,
                        "/data-pipes/validate",
                        Some(&user.token),
                        "data",
                        "config.yml",
                        config.to_vec(),
                    )
                    .await?,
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
                        Method::POST,
                        &format!("/data-pipes/{uuid}/samples/csv"),
                        Some(&user.token),
                        "data",
                        "records.csv",
                        csv.into_inner()?,
                    )
                    .await?,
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
                    &format!("/data-pipes/{uuid}/samples"),
                    Some(&other.token),
                )
                .query(&[("type", policy)]);
            Api::expect_error(query, StatusCode::FORBIDDEN, "ACCESS_NOT_CREATOR").await?;
            let export = Api::expect(
                self.api.request(
                    Method::GET,
                    &format!("/data-pipes/{uuid}/samples/csv"),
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
                    &format!("/data-pipes/{uuid}/samples"),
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
        let preview = "/io-links/validate";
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
                .request(Method::POST, "/io-links", Some(&user.token))
                .json(data)
        };
        Api::expect_error(
            create(&incorrect),
            StatusCode::UNPROCESSABLE_ENTITY,
            "LINK_INCOMPATIBLE",
        )
        .await?;
        Api::json(create(&pair), StatusCode::CREATED).await?;
        let page = Api::json(
            self.api
                .request(Method::GET, "/federation/links", Some(&user.token))
                .query(&[
                    ("search_string", Api::field(&private, "name")?),
                    ("status", "Active"),
                    ("type", "Internal"),
                ]),
            StatusCode::OK,
        )
        .await?;
        let local = &page["links"][0];
        ensure!(
            page["count"] == 1
                && local["output_unit_name"] == public["name"]
                && local["input_unit_name"] == private["name"]
                && local["output_topic_name"] == "variable_counter"
                && local["input_topic_name"] == "bounded_counter",
            "Local links must expose both Unit names and topic names"
        );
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
        from.wait_for_route(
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
                .request(Method::POST, "/io-links", Some(&user.token))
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
        from.wait_for_route(&source_out, &mut middle, &relay_in, probe.clone(), |data| {
            data == &probe
        })
        .await?;
        middle
            .wait_for_route(&relay_out, &mut to, &sink_in, probe.clone(), |data| {
                data == &probe
            })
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
                .request(Method::DELETE, "/io-links", Some(&user.token))
                .query(&[
                    ("output_uuid", &relay_out.uuid),
                    ("input_uuid", &sink_in.uuid),
                ]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Api::json(create(&relay_out, &source_in), StatusCode::CREATED).await?;
        middle
            .wait_for_route(&relay_out, &mut from, &source_in, probe.clone(), |data| {
                data == &probe
            })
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
        let user = self.account('f').await?;
        let admin = self.admin().await?;
        let repo = self.universal(&user.token).await?;
        let asset = &repo.asset;
        let mut devices = Vec::new();
        for name in [self.name('f'), self.name('v')] {
            let mut body = Self::unit_body(&repo, &name, "Private");
            body["is_auto_update_unit"] = json!(true);
            body["target_firmware_asset"] = json!(asset);
            let row = self.create("/units", &user.token, &body).await?;
            let device = Device::configure(&self.api, &user.token, &row).await?;
            let selected = Api::json(
                self.api.request(
                    Method::GET,
                    &format!("/units/{}/firmware", device.uuid),
                    Some(&user.token),
                ),
                StatusCode::OK,
            )
            .await?;
            let tag_name = Api::field(&selected, "tag_name")?.to_owned();
            let connection = UnitConnection::connect(&device.environment).await?;
            let update = device.topic("input", "update")?;
            connection.subscribe(&update).await?;
            device
                .update(&self.api, &connection, "previous", "previous")
                .await?;
            devices.push((device, connection, update, tag_name));
        }
        Api::expect(
            self.api
                .request(Method::POST, "/units/firmware/update", Some(&admin.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        for (device, mut connection, update, tag_name) in devices {
            self.receive_after(
                &mut connection,
                &update,
                || async { Ok(()) },
                |payload| {
                    serde_json::from_slice::<Value>(payload).is_ok_and(|message| {
                        message["pu_tag_version"] == tag_name
                            && message["asset_name"] == *asset
                            && message["asset_url"].is_string()
                    })
                },
            )
            .await?;
            ensure!(
                Device::dotenv(&self.api, &user.token, &device.uuid)
                    .await?
                    .get("PU_TAG_VERSION")
                    == Some(&tag_name),
                "Fleet selected the wrong tag"
            );
            device
                .update(&self.api, &connection, &tag_name, &tag_name)
                .await?;
            connection.disconnect().await?;
        }
        Ok(())
    }

    pub(super) async fn fixture_asset(
        &self,
        token: &str,
        repo: &super::client::Repo,
    ) -> Result<String> {
        let path = format!("/repos/{}/assets", repo.uuid);
        let assets = Api::json(
            self.api.request(Method::GET, &path, Some(token)).query(&[
                ("repo_branch", &repo.branch),
                ("repository_tag_uuid", &repo.tag_uuid),
            ]),
            StatusCode::OK,
        )
        .await?;
        Ok(assets[0]
            .as_str()
            .context("Publish a release asset for the test tag")?
            .to_owned())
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

impl Run {
    pub(super) async fn check_firmware_asset(&self) -> Result<super::Outcome> {
        let raw = std::env::var("PU_TEST_API_E2E_ASSET_REPO_JSON").unwrap_or_default();
        if raw.trim().is_empty() {
            return Ok(super::Outcome::Skipped(
                "firmware asset fixture is not configured",
            ));
        }
        let spec: Value = serde_json::from_str(&raw).context("Read firmware asset fixture")?;
        let spec: Value = match spec.as_str() {
            Some(encoded) => {
                serde_json::from_str(encoded).context("Read firmware asset fixture")?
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
        let tag_name = Api::field(&spec, "tag")?;
        repo.branch = Api::field(&spec, "branch")?.to_owned();
        let tags = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repos/{}/tags", repo.uuid),
                    Some(&user.token),
                )
                .query(&[
                    ("repo_branch", repo.branch.as_str()),
                    ("search_string", tag_name),
                ]),
            StatusCode::OK,
        )
        .await?;
        let tag = tags["tags"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|tag| tag["tag_name"] == tag_name)
            .context("Missing configured test tag")?;
        repo.take_tag(tag)?;
        let asset = Api::field(&spec, "asset")?;
        let assets = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repos/{}/assets", repo.uuid),
                    Some(&user.token),
                )
                .query(&[
                    ("repo_branch", repo.branch.as_str()),
                    ("repository_tag_uuid", &repo.tag_uuid),
                ]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            assets
                .as_array()
                .is_some_and(|values| values.contains(&json!(asset))),
            "The release asset is missing"
        );
        let mut body = Self::unit_body(&repo, &self.name('c'), "Private");
        body["target_firmware_asset"] = json!("missing-asset");
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_ASSET_NOT_FOUND",
        )
        .await?;
        body["target_firmware_asset"] = json!(asset);
        body["repository_tag_uuid"] = json!(uuid::Uuid::new_v4());
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_TAG_NOT_FOUND",
        )
        .await?;
        body["repository_tag_uuid"] = json!(repo.tag_uuid);
        let unit = self.create("/units", &user.token, &body).await?;
        ensure!(
            unit["target_firmware_asset"] == asset,
            "Unit stored the wrong asset"
        );
        let uuid = Api::field(&unit, "uuid")?;
        let env_path = format!("/units/{uuid}/env");
        let required = spec["required_env"]
            .as_object()
            .context("Missing required_env in asset fixture")?;
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": serde_json::to_string(required)?})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            Device::dotenv(&self.api, &user.token, uuid)
                .await?
                .get("PU_TAG_VERSION")
                == Some(&repo.tag),
            "Firmware environment has the wrong tag"
        );
        let device = Device::configure(&self.api, &user.token, &unit).await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let update = device.topic("input", "update")?;
        connection.subscribe(&update).await?;
        device
            .request_firmware_update(&self.api, &user.token)
            .await?;
        let command = connection
            .expect_message(&update, |data| {
                serde_json::from_slice::<Value>(data).is_ok_and(|value| {
                    value["command"] == "Update"
                        && value["pu_tag_version"] == repo.tag
                        && value["asset_name"] == asset
                        && value["asset_url"].is_string()
                        && value.as_object().is_some_and(|object| object.len() == 4)
                })
            })
            .await?;
        let command: Value = serde_json::from_slice(&command)?;
        ensure!(
            !Device::asset(device.token()?, Api::field(&command, "asset_url")?)
                .await?
                .is_empty(),
            "Firmware asset is empty"
        );
        connection.disconnect().await?;
        Ok(super::Outcome::Passed)
    }
}
