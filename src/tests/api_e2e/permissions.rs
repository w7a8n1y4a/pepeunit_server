use anyhow::{Result, ensure};
use bytes::Bytes;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Run, client::Api, devices::Device, mqtt::UnitConnection};

impl Run {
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
}
