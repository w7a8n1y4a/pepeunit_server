use std::time::Duration;

use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::json;
use uuid::Uuid;

use super::{Run, client::Api};
use crate::interface_adapters::inbound::http::API_V1_PATH;

impl Run {
    pub(super) const FEDERATION_LOOKUPS: [&str; 3] =
        ["search-users", "search-units", "list-unit-io"];

    async fn check_federation_lookups(&self, user: &str) -> Result<()> {
        let peer = Uuid::new_v4();
        for operation in Self::FEDERATION_LOOKUPS {
            let request = |group: &str, token: Option<&str>| {
                self.api
                    .request(Method::POST, &format!("/{group}/{peer}/{operation}"), token)
                    .json(&json!({}))
            };
            for group in ["federation", "peers"] {
                Api::expect_error(
                    request(group, None),
                    StatusCode::FORBIDDEN,
                    "ACCESS_AGENT_TYPE_NOT_ALLOWED",
                )
                .await?;
            }
            let invalid =
                |group| Api::json(request(group, Some(user)), StatusCode::UNPROCESSABLE_ENTITY);
            let response = invalid("federation").await?;
            ensure!(
                response["error_code"] == Api::error_codes()["PEER_COLLECTION_FAILED"]
                    && response == invalid("peers").await?,
                "Federation lookup and its alias disagree for {operation}"
            );
        }
        Ok(())
    }

    pub(super) async fn check_federation(&self, isolated: bool) -> Result<()> {
        let user = self.account('f').await?;
        self.check_federation_lookups(&user.token).await?;
        Api::expect_error(
            self.api.request(Method::GET, "/peers", None),
            StatusCode::FORBIDDEN,
            "ACCESS_AGENT_TYPE_NOT_ALLOWED",
        )
        .await?;
        let summary = self
            .api
            .get("/federation/summary", Some(&user.token))
            .await?;
        ensure!(
            Api::field(&summary, "instance_key_hash")?.len() == 64
                && summary["total_count"].is_u64()
                && summary["unit_count"].is_u64(),
            "Invalid federation summary"
        );
        let maximum = self.instance["settings"]["pu_instance_max_pagination_size"]
            .as_i64()
            .context("Missing page size")?;
        for (path, key) in [
            ("/peers", "peers"),
            ("/peers/addresses", "urls"),
            ("/peers/repositories", "repos"),
        ] {
            let page = Api::json(
                self.api
                    .request(Method::GET, path, Some(&user.token))
                    .query(&[("limit", 0)]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                page[key] == json!([]) && page["total_count"].as_u64().is_some(),
                "Invalid federation listing"
            );
            for (filter, value, code) in [
                ("offset", -1, "PAGINATION_OFFSET"),
                ("limit", -1, "PAGINATION_LIMIT_NEGATIVE"),
                ("limit", maximum + 1, "PAGINATION_LIMIT_TOO_LARGE"),
            ] {
                Api::expect_error(
                    self.api
                        .request(Method::GET, path, Some(&user.token))
                        .query(&[(filter, value)]),
                    StatusCode::UNPROCESSABLE_ENTITY,
                    code,
                )
                .await?;
            }
        }
        let scan = format!("/peers/{}/scan", Uuid::new_v4());
        Api::expect_error(
            self.api.request(Method::POST, &scan, Some(&user.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        let enabled = self.feature("pu_ff_federation_enable");
        if enabled && !isolated {
            return Ok(());
        }
        let admin = self.admin().await?;
        if !enabled {
            return Api::expect_error(
                self.api.request(Method::POST, &scan, Some(&admin.token)),
                StatusCode::METHOD_NOT_ALLOWED,
                "FEATURE_DISABLED",
            )
            .await;
        }
        let peer_url = format!("https://api-e2e-{}.test:1", self.id);
        let id = self.create_peer(&peer_url, &admin.token).await?.to_string();
        Api::expect(
            self.api.request(
                Method::POST,
                &format!("/peers/{id}/scan"),
                Some(&admin.token),
            ),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let page = Api::wait(
            Duration::from_secs(95),
            "Peer scan did not publish its result",
            || self.api.get("/peers", Some(&admin.token)),
            |page| {
                page["peers"].as_array().is_some_and(|peers| {
                    peers.iter().any(|peer| {
                        peer["uuid"] == id
                            && matches!(
                                peer["last_collection_status"].as_str(),
                                Some("Error" | "Timeout")
                            )
                            && peer["last_collection_error"]
                                .as_str()
                                .is_some_and(|error| !error.is_empty())
                    })
                })
            },
        )
        .await?;
        ensure!(
            page["total_count"].as_u64().is_some_and(|count| count > 0),
            "Peer scan did not reach the administrator list"
        );
        let domain = peer_url.trim_start_matches("https://");
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Peer scan notification did not identify the instance",
            || {
                self.api
                    .get("/notifications?type=ScanPeer", Some(&admin.token))
            },
            |page| {
                page["notifications"].as_array().is_some_and(|rows| {
                    rows.iter().any(|row| {
                        row["data"]["peer_uuid"] == id
                            && row["data"]["url"] == peer_url
                            && row["table_text"]
                                .as_str()
                                .is_some_and(|text| text.contains(domain))
                            && row["small_text"]
                                .as_str()
                                .is_some_and(|text| text.contains("api-e2e-"))
                    })
                })
            },
        )
        .await?;
        let path = format!("/peers/{id}");
        let block = json!({"trust_status":"Blocked","block_reason":"Other"});
        Api::expect_error(
            self.api
                .request(Method::PATCH, &path, Some(&admin.token))
                .json(&block),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        Api::expect_error(
            self.api
                .request(Method::PATCH, &path, Some(&self.owner))
                .json(&json!({"trust_status":"Trust","instance_key_hash":"a".repeat(64)})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "PEER_TRUST_STATUS_INVALID",
        )
        .await?;
        Api::expect(
            self.api
                .request(Method::PATCH, &path, Some(&self.owner))
                .json(&block),
            StatusCode::OK,
        )
        .await?;
        for (token, visible) in [(&admin.token, true), (&user.token, false)] {
            let page = Api::json(
                self.api
                    .request(Method::GET, "/peers", Some(token))
                    .query(&[("trust_status", "Blocked")]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                page["peers"]
                    .as_array()
                    .is_some_and(|peers| peers.iter().any(|peer| peer["uuid"] == id) == visible),
                "Invalid blocked peer visibility"
            );
        }
        Ok(())
    }

    pub(super) async fn check_federation_private_peer(&self) -> Result<()> {
        const PEER: &str = "http://peer:5000";
        let remote_api = Api::new(format!("{PEER}{API_V1_PATH}"))?;
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The second Pepeunit instance did not become ready",
            || {
                Api::expect_error(
                    remote_api.request(Method::GET, Api::INSTANCE, None),
                    StatusCode::FORBIDDEN,
                    "ACCESS_AGENT_TYPE_NOT_ALLOWED",
                )
            },
            |()| true,
        )
        .await?;
        let admin = self.admin().await?;
        Api::expect_error(
            self.api
                .request(Method::POST, "/peers", Some(&admin.token))
                .json(&json!({"url":PEER})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "PEER_URL_ENDPOINT",
        )
        .await?;
        let id = self
            .create_peer("https://127.0.0.1:5000", &admin.token)
            .await?
            .to_string();
        let scan = format!("/peers/{id}/scan");
        Api::expect(
            self.api
                .request(Method::POST, &scan, Some(&admin.token))
                .query(&[("wait", true)]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let peers = self.api.get("/peers", Some(&admin.token)).await?;
        let rejected = peers["peers"]
            .as_array()
            .context("Peer list is missing")?
            .iter()
            .find(|peer| peer["uuid"] == id)
            .context("Missing peer after completed scan")?;
        ensure!(
            rejected["last_collection_status"] == "Error"
                && rejected["state"].is_null()
                && rejected["last_success_datetime"].is_null()
                && rejected["last_collection_error"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty()),
            "Expected the private peer scan to fail without saving state"
        );
        Ok(())
    }
}
