use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use reqwest::{Method, StatusCode};
use serde_json::json;

use super::{Cleanup, Run, client::Api, devices::Device, mqtt::UnitConnection};
use crate::entities::dashboards::{DatasourceFormat, PanelType};
use crate::frameworks::settings::ApiE2eEnvironment;

impl Run {
    pub(super) async fn check_grafana_dashboard(&self, isolated: bool) -> Result<()> {
        let account = self.account('g').await?;
        let repo = self.universal(&account.token).await?;
        let unit = self.unit(&account, &repo, "Private").await?;
        let device = Device::configure(&self.api, &account.token, &unit).await?;
        let output = device.topic("output", "output_counter")?;
        Self::configure_pipe(
            &self.api,
            &account.token,
            &output.uuid,
            include_bytes!("data/datapipe/data_pipe_n_records.yaml").to_vec(),
        )
        .await?;
        let connection = UnitConnection::connect(&device.environment).await?;
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Grafana fixture sample was not stored",
            || async {
                connection
                    .publish(&output, Bytes::from_static(b"100"))
                    .await?;
                self.pipe_page(&account.token, &output.uuid, "NRecords", &[])
                    .await
            },
            |page| page["pipe_data"][0]["state"] == "70.000",
        )
        .await?;
        connection.disconnect().await?;

        let name = self.name('g');
        let dashboard = Api::json(
            self.api
                .request(
                    Method::POST,
                    "/grafana/create_dashboard",
                    Some(&account.token),
                )
                .json(&json!({"name": name})),
            StatusCode::CREATED,
        )
        .await?;
        let id = Api::field(&dashboard, "uuid")?;
        self.track(Cleanup::Resource {
            path: format!("/grafana/delete_dashboard/{id}"),
            token: account.token.clone(),
        });
        let publish = || {
            self.api
                .request(
                    Method::POST,
                    "/grafana/sync_dashboard",
                    Some(&account.token),
                )
                .query(&[("uuid", id)])
        };
        Api::expect_error(
            publish(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GRAFANA_DASHBOARD_HAS_NO_PANELS",
        )
        .await?;
        let panel = Api::json(self.api
            .request(Method::POST, "/grafana/create_dashboard_panel", Some(&account.token))
            .json(&json!({"dashboard_uuid": id, "title": "Sensor", "type": PanelType::TimeSeries.as_wire()})), StatusCode::CREATED).await?;
        let panel_id = Api::field(&panel, "uuid")?;
        Api::json(
            self.api
                .request(
                    Method::POST,
                    "/grafana/link_unit_io_to_panel",
                    Some(&account.token),
                )
                .json(
                    &json!({"unit_io_uuid": output.uuid, "dashboard_panels_uuid": panel_id,
                "is_last_data": true, "is_forced_to_json": false}),
                ),
            StatusCode::CREATED,
        )
        .await?;
        let published = Api::json(publish(), StatusCode::OK).await?;
        ensure!(
            published["sync_status"] == "Success"
                && published["dashboard_url"]
                    .as_str()
                    .is_some_and(|url| !url.is_empty())
                && published["inc_last_version"]
                    .as_u64()
                    .is_some_and(|version| version > 0),
            "Grafana publication failed: {}",
            published["sync_error"]
        );
        let base = self.api.base()?;
        if isolated && base.host_str() == Some(ApiE2eEnvironment::ISOLATED_DOMAIN) {
            let profile = self
                .api
                .get(&format!("/users/{}", account.uuid), Some(&account.token))
                .await?;
            let org = Api::field(&profile, "grafana_org_id")?;
            let uid = Api::field(&published, "grafana_uuid")?;
            let grafana = Api::new(base.join("/grafana/")?.into())?;
            let remote = Api::json(
                grafana
                    .request(Method::GET, &format!("/api/dashboards/uid/{uid}"), None)
                    .basic_auth("admin", Some("pepeunit-test"))
                    .header("X-Grafana-Org-Id", org),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                remote["dashboard"]["title"] == name,
                "Published Grafana dashboard has the wrong title"
            );
            let headers = remote["dashboard"]["panels"][0]["targets"][0]["url_options"]["headers"]
                .as_array()
                .context("Published panel is missing datasource headers")?;
            let token = headers
                .iter()
                .find(|header| header["key"] == "x-auth-token")
                .and_then(|header| header["value"].as_str())
                .context("Published panel has no datasource token")?;
            let read = |token| {
                self.api
                    .request(Method::GET, "/grafana/datasource/", Some(token))
                    .query(&[("format", DatasourceFormat::Timeseries.as_ref())])
            };
            Api::expect_error(
                read(&account.token),
                StatusCode::FORBIDDEN,
                "ACCESS_AGENT_TYPE_NOT_ALLOWED",
            )
            .await?;
            let samples = Api::json(read(token), StatusCode::OK).await?;
            ensure!(
                samples[0]["value"].as_f64() == Some(70.0) && samples[0]["time"].is_number(),
                "Published datasource did not return the stored DataPipe sample"
            );
            let empty = Api::json(read(token).query(&[("limit", 0)]), StatusCode::OK).await?;
            ensure!(empty == json!([]), "A zero limit must return an empty page");
        }
        Ok(())
    }

    pub(super) async fn check_data_pipe_alert(&self) -> Result<()> {
        let account = self.account('n').await?;
        let other = self.account('o').await?;
        let settings = self
            .api
            .request(
                Method::PATCH,
                "/notifications/settings",
                Some(&account.token),
            )
            .json(&json!({"is_data_pipe_alert_enable": true}));
        let changed = Api::json(settings, StatusCode::OK).await?;
        ensure!(
            changed["is_data_pipe_alert_enable"] == true,
            "DataPipe alerts were not enabled"
        );

        let repo = self.universal(&account.token).await?;
        let unit = self.unit(&account, &repo, "Private").await?;
        let device = Device::configure(&self.api, &account.token, &unit).await?;
        let output = device.topic("output", "output_counter")?;
        Self::configure_pipe(
            &self.api,
            &account.token,
            &output.uuid,
            include_bytes!("data/datapipe/data_pipe_alerts_live.yaml").to_vec(),
        )
        .await?;
        let list = |token| {
            self.api
                .request(Method::GET, "/notifications", Some(token))
                .query(&[("type", "DataPipeAlert")])
        };
        let connection = UnitConnection::connect(&device.environment).await?;
        let page = Api::wait(
            Duration::from_secs(60),
            "DataPipe threshold alert did not reach its recipient",
            || async {
                connection
                    .publish(&output, Bytes::from_static(b"42"))
                    .await?;
                Api::json(list(&account.token), StatusCode::OK).await
            },
            |page| page["count"].as_u64().is_some_and(|count| count > 0),
        )
        .await?;
        connection.disconnect().await?;
        let alert = &page["notifications"][0];
        ensure!(
            alert["type"] == "DataPipeAlert"
                && alert["user_uuid"] == account.uuid
                && Api::field(alert, "table_text")?.contains(Api::field(&unit, "name")?),
            "The notification did not identify its recipient and Unit"
        );
        ensure!(
            Api::json(list(&other.token), StatusCode::OK).await?["count"] == 0,
            "An unrelated user received the DataPipe alert"
        );
        Ok(())
    }

    pub(super) async fn check_prometheus(&self, origin: Option<&reqwest::Url>) -> Result<()> {
        let base = self.api.base()?;
        let swagger = reqwest::Url::parse(Api::field(&self.instance, "swagger")?)?;
        let prefix = swagger
            .path()
            .trim_end_matches('/')
            .strip_suffix("/docs")
            .context("Read the application prefix from the Swagger URL")?;
        let mut endpoint = origin.cloned().unwrap_or_else(|| base.clone());
        endpoint.set_path(&format!("{prefix}/metrics"));
        let metrics = Api::new(endpoint.into())?;
        let account = self.account('m').await?;
        let path = format!("/users/{}", account.uuid);
        let route = format!(
            "handler=\"{}/users/{{uuid}}\"",
            base.path().trim_end_matches('/')
        );
        let labels = format!("{route},method=\"GET\"");
        let scrape = || async {
            let response =
                Api::expect(metrics.request(Method::GET, "", None), StatusCode::OK).await?;
            ensure!(
                response
                    .headers()
                    .get("content-type")
                    .is_some_and(|value| value.as_bytes().starts_with(b"text/plain")),
                "Prometheus exposition is not text/plain"
            );
            Ok::<_, anyhow::Error>(response.text().await?)
        };
        let before = scrape().await?;
        self.api.get(&path, Some(&account.token)).await?;
        Api::expect(
            self.api.request(Method::GET, &path, None),
            StatusCode::FORBIDDEN,
        )
        .await?;
        let after = scrape().await?;

        for status in ["2xx", "4xx"] {
            let selector = format!("http_requests_total{{{labels},status=\"{status}\"}}");
            ensure!(
                metric(&after, &selector)? >= metric(&before, &selector)? + 1.0,
                "Prometheus did not count the {status} request on the matched route"
            );
        }
        let count = metric(
            &after,
            &format!("http_request_duration_seconds_count{{{labels}}}"),
        )?;
        let sum = metric(
            &after,
            &format!("http_request_duration_seconds_sum{{{labels}}}"),
        )?;
        let bucket =
            |bound| format!("http_request_duration_seconds_bucket{{{labels},le=\"{bound}\"}}");
        ensure!(
            count >= 2.0
                && sum > 0.0
                && metric(&after, &bucket("+Inf"))? == count
                && after.lines().any(|line| line.starts_with(&bucket("0.1"))),
            "Prometheus is missing histogram samples required by the Backend dashboard"
        );
        Ok(())
    }
}

fn metric(document: &str, selector: &str) -> Result<f64> {
    document
        .lines()
        .find_map(|line| {
            line.strip_prefix(selector)
                .and_then(|rest| rest.strip_prefix(' '))
        })
        .map_or(Ok(0.0), |value| Ok(value.parse()?))
}
