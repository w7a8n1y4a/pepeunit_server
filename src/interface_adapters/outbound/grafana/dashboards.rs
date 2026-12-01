use anyhow::{Context, Result};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};

use super::GrafanaApi;
use crate::entities::dashboards::{Dashboard, DatasourceFormat};
use crate::use_cases::{
    dashboards::publication::{
        DashboardPublication, DashboardTarget, GrafanaDashboards, PublishedPanel,
    },
    instances::InstanceHttpRuntime,
};

#[derive(Deserialize)]
struct DashboardResponse {
    url: String,
    version: i32,
}

impl<R: InstanceHttpRuntime> GrafanaDashboards for GrafanaApi<R> {
    async fn publish_dashboard(
        &self,
        organization: &str,
        dashboard: &Dashboard,
        panels: Vec<PublishedPanel>,
    ) -> Result<DashboardPublication> {
        let document = GrafanaDashboard::render(dashboard, panels);
        let session = self.session().await?;
        let response = session
            .request(
                Method::POST,
                "/api/dashboards/db",
                Some(&document),
                Some(organization),
            )
            .await?;
        let result = response
            .error_for_status()?
            .json::<DashboardResponse>()
            .await
            .context("Grafana returned an invalid dashboard publication response")?;
        Ok(DashboardPublication {
            url: result.url,
            version: result.version,
        })
    }
}

struct GrafanaDashboard;

impl GrafanaDashboard {
    const SCHEMA_VERSION: u32 = 30;
    const DATASOURCE: &str = "InfinityAPI";

    fn render(dashboard: &Dashboard, panels: Vec<PublishedPanel>) -> Value {
        let panels = panels
            .into_iter()
            .map(|panel| {
                let targets = panel
                    .targets
                    .into_iter()
                    .enumerate()
                    .map(|(index, target)| Self::target(Self::ref_id(index), target))
                    .collect::<Vec<_>>();
                json!({
                    "type": panel.kind,
                    "title": panel.title,
                    "gridPos": {"x": 0, "y": 0, "w": 24, "h": 8},
                    "options": {},
                    "fieldConfig": {
                        "defaults": {"custom": {"invertPalette": true}},
                        "overrides": []
                    },
                    "targets": targets
                })
            })
            .collect::<Vec<_>>();
        json!({
            "dashboard": {
                "id": null,
                "uid": dashboard.grafana_uuid,
                "title": dashboard.name,
                "tags": [dashboard.name],
                "timezone": "browser",
                "schemaVersion": Self::SCHEMA_VERSION,
                "refresh": "1m",
                "panels": panels,
                "time": {"from": "now-30d", "to": "now"}
            },
            "overwrite": true
        })
    }

    fn target(ref_id: String, target: DashboardTarget) -> Value {
        let (columns, root_selector) = Self::columns(&target.example);
        let format = DatasourceFormat::Timeseries;
        let mut parameters = vec![
            json!({"key": "format", "value": format}),
            json!({"key": "order_by_create_date", "value": "asc"}),
        ];
        if let Some(lookback) = target.lookback {
            let seconds = lookback.num_seconds();
            let days = lookback.num_days();
            let relative_time = if days != 0 && lookback == chrono::TimeDelta::days(days) {
                format!("{days}d")
            } else {
                format!("{seconds}s")
            };
            parameters.push(json!({"key": "relative_time", "value": relative_time}));
        }
        json!({
            "datasource": Self::DATASOURCE,
            "refId": ref_id,
            "root_selector": root_selector,
            "format": format,
            "parser": "backend",
            "json": {"type": "json", "parser": "JSONata", "rootSelector": "$"},
            "url": "",
            "url_options": {
                "method": "GET",
                "data": "",
                "headers": [{"key": "x-auth-token", "value": target.token}],
                "params": parameters,
            },
            "columns": columns
        })
    }

    fn ref_id(mut index: usize) -> String {
        const ALPHABET: &[u8; 26] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let mut characters = Vec::new();
        loop {
            let digit = index % ALPHABET.len();
            characters.push(char::from(ALPHABET[digit]));
            if index < ALPHABET.len() {
                break;
            }
            index = index / ALPHABET.len() - 1;
        }
        characters.into_iter().rev().collect()
    }

    fn columns(example: &Value) -> (Vec<Value>, &'static str) {
        let mut columns = vec![json!({"selector": "time", "text": "", "type": "timestamp_epoch"})];
        let mut add_column = |name: &str, value: &Value| {
            let kind = match value {
                Value::String(_) => "string",
                Value::Number(_) | Value::Bool(_) => "number",
                _ => return,
            };
            columns.push(json!({"selector": name, "text": "", "type": kind}));
        };
        if let Some(fields) = example.as_object() {
            for (key, value) in fields {
                add_column(key, value);
            }
            (columns, "value")
        } else {
            add_column("value", example);
            (columns, "")
        }
    }
}
