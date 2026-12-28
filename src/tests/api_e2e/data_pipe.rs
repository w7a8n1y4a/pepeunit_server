use std::{io::Cursor, time::Duration};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use chrono::{TimeDelta, Timelike, Utc};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Run, client::Api, devices::Device, mqtt::UnitConnection};

impl Run {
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
}
