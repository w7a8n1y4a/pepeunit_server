use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Cleanup, Run, client::Api, devices::Device, mqtt::UnitConnection};

impl Run {
    pub(super) async fn check_data_pipe_disabled(&self, enabled: bool) -> Result<()> {
        let token = Some(self.owner.as_str());
        let dashboard = self
            .create("/dashboards", &self.owner, &json!({"name": self.name('g')}))
            .await?;
        let data = format!("/dashboards/{}/data", Api::field(&dashboard, "uuid")?);
        let preview = json!({"time_range_seconds": 3600, "tiles": []});
        let pipe = format!("/data-pipes/{}", uuid::Uuid::new_v4());
        let options = format!("{pipe}/options");
        let config = format!("{pipe}/config");
        let samples = format!("{pipe}/samples");
        let archive = format!("{samples}/csv");
        let generate = format!("/units/{}/dashboard", uuid::Uuid::new_v4());
        let patch = |enabled| {
            Api::expect(
                self.api
                    .request(Method::PATCH, "/instance/settings", token)
                    .json(&json!({"pu_ff_datapipe_enable": enabled})),
                StatusCode::OK,
            )
        };
        let disabled = async {
            patch(false).await?;
            for request in [
                self.api.request(Method::GET, &data, token),
                self.api.request(Method::POST, &data, token).json(&preview),
                self.api.request(Method::POST, &generate, token),
                self.api.request(Method::GET, &options, token),
                self.api.request(Method::GET, &config, token),
                self.api
                    .request(Method::GET, &samples, token)
                    .query(&[("type", "LastValue")]),
                self.api.request(Method::DELETE, &samples, token),
                self.api.request(Method::GET, &archive, token),
            ] {
                Api::expect_error(request, StatusCode::METHOD_NOT_ALLOWED, "FEATURE_DISABLED")
                    .await?;
            }
            let yaml = include_bytes!("data/datapipe/data_pipe_n_records.yaml");
            for (method, path, filename, payload) in [
                (Method::PUT, config.as_str(), "pipe.yml", yaml.as_slice()),
                (
                    Method::POST,
                    "/data-pipes/validate",
                    "pipe.yml",
                    yaml.as_slice(),
                ),
                (
                    Method::POST,
                    archive.as_str(),
                    "samples.csv",
                    b"state,create_datetime\n".as_slice(),
                ),
            ] {
                let request = self
                    .api
                    .upload(method, path, token, "data", filename, payload.to_vec())
                    .await?;
                Api::expect_error(request, StatusCode::METHOD_NOT_ALLOWED, "FEATURE_DISABLED")
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        patch(enabled).await?;
        disabled?;
        if enabled {
            let restored = self.api.get(&data, token).await?;
            ensure!(
                restored["tiles"] == json!([]),
                "The empty dashboard did not remain available after restoring DataPipe"
            );
        }
        Ok(())
    }

    pub(super) async fn check_dashboards(&self) -> Result<()> {
        let account = self.account('g').await?;
        let repo = self.universal(&account.token).await?;
        let unit = self.unit(&account, &repo, "Private").await?;
        let from_unit = format!("/units/{}/dashboard", Api::field(&unit, "uuid")?);
        let generated = Api::json(
            self.api
                .request(Method::POST, &from_unit, Some(&account.token)),
            StatusCode::CREATED,
        )
        .await?;
        let generated_path = format!("/dashboards/{}", Api::field(&generated, "uuid")?);
        self.track(Cleanup::Resource {
            path: generated_path.clone(),
            token: account.token.clone(),
        });
        let stored = self.api.get(&generated_path, Some(&account.token)).await?;
        ensure!(
            generated["time_range_seconds"] == 6 * 60 * 60
                && generated["refresh_seconds"] == 30
                && stored["tiles"] == generated["tiles"]
                && generated["tiles"].as_array().is_some_and(|tiles| tiles
                    .iter()
                    .any(|tile| tile["type"] == "bargauge" && tile["unit"] == "%")),
            "Generated dashboard did not store its initial panels and defaults"
        );
        let device = Device::configure(&self.api, &account.token, &unit).await?;
        let output = device.topic("output", "output_counter")?;
        let input = device.topic("input", "bounded_counter")?;
        let firmware = device.topic("input", "update")?;
        let output_binding = format!("/dashboards/bindings/{}", output.uuid);
        let input_binding = format!("/dashboards/bindings/{}", input.uuid);
        let firmware_binding = format!("/dashboards/bindings/{}?control=true", firmware.uuid);
        let described = self.api.get(&output_binding, Some(&account.token)).await?;
        ensure!(
            described["key"] == output.uuid
                && described["direction"] == "Output"
                && described["topic"] == "output_counter"
                && described["unit_name"] == unit["name"]
                && described["repository_url"].is_string(),
            "The dashboard binding lacks portable output metadata"
        );
        let described_control = self
            .api
            .get(&firmware_binding, Some(&account.token))
            .await?;
        ensure!(
            described_control["key"] == firmware.uuid
                && described_control["direction"] == "Input"
                && described_control["topic"] == "update",
            "The dashboard binding lacks portable control metadata"
        );
        let check_control = |path, payloads| {
            self.api
                .request(Method::POST, path, Some(&account.token))
                .json(&json!({"mode": "buttons", "payloads": payloads}))
        };
        let compatible = Api::json(check_control(&input_binding, ["5"]), StatusCode::OK).await?;
        ensure!(
            compatible["key"] == input.uuid && compatible["topic"] == "bounded_counter",
            "A compatible imported control did not resolve"
        );
        for (path, payload, code) in [
            (&input_binding, "11", "UNIT_IO_STATE_INVALID"),
            (&output_binding, "5", "UNIT_IO_NOT_INPUT"),
            (&firmware_binding, "5", "DASHBOARD_SETTINGS_INVALID"),
        ] {
            Api::expect_error(
                check_control(path, [payload]),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        let firmware_io = Api::json(
            self.api
                .request(
                    Method::PATCH,
                    &format!("/unit-io/{}", firmware.uuid),
                    Some(&account.token),
                )
                .json(&json!({"is_data_pipe_active": false})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            firmware_io["is_data_pipe_active"] == false,
            "The firmware input must have DataPipe inactive for this test"
        );
        Self::configure_pipe(
            &self.api,
            &account.token,
            &output.uuid,
            include_bytes!("data/datapipe/data_pipe_n_records.yaml").to_vec(),
        )
        .await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Dashboard fixture sample was not stored",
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
        let name = self.name('g');
        let dashboard = Api::json(
            self.api
                .request(Method::POST, "/dashboards", Some(&account.token))
                .json(&json!({"name": name})),
            StatusCode::CREATED,
        )
        .await?;
        ensure!(
            dashboard["time_range_seconds"] == 6 * 60 * 60,
            "A new dashboard did not default to the last six hours"
        );
        let id = Api::field(&dashboard, "uuid")?;
        let path = format!("/dashboards/{id}");
        self.track(Cleanup::Resource {
            path: path.clone(),
            token: account.token.clone(),
        });
        let tile = uuid::Uuid::new_v4();
        let image = uuid::Uuid::new_v4();
        let control = uuid::Uuid::new_v4();
        let note = uuid::Uuid::new_v4();
        let xy = uuid::Uuid::new_v4();
        let firmware_tile = uuid::Uuid::new_v4();
        let firmware_control = json!({
            "unit_io_uuid": firmware.uuid, "mode": "firmware-update", "buttons": []
        });
        let note_text = "Readings from the test device\nВторой абзац";
        let formula = json!({"formula": "(N - 1) / (N + 1)"});
        let target_unit = json!({"unit": "mm[Hg]"});
        let colors = json!({"start": "#2186F3", "end": "#fF6730"});
        let button_color = "#2186F3";
        let requested = json!({
            "name": name, "revision": dashboard["revision"],
            "time_range_seconds": 3600, "refresh_seconds": 30,
            "tiles": [{"uuid": tile, "title": "Sensor", "type": "table",
                "x": -4, "y": -2, "w": 8, "h": 4, "show_time": false,
                "colors": colors, "x_transform": formula,
                "sources": [{"unit_io_uuid": output.uuid, "last_only": true}]},
                {"uuid": image, "title": "Image", "type": "image", "image_format": "jpeg",
                "x": 4, "y": -2, "w": 8, "h": 4,
                "sources": [{"unit_io_uuid": output.uuid, "last_only": true}]},
                {"uuid": control, "title": "Controls", "type": "controls",
                "x": -4, "y": 2, "w": 8, "h": 4, "sources": [],
                "control": {"unit_io_uuid": input.uuid, "mode": "buttons", "buttons": [
                    {"label": "Set counter", "payload": "5", "color": button_color}
                ]}},
                {"uuid": note, "title": "Notes", "type": "note", "note": note_text,
                "x": 4, "y": 2, "w": 8, "h": 4, "sources": []},
                {"uuid": xy, "title": "Comparison", "type": "xychart",
                "x": -4, "y": 6, "w": 8, "h": 4,
                "x_transform": formula, "y_transform": target_unit,
                "sources": [{"unit_io_uuid": output.uuid, "last_only": true}]},
                {"uuid": firmware_tile, "title": "Firmware", "type": "controls",
                "x": 4, "y": 6, "w": 8, "h": 4, "sources": [],
                "control": firmware_control}]
        });
        let data_path = format!("{path}/data");
        let draft = json!({"time_range_seconds": 3600, "tiles": requested["tiles"]});
        let preview = Api::json(
            self.api
                .request(Method::POST, &data_path, Some(&account.token))
                .json(&draft),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            preview["tiles"][0]["series"][0]["points"][0]["value"] == 70.0,
            "An unsaved tile did not return its latest reading"
        );
        ensure!(
            preview["tiles"]
                .as_array()
                .context("Missing preview tiles")?
                .iter()
                .all(|entry| entry["uuid"] != json!(note)),
            "A note appeared in the data preview"
        );
        let state = device.topic("output", "state")?;
        device
            .update(&self.api, &connection, &repo.tag, &repo.tag)
            .await?;
        let mut field_draft = draft.clone();
        field_draft["tiles"][0]["sources"] = json!([
            {"unit_io_uuid": state.uuid, "last_only": true, "field_path": "memory.ram_free"},
            {"unit_io_uuid": output.uuid, "last_only": true}
        ]);
        field_draft["tiles"][4]["sources"] = json!([
            {"unit_io_uuid": output.uuid, "last_only": true},
            {"unit_io_uuid": state.uuid, "last_only": true, "field_path": "network.ip"}
        ]);
        field_draft["tiles"]
            .as_array_mut()
            .context("The draft tiles are not an array")?
            .extend([
                json!({"uuid": uuid::Uuid::new_v4(), "title": "Missing field", "type": "table",
                    "x": -4, "y": 10, "w": 8, "h": 4,
                    "sources": [{"unit_io_uuid": state.uuid, "last_only": true, "field_path": "missing"}]}),
                json!({"uuid": uuid::Uuid::new_v4(), "title": "Raw state", "type": "table",
                    "x": 4, "y": 10, "w": 8, "h": 4,
                    "sources": [{"unit_io_uuid": state.uuid, "last_only": true}]}),
            ]);
        let fields = Api::wait(
            Api::EVENT_TIMEOUT,
            "The state sample was not available to the dashboard",
            || {
                Api::json(
                    self.api
                        .request(Method::POST, &data_path, Some(&account.token))
                        .json(&field_draft),
                    StatusCode::OK,
                )
            },
            |data| data["tiles"][0]["series"][0]["points"][0]["value"] == 16384,
        )
        .await?;
        let first = &fields["tiles"][0]["series"];
        let following = &fields["tiles"][3]["series"];
        ensure!(
            first[0]["data_type"] == "number"
                && first[1]["points"][0]["value"] == 70.0
                && following[0]["points"][0]["value"] == 70.0
                && following[1]["points"][0]["value"] == "192.0.2.2"
                && fields["tiles"][5]["series"][0]["points"]
                    .as_array()
                    .is_some_and(|points| points.len() == 1 && points[0]["value"].is_null())
                && fields["tiles"][6]["series"][0]["points"][0]["value"]
                    .as_str()
                    .and_then(|value| serde_json::from_str::<Value>(value).ok())
                    .is_some_and(|value| value["memory"]["ram_free"] == 16384),
            "Grouped dashboard projections changed the source order or values"
        );
        let unchanged = self.api.get(&path, Some(&account.token)).await?;
        ensure!(
            unchanged["tiles"] == json!([]) && unchanged["revision"] == dashboard["revision"],
            "Reading an unsaved tile changed the dashboard"
        );
        for invalid_control in [
            json!({"unit_io_uuid": input.uuid, "mode": "firmware-update", "buttons": []}),
            json!({"unit_io_uuid": firmware.uuid, "mode": "buttons", "buttons": [
                {"label": "Update", "payload": "{}"}
            ]}),
        ] {
            let mut invalid = requested.clone();
            invalid["tiles"][5]["control"] = invalid_control;
            Api::expect_error(
                self.api
                    .request(Method::PUT, &path, Some(&account.token))
                    .json(&invalid),
                StatusCode::UNPROCESSABLE_ENTITY,
                "DASHBOARD_SETTINGS_INVALID",
            )
            .await?;
        }
        let save = || {
            self.api
                .request(Method::PUT, &path, Some(&account.token))
                .json(&requested)
        };
        let saved = Api::json(save(), StatusCode::OK).await?;
        ensure!(saved["tiles"][0]["x"] == -4, "Layout was not saved");
        self.check_dashboard_import(&account.token, &output.uuid, &input.uuid, tile)
            .await?;
        let catalog = self.api.get("/dashboards", Some(&account.token)).await?;
        let summary = catalog["dashboards"]
            .as_array()
            .and_then(|dashboards| dashboards.iter().find(|board| board["uuid"] == id))
            .context("The saved dashboard is missing from the catalog")?;
        let expected = saved["tiles"]
            .as_array()
            .context("The saved dashboard is missing its tiles")?
            .iter()
            .map(|tile| {
                let mut preview = json!({
                    "type": tile["type"], "x": tile["x"], "y": tile["y"],
                    "w": tile["w"], "h": tile["h"],
                });
                if let Some(colors) = tile.get("colors") {
                    preview["colors"] = colors.clone();
                }
                preview
            })
            .collect::<Vec<_>>();
        ensure!(
            summary["preview"] == json!(expected) && summary["tiles"] == json!([]),
            "Catalog preview did not match the saved layout and colors"
        );
        let reloaded = self.api.get(&path, Some(&account.token)).await?;
        ensure!(
            reloaded["tiles"][5]["control"] == firmware_control,
            "The firmware control without an active DataPipe did not survive reloading"
        );
        connection.subscribe(&firmware).await?;
        device
            .request_firmware_update(&self.api, &account.token)
            .await?;
        connection
            .expect_message(&firmware, |data| {
                serde_json::from_slice::<Value>(data).is_ok_and(|value| {
                    value["command"] == "Update"
                        && value["pu_tag_version"] == repo.tag
                        && value["asset_name"] == repo.asset
                        && value["asset_url"].is_string()
                })
            })
            .await?;
        connection.disconnect().await?;
        ensure!(
            reloaded["tiles"][0]["x_transform"] == formula
                && reloaded["tiles"][3]["note"] == note_text
                && reloaded["tiles"][4]["x_transform"] == formula
                && reloaded["tiles"][4]["y_transform"] == target_unit,
            "Dashboard notes or display transforms did not survive reloading"
        );
        ensure!(
            reloaded["tiles"][0]["show_time"] == false
                && reloaded["tiles"][0]["show_source"] == false,
            "The time override or hidden-by-default source was not stored"
        );
        Api::expect_error(save(), StatusCode::CONFLICT, "DASHBOARD_REVISION_CONFLICT").await?;
        ensure!(
            reloaded["tiles"][0]["colors"] == colors,
            "The tile color gradient was not stored"
        );
        ensure!(
            reloaded["tiles"][1]["image_format"] == "jpeg",
            "The JPEG setting did not survive reloading the dashboard"
        );
        ensure!(
            reloaded["tiles"][2]["control"]["buttons"][0]["color"] == button_color,
            "The button color did not survive reloading the dashboard"
        );
        let mut reset = requested.clone();
        reset["revision"] = reloaded["revision"].clone();
        reset["tiles"][0]
            .as_object_mut()
            .context("The saved tile is not an object")?
            .remove("colors");
        reset["tiles"][0]["show_source"] = json!(true);
        reset["tiles"][1]
            .as_object_mut()
            .context("The image tile is not an object")?
            .remove("image_format");
        reset["tiles"][2]["control"]["buttons"][0]
            .as_object_mut()
            .context("The control button is not an object")?
            .remove("color");
        Api::expect(
            self.api
                .request(Method::PUT, &path, Some(&account.token))
                .json(&reset),
            StatusCode::OK,
        )
        .await?;
        let automatic = self.api.get(&path, Some(&account.token)).await?;
        ensure!(
            automatic["tiles"][0].get("colors").is_none(),
            "Resetting the tile did not clear its color override"
        );
        ensure!(
            automatic["tiles"][0]["show_source"] == true,
            "The explicit source visibility override was not stored"
        );
        ensure!(
            automatic["tiles"][1].get("image_format").is_none(),
            "Resetting the image tile did not restore the default format"
        );
        ensure!(
            automatic["tiles"][2]["control"]["buttons"][0]
                .get("color")
                .is_none(),
            "Resetting the control button did not clear its color"
        );
        let samples = self.api.get(&data_path, Some(&account.token)).await?;
        ensure!(
            samples["tiles"]
                .as_array()
                .context("Missing dashboard data tiles")?
                .iter()
                .all(|entry| entry["uuid"] != json!(note)),
            "A note appeared in the dashboard data"
        );
        let points = samples["tiles"][0]["series"][0]["points"]
            .as_array()
            .context("Dashboard series is missing points")?;
        ensure!(
            points.len() == 1 && points[0]["value"].as_f64() == Some(70.0),
            "Dashboard did not return the latest DataPipe sample"
        );
        let other = self.account('h').await?;
        for binding in [&output_binding, &firmware_binding] {
            Api::expect(
                self.api.request(Method::GET, binding, Some(&other.token)),
                StatusCode::FORBIDDEN,
            )
            .await?;
        }
        Api::expect(
            self.api
                .request(Method::POST, &data_path, Some(&other.token))
                .json(&draft),
            StatusCode::FORBIDDEN,
        )
        .await?;
        let other_name = self.name('h');
        let other_board = Api::json(
            self.api
                .request(Method::POST, "/dashboards", Some(&other.token))
                .json(&json!({"name": other_name})),
            StatusCode::CREATED,
        )
        .await?;
        let other_path = format!("/dashboards/{}", Api::field(&other_board, "uuid")?);
        self.track(Cleanup::Resource {
            path: other_path.clone(),
            token: other.token.clone(),
        });
        let other_data = format!("{other_path}/data");
        let preview_other = || {
            self.api
                .request(Method::POST, &other_data, Some(&other.token))
                .json(&draft)
        };
        let denied = Api::json(preview_other(), StatusCode::OK).await?;
        ensure!(
            denied["tiles"][0]["series"][0]["error"].is_string(),
            "An unshared source was readable"
        );
        for (resource_type, resource_uuid) in [("UnitIO", &output.uuid), ("Unit", &device.uuid)] {
            Api::expect(
                self.api
                    .request(Method::POST, "/permissions", Some(&account.token))
                    .json(
                        &json!({"resource_type": resource_type, "resource_uuid": resource_uuid,
                    "agent_type": "User", "agent_uuid": other.uuid}),
                    ),
                StatusCode::CREATED,
            )
            .await?;
            let described = self.api.get(&output_binding, Some(&other.token)).await?;
            ensure!(
                described["topic"] == "output_counter"
                    && described["unit_name"].is_string() == (resource_type == "Unit")
                    && described["repository_url"].is_string() == (resource_type == "Unit"),
                "Binding metadata must respect access to the topic and its parent Unit"
            );
        }
        let units = Api::json(
            self.api
                .request(Method::GET, "/units", Some(&other.token))
                .query(&[
                    ("dashboard_shared", "true"),
                    ("uuids", device.uuid.as_str()),
                ]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            units["units"][0]["uuid"] == device.uuid,
            "A shared Unit was not offered in the picker"
        );
        let ios = Api::json(
            self.api
                .request(Method::GET, "/unit-io", Some(&other.token))
                .query(&[
                    ("dashboard_source", "true"),
                    ("unit_uuid", device.uuid.as_str()),
                ]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            ios["count"] == 1 && ios["unit_ios"][0]["uuid"] == output.uuid,
            "The picker should offer only the explicitly shared DataPipe source"
        );
        let shared = Api::json(preview_other(), StatusCode::OK).await?;
        ensure!(
            shared["tiles"][0]["series"][0]["points"][0]["value"] == 70.0,
            "The granted source was not readable in preview"
        );
        let mut other_update = requested;
        other_update["revision"] = other_board["revision"].clone();
        other_update["name"] = json!(other_name);
        let mut forbidden = other_update.clone();
        forbidden["tiles"] = json!([forbidden["tiles"][5]]);
        Api::expect_error(
            self.api
                .request(Method::PUT, &other_path, Some(&other.token))
                .json(&forbidden),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        other_update["tiles"]
            .as_array_mut()
            .context("The dashboard tiles are not an array")?
            .truncate(2);
        other_update["tiles"][0]["uuid"] = json!(uuid::Uuid::new_v4());
        other_update["tiles"][1]["uuid"] = json!(uuid::Uuid::new_v4());
        Api::expect(
            self.api
                .request(Method::PUT, &other_path, Some(&other.token))
                .json(&other_update),
            StatusCode::OK,
        )
        .await?;
        Api::expect(
            self.api
                .request(Method::DELETE, "/permissions", Some(&account.token))
                .query(&[
                    ("agent_uuid", other.uuid.as_str()),
                    ("resource_uuid", output.uuid.as_str()),
                ]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let revoked = self.api.get(&other_data, Some(&other.token)).await?;
        ensure!(
            revoked["tiles"][0]["series"][0]["error"].is_string()
                && revoked["tiles"][0]["series"][0]["points"] == json!([]),
            "Saved tiles must re-check access after revocation"
        );
        Api::expect(
            self.api
                .request(Method::GET, &output_binding, Some(&other.token)),
            StatusCode::FORBIDDEN,
        )
        .await?;
        Ok(())
    }

    async fn check_dashboard_import(
        &self,
        token: &str,
        output: &str,
        input: &str,
        existing_tile: uuid::Uuid,
    ) -> Result<()> {
        let source_slot = uuid::Uuid::new_v4();
        let control_slot = uuid::Uuid::new_v4();
        let mut imported = json!({
            "name": self.name('g'), "time_range_seconds": 3600, "refresh_seconds": 15,
            "tiles": [{
                "uuid": existing_tile, "title": "Portable history", "type": "table",
                "x": -4, "y": -2, "w": 8, "h": 4,
                "sources": [{"unit_io_uuid": source_slot, "last_only": true,
                    "field_path": "state.memory.free"}],
                "pending_bindings": [{"key": source_slot, "direction": "Output",
                    "topic": "output_counter", "repository_name": "Universal Test Unit"}]
            }, {
                "uuid": uuid::Uuid::new_v4(), "title": "Portable control", "type": "controls",
                "x": 4, "y": -2, "w": 8, "h": 4, "sources": [],
                "control": {"unit_io_uuid": control_slot, "mode": "buttons", "buttons": [{
                    "label": "Set counter", "payload": "5",
                    "linked_commands": [{"unit_io_uuid": input, "payload": "6"}]
                }]},
                "pending_bindings": [{"key": control_slot, "direction": "Input",
                    "topic": "bounded_counter"}]
            }]
        });
        let request = || {
            self.api
                .request(Method::POST, "/dashboards/import", Some(token))
        };
        Api::expect_error(
            request().json(&imported),
            StatusCode::UNPROCESSABLE_ENTITY,
            "DASHBOARD_SETTINGS_INVALID",
        )
        .await?;
        imported["tiles"][0]["uuid"] = json!(uuid::Uuid::new_v4());
        let padded = |value: &Value| format!("{}{value}", " ".repeat(512 * 1024));
        let created = Api::json(
            request()
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(padded(&imported)),
            StatusCode::CREATED,
        )
        .await?;
        let path = format!("/dashboards/{}", Api::field(&created, "uuid")?);
        self.track(Cleanup::Resource {
            path: path.clone(),
            token: token.to_owned(),
        });
        let stored = self.api.get(&path, Some(token)).await?;
        ensure!(
            stored == created,
            "The imported dashboard did not round trip"
        );
        ensure!(
            stored["tiles"][0]["sources"] == imported["tiles"][0]["sources"]
                && stored["tiles"][0]["pending_bindings"]
                    == imported["tiles"][0]["pending_bindings"]
                && stored["tiles"][1]["control"] == imported["tiles"][1]["control"]
                && stored["tiles"][1]["pending_bindings"]
                    == imported["tiles"][1]["pending_bindings"],
            "Import lost pending source or linked control settings"
        );
        let data_path = format!("{path}/data");
        let data = self.api.get(&data_path, Some(token)).await?;
        ensure!(data["tiles"] == json!([]), "Unresolved tiles returned data");

        imported["revision"] = stored["revision"].clone();
        imported["tiles"][0]["pending_bindings"] = json!([]);
        imported["tiles"][0]["sources"][0]["unit_io_uuid"] = json!(output);
        Api::expect(
            self.api
                .request(Method::PUT, &path, Some(token))
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(padded(&imported)),
            StatusCode::OK,
        )
        .await?;
        let resolved = self.api.get(&path, Some(token)).await?;
        let data = self.api.get(&data_path, Some(token)).await?;
        ensure!(
            resolved["tiles"][0].get("pending_bindings").is_none()
                && resolved["tiles"][0]["sources"] == imported["tiles"][0]["sources"]
                && resolved["tiles"][1]["pending_bindings"]
                    == imported["tiles"][1]["pending_bindings"]
                && data["tiles"][0]["series"][0]["unit_io_uuid"] == output,
            "Rebinding failed to activate the source without changing other pending tiles"
        );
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

    pub(super) async fn check_prometheus(&self) -> Result<()> {
        let base = self.api.base()?;
        let account = self.account('m').await?;
        let path = format!("/users/{}", account.uuid);
        let route = format!(
            "handler=\"{}/users/{{uuid}}\"",
            base.path().trim_end_matches('/')
        );
        let labels = format!("{route},method=\"GET\"");
        let scrape = || async {
            let response = Api::expect(
                self.api.request(Method::GET, "/metrics", None),
                StatusCode::OK,
            )
            .await?;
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
        let counters = ["2xx", "4xx"]
            .map(|status| format!("http_requests_total{{{labels},status=\"{status}\"}}"));
        let counts = [
            metric(&before, &counters[0])?,
            metric(&before, &counters[1])?,
        ];
        let after = Api::wait(
            Duration::from_secs(15),
            "Prometheus did not refresh the request counters on the matched route",
            scrape,
            |report| {
                counters.iter().zip(counts).all(|(selector, count)| {
                    metric(report, selector).is_ok_and(|value| value >= count + 1.0)
                })
            },
        )
        .await?;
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
