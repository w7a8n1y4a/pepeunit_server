use std::time::Duration;

use anyhow::{Result, ensure};
use bytes::Bytes;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Run,
    client::Api,
    devices::Device,
    mqtt::{Topic, UnitConnection},
};

impl Run {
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
        let new_device = || async {
            let unit = self.unit(&user, &repo, "Private").await?;
            Device::configure(&self.api, &user.token, &unit).await
        };
        let source = new_device().await?;
        let relay = new_device().await?;
        let sink = new_device().await?;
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
}
