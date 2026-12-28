use super::{Api, ApiE2eEnvironment, Cleanup, Run, UserKey};
use crate::interface_adapters::federation::wire::{
    FederationMessage as Frame, Open, OpenLocalInstanceRequest as Hello,
    federation_client::FederationClient, federation_message::Payload,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as URL},
};
use chrono::Utc;
use openssl::{
    pkey::{KeyType, PKey, Public},
    sign::Verifier,
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    sync::mpsc,
    time::{Duration, sleep, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Streaming, transport::Channel};
use uuid::Uuid;

type Client = FederationClient<Channel>;

struct Local {
    key: UserKey,
    gateway: String,
    public: PKey<Public>,
    tx: mpsc::Sender<Frame>,
    stream: Streaming<Frame>,
}

fn verify(key: &PKey<Public>, document: &[u8], signature: &[u8]) -> Result<()> {
    ensure!(
        Verifier::new_without_digest(key)?.verify_oneshot(signature, document)?,
        "Gateway signature mismatch"
    );
    Ok(())
}

fn signed(key: &UserKey, data: &Value) -> Result<Vec<u8>> {
    Ok(STANDARD.decode(key.sign(&data.to_string())?)?)
}

fn invite(key: &UserKey, gateway: &str) -> Result<String> {
    let now = Utc::now().timestamp();
    let header = URL.encode(br#"{"alg":"ML-DSA-87","typ":"JWT"}"#);
    let claims = json!({"iss":key.hash,"aud":gateway,"jti":Uuid::new_v4(),"purpose":"Exchange","protocol_version":"V1","iat":now,"exp":now+10});
    let body = format!("{header}.{}", URL.encode(claims.to_string()));
    Ok(format!(
        "{body}.{}",
        URL.encode(STANDARD.decode(key.sign(&body)?)?)
    ))
}

async fn open(
    client: &mut Client,
    jwt: &str,
) -> Result<(mpsc::Sender<Frame>, Streaming<Frame>), tonic::Status> {
    let (tx, rx) = mpsc::channel(16);
    tx.send(Frame {
        payload: Some(Payload::Open(Open { jwt: jwt.into() })),
        ..Frame::default()
    })
    .await
    .map_err(|_| tonic::Status::cancelled("Exchange closed"))?;
    let stream = client.exchange(ReceiverStream::new(rx)).await?.into_inner();
    Ok((tx, stream))
}

fn card() -> Value {
    json!({
        "instance":{"version":"1.7.0","license":"AGPL-3.0-only","supported_protocol_versions":["V1"],
          "deprecated_protocol_versions":[],"feature_flags":{"pu_ff_federation_enable":true},
          "settings":{"pu_instance_grpc_timeout":10,"pu_instance_unit_io_ttl":20,"pu_instance_ntp_tolerance":1}},
        "time":{"instance_datetime":Utc::now(),"last_successful_start_datetime":Utc::now()},
        "state":{"user_count":13,"unit_count":21,"unit_io_count":42,"repo_count":3,"internal_link_count":2,"external_link_count":1,"trust_peer_count":1},
        "image_bin":""
    })
}

impl Local {
    async fn connect(run: &Run, client: &mut Client) -> Result<Self> {
        let key = UserKey::generate()?;
        let challenge = [*Uuid::new_v4().as_bytes(), *Uuid::new_v4().as_bytes()].concat();
        let hello = Hello {
            challenge: challenge.clone(),
            public_key: STANDARD.decode(&key.public_key)?,
            supported_protocol_versions: vec!["V1".into()],
            ..Hello::default()
        };
        let reply = client.open_local_instance(hello).await?.into_inner();
        let peer = run.local_peer(&key.hash).await?;
        let id = Uuid::parse_str(Api::field(&peer, "uuid")?)?;
        run.track(Cleanup::Peer(id));
        ensure!(
            peer["trust_status"] == "New" && peer["connected"] == false,
            "Local was trusted before proof"
        );
        let gateway = format!("{:x}", Sha256::digest(&reply.public_key));
        ensure!(
            gateway
                == run.api.get("/federation/summary", Some(&run.owner)).await?["instance_key_hash"]
                && reply.url == format!("https://{}", ApiE2eEnvironment::ISOLATED_GATEWAY)
                && reply.challenge.len() == 32
                && reply.supported_protocol_versions == ["V1"],
            "Unexpected Global identity"
        );
        let public =
            PKey::public_key_from_raw_bytes_ex(None, KeyType::ML_DSA_87, None, &reply.public_key)?;
        let mut document = json!(["OpenLocalInstance",{
            "challenge":STANDARD.encode(challenge),"supported_protocol_versions":["V1"],"deprecated_protocol_versions":[],"public_key":key.public_key
        },{
            "url":reply.url,"supported_protocol_versions":reply.supported_protocol_versions,"deprecated_protocol_versions":reply.deprecated_protocol_versions,
            "public_key":STANDARD.encode(reply.public_key),"challenge":STANDARD.encode(&reply.challenge)
        }]);
        verify(&public, document.to_string().as_bytes(), &reply.signature)?;
        document[2]["signature"] = json!(STANDARD.encode(reply.signature));
        let proof = Hello {
            challenge: reply.challenge,
            signature: signed(&key, &document)?,
            ..Hello::default()
        };
        client.open_local_instance(proof.clone()).await?;
        ensure!(
            client.open_local_instance(proof).await.unwrap_err().code() == Code::InvalidArgument,
            "Reused a consumed challenge"
        );
        let path = format!("/peers/{id}");
        let peer = run.local_peer(&key.hash).await?;
        ensure!(
            peer["trust_status"] == "Pending"
                && peer["relay_instance_key_hashes"] == json!([gateway]),
            "Local was not pending"
        );
        let jwt = invite(&key, &gateway)?;
        ensure!(
            open(client, &jwt).await.unwrap_err().code() == Code::PermissionDenied,
            "Exchange allowed before Trust"
        );
        let trust = |hash: &str| {
            run.api
                .request(Method::PATCH, &path, Some(&run.owner))
                .json(&json!({"trust_status":"Trust","instance_key_hash":hash}))
        };
        Api::expect_error(
            trust(&gateway),
            StatusCode::UNPROCESSABLE_ENTITY,
            "PEER_TRUST_STATUS_INVALID",
        )
        .await?;
        Api::expect(trust(&key.hash), StatusCode::OK).await?;
        let jwt = invite(&key, &gateway)?;
        let (tx, mut stream) = open(client, &jwt).await?;
        let first = stream.message().await?.context("Missing accept")?;
        let Some(Payload::Accept(accept)) = first.payload else {
            bail!("Expected Exchange.accept")
        };
        ensure!(
            accept.protocol_version == "V1"
                && first.route.is_empty()
                && first.request_id.is_empty()
                && first.command.is_empty(),
            "Unexpected Exchange version or envelope"
        );
        let payload = jwt.split('.').nth(1).context("Missing invitation")?;
        verify(
            &public,
            json!(["ExchangeAccept", payload, "V1"])
                .to_string()
                .as_bytes(),
            &accept.signature,
        )?;
        ensure!(
            open(client, &invite(&key, &gateway)?)
                .await
                .unwrap_err()
                .code()
                == Code::AlreadyExists,
            "Duplicate Exchange was accepted"
        );
        Ok(Self {
            key,
            gateway,
            public,
            tx,
            stream,
        })
    }

    async fn exchange_card(&mut self, local: &Value) -> Result<Value> {
        let request_id = Uuid::new_v4().to_string();
        let route = vec![self.key.hash.clone(), self.gateway.clone()];
        let document = json!({
            "command": "GetInstance", "request_id": request_id, "route": route, "request": local
        });
        self.tx
            .send(Frame {
                command: "GetInstance".into(),
                request_id: request_id.clone(),
                route,
                signature: signed(&self.key, &document)?,
                payload: Some(Payload::Request(serde_json::to_vec(local)?)),
            })
            .await?;
        loop {
            let frame = self
                .stream
                .message()
                .await?
                .context("Exchange closed before GetInstance reply")?;
            if frame.request_id != request_id {
                continue;
            }
            ensure!(
                frame.command == "GetInstance"
                    && frame.route == [self.gateway.as_str(), self.key.hash.as_str()],
                "Unexpected GetInstance response envelope"
            );
            let Some(Payload::Response(bytes)) = frame.payload else {
                bail!("Expected a GetInstance response")
            };
            let response: Value = serde_json::from_slice(&bytes)?;
            let document = json!({
                "command": frame.command, "request_id": request_id, "route": frame.route, "response": response
            });
            verify(
                &self.public,
                document.to_string().as_bytes(),
                &frame.signature,
            )?;
            ensure!(
                response["instance"]["url"]
                    == format!("https://{}", ApiE2eEnvironment::ISOLATED_GATEWAY)
                    && response["instance"]["supported_protocol_versions"] == json!(["V1"]),
                "Unexpected gateway instance card"
            );
            return Ok(response);
        }
    }
}

impl Run {
    async fn wait_for_gateway_invites(&self) -> Result<()> {
        let settings = self
            .api
            .get("/instance/settings", Some(&self.owner))
            .await?;
        let tolerance = settings["pu_instance_ntp_tolerance"]
            .as_f64()
            .context("Missing gateway NTP tolerance")?;
        let observed = chrono::DateTime::parse_from_rfc3339(Api::field(
            &self.instance["state"],
            "instance_datetime",
        )?)?;
        let first_iat = (observed.timestamp_millis() + (tolerance * 1000.) as i64) / 1000 + 1;
        let remaining = first_iat * 1000 - Utc::now().timestamp_millis();
        if remaining > 0 {
            sleep(Duration::from_millis(remaining as u64)).await;
        }
        Ok(())
    }

    async fn local_peer(&self, hash: &str) -> Result<Value> {
        let page = self.api.get("/peers", Some(&self.owner)).await?;
        page["peers"]
            .as_array()
            .context("Missing peer list")?
            .iter()
            .find(|row| row["instance_key_hash"] == hash)
            .cloned()
            .context("Local peer was not registered")
    }

    pub(super) async fn check_federation_exchange(&self) -> Result<()> {
        timeout(Api::EVENT_TIMEOUT, async {
            self.wait_for_gateway_invites().await?;
            let mut client =
                Client::connect(format!("http://{}", ApiE2eEnvironment::ISOLATED_GATEWAY)).await?;
            let mut local = Local::connect(self, &mut client).await?;
            let sent = card();
            let gateway = local.exchange_card(&sent).await?;
            ensure!(
                gateway["instance"]["feature_flags"] == self.instance["feature_flags"]
                    && gateway["state"]["user_count"]
                        .as_u64()
                        .is_some_and(|count| count > 0),
                "Missing local gateway flags or users"
            );
            let peer = self.local_peer(&local.key.hash).await?;
            ensure!(
                peer["trust_status"] == "Trust"
                    && peer["connected"] == true
                    && peer["state"] == sent,
                "Gateway did not retain the trusted peer's instance card"
            );
            let hash = Api::field(&peer, "instance_key_hash")?;
            drop(local);
            Api::wait(
                Api::EVENT_TIMEOUT,
                "Peer still connected after closing Exchange",
                || self.local_peer(hash),
                |peer| peer["trust_status"] == "Trust" && peer["connected"] == false,
            )
            .await?;
            let summary = self
                .api
                .get("/federation/summary", Some(&self.owner))
                .await?;
            for key in ["user_count", "unit_count", "unit_io_count"] {
                let local_count = gateway["state"][key]
                    .as_u64()
                    .context("Missing gateway count")?;
                let remote_count = sent["state"][key].as_u64().context("Missing peer count")?;
                ensure!(
                    summary[key] == local_count + remote_count,
                    "Invalid federation {key}"
                );
            }
            for key in ["repo_count", "internal_link_count", "external_link_count"] {
                ensure!(summary[key] == gateway["state"][key], "Invalid local {key}");
            }
            Ok(())
        })
        .await
        .context("Federation exchange timed out")?
    }
}
