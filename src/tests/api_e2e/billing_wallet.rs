use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use openssl::rand::rand_bytes;
use reqwest::{Method, StatusCode};
use secp256k1::{Message, Secp256k1, SecretKey};
use serde_json::json;
use sha3::{Digest, Keccak256};

use super::{Run, client::Api};

fn sign(key: &SecretKey, message: &str) -> String {
    let payload = format!("\x19Ethereum Signed Message:\n{}{message}", message.len());
    let digest = Message::from_digest(Keccak256::digest(payload.as_bytes()).into());
    let (id, signature) = Secp256k1::new()
        .sign_ecdsa_recoverable(digest, key)
        .serialize_compact();
    format!("0x{}{:02x}", hex::encode(signature), i32::from(id) + 27)
}

impl Run {
    pub(super) async fn check_billing_wallet(&self) -> Result<()> {
        self.with_billing_fixture(self.exercise_wallet()).await
    }

    async fn exercise_wallet(&self) -> Result<()> {
        const CHALLENGE: &str = "/billing/wallet/challenge";
        const BIND: &str = "/billing/wallet/bind";

        let account = self.account('w').await?;
        let other = self.account('v').await?;
        let mut bytes = [0; 32];
        rand_bytes(&mut bytes)?;
        let key = SecretKey::from_byte_array(bytes)?;
        let public = key.public_key(&Secp256k1::new()).serialize_uncompressed();
        let address = format!("0x{}", hex::encode(&Keccak256::digest(&public[1..])[12..]));
        let challenge = |token: Option<&str>, address: &str| {
            self.api
                .request(Method::POST, CHALLENGE, token)
                .json(&json!({"eth_address": address}))
        };
        let bind = |token: &str, signature: &str| {
            self.api
                .request(Method::POST, BIND, Some(token))
                .json(&json!({"eth_address": address, "signature": signature}))
        };
        Api::expect(challenge(None, &address), StatusCode::FORBIDDEN).await?;
        for request in [
            challenge(Some(&account.token), &address),
            bind(&account.token, &sign(&key, "no challenge")),
        ] {
            Api::expect_error(request, StatusCode::METHOD_NOT_ALLOWED, "FEATURE_DISABLED").await?;
        }
        self.enable_test_billing().await?;
        Api::expect_error(
            challenge(Some(&account.token), "0x1234"),
            StatusCode::UNPROCESSABLE_ENTITY,
            "USER_ETHEREUM_ADDRESS_INVALID",
        )
        .await?;

        let request = Api::json(challenge(Some(&account.token), &address), StatusCode::OK).await?;
        let message = Api::field(&request, "message")?;
        ensure!(
            message.contains(&account.uuid)
                && message.contains(&account.key.hash)
                && message.contains(&address)
                && DateTime::parse_from_rfc3339(Api::field(&request, "expires_at")?)? > Utc::now(),
            "Invalid wallet challenge"
        );
        let signature = sign(&key, message);
        self.patch_billing_settings(json!({"pu_ff_billing_enable":false}))
            .await?;
        Api::expect_error(
            bind(&account.token, &signature),
            StatusCode::METHOD_NOT_ALLOWED,
            "FEATURE_DISABLED",
        )
        .await?;
        ensure!(
            self.api.get("/billing", Some(&account.token)).await?["eth_address"].is_null(),
            "Disabled billing linked a wallet"
        );
        self.enable_test_billing().await?;
        Api::expect_error(
            bind(&other.token, &signature),
            StatusCode::FORBIDDEN,
            "ACCESS_CHALLENGE_USED_OR_EXPIRED",
        )
        .await?;
        let linked = Api::json(bind(&account.token, &signature), StatusCode::OK).await?;
        ensure!(
            linked["eth_address"] == address,
            "Unexpected linked address"
        );
        DateTime::parse_from_rfc3339(Api::field(&linked, "eth_bound_at")?)?;
        Api::expect_error(
            bind(&account.token, &signature),
            StatusCode::FORBIDDEN,
            "ACCESS_CHALLENGE_USED_OR_EXPIRED",
        )
        .await?;
        Api::expect_error(
            challenge(Some(&account.token), &address),
            StatusCode::UNPROCESSABLE_ENTITY,
            "USER_ETHEREUM_ALREADY_BOUND",
        )
        .await?;
        Api::json(challenge(Some(&other.token), &address), StatusCode::OK).await?;
        Api::expect_error(
            bind(&other.token, &signature),
            StatusCode::FORBIDDEN,
            "ACCESS_SIGNATURE_MISMATCH",
        )
        .await?;
        let next = Api::json(challenge(Some(&other.token), &address), StatusCode::OK).await?;
        let other_signature = sign(&key, Api::field(&next, "message")?);
        Api::expect_error(
            bind(&other.token, &other_signature),
            StatusCode::UNPROCESSABLE_ENTITY,
            "USER_ETHEREUM_ALREADY_BOUND",
        )
        .await?;
        rand_bytes(&mut bytes)?;
        let replacement_key = SecretKey::from_byte_array(bytes)?;
        let public = replacement_key
            .public_key(&Secp256k1::new())
            .serialize_uncompressed();
        let replacement = format!("0x{}", hex::encode(&Keccak256::digest(&public[1..])[12..]));
        let replace = |signature: &str| {
            self.api
                .request(Method::POST, BIND, Some(&account.token))
                .json(&json!({"eth_address": replacement, "signature": signature}))
        };
        let before = self.api.get("/billing", Some(&account.token)).await?;
        let request = Api::json(
            challenge(Some(&account.token), &replacement),
            StatusCode::OK,
        )
        .await?;
        let message = Api::field(&request, "message")?;
        ensure!(
            message.contains(&address) && message.contains(&replacement),
            "Wallet change must name both addresses"
        );
        Api::expect_error(
            replace(&sign(&key, message)),
            StatusCode::FORBIDDEN,
            "ACCESS_SIGNATURE_MISMATCH",
        )
        .await?;
        ensure!(
            self.api.get("/billing", Some(&account.token)).await?["eth_address"] == address,
            "Failed proof changed the wallet"
        );
        let request = Api::json(
            challenge(Some(&account.token), &replacement),
            StatusCode::OK,
        )
        .await?;
        let signature = sign(&replacement_key, Api::field(&request, "message")?);
        let changed = Api::json(replace(&signature), StatusCode::OK).await?;
        let after = self.api.get("/billing", Some(&account.token)).await?;
        ensure!(
            changed["eth_address"] == replacement
                && after["eth_address"] == replacement
                && before["main_balance_wei"] == after["main_balance_wei"],
            "Replacement changed the account balance or failed"
        );
        Api::expect_error(
            replace(&signature),
            StatusCode::FORBIDDEN,
            "ACCESS_CHALLENGE_USED_OR_EXPIRED",
        )
        .await?;
        Ok(())
    }
}
