use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{
    pkey::{KeyType, PKey},
    sign::Verifier,
};
use sha2::{Digest, Sha256};

use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::Fault;
use crate::use_cases::identity::login::VerifyIdentitySignature;
use crate::use_cases::identity::registration::{IdentityEnrollment, PublicIdentity};

pub struct Mldsa87;

impl Mldsa87 {
    const PUBLIC_KEY_SIZE: usize = 2592;
    const SIGNATURE_SIZE: usize = 4627;
    const SIGNATURE_BASE64_SIZE: usize = Self::SIGNATURE_SIZE.div_ceil(3) * 4;

    fn matches(public_key: &[u8], challenge: &[u8], signature: &[u8]) -> Result<bool> {
        let key = PKey::public_key_from_raw_bytes_ex(None, KeyType::ML_DSA_87, None, public_key)?;
        let mut verifier = Verifier::new_without_digest(&key)?;
        Ok(verifier.verify_oneshot(signature, challenge)?)
    }
}

impl IdentityEnrollment for Mldsa87 {
    fn canonical_key(&self, key: &str) -> Result<PublicIdentity, Fault> {
        let invalid =
            || Fault::user_invalid(ErrorCode::UserPublicKeyInvalid, "Public key is not correct");
        let bytes = STANDARD.decode(key.trim()).map_err(|_| invalid())?;
        if bytes.len() != Self::PUBLIC_KEY_SIZE {
            return Err(invalid());
        }
        PKey::public_key_from_raw_bytes_ex(None, KeyType::ML_DSA_87, None, &bytes)
            .map_err(|_| invalid())?;
        Ok(PublicIdentity {
            key: STANDARD.encode(&bytes),
            digest: format!("{:x}", Sha256::digest(&bytes)),
        })
    }
}

impl VerifyIdentitySignature for Mldsa87 {
    async fn verify(&self, public_key: &str, challenge: &str, signature: &str) -> Result<bool> {
        if signature.len() != Self::SIGNATURE_BASE64_SIZE {
            return Ok(false);
        }
        let (Ok(public_key), Ok(signature)) =
            (STANDARD.decode(public_key), STANDARD.decode(signature))
        else {
            return Ok(false);
        };
        if public_key.len() != Self::PUBLIC_KEY_SIZE || signature.len() != Self::SIGNATURE_SIZE {
            return Ok(false);
        }
        let challenge = challenge.as_bytes().to_owned();
        tokio::task::spawn_blocking(move || {
            Self::matches(&public_key, &challenge, &signature).unwrap_or(false)
        })
        .await
        .context("Verify login signature")
    }
}
