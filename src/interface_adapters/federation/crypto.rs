use crate::use_cases::federation::protocol::Timing;
use anyhow::{Context, Result, ensure};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as URL},
};
use openssl::{
    pkey::{KeyType, PKey, Private},
    rand::rand_priv_bytes,
    sign::{Signer, Verifier},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::Path,
};
use uuid::Uuid;

pub(crate) struct Identity {
    key: PKey<Private>,
    pub public: Vec<u8>,
    pub hash: String,
}
pub(super) fn digest(key: &[u8]) -> String {
    format!("{:x}", Sha256::digest(key))
}
pub(super) fn random() -> Result<Vec<u8>> {
    let mut challenge = vec![0; 32];
    rand_priv_bytes(&mut challenge)?;
    Ok(challenge)
}

pub(super) fn verify(key: &[u8], data: &[u8], signature: &[u8]) -> bool {
    if key.len() != 2592 || signature.len() != 4627 {
        return false;
    }
    let Ok(key) = PKey::public_key_from_raw_bytes_ex(None, KeyType::ML_DSA_87, None, key) else {
        return false;
    };
    Verifier::new_without_digest(&key)
        .and_then(|mut v| v.verify_oneshot(signature, data))
        .unwrap_or(false)
}
impl Identity {
    pub(crate) fn generate(path: &Path) -> Result<bool> {
        match path.symlink_metadata() {
            Ok(_) => return Self::load(path).map(|_| false),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let parent = path.parent().context("Invalid federation key path")?;
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        fs::create_dir_all(parent)?;
        let key = PKey::private_key_from_seed(None, KeyType::ML_DSA_87, None, &random()?)?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tmp.as_file()
                .set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        tmp.write_all(&key.private_key_to_pem_pkcs8()?)?;
        tmp.as_file().sync_all()?;
        match tmp.persist_noclobber(path) {
            Ok(_) => Ok(true),
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                Self::load(path).map(|_| false)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn load(path: &Path) -> Result<Self> {
        Self::read(path).with_context(|| format!(
            "Cannot load federation private key at {}. Restore this instance's original key or run `make federation-key` for a new instance.",
            path.display()
        ))
    }

    fn read(path: &Path) -> Result<Self> {
        ensure!(
            path.symlink_metadata()?.is_file(),
            "Expected a regular key file"
        );
        let key = PKey::private_key_from_pem_passphrase(&fs::read(path)?, b"")
            .context("Invalid federation private key PEM")?;
        ensure!(
            key.is_a(KeyType::ML_DSA_87),
            "Federation requires an ML-DSA-87 private key"
        );
        let public = key.raw_public_key()?;
        Ok(Self {
            hash: digest(&public),
            public,
            key,
        })
    }
    pub fn sign(&self, data: &[u8]) -> Result<Vec<u8>> {
        Ok(Signer::new_without_digest(&self.key)?.sign_oneshot_to_vec(data)?)
    }
    pub fn invite(&self, to: &str, now: i64, time: Timing) -> Result<String> {
        let header = URL.encode(br#"{"alg":"ML-DSA-87","typ":"JWT"}"#);
        let claims = Invite {
            iss: self.hash.clone(),
            aud: to.into(),
            jti: Uuid::new_v4(),
            purpose: "Exchange".into(),
            protocol_version: "V1".into(),
            iat: now,
            exp: now + time.grpc_timeout.min(10.) as i64,
        };
        let input = format!("{header}.{}", URL.encode(serde_json::to_vec(&claims)?));
        Ok(format!(
            "{input}.{}",
            URL.encode(self.sign(input.as_bytes())?)
        ))
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Invite {
    pub iss: String,
    pub aud: String,
    pub jti: Uuid,
    pub purpose: String,
    pub protocol_version: String,
    pub iat: i64,
    pub exp: i64,
}
impl Invite {
    pub fn decode(jwt: &str, own: &str, now_ms: i64, t: Timing) -> Result<Self> {
        ensure!(jwt.len() <= 12_000, "InvalidFrame");
        let (header, tail) = jwt.split_once('.').context("InvalidFrame")?;
        let (payload, _) = tail.split_once('.').context("InvalidFrame")?;
        let header: Value = serde_json::from_slice(&URL.decode(header)?)?;
        ensure!(
            header == json!({"alg":"ML-DSA-87","typ":"JWT"}),
            "InvalidSignature"
        );
        let claims: Self = serde_json::from_slice(&URL.decode(payload)?)?;
        ensure!(
            claims.aud == own
                && claims.purpose == "Exchange"
                && claims.iss != own
                && (1..=10).contains(&claims.exp.saturating_sub(claims.iat))
                && claims.iat.saturating_mul(1000) <= now_ms + t.tolerance_ms()
                && claims.exp.saturating_mul(1000) > now_ms,
            "InvalidSignature"
        );
        Ok(claims)
    }
    pub fn verify(jwt: &str, key: &[u8]) -> Result<()> {
        let (input, sig) = jwt.rsplit_once('.').context("InvalidSignature")?;
        ensure!(
            verify(key, input.as_bytes(), &URL.decode(sig)?),
            "InvalidSignature"
        );
        Ok(())
    }
    pub fn acceptance(jwt: &str, version: &str) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&json!([
            "ExchangeAccept",
            jwt.split('.').nth(1).context("InvalidFrame")?,
            version
        ]))?)
    }
}

pub(super) fn announce(method: &str, request: &Value, response: &Value) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&json!([method, request, response]))?)
}
pub(super) fn key_field(obj: &mut Value, public: &[u8], hash: &str) {
    if public.is_empty() {
        obj["instance_key_hash"] = json!(hash)
    } else {
        obj["public_key"] = json!(STANDARD.encode(public))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn timing() -> Timing {
        Timing {
            enabled: true,
            grpc_timeout: 30.,
            unit_io_ttl: 20.,
            ntp_tolerance: 1.,
            federation_publication_interval: 28800.,
        }
    }
    #[test]
    fn exchange_identity_survives_restart_and_checks_key_audience_and_time() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("instance.pem");
        let receiver_path = directory.path().join("receiver.pem");
        assert!(Identity::generate(&path)?);
        assert!(Identity::generate(&receiver_path)?);
        let sender = Identity::load(&path)?;
        let receiver = Identity::load(&receiver_path)?;
        let reopened = Identity::load(&path)?;
        assert_eq!(sender.hash, reopened.hash);
        let token = sender.invite(&receiver.hash, 1_000, timing())?;
        let claims = Invite::decode(&token, &receiver.hash, 1_000_000, timing())?;
        assert_eq!(claims.iss, sender.hash);
        assert_eq!(claims.exp, 1_010);
        Invite::verify(&token, &reopened.public)?;
        assert!(Invite::verify(&token, &receiver.public).is_err());
        assert!(Invite::decode(&token, &sender.hash, 1_000_000, timing()).is_err());
        assert!(Invite::decode(&token, &receiver.hash, 998_999, timing()).is_err());
        assert!(Invite::decode(&token, &receiver.hash, 1_010_000, timing()).is_err());
        let signed = Invite::acceptance(&token, "V1")?;
        let sig = receiver.sign(&signed)?;
        assert!(verify(&receiver.public, &signed, &sig));
        assert!(!verify(
            &receiver.public,
            &Invite::acceptance(&token, "V2")?,
            &sig
        ));
        Ok(())
    }
}
