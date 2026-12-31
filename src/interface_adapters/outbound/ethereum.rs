pub(crate) mod rpc;
pub use rpc::EthereumRpc;

use std::time::Duration;

use moka::sync::Cache;
use secp256k1::{
    Message, Secp256k1,
    ecdsa::{RecoverableSignature, RecoveryId},
};
use sha3::{Digest, Keccak256};
use uuid::Uuid;

use crate::use_cases::ethereum::{WalletChallenge, WalletSignatures};

pub struct WalletProofs(Cache<Uuid, WalletChallenge>);

impl Default for WalletProofs {
    fn default() -> Self {
        Self(
            Cache::builder()
                .max_capacity(8192)
                .time_to_live(Duration::from_secs(WalletChallenge::TTL_SECONDS))
                .build(),
        )
    }
}

impl WalletProofs {
    fn signer(message: &str, signature: &str) -> Option<String> {
        let mut bytes = [0; 65];
        hex::decode_to_slice(signature.trim().strip_prefix("0x")?, &mut bytes).ok()?;
        let recovery_id = match bytes[64] {
            0 | 27 => RecoveryId::Zero,
            1 | 28 => RecoveryId::One,
            _ => return None,
        };
        let signature = RecoverableSignature::from_compact(&bytes[..64], recovery_id).ok()?;
        let hash = Keccak256::new()
            .chain_update(format!("\x19Ethereum Signed Message:\n{}", message.len()))
            .chain_update(message.as_bytes())
            .finalize();
        let key = Secp256k1::verification_only()
            .recover_ecdsa(Message::from_digest(hash.into()), &signature)
            .ok()?;
        let digest = Keccak256::digest(&key.serialize_uncompressed()[1..]);
        Some(format!("0x{}", hex::encode(&digest[12..])))
    }
}

impl WalletSignatures for WalletProofs {
    fn issue(&self, user: Uuid, challenge: WalletChallenge) {
        self.0.insert(user, challenge);
    }

    fn take(&self, user: Uuid) -> Option<WalletChallenge> {
        self.0.remove(&user)
    }

    fn verify(&self, challenge: &WalletChallenge, signature: &str) -> bool {
        Self::signer(&challenge.message, signature).as_deref() == Some(&challenge.address)
    }
}
