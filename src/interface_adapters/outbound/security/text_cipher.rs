use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{
    rand::rand_bytes,
    symm::{Cipher, decrypt_aead, encrypt_aead},
};

use crate::use_cases::devices::unit::UnitStateCipher;

#[derive(Clone)]
pub struct AesGcmTextCipher {
    key: Vec<u8>,
    cipher: Cipher,
}

impl AesGcmTextCipher {
    const NONCE_BYTES: usize = 12;
    const TAG_BYTES: usize = 16;

    pub fn new(key: &str) -> Result<Self> {
        let key = STANDARD.decode(key).context("Decode AES key")?;
        let cipher = match key.len() {
            16 => Cipher::aes_128_gcm(),
            24 => Cipher::aes_192_gcm(),
            32 => Cipher::aes_256_gcm(),
            _ => bail!("AES key must be 16, 24, or 32 bytes"),
        };
        Ok(Self { key, cipher })
    }

    pub fn decrypt(&self, envelope: &str) -> Result<Vec<u8>> {
        let (nonce, cipher) = envelope.split_once('.').context("Read AES-GCM envelope")?;
        let nonce = STANDARD.decode(nonce).context("Decode AES-GCM nonce")?;
        let cipher = STANDARD
            .decode(cipher)
            .context("Decode AES-GCM ciphertext")?;
        ensure!(
            nonce.len() == Self::NONCE_BYTES && cipher.len() >= Self::TAG_BYTES,
            "Invalid AES-GCM envelope size"
        );
        let (cipher, tag) = cipher.split_at(cipher.len() - Self::TAG_BYTES);
        decrypt_aead(self.cipher, &self.key, Some(&nonce), &[], cipher, tag)
            .context("Decrypt AES-GCM ciphertext")
    }

    pub fn encrypt(&self, plaintext: &[u8]) -> Result<String> {
        let mut nonce = [0; Self::NONCE_BYTES];
        rand_bytes(&mut nonce).context("Generate AES-GCM nonce")?;
        let mut tag = [0; Self::TAG_BYTES];
        let mut ciphertext = encrypt_aead(
            self.cipher,
            &self.key,
            Some(&nonce),
            &[],
            plaintext,
            &mut tag,
        )
        .context("Encrypt AES-GCM plaintext")?;
        ciphertext.extend_from_slice(&tag);
        Ok(format!(
            "{}.{}",
            STANDARD.encode(nonce),
            STANDARD.encode(ciphertext)
        ))
    }
}

impl UnitStateCipher for Option<AesGcmTextCipher> {
    fn encrypt(&self, plain: &str) -> Result<String> {
        self.as_ref()
            .context("No instance encryption key configured")?
            .encrypt(plain.as_bytes())
    }

    fn decrypt(&self, encrypted: &str) -> Result<String> {
        let bytes = self
            .as_ref()
            .context("No instance encryption key configured")?
            .decrypt(encrypted)?;
        String::from_utf8(bytes).context("Decode encrypted Unit state as UTF-8")
    }
}
