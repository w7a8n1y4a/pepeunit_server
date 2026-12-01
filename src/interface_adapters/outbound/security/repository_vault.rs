use std::sync::Arc;

use anyhow::{Context, anyhow};

use super::text_cipher::AesGcmTextCipher;
use crate::entities::repositories::RepositoryCredentials;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::RepositoryCredentialVault;

#[derive(Clone)]
pub struct EncryptedRepositoryVault(Option<Arc<AesGcmTextCipher>>);

impl EncryptedRepositoryVault {
    pub fn new(cipher: Option<AesGcmTextCipher>) -> Self {
        Self(cipher.map(Arc::new))
    }
}

impl RepositoryCredentialVault for EncryptedRepositoryVault {
    fn seal(&self, entries: &RepositoryCredentials) -> Result<String, ApplicationError> {
        let cipher = self
            .0
            .as_ref()
            .context("No repository encryption key configured")?;
        let clear = serde_json::to_vec(entries).context("Encode repository credentials")?;
        Ok(cipher.encrypt(&clear)?)
    }

    fn open(&self, encrypted: Option<&str>) -> Result<RepositoryCredentials, ApplicationError> {
        let Some(encrypted) = encrypted.filter(|text| !text.is_empty()) else {
            return Ok(RepositoryCredentials::default());
        };
        let cipher = self
            .0
            .as_ref()
            .context("No repository encryption key configured")?;
        let clear = cipher.decrypt(encrypted)?;
        match serde_json::from_slice(&clear) {
            Ok(credentials) => Ok(credentials),
            Err(error) if error.is_syntax() || error.is_eof() => Err(Fault::json_invalid(
                ErrorCode::RepoCredentialsJsonInvalid,
                "Data Cipher credentials private repository is invalid",
            )
            .into()),
            Err(_) => Err(anyhow!("Invalid repository credentials structure").into()),
        }
    }
}
