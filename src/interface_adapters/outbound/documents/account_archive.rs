mod cms;

use crate::use_cases::errors::ApplicationError;
use crate::{
    entities::account_migration::AccountArchive,
    use_cases::account_migration::{ArchiveCodec, EncryptedArchive, invalid, too_large},
};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, bufread::GzDecoder, write::GzEncoder};
use std::io::{Read, Write};

#[derive(Clone, Copy)]
pub struct AccountDocuments;

const NAME: &str = "account.json";
const MAX: usize = AccountArchive::MAX_BYTES;

struct LimitedJson(Vec<u8>);
impl Write for LimitedJson {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.0.len() + buf.len() > MAX {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AccountDocuments {
    pub(crate) fn encode(data: &AccountArchive) -> Result<EncryptedArchive, ApplicationError> {
        let mut json = LimitedJson(Vec::new());
        serde_json::to_writer(&mut json, data).map_err(|_| too_large())?;
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
        let mut header = tar::Header::new_ustar();
        header.set_mode(0o600);
        header.set_size(json.0.len() as u64);
        tar.append_data(&mut header, NAME, &json.0[..])
            .context("Archive account document")?;
        let gzip = tar
            .into_inner()
            .context("Finish account tar")?
            .finish()
            .context("Compress account tar")?;
        let (file, key) = cms::encrypt(&gzip)?;
        if file.len() > MAX {
            return Err(too_large().into());
        }
        Ok(EncryptedArchive { file, key })
    }
    pub(crate) fn decode(file: &[u8], key: &str) -> Result<AccountArchive, ApplicationError> {
        if file.len() > MAX {
            return Err(too_large().into());
        }
        let gzip = cms::decrypt(file, key).map_err(|_| {
            invalid(
                "Archive decryption failed. Check that the file and key are from the same export",
            )
        })?;
        Self::read_document(&gzip).map_err(|_| {
            invalid("Invalid account archive contents. Export the account again").into()
        })
    }

    fn read_document(gzip: &[u8]) -> Result<AccountArchive> {
        let mut reader = GzDecoder::new(gzip);
        let mut raw = Vec::new();
        (&mut reader)
            .take((MAX + 1537) as u64)
            .read_to_end(&mut raw)?;
        ensure!(
            raw.len() <= MAX + 1536 && reader.into_inner().is_empty(),
            "Invalid archive size"
        );
        let mut tar = tar::Archive::new(&raw[..]);
        let mut entries = tar.entries()?.raw(true);
        let mut entry = entries.next().context("Missing account document")??;
        ensure!(
            entry.path_bytes().as_ref() == NAME.as_bytes()
                && entry.header().entry_type().is_file()
                && entry.size() <= MAX as u64,
            "Invalid account entry"
        );
        let len = entry.size() as usize;
        let archive: AccountArchive = serde_json::from_reader(&mut entry)?;
        let end = 512 + len;
        ensure!(
            entries.next().is_none()
                && raw.len() == end.next_multiple_of(512) + 1024
                && raw[end..].iter().all(|b| *b == 0),
            "Unexpected archive data"
        );
        Ok(archive)
    }
}

impl ArchiveCodec for AccountDocuments {
    async fn pack(&self, data: AccountArchive) -> Result<EncryptedArchive, ApplicationError> {
        tokio::task::spawn_blocking(move || Self::encode(&data))
            .await
            .context("Join account export")?
    }
    async fn unpack(&self, file: Vec<u8>, key: String) -> Result<AccountArchive, ApplicationError> {
        tokio::task::spawn_blocking(move || Self::decode(&file, &key))
            .await
            .context("Join account import")?
    }
}
