use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::task::spawn_blocking;

use crate::use_cases::telemetry::{buffers::PendingTelemetry, process_message::TelemetryWrite};

struct JournalFiles {
    directory: PathBuf,
    journal: PathBuf,
    _lock: File,
}

pub(crate) struct TelemetrySpool {
    files: Arc<JournalFiles>,
    bytes: u64,
    appended: bool,
}

#[derive(Default)]
pub(crate) struct SpoolReplay {
    pub pending: PendingTelemetry,
    pub queued: Vec<TelemetryWrite>,
}

#[derive(Deserialize)]
enum Entry {
    Checkpoint(Box<PendingTelemetry>),
    Writes(Vec<TelemetryWrite>),
}

#[derive(Serialize)]
enum EntryRef<'a> {
    Checkpoint(&'a PendingTelemetry),
    Writes(&'a [TelemetryWrite]),
}

impl TelemetrySpool {
    const APPEND_LIMIT: u64 = 128 * 1024 * 1024;
    const FILE_LIMIT: u64 = 256 * 1024 * 1024;

    pub async fn open(cache: PathBuf, domain: String) -> Result<(Self, SpoolReplay)> {
        spawn_blocking(move || Self::load(&cache, &domain))
            .await
            .context("Join DataPipe spool initialization")?
    }

    fn load(cache: &Path, domain: &str) -> Result<(Self, SpoolReplay)> {
        let directory = cache.join(format!(".datapipe-{:x}", Sha256::digest(domain.as_bytes())));
        fs::create_dir_all(&directory).context("Create DataPipe spool directory")?;
        File::open(cache)?.sync_all()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("lock"))?;
        lock.try_lock().context("Lock DataPipe spool")?;
        let journal = directory.join("telemetry-v1.jsonl");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&journal)?;
        File::open(&directory)?.sync_all()?;
        let length = file.metadata()?.len();
        ensure!(
            length <= Self::FILE_LIMIT,
            "DataPipe spool exceeds its limit"
        );

        let mut reader = BufReader::new(&file);
        let mut line = Vec::new();
        let mut bytes = 0;
        let mut replay = SpoolReplay::default();
        let mut appended = false;
        loop {
            line.clear();
            let read = reader.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            if !line.ends_with(b"\n") {
                file.set_len(bytes)?;
                file.sync_data()?;
                break;
            }
            match serde_json::from_slice(&line).context("Read DataPipe spool entry")? {
                Entry::Checkpoint(state) => {
                    ensure!(bytes == 0, "Misplaced DataPipe spool checkpoint");
                    replay.pending = *state;
                }
                Entry::Writes(writes) => {
                    if replay.pending.prepared() {
                        replay.queued.extend(writes);
                    } else {
                        for write in writes {
                            replay.pending.add(write);
                        }
                    }
                    appended = true;
                }
            }
            bytes += read as u64;
        }
        Ok((
            Self {
                files: Arc::new(JournalFiles {
                    directory,
                    journal,
                    _lock: lock,
                }),
                bytes,
                appended,
            },
            replay,
        ))
    }

    pub fn has_appended(&self) -> bool {
        self.appended
    }

    pub async fn append(
        &mut self,
        writes: Vec<TelemetryWrite>,
    ) -> Result<(Vec<TelemetryWrite>, bool)> {
        let files = self.files.clone();
        let offset = self.bytes;
        let (writes, written) = spawn_blocking(move || {
            let mut data = serde_json::to_vec(&EntryRef::Writes(&writes))?;
            data.push(b'\n');
            let size = data.len() as u64;
            ensure!(
                size <= Self::APPEND_LIMIT,
                "DataPipe write batch exceeds spool capacity"
            );
            if offset + size > Self::APPEND_LIMIT {
                return Ok((writes, 0));
            }
            let mut file = OpenOptions::new().append(true).open(&files.journal)?;
            file.write_all(&data)?;
            file.sync_data()?;
            Ok((writes, size))
        })
        .await
        .context("Join DataPipe spool append")??;
        self.bytes += written;
        self.appended |= written != 0;
        Ok((writes, written != 0))
    }

    pub async fn checkpoint(&mut self, pending: &PendingTelemetry) -> Result<()> {
        let mut data = serde_json::to_vec(&EntryRef::Checkpoint(pending))?;
        data.push(b'\n');
        let size = data.len() as u64;
        ensure!(
            size <= Self::FILE_LIMIT,
            "DataPipe checkpoint exceeds spool capacity"
        );
        let files = self.files.clone();
        spawn_blocking(move || {
            let temporary = files.directory.join("telemetry-v1.tmp");
            let mut file = File::create(&temporary)?;
            file.write_all(&data)?;
            file.sync_all()?;
            fs::rename(temporary, &files.journal)?;
            File::open(&files.directory)?.sync_all()?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("Join DataPipe spool checkpoint")??;
        self.bytes = size;
        self.appended = false;
        Ok(())
    }
}
