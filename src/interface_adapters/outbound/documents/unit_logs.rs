use std::{
    fs,
    io::{BufWriter, Write},
    path::PathBuf,
};

use anyhow::{Context, Result};
use tempfile::{Builder, TempPath};

use crate::entities::telemetry::logs::UnitLog;
use crate::use_cases::devices::unit_logs::UnitLogWriter;

pub struct LocalUnitLogWriter(pub PathBuf);

impl UnitLogWriter for LocalUnitLogWriter {
    type Artifact = TempPath;

    async fn write(&self, logs: Vec<UnitLog>) -> Result<TempPath> {
        let directory = self.0.clone();
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&directory)?;
            let mut output = Builder::new().suffix(".log").tempfile_in(directory)?;
            let mut writer = BufWriter::new(output.as_file_mut());
            for log in logs {
                writeln!(
                    writer,
                    "{} - {} - {}",
                    log.level.as_wire().to_ascii_uppercase(),
                    log.at.format("%Y-%m-%d %H:%M:%S,%3f"),
                    log.text
                )?;
            }
            writer.flush()?;
            drop(writer);
            Ok(output.into_temp_path())
        })
        .await
        .context("Join Unit log export")?
    }
}
