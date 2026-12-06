use std::{fs, path::PathBuf};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Timelike, Utc};
use csv::{ReaderBuilder, StringRecord, Terminator, Writer, WriterBuilder};
use serde::Serialize;
use tempfile::{Builder, TempPath};
use uuid::Uuid;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use super::data_pipe_config::parse_datetime;
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::{
    data_pipe::{
        Aggregation, CsvRow, CsvSampleError, CsvState, DataPipeConfig, HistoryRows, Policy,
        ValueType,
    },
    samples::StoredSample,
};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::telemetry::sample_archives::SampleCsv;

#[derive(Clone)]
pub struct DataPipeCsv {
    pub directory: PathBuf,
    pub minimum_window: u32,
}

impl SampleCsv for DataPipeCsv {
    type Artifact = TempPath;

    async fn read(
        &self,
        uuid: Uuid,
        config: DataPipeConfig,
        bytes: Vec<u8>,
        maximum: u32,
    ) -> Result<Vec<StoredSample>, ApplicationError> {
        let minimum = self.minimum_window;
        tokio::task::spawn_blocking(move || {
            CsvInput::decode(&config, uuid, minimum, &bytes, maximum)
        })
        .await
        .context("Join the DataPipe CSV reader")?
    }

    async fn archive(&self, samples: Vec<StoredSample>) -> Result<TempPath> {
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&directory)?;
            let mut output = Builder::new()
                .prefix("dp_data_")
                .suffix(".zip")
                .tempfile_in(directory)?;
            let name = output
                .path()
                .with_extension("csv")
                .file_name()
                .context("Locate DataPipe ZIP entry")?
                .to_string_lossy()
                .into_owned();
            let mut zip = ZipWriter::new(output.as_file_mut());
            zip.start_file(
                name,
                SimpleFileOptions::default()
                    .compression_method(CompressionMethod::Deflated)
                    .compression_level(Some(6)),
            )?;
            let mut writer = WriterBuilder::new()
                .terminator(Terminator::CRLF)
                .from_writer(&mut zip);
            for sample in &samples {
                CsvExport::write(&mut writer, sample)?;
            }
            writer.flush()?;
            drop(writer);
            zip.finish()?;
            Ok(output.into_temp_path())
        })
        .await
        .context("Join the DataPipe CSV exporter")?
    }
}

struct CsvInput<'a> {
    header: &'a StringRecord,
    fields: &'a StringRecord,
    index: usize,
}

impl CsvInput<'_> {
    const STATE: &str = "state";
    const CREATED: &str = "create_datetime";
    const START: &str = "start_window_datetime";
    const END: &str = "end_window_datetime";

    fn decode(
        config: &DataPipeConfig,
        uuid: Uuid,
        minimum: u32,
        bytes: &[u8],
        maximum: u32,
    ) -> Result<Vec<StoredSample>, ApplicationError> {
        let content = std::str::from_utf8(bytes).context("Decode DataPipe CSV as UTF-8")?;
        let mut reader = ReaderBuilder::new()
            .flexible(true)
            .from_reader(content.as_bytes());
        let header = reader
            .headers()
            .context("Read DataPipe CSV header")?
            .clone();
        let mut history = HistoryRows::new(config, uuid, minimum);
        let mut samples = Vec::new();
        for (index, row) in reader.records().enumerate() {
            if index >= maximum as usize {
                return Err(Fault::invalid(
                    ErrorCode::HttpResultTooLarge,
                    "CSV import exceeds the instance row limit",
                )
                .into());
            }
            let fields = row.context("Read DataPipe CSV row")?;
            let input = CsvInput {
                header: &header,
                fields: &fields,
                index: index + 1,
            };
            let created = input.date(Self::CREATED)?;
            history
                .check_order(input.index, created)
                .map_err(Self::fault)?;
            let state = input.state(config.input_type())?;
            let window = if config.policy() == Policy::Aggregation {
                let end = input.date(Self::END)?;
                let start = input.date(Self::START)?;
                Some((start, end))
            } else {
                None
            };
            let row = CsvRow {
                created,
                state,
                window,
            };
            samples.push(
                history
                    .append(input.index, row, Utc::now())
                    .map_err(Self::fault)?,
            );
        }
        Ok(samples)
    }

    fn state(&self, kind: ValueType) -> Result<CsvState, ApplicationError> {
        let field = self.get(Self::STATE)?;
        if kind == ValueType::Text {
            return Ok(CsvState::Text(field.unwrap_or("None").to_owned()));
        }
        let field = field.context("Missing CSV state")?.trim();
        let number = if field.contains('_') && Self::valid_digit_separators(field) {
            field.replace('_', "").parse()
        } else {
            field.parse()
        };
        number.map(CsvState::Number).map_err(|_| {
            Self::fault(CsvSampleError::row(
                self.index,
                ErrorCode::DatapipeCsvStateNotNumber,
                "state is not a valid floating-point value",
            ))
            .into()
        })
    }

    fn valid_digit_separators(text: &str) -> bool {
        let bytes = text.as_bytes();
        bytes.iter().enumerate().all(|(index, byte)| {
            *byte != b'_'
                || index
                    .checked_sub(1)
                    .and_then(|before| bytes.get(before))
                    .is_some_and(u8::is_ascii_digit)
                    && bytes.get(index + 1).is_some_and(u8::is_ascii_digit)
        })
    }

    fn date(&self, name: &'static str) -> Result<DateTime<Utc>, ApplicationError> {
        let field = self
            .get(name)?
            .context("Missing CSV datetime field")?
            .trim();
        let at = if let Ok(date) = NaiveDate::parse_from_str(field, "%Y%m%d") {
            date.and_hms_opt(0, 0, 0).map(|value| value.and_utc())
        } else if field
            .bytes()
            .any(|byte| !byte.is_ascii_digit() && byte != b'.')
        {
            parse_datetime(field)
        } else {
            None
        };
        at.ok_or_else(|| {
            Self::fault(CsvSampleError::row(
                self.index,
                ErrorCode::DatapipeCsvDatetimeInvalid,
                format!("datetime must be ISO 8601, got '{field}'"),
            ))
            .into()
        })
    }

    fn get(&self, name: &str) -> Result<Option<&str>> {
        let index = self
            .header
            .iter()
            .enumerate()
            .filter_map(|(index, key)| (key == name).then_some(index))
            .last()
            .with_context(|| format!("Missing DataPipe CSV column {name}"))?;
        Ok(self.fields.get(index))
    }

    fn fault(error: CsvSampleError) -> Fault {
        Fault::data_pipe_invalid(error.code, error.message)
    }
}

struct CsvExport;

impl CsvExport {
    fn write<W: std::io::Write>(writer: &mut Writer<W>, sample: &StoredSample) -> Result<()> {
        match sample {
            StoredSample::NRecords { record, max_count } => writer.serialize(RecordsCsv {
                unit_io_uuid: record.unit_io_uuid,
                state: &record.state,
                state_type: record.kind,
                create_datetime: Self::time(record.created),
                max_count: *max_count,
                size: record.size,
            })?,
            StoredSample::TimeWindow { record, expiration } => writer.serialize(WindowCsv {
                unit_io_uuid: record.unit_io_uuid,
                state: &record.state,
                state_type: record.kind,
                create_datetime: Self::time(record.created),
                expiration_datetime: Self::time(*expiration),
                size: record.size,
            })?,
            StoredSample::Aggregation {
                unit_io_uuid,
                state,
                kind,
                time_window_size,
                created,
                start,
                end,
            } => writer.serialize(AggregationCsv {
                unit_io_uuid: *unit_io_uuid,
                state: CsvState::number_text(*state),
                aggregation_type: *kind,
                time_window_size: *time_window_size,
                create_datetime: Self::time(*created),
                start_window_datetime: Self::time(*start),
                end_window_datetime: Self::time(*end),
            })?,
            StoredSample::LastValue { .. } => bail!("LastValue CSV export is unavailable"),
        }
        Ok(())
    }

    fn time(at: NaiveDateTime) -> String {
        if at.nanosecond() == 0 {
            at.format("%Y-%m-%dT%H:%M:%SZ").to_string()
        } else {
            at.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
        }
    }
}

#[derive(Serialize)]
struct RecordsCsv<'a> {
    unit_io_uuid: Uuid,
    state: &'a str,
    state_type: ValueType,
    create_datetime: String,
    max_count: u32,
    size: u32,
}

#[derive(Serialize)]
struct WindowCsv<'a> {
    unit_io_uuid: Uuid,
    state: &'a str,
    state_type: ValueType,
    create_datetime: String,
    expiration_datetime: String,
    size: u32,
}

#[derive(Serialize)]
struct AggregationCsv {
    unit_io_uuid: Uuid,
    state: String,
    aggregation_type: Aggregation,
    time_window_size: u32,
    create_datetime: String,
    start_window_datetime: String,
    end_window_datetime: String,
}
