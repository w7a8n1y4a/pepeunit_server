use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Error, ErrorKind};
use std::path::{Path, PathBuf};

use chrono::NaiveDateTime;

#[derive(Clone, Copy)]
pub enum Backend {
    Postgres,
    ClickHouse,
}

impl Backend {
    pub const ALL: [Self; 2] = [Self::Postgres, Self::ClickHouse];
    pub const TIMESTAMP_FORMAT: &str = "%Y_%m_%d_%H_%M";
    pub const TIMESTAMP_LENGTH: usize = 16;

    pub const fn directory(self) -> &'static str {
        match self {
            Self::Postgres => "migrations/postgresql",
            Self::ClickHouse => "migrations/clickhouse",
        }
    }

    pub fn file(self, project: &Path, id: &str, direction: &str) -> PathBuf {
        project
            .join(self.directory())
            .join(format!("{id}.{direction}.sql"))
    }

    pub fn sources(self, project: &Path) -> io::Result<Vec<String>> {
        let directory = project.join(self.directory());
        let mut paired = BTreeMap::<String, (bool, bool)>::new();
        for entry in fs::read_dir(&directory)? {
            let path = entry?.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("sql") {
                continue;
            }
            let Some((id, direction)) = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.rsplit_once('.'))
            else {
                return Err(Self::bad_filename(&path));
            };
            let Some((timestamp, name)) = id.split_at_checked(Self::TIMESTAMP_LENGTH) else {
                return Err(Self::bad_filename(&path));
            };
            let Some(name) = name.strip_prefix('_') else {
                return Err(Self::bad_filename(&path));
            };
            if NaiveDateTime::parse_from_str(timestamp, Self::TIMESTAMP_FORMAT).is_err()
                || !Self::valid_name(name)
            {
                return Err(Self::bad_filename(&path));
            }
            let (up, down) = paired.entry(id.to_owned()).or_default();
            match direction {
                "up" => *up = true,
                "down" => *down = true,
                _ => return Err(Self::bad_filename(&path)),
            }
        }
        paired
            .into_iter()
            .map(|(id, (up, down))| {
                if !up || !down {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!("Migration {id} requires .up.sql and .down.sql"),
                    ));
                }
                Ok(id)
            })
            .collect()
    }

    pub fn valid_name(name: &str) -> bool {
        const MAX_LENGTH: usize = 64;
        !name.is_empty()
            && name.len() <= MAX_LENGTH
            && name.split('_').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            })
    }

    fn bad_filename(path: &Path) -> Error {
        Error::new(
            ErrorKind::InvalidData,
            format!(
                "{} must use YYYY_MM_DD_HH_MM_name.up.sql or .down.sql",
                path.display()
            ),
        )
    }
}
