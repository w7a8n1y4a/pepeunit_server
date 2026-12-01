use std::{
    fs::{self, File},
    io::{self, Seek, Write},
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result};
use ignore::gitignore::GitignoreBuilder;
use tempfile::{Builder, TempPath};
use walkdir::WalkDir;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use super::deflate::Deflater;
use crate::entities::devices::{environment::DeviceEnvironment, firmware::FirmwareArchive};
use crate::entities::repositories::Repository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::firmware::artifacts::{FirmwareArchives, FirmwareSources};
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct LocalFirmwareArchives<W> {
    pub directory: PathBuf,
    pub sources: W,
}

impl<W: FirmwareSources> FirmwareArchives for LocalFirmwareArchives<W> {
    type Artifact = TempPath;

    async fn create_archive(
        &self,
        repository: Option<&Repository>,
        commit: &str,
        environment: DeviceEnvironment,
        format: FirmwareArchive,
    ) -> Result<TempPath, ApplicationError> {
        let directory = self.directory.clone();
        let staging = tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&directory)?;
            tempfile::tempdir_in(directory.canonicalize()?)
        })
        .await
        .context("Join archive staging")?
        .context("Create firmware archive staging")?;
        let sources = staging.path().join("sources");
        tokio::fs::create_dir(&sources)
            .await
            .context("Create firmware source directory")?;
        if let Some(repository) = repository {
            self.sources
                .checkout_sources(repository, commit, &sources, &staging.path().join("index"))
                .await?;
        }
        tokio::task::spawn_blocking(move || {
            let package = FirmwarePackage { root: &sources };
            package.prepare(environment)?;
            let parent = staging
                .path()
                .parent()
                .context("Firmware staging directory has no parent")?;
            let mut archive = Builder::new()
                .suffix(format.extension())
                .tempfile_in(parent)
                .context("Create the firmware download")?;
            match format {
                FirmwareArchive::Zip => package.zip(archive.as_file_mut())?,
                FirmwareArchive::Tar => package.tar(archive.as_file_mut())?,
                FirmwareArchive::Tgz { window_bits, level } => {
                    let mut tar = tempfile::tempfile_in(staging.path())
                        .context("Create the temporary firmware tar")?;
                    package.tar(&mut tar)?;
                    tar.rewind().context("Rewind the temporary firmware tar")?;
                    Deflater::new(
                        level,
                        window_bits,
                        FirmwarePackage::ZLIB_MEMORY_LEVEL,
                        libz_sys::Z_DEFAULT_STRATEGY,
                    )?
                    .stream(&mut tar, archive.as_file_mut())?;
                }
            }
            Ok::<_, ApplicationError>(archive.into_temp_path())
        })
        .await
        .context("Join firmware archive creation")?
    }
}

struct FirmwarePackage<'a> {
    root: &'a Path,
}

impl FirmwarePackage<'_> {
    const TAR_RECORD_BYTES: u64 = 10 * 1024;
    const ZIP_LEVEL: i64 = 6;
    const ZLIB_MEMORY_LEVEL: i32 = 8;

    fn prepare(&self, environment: DeviceEnvironment) -> Result<(), ApplicationError> {
        for entry in WalkDir::new(self.root).min_depth(1) {
            let entry = entry.context("Walk firmware sources")?;
            if entry.file_type().is_symlink()
                && !self
                    .symlink_inside(entry.path())
                    .context("Resolve a firmware symlink")?
            {
                let name = entry
                    .path()
                    .strip_prefix(self.root)
                    .context("Locate firmware symlink")?
                    .display();
                return Err(Fault::git_invalid(
                    ErrorCode::GitRepoFileNotFound,
                    format!("Firmware symlink {name} points outside the source tree"),
                )
                .into());
            }
        }
        self.ignore_paths()?;
        for name in [
            FirmwareArchive::ENVIRONMENT_PATH,
            FirmwareArchive::TOPICS_PATH,
        ] {
            let path = self.root.join(name);
            match path.symlink_metadata() {
                Ok(meta) if meta.is_dir() => {
                    fs::remove_dir_all(path).context("Remove an old firmware directory")?
                }
                Ok(_) => fs::remove_file(path).context("Remove an old firmware file")?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(anyhow::Error::new(error)
                        .context("Read firmware path")
                        .into());
                }
            }
        }
        fs::write(
            self.root.join(FirmwareArchive::ENVIRONMENT_PATH),
            environment.to_string(),
        )
        .context("Write Unit firmware environment")?;
        Ok(())
    }

    fn symlink_inside(&self, path: &Path) -> io::Result<bool> {
        let target = path.read_link()?;
        if target.is_absolute() {
            return Ok(false);
        }
        match path.canonicalize() {
            Ok(resolved) => return Ok(resolved.starts_with(self.root)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut parent = path.parent().unwrap_or(self.root).to_path_buf();
        for component in target.components() {
            match component {
                Component::Normal(name) => parent.push(name),
                Component::CurDir => {}
                Component::ParentDir => {
                    if parent == self.root {
                        return Ok(false);
                    }
                    parent.pop();
                }
                _ => return Ok(false),
            }
        }
        Ok(parent.starts_with(self.root))
    }

    fn ignore_paths(&self) -> Result<()> {
        let ignore = self.root.join(FirmwareArchive::IGNORE_PATH);
        if !ignore.try_exists()? {
            return Ok(());
        }
        let mut builder = GitignoreBuilder::new(self.root);
        if let Some(error) = builder.add(ignore) {
            return Err(error).context("Read firmware .pepeignore");
        }
        let rules = builder.build().context("Compile firmware .pepeignore")?;
        for entry in WalkDir::new(self.root).min_depth(1).contents_first(true) {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type().is_dir() {
                if rules.matched(path, false).is_ignore() || rules.matched(path, true).is_ignore() {
                    fs::remove_dir_all(path)?;
                }
            } else if !path.is_dir() && rules.matched(path, false).is_ignore() {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    fn zip(&self, output: &mut File) -> Result<()> {
        let mut archive = ZipWriter::new(output);
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .compression_level(Some(Self::ZIP_LEVEL));
        for entry in WalkDir::new(self.root).min_depth(1).sort_by_file_name() {
            let entry = entry?;
            let path = entry.path();
            let name = path
                .strip_prefix(self.root)?
                .to_str()
                .context("Encode firmware path as UTF-8")?;
            if path.is_dir() {
                archive.add_directory(name, options)?;
            } else if path.is_file() {
                let mut input = File::open(path)?;
                let attributes = input.metadata()?;
                let options = options.large_file(attributes.len() > u64::from(u32::MAX));
                #[cfg(unix)]
                let options = {
                    use std::os::unix::fs::PermissionsExt;
                    options.unix_permissions(attributes.permissions().mode())
                };
                archive.start_file(name, options)?;
                io::copy(&mut input, &mut archive)?;
            }
        }
        archive.finish()?;
        Ok(())
    }

    fn tar(&self, output: &mut File) -> Result<()> {
        let mut archive = tar::Builder::new(output);
        archive.follow_symlinks(false);
        archive.append_dir_all(".", self.root)?;
        let output = archive.into_inner()?;
        let end = output.stream_position()?;
        let padding = end.next_multiple_of(Self::TAR_RECORD_BYTES) - end;
        output.write_all(&vec![0; padding as usize])?;
        Ok(())
    }
}
