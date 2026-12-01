use std::sync::Arc;

use axum::{
    Router,
    body::Body,
    extract::{Path, RawQuery, Request, State},
    http::{HeaderValue, header},
    response::Response,
    routing::get,
};
use num_bigint::BigInt;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tempfile::TempPath;
use tower_http::services::ServeFile;

use super::{ApiError, Query, ValidationIssue, ValidationResponse, get_only, session};
use crate::entities::devices::firmware::FirmwareArchive;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::{EnvironmentStore, FirmwareCredentials};
use crate::use_cases::devices::firmware::artifacts::{DownloadFirmware, FirmwareArchives};
use crate::use_cases::devices::unit::UnitOwners;
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::devices::unit_logs::{ExportUnitLogs, UnitLogHistory, UnitLogWriter};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryWorktrees;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};

pub struct FirmwareDownloadsApi<R, T, W, M, C, K, A> {
    pub identity: ResolveAgent<T, R>,
    pub download: DownloadFirmware<R, W, M, C, K, A>,
}

pub struct UnitLogDownloadsApi<R, T, H, F> {
    pub identity: ResolveAgent<T, R>,
    pub export: ExportUnitLogs<R, H, F>,
}

impl<R, T, H, F> UnitLogDownloadsApi<R, T, H, F>
where
    R: AgentAccounts + UnitOwners + 'static,
    T: AgentTokens + 'static,
    H: UnitLogHistory + 'static,
    F: UnitLogWriter<Artifact = TempPath> + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/units/logs/{{uuid}}"),
                get(Self::download).head(get_only),
            )
            .with_state(Arc::new(self))
    }

    async fn download(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, request.headers()).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let (artifact, name) = api.export.execute(&identity.agent, uuid).await?;
        let mut reply = serve_download(artifact, request, "text/plain; charset=utf-8").await?;
        let attachment = if name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte))
        {
            format!("attachment; filename=\"{name}\"")
        } else {
            format!(
                "attachment; filename*=utf-8''{}",
                utf8_percent_encode(&name, NON_ALPHANUMERIC)
            )
        };
        reply.headers_mut().insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&attachment)
                .map_err(anyhow::Error::from)
                .map_err(ApplicationError::from)?,
        );
        Ok(reply)
    }
}

impl<R, T, W, M, C, K, A> FirmwareDownloadsApi<R, T, W, M, C, K, A>
where
    R: EnvironmentStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    W: RepositoryFiles + RepositoryWorktrees + 'static,
    M: CommittedManifestReader + 'static,
    C: UnitStateCipher + 'static,
    K: FirmwareCredentials + 'static,
    A: FirmwareArchives<Artifact = TempPath> + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/units/firmware");
        Router::new()
            .route(
                &format!("{base}/zip/{{uuid}}"),
                get(Self::zip).head(get_only),
            )
            .route(
                &format!("{base}/tar/{{uuid}}"),
                get(Self::tar).head(get_only),
            )
            .route(
                &format!("{base}/tgz/{{uuid}}"),
                get(Self::tgz).head(get_only),
            )
            .with_state(Arc::new(self))
    }

    async fn zip(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, request.headers()).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let archive = api
            .download
            .execute(&identity.agent, uuid, FirmwareArchive::Zip)
            .await?;
        serve_download(archive, request, "application/zip").await
    }

    async fn tar(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, request.headers()).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let archive = api
            .download
            .execute(&identity.agent, uuid, FirmwareArchive::Tar)
            .await?;
        serve_download(archive, request, "application/x-tar").await
    }

    async fn tgz(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, request.headers()).await?;
        let mut detail = Vec::new();
        let uuid = ValidationIssue::uuid("path", "uuid", &uuid).map_err(|issue| detail.push(issue));
        let query = Query::new(query.as_deref());
        let window = query
            .integer("wbits", &mut detail)
            .unwrap_or_else(|| FirmwareArchive::DEFAULT_WINDOW.into());
        let level = query
            .integer("level", &mut detail)
            .unwrap_or_else(|| FirmwareArchive::DEFAULT_LEVEL.into());
        let Ok(uuid) = uuid else {
            return Err(ApiError::Request(ValidationResponse { detail }));
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let window_bits = archive_integer(
            window,
            "Wbits",
            FirmwareArchive::WINDOWS,
            ErrorCode::UnitWbitsInvalid,
        )?;
        let level = archive_integer(
            level,
            "Level",
            FirmwareArchive::LEVELS,
            ErrorCode::UnitLevelInvalid,
        )?;
        let format = FirmwareArchive::Tgz { window_bits, level };
        let archive = api.download.execute(&identity.agent, uuid, format).await?;
        serve_download(archive, request, "application/x-tar").await
    }
}

fn archive_integer<const N: usize>(
    value: BigInt,
    label: &str,
    allowed: [i32; N],
    code: ErrorCode,
) -> Result<i32, ApplicationError> {
    allowed
        .into_iter()
        .find(|bound| BigInt::from(*bound) == value)
        .ok_or_else(|| {
            Fault::unit_invalid(
                code,
                format!("{label} {value} is not valid, available {allowed:?}"),
            )
            .into()
        })
}

pub(super) async fn serve_download(
    artifact: TempPath,
    request: Request,
    content_type: &'static str,
) -> Result<Response, ApiError> {
    let mut response = ServeFile::new(&artifact)
        .try_call(request)
        .await
        .map_err(anyhow::Error::from)
        .map_err(ApplicationError::from)?
        .map(Body::new);
    if response.status().is_success() {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    }
    Ok(response)
}
