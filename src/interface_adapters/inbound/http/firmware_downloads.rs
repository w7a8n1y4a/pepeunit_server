use std::sync::Arc;

use axum::{
    Router,
    body::Body,
    extract::{Path, RawQuery, Request, State},
    http::{HeaderValue, header},
    response::Response,
    routing::get,
};
use http_body_util::Limited;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tempfile::TempPath;
use tower_http::services::ServeFile;

use super::{
    ApiError, Query, ValidationIssue, asset_token, get_only, request_session, session_token,
};
use crate::entities::{instances::http_limits::HttpLimits, shared::error_code::ErrorCode};
use crate::interface_adapters::outbound::git::hosting::AssetBody;
use crate::use_cases::devices::firmware::artifacts::{
    DownloadFirmware, FIRMWARE_ASSET_PATH, FirmwareAssets,
};
use crate::use_cases::devices::unit::{UnitCatalog, UnitOwners};
use crate::use_cases::devices::unit_logs::{
    ExportUnitLogs, UnitLogHistory, UnitLogTopics, UnitLogWriter,
};
use crate::use_cases::errors::Fault;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::{
    RepositoryCatalog, RepositoryCredentialVault, RepositoryTags,
};

pub struct FirmwareDownloadsApi<R, T, V, A> {
    pub identity: ResolveAgent<T, R>,
    pub download: DownloadFirmware<R, V, A>,
}

pub struct UnitLogDownloadsApi<R, T, H, F> {
    pub identity: ResolveAgent<T, R>,
    pub export: ExportUnitLogs<R, H, F>,
}

impl<R, T, H, F> UnitLogDownloadsApi<R, T, H, F>
where
    R: AgentAccounts + UnitOwners + UnitLogTopics + 'static,
    T: AgentTokens + 'static,
    H: UnitLogHistory + 'static,
    F: UnitLogWriter<Artifact = TempPath> + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/unit-logs/{{uuid}}/export"),
                get(Self::download).head(get_only),
            )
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
        let identity = request_session(&api.identity, &request).await?;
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
            HeaderValue::from_str(&attachment).map_err(anyhow::Error::from)?,
        );
        Ok(reply)
    }
}

impl<R, T, V, A> FirmwareDownloadsApi<R, T, V, A>
where
    R: UnitCatalog + UnitOwners + RepositoryCatalog + RepositoryTags + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    V: RepositoryCredentialVault + 'static,
    A: FirmwareAssets<Body = AssetBody> + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}{FIRMWARE_ASSET_PATH}"),
                get(Self::asset).head(get_only),
            )
            .route(
                &format!("{prefix}/units/firmware/asset/{{uuid}}"),
                get(Self::asset).head(get_only),
            )
            .with_state(Arc::new(self))
    }

    async fn asset(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
        request: Request,
    ) -> Result<Response, ApiError> {
        use axum::http::StatusCode;

        let identity = session_token(
            &api.identity,
            asset_token(request.headers())?,
            request.extensions().get(),
        )
        .await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let query = Query::new(query.as_deref());
        let required = |key| {
            query.one(key).ok_or_else(|| {
                ValidationIssue::missing(["query", key], serde_json::Value::Null).into_request()
            })
        };
        let tag_uuid = ValidationIssue::uuid(
            "query",
            "repository_tag_uuid",
            required("repository_tag_uuid")?,
        )
        .map_err(ValidationIssue::into_request)?;
        let name = required("asset_name")?;
        let asset = api
            .download
            .execute(&identity.agent, uuid, tag_uuid, name)
            .await?;
        let mut reply = Response::builder().header(header::CACHE_CONTROL, "private, no-store");
        let body = match asset {
            AssetBody::Redirect(url) => {
                reply = reply
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(header::LOCATION, url.as_str());
                Body::empty()
            }
            AssetBody::Data(data) => {
                let maximum = HttpLimits::FILE_MAX_BYTES;
                reply = reply
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header(
                        header::CONTENT_DISPOSITION,
                        format!(
                            "attachment; filename*=utf-8''{}",
                            utf8_percent_encode(name, NON_ALPHANUMERIC)
                        ),
                    );
                if let Some(length) = data.content_length() {
                    if length > maximum as u64 {
                        return Err(file_too_large());
                    }
                    reply = reply.header(header::CONTENT_LENGTH, length);
                }
                Body::new(Limited::new(
                    Body::from_stream(data.bytes_stream()),
                    maximum,
                ))
            }
        };
        Ok(reply.body(body).map_err(anyhow::Error::from)?)
    }
}

pub(super) async fn serve_download(
    artifact: TempPath,
    request: Request,
    content_type: &'static str,
) -> Result<Response, ApiError> {
    if tokio::fs::metadata(&artifact)
        .await
        .map_err(anyhow::Error::from)?
        .len()
        > HttpLimits::FILE_MAX_BYTES as u64
    {
        return Err(file_too_large());
    }
    let mut response = ServeFile::new(&artifact)
        .try_call(request)
        .await
        .map_err(anyhow::Error::from)?
        .map(Body::new);
    if response.status().is_success() {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    }
    Ok(response)
}

fn file_too_large() -> ApiError {
    ApiError::Fault(Fault::invalid(
        ErrorCode::HttpResultTooLarge,
        "File exceeds the instance download limit",
    ))
}
