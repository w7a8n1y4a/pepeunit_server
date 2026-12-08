use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Multipart, Path, RawQuery, Request, State, multipart::MultipartRejection,
    },
    http::StatusCode,
    response::Response,
    routing::{get, post},
};
use tempfile::TempPath;

use super::{
    ApiError, Query, SessionHeaders, ValidationIssue, ValidationResponse,
    firmware_downloads::serve_download, get_only, request_session, session, upload,
};
use crate::entities::telemetry::data_pipe::{ConfigIssue, DataPipeOptions};
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::{RepositoryTags, mutation::TaggedManifestReader};
use crate::use_cases::telemetry::pipe_documents::{
    DataPipeDocuments, DownloadDataPipeConfig, PipeSettingsStore, PreviewDataPipeConfig,
    ReadDataPipeOptions, SaveDataPipeConfig,
};

pub struct DataPipeConfigApi<R, T, W, M, D, P> {
    pub identity: ResolveAgent<T, R>,
    pub options: ReadDataPipeOptions<R, W, M, D>,
    pub preview: PreviewDataPipeConfig<R, W, M, D>,
    pub save: SaveDataPipeConfig<R, W, M, D, P>,
    pub download: DownloadDataPipeConfig<R, D>,
}

impl<R, T, W, M, D, P> DataPipeConfigApi<R, T, W, M, D, P>
where
    R: PipeSettingsStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    W: RepositoryTags + 'static,
    M: TaggedManifestReader + 'static,
    D: DataPipeDocuments<Artifact = TempPath> + 'static,
    P: ProcessorNotifier + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/unit_ios");
        Router::new()
            .route(
                &format!("{prefix}/data-pipes/{{uuid}}/options"),
                get(Self::options).head(get_only),
            )
            .route(
                &format!("{prefix}/data-pipes/validate"),
                post(Self::preview),
            )
            .route(
                &format!("{prefix}/data-pipes/{{uuid}}/config"),
                get(Self::download).put(Self::save).head(get_only),
            )
            .route(
                &format!("{base}/get_data_pipe_config_options/{{uuid}}"),
                get(Self::options).head(get_only),
            )
            .route(
                &format!("{base}/check_data_pipe_config"),
                post(Self::preview),
            )
            .route(&format!("{base}/set_data_pipe_config"), post(Self::save))
            .route(
                &format!("{base}/get_data_pipe_config/{{uuid}}"),
                get(Self::download).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn options(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        headers: SessionHeaders,
    ) -> Result<Json<DataPipeOptions>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.options.execute(&identity.agent, uuid).await?))
    }

    async fn preview(
        State(api): State<Arc<Self>>,
        RawQuery(query): RawQuery,
        headers: SessionHeaders,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<Json<Vec<ConfigIssue>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let mut detail = Vec::new();
        let uuid = Query::new(query.as_deref()).uuid("uuid", &mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let yaml = upload::data_file(form).await?;
        Ok(Json(
            api.preview.execute(&identity.agent, uuid, yaml).await?,
        ))
    }

    async fn save(
        State(api): State<Arc<Self>>,
        path: Option<Path<String>>,
        RawQuery(query): RawQuery,
        headers: SessionHeaders,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = Query::new(query.as_deref())
            .resource_uuid("uuid", path.as_ref().map(|path| path.as_str()))
            .map_err(ValidationIssue::into_request)?;
        let yaml = upload::data_file(form).await?;
        api.save.execute(&identity.agent, uuid, yaml).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn download(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = request_session(&api.identity, &request).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let artifact = api.download.execute(&identity.agent, uuid).await?;
        serve_download(artifact, request, "text/plain; charset=utf-8").await
    }
}
