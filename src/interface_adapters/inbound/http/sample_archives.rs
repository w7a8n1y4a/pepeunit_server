use std::sync::Arc;

use axum::{
    Router,
    extract::{
        DefaultBodyLimit, Multipart, Path, RawQuery, Request, State, multipart::MultipartRejection,
    },
    http::StatusCode,
    response::Response,
    routing::{get, post},
};
use tempfile::TempPath;

use super::{
    ApiError, Query, SessionHeaders, ValidationIssue, firmware_downloads::serve_download, get_only,
    request_session, session, upload,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::telemetry::{
    pipe_documents::DataPipeDocuments,
    sample_archives::{
        ExportDataPipeSamples, ImportDataPipeSamples, SampleArchiveStore, SampleCsv,
    },
    samples::SampleUnits,
};

pub struct SampleArchivesApi<R, T, H, D, C> {
    pub identity: ResolveAgent<T, R>,
    pub export: ExportDataPipeSamples<R, H, D, C>,
    pub import: ImportDataPipeSamples<R, H, D, C>,
}

impl<R, T, H, D, C> SampleArchivesApi<R, T, H, D, C>
where
    R: SampleUnits + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    H: SampleArchiveStore + 'static,
    D: DataPipeDocuments + 'static,
    C: SampleCsv<Artifact = TempPath> + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/unit_ios");
        Router::new()
            .route(
                &format!("{prefix}/data-pipes/{{uuid}}/samples/csv"),
                get(Self::export).post(Self::import).head(get_only),
            )
            .route(
                &format!("{base}/get_data_pipe_data_csv/{{uuid}}"),
                get(Self::export).head(get_only),
            )
            .route(
                &format!("{base}/set_data_pipe_data_csv"),
                post(Self::import),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn export(
        State(api): State<Arc<Self>>,
        Path(uuid): Path<String>,
        request: Request,
    ) -> Result<Response, ApiError> {
        let identity = request_session(&api.identity, &request).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let archive = api.export.execute(&identity.agent, uuid).await?;
        serve_download(archive, request, "application/zip").await
    }

    async fn import(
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
        let csv = upload::data_file(form).await?;
        api.import.execute(&identity.agent, uuid, csv).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}
