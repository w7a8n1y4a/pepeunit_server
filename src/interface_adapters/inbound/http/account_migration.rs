use super::{ApiError, SessionHeaders, session, upload};
use crate::{
    entities::{
        account_migration::AccountArchive, operations::OperationKind, shared::error_code::ErrorCode,
    },
    use_cases::{
        account_migration::{
            Export, FinishTransfer, Import, MigrationStore, ReserveMigration, StartTransfer,
            TRANSFER_TIMEOUT, invalid, validate_upload,
        },
        errors::ApplicationError,
        identity::{AgentAccounts, AgentTokens, ResolveAgent},
    },
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Multipart, State, multipart::MultipartRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Serialize;
use std::sync::Arc;
use tokio::{sync::oneshot, time::timeout};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

pub struct AccountMigrationApi<R, T, E, I> {
    pub identity: ResolveAgent<T, R>,
    pub slots: ReserveMigration,
    pub start: StartTransfer<R>,
    pub finish: FinishTransfer<R>,
    pub export: E,
    pub import: I,
    pub shutdown: CancellationToken,
    pub jobs: TaskTracker,
}

#[derive(Serialize)]
struct ImportStarted {
    task_uuid: Uuid,
}

fn failure(error: &ApplicationError) -> &'static str {
    match error {
        ApplicationError::Fault(fault) if fault.code == ErrorCode::AccountArchiveInvalid => {
            match &fault.message {
                std::borrow::Cow::Borrowed(message) => message,
                _ => "Account archive is invalid",
            }
        }
        ApplicationError::Fault(fault) if fault.code == ErrorCode::AccountArchiveTooLarge => {
            "Account archive exceeds 10 MiB"
        }
        ApplicationError::Fault(_) => "Repository synchronization or validation failed",
        ApplicationError::Internal(_) => "Account data conflict or storage error",
    }
}

async fn read_upload(mut form: Multipart) -> Result<(Vec<u8>, String), ApiError> {
    let mut file = None;
    let mut key = None;
    while let Some(field) = form.next_field().await.map_err(upload::multipart_error)? {
        match field.name() {
            Some("file" | "data") if file.is_none() && field.file_name().is_some() => {
                file = Some(upload::prefix(field, AccountArchive::MAX_BYTES + 1).await?);
            }
            Some("key") if key.is_none() && field.file_name().is_none() => {
                let raw = upload::prefix(field, 65).await?;
                key = Some(String::from_utf8(raw).map_err(|_| ApiError::MalformedBody)?);
            }
            _ => return Err(ApiError::MalformedBody),
        }
    }
    let file = file.unwrap_or_default();
    let key = key.unwrap_or_default();
    validate_upload(&file, &key).map_err(ApiError::Fault)?;
    Ok((file, key))
}

impl<
    R: MigrationStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    E: Export + 'static,
    I: Import + 'static,
> AccountMigrationApi<R, T, E, I>
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/account/export"), post(Self::export))
            .route(&format!("{prefix}/account/import"), post(Self::import))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn finish(&self, task: Uuid, failed: Option<&str>) {
        if self.finish.execute(task, failed).await.is_err() {
            tracing::error!(%task, "Cannot finish account transfer");
        }
    }

    async fn export(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let slot = api
            .slots
            .execute(&identity.agent)
            .map_err(ApiError::Fault)?;
        let task = api
            .start
            .execute(&slot, OperationKind::ExportAccount)
            .await?;
        let filename = format!("pepeunit-{task}.tar.gz.cms");
        let (sender, receiver) = oneshot::channel::<Option<&'static str>>();
        let watcher = Arc::clone(&api);
        let slot = Arc::new(slot);
        let guard = Arc::clone(&slot);
        api.jobs.spawn(async move {
            let failed = tokio::select! {
                _ = watcher.shutdown.cancelled() => Some("Instance shutdown"),
                outcome = timeout(TRANSFER_TIMEOUT, receiver) => match outcome {
                    Ok(Ok(reason)) => reason,
                    Ok(Err(_)) => Some("Download interrupted"),
                    Err(_) => Some("Download timed out"),
                },
            };
            watcher.finish(task, failed).await;
            drop(guard);
        });
        let file = match timeout(TRANSFER_TIMEOUT, api.export.execute(&slot, &filename)).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => {
                let _ = sender.send(Some(failure(&error)));
                return Err(error.into());
            }
            Err(_) => return Err(ApiError::Fault(invalid("Export timed out"))),
        };
        let download = futures_util::stream::unfold(
            (Bytes::from(file), sender),
            |(mut data, signal)| async move {
                if data.is_empty() {
                    let _ = signal.send(None);
                    return None;
                }
                if signal.is_closed() {
                    return Some((
                        Err(std::io::ErrorKind::TimedOut.into()),
                        (Bytes::new(), signal),
                    ));
                }
                let chunk = data.split_to(data.len().min(64 * 1024));
                Some((Ok::<_, std::io::Error>(chunk), (data, signal)))
            },
        );
        Ok((
            [
                (header::CONTENT_TYPE, "application/pkcs7-mime".to_owned()),
                (header::CACHE_CONTROL, "no-store".to_owned()),
                (
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{filename}\""),
                ),
            ],
            Body::from_stream(download),
        )
            .into_response())
    }

    async fn import(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let slot = api
            .slots
            .execute(&identity.agent)
            .map_err(ApiError::Fault)?;
        let form = form.map_err(|_| ApiError::MalformedBody)?;
        let (file, key) = timeout(TRANSFER_TIMEOUT, read_upload(form))
            .await
            .map_err(|_| ApiError::MalformedBody)??;
        let task = api
            .start
            .execute(&slot, OperationKind::ImportAccount)
            .await?;
        let worker = api.clone();
        api.jobs.spawn(async move {
            let reason = tokio::select! {
                _ = worker.shutdown.cancelled() => "Instance shutdown",
                result = timeout(TRANSFER_TIMEOUT, worker.import.execute(&slot, task, file, key)) => match result {
                    Ok(Ok(())) => return,
                    Ok(Err(error)) => failure(&error),
                    Err(_) => "Account import timed out",
                }
            };
            worker.finish(task, Some(reason)).await;
        });
        Ok((
            StatusCode::ACCEPTED,
            Json(ImportStarted { task_uuid: task }),
        ))
    }
}
