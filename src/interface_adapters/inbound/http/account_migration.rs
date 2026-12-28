use super::{ApiError, SessionHeaders, session, upload};
use crate::{
    entities::{account_migration::AccountArchive, operations::OperationKind},
    use_cases::{
        account_migration::{
            EncryptedArchive, Export, FinishTransfer, Import, MigrationStore, ReserveMigration,
            StartTransfer, TRANSFER_TIMEOUT, invalid, transfer_failure, validate_upload,
        },
        identity::{AgentAccounts, AgentTokens, ResolveAgent},
    },
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, FromRequest, Multipart, Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::StreamExt;
use serde::Serialize;
use std::sync::Arc;
use tokio::{
    sync::oneshot,
    time::{Duration, timeout},
};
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

async fn discard_rejected_upload(body: Body) {
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
    let mut stream = body.into_data_stream();
    let _ = timeout(DRAIN_TIMEOUT, async {
        let mut remaining = AccountArchive::MAX_BYTES;
        while let Some(Ok(chunk)) = stream.next().await {
            let Some(left) = remaining.checked_sub(chunk.len()) else {
                break;
            };
            remaining = left;
        }
    })
    .await;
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

    async fn finish(&self, task: Uuid, outcome: Result<String, String>) {
        if self.finish.execute(task, outcome).await.is_err() {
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
        let (sender, receiver) = oneshot::channel();
        let watcher = Arc::clone(&api);
        let slot = Arc::new(slot);
        let guard = Arc::clone(&slot);
        api.jobs.spawn(async move {
            let outcome = tokio::select! {
                _ = watcher.shutdown.cancelled() => Err("Instance shutdown".into()),
                outcome = timeout(TRANSFER_TIMEOUT, receiver) => match outcome {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err("Download interrupted".into()),
                    Err(_) => Err("Download timed out".into()),
                },
            };
            watcher.finish(task, outcome).await;
            drop(guard);
        });
        let EncryptedArchive { file, key } =
            match timeout(TRANSFER_TIMEOUT, api.export.execute(&slot)).await {
                Ok(Ok(archive)) => archive,
                Ok(Err(error)) => {
                    let fault = transfer_failure(error, "Could not create the encrypted archive");
                    let _ = sender.send(Err(fault.message.to_string()));
                    return Err(ApiError::Fault(fault));
                }
                Err(_) => {
                    let _ = sender.send(Err("Export timed out".into()));
                    return Err(ApiError::Fault(invalid("Export timed out")));
                }
            };
        let download = futures_util::stream::unfold(
            (Bytes::from(file), sender, key),
            |(mut data, signal, key)| async move {
                if data.is_empty() {
                    let _ = signal.send(Ok(key));
                    return None;
                }
                if signal.is_closed() {
                    return Some((
                        Err(std::io::ErrorKind::TimedOut.into()),
                        (Bytes::new(), signal, key),
                    ));
                }
                let chunk = data.split_to(data.len().min(64 * 1024));
                Some((Ok::<_, std::io::Error>(chunk), (data, signal, key)))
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
        request: Request,
    ) -> Result<impl IntoResponse, ApiError> {
        let slot = match session(&api.identity, &headers)
            .await
            .and_then(|identity| api.slots.execute(&identity.agent).map_err(ApiError::Fault))
        {
            Ok(slot) => slot,
            Err(error) => {
                discard_rejected_upload(request.into_body()).await;
                return Err(error);
            }
        };
        let form = Multipart::from_request(request, &())
            .await
            .map_err(|_| ApiError::MalformedBody)?;
        let (file, key) = timeout(TRANSFER_TIMEOUT, read_upload(form))
            .await
            .map_err(|_| ApiError::Fault(invalid("Archive upload timed out")))??;
        let task = api
            .start
            .execute(&slot, OperationKind::ImportAccount)
            .await?;
        let worker = api.clone();
        api.jobs.spawn(async move {
            let reason = tokio::select! {
                _ = worker.shutdown.cancelled() => "Instance shutdown".to_owned(),
                result = timeout(TRANSFER_TIMEOUT, worker.import.execute(&slot, task, file, key)) => match result {
                    Ok(Ok(())) => return,
                    Ok(Err(error)) => transfer_failure(error, "Could not restore the account data").message.into_owned(),
                    Err(_) => "Account import timed out".to_owned(),
                }
            };
            worker.finish(task, Err(reason)).await;
        });
        Ok((
            StatusCode::ACCEPTED,
            Json(ImportStarted { task_uuid: task }),
        ))
    }
}
