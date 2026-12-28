use std::{sync::Arc, time::Duration};

use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Multipart, Path, State, multipart::MultipartRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use moka::{policy::EvictionPolicy, sync::Cache};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::Notify;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PRIVATE_NO_STORE, SessionHeaders, ValidationIssue, ValidationResponse,
    account_access, get_only, request_token, upload,
};
use crate::entities::identity::icons::{IconContent, IconMetadata, IconTarget, IconTargetKind};
use crate::use_cases::identity::icons::{
    IconImages, IconReplacements, IconStore, ReadIcon, UploadIcon,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens};

pub struct IconsApi<R, T, I> {
    pub read: ReadIcon<R>,
    pub upload: UploadIcon<R, T, I>,
    pub publication_requested: Arc<Notify>,
}

type IconCache = Cache<Uuid, (HeaderValue, Bytes)>;

#[derive(Serialize)]
struct IconResponse {
    uuid: Uuid,
    size: i32,
    image_hash: String,
    create_datetime: String,
}

impl From<IconMetadata> for IconResponse {
    fn from(icon: IconMetadata) -> Self {
        Self {
            uuid: icon.uuid,
            size: icon.size,
            image_hash: icon.image_hash,
            create_datetime: utc_timestamp(icon.create_datetime),
        }
    }
}

impl<R, T, I> IconsApi<R, T, I>
where
    R: IconStore + IconReplacements + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    I: IconImages + 'static,
{
    const CACHE_CAPACITY: u64 = 50;
    const CACHE_TTL: Duration = Duration::from_secs(5);

    pub fn router(self, prefix: &str) -> Router {
        let cache = IconCache::builder()
            .max_capacity(Self::CACHE_CAPACITY)
            .time_to_live(Self::CACHE_TTL)
            .eviction_policy(EvictionPolicy::lru())
            .build();
        Router::new()
            .route(&format!("{prefix}/icons"), post(Self::upload))
            .route(
                &format!("{prefix}/icons/{{uuid}}"),
                get(Self::read).head(get_only),
            )
            .layer(Extension(cache))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Extension(cache): Extension<IconCache>,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        account_access(&api.upload.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let (etag, png) = if let Some(icon) = cache.get(&uuid) {
            icon
        } else {
            let icon = api.read.execute(uuid).await?;
            let etag = HeaderValue::from_str(&format!("\"{}\"", icon.image_hash))
                .map_err(anyhow::Error::from)?;
            let content = (etag, Bytes::from(icon.png));
            cache.insert(uuid, content.clone());
            content
        };
        Ok((
            [
                (header::CONTENT_TYPE, HeaderValue::from_static("image/png")),
                (header::ETAG, etag),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static(PRIVATE_NO_STORE),
                ),
            ],
            png,
        )
            .into_response())
    }

    async fn upload(
        State(api): State<Arc<Self>>,
        Extension(cache): Extension<IconCache>,
        headers: HeaderMap,
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<(StatusCode, Json<IconResponse>), ApiError> {
        let (target, file) = IconUpload::read(form).await?;
        let instance = target.kind == IconTargetKind::Instance;
        let icon = api
            .upload
            .execute(request_token(&headers)?, target, file)
            .await?;
        cache.invalidate_all();
        if instance {
            api.publication_requested.notify_one();
        }
        Ok((StatusCode::CREATED, Json(icon.into())))
    }
}

struct IconUpload;

impl IconUpload {
    const ENTITY_UUID: &str = "entity_uuid";
    const ENTITY_TYPE: &str = "entity_type";
    const FILE: &str = "file";
    const FORM_FIELD_LIMIT: usize = 1024 * 1024;

    async fn read(
        form: Result<Multipart, MultipartRejection>,
    ) -> Result<(IconTarget, Vec<u8>), ApiError> {
        let mut uuid = None;
        let mut kind = None;
        let mut file = None;
        if let Ok(mut form) = form {
            while let Some(field) = form.next_field().await.map_err(upload::multipart_error)? {
                match field.name() {
                    Some(Self::ENTITY_UUID) => uuid = Some(Self::text(field).await?),
                    Some(Self::ENTITY_TYPE) => kind = Some(Self::text(field).await?),
                    Some(Self::FILE) if field.file_name().is_some() => {
                        file = Some(upload::prefix(field, IconContent::MAX_BYTES + 1).await?);
                    }
                    _ => {}
                }
            }
        }
        let mut detail = Vec::new();
        let uuid = uuid
            .ok_or_else(|| Self::missing(Self::ENTITY_UUID))
            .and_then(|uuid| ValidationIssue::uuid("body", Self::ENTITY_UUID, &uuid))
            .map_err(|issue| detail.push(issue));
        let kind = kind
            .ok_or_else(|| Self::missing(Self::ENTITY_TYPE))
            .and_then(|value| {
                IconTargetKind::from_wire(&value).ok_or_else(|| {
                    let [user, unit, instance] = IconTargetKind::ALL.map(IconTargetKind::as_wire);
                    ValidationIssue::enum_value(
                        ["body", Self::ENTITY_TYPE],
                        value,
                        format!("'{user}', '{unit}' or '{instance}'"),
                    )
                })
            })
            .map_err(|issue| detail.push(issue));
        let file = file.ok_or_else(|| detail.push(Self::missing(Self::FILE)));
        match (uuid, kind, file) {
            (Ok(uuid), Ok(kind), Ok(file)) => Ok((IconTarget { uuid, kind }, file)),
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    async fn text(field: axum::extract::multipart::Field<'_>) -> Result<String, ApiError> {
        let bytes = upload::prefix(field, Self::FORM_FIELD_LIMIT + 1).await?;
        if bytes.len() > Self::FORM_FIELD_LIMIT {
            return Err(ApiError::MalformedBody);
        }
        String::from_utf8(bytes).map_err(|_| ApiError::MalformedBody)
    }

    fn missing(name: &'static str) -> ValidationIssue {
        ValidationIssue::missing(["body", name], Value::Null)
    }
}
