use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::Duration,
};

use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Multipart, Path, RawQuery, State, multipart::MultipartRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use moka::{policy::EvictionPolicy, sync::Cache};
use serde::{Serialize, Serializer};
use serde_json::Value;
use tokio::sync::Notify;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PRIVATE_NO_STORE, Query, SessionHeaders, ValidationIssue, ValidationResponse,
    account_access, get_only, private_json, request_token, upload,
};
use crate::entities::identity::icons::{IconContent, IconMetadata, IconTarget, IconTargetKind};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::icons::{
    IconImages, IconReplacements, IconStore, ReadIcon, ReadIcons, UploadIcon,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens};

pub struct IconsApi<R, T, I> {
    pub read: ReadIcon<R>,
    pub batch: ReadIcons<R>,
    pub upload: UploadIcon<R, T, I>,
    pub publication_requested: Arc<Notify>,
}

#[derive(Clone)]
pub(crate) struct IconCache(Cache<Uuid, Arc<CachedIcon>>);

struct CachedIcon {
    etag: HeaderValue,
    png: Bytes,
    encoded: OnceLock<String>,
}

impl Serialize for CachedIcon {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.encoded.get_or_init(|| STANDARD.encode(&self.png)))
    }
}

#[derive(Serialize)]
pub(crate) struct IconBatchResponse {
    icons: BTreeMap<Uuid, Arc<CachedIcon>>,
}

impl IconCache {
    const CAPACITY: u64 = 50;
    const TTL: Duration = Duration::from_secs(5);

    pub(crate) fn new() -> Self {
        Self(
            Cache::builder()
                .max_capacity(Self::CAPACITY)
                .time_to_live(Self::TTL)
                .eviction_policy(EvictionPolicy::lru())
                .build(),
        )
    }

    fn store(&self, uuid: Uuid, icon: IconContent) -> anyhow::Result<Arc<CachedIcon>> {
        let entry = Arc::new(CachedIcon {
            etag: HeaderValue::from_str(&format!("\"{}\"", icon.image_hash))?,
            png: Bytes::from(icon.png),
            encoded: OnceLock::new(),
        });
        self.0.insert(uuid, entry.clone());
        Ok(entry)
    }

    pub(crate) async fn read<R: IconStore>(
        &self,
        read: &ReadIcon<R>,
        uuid: Uuid,
    ) -> Result<(HeaderValue, Bytes), ApplicationError> {
        let icon = if let Some(icon) = self.0.get(&uuid) {
            icon
        } else {
            self.store(uuid, read.execute(uuid).await?)?
        };
        Ok((icon.etag.clone(), icon.png.clone()))
    }

    pub(crate) async fn batch<R: IconStore>(
        &self,
        read: &ReadIcons<R>,
        uuids: BTreeSet<Uuid>,
    ) -> Result<IconBatchResponse, ApplicationError> {
        let mut icons = BTreeMap::new();
        let mut missing = Vec::new();
        for uuid in uuids {
            if let Some(icon) = self.0.get(&uuid) {
                icons.insert(uuid, icon);
            } else {
                missing.push(uuid);
            }
        }
        for (uuid, icon) in read.execute(&missing).await? {
            icons.insert(uuid, self.store(uuid, icon)?);
        }
        Ok(IconBatchResponse { icons })
    }
}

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
    const MAX_QUERY_BYTES: usize = 8 * 1024;
    const UUIDS: &str = "uuids";

    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/icons"),
                get(Self::batch).head(get_only).post(Self::upload),
            )
            .route(
                &format!("{prefix}/icons/{{uuid}}"),
                get(Self::read).head(get_only),
            )
            .layer(Extension(IconCache::new()))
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
        let (etag, png) = cache.read(&api.read, uuid).await?;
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

    async fn batch(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Extension(cache): Extension<IconCache>,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        account_access(&api.upload.identity, &headers).await?;
        let location = ["query", Self::UUIDS];
        if raw
            .as_ref()
            .is_some_and(|query| query.len() > Self::MAX_QUERY_BYTES)
        {
            return Err(ValidationIssue::new(
                "string_too_long",
                location,
                format!("Query should have at most {} bytes", Self::MAX_QUERY_BYTES),
                Value::Null,
            )
            .into_request());
        }
        let query = Query::new(raw.as_deref());
        let count = query.all(Self::UUIDS).count();
        if count == 0 {
            return Err(ValidationIssue::missing(location, Value::Null).into_request());
        }
        if count > ReadIcons::<R>::MAX_COUNT {
            return Err(ValidationIssue::new(
                "too_long",
                location,
                format!(
                    "List should have at most {} items",
                    ReadIcons::<R>::MAX_COUNT
                ),
                Value::from(count),
            )
            .into_request());
        }
        let mut detail = Vec::new();
        let uuids = query.uuids(Self::UUIDS, &mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let batch = cache.batch(&api.batch, uuids.into_iter().collect()).await?;
        Ok(private_json(batch))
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
        cache.0.invalidate_all();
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
