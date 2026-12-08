use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    routing::{delete, get, patch, post},
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::unit_io::UnitIoResponse;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, session,
};
use crate::entities::devices::{
    compatibility::LinkCompatibility, input_signal::InputSignal, topics::TopicLink,
};
use crate::use_cases::devices::input_signals::{
    InputSignalStore, ListInputSignals, ReadInputSignal, RemoveInputSignal, SaveInputSignal,
    SignalWrite,
};
use crate::use_cases::devices::links::{
    CheckLinkCompatibility, CreateLink, LinkEndpoints, LinkStore, RemoveLink,
};
use crate::use_cases::devices::messages::{SendDeviceMessage, SendInputState};
use crate::use_cases::devices::unit_io::{
    ChangeUnitIoSettings, UnitIoSettings, UnitIoSettingsStore,
};
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use crate::use_cases::telemetry::configuration::RepositoryDefinitions;

pub struct UnitIoWritesApi<R, T, W, M, D, N, P> {
    pub identity: ResolveAgent<T, R>,
    pub settings: ChangeUnitIoSettings<R, N>,
    pub compare: CheckLinkCompatibility<R, W, M, D>,
    pub create_link: CreateLink<R, W, M, D, N>,
    pub remove_link: RemoveLink<R, N>,
    pub input: SendInputState<R, W, M, P>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct SignalResponse {
    uuid: Uuid,
    name: String,
    payload: String,
}

impl From<InputSignal> for SignalResponse {
    fn from(signal: InputSignal) -> Self {
        Self {
            uuid: signal.uuid,
            name: signal.name,
            payload: signal.payload,
        }
    }
}

#[derive(Serialize)]
struct SignalsResponse {
    count: i64,
    signals: Vec<SignalResponse>,
}

#[derive(Serialize)]
struct LinkResponse {
    uuid: Uuid,
    output_uuid: Uuid,
    input_uuid: Uuid,
}

impl From<TopicLink> for LinkResponse {
    fn from(link: TopicLink) -> Self {
        Self {
            uuid: link.uuid,
            output_uuid: link.output_uuid,
            input_uuid: link.input_uuid,
        }
    }
}

impl<R, T, W, M, D, N, P> UnitIoWritesApi<R, T, W, M, D, N, P>
where
    R: UnitIoSettingsStore + LinkStore + InputSignalStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    W: RepositoryTags + 'static,
    M: TaggedManifestReader + 'static,
    D: RepositoryDefinitions + 'static,
    N: ProcessorNotifier + 'static,
    P: SendDeviceMessage + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/unit_ios");
        Router::new()
            .route(&format!("{prefix}/unit-io/{{uuid}}"), patch(Self::settings))
            .route(
                &format!("{prefix}/io-links/validate"),
                post(Self::check_link),
            )
            .route(
                &format!("{prefix}/io-links"),
                post(Self::create_link).delete(Self::remove_link),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/messages/validate"),
                post(Self::inspect_input),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/state"),
                patch(Self::send_input),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/messages"),
                post(Self::send_message),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/signals"),
                get(Self::list_signals).post(Self::create_signal),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/signals/{{signal_uuid}}"),
                get(Self::read_signal)
                    .put(Self::update_signal)
                    .delete(Self::delete_signal),
            )
            .route(&format!("{base}/{{uuid}}"), patch(Self::settings))
            .route(
                &format!("{base}/check_link_compatibility"),
                post(Self::check_link),
            )
            .route(&format!("{base}/create_link"), post(Self::create_link))
            .route(&format!("{base}/delete_link"), delete(Self::remove_link))
            .route(
                &format!("{base}/check_input_state/{{uuid}}"),
                post(Self::inspect_input),
            )
            .route(
                &format!("{base}/set_state_input/{{uuid}}"),
                patch(Self::send_input),
            )
            .route(
                &format!("{base}/{{uuid}}/messages"),
                post(Self::send_message),
            )
            .route(
                &format!("{base}/{{uuid}}/signals"),
                get(Self::list_signals).post(Self::create_signal),
            )
            .route(
                &format!("{base}/{{uuid}}/signals/{{signal_uuid}}"),
                get(Self::read_signal)
                    .put(Self::update_signal)
                    .delete(Self::delete_signal),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn settings(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<UnitIoResponse>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let change = UnitIoBody::settings(value)?;
        let io = api.settings.execute(&identity.agent, uuid, change).await?;
        Ok(Json(io.into()))
    }

    async fn check_link(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Json<LinkCompatibility>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let endpoints = UnitIoBody::link(value)?;
        Ok(Json(api.compare.execute(&identity.agent, endpoints).await?))
    }

    async fn create_link(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<LinkResponse>), ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let endpoints = UnitIoBody::link(value)?;
        let link = api.create_link.execute(&identity.agent, endpoints).await?;
        Ok((StatusCode::CREATED, Json(link.into())))
    }

    async fn remove_link(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(query.as_deref());
        let endpoints = UnitIoBody::endpoints(
            query.required_uuid(UnitIoBody::INPUT),
            query.required_uuid(UnitIoBody::OUTPUT),
        )?;
        api.remove_link.execute(&identity.agent, endpoints).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn inspect_input(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [state] = ValidationIssue::strings(value, [UnitIoBody::STATE], Vec::new())?;
        api.input
            .0
            .inspect
            .execute(&identity.agent, uuid, &state)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn send_message(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [state] = ValidationIssue::strings(value, [UnitIoBody::STATE], Vec::new())?;
        api.input.0.execute(&identity.agent, uuid, &state).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn send_input(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<UnitIoResponse>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [state] = ValidationIssue::strings(value, [UnitIoBody::STATE], Vec::new())?;
        Ok(Json(
            api.input
                .execute(&identity.agent, uuid, &state)
                .await?
                .into(),
        ))
    }

    async fn list_signals(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(input): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<Json<SignalsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let input = ValidationIssue::path_uuid("uuid", &input)?;
        let mut detail = Vec::new();
        let page = Query::new(query.as_deref()).page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = ListInputSignals(&api.input.0.inspect)
            .execute(&identity.agent, input, page, maximum)
            .await?;
        Ok(Json(SignalsResponse {
            count: result.total_count,
            signals: result.items.into_iter().map(SignalResponse::from).collect(),
        }))
    }

    async fn create_signal(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(input): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<SignalResponse>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let input = ValidationIssue::path_uuid("uuid", &input)?;
        let [uuid, name, payload] =
            ValidationIssue::strings(value, ["uuid", "name", "payload"], Vec::new())?;
        let uuid =
            ValidationIssue::uuid("body", "uuid", &uuid).map_err(ValidationIssue::into_request)?;
        let signal = SaveInputSignal(&api.input.0.inspect)
            .execute(
                &identity.agent,
                input,
                InputSignal {
                    uuid,
                    name,
                    payload,
                },
                SignalWrite::Create,
            )
            .await?;
        Ok(Json(signal.into()))
    }

    async fn read_signal(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path((input, uuid)): Path<(String, String)>,
    ) -> Result<Json<SignalResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let input = ValidationIssue::path_uuid("uuid", &input)?;
        let uuid = ValidationIssue::path_uuid("signal_uuid", &uuid)?;
        let signal = ReadInputSignal(&api.input.0.inspect)
            .execute(&identity.agent, input, uuid)
            .await?;
        Ok(Json(signal.into()))
    }

    async fn update_signal(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path((input, uuid)): Path<(String, String)>,
        bytes: Bytes,
    ) -> Result<Json<SignalResponse>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let input = ValidationIssue::path_uuid("uuid", &input)?;
        let uuid = ValidationIssue::path_uuid("signal_uuid", &uuid)?;
        let [name, payload] = ValidationIssue::strings(value, ["name", "payload"], Vec::new())?;
        let signal = SaveInputSignal(&api.input.0.inspect)
            .execute(
                &identity.agent,
                input,
                InputSignal {
                    uuid,
                    name,
                    payload,
                },
                SignalWrite::Update,
            )
            .await?;
        Ok(Json(signal.into()))
    }

    async fn delete_signal(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path((input, uuid)): Path<(String, String)>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let input = ValidationIssue::path_uuid("uuid", &input)?;
        let uuid = ValidationIssue::path_uuid("signal_uuid", &uuid)?;
        RemoveInputSignal(&api.input.0.inspect)
            .execute(&identity.agent, input, uuid)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

struct UnitIoBody;

impl UnitIoBody {
    const INPUT: &str = "input_uuid";
    const OUTPUT: &str = "output_uuid";
    const STATE: &str = "state";
    const VISIBILITY: &str = "visibility_level";
    const REWRITABLE: &str = "is_rewritable_input";
    const ACTIVE: &str = "is_data_pipe_active";

    fn settings(value: Option<Value>) -> Result<UnitIoSettings, ApiError> {
        let fields = ValidationIssue::object(value).map_err(ValidationIssue::into_request)?;
        let optional = |name| fields.get(name).filter(|value| !value.is_null());
        let mut detail = Vec::new();
        let visibility_level = optional(Self::VISIBILITY).and_then(|value| {
            ValidationIssue::visibility(value, Self::VISIBILITY)
                .map_err(|issue| detail.push(issue))
                .ok()
        });
        let is_rewritable_input = ValidationIssue::optional_boolean(&fields, Self::REWRITABLE)
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let is_data_pipe_active = ValidationIssue::optional_boolean(&fields, Self::ACTIVE)
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok(UnitIoSettings {
            visibility_level,
            is_rewritable_input,
            is_data_pipe_active,
        })
    }

    fn link(value: Option<Value>) -> Result<LinkEndpoints, ApiError> {
        let fields = ValidationIssue::object(value).map_err(ValidationIssue::into_request)?;
        let output = ValidationIssue::body_uuid(&fields, Self::OUTPUT);
        let input = ValidationIssue::body_uuid(&fields, Self::INPUT);
        match (output, input) {
            (Ok(output_uuid), Ok(input_uuid)) => Ok(LinkEndpoints {
                output_uuid,
                input_uuid,
            }),
            (output, input) => Err(ApiError::Request(ValidationResponse {
                detail: [output.err(), input.err()].into_iter().flatten().collect(),
            })),
        }
    }

    fn endpoints(
        input: Result<Uuid, ValidationIssue>,
        output: Result<Uuid, ValidationIssue>,
    ) -> Result<LinkEndpoints, ApiError> {
        match (input, output) {
            (Ok(input_uuid), Ok(output_uuid)) => Ok(LinkEndpoints {
                input_uuid,
                output_uuid,
            }),
            (input, output) => Err(ApiError::Request(ValidationResponse {
                detail: [input.err(), output.err()].into_iter().flatten().collect(),
            })),
        }
    }
}
