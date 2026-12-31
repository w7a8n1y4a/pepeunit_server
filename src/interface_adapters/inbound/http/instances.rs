use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    response::Response,
    routing::get,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Map, Number, Value};
use tokio::sync::Notify;

use super::{
    ApiError, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only, private_json,
    session,
};
use crate::entities::instances::monitoring::{
    InstanceNetworkTraffic, InstanceResourceSample, InstanceStorageUsage,
};
use crate::interface_adapters::instance_settings::{SettingField, SettingKind, SettingsDocuments};
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::instances::manage::{
    ChangeInstanceSettings, InstanceSettingsChanges, InstanceSettingsPatch, InstanceSettingsWrites,
};
use crate::use_cases::instances::monitoring::{
    InstanceResourceHistory, InstanceSettingsStore, ReadInstanceResources, ReadInstanceSettings,
    ReadInstanceStorage, ReadInstanceTraffic,
    collection::{DatabaseSize, ResourceQuotasStore},
};
use crate::use_cases::instances::public_resources::{
    PublicResourceHistory, ReadPublicInstanceResources,
};

pub(super) const PUBLIC_RESOURCES_PATH: &str = "/instance/resources/public";

pub struct PublicInstanceResourcesApi<H>(pub ReadPublicInstanceResources<H>);

impl<H: PublicResourceHistory + 'static> PublicInstanceResourcesApi<H> {
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}{PUBLIC_RESOURCES_PATH}"),
                get(Self::history).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .with_state(Arc::new(self))
    }

    async fn history(State(api): State<Arc<Self>>) -> Result<Response, ApiError> {
        let resources = api.0.execute(Utc::now()).await?;
        Ok(private_json(resources.as_ref()))
    }
}

pub struct InstanceOwnerApi<S, T, H, P, N> {
    pub network: crate::interface_adapters::federation::Federation,
    pub publication_requested: Arc<Notify>,
    pub identity: ResolveAgent<T, S>,
    pub settings: ReadInstanceSettings<S>,
    pub history: ReadInstanceResources<H>,
    pub storage: ReadInstanceStorage<S, H>,
    pub traffic: ReadInstanceTraffic<S, H>,
    pub change: ChangeInstanceSettings<S, P, N>,
}

#[derive(Serialize)]
struct NetworkTrafficResponse {
    period_start: DateTime<Utc>,
    period_end: DateTime<Utc>,
    sampled_minutes: u64,
    elapsed_minutes: i64,
    estimated_bytes: Number,
    limit_bytes: i64,
    limit_percent: f64,
}

impl TryFrom<InstanceNetworkTraffic> for NetworkTrafficResponse {
    type Error = anyhow::Error;

    fn try_from(value: InstanceNetworkTraffic) -> Result<Self, Self::Error> {
        let estimated_bytes = value
            .estimated_bytes
            .to_string()
            .parse()
            .map_err(anyhow::Error::new)?;
        Ok(Self {
            period_start: value.period.start,
            period_end: value.period.end,
            sampled_minutes: value.sampled_minutes,
            elapsed_minutes: value.elapsed_minutes,
            estimated_bytes,
            limit_bytes: value.limit_bytes,
            limit_percent: value.limit_percent,
        })
    }
}

impl<S, T, H, P, N> InstanceOwnerApi<S, T, H, P, N>
where
    S: InstanceSettingsStore
        + InstanceSettingsWrites
        + AgentAccounts
        + DatabaseSize
        + ResourceQuotasStore
        + 'static,
    T: AgentTokens + 'static,
    H: InstanceResourceHistory + DatabaseSize + 'static,
    P: InstanceSettingsPatch + 'static,
    N: ProcessorNotifier + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/instance/settings"),
                get(Self::settings).patch(Self::change).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/resources"),
                get(Self::history).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/traffic"),
                get(Self::traffic).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/storage"),
                get(Self::storage).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn settings(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(private_json(api.settings.execute(&identity.agent).await?))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let body = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let mut changes = Map::new();
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        for field in SettingField::ALL {
            let name = field.name;
            let Some(value) = fields.get(name) else {
                continue;
            };
            let parsed = match (field.kind, value) {
                (_, Value::Null) => Ok(Value::Null),
                (SettingKind::RpcUrls, _) => Ok(value.clone()),
                (SettingKind::Boolean, _) => ValidationIssue::optional_boolean(&fields, name)
                    .map(|flag| flag.map_or(Value::Null, Value::Bool)),
                (SettingKind::Text(_, _), _) => {
                    ValidationIssue::text(&fields, name).map(Value::String)
                }
                (SettingKind::Integer(_, _), _) => match ValidationIssue::integer(value, name) {
                    Ok(integer) => Ok(Value::Number(
                        integer.to_string().parse().map_err(anyhow::Error::from)?,
                    )),
                    Err(issue) => Err(issue),
                },
                (SettingKind::Decimal(_, _), _) => {
                    ValidationIssue::decimal(value, name).map(Value::Number)
                }
                (SettingKind::Choice(allowed), value) => {
                    if value
                        .as_str()
                        .is_some_and(|candidate| allowed.contains(&candidate))
                    {
                        Ok(value.clone())
                    } else {
                        Err(ValidationIssue::enum_value(
                            ["body", name],
                            value.clone(),
                            SettingsDocuments::choices(allowed),
                        ))
                    }
                }
            };
            match parsed {
                Ok(value) => {
                    changes.insert(name.to_owned(), value);
                }
                Err(issue) => detail.push(issue),
            }
        }
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let updated = api
            .change
            .execute(&identity.agent, InstanceSettingsChanges(changes))
            .await?;
        api.publication_requested.notify_one();
        api.network.refresh().await?;
        api.network.wake();
        Ok(private_json(updated))
    }

    async fn history(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Json<Vec<InstanceResourceSample>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let start = query.datetime("start_datetime");
        let end = query.datetime("end_datetime");
        let (start, end) = match (start, end) {
            (Ok(start), Ok(end)) => (start, end),
            (start, end) => {
                let detail = [start.err(), end.err()].into_iter().flatten().collect();
                return Err(ApiError::Request(ValidationResponse { detail }));
            }
        };
        Ok(Json(
            api.history
                .execute(&identity.agent, start, end, Utc::now())
                .await?,
        ))
    }

    async fn traffic(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<NetworkTrafficResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let traffic = api.traffic.execute(&identity.agent, Utc::now()).await?;
        Ok(Json(traffic.try_into()?))
    }

    async fn storage(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<InstanceStorageUsage>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(Json(api.storage.execute(&identity.agent).await?))
    }
}
