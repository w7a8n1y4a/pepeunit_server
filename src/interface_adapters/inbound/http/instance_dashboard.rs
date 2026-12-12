use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{RawQuery, State},
    http::header,
    response::IntoResponse,
    routing::get,
};
use chrono::Utc;

use super::{ApiError, Query, SessionHeaders, ValidationIssue, get_only, session};
use crate::entities::instances::dashboard::{DashboardLogLevel, DashboardWindow};
use crate::use_cases::{
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
    instances::monitoring::dashboard::{
        DashboardLogFilter, DashboardLogsSource, DashboardMetricSource, ReadDashboardLogs,
        ReadDashboardMonitoring,
    },
};

pub struct InstanceDashboardApi<R, T, M, L> {
    pub identity: ResolveAgent<T, R>,
    pub monitoring: ReadDashboardMonitoring<M>,
    pub logs: ReadDashboardLogs<L>,
}

impl<R, T, M, L> InstanceDashboardApi<R, T, M, L>
where
    R: AgentAccounts + 'static,
    T: AgentTokens + 'static,
    M: DashboardMetricSource + 'static,
    L: DashboardLogsSource + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/instance/dashboard"),
                get(Self::monitoring).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/dashboard/logs"),
                get(Self::logs).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .with_state(Arc::new(self))
    }

    async fn monitoring(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let window = window(&query)?;
        let group = read_choice(&query, "group", "'backend', 'docker' or 'emqx'")?;
        let response = api
            .monitoring
            .execute(&identity.agent, window, group, Utc::now())
            .await?;
        Ok((
            [(header::CACHE_CONTROL, "private, no-store")],
            Json(response),
        ))
    }

    async fn logs(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let filter = DashboardLogFilter {
            window: window(&query)?,
            source: read_choice(&query, "source", "'backend' or 'docker'")?.unwrap_or_default(),
            levels: log_levels(&query)?,
            search: read_text(&query, "search", DashboardLogFilter::SEARCH_LIMIT)?,
            container: read_text(&query, "container", DashboardLogFilter::CONTAINER_LIMIT)?,
            view: read_choice(&query, "view", "'full' or 'grouped'")?,
        };
        let response = api
            .logs
            .execute(&identity.agent, filter, Utc::now())
            .await?;
        Ok((
            [(header::CACHE_CONTROL, "private, no-store")],
            Json(response),
        ))
    }
}

fn log_levels(query: &Query<'_>) -> Result<Vec<DashboardLogLevel>, ApiError> {
    const CHOICES: &str = "'DEBUG', 'INFO', 'WARNING', 'ERROR' or 'CRITICAL'";
    let Some(raw) = read_text(query, "levels", DashboardLogFilter::LEVELS_LIMIT)? else {
        return Ok(read_choice(query, "level", CHOICES)?.into_iter().collect());
    };
    let mut levels = Vec::new();
    for input in raw.split(',').map(str::trim) {
        let level = input.parse().map_err(|_| {
            ValidationIssue::enum_value(["query", "levels"], input, CHOICES.to_owned())
                .into_request()
        })?;
        if !levels.contains(&level) {
            levels.push(level);
        }
    }
    Ok(levels)
}

fn window(query: &Query<'_>) -> Result<DashboardWindow, ApiError> {
    Ok(read_choice(query, "window", "'5m', '20m', '1h', '6h', '24h' or '7d'")?.unwrap_or_default())
}

fn read_choice<T: std::str::FromStr>(
    query: &Query<'_>,
    name: &'static str,
    choices: &'static str,
) -> Result<Option<T>, ApiError> {
    query
        .one(name)
        .map(|input| {
            input.parse().map_err(|_| {
                ValidationIssue::enum_value(["query", name], input, choices.to_owned())
                    .into_request()
            })
        })
        .transpose()
}

fn read_text(
    query: &Query<'_>,
    name: &'static str,
    limit: usize,
) -> Result<Option<String>, ApiError> {
    let Some(value) = query.one(name).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if value.chars().nth(limit).is_some() {
        return Err(ValidationIssue::new(
            "string_too_long",
            ["query", name],
            format!("String should have at most {limit} characters"),
            value.into(),
        )
        .into_request());
    }
    Ok(Some(value.to_owned()))
}
