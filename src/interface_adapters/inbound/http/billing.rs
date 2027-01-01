use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    private_json, session,
};
use crate::use_cases::{
    billing::{transactions::*, *},
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
    instances::metering::{MeteredHistory, ReadLoad},
    pagination::SortOrder,
};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    response::Response,
    routing::{get, post},
};
use serde_json::json;
use std::sync::{Arc, atomic::Ordering};

pub struct BillingApi<R, T, H, C> {
    pub identity: ResolveAgent<T, R>,
    pub published: Arc<PublishedView>,
    pub accounts: R,
    pub history: H,
    pub calibration: C,
}

impl<R, T, H, C> BillingApi<R, T, H, C>
where
    R: AgentAccounts + Accounts + Transactions + Clone + 'static,
    T: AgentTokens + 'static,
    H: MeteredHistory + Clone + 'static,
    C: Calibration + Clone + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/billing"),
                get(Self::balance).patch(Self::preferences).head(get_only),
            )
            .route(
                &format!("{prefix}/billing/history"),
                get(Self::transactions).head(get_only),
            )
            .route(
                &format!("{prefix}/billing/hours"),
                get(Self::hours).head(get_only),
            )
            .route(
                &format!("{prefix}/billing/deposits"),
                get(Self::deposits).head(get_only),
            )
            .route(
                &format!("{prefix}/billing/preview"),
                get(Self::preview).head(get_only),
            )
            .route(&format!("{prefix}/billing/bonus"), post(Self::bonus))
            .route(
                &format!("{prefix}/billing/broadcast"),
                post(Self::broadcast),
            )
            .route(
                &format!("{prefix}/billing/calibration"),
                get(Self::calibration_history)
                    .post(Self::calibrate)
                    .head(get_only),
            )
            .layer(DefaultBodyLimit::max(32 * 1024))
            .with_state(Arc::new(self))
    }

    async fn balance(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(private_json(
            ReadBalance(api.accounts.clone())
                .execute(&identity.agent)
                .await?,
        ))
    }

    async fn preferences(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(ValidationIssue::body(&headers, &body)?)
            .map_err(ValidationIssue::into_request)?;
        let key = "is_billing_bonus_only";
        let bonus = ValidationIssue::optional_boolean(&fields, key)
            .map_err(ValidationIssue::into_request)?
            .ok_or_else(|| ValidationIssue::missing(["body", key], json!(null)).into_request())?;
        let limit = ValidationIssue::text(&fields, "billing_daily_limit_wei")
            .map_err(ValidationIssue::into_request)?;
        Ok(private_json(
            SavePreferences(api.accounts.clone())
                .execute(&identity.agent, bonus, limit)
                .await?,
        ))
    }

    async fn transactions(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let mut detail = Vec::new();
        let request = query.page(&mut detail);
        let instance = query.boolean("instance", &mut detail).unwrap_or(false);
        let order = query
            .order("order", &mut detail)
            .unwrap_or(SortOrder::Descending);
        let invalid = |key, value: &str, expected: &str| {
            ValidationIssue::enum_value(["query", key], value, expected.into()).into_request()
        };
        let kind = match query.one("kind").unwrap_or("hours") {
            "hours" => TransactionKind::Hours,
            "deposits" => TransactionKind::Deposits,
            "bonuses" => TransactionKind::Bonuses,
            other => return Err(invalid("kind", other, "'hours', 'deposits' or 'bonuses'")),
        };
        let group_by = match query.one("group_by").unwrap_or("none") {
            "none" => GroupBy::None,
            "day" => GroupBy::Day,
            "user" => GroupBy::User,
            "wallet" => GroupBy::Wallet,
            other => {
                return Err(invalid(
                    "group_by",
                    other,
                    "'none', 'day', 'user' or 'wallet'",
                ));
            }
        };
        let sort = match query.one("sort").unwrap_or("time") {
            "time" => SortBy::Time,
            "amount" => SortBy::Amount,
            other => return Err(invalid("sort", other, "'time' or 'amount'")),
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let page = request
            .validate(api.published.page_limit.load(Ordering::Relaxed))
            .map_err(crate::use_cases::errors::ApplicationError::from)?;
        let filter = TransactionFilter {
            kind,
            order,
            sort,
            group_by,
            group: query.one("group").map(str::to_owned),
            search: query.one("search_string").unwrap_or_default().to_owned(),
        };
        let result = ReadTransactions(api.accounts.clone())
            .execute(&identity.agent, instance, filter, page)
            .await?;
        Ok(private_json(
            json!({"total_count":result.total_count, "items":result.items}),
        ))
    }

    async fn hours(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        api.history(headers, raw, History::Hours).await
    }

    async fn deposits(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        api.history(headers, raw, History::Deposits).await
    }

    async fn history(
        &self,
        headers: SessionHeaders,
        raw: Option<String>,
        kind: History,
    ) -> Result<Response, ApiError> {
        let identity = session(&self.identity, &headers).await?;
        let mut detail = Vec::new();
        let request = Query::new(raw.as_deref()).page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let page = request
            .validate(self.published.page_limit.load(Ordering::Relaxed))
            .map_err(crate::use_cases::errors::ApplicationError::from)?;
        Ok(private_json(
            ReadHistory(self.accounts.clone())
                .execute(&identity.agent, kind, page)
                .await?,
        ))
    }

    async fn bonus(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(ValidationIssue::body(&headers, &body)?)
            .map_err(ValidationIssue::into_request)?;
        let user = ValidationIssue::body_uuid(&fields, "user_uuid")
            .map_err(ValidationIssue::into_request)?;
        let amount =
            ValidationIssue::text(&fields, "amount_wei").map_err(ValidationIssue::into_request)?;
        GiveBonus(api.accounts.clone())
            .execute(&identity.agent, user, amount)
            .await?;
        Ok(private_json(json!({"ok":true})))
    }

    async fn broadcast(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let [message] = ValidationIssue::strings(
            ValidationIssue::body(&headers, &body)?,
            ["message"],
            Vec::new(),
        )?;
        Announce(api.accounts.clone())
            .execute(&identity.agent, message)
            .await?;
        Ok(private_json(json!({"ok":true})))
    }

    async fn preview(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = PreviewBilling(ReadLoad {
            history: api.history.clone(),
        });
        Ok(private_json(
            query
                .execute(&identity.agent, api.calibration.running())
                .await?,
        ))
    }

    async fn calibration_history(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(private_json(
            ReadCalibration(api.calibration.clone())
                .execute(&identity.agent)
                .await?,
        ))
    }

    async fn calibrate(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = Calibrate(api.calibration.clone())
            .execute(&identity.agent)
            .await?;
        Ok(private_json(json!({"operation_uuid":uuid})))
    }
}
