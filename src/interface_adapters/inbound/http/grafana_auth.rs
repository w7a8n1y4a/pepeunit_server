use std::sync::Arc;

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{DefaultBodyLimit, FromRequest, Multipart, RawQuery, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use chrono::Utc;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Serialize;
use serde_json::Value;
use url::form_urlencoded;
use uuid::Uuid;

use super::{
    ApiError, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    request_session, session,
};
use crate::use_cases::identity::{
    AgentAccounts, AgentTokens, ResolveAgent,
    grafana::{
        AuthorizeGrafanaClient, ExchangeGrafanaCode, GRAFANA_SESSION_SECONDS, GrafanaClient,
        GrafanaGrants, GrafanaTickets, GrafanaTokens, IssueGrafanaTicket, IssuedGrafanaTicket,
        ReadGrafanaProfile, RedeemGrafanaTicket,
    },
    registration::{GrafanaAccounts, GrafanaOrganizations},
};

pub struct GrafanaAuthApi<R, T, G, S> {
    pub identity: ResolveAgent<T, R>,
    pub issue: IssueGrafanaTicket<R, T, S>,
    pub redeem: RedeemGrafanaTicket<R, S>,
    pub authorize: AuthorizeGrafanaClient<R, G, S>,
    pub token: ExchangeGrafanaCode<S>,
    pub profile: ReadGrafanaProfile<R, S>,
    pub cookie: GrafanaSessionCookie,
}

#[derive(Clone, Copy, Serialize)]
enum OAuthError {
    #[serde(rename = "invalid_request")]
    Request,
    #[serde(rename = "invalid_grant")]
    Grant,
    #[serde(rename = "invalid_token")]
    Token,
}

#[derive(Serialize)]
struct OAuthFailure {
    error: OAuthError,
}

impl OAuthError {
    fn response(self) -> Response {
        let status = match self {
            Self::Request | Self::Grant => StatusCode::BAD_REQUEST,
            Self::Token => StatusCode::UNAUTHORIZED,
        };
        (status, Json(OAuthFailure { error: self })).into_response()
    }
}

#[derive(Serialize)]
enum GrafanaRole {
    Editor,
}

#[derive(Serialize)]
struct ProfileResponse<'a> {
    sub: Uuid,
    name: &'a str,
    email: &'a str,
    role: GrafanaRole,
    organization: &'a str,
}

impl<R, T, G, S> GrafanaAuthApi<R, T, G, S>
where
    R: AgentAccounts + GrafanaAccounts + 'static,
    T: AgentTokens + GrafanaTokens + 'static,
    G: GrafanaOrganizations + 'static,
    S: GrafanaTickets + GrafanaGrants + 'static,
{
    const ROOT: &str = "/grafana/";

    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/grafana");
        Router::new()
            .route(&format!("{prefix}/grafana/login-ticket"), post(Self::issue))
            .route(&format!("{base}/login_ticket"), post(Self::issue))
            .route(&format!("{base}/enter"), get(Self::redeem).head(get_only))
            .route(&self.cookie.path, get(Self::authorize).head(get_only))
            .route(&format!("{base}/oidc/token"), post(Self::exchange))
            .route(
                &format!("{base}/oidc/userinfo"),
                get(Self::profile).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn issue(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: axum::body::Bytes,
    ) -> Result<(StatusCode, Json<IssuedGrafanaTicket>), ApiError> {
        const PATH: &str = "path";
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let path = ValidationIssue::optional_text(&fields, PATH)
            .map_err(ValidationIssue::into_request)?
            .filter(|path| !path.is_empty());
        if let Some(path) = &path
            && !Self::valid_path(path)
        {
            return Err(ValidationIssue::new(
                "value_error",
                ["body", PATH],
                "Value error, path must stay under /grafana/",
                Value::from(path.as_str()),
            )
            .into_request());
        }
        let ticket = api.issue.execute(&identity.agent, path).await?;
        Ok((StatusCode::CREATED, Json(ticket)))
    }

    fn valid_path(value: &str) -> bool {
        let path = value.split_once('?').map_or(value, |(path, _)| path);
        const URL_CHARACTERS: &[u8] = b"-._~%/?=&:,+@!$*;";
        value.starts_with(Self::ROOT)
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || URL_CHARACTERS.contains(&byte))
            && !path.contains("//")
            && !path.split('/').any(|segment| segment == "..")
    }

    async fn redeem(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'.')
            .remove(b'_')
            .remove(b'~');
        session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let key = query.one("ticket").ok_or_else(|| {
            ValidationIssue::missing(["query", "ticket"], Value::Null).into_request()
        })?;
        let redeemed = api.redeem.execute(key).await?;
        let target = match &redeemed {
            Some(ticket) => match &ticket.path {
                Some(path) => {
                    let relative = path
                        .strip_prefix(Self::ROOT.trim_end_matches('/'))
                        .unwrap_or(path);
                    let relative = utf8_percent_encode(relative, UNRESERVED);
                    format!("{}?redirectTo={relative}", GrafanaSessionCookie::CALLBACK)
                }
                None => GrafanaSessionCookie::CALLBACK.to_owned(),
            },
            None => GrafanaSessionCookie::LOGIN.to_owned(),
        };
        let mut response = Redirect::to(&target).into_response();
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Some(ticket) = redeemed {
            api.cookie
                .set(&mut response, &ticket.token, GRAFANA_SESSION_SECONDS, false)?;
        }
        Ok(response)
    }

    async fn authorize(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Response, ApiError> {
        let token = GrafanaSessionCookie::read(&headers);
        let identity = api.identity.execute(token, Utc::now()).await?;
        let query = Query::new(raw.as_deref());
        let names = ["client_id", "redirect_uri", "scope", "state"];
        let detail: Vec<_> = names
            .into_iter()
            .filter(|name| query.one(name).is_none())
            .map(|name| ValidationIssue::missing(["query", name], Value::Null))
            .collect();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let state = query.one("state").unwrap_or_default();
        let client = GrafanaClient {
            client_id: query.one("client_id").unwrap_or_default().to_owned(),
            redirect_uri: query.one("redirect_uri").unwrap_or_default().to_owned(),
        };
        let Some(code) = api.authorize.execute(&identity.agent, &client).await? else {
            return Ok(OAuthError::Request.response());
        };
        let parameters: String = form_urlencoded::Serializer::new(String::new())
            .append_pair("code", &code)
            .append_pair("state", state)
            .finish();
        let location = format!("{}?{parameters}", client.redirect_uri);
        let mut response = Redirect::temporary(&location).into_response();
        api.cookie.set(&mut response, "", 0, true)?;
        Ok(response)
    }

    async fn exchange(
        State(api): State<Arc<Self>>,
        request: Request,
    ) -> Result<Response, ApiError> {
        request_session(&api.identity, &request).await?;
        let code = read_code(request).await?;
        let access = api.token.execute(&code).await?;
        Ok(match access {
            Some(access) => Json(access).into_response(),
            None => OAuthError::Grant.response(),
        })
    }

    async fn profile(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        session(&api.identity, &headers).await?;
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, token)| scheme.eq_ignore_ascii_case("bearer") && !token.is_empty())
            .map(|(_, token)| token);
        let Some(token) = token else {
            return Ok(OAuthError::Token.response());
        };
        let Some(profile) = api.profile.execute(token).await? else {
            return Ok(OAuthError::Grant.response());
        };
        Ok(Json(ProfileResponse {
            sub: profile.uuid,
            name: &profile.name,
            email: &profile.name,
            role: GrafanaRole::Editor,
            organization: &profile.organization,
        })
        .into_response())
    }
}

async fn read_code(request: Request) -> Result<String, ApiError> {
    const CODE: &str = "code";
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|type_| type_.to_str().ok())
        .and_then(|type_| type_.split(';').next())
        .unwrap_or_default();
    let mut code = None;
    match content_type {
        "application/x-www-form-urlencoded" => {
            let body = to_bytes(request.into_body(), usize::MAX)
                .await
                .map_err(|error| {
                    if anyhow::Error::new(error)
                        .chain()
                        .any(|cause| cause.is::<http_body_util::LengthLimitError>())
                    {
                        ApiError::BodyTooLarge
                    } else {
                        ApiError::MalformedBody
                    }
                })?;
            code = form_urlencoded::parse(&body)
                .filter(|(name, _)| name == CODE)
                .map(|(_, value)| value.into_owned())
                .last();
        }
        "multipart/form-data" => {
            let mut form = Multipart::from_request(request, &())
                .await
                .map_err(|_| ApiError::MalformedBody)?;
            while let Some(field) = form
                .next_field()
                .await
                .map_err(super::upload::multipart_error)?
            {
                if field.name() == Some(CODE) {
                    code = Some(field.text().await.map_err(super::upload::multipart_error)?);
                }
            }
        }
        _ => {}
    }
    code.filter(|code| !code.is_empty())
        .ok_or_else(|| ValidationIssue::missing(["body", CODE], Value::Null).into_request())
}

pub struct GrafanaSessionCookie {
    path: String,
    secure: bool,
}

impl GrafanaSessionCookie {
    const NAME: &str = "PepeunitGrafana";
    const LOGIN: &str = "/grafana/login";
    pub const CALLBACK: &str = "/grafana/login/generic_oauth";

    pub fn new(prefix: &str, secure: bool) -> Self {
        Self {
            path: format!("{prefix}/grafana/oidc/authorize"),
            secure,
        }
    }

    fn read(headers: &HeaderMap) -> Option<&str> {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|header| header.to_str().ok())
            .flat_map(|header| header.split(';'))
            .filter_map(|part| part.trim().split_once('='))
            .filter(|(name, _)| *name == Self::NAME)
            .map(|(_, value)| value.trim_matches('"'))
            .next_back()
    }

    fn set(
        &self,
        response: &mut Response,
        value: &str,
        max_age: i64,
        delete: bool,
    ) -> Result<(), ApiError> {
        let value = if delete { "\"\"" } else { value };
        let mut cookie = format!(
            "{}={value}; HttpOnly; Max-Age={max_age}; Path={}; SameSite=lax",
            Self::NAME,
            self.path
        );
        if self.secure {
            cookie.push_str("; Secure");
        }
        if delete {
            cookie.push_str(
                &Utc::now()
                    .format("; expires=%a, %d %b %Y %H:%M:%S GMT")
                    .to_string(),
            );
        }
        let cookie = HeaderValue::from_str(&cookie).map_err(anyhow::Error::from)?;
        response.headers_mut().insert(header::SET_COOKIE, cookie);
        Ok(())
    }
}
