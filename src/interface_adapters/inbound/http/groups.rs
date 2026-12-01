use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::Serialize;
use uuid::Uuid;

use super::units::{UnitListResponse, UnitResponse};
use super::validation::legacy_timestamp;
use super::{
    ApiError, PublishedView, Query, ValidationIssue, ValidationResponse, get_only, session,
};
use crate::entities::devices::group::UnitGroup;
use crate::use_cases::devices::groups::{
    AddGroupUnit, ChangeUnitGroup, CreateUnitGroup, GroupFilter, ListGroupUnits, ListUnitGroups,
    MemberFilter, ReadUnitGroup, RemoveGroupUnit, RemoveUnitGroup, UnitGroupMembers,
};
use crate::use_cases::identity::icons::IconImages;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};

pub struct UnitGroupsApi<R, T, I> {
    pub identity: ResolveAgent<T, R>,
    pub list: ListUnitGroups<R>,
    pub read: ReadUnitGroup<R>,
    pub create: CreateUnitGroup<R, I>,
    pub change: ChangeUnitGroup<R>,
    pub remove: RemoveUnitGroup<R>,
    pub members: ListGroupUnits<R>,
    pub add_member: AddGroupUnit<R>,
    pub remove_member: RemoveGroupUnit<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct GroupResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    name: String,
    create_datetime: String,
    creator_uuid: Uuid,
}

#[derive(Serialize)]
struct GroupsResponse {
    count: i64,
    unit_groups: Vec<GroupResponse>,
}

impl From<UnitGroup> for GroupResponse {
    fn from(group: UnitGroup) -> Self {
        Self {
            uuid: group.uuid,
            icon_uuid: group.icon_uuid,
            name: group.name,
            create_datetime: legacy_timestamp(group.create_datetime),
            creator_uuid: group.creator_uuid,
        }
    }
}

impl<R, T, I> UnitGroupsApi<R, T, I>
where
    R: UnitGroupMembers + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    I: IconImages + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let collection = format!("{prefix}/unit_groups");
        let group = format!("{collection}/{{uuid}}");
        Router::new()
            .route(
                &collection,
                get(Self::list).post(Self::create).head(get_only),
            )
            .route(
                &group,
                get(Self::read)
                    .patch(Self::change)
                    .delete(Self::remove)
                    .head(get_only),
            )
            .route(&format!("{group}/units"), get(Self::members).head(get_only))
            .route(
                &format!("{group}/units/{{unit_uuid}}"),
                post(Self::add_member).delete(Self::remove_member),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn create(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<GroupResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let [name] = ValidationIssue::strings(body, ["name"], Vec::new())?;
        let created = api.create.execute(&identity.agent, name).await?;
        Ok((StatusCode::CREATED, Json(created.into())))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Result<Json<GroupsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = GroupQuery::groups(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let page = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(Json(GroupsResponse {
            count: page.total_count,
            unit_groups: page.items.into_iter().map(GroupResponse::from).collect(),
        }))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<Json<GroupResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.read.execute(&identity.agent, uuid).await?.into()))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<GroupResponse>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let name = ValidationIssue::optional_string(body, "name")?;
        Ok(Json(
            api.change
                .execute(&identity.agent, uuid, name.as_deref())
                .await?
                .into(),
        ))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.remove.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn members(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
        Path(uuid): Path<String>,
    ) -> Result<Json<UnitListResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = GroupQuery::members(query.as_deref())?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let units = api
            .members
            .execute(&identity.agent, uuid, filter, page, maximum)
            .await?;
        Ok(Json(UnitListResponse {
            count: units.total_count,
            units: units.items.into_iter().map(UnitResponse::from).collect(),
        }))
    }

    async fn add_member(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path((uuid, unit)): Path<(String, String)>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let unit = ValidationIssue::path_uuid("unit_uuid", &unit)?;
        api.add_member.execute(&identity.agent, uuid, unit).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn remove_member(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path((uuid, unit)): Path<(String, String)>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let unit = ValidationIssue::path_uuid("unit_uuid", &unit)?;
        api.remove_member
            .execute(&identity.agent, uuid, unit)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

struct GroupQuery;

impl GroupQuery {
    const UUIDS: &str = "uuids";
    const UNIT: &str = "unit_uuid";
    const SEARCH: &str = "search_string";
    const CREATED_ORDER: &str = "order_by_create_date";
    const GROUP_NAME_ORDER: &str = "order_by_group_name";
    const UNIT_NAME_ORDER: &str = "order_by_unit_name";

    fn groups(raw: Option<&str>) -> Result<(GroupFilter, PageRequest), ApiError> {
        let query = Query::new(raw);
        let mut detail = Vec::new();
        let uuids = query.uuids(Self::UUIDS, &mut detail);
        let member = query.uuid(Self::UNIT, &mut detail);
        let name_order = query
            .order(Self::GROUP_NAME_ORDER, &mut detail)
            .unwrap_or(SortOrder::Ascending);
        let date_order = query
            .order(Self::CREATED_ORDER, &mut detail)
            .unwrap_or(SortOrder::Descending);
        let page = query.page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let search = query.one(Self::SEARCH).unwrap_or_default().to_owned();
        Ok((
            GroupFilter {
                uuids,
                member,
                search,
                date_order,
                name_order,
            },
            page,
        ))
    }

    fn members(raw: Option<&str>) -> Result<(MemberFilter, PageRequest), ApiError> {
        let query = Query::new(raw);
        let mut detail = Vec::new();
        let order = query
            .order(Self::UNIT_NAME_ORDER, &mut detail)
            .unwrap_or(SortOrder::Ascending);
        let page = query.page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let search = query.one(Self::SEARCH).unwrap_or_default().to_owned();
        Ok((MemberFilter { search, order }, page))
    }
}
