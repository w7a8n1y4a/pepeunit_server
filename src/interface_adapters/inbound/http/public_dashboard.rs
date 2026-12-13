use std::sync::Arc;

use axum::{
    Json, Router,
    extract::State,
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;

use super::{ApiError, PublishedView, get_only};
use crate::use_cases::{
    federation::collection::PeerCollections,
    instances::public_dashboard::{
        DashboardFederationStore, DashboardVersionHistory, ReadDashboardDevices,
        ReadDashboardVersions, ReadPublicDashboard,
    },
};

pub struct PublicDashboardApi<P, V> {
    pub dashboard: ReadPublicDashboard<P>,
    pub versions: ReadDashboardVersions<V>,
    pub devices: ReadDashboardDevices<P>,
    pub published: Arc<PublishedView>,
}

impl<P: PeerCollections + DashboardFederationStore + 'static, V: DashboardVersionHistory + 'static>
    PublicDashboardApi<P, V>
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/instance/dashboard/public"),
                get(Self::dashboard).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/dashboard/public/versions"),
                get(Self::versions).head(get_only),
            )
            .route(
                &format!("{prefix}/instance/dashboard/public/devices"),
                get(Self::devices).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .with_state(Arc::new(self))
    }

    async fn dashboard(State(api): State<Arc<Self>>) -> Result<Response, ApiError> {
        let snapshot = api.published.snapshot.load_full();
        let dashboard = api.dashboard.execute(&snapshot).await?;
        Ok(public_json(dashboard.as_ref()))
    }

    async fn versions(State(api): State<Arc<Self>>) -> Response {
        let versions = api.versions.execute().await;
        public_json(versions.as_ref())
    }

    async fn devices(State(api): State<Arc<Self>>) -> Response {
        let devices = api.devices.execute().await;
        public_json(devices.as_ref())
    }
}

fn public_json(payload: &impl Serialize) -> Response {
    (
        [(header::CACHE_CONTROL, "public, max-age=60")],
        Json(payload),
    )
        .into_response()
}
