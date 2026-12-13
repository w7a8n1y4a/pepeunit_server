use std::sync::Arc;

use axum::{
    Json, Router,
    extract::State,
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};

use super::{ApiError, PublishedView, get_only};
use crate::use_cases::{
    federation::collection::PeerCollections,
    instances::public_dashboard::{
        DashboardVersionHistory, ReadDashboardVersions, ReadPublicDashboard,
    },
};

pub struct PublicDashboardApi<P, V> {
    pub dashboard: ReadPublicDashboard<P>,
    pub versions: ReadDashboardVersions<V>,
    pub published: Arc<PublishedView>,
}

impl<P: PeerCollections + 'static, V: DashboardVersionHistory + 'static> PublicDashboardApi<P, V> {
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
            .method_not_allowed_fallback(get_only)
            .with_state(Arc::new(self))
    }

    async fn dashboard(State(api): State<Arc<Self>>) -> Result<Response, ApiError> {
        let snapshot = api.published.snapshot.load_full();
        let dashboard = api.dashboard.execute(&snapshot).await?;
        Ok((
            [(header::CACHE_CONTROL, "public, max-age=60")],
            Json(dashboard.as_ref()),
        )
            .into_response())
    }

    async fn versions(State(api): State<Arc<Self>>) -> Response {
        let versions = api.versions.execute().await;
        (
            [(header::CACHE_CONTROL, "public, max-age=60")],
            Json(versions.as_ref()),
        )
            .into_response()
    }
}
