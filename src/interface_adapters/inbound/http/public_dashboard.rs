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
    instances::public_dashboard::{PublicDashboardHistory, ReadPublicDashboard},
};

pub struct PublicDashboardApi<H, P> {
    pub dashboard: ReadPublicDashboard<H, P>,
    pub published: Arc<PublishedView>,
}

impl<H: PublicDashboardHistory + 'static, P: PeerCollections + 'static> PublicDashboardApi<H, P> {
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/instance/dashboard/public"),
                get(Self::dashboard).head(get_only),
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
}
