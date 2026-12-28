use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::entities::instances::monitoring::ResourceMetric;

#[derive(Deserialize, Serialize)]
pub struct BackendErrorGroup {
    pub count: i64,
    pub message: String,
}

#[derive(Deserialize, Serialize)]
pub struct InstanceDailySummary {
    pub errors: Vec<BackendErrorGroup>,
}

#[derive(Deserialize, Serialize)]
pub struct UnitErrorCount {
    pub unit_name: String,
    pub error_count: i64,
}

#[derive(Deserialize, Serialize)]
pub struct UnitDailySummary {
    pub units: Vec<UnitErrorCount>,
}

#[derive(Deserialize, Serialize)]
pub struct ResourceLimitReport {
    pub metrics: IndexMap<ResourceMetric, f64>,
    #[serde(default)]
    pub limits: IndexMap<ResourceMetric, u64>,
}
