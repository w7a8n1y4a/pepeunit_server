use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::{
    identity::{Agent, UserAgent, UserRole},
    instances::dashboard::{
        DashboardLogSource, DashboardLogs, DashboardMetric, DashboardWindow, MetricGroup,
    },
    shared::error_code::ErrorCode,
};
use crate::use_cases::instances::monitoring::dashboard::{
    DashboardLogFilter, DashboardLogsSource, DashboardMetricSource, ReadDashboardLogs,
    ReadDashboardMonitoring,
};

#[derive(Default)]
struct MonitoringSource {
    calls: AtomicUsize,
}

impl DashboardMetricSource for MonitoringSource {
    async fn metrics(
        &self,
        _: DashboardWindow,
        _: Option<MetricGroup>,
        _: DateTime<Utc>,
    ) -> Vec<DashboardMetric> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Vec::new()
    }
}

impl DashboardLogsSource for MonitoringSource {
    async fn logs(&self, _: DashboardLogFilter, _: DateTime<Utc>) -> Result<DashboardLogs> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(DashboardLogs {
            containers: Vec::new(),
            entries: Vec::new(),
            groups: Vec::new(),
            truncated: false,
            aggregation_available: true,
        })
    }
}

async fn instance_dashboard_checks_roles_before_accessing_monitoring() -> Result<()> {
    let monitoring = ReadDashboardMonitoring(MonitoringSource::default());
    let logs = ReadDashboardLogs(MonitoringSource::default());
    let now = Utc::now();
    for role in [UserRole::User, UserRole::Admin, UserRole::Owner] {
        let agent = Agent::User(UserAgent {
            uuid: Uuid::nil(),
            role,
        });
        let metrics = monitoring
            .execute(&agent, DashboardWindow::default(), None, now)
            .await;
        if role >= UserRole::Admin {
            assert!(!metrics?.status.prometheus);
        } else {
            assert_eq!(
                metrics.err().and_then(|error| error.error_code()),
                Some(ErrorCode::AccessRoleNotAllowed.number())
            );
        }
        for source in [DashboardLogSource::Backend, DashboardLogSource::Docker] {
            let filter = DashboardLogFilter {
                window: DashboardWindow::default(),
                source,
                search: None,
                container: None,
                levels: Vec::new(),
                view: None,
            };
            let entries = logs.execute(&agent, filter, now).await;
            if role == UserRole::Owner {
                assert!(entries?.entries.is_empty());
            } else {
                assert_eq!(
                    entries.err().and_then(|error| error.error_code()),
                    Some(ErrorCode::AccessRoleNotAllowed.number())
                );
            }
        }
    }
    assert_eq!(monitoring.0.calls.load(Ordering::Relaxed), 2);
    assert_eq!(logs.0.calls.load(Ordering::Relaxed), 2);
    Ok(())
}

unit_cases!(async instance_dashboard_checks_roles_before_accessing_monitoring);
