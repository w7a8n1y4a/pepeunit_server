use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::PostgresStore;
use crate::use_cases::instances::metering::{IoStorage, MeteredUnits};
use crate::use_cases::telemetry::configuration::{Probe, ProbeRoute};
use crate::use_cases::telemetry::resources::ResourceMeter;

impl MeteredUnits for PostgresStore {
    fn resource_meter(&self) -> &ResourceMeter {
        &self.resources
    }

    async fn io_storage(&self, end: DateTime<Utc>) -> Result<Vec<IoStorage>> {
        let rows: Vec<(Uuid, Uuid, i32)> = sqlx::query_as(
            "SELECT uuid, creator_uuid, COALESCE(octet_length(state), 0)
             FROM units_io WHERE creator_uuid IS NOT NULL AND create_datetime < $1
                  AND creator_uuid IS DISTINCT FROM $2",
        )
        .bind(end.naive_utc())
        .bind(self.calibration_user())
        .fetch_all(&self.pool)
        .await
        .context("Read UnitIO state sizes")?;
        Ok(rows
            .into_iter()
            .map(|(unit_io_uuid, user_uuid, size)| IoStorage {
                unit_io_uuid,
                user_uuid,
                stored_bytes: size as u64,
            })
            .collect())
    }
}

pub(crate) struct CalibrationProbe {
    store: PostgresStore,
    probe: Arc<Probe>,
    workers: usize,
}

impl PostgresStore {
    pub(crate) fn start_probe(
        &self,
        workers: usize,
        route_limit: usize,
    ) -> Result<CalibrationProbe> {
        let creator_uuid = self.resources.probe_user();
        let probe = Arc::new(Probe::new(creator_uuid, workers, route_limit)?);
        ensure!(
            self.billing.start_calibration(creator_uuid),
            "Calibration is already running"
        );
        self.resources.set_probe(Some(probe.clone()));
        Ok(CalibrationProbe {
            store: self.clone(),
            probe,
            workers,
        })
    }
}

impl CalibrationProbe {
    pub(crate) fn renew(&mut self) -> Result<()> {
        let resources = &self.store.resources;
        let next = Arc::new(Probe::new(
            resources.probe_user(),
            self.workers,
            self.probe.routes.len(),
        )?);
        resources.set_probe(Some(next.clone()));
        self.probe = next;
        Ok(())
    }

    pub(crate) fn routes(&self) -> &[ProbeRoute] {
        &self.probe.routes
    }

    pub(crate) fn counts(&self) -> (u64, u64, u64) {
        self.probe.counts()
    }

    pub(crate) async fn flush(&self) -> Result<()> {
        self.store.resources.flush_data_pipe().await
    }
}

impl Drop for CalibrationProbe {
    fn drop(&mut self) {
        self.store.resources.set_probe(None);
        self.store.billing.finish_calibration();
    }
}
