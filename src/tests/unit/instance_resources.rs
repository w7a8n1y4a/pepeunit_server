use std::{fs, path::Path};

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};

use crate::interface_adapters::outbound::monitoring::linux::LinuxResources;
use crate::use_cases::instances::monitoring::collection::ResourceMeasurements;

fn write_network(root: &Path, uplink: u64, secondary: u64) -> Result<()> {
    fs::write(
        root.join("net/dev"),
        format!(
            "Inter-| Receive | Transmit\n\
             face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed\n\
             ens3: {uplink} 1 0 0 0 0 0 0 {uplink} 1 0 0 0 0 0 0\n\
             ens4: {secondary} 1 0 0 0 0 0 0 {secondary} 1 0 0 0 0 0 0\n\
             docker0: {secondary} 1 0 0 0 0 0 0 {secondary} 1 0 0 0 0 0 0\n"
        ),
    )?;
    Ok(())
}

async fn measures_vm_cpu_and_ram_with_external_network_only() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let root = fixture.path();
    fs::create_dir(root.join("net"))?;
    fs::write(root.join("stat"), "cpu 100 0 0 90 10 0 0 0 0 0\n")?;
    fs::write(
        root.join("meminfo"),
        "MemTotal: 1000 kB\nMemFree: 100 kB\nMemAvailable: 250 kB\nCached: 200 kB\n",
    )?;
    fs::write(
        root.join("net/route"),
        "Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\n\
         ens3 00000000 0100000A 0003 0 0 100 00000000 0 0 0\n\
         ens4 00000000 0100010A 0003 0 0 200 00000000 0 0 0\n\
         docker0 000011AC 00000000 0001 0 0 0 0000FFFF 0 0 0\n",
    )?;
    write_network(root, 100, 100)?;
    let now = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).context("Start minute")?;
    let minute = TimeDelta::minutes(1);
    let mut monitor = LinuxResources::new(root.to_path_buf());
    assert!(monitor.measure(now, &[]).await?.is_none());

    fs::write(root.join("stat"), "cpu 150 0 0 130 20 0 0 0 20 0\n")?;
    write_network(root, 100, 500)?;
    let sample = monitor
        .measure(now + minute, &[])
        .await?
        .context("Second measurement")?;
    assert_eq!(sample.cpu_percent, 50.0);
    assert_eq!(sample.ram_percent, 75.0);
    assert_eq!(
        sample.network_rx_bytes_per_second + sample.network_tx_bytes_per_second,
        0.0
    );

    fs::write(root.join("stat"), "cpu 200 0 0 170 30 0 0 0 40 0\n")?;
    write_network(root, 200, 600)?;
    let sample = monitor
        .measure(now + minute * 2, &[])
        .await?
        .context("Uplink counter growth")?;
    assert!(sample.network_rx_bytes_per_second + sample.network_tx_bytes_per_second > 0.0);

    fs::write(root.join("stat"), "cpu 250 0 0 210 40 0 0 0 60 0\n")?;
    write_network(root, 10, 700)?;
    assert!(monitor.measure(now + minute * 3, &[]).await?.is_none());
    Ok(())
}

async fn measures_configured_interface_without_discovering_routes() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let root = fixture.path();
    fs::create_dir(root.join("net"))?;
    fs::write(root.join("stat"), "cpu 100 0 0 100 0 0 0 0\n")?;
    fs::write(
        root.join("meminfo"),
        "MemTotal: 1000 kB\nMemAvailable: 500 kB\n",
    )?;
    write_network(root, 100, 100)?;
    let now = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).context("Start minute")?;
    let minute = TimeDelta::minutes(1);
    let mut monitor = LinuxResources::new(root.to_path_buf());
    let secondary = ["ens4".to_owned()];
    assert!(monitor.measure(now, &secondary).await?.is_none());

    fs::write(root.join("stat"), "cpu 100 0 0 200 0 0 0 0\n")?;
    write_network(root, 100, 200)?;
    let sample = monitor
        .measure(now + minute, &secondary)
        .await?
        .context("Configured interface measurement")?;
    assert_eq!(sample.cpu_percent, 0.0);
    assert!(sample.network_rx_bytes_per_second + sample.network_tx_bytes_per_second > 0.0);

    let uplink = ["ens3".to_owned()];
    fs::write(root.join("stat"), "cpu 100 0 0 300 0 0 0 0\n")?;
    write_network(root, 400, 200)?;
    assert!(monitor.measure(now + minute * 2, &uplink).await?.is_none());

    fs::write(root.join("stat"), "cpu 100 0 0 400 0 0 0 0\n")?;
    write_network(root, 500, 200)?;
    let sample = monitor
        .measure(now + minute * 3, &uplink)
        .await?
        .context("Measurement after changing interfaces")?;
    assert!(sample.network_rx_bytes_per_second + sample.network_tx_bytes_per_second > 0.0);
    Ok(())
}

async fn billing_load_uses_independent_means_combined_capacity_and_forecast() -> Result<()> {
    use crate::entities::instances::monitoring::InstanceResourceSample;
    use crate::use_cases::instances::{
        metering::{BillingLoad, ReadLoad},
        monitoring::InstanceResourceHistory,
    };
    struct Measurements(DateTime<Utc>);

    impl InstanceResourceHistory for Measurements {
        async fn samples(
            &self,
            start: DateTime<Utc>,
            end: DateTime<Utc>,
        ) -> Result<Vec<InstanceResourceSample>> {
            Ok([
                (0, 90.0, 20.0, false),
                (2, 30.0, 90.0, false),
                (3, 100.0, 100.0, true),
                (9, f64::NAN, 0.0, false),
            ]
            .into_iter()
            .map(
                |(offset, cpu_percent, ram_percent, is_calibration)| InstanceResourceSample {
                    create_datetime: self.0 + TimeDelta::minutes(offset),
                    cpu_percent,
                    ram_percent,
                    is_calibration,
                    network_rx_bytes_per_second: 2.0,
                    network_tx_bytes_per_second: 4.0,
                    pu_instance_network_speed_limit: 10,
                    pu_instance_network_monthly_traffic_limit: 13_392_000,
                    pu_instance_network_traffic_reset_day: 1,
                    pu_instance_pg_size_limit: 100,
                    pu_instance_cc_size_limit: 300,
                    pg_used_bytes: 99,
                    cc_used_bytes: 181,
                    ..Default::default()
                },
            )
            .filter(|row| row.create_datetime >= start && row.create_datetime < end)
            .collect())
        }
        async fn network_traffic(&self, _: DateTime<Utc>, _: DateTime<Utc>) -> Result<(u64, f64)> {
            Ok((2, 240.0))
        }
    }

    let start = DateTime::parse_from_rfc3339("2026-03-10T00:00:00Z")?.to_utc();
    let load = ReadLoad {
        history: Measurements(start),
    };
    let samples = load.samples(start + TimeDelta::minutes(9)).await?;
    assert_eq!(samples.len(), 2);
    assert_eq!(samples[0].forecast_bytes, 31.0 * 86400.0 * 10.0 / 3.0);
    assert_eq!(samples[1].forecast_bytes, 31.0 * 86400.0 * 4.0);
    let reading = load
        .execute(start + TimeDelta::minutes(9))
        .await?
        .context("Current reading")?;
    assert_eq!((reading.cpu_percent, reading.ram_percent), (60.0, 55.0));
    assert_eq!(reading.disk_percent, 70.0);
    assert!((reading.network_percent - (100.0 * 2.0 / 3.0 + 80.0) / 2.0).abs() < 1e-10);
    assert!(
        load.execute(start + TimeDelta::minutes(12))
            .await?
            .is_none()
    );
    for (percent, k) in [
        (0.0, 1.0),
        (70.0, 1.0),
        (80.0, 32_f64.powf(0.25)),
        (90.0, 32.0),
        (150.0, 32.0),
    ] {
        assert_eq!(
            BillingLoad {
                cpu_percent: percent,
                ..Default::default()
            }
            .multiplier(),
            k
        );
    }
    Ok(())
}

unit_cases!(
    async billing_load_uses_independent_means_combined_capacity_and_forecast,
    async measures_vm_cpu_and_ram_with_external_network_only,
    async measures_configured_interface_without_discovering_routes,
);
