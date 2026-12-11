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
    assert_eq!(sample.network_bytes_per_second, 0.0);

    fs::write(root.join("stat"), "cpu 200 0 0 170 30 0 0 0 40 0\n")?;
    write_network(root, 200, 600)?;
    let sample = monitor
        .measure(now + minute * 2, &[])
        .await?
        .context("Uplink counter growth")?;
    assert!(sample.network_bytes_per_second > 0.0);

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
    assert!(sample.network_bytes_per_second > 0.0);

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
    assert!(sample.network_bytes_per_second > 0.0);
    Ok(())
}

unit_cases!(
    async measures_vm_cpu_and_ram_with_external_network_only,
    async measures_configured_interface_without_discovering_routes,
);
