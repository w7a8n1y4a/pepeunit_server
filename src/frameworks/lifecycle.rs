use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use tokio::process::Command;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};
use tokio_util::sync::CancellationToken;

use crate::use_cases::operations::restart::InstanceRestart;

pub(super) fn child_command() -> std::io::Result<Command> {
    let mut command = if cfg!(target_os = "linux") {
        Command::new("/proc/self/exe")
    } else {
        Command::new(std::env::current_exe()?)
    };
    command.kill_on_drop(true);
    Ok(command)
}

#[derive(Clone, Default)]
pub struct RestartRequest(CancellationToken);

impl RestartRequest {
    const RESPONSE_GRACE: Duration = Duration::from_secs(1);

    pub async fn requested(&self) {
        self.0.cancelled().await;
    }
}

impl InstanceRestart for RestartRequest {
    fn request_after_response(&self) {
        let request = self.0.clone();
        drop(tokio::spawn(async move {
            tokio::time::sleep(Self::RESPONSE_GRACE).await;
            request.cancel();
        }));
    }
}

pub fn termination() -> Result<impl Future<Output = Result<()>>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
            Ok(())
        })
    }
    #[cfg(not(unix))]
    Ok(async { Ok(tokio::signal::ctrl_c().await?) })
}

pub fn interval(period: Duration) -> Interval {
    let mut ticker = interval_at(Instant::now() + period, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

pub fn until_hourly_minute(minute: u32) -> Duration {
    use chrono::{TimeDelta, Timelike, Utc};
    let now = Utc::now();
    let next = now
        .with_minute(minute)
        .expect("Valid hourly minute")
        .with_second(0)
        .expect("First second")
        .with_nanosecond(0)
        .expect("First nanosecond");
    let next = if next <= now {
        next + TimeDelta::hours(1)
    } else {
        next
    };
    (next - now).to_std().expect("Future hourly schedule")
}

pub fn until_next_minute() -> Duration {
    use chrono::{TimeDelta, Timelike, Utc};
    let now = Utc::now();
    let next = (now + TimeDelta::minutes(1))
        .with_second(0)
        .expect("First second")
        .with_nanosecond(0)
        .expect("First nanosecond");
    (next - now).to_std().expect("Future minute")
}

pub async fn hourly<F>(minute: u32, shutdown: CancellationToken, mut work: impl FnMut() -> F)
where
    F: Future<Output = ()>,
{
    const STEP_DELAY: Duration = Duration::from_secs(10);
    loop {
        let delay = until_hourly_minute(minute) + STEP_DELAY;
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = work() => {}
        }
    }
}
