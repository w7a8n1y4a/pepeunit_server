use super::*;
use tokio::net::UdpSocket;

#[derive(Default)]
pub(super) struct Clock(Mutex<Option<(Instant, i64)>>);

impl Clock {
    pub fn now(&self) -> i64 {
        self.0.lock().unwrap().map_or_else(
            || chrono::Utc::now().timestamp_millis(),
            |(at, ms)| ms + at.elapsed().as_millis() as i64,
        )
    }
    pub async fn sync(&self, source: &str, tolerance: i64) -> Result<()> {
        let addr = tokio::net::lookup_host(source)
            .await?
            .next()
            .context("NTP address")?;
        let sock = UdpSocket::bind(if addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        })
        .await?;
        sock.connect(addr).await?;
        let mut req = [0u8; 48];
        req[0] = 0x23;
        req[40..].copy_from_slice(&crypto::random()?[..8]);
        let mut resp = [0u8; 512];
        let start = Instant::now();
        sock.send(&req).await?;
        let n = sock.recv(&mut resp).await?;
        let end = Instant::now();
        let delta = end.duration_since(start).as_millis() as i64 / 2;
        ensure!(
            n >= 48
                && resp[0] & 7 == 4
                && resp[0] >> 6 != 3
                && (1..16).contains(&resp[1])
                && resp[24..32] == req[40..]
                && delta <= tolerance,
            "Invalid NTP sample"
        );
        let timestamp = u64::from_be_bytes(resp[40..48].try_into()?);
        let mut sec = (timestamp >> 32) as i64 - 2208988800;
        if sec < 0 {
            sec += 1 << 32;
        }
        let ms = sec * 1000 + (((timestamp & 0xffffffff) * 1000) >> 32) as i64 + delta;
        *self.0.lock().unwrap() = Some((end, ms));
        Ok(())
    }
}
