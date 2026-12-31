use anyhow::{Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::time::Instant;

use crate::entities::ethereum::rpc_host;

pub(crate) struct Pool {
    offset: usize,
    turns: usize,
    failures: HashMap<String, (u32, Instant)>,
}

impl Pool {
    const COOLDOWN: Duration = Duration::from_secs(300);

    pub(crate) fn new(offset: usize) -> Self {
        Self {
            offset,
            turns: 0,
            failures: HashMap::new(),
        }
    }

    pub(crate) fn rotate(&mut self, endpoints: &[String], now: Instant) -> Result<Vec<String>> {
        let mut unique = HashSet::new();
        let mut nodes = Vec::new();
        for url in endpoints {
            if let Some(host) = rpc_host(url)
                && unique.insert(host.clone())
                && self
                    .failures
                    .get(&host)
                    .is_none_or(|(_, retry)| now >= *retry)
            {
                nodes.push(url.clone());
            }
        }
        self.failures.retain(|host, _| unique.contains(host));
        ensure!(
            nodes.len() >= 2,
            "Two independent Ethereum nodes are required"
        );
        let start = self.offset % nodes.len();
        nodes.rotate_left(start);
        self.offset = start + 2;
        self.turns += 1;
        if self.turns >= nodes.len().div_ceil(2) {
            self.offset += usize::from(nodes.len().is_multiple_of(2));
            self.turns = 0;
        }
        Ok(nodes)
    }

    pub(crate) fn failed(&mut self, url: &str, now: Instant) {
        if let Some(host) = rpc_host(url) {
            let (failures, retry) = self.failures.entry(host).or_insert((0, now));
            *retry = now + Self::COOLDOWN * (1 << *failures);
            *failures = (*failures + 1).min(3);
        }
    }

    pub(crate) fn healthy(&mut self, url: &str) {
        if let Some(host) = rpc_host(url) {
            self.failures.remove(&host);
        }
    }
}
