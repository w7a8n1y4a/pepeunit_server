use anyhow::{Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::time::Instant;

use crate::entities::ethereum::rpc_host;

pub(crate) struct Pool {
    offset: usize,
    failures: HashMap<String, (u32, Instant)>,
}

impl Pool {
    const MAX_NODES: usize = 4;
    const COOLDOWN: Duration = Duration::from_secs(300);

    pub(crate) fn new(offset: usize) -> Self {
        Self {
            offset,
            failures: HashMap::new(),
        }
    }

    pub(crate) fn rotate(&mut self, endpoints: &[String], now: Instant) -> Result<Vec<String>> {
        let mut unique = HashSet::new();
        let mut nodes = Vec::new();
        for url in endpoints {
            if let Some(host) = rpc_host(url)
                && unique.insert(host.clone())
            {
                let cooling = self
                    .failures
                    .get(&host)
                    .is_some_and(|(_, retry)| *retry > now);
                nodes.push((cooling, url.clone()));
            }
        }
        self.failures.retain(|host, _| unique.contains(host));
        ensure!(
            nodes.len() >= 2,
            "Two independent Ethereum nodes are required"
        );
        let start = self.offset % nodes.len();
        nodes.rotate_left(start);
        self.offset = start + 1;
        nodes.sort_by_key(|(cooling, _)| *cooling);
        Ok(nodes
            .into_iter()
            .take(Self::MAX_NODES)
            .map(|(_, url)| url)
            .collect())
    }

    pub(crate) fn failed(&mut self, url: &str, now: Instant) {
        if let Some(host) = rpc_host(url) {
            let (failures, retry) = self.failures.entry(host).or_insert((0, now));
            *retry = now + Self::COOLDOWN * (1 << *failures);
            *failures = (*failures + 1).min(3);
        }
    }

    pub(super) fn failed_once(&self, url: &str) -> bool {
        rpc_host(url)
            .and_then(|host| self.failures.get(&host))
            .is_some_and(|(failures, _)| *failures == 1)
    }

    pub(crate) fn healthy(&mut self, url: &str) {
        if let Some(host) = rpc_host(url) {
            self.failures.remove(&host);
        }
    }
}
