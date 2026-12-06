use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use reqwest::{Response, Url};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

use crate::entities::instances::http_limits::HttpLimits;
use crate::use_cases::errors::Fault;

#[derive(Clone)]
pub(crate) struct HttpBudget {
    slots: Arc<Semaphore>,
    pending: Arc<Semaphore>,
    hosts: Arc<Mutex<HashMap<String, Weak<Semaphore>>>>,
    per_host: usize,
    pub(crate) maximum_pages: usize,
    pub(crate) deadline: Duration,
}

pub(crate) struct HttpPermit {
    _host: OwnedSemaphorePermit,
    _slot: OwnedSemaphorePermit,
}

pub struct LimitedResponse {
    response: Response,
    permit: HttpPermit,
}

impl HttpBudget {
    const QUEUE_MULTIPLIER: usize = 4;

    pub(crate) fn new() -> Self {
        let maximum = HttpLimits::UPSTREAM_MAX_IN_FLIGHT;
        Self {
            slots: Arc::new(Semaphore::new(maximum)),
            pending: Arc::new(Semaphore::new(maximum * Self::QUEUE_MULTIPLIER)),
            hosts: Arc::default(),
            per_host: maximum.div_ceil(2),
            maximum_pages: HttpLimits::UPSTREAM_MAX_PAGES,
            deadline: Duration::from_secs(HttpLimits::JOB_TIMEOUT_SECONDS),
        }
    }

    pub(crate) async fn acquire(&self, url: &Url, wait: Duration) -> Result<HttpPermit, Fault> {
        let busy = || Fault::overloaded("The outbound HTTP pool is full");
        let _pending = self.pending.try_acquire().map_err(|_| busy())?;
        let host = {
            let key = url.host_str().unwrap_or_default();
            let mut hosts = self.hosts.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(host) = hosts.get(key).and_then(Weak::upgrade) {
                host
            } else {
                hosts.retain(|_, host| host.strong_count() > 0);
                let host = Arc::new(Semaphore::new(self.per_host));
                hosts.insert(key.to_owned(), Arc::downgrade(&host));
                host
            }
        };
        timeout(wait, async {
            let host = host.acquire_owned().await.map_err(|_| busy())?;
            let slot = self
                .slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| busy())?;
            Ok(HttpPermit {
                _host: host,
                _slot: slot,
            })
        })
        .await
        .map_err(|_| busy())?
    }
}

impl LimitedResponse {
    pub(crate) fn new(response: Response, permit: HttpPermit) -> Self {
        Self { response, permit }
    }

    pub(crate) fn bytes_stream(self) -> impl Stream<Item = Result<Bytes, reqwest::Error>> + Send {
        let Self { response, permit } = self;
        response.bytes_stream().map(move |chunk| {
            let _permit = &permit;
            chunk
        })
    }
}

impl Deref for LimitedResponse {
    type Target = Response;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

impl DerefMut for LimitedResponse {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.response
    }
}
