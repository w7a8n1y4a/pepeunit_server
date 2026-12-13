use std::{future::Future, sync::Arc, time::Duration};

use moka::sync::Cache;
use sha2::{Digest, Sha256};

pub(super) struct DocumentCache<T>(Cache<[u8; 32], Arc<T>>);

impl<T> Clone for DocumentCache<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Send + Sync + 'static> DocumentCache<T> {
    pub(super) fn new() -> Self {
        Self(
            Cache::builder()
                .max_capacity(16)
                .time_to_live(Duration::from_secs(5))
                .build(),
        )
    }

    pub(super) async fn read<E, F>(
        &self,
        bytes: Vec<u8>,
        parse: impl FnOnce(Vec<u8>) -> F,
    ) -> Result<Arc<T>, E>
    where
        F: Future<Output = Result<T, E>>,
    {
        const MAX_CACHED_INPUT: usize = 64 * 1024;
        if bytes.len() > MAX_CACHED_INPUT {
            return parse(bytes).await.map(Arc::new);
        }
        let key = Sha256::digest(&bytes).into();
        if let Some(value) = self.0.get(&key) {
            return Ok(value);
        }
        let value = Arc::new(parse(bytes).await?);
        self.0.insert(key, value.clone());
        Ok(value)
    }
}
