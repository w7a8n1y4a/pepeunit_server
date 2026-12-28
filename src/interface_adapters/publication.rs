use crate::{entities::shared::error_code::ErrorCode, use_cases::instances::PublishedSnapshot};
use anyhow::Result;
use arc_swap::ArcSwap;
use bytes::Bytes;
use std::{
    ops::Deref,
    sync::{Arc, atomic::AtomicI32},
};

pub struct PublishedView {
    pub snapshot: ArcSwap<Publication>,
    pub page_limit: AtomicI32,
    pub error_codes: Bytes,
}

impl PublishedView {
    pub fn new(snapshot: PublishedSnapshot, maximum: i32) -> Result<Self> {
        Ok(Self {
            snapshot: ArcSwap::from_pointee(Publication::new(snapshot)?),
            page_limit: AtomicI32::new(maximum),
            error_codes: serde_json::to_vec(&ErrorCode::catalog())?.into(),
        })
    }

    pub fn replace(&self, snapshot: PublishedSnapshot) -> Result<()> {
        self.snapshot.store(Arc::new(Publication::new(snapshot)?));
        Ok(())
    }
}

pub struct Publication {
    data: PublishedSnapshot,
    pub instance_json: Bytes,
}

impl Publication {
    fn new(data: PublishedSnapshot) -> Result<Self> {
        Ok(Self {
            instance_json: serde_json::to_vec(&data.instance)?.into(),
            data,
        })
    }
}

impl Deref for Publication {
    type Target = PublishedSnapshot;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}
