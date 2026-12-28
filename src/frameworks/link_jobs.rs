use anyhow::{Result, anyhow};
use std::sync::Arc;
use tokio::{sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::interface_adapters::federation_links::ActiveLinks;
use crate::use_cases::federation::delivery::Dispatch;

#[derive(Clone)]
pub(crate) struct LinkQueue(Arc<[mpsc::Sender<Dispatch>]>);

pub(crate) struct LinkWorkers(Vec<mpsc::Receiver<Dispatch>>);

impl LinkQueue {
    const SHARDS: usize = 16;
    const CAPACITY: usize = 32;

    pub(crate) fn new() -> (Self, LinkWorkers) {
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..Self::SHARDS)
            .map(|_| mpsc::channel(Self::CAPACITY))
            .unzip();
        (Self(senders.into()), LinkWorkers(receivers))
    }

    pub(crate) fn enqueue(&self, delivery: Dispatch) -> Result<()> {
        let i = (delivery.destination.proposal.as_u128() % Self::SHARDS as u128) as usize;
        self.0[i]
            .try_send(delivery)
            .map_err(|_| anyhow!("BufferFull"))
    }
}

impl LinkWorkers {
    pub(crate) fn start(
        self,
        service: Arc<ActiveLinks>,
        shutdown: CancellationToken,
    ) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        for mut queue in self.0 {
            let service = service.clone();
            let shutdown = shutdown.clone();
            tasks.spawn(async move {
                loop {
                    let delivery = tokio::select! {
                        ()=shutdown.cancelled()=>break,
                        delivery=queue.recv()=>match delivery{ Some(value)=>value, None=>break },
                    };
                    let output = delivery.output;
                    tokio::select! {
                        ()=shutdown.cancelled()=>break,
                        result=service.dispatch(delivery)=>if let Err(error)=result{
                            tracing::warn!(%output,%error,"Cannot deliver external UnitIO message");
                        }
                    }
                }
            });
        }
        tasks
    }
}
