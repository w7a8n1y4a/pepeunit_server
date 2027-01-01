use anyhow::{Result, bail};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Barrier,
    time::{Instant, timeout},
};

use crate::entities::ethereum::{BlockRef, DepositBlock, DepositScan, rpc_host};
use crate::frameworks::ethereum::Schedule;
use crate::interface_adapters::outbound::ethereum::{
    EthereumRpc,
    rpc::{Transport, pool::Pool},
};
use crate::use_cases::ethereum::{DepositLedger, EthereumChain, SyncDeposits};

const TARGET: &str = "0x1111111111111111111111111111111111111111";
const SENDER: &str = "0x2222222222222222222222222222222222222222";

fn urls(hosts: &[&str]) -> Vec<String> {
    hosts
        .iter()
        .map(|host| format!("https://{host}.invalid/"))
        .collect()
}

fn hash(n: u64) -> String {
    format!("0x{n:064x}")
}

fn receipt(n: u64, tx: u64) -> Value {
    json!({
        "transactionHash":hash(tx), "blockHash":hash(n), "blockNumber":format!("{n:#x}"),
        "from":SENDER, "to":TARGET, "status":if tx == 5 { "0x0" } else { "0x1" },
    })
}

#[derive(Clone, Default)]
struct Wire {
    requests: Arc<Mutex<Vec<String>>>,
    start: Option<Arc<Barrier>>,
}

impl Wire {
    fn calls(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    fn rpc(&self) -> EthereumRpc<Self> {
        EthereumRpc::with_transport(self.clone(), 0)
    }
}

impl Transport for Wire {
    async fn send(&self, url: &str, method: &str, params: Value) -> Result<Vec<u8>> {
        let host = rpc_host(url).unwrap();
        let name = host.strip_suffix(".invalid").unwrap();
        self.requests.lock().unwrap().push(name.to_owned());
        if method == "eth_chainId"
            && let Some(start) = &self.start
        {
            timeout(Duration::from_secs(2), start.wait()).await?;
        }
        if name.starts_with("down") {
            bail!("Offline")
        }
        let result = match method {
            "eth_chainId" => json!(if name == "wrong" { "0x5" } else { "0x1" }),
            "eth_getBlockByNumber" => {
                let n = match params[0].as_str().unwrap() {
                    "finalized" if name == "ahead" => 11,
                    "finalized" if name.starts_with("stale") => 9,
                    "finalized" => 10,
                    tag => u64::from_str_radix(&tag[2..], 16)?,
                };
                if name == format!("miss{n}") || (name == "tiponly" && n != 10) {
                    bail!("Missing block");
                }
                let count = if name.starts_with("many") { 5 } else { 1 };
                let value = if name.starts_with("fake") {
                    "0x777"
                } else {
                    "0x123"
                };
                let transactions = (1..=count)
                    .map(|tx| {
                        json!({
                            "hash":hash(tx), "from":SENDER, "to":TARGET, "value":value
                        })
                    })
                    .collect::<Vec<_>>();
                json!({
                    "number":format!("{n:#x}"), "timestamp":format!("{:#x}",n*12),
                    "hash":hash(if name.starts_with("fork") { 999 } else { n }),
                    "parentHash":hash(n-1), "transactions":transactions
                })
            }
            "eth_getTransactionReceipt" => receipt(10, 1),
            "eth_getBlockReceipts" => json!((1..=5).map(|tx| receipt(10, tx)).collect::<Vec<_>>()),
            _ => bail!("Unexpected method"),
        };
        Ok(serde_json::to_vec(
            &json!({"jsonrpc":"2.0","id":1,"result":result}),
        )?)
    }
}

async fn rpc_contacts_four_hosts_in_parallel_and_rotates_larger_pools() -> Result<()> {
    let wire = Wire {
        start: Some(Arc::new(Barrier::new(4))),
        ..Wire::default()
    };
    let rpc = wire.rpc();
    let nodes = urls(&["a", "b", "c", "d", "e", "f"]);
    let mut head = rpc.finalized(&nodes, None).await?;
    assert_eq!(head.endpoints, nodes[..4]);
    assert_eq!(rpc.timestamp(&mut head, 9).await?.timestamp(), 108);
    let block = rpc.deposits(&mut head, TARGET, 10).await?;
    assert_eq!(block.transfers.len(), 1);
    for host in ["a", "b", "c", "d"] {
        assert_eq!(wire.calls().iter().filter(|h| *h == host).count(), 5);
    }
    assert_eq!(wire.calls().len(), 20);
    assert_eq!(rpc.finalized(&nodes, None).await?.endpoints, nodes[1..5]);
    assert_eq!(wire.calls().len(), 28);
    Ok(())
}

async fn rpc_deduplicates_hosts_and_never_trusts_a_single_node() -> Result<()> {
    let wire = Wire::default();
    let rpc = wire.rpc();
    let nodes = [
        "https://A.invalid/path",
        "http://a.invalid.:1122/other",
        "https://a.invalid/?x",
    ]
    .map(str::to_owned);
    assert!(rpc.finalized(&nodes, None).await.is_err());
    assert!(wire.calls().is_empty());
    assert_eq!(
        rpc_host("http://127.0.0.1/"),
        rpc_host("http://[::ffff:127.0.0.1]:9876")
    );
    assert_eq!(rpc_host("file:///tmp/fake"), None);
    let mut head = rpc.finalized(&urls(&["a", "fake"]), None).await?;
    assert!(rpc.deposits(&mut head, TARGET, 10).await.is_err());
    Ok(())
}

async fn rpc_requires_agreement_on_mainnet_and_confirmed_deposits() -> Result<()> {
    let wire = Wire::default();
    let rpc = wire.rpc();
    let mut head = rpc
        .finalized(&urls(&["fake", "b", "wrong", "c", "unused"]), None)
        .await?;
    assert_eq!(head.endpoints, urls(&["fake", "b", "c"]));
    let block = rpc.deposits(&mut head, TARGET, 10).await?;
    assert_eq!(block.transfers[0].amount_wei.to_string(), "291");
    assert_eq!(wire.calls().len(), 13);
    assert_eq!(head.endpoints, urls(&["b", "c"]));
    rpc.timestamp(&mut head, 9).await?;
    assert_eq!(wire.calls().len(), 15);
    assert!(!wire.calls().iter().any(|node| node == "unused"));

    let mut head = rpc
        .finalized(&urls(&["down", "a", "b", "wrong"]), None)
        .await?;
    assert_eq!(head.endpoints.len(), 2);
    assert_eq!(
        rpc.deposits(&mut head, TARGET, 10).await?.transfers.len(),
        1
    );
    Ok(())
}

async fn rpc_rejects_conflicting_pairs_of_headers_or_transfers() -> Result<()> {
    let rpc = Wire::default().rpc();
    assert!(
        rpc.finalized(&urls(&["fork", "a", "b", "fork2"]), None)
            .await
            .is_err()
    );
    let mut head = rpc
        .finalized(&urls(&["fake", "a", "b", "fake2"]), None)
        .await?;
    assert!(rpc.deposits(&mut head, TARGET, 10).await.is_err());
    Ok(())
}

async fn rpc_selects_highest_finalized_height_with_quorum() -> Result<()> {
    let wire = Wire::default();
    let head = wire
        .rpc()
        .finalized(&urls(&["stale", "ahead", "a"]), None)
        .await?;
    assert_eq!(head.number, 10);
    assert_eq!(head.endpoints, urls(&["ahead", "a"]));
    assert_eq!(wire.calls().len(), 7);

    let wire = Wire::default();
    let head = wire
        .rpc()
        .finalized(&urls(&["fork", "a", "stale"]), None)
        .await?;
    assert_eq!(head.number, 9);
    assert_eq!(head.endpoints, urls(&["a", "stale"]));
    assert_eq!(wire.calls().len(), 8);
    Ok(())
}

async fn rpc_rejects_stale_or_conflicting_cursors_without_rechecking_matching_tips() -> Result<()> {
    let cursor = BlockRef {
        number: 10,
        hash: hash(10),
    };
    let wire = Wire::default();
    let head = wire
        .rpc()
        .finalized(&urls(&["a", "b", "unused"]), Some(&cursor))
        .await?;
    assert_eq!(head.hash, cursor.hash);
    assert_eq!(wire.calls().len(), 6);
    let wire = Wire::default();
    let head = wire
        .rpc()
        .finalized(&urls(&["stale", "fork", "a", "b", "unused"]), Some(&cursor))
        .await?;
    assert_eq!(head.hash, cursor.hash);
    assert_eq!(&head.endpoints[..2], urls(&["a", "b"]));
    assert_eq!(wire.calls().len(), 8);
    let wire = Wire::default();
    assert!(
        wire.rpc()
            .finalized(&urls(&["a", "fork"]), Some(&cursor))
            .await
            .is_err()
    );
    assert_eq!(wire.calls().len(), 4);
    Ok(())
}

async fn rpc_single_failures_do_not_accumulate_across_blocks() -> Result<()> {
    let rpc = Wire::default().rpc();
    let nodes = urls(&["a", "miss9", "miss8", "tiponly"]);
    let mut head = rpc.finalized(&nodes, None).await?;
    rpc.timestamp(&mut head, 9).await?;
    assert_eq!(head.endpoints, nodes);
    rpc.timestamp(&mut head, 8).await?;
    assert_eq!(head.endpoints, nodes[..3]);
    rpc.timestamp(&mut head, 7).await?;
    assert_eq!(head.endpoints, nodes[..3]);
    Ok(())
}

async fn rpc_recovers_when_stale_hosts_separate_healthy_ones() -> Result<()> {
    let rpc = Wire::default().rpc();
    let cursor = BlockRef {
        number: 10,
        hash: hash(10),
    };
    let nodes = urls(&[
        "a", "stale1", "stale2", "fork", "b", "stale3", "stale4", "stale5",
    ]);
    let err = rpc.finalized(&nodes, Some(&cursor)).await.err().unwrap();
    assert!(err.to_string().contains("2 behind, 1 conflicting"));
    assert!(rpc.finalized(&nodes, Some(&cursor)).await.is_err());
    let head = rpc.finalized(&nodes, Some(&cursor)).await?;
    assert_eq!(head.endpoints.len(), 2);
    assert_eq!(head.hash, cursor.hash);
    Ok(())
}

async fn rpc_bounds_failures_and_bulk_receipt_requests() -> Result<()> {
    let wire = Wire::default();
    let rpc = wire.rpc();
    assert!(
        rpc.finalized(
            &urls(&["down1", "down2", "down3", "down4", "down5", "down6"]),
            None
        )
        .await
        .is_err()
    );
    assert_eq!(wire.calls().len(), 4);
    let mut head = rpc
        .finalized(&urls(&["down1", "many1", "many2"]), None)
        .await?;
    let block = rpc.deposits(&mut head, TARGET, 10).await?;
    assert_eq!(block.transfers.len(), 4);
    assert_eq!(wire.calls().len(), 13);
    Ok(())
}

fn rpc_failed_nodes_are_deprioritized_without_losing_quorum() -> Result<()> {
    let nodes = urls(&["a", "b", "c", "d", "e"]);
    let mut pool = Pool::new(0);
    let now = Instant::now();
    pool.failed(&nodes[0], now);
    assert_eq!(pool.rotate(&nodes, now)?, nodes[1..]);
    for url in &nodes {
        pool.failed(url, now);
    }
    assert_eq!(pool.rotate(&nodes[..4], now)?.len(), 4);
    assert_eq!(pool.rotate(&nodes[..2], now)?.len(), 2);
    Ok(())
}

fn ethereum_polling_runs_every_minute_even_after_an_error() {
    let elapsed = Duration::from_secs(34);
    let error = Err(anyhow::anyhow!("offline"));
    for result in [&Ok(false), &error] {
        assert_eq!(
            Schedule::delay(result, elapsed) + elapsed,
            Duration::from_secs(60)
        );
        assert_eq!(
            Schedule::delay(result, Duration::from_secs(70)),
            Duration::from_secs(1)
        );
    }
    assert_eq!(Schedule::delay(&Ok(true), elapsed), Duration::from_secs(10));
}

struct Disabled;

impl DepositLedger for Disabled {
    async fn scan_settings(&self) -> Result<Option<DepositScan>> {
        Ok(None)
    }

    async fn save_block(&self, _: &DepositScan, _: &DepositBlock) -> Result<()> {
        bail!("Billing disabled")
    }
}

async fn disabled_billing_never_polls_ethereum() -> Result<()> {
    let wire = Wire::default();
    let sync = SyncDeposits {
        ledger: Disabled,
        chain: wire.rpc(),
    };
    assert!(!sync.execute().await?);
    assert!(wire.calls().is_empty());
    Ok(())
}

unit_cases!(
    async rpc_contacts_four_hosts_in_parallel_and_rotates_larger_pools,
    async rpc_deduplicates_hosts_and_never_trusts_a_single_node,
    async rpc_requires_agreement_on_mainnet_and_confirmed_deposits,
    async rpc_rejects_conflicting_pairs_of_headers_or_transfers,
    async rpc_selects_highest_finalized_height_with_quorum,
    async rpc_rejects_stale_or_conflicting_cursors_without_rechecking_matching_tips,
    async rpc_single_failures_do_not_accumulate_across_blocks,
    async rpc_recovers_when_stale_hosts_separate_healthy_ones,
    async rpc_bounds_failures_and_bulk_receipt_requests,
    sync rpc_failed_nodes_are_deprioritized_without_losing_quorum,
    sync ethereum_polling_runs_every_minute_even_after_an_error,
    async disabled_billing_never_polls_ethereum,
);
