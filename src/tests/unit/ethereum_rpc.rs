use anyhow::{Result, bail};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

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
struct Wire(Arc<Mutex<Vec<String>>>);

impl Wire {
    fn calls(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    fn rpc(&self) -> EthereumRpc<Self> {
        EthereumRpc::with_transport(self.clone(), 0)
    }
}

impl Transport for Wire {
    async fn send(&self, url: &str, method: &str, params: Value) -> Result<Vec<u8>> {
        let host = rpc_host(url).unwrap();
        let name = host.strip_suffix(".invalid").unwrap();
        self.0.lock().unwrap().push(name.to_owned());
        if name.starts_with("down") {
            bail!("Offline")
        }
        let result = match method {
            "eth_chainId" => json!(if name == "wrong" { "0x5" } else { "0x1" }),
            "eth_getBlockByNumber" => {
                let n = match params[0].as_str().unwrap() {
                    "finalized" if name == "ahead" => 11,
                    "finalized" if name == "stale" => 9,
                    "finalized" => 10,
                    tag => u64::from_str_radix(&tag[2..], 16)?,
                };
                let count = if name.starts_with("many") { 5 } else { 1 };
                let value = if name == "fake" { "0x777" } else { "0x123" };
                let transactions = (1..=count)
                    .map(|tx| {
                        json!({
                            "hash":hash(tx), "from":SENDER, "to":TARGET, "value":value
                        })
                    })
                    .collect::<Vec<_>>();
                json!({
                    "number":format!("{n:#x}"), "timestamp":format!("{:#x}",n*12),
                    "hash":hash(if name == "fork" { 999 } else { n }),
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

async fn rpc_uses_two_hosts_then_rotates_without_fanout() -> Result<()> {
    let wire = Wire::default();
    let rpc = wire.rpc();
    let nodes = urls(&["a", "b", "c", "d", "e", "f"]);
    let mut head = rpc.finalized(&nodes, None).await?;
    assert_eq!(wire.calls().len(), 4);
    assert_eq!(rpc.timestamp(&mut head, 9).await?.timestamp(), 108);
    let block = rpc.deposits(&mut head, TARGET, 10).await?;
    assert_eq!(block.transfers.len(), 1);
    assert_eq!(wire.calls().len(), 10);
    assert!(wire.calls().iter().all(|h| h == "a" || h == "b"));
    rpc.finalized(&nodes, None).await?;
    assert_eq!(wire.calls().len(), 14);
    assert!(wire.calls()[10..].iter().all(|h| h == "c" || h == "d"));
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

async fn rpc_reserves_must_confirm_the_chain_and_deposits() -> Result<()> {
    let wire = Wire::default();
    let rpc = wire.rpc();
    let mut head = rpc
        .finalized(&urls(&["fake", "b", "wrong", "c", "unused"]), None)
        .await?;
    let block = rpc.deposits(&mut head, TARGET, 10).await?;
    assert_eq!(block.transfers[0].amount_wei.to_string(), "291");
    assert_eq!(wire.calls().len(), 13);
    assert_eq!(&head.endpoints[..2], urls(&["b", "c"]));
    rpc.timestamp(&mut head, 9).await?;
    assert_eq!(wire.calls().len(), 15);
    assert!(!wire.calls().iter().any(|node| node == "unused"));

    let wire = Wire::default();
    let rpc = wire.rpc();
    let head = rpc
        .finalized(&urls(&["fork", "a", "b", "unused"]), None)
        .await?;
    assert_eq!(head.hash, hash(10));
    assert_eq!(wire.calls().len(), 6);
    let wire = Wire::default();
    let head = wire
        .rpc()
        .finalized(&urls(&["ahead", "a", "unused"]), None)
        .await?;
    assert_eq!(head.number, 10);
    assert_eq!(wire.calls().len(), 5);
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
    assert_eq!(wire.calls().len(), 4);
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
    assert_eq!(wire.calls().len(), 12);
    Ok(())
}

fn rpc_retries_only_after_endpoint_cooldown() -> Result<()> {
    let nodes = urls(&["a", "b", "c"]);
    let mut pool = Pool::new(1);
    let now = Instant::now();
    assert_eq!(pool.rotate(&nodes, now)?[0], nodes[1]);
    pool.failed(&nodes[0], now);
    assert!(
        !pool
            .rotate(&nodes, now + Duration::from_secs(299))?
            .contains(&nodes[0])
    );
    let retry = now + Duration::from_secs(300);
    assert!(pool.rotate(&nodes, retry)?.contains(&nodes[0]));
    pool.failed(&nodes[0], retry);
    assert!(
        !pool
            .rotate(&nodes, retry + Duration::from_secs(599))?
            .contains(&nodes[0])
    );
    Ok(())
}

fn rpc_pairs_change_after_an_even_pool_rotation() -> Result<()> {
    let mut pool = Pool::new(0);
    let nodes = urls(&["a", "b", "c", "d"]);
    for pair in [["a", "b"], ["c", "d"], ["b", "c"], ["d", "a"]] {
        assert_eq!(&pool.rotate(&nodes, Instant::now())?[..2], urls(&pair));
    }
    Ok(())
}

fn ethereum_polling_is_jittered_paced_and_backs_off_on_errors() {
    assert_eq!(Schedule::initial(1024).as_millis(), 1024);
    assert!(Schedule::initial(u64::MAX) < Duration::from_secs(300));
    let mut schedule = Schedule::default();
    let elapsed = Duration::from_secs(34);
    for jitter in [0, 30, 60] {
        let rest = schedule.delay(&Ok(false), elapsed, jitter);
        assert_eq!((rest + elapsed).as_secs(), 270 + jitter);
    }
    assert_eq!(schedule.delay(&Ok(true), elapsed, 0).as_secs(), 10);
    assert_eq!(schedule.delay(&Ok(true), elapsed, 15).as_secs(), 25);
    let error = Err(anyhow::anyhow!("offline"));
    for expected in [30, 60, 120, 240, 480, 480] {
        assert_eq!(schedule.delay(&error, elapsed, 0).as_secs(), expected);
    }
    schedule.delay(&Ok(false), elapsed, 0);
    assert_eq!(schedule.delay(&error, elapsed, 0).as_secs(), 30);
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
    async rpc_uses_two_hosts_then_rotates_without_fanout,
    async rpc_deduplicates_hosts_and_never_trusts_a_single_node,
    async rpc_reserves_must_confirm_the_chain_and_deposits,
    async rpc_rejects_stale_or_conflicting_cursors_without_rechecking_matching_tips,
    async rpc_bounds_failures_and_bulk_receipt_requests,
    sync rpc_retries_only_after_endpoint_cooldown,
    sync rpc_pairs_change_after_an_even_pool_rotation,
    sync ethereum_polling_is_jittered_paced_and_backs_off_on_errors,
    async disabled_billing_never_polls_ethereum,
);
