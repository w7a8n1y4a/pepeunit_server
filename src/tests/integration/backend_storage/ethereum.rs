use anyhow::{Context, Result};
use axum::{Json, Router, extract::Path, routing::post};
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use uuid::Uuid;

use super::TestDatabase;
use crate::entities::ethereum::{BlockRef, DepositBlock, Transfer};
use crate::entities::identity::{Agent, UserAgent};
use crate::interface_adapters::outbound::ethereum::EthereumRpc;
use crate::use_cases::billing::Accounts;
use crate::use_cases::billing::transactions::{
    Details, GroupBy, ReadTransactions, SortBy, TransactionFilter, TransactionKind,
};
use crate::use_cases::ethereum::DepositLedger;
use crate::use_cases::ethereum::{SyncDeposits, WalletAccounts};
use crate::use_cases::pagination::{Page, SortOrder};

const ADDRESS: &str = "0x1111111111111111111111111111111111111111";
const WALLET: &str = "0x2222222222222222222222222222222222222222";

fn hash(number: u64) -> String {
    format!("0x{number:064x}")
}

fn rpc(request: Value, node: &str, now: i64) -> Json<Value> {
    let params = &request["params"];
    let result = match request["method"].as_str() {
        Some("eth_chainId") => json!(if node == "wrong" { "0x5" } else { "0x1" }),
        Some("eth_getBlockByNumber") => {
            let number = match params[0].as_str() {
                Some("0x1") => 1,
                Some("0x2") => 2,
                _ => 3,
            };
            let at = now + (number as i64 - 3) * 12 + 1;
            let amount = if node == "false_amount" {
                "0x999"
            } else {
                "0xde0b6b3a7640001"
            };
            json!({
                "number": format!("{number:#x}"), "timestamp": format!("{at:#x}"),
                "hash": hash(number), "parentHash": hash(number - 1),
                "transactions": [
                    {"from": WALLET, "to": ADDRESS, "hash": hash(number * 10), "value": amount},
                    {"from": WALLET, "to": ADDRESS, "hash": hash(number * 10 + 1), "value": "0x1"},
                    {"from": WALLET, "to": ADDRESS, "hash": hash(number * 10 + 2), "value": "0x0"},
                    {"from": ADDRESS, "to": WALLET, "hash": hash(number * 10 + 3), "value": "0x2"}
                ]
            })
        }
        Some("eth_getTransactionReceipt") => {
            let tx = params[0].as_str().unwrap();
            let id = u64::from_str_radix(&tx[2..], 16).unwrap();
            let number = id / 10;
            json!({
                "status": if id.is_multiple_of(10) { "0x1" } else { "0x0" },
                "transactionHash": tx,
                "blockHash": hash(number),
                "blockNumber": format!("{number:#x}"),
                "to": ADDRESS, "from": WALLET,
            })
        }
        _ => Value::Null,
    };
    Json(json!({"result":result, "jsonrpc":"2.0", "id":1}))
}

async fn ethereum_ingestion_keeps_credits_with_the_historical_payer() -> Result<()> {
    let db = TestDatabase::new().await?;
    let owner = db.register(&TestDatabase::key()?).await?;
    let other = db.register(&TestDatabase::key()?).await?;
    let mut listeners = Vec::new();
    let mut endpoints = Vec::new();
    for (i, node) in ["one", "false_amount", "wrong"].iter().enumerate() {
        let listener = TcpListener::bind(format!("127.0.0.{}:0", i + 1)).await?;
        endpoints.push(format!("http://{}/{node}", listener.local_addr()?));
        listeners.push(listener);
    }
    sqlx::query(
        "UPDATE instance_settings SET pu_ff_billing_enable = true,
         pu_billing_resource_price = 1, pu_billing_calibrated_ops_per_second = 1,
         pu_billing_calibrated_at = now(), pu_billing_eth_address = $1,
         pu_billing_eth_rpc_urls = $2, pu_instance_pg_size_limit = 1000000000,
         pu_instance_cc_size_limit = 1000000000",
    )
    .bind(ADDRESS)
    .bind(&endpoints)
    .execute(&db.sql)
    .await?;
    let unbound = db
        .store
        .wallet_account(owner.uuid)
        .await?
        .0
        .context("Owner")?;
    let second = db
        .store
        .wallet_account(other.uuid)
        .await?
        .0
        .context("Second user")?;
    let first_at = db
        .store
        .bind_wallet(owner.uuid, &unbound, WALLET)
        .await?
        .context("First wallet binding")?;
    assert!(
        db.store
            .bind_wallet(other.uuid, &second, WALLET)
            .await?
            .is_none()
    );
    assert!(
        db.store
            .bind_wallet(owner.uuid, &unbound, ADDRESS)
            .await?
            .is_none()
    );

    let now = Utc::now();
    let at = now.timestamp();
    let mut servers = JoinSet::new();
    for listener in listeners {
        let router = Router::new().route(
            "/{node}",
            post(
                move |Path(node): Path<String>, Json(request): Json<Value>| async move {
                    rpc(request, &node, at)
                },
            ),
        );
        servers.spawn(async move { axum::serve(listener, router).await });
    }
    sqlx::query(
        "INSERT INTO billing_eth_cursors (chain_id, to_address, started_at) VALUES (1,$1,$2)",
    )
    .bind(ADDRESS)
    .bind(now - TimeDelta::seconds(15))
    .execute(&db.sql)
    .await?;
    let scan = SyncDeposits {
        ledger: db.store.clone(),
        chain: EthereumRpc::new()?,
    };
    assert!(scan.execute().await.is_err());
    let previous: i64 = sqlx::query_scalar("SELECT block_number FROM billing_eth_cursors")
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(previous, -1);
    endpoints[2] = endpoints[2].replace("/wrong", "/two");
    sqlx::query("UPDATE instance_settings SET pu_billing_eth_rpc_urls = $1")
        .bind(endpoints)
        .execute(&db.sql)
        .await?;
    assert!(!scan.execute().await?);
    assert!(!scan.execute().await?);
    servers.shutdown().await;
    let rows: Vec<(i64, Option<Uuid>, String)> = sqlx::query_as(
        "SELECT block_number, user_uuid, amount_wei::text FROM billing_eth_deposits ORDER BY block_number",
    )
    .fetch_all(&db.sql)
    .await?;
    assert_eq!(
        rows,
        vec![
            (2, None, "1000000000000000001".into()),
            (3, Some(owner.uuid), "1000000000000000001".into())
        ],
    );
    const NEW: &str = "0x3333333333333333333333333333333333333333";
    let prior = db
        .store
        .wallet_account(owner.uuid)
        .await?
        .0
        .context("Linked account")?;
    let before = db.store.balance(owner.uuid).await?;
    let changed_at = db
        .store
        .bind_wallet(owner.uuid, &prior, NEW)
        .await?
        .context("Replace wallet")?;
    let after = db.store.balance(owner.uuid).await?;
    assert_eq!(before.main_balance_wei, after.main_balance_wei);
    assert_eq!(after.eth_address.as_deref(), Some(NEW));
    assert_eq!(after.eth_bound_at, Some(changed_at));
    assert!(
        db.store
            .bind_wallet(owner.uuid, &prior, WALLET)
            .await?
            .is_none()
    );
    let current = db
        .store
        .wallet_account(owner.uuid)
        .await?
        .0
        .context("Replaced wallet")?;
    let reused_at = db
        .store
        .bind_wallet(other.uuid, &second, WALLET)
        .await?
        .context("Reuse released address")?;
    assert!(
        db.store
            .bind_wallet(owner.uuid, &current, WALLET)
            .await?
            .is_none()
    );
    assert_eq!(
        db.store.balance(owner.uuid).await?.eth_address.as_deref(),
        Some(NEW)
    );

    for (number, timestamp, sender, expected) in [
        (4, first_at, WALLET, Some(owner.uuid)),
        (5, changed_at, WALLET, None),
        (6, changed_at, NEW, Some(owner.uuid)),
        (7, reused_at, WALLET, Some(other.uuid)),
    ] {
        let cursor = db.store.scan_settings().await?.context("Deposit scan")?;
        let block = DepositBlock {
            block: BlockRef {
                number,
                hash: hash(number as u64),
            },
            parent_hash: hash(number as u64 - 1),
            timestamp,
            transfers: vec![Transfer {
                tx_hash: hash(number as u64 * 10),
                from_address: sender.to_owned(),
                amount_wei: 1u32.into(),
            }],
        };
        db.store.save_block(&cursor, &block).await?;
        let credited: Option<Uuid> = sqlx::query_scalar(
            "SELECT user_uuid FROM billing_eth_deposits WHERE block_number = $1",
        )
        .bind(number)
        .fetch_one(&db.sql)
        .await?;
        assert_eq!(credited, expected);
    }
    assert_eq!(
        db.store.balance(owner.uuid).await?.main_balance_wei,
        "1000000000000000003"
    );
    assert_eq!(db.store.balance(other.uuid).await?.main_balance_wei, "1");
    let history = ReadTransactions(db.store.clone());
    for (account, expected) in [(&owner, vec![3, 4]), (&other, vec![7])] {
        let agent = Agent::User(UserAgent {
            uuid: account.uuid,
            role: account.role,
        });
        let entries = history
            .execute(
                &agent,
                false,
                TransactionFilter {
                    kind: TransactionKind::Deposits,
                    search: WALLET.to_ascii_uppercase(),
                    group_by: GroupBy::None,
                    group: None,
                    sort: SortBy::Amount,
                    order: SortOrder::Descending,
                },
                Page {
                    limit: 10,
                    offset: 0,
                },
            )
            .await?;
        assert_eq!(entries.total_count, expected.len() as i64);
        let mut blocks = Vec::new();
        for row in entries.items {
            assert_eq!(row.user_uuid, Some(account.uuid));
            let Some(Details::Deposit {
                block_number,
                from_address,
                ..
            }) = row.details
            else {
                anyhow::bail!("Missing deposit details")
            };
            assert_eq!(from_address, WALLET);
            blocks.push(block_number);
        }
        assert_eq!(blocks, expected);
    }
    Ok(())
}

async fn ethereum_node_upgrade_preserves_custom_endpoints() -> Result<()> {
    const REVISION: &str = "2027_01_01_13_34_ethereum_rpc_nodes";
    let db = TestDatabase::new().await?;
    let read = || {
        sqlx::query_scalar::<_, Vec<String>>(
            "SELECT pu_billing_eth_rpc_urls FROM instance_settings",
        )
        .fetch_one(&db.sql)
    };
    let defaults = read().await?;
    assert_eq!(defaults.len(), 4);
    let custom = vec![
        "https://one.invalid/".to_owned(),
        "https://two.invalid/".to_owned(),
    ];
    for (configured, previous_count) in [(defaults, 10), (custom, 2)] {
        sqlx::query("UPDATE instance_settings SET pu_billing_eth_rpc_urls = $1")
            .bind(&configured)
            .execute(&db.sql)
            .await?;
        while db
            .revision()
            .await?
            .as_deref()
            .is_some_and(|id| id >= REVISION)
        {
            db.migrate("migration-rollback").await?;
        }
        assert_eq!(read().await?.len(), previous_count);
        db.migrate("migration-upgrade").await?;
        assert_eq!(read().await?, configured);
    }
    Ok(())
}

cases! {
    async ethereum_ingestion_keeps_credits_with_the_historical_payer,
    async ethereum_node_upgrade_preserves_custom_endpoints,
}
