mod http;
pub(crate) mod pool;

use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use num_bigint::BigUint;
use num_traits::Zero;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use crate::entities::ethereum::{BlockRef, DepositBlock, MAINNET, Transfer, normalize_address};
use crate::use_cases::ethereum::{EthereumChain, FinalizedHead};

use http::Http;
use pool::Pool;

pub trait Transport: Send + Sync {
    fn send(
        &self,
        url: &str,
        method: &str,
        params: Value,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
}

pub struct EthereumRpc<T = Http> {
    transport: T,
    pool: Mutex<Pool>,
}

#[derive(Deserialize)]
struct Reply<T> {
    jsonrpc: String,
    id: u64,
    result: T,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Header {
    number: String,
    hash: String,
    parent_hash: String,
    timestamp: String,
}

#[derive(Deserialize)]
struct Block {
    #[serde(flatten)]
    header: Header,
    transactions: Vec<Transaction>,
}

#[derive(Deserialize)]
struct Transaction {
    hash: String,
    to: Option<String>,
    from: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    transaction_hash: String,
    block_hash: String,
    block_number: String,
    from: String,
    to: Option<String>,
    status: String,
}

fn quantity(value: &str) -> Result<&str> {
    let digits = value.strip_prefix("0x").context("Missing integer prefix")?;
    ensure!(
        (1..=64).contains(&digits.len())
            && (digits.len() == 1 || !digits.starts_with('0'))
            && digits.bytes().all(|c| c.is_ascii_hexdigit()),
        "Invalid Ethereum integer"
    );
    Ok(digits)
}

fn integer(value: &str) -> Result<i64> {
    Ok(i64::from_str_radix(quantity(value)?, 16)?)
}

fn hash(value: &str) -> Result<String> {
    let digits = value.strip_prefix("0x").context("Invalid hash prefix")?;
    ensure!(
        digits.len() == 64 && digits.bytes().all(|c| c.is_ascii_hexdigit()),
        "Invalid hash"
    );
    Ok(value.to_ascii_lowercase())
}

impl Header {
    fn parse(self, expected: Option<i64>) -> Result<DepositBlock> {
        let number = integer(&self.number)?;
        ensure!(
            expected.is_none_or(|n| n == number),
            "Unexpected Ethereum block number"
        );
        Ok(DepositBlock {
            block: BlockRef {
                number,
                hash: hash(&self.hash)?,
            },
            parent_hash: hash(&self.parent_hash)?,
            timestamp: DateTime::from_timestamp(integer(&self.timestamp)?, 0)
                .context("Invalid Ethereum timestamp")?,
            transfers: Vec::new(),
        })
    }
}

impl Receipt {
    fn success(&self, block: &BlockRef, address: &str, transfer: &Transfer) -> Result<bool> {
        ensure!(
            self.transaction_hash
                .eq_ignore_ascii_case(&transfer.tx_hash)
                && self.block_hash.eq_ignore_ascii_case(&block.hash)
                && integer(&self.block_number)? == block.number
                && self.from.eq_ignore_ascii_case(&transfer.from_address)
                && self
                    .to
                    .as_deref()
                    .is_some_and(|to| to.eq_ignore_ascii_case(address)),
            "Ethereum receipt does not match the transaction"
        );
        match integer(&self.status)? {
            1 => Ok(true),
            0 => Ok(false),
            _ => bail!("Unknown Ethereum receipt status"),
        }
    }
}

impl EthereumRpc {
    pub fn new() -> Result<Self> {
        Ok(Self::with_transport(
            Http::new()?,
            Uuid::new_v4().as_u128() as usize,
        ))
    }
}

#[derive(Clone, Copy)]
enum Query<'a> {
    Finalized(Option<&'a BlockRef>),
    Block {
        anchor: (i64, &'a str),
        number: i64,
        address: Option<&'a str>,
    },
}

impl<T: Transport> EthereumRpc<T> {
    const MAX_NODES: usize = 4;
    const INDIVIDUAL_RECEIPTS: usize = 4;

    pub(crate) fn with_transport(transport: T, offset: usize) -> Self {
        Self {
            transport,
            pool: Mutex::new(Pool::new(offset)),
        }
    }

    fn pool(&self) -> MutexGuard<'_, Pool> {
        self.pool.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn request<R: DeserializeOwned>(
        &self,
        url: &str,
        method: &str,
        params: Value,
    ) -> Result<R> {
        let bytes = self.transport.send(url, method, params).await?;
        let reply: Reply<R> = serde_json::from_slice(&bytes)?;
        ensure!(
            reply.id == 1 && reply.jsonrpc == "2.0",
            "Invalid Ethereum response"
        );
        Ok(reply.result)
    }

    async fn header(&self, url: &str, number: Option<i64>) -> Result<DepositBlock> {
        let tag = number.map_or_else(|| "finalized".into(), |n| format!("{n:#x}"));
        let header: Header = self
            .request(url, "eth_getBlockByNumber", json!([tag, false]))
            .await?;
        header.parse(number)
    }

    async fn tip(&self, url: &str) -> Result<DepositBlock> {
        let chain: String = self.request(url, "eth_chainId", json!([])).await?;
        ensure!(integer(&chain)? == MAINNET, "Expected Ethereum mainnet");
        self.header(url, None).await
    }

    async fn read_block(&self, url: &str, address: &str, number: i64) -> Result<DepositBlock> {
        let block: Block = self
            .request(
                url,
                "eth_getBlockByNumber",
                json!([format!("{number:#x}"), true]),
            )
            .await?;
        let mut result = block.header.parse(Some(number))?;
        let mut candidates = Vec::new();
        for tx in block.transactions {
            if !tx.to.is_some_and(|to| to.eq_ignore_ascii_case(address))
                || tx.from.eq_ignore_ascii_case(address)
            {
                continue;
            }
            let amount_wei = BigUint::parse_bytes(quantity(&tx.value)?.as_bytes(), 16)
                .context("Invalid deposit amount")?;
            if !amount_wei.is_zero() {
                candidates.push(Transfer {
                    tx_hash: hash(&tx.hash)?,
                    from_address: normalize_address(&tx.from).context("Invalid Ethereum sender")?,
                    amount_wei,
                });
            }
        }
        let mut receipts = None;
        if candidates.len() > Self::INDIVIDUAL_RECEIPTS {
            let all: Vec<Receipt> = self
                .request(url, "eth_getBlockReceipts", json!([format!("{number:#x}")]))
                .await?;
            receipts = Some(
                all.into_iter()
                    .map(|row| (row.transaction_hash.to_ascii_lowercase(), row))
                    .collect::<HashMap<_, _>>(),
            );
        }
        for transfer in candidates {
            let receipt = if let Some(rows) = &mut receipts {
                rows.remove(&transfer.tx_hash)
                    .context("Missing Ethereum receipt")?
            } else {
                self.request(url, "eth_getTransactionReceipt", json!([transfer.tx_hash]))
                    .await?
            };
            if receipt.success(&result.block, address, &transfer)? {
                result.transfers.push(transfer);
            }
        }
        Ok(result)
    }

    async fn probe(&self, url: &str, query: Query<'_>, reserve: bool) -> Result<DepositBlock> {
        let ((height, expected), number, address) = match query {
            Query::Finalized(cursor) => {
                let tip = self.tip(url).await?;
                if let Some(cursor) = cursor {
                    ensure!(
                        tip.block.number > cursor.number || tip.block == *cursor,
                        "Ethereum node is behind or conflicts with the stored cursor"
                    );
                }
                return Ok(tip);
            }
            Query::Block {
                anchor,
                number,
                address,
            } => (anchor, number, address),
        };
        ensure!(number <= height, "Block is not finalized");
        if reserve {
            let mut tip = self.tip(url).await?;
            ensure!(
                tip.block.number >= height,
                "Backup node is behind the finalized head"
            );
            if tip.block.number > height {
                tip = self.header(url, Some(height)).await?;
            }
            ensure!(
                tip.block.hash == expected,
                "Backup node disagrees on the finalized head"
            );
        }
        let block = if let Some(address) = address {
            self.read_block(url, address, number).await?
        } else {
            self.header(url, Some(number)).await?
        };
        ensure!(
            number != height || block.block.hash == expected,
            "Finalized block hash changed"
        );
        Ok(block)
    }

    async fn agree(&self, urls: &mut Vec<String>, query: Query<'_>) -> Result<DepositBlock> {
        ensure!(
            urls.len() >= 2,
            "Two independent Ethereum nodes are required"
        );
        let (first, second) = tokio::join!(
            self.probe(&urls[0], query, false),
            self.probe(&urls[1], query, false),
        );
        let mut primary = [first, second].into_iter();
        let mut replies: Vec<(usize, DepositBlock)> = Vec::new();
        for index in 0..urls.len().min(Self::MAX_NODES) {
            let candidate = match primary.next() {
                Some(answer) => answer,
                None => self.probe(&urls[index], query, true).await,
            };
            let Ok(mut value) = candidate else {
                self.pool().failed(&urls[index], Instant::now());
                continue;
            };
            if matches!(query, Query::Finalized(_)) && !replies.is_empty() {
                let height = replies[0].1.block.number;
                if value.block.number > height {
                    let Ok(lower) = self.header(&urls[index], Some(height)).await else {
                        self.pool().failed(&urls[index], Instant::now());
                        continue;
                    };
                    value = lower;
                } else if value.block.number < height {
                    if replies.len() > 1 {
                        continue;
                    }
                    let old = replies.remove(0).0;
                    if let Ok(lower) = self.header(&urls[old], Some(value.block.number)).await {
                        replies.push((old, lower));
                    } else {
                        self.pool().failed(&urls[old], Instant::now());
                    }
                }
            }
            if let Some((winner, _)) = replies.iter().find(|(_, vote)| *vote == value) {
                let mut pool = self.pool();
                for (other, _) in &replies {
                    if other != winner {
                        pool.failed(&urls[*other], Instant::now());
                    }
                }
                pool.healthy(&urls[*winner]);
                pool.healthy(&urls[index]);
                urls.swap(0, *winner);
                urls.drain(1..index);
                return Ok(value);
            }
            replies.push((index, value));
        }
        bail!("Ethereum nodes failed to agree on a finalized block")
    }
}

impl<T: Transport> EthereumChain for EthereumRpc<T> {
    async fn finalized(
        &self,
        endpoints: &[String],
        cursor: Option<&BlockRef>,
    ) -> Result<FinalizedHead> {
        let mut nodes = self.pool().rotate(endpoints, Instant::now())?;
        let tip = self.agree(&mut nodes, Query::Finalized(cursor)).await?;
        Ok(FinalizedHead {
            number: tip.block.number,
            hash: tip.block.hash,
            endpoints: nodes,
        })
    }

    async fn timestamp(&self, head: &mut FinalizedHead, number: i64) -> Result<DateTime<Utc>> {
        Ok(self
            .agree(
                &mut head.endpoints,
                Query::Block {
                    anchor: (head.number, &head.hash),
                    number,
                    address: None,
                },
            )
            .await?
            .timestamp)
    }

    async fn deposits(
        &self,
        head: &mut FinalizedHead,
        address: &str,
        number: i64,
    ) -> Result<DepositBlock> {
        self.agree(
            &mut head.endpoints,
            Query::Block {
                anchor: (head.number, &head.hash),
                number,
                address: Some(address),
            },
        )
        .await
    }
}
