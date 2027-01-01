mod http;
pub(crate) mod pool;

use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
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

impl<T: Transport> EthereumRpc<T> {
    const QUORUM: usize = 2;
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

    fn valid_replies(
        &self,
        replies: Vec<(String, Result<DepositBlock>)>,
    ) -> Vec<(String, DepositBlock)> {
        let mut pool = self.pool();
        let mut valid = Vec::new();
        for (url, reply) in replies {
            if let Ok(block) = reply {
                pool.healthy(&url);
                valid.push((url, block));
            } else {
                pool.failed(&url, Instant::now());
            }
        }
        valid
    }

    fn agree(replies: Vec<(String, DepositBlock)>) -> Result<Option<(DepositBlock, Vec<String>)>> {
        let mut groups: Vec<(DepositBlock, Vec<String>)> = Vec::new();
        for (url, block) in replies {
            if let Some((_, nodes)) = groups.iter_mut().find(|(vote, _)| *vote == block) {
                nodes.push(url);
            } else {
                groups.push((block, vec![url]));
            }
        }
        let mut matches = groups
            .into_iter()
            .filter(|(_, nodes)| nodes.len() >= Self::QUORUM);
        let winner = matches.next();
        ensure!(matches.next().is_none(), "Conflicting Ethereum quorums");
        Ok(winner)
    }

    async fn block(
        &self,
        head: &mut FinalizedHead,
        number: i64,
        address: Option<&str>,
    ) -> Result<DepositBlock> {
        ensure!(number <= head.number, "Block is not finalized");
        let replies = join_all(head.endpoints.iter().map(|url| async move {
            let block = if let Some(address) = address {
                self.read_block(url, address, number).await
            } else {
                self.header(url, Some(number)).await
            };
            (url.clone(), block)
        }))
        .await;
        let valid = self.valid_replies(replies);
        let count = valid.len();
        let (block, nodes) = Self::agree(valid)?.with_context(|| {
            format!("No Ethereum quorum at block {number} ({count} valid replies)")
        })?;
        ensure!(
            number != head.number || block.block.hash == head.hash,
            "Finalized block hash changed"
        );
        let pool = self.pool();
        head.endpoints
            .retain(|url| nodes.contains(url) || pool.failed_once(url));
        Ok(block)
    }
}

impl<T: Transport> EthereumChain for EthereumRpc<T> {
    async fn finalized(
        &self,
        endpoints: &[String],
        cursor: Option<&BlockRef>,
    ) -> Result<FinalizedHead> {
        let nodes = self.pool().rotate(endpoints, Instant::now())?;
        let replies = join_all(nodes.into_iter().map(|url| async move {
            let tip = self.tip(&url).await;
            (url, tip)
        }))
        .await;
        let mut tips = self.valid_replies(replies);
        if let Some(cursor) = cursor {
            let mut pool = self.pool();
            let mut behind = 0;
            let mut conflicts = 0;
            tips.retain(|(url, tip)| {
                if tip.block.number > cursor.number || tip.block == *cursor {
                    return true;
                }
                pool.failed(url, Instant::now());
                if tip.block.number < cursor.number {
                    behind += 1;
                } else {
                    conflicts += 1;
                }
                false
            });
            ensure!(
                tips.len() >= Self::QUORUM,
                "No Ethereum quorum at cursor {} ({} current, {behind} behind, {conflicts} conflicting)",
                cursor.number,
                tips.len()
            );
        }
        let mut heights: Vec<_> = tips.iter().map(|(_, tip)| tip.block.number).collect();
        heights.sort_unstable_by(|a, b| b.cmp(a));
        ensure!(
            heights.len() >= Self::QUORUM,
            "Fewer than two current Ethereum mainnet nodes"
        );
        heights.drain(..Self::QUORUM - 1);
        heights.dedup();
        for number in heights {
            let eligible = tips.iter().filter(|(_, tip)| tip.block.number >= number);
            let replies = join_all(eligible.map(|(url, tip)| async move {
                let header = if tip.block.number == number {
                    Ok(tip.clone())
                } else {
                    self.header(url, Some(number)).await
                };
                (url.clone(), header)
            }))
            .await;
            if let Some((tip, endpoints)) = Self::agree(self.valid_replies(replies))? {
                ensure!(
                    cursor.is_none_or(|c| number > c.number || tip.block == *c),
                    "Ethereum finality conflicts with the stored cursor"
                );
                return Ok(FinalizedHead {
                    number,
                    hash: tip.block.hash,
                    endpoints,
                });
            }
        }
        bail!("Ethereum nodes failed to agree on a finalized block")
    }

    async fn timestamp(&self, head: &mut FinalizedHead, number: i64) -> Result<DateTime<Utc>> {
        Ok(self.block(head, number, None).await?.timestamp)
    }

    async fn deposits(
        &self,
        head: &mut FinalizedHead,
        address: &str,
        number: i64,
    ) -> Result<DepositBlock> {
        self.block(head, number, Some(address)).await
    }
}
