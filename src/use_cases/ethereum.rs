use std::future::Future;

use anyhow::{Result, ensure};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use uuid::Uuid;

use crate::entities::{
    ethereum::{DepositBlock, DepositScan, MAINNET, normalize_address},
    identity::{Agent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    billing::{BillingAvailability, require_billing},
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
};

#[derive(Clone)]
pub struct WalletAccount {
    pub hash: String,
    pub address: Option<String>,
    pub bound_at: Option<DateTime<Utc>>,
}

pub trait WalletAccounts: BillingAvailability {
    type ChallengeGuard: Send;

    fn wallet_account(
        &self,
        user: Uuid,
    ) -> impl Future<
        Output = Result<(Option<WalletAccount>, Self::ChallengeGuard), ApplicationError>,
    > + Send;
    fn bind_wallet(
        &self,
        user: Uuid,
        account: &WalletAccount,
        address: &str,
    ) -> impl Future<Output = Result<Option<DateTime<Utc>>, ApplicationError>> + Send;
}

#[derive(Clone)]
pub struct WalletChallenge {
    pub message: String,
    pub expires_at: DateTime<Utc>,
    pub address: String,
    pub account: WalletAccount,
}

impl WalletChallenge {
    pub const TTL_SECONDS: u64 = 300;
}

pub trait WalletSignatures: Send + Sync {
    fn issue(&self, user: Uuid, challenge: WalletChallenge);
    fn take(&self, user: Uuid) -> Option<WalletChallenge>;
    fn verify(&self, challenge: &WalletChallenge, signature: &str) -> bool;
}

pub struct EthereumWallet<A, S> {
    pub accounts: A,
    pub proofs: S,
    pub domain: String,
}

pub enum WalletRequest<'a> {
    Challenge,
    Bind { signature: &'a str },
}

pub enum WalletResponse {
    Challenge(WalletChallenge),
    Bound {
        address: String,
        bound_at: DateTime<Utc>,
    },
}

fn already_bound() -> Fault {
    Fault::user_invalid(
        ErrorCode::UserEthereumAlreadyBound,
        "Wallet already linked or current address changed. Refresh your balance.",
    )
}

impl<A: WalletAccounts, S: WalletSignatures> EthereumWallet<A, S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        address: &str,
        request: WalletRequest<'_>,
    ) -> Result<WalletResponse, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?.uuid;
        require_billing(self.accounts.billing_enabled().await?)?;
        let address = normalize_address(address).ok_or_else(|| {
            Fault::user_invalid(
                ErrorCode::UserEthereumAddressInvalid,
                "Invalid Ethereum address",
            )
        })?;
        match request {
            WalletRequest::Challenge => {
                let (account, _guard) = self.accounts.wallet_account(user).await?;
                let account = account
                    .filter(|a| a.address.as_deref() != Some(&address))
                    .ok_or_else(already_bound)?;
                let action = match &account.address {
                    Some(old) => {
                        format!("replace my Ethereum deposit wallet {old} for this account.")
                    }
                    None => "link my Ethereum wallet to this account for deposits.".to_string(),
                };
                let account_hash = &account.hash;
                let expires_at =
                    Utc::now() + TimeDelta::seconds(WalletChallenge::TTL_SECONDS as i64);
                let message = format!(
                    "Pepeunit: {action}\nInstance: {}\nAccount: {user}\nAccount key hash: {account_hash}\nWallet: {address}\nChain ID: {MAINNET}\nNonce: {}\nExpires: {}",
                    self.domain,
                    Uuid::new_v4().simple(),
                    expires_at.to_rfc3339_opts(SecondsFormat::Nanos, true)
                );
                let challenge = WalletChallenge {
                    message,
                    expires_at,
                    address,
                    account,
                };
                self.proofs.issue(user, challenge.clone());
                Ok(WalletResponse::Challenge(challenge))
            }
            WalletRequest::Bind { signature } => {
                let challenge = self
                    .proofs
                    .take(user)
                    .filter(|c| c.expires_at > Utc::now() && c.address == address)
                    .ok_or_else(|| {
                        Fault::forbidden(
                            ErrorCode::AccessChallengeUsedOrExpired,
                            "Request a new wallet challenge",
                        )
                    })?;
                if !self.proofs.verify(&challenge, signature) {
                    return Err(Fault::forbidden(
                        ErrorCode::AccessSignatureMismatch,
                        "The Ethereum wallet signature is invalid",
                    )
                    .into());
                }
                let bound_at = self
                    .accounts
                    .bind_wallet(user, &challenge.account, &address)
                    .await?
                    .ok_or_else(already_bound)?;
                Ok(WalletResponse::Bound { address, bound_at })
            }
        }
    }
}

pub trait DepositLedger: Send + Sync {
    fn scan_settings(&self) -> impl Future<Output = Result<Option<DepositScan>>> + Send;
    fn save_block(
        &self,
        scan: &DepositScan,
        block: &DepositBlock,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct FinalizedHead {
    pub number: i64,
    pub endpoints: Vec<String>,
    pub hash: String,
}

pub trait EthereumChain: Send + Sync {
    fn finalized(
        &self,
        endpoints: &[String],
        cursor: Option<&crate::entities::ethereum::BlockRef>,
    ) -> impl Future<Output = Result<FinalizedHead>> + Send;
    fn timestamp(
        &self,
        head: &mut FinalizedHead,
        number: i64,
    ) -> impl Future<Output = Result<DateTime<Utc>>> + Send;
    fn deposits(
        &self,
        head: &mut FinalizedHead,
        address: &str,
        number: i64,
    ) -> impl Future<Output = Result<DepositBlock>> + Send;
}

pub struct SyncDeposits<L, C> {
    pub ledger: L,
    pub chain: C,
}

impl<L: DepositLedger, C: EthereumChain> SyncDeposits<L, C> {
    const BATCH_SIZE: i64 = 32;

    async fn first_block(&self, scan: &DepositScan, head: &mut FinalizedHead) -> Result<i64> {
        let mut upper = head.number;
        let mut step = 1_i64;
        let mut lower = loop {
            let at = (head.number - step).max(0);
            if at == 0 || self.chain.timestamp(head, at).await? < scan.started_at {
                break at;
            }
            upper = at;
            step = step.saturating_mul(2);
        };
        while upper - lower > 1 {
            let mid = lower + (upper - lower) / 2;
            if self.chain.timestamp(head, mid).await? < scan.started_at {
                lower = mid;
            } else {
                upper = mid;
            }
        }
        Ok(upper)
    }

    pub async fn execute(&self) -> Result<bool> {
        let Some(mut scan) = self.ledger.scan_settings().await? else {
            return Ok(false);
        };
        let mut head = self
            .chain
            .finalized(&scan.endpoints, scan.cursor.as_ref())
            .await?;
        let first = if let Some(cursor) = &scan.cursor {
            ensure!(
                head.number >= cursor.number,
                "Ethereum finalized head is behind the stored cursor"
            );
            if head.number == cursor.number {
                ensure!(
                    head.hash == cursor.hash,
                    "Ethereum finality conflicts with the stored cursor"
                );
                return Ok(false);
            }
            cursor.number + 1
        } else {
            self.first_block(&scan, &mut head).await?
        };
        let last = first.saturating_add(Self::BATCH_SIZE - 1).min(head.number);
        for number in first..=last {
            let mut block = self
                .chain
                .deposits(&mut head, &scan.address, number)
                .await?;
            ensure!(
                block.block.number == number
                    && (number < head.number || block.block.hash == head.hash)
                    && scan
                        .cursor
                        .as_ref()
                        .is_none_or(|c| c.hash == block.parent_hash),
                "Ethereum block {number} does not extend the saved finalized chain"
            );
            if block.timestamp < scan.started_at {
                block.transfers.clear();
            }
            self.ledger.save_block(&scan, &block).await?;
            scan.cursor = Some(block.block);
        }
        Ok(last < head.number)
    }
}
