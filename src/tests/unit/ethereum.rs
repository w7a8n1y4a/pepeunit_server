use std::sync::Mutex;

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use secp256k1::{Message, Secp256k1, SecretKey};
use sha3::{Digest, Keccak256};
use uuid::Uuid;

use crate::entities::{
    ethereum::{BlockRef, DepositBlock, DepositScan, normalize_address},
    identity::{Agent, UserAgent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::ethereum::WalletProofs;
use crate::use_cases::billing::BillingAvailability;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::ethereum::{
    DepositLedger, EthereumChain, EthereumWallet, FinalizedHead, SyncDeposits, WalletAccount,
    WalletAccounts, WalletRequest, WalletResponse,
};

const ADDRESS: &str = "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf";

struct Accounts(bool, Option<String>);

impl BillingAvailability for Accounts {
    async fn billing_enabled(&self) -> Result<bool> {
        Ok(self.0)
    }
}

impl WalletAccounts for Accounts {
    type ChallengeGuard = ();

    async fn wallet_account(
        &self,
        _: Uuid,
    ) -> Result<(Option<WalletAccount>, ()), ApplicationError> {
        assert!(self.0);
        Ok((
            Some(WalletAccount {
                hash: "account-key".into(),
                address: self.1.clone(),
                bound_at: self.1.as_ref().map(|_| Utc::now()),
            }),
            (),
        ))
    }

    async fn bind_wallet(
        &self,
        _: Uuid,
        account: &WalletAccount,
        address: &str,
    ) -> Result<Option<DateTime<Utc>>, ApplicationError> {
        assert!(self.0);
        assert_eq!(account.hash, "account-key");
        assert_eq!(account.address, self.1);
        assert_eq!(address, ADDRESS);
        Ok(Some(Utc::now()))
    }
}

fn sign(message: &str) -> Result<String> {
    let mut test_key = [0; 32];
    test_key[31] = 1;
    let key = SecretKey::from_byte_array(test_key)?;
    let bytes = format!("\x19Ethereum Signed Message:\n{}{message}", message.len());
    let digest = Message::from_digest(Keccak256::digest(bytes.as_bytes()).into());
    let (id, signature) = Secp256k1::new()
        .sign_ecdsa_recoverable(digest, &key)
        .serialize_compact();
    Ok(format!(
        "0x{}{:02x}",
        hex::encode(signature),
        i32::from(id) + 27
    ))
}

fn canonical_wallet_addresses() {
    let checksum = "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed";
    assert_eq!(
        normalize_address(checksum),
        Some(checksum.to_ascii_lowercase())
    );
    assert!(normalize_address(&checksum.replace("5aA", "5Aa")).is_none());
    assert!(normalize_address("0x0000000000000000000000000000000000000000").is_none());
    assert!(normalize_address("0x1").is_none());
}

async fn wallet_proof_binds_one_account_and_expires_on_use() -> Result<()> {
    let mut wallet = EthereumWallet {
        accounts: Accounts(true, None),
        proofs: WalletProofs::default(),
        domain: "test.invalid".into(),
    };
    let account = |uuid| {
        Agent::User(UserAgent {
            uuid,
            role: UserRole::User,
        })
    };
    let id = Uuid::new_v4();
    let user = account(id);
    assert!(
        wallet
            .execute(&Agent::Bot, ADDRESS, WalletRequest::Challenge)
            .await
            .is_err()
    );
    let WalletResponse::Challenge(challenge) = wallet
        .execute(&user, ADDRESS, WalletRequest::Challenge)
        .await?
    else {
        anyhow::bail!("Expected a wallet challenge")
    };
    assert!(challenge.message.contains("test.invalid"));
    assert!(challenge.message.contains("account-key"));
    assert!(challenge.message.contains(&id.to_string()));
    let signature = sign(&challenge.message)?;
    let bind = || WalletRequest::Bind {
        signature: &signature,
    };
    wallet.accounts.0 = false;
    for request in [WalletRequest::Challenge, bind()] {
        let denied = wallet
            .execute(&user, ADDRESS, request)
            .await
            .err()
            .context("Wallet changes require billing")?;
        assert_eq!(
            denied.error_code(),
            Some(ErrorCode::FeatureDisabled.number())
        );
    }
    wallet.accounts.0 = true;
    assert!(
        wallet
            .execute(&account(Uuid::new_v4()), ADDRESS, bind())
            .await
            .is_err()
    );
    assert!(matches!(
        wallet.execute(&user, ADDRESS, bind()).await?,
        WalletResponse::Bound { .. }
    ));
    let replay = wallet
        .execute(&user, ADDRESS, bind())
        .await
        .err()
        .context("Rejected replay")?;
    assert_eq!(
        replay.error_code(),
        Some(ErrorCode::AccessChallengeUsedOrExpired.number())
    );
    wallet
        .execute(&user, ADDRESS, WalletRequest::Challenge)
        .await?;
    let old = wallet
        .execute(&user, ADDRESS, bind())
        .await
        .err()
        .context("Rejected old proof")?;
    assert_eq!(
        old.error_code(),
        Some(ErrorCode::AccessSignatureMismatch.number())
    );
    wallet.accounts.1 = Some(ADDRESS.into());
    let same = wallet
        .execute(&user, ADDRESS, WalletRequest::Challenge)
        .await
        .err()
        .context("Same wallet")?;
    assert_eq!(
        same.error_code(),
        Some(ErrorCode::UserEthereumAlreadyBound.number())
    );
    let previous = "0x2222222222222222222222222222222222222222";
    wallet.accounts.1 = Some(previous.into());
    let WalletResponse::Challenge(change) = wallet
        .execute(&user, ADDRESS, WalletRequest::Challenge)
        .await?
    else {
        anyhow::bail!("Expected replacement proof")
    };
    assert!(change.message.contains(previous) && change.message.contains(ADDRESS));
    let replacement = sign(&change.message)?;
    assert!(matches!(
        wallet
            .execute(
                &user,
                ADDRESS,
                WalletRequest::Bind {
                    signature: &replacement
                }
            )
            .await?,
        WalletResponse::Bound { .. }
    ));
    Ok(())
}

struct Ledger {
    start: DateTime<Utc>,
    saved: Mutex<Vec<i64>>,
}

impl DepositLedger for Ledger {
    async fn scan_settings(&self) -> Result<Option<DepositScan>> {
        let cursor = self.saved.lock().unwrap().last().map(|number| BlockRef {
            number: *number,
            hash: number.to_string(),
        });
        Ok(Some(DepositScan {
            address: ADDRESS.to_owned(),
            endpoints: vec!["unused".into()],
            started_at: self.start,
            cursor,
        }))
    }

    async fn save_block(&self, _: &DepositScan, block: &DepositBlock) -> Result<()> {
        self.saved.lock().unwrap().push(block.block.number);
        Ok(())
    }
}

struct Chain {
    start: DateTime<Utc>,
    broken: bool,
}

impl EthereumChain for Chain {
    async fn finalized(&self, _: &[String], _: Option<&BlockRef>) -> Result<FinalizedHead> {
        Ok(FinalizedHead {
            number: 73,
            endpoints: vec![],
            hash: "73".into(),
        })
    }

    async fn timestamp(&self, _: &mut FinalizedHead, number: i64) -> Result<DateTime<Utc>> {
        Ok(self.start + TimeDelta::seconds(number - 66))
    }

    async fn deposits(
        &self,
        head: &mut FinalizedHead,
        _: &str,
        number: i64,
    ) -> Result<DepositBlock> {
        let parent = if self.broken && number == 69 {
            0
        } else {
            number - 1
        };
        Ok(DepositBlock {
            block: BlockRef {
                number,
                hash: number.to_string(),
            },
            parent_hash: parent.to_string(),
            timestamp: self.timestamp(head, number).await?,
            transfers: Vec::new(),
        })
    }
}

async fn sync_recovers_from_a_gap_without_losing_or_replaying_blocks() -> Result<()> {
    let start = Utc::now();
    let mut sync = SyncDeposits {
        ledger: Ledger {
            start,
            saved: Mutex::default(),
        },
        chain: Chain {
            start,
            broken: true,
        },
    };
    assert!(sync.execute().await.is_err());
    assert_eq!(*sync.ledger.saved.lock().unwrap(), vec![66, 67, 68]);
    sync.chain.broken = false;
    assert!(!sync.execute().await?);
    assert!(!sync.execute().await?);
    assert_eq!(
        *sync.ledger.saved.lock().unwrap(),
        (66..=73).collect::<Vec<_>>()
    );
    Ok(())
}

unit_cases!(
    sync canonical_wallet_addresses,
    async wallet_proof_binds_one_account_and_expires_on_use,
    async sync_recovers_from_a_gap_without_losing_or_replaying_blocks,
);
