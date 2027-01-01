use crate::{
    entities::{
        identity::{Agent, UserRole},
        shared::error_code::ErrorCode,
    },
    use_cases::{
        errors::{ApplicationError, Fault},
        identity::authorization::Authorization,
        pagination::{Page, Paged, SortOrder},
    },
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransactionKind {
    Hours,
    Deposits,
    Bonuses,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GroupBy {
    None,
    Day,
    User,
    Wallet,
}

pub enum SortBy {
    Time,
    Amount,
}

pub struct TransactionFilter {
    pub kind: TransactionKind,
    pub search: String,
    pub group_by: GroupBy,
    pub group: Option<String>,
    pub sort: SortBy,
    pub order: SortOrder,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum Details {
    Deposit {
        chain_id: i64,
        tx_hash: String,
        from_address: String,
        to_address: String,
        block_number: i64,
        block_hash: String,
    },
    Debit {
        bonus_debit_wei: String,
        main_debit_wei: String,
        calculated_wei: String,
        effective_daily_limit_wei: String,
        stored_bytes: String,
        weighted_messages: String,
    },
    Adjustment {
        id: i64,
    },
}

#[derive(Serialize)]
pub struct Transaction {
    pub user_uuid: Option<Uuid>,
    pub login: Option<String>,
    pub hash_public_key: Option<String>,
    pub occurred_at: DateTime<Utc>,
    pub amount_wei: String,
    pub group_key: Option<String>,
    pub operation_count: i64,
    #[serde(flatten)]
    pub details: Option<Details>,
}

pub trait Transactions: Send + Sync {
    fn transactions(
        &self,
        user: Option<Uuid>,
        filter: TransactionFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<Transaction>>> + Send;
}

pub struct ReadTransactions<S>(pub S);

impl<S: Transactions> ReadTransactions<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        instance: bool,
        mut filter: TransactionFilter,
        page: Page,
    ) -> Result<Paged<Transaction>, ApplicationError> {
        let account = Authorization(agent).user(if instance {
            UserRole::Admin
        } else {
            UserRole::User
        })?;
        filter.search = filter.search.trim().to_owned();
        if (!instance && matches!(filter.group_by, GroupBy::User | GroupBy::Wallet))
            || (filter.group_by == GroupBy::Wallet && filter.kind != TransactionKind::Deposits)
            || (filter.group_by == GroupBy::None && filter.group.is_some())
            || filter.search.len() > 256
            || filter.search.contains('\0')
            || filter
                .group
                .as_ref()
                .is_some_and(|g| g.is_empty() || g.len() > 64 || g.contains('\0'))
        {
            return Err(Fault::invalid(
                ErrorCode::InstanceSettingsInvalid,
                "Invalid billing history filter",
            )
            .into());
        }
        Ok(self
            .0
            .transactions((!instance).then_some(account.uuid), filter, page)
            .await?)
    }
}
