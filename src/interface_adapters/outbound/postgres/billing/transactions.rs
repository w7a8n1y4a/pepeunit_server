use crate::{
    interface_adapters::outbound::postgres::{
        PostgresStore,
        listing::{append_page, sort_direction},
    },
    use_cases::{
        billing::transactions::{
            Details, GroupBy, SortBy, Transaction, TransactionFilter, TransactionKind, Transactions,
        },
        pagination::{Page, Paged},
    },
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sqlx::{Postgres, QueryBuilder, types::Json};
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct TransactionRow {
    total_count: i64,
    user_uuid: Option<Uuid>,
    login: Option<String>,
    hash_public_key: Option<String>,
    occurred_at: Option<DateTime<Utc>>,
    amount_wei: Option<String>,
    group_key: Option<String>,
    operation_count: Option<i64>,
    detail: Option<Json<Details>>,
}

impl TransactionRow {
    fn decode(self) -> Result<Transaction> {
        Ok(Transaction {
            user_uuid: self.user_uuid,
            login: self.login,
            hash_public_key: self.hash_public_key,
            occurred_at: self.occurred_at.context("Missing transaction time")?,
            amount_wei: self.amount_wei.context("Missing transaction amount")?,
            group_key: self.group_key,
            operation_count: self.operation_count.context("Missing transaction count")?,
            details: self.detail.map(|v| v.0),
        })
    }
}

impl Transactions for PostgresStore {
    async fn transactions(
        &self,
        user: Option<Uuid>,
        filter: TransactionFilter,
        page: Page,
    ) -> Result<Paged<Transaction>> {
        let grouped = filter.group_by != GroupBy::None && filter.group.is_none();
        let mut sql = QueryBuilder::<Postgres>::new(
            "WITH entries AS (SELECT e AS original, e.user_uuid, u.login, u.hash_public_key, ",
        );
        sql.push(match filter.kind {
            TransactionKind::Hours => {
                "e.hour_utc AS occurred_at, e.bonus_debit_wei + e.main_debit_wei AS amount,
                 e.user_uuid::text AS entry_key FROM billing_user_hours e"
            }
            TransactionKind::Deposits => {
                "e.confirmed_at AS occurred_at, e.amount_wei AS amount,
                 e.chain_id::text || ':' || e.tx_hash AS entry_key FROM billing_eth_deposits e"
            }
            TransactionKind::Bonuses => {
                "e.adjusted_at AS occurred_at, e.amount_wei AS amount,
                 e.id::text AS entry_key FROM billing_bonus_adjustments e"
            }
        });
        sql.push(" LEFT JOIN users u ON e.user_uuid=u.uuid WHERE true");
        if filter.kind == TransactionKind::Hours {
            sql.push(" AND (e.bonus_debit_wei > 0 OR e.main_debit_wei > 0)");
        }
        if let Some(id) = user {
            sql.push(" AND e.user_uuid=").push_bind(id);
        }
        sql.push("), matched AS (SELECT *, ");
        sql.push(match filter.group_by {
            GroupBy::None => "NULL::text",
            GroupBy::Day => "to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
            GroupBy::Wallet => "(original).from_address",
            GroupBy::User => "coalesce(user_uuid::text, 'unassigned')",
        });
        sql.push(" AS group_key FROM entries WHERE true");
        if !filter.search.is_empty() {
            sql.push(
                " AND strpos(lower(concat_ws(' ', login, hash_public_key, user_uuid::text,
                left(hash_public_key, 6) || '-' || right(hash_public_key, 6),
                to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), amount::text",
            );
            if filter.kind == TransactionKind::Deposits {
                sql.push(
                    ", (original).tx_hash, (original).from_address, (original).to_address,
                    (original).block_number, (original).block_hash",
                );
            }
            sql.push(")), lower(")
                .push_bind(filter.search)
                .push(")) > 0");
        }
        if grouped {
            sql.push("), results AS (");
            sql.push(
                "SELECT group_key, group_key AS entry_key, max(occurred_at) AS occurred_at,
                sum(amount) AS amount, count(*) AS operation_count, ",
            );
            if filter.group_by == GroupBy::User {
                sql.push("user_uuid, login, hash_public_key FROM matched GROUP BY group_key, user_uuid, login, hash_public_key");
            } else {
                sql.push(
                    "NULL::uuid AS user_uuid, NULL::text AS login, NULL::text AS hash_public_key
                    FROM matched GROUP BY group_key",
                );
            }
        } else {
            sql.push("), results AS NOT MATERIALIZED (SELECT *, 1::bigint AS operation_count FROM matched");
            if let Some(key) = filter.group {
                sql.push(" WHERE group_key=").push_bind(key);
            }
        }
        sql.push(
            ") SELECT c.total_count, p.user_uuid, p.login, p.hash_public_key, p.occurred_at,
            p.amount::text AS amount_wei, p.operation_count, ",
        );
        if grouped {
            sql.push("p.group_key, NULL::jsonb AS detail");
        } else {
            sql.push("NULL::text AS group_key, CASE WHEN p.occurred_at IS NOT NULL THEN ");
            sql.push(match filter.kind {
                TransactionKind::Hours => {
                    "jsonb_build_object('bonus_debit_wei', (p.original).bonus_debit_wei::text,
                      'main_debit_wei', (p.original).main_debit_wei::text,
                      'calculated_wei', (p.original).calculated_wei::text,
                      'effective_daily_limit_wei', (p.original).effective_daily_limit_wei::text,
                      'stored_bytes', (p.original).stored_bytes::text,
                      'weighted_messages', (p.original).weighted_messages::text)"
                }
                TransactionKind::Deposits => "to_jsonb(p.original) - 'amount_wei'",
                TransactionKind::Bonuses => "jsonb_build_object('id', (p.original).id)",
            });
            sql.push(" END AS detail");
        }
        sql.push(
            " FROM (SELECT count(*) AS total_count FROM results) c
            LEFT JOIN (SELECT * FROM results ORDER BY ",
        );
        let order = |sql: &mut QueryBuilder<Postgres>| {
            if matches!(filter.sort, SortBy::Amount) {
                sql.push("amount ")
                    .push(sort_direction(filter.order))
                    .push(", occurred_at DESC");
            } else {
                sql.push("occurred_at ").push(sort_direction(filter.order));
            }
            sql.push(", entry_key");
        };
        order(&mut sql);
        append_page(&mut sql, page);
        sql.push(") p ON true ORDER BY ");
        order(&mut sql);
        let rows = sql
            .build_query_as::<TransactionRow>()
            .fetch_all(&self.pool)
            .await?;
        let total_count = rows
            .first()
            .context("Missing billing history count")?
            .total_count;
        let items = rows
            .into_iter()
            .filter(|r| r.occurred_at.is_some())
            .map(TransactionRow::decode)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }
}
