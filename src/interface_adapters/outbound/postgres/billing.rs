mod transactions;

use super::PostgresStore;
use crate::entities::{
    billing::{Budget, Rate},
    identity::{UserRole, UserStatus},
    instances::settings::InstanceSettings,
};
use crate::use_cases::{
    billing::{Accounts, Balance, BillingAvailability, History, Ledger, require_billing},
    errors::ApplicationError,
    identity::accounts::ListedBalance,
    instances::metering::HourUsage,
    pagination::Page,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction, types::Json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

macro_rules! balances {
    () => {
    "SELECT u.uuid,u.eth_address,u.eth_bound_at,u.bonus_balance_wei::text AS bonus,
      u.billing_daily_limit_wei::text AS daily_limit,u.is_billing_bonus_only AS bonus_only,
      (COALESCE((SELECT sum(d.amount_wei) FROM billing_eth_deposits d WHERE d.user_uuid=u.uuid),0)
       - COALESCE(h.main,0))::text AS main,COALESCE(h.spent,0)::text AS spent
     FROM users u LEFT JOIN LATERAL (
         SELECT sum(main_debit_wei) AS main,
          sum(bonus_debit_wei+main_debit_wei) FILTER (WHERE hour_utc>=date_trunc('day',$1::timestamptz,'UTC')
          AND hour_utc<date_trunc('day',$1::timestamptz,'UTC')+interval '24 hours') AS spent
         FROM billing_user_hours WHERE user_uuid=u.uuid
     ) h ON true"
    }
}

#[derive(sqlx::FromRow)]
struct Funds {
    uuid: Uuid,
    eth_address: Option<String>,
    eth_bound_at: Option<DateTime<Utc>>,
    bonus: String,
    daily_limit: String,
    bonus_only: bool,
    main: String,
    spent: String,
}
impl Funds {
    fn budget(&self) -> Result<Budget> {
        Ok(Budget {
            bonus: self
                .bonus
                .parse::<num_bigint::BigInt>()?
                .to_biguint()
                .unwrap_or_default(),
            main: self.main.parse()?,
            limit: self.daily_limit.parse()?,
            spent: self.spent.parse()?,
            bonus_only: self.bonus_only,
        })
    }
}

impl BillingAvailability for PostgresStore {
    async fn billing_enabled(&self) -> Result<bool> {
        sqlx::query_scalar("SELECT pu_ff_billing_enable FROM instance_settings WHERE uuid=$1")
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&self.pool)
            .await
            .context("Read billing availability")
    }
}

impl PostgresStore {
    pub(super) async fn listed_balances(
        transaction: &mut Transaction<'_, Postgres>,
        owner: Uuid,
        users: &[Uuid],
    ) -> Result<HashMap<Uuid, ListedBalance>> {
        let rows = sqlx::query_as::<_, (Uuid, String, String)>(concat!(
            "SELECT uuid, bonus, main FROM (",
            balances!(),
            " WHERE u.uuid = ANY($2::uuid[]) AND EXISTS (
                 SELECT 1 FROM instance_settings s JOIN users reader ON reader.uuid = $3
                 WHERE s.uuid = $4 AND s.pu_ff_billing_enable
                   AND reader.role = $5 AND reader.status = $6
             )) funds"
        ))
        .bind(Utc::now())
        .bind(users)
        .bind(owner)
        .bind(Self::SETTINGS_UUID)
        .bind(UserRole::Owner.as_wire())
        .bind(UserStatus::Active.as_wire())
        .fetch_all(&mut **transaction)
        .await
        .context("Read balances for the user list")?;
        Ok(rows
            .into_iter()
            .map(|(uuid, bonus_balance_wei, main_balance_wei)| {
                (
                    uuid,
                    ListedBalance {
                        bonus_balance_wei,
                        main_balance_wei,
                    },
                )
            })
            .collect())
    }

    pub(super) async fn billing_write(
        &self,
    ) -> Result<Transaction<'static, Postgres>, ApplicationError> {
        let mut tx = self.pool.begin().await.context("Begin billing change")?;
        require_billing(is_enabled(&mut tx).await?)?;
        Ok(tx)
    }

    pub fn billing_allows(&self, user: Uuid) -> bool {
        self.billing.allows(user)
    }
    pub fn is_calibration(&self) -> bool {
        self.calibration_user().is_some()
    }
    pub fn calibration_user(&self) -> Option<Uuid> {
        self.billing.calibration_user()
    }

    pub(super) async fn billing_changed(&self) {
        if let Err(error) = self.refresh_billing().await {
            self.billing
                .stale
                .store(true, std::sync::atomic::Ordering::Release);
            tracing::error!(%error,"Billing access refresh queued for retry");
        }
    }

    pub(crate) async fn retry_billing_access(&self) {
        if self
            .billing
            .stale
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.billing_changed().await;
        }
    }

    pub async fn refresh_billing(&self) -> Result<()> {
        let _guard = self.billing.refresh.lock().await;
        let enabled = self.billing_enabled().await?;
        let allowed = if enabled {
            let ids:Vec<Uuid>=sqlx::query_scalar(concat!("SELECT uuid FROM (",balances!(),") a WHERE spent::numeric < daily_limit::numeric AND (bonus::numeric>0 OR (NOT bonus_only AND main::numeric>0))"))
            .bind(Utc::now()).fetch_all(&self.pool).await?;
            Some(std::sync::Arc::new(ids.into_iter().collect::<HashSet<_>>()))
        } else {
            None
        };
        self.billing.allowed.store(allowed);
        self.billing
            .stale
            .store(false, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub(super) async fn billing_settings_changed(
        tx: &mut Transaction<'_, Postgres>,
        before: &InstanceSettings,
        after: &InstanceSettings,
    ) -> Result<()> {
        if after.billing_terms_worsen(before) {
            sqlx::query(
                "UPDATE users SET is_billing_bonus_only=true WHERE NOT is_billing_bonus_only",
            )
            .execute(&mut **tx)
            .await?;
        }
        if after.billing_enabled() {
            sqlx::query("INSERT INTO billing_eth_cursors (chain_id,to_address) SELECT 1,pu_billing_eth_address FROM instance_settings WHERE pu_ff_billing_enable ON CONFLICT DO NOTHING").execute(&mut **tx).await?;
        }
        if before.billing_enabled() != after.billing_enabled() {
            if after.billing_enabled() {
                sqlx::query(
                    "UPDATE users SET
                       billing_daily_limit_wei=CASE WHEN is_billing_initialized THEN billing_daily_limit_wei
                                                    ELSE pu_billing_daily_bonus_credits END,
                       bonus_balance_wei=greatest(bonus_balance_wei,pu_billing_daily_bonus_credits),
                       is_billing_initialized=true
                     FROM instance_settings CROSS JOIN billing_schedule
                     WHERE NOT is_billing_initialized OR last_bonus_day IS NULL
                        OR last_bonus_day<(now() AT TIME ZONE 'UTC')::date"
                ).execute(&mut **tx).await?;
                sqlx::query(
                    "UPDATE billing_schedule SET next_hour=date_trunc('hour',now(),'UTC')+interval '1 hour',
                       last_bonus_day=(now() AT TIME ZONE 'UTC')::date"
                ).execute(&mut **tx).await?;
            } else {
                sqlx::query("UPDATE billing_schedule SET next_hour=NULL")
                    .execute(&mut **tx)
                    .await?;
                sqlx::query(
                    "UPDATE billing_rate_hours SET closed_at=now() WHERE closed_at IS NULL",
                )
                .execute(&mut **tx)
                .await?;
            }
        }
        Ok(())
    }
}

impl Accounts for PostgresStore {
    async fn balance(&self, user: Uuid) -> Result<Balance> {
        let mut tx = self.read_snapshot().await?;
        let funds: Funds = sqlx::query_as(concat!(balances!(), " WHERE u.uuid=$2"))
            .bind(Utc::now())
            .bind(user)
            .fetch_one(&mut *tx)
            .await?;
        let (
            is_billing_enabled,
            daily_bonus_wei,
            instance_eth_address,
            base_message_price_wei,
            base_storage_price_wei,
        ) = sqlx::query_as(
            "SELECT pu_ff_billing_enable,pu_billing_daily_bonus_credits::text,pu_billing_eth_address,
                    CASE WHEN pu_ff_billing_enable THEN trim_scale(pu_billing_resource_price*100 /
                        NULLIF(24::numeric*pu_billing_calibrated_ops_per_second,0))::text END,
                    CASE WHEN pu_ff_billing_enable THEN trim_scale(pu_billing_resource_price*100*1000000000 /
                        NULLIF(24::numeric*(pu_instance_pg_size_limit+pu_instance_cc_size_limit),0))::text END
             FROM instance_settings",
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Balance {
            is_billing_enabled,
            daily_bonus_wei,
            instance_eth_address,
            base_message_price_wei,
            base_storage_price_wei,
            eth_address: funds.eth_address,
            eth_bound_at: funds.eth_bound_at,
            main_balance_wei: funds.main,
            bonus_balance_wei: funds.bonus,
            is_billing_bonus_only: funds.bonus_only,
            billing_daily_limit_wei: funds.daily_limit,
            spent_today_wei: funds.spent,
        })
    }

    async fn preferences(
        &self,
        user: Uuid,
        bonus_only: bool,
        limit: String,
    ) -> Result<(), ApplicationError> {
        let mut tx = self.billing_write().await?;
        sqlx::query("UPDATE users SET is_billing_initialized=true,is_billing_bonus_only=$2,billing_daily_limit_wei=$3::text::numeric WHERE uuid=$1").bind(user).bind(bonus_only).bind(limit).execute(&mut *tx).await.context("Set billing preferences")?;
        tx.commit().await.context("Commit billing preferences")?;
        self.billing_changed().await;
        Ok(())
    }
    async fn history(
        &self,
        user: Uuid,
        kind: History,
        page: Page,
    ) -> Result<Vec<serde_json::Value>> {
        let sql = match kind {
            History::Deposits => {
                "SELECT to_jsonb(d)||jsonb_build_object('amount_wei',amount_wei::text) FROM billing_eth_deposits d WHERE user_uuid=$1 ORDER BY confirmed_at DESC,chain_id,tx_hash LIMIT $2 OFFSET $3"
            }
            History::Hours => {
                "SELECT to_jsonb(h)||jsonb_build_object('calculated_wei',calculated_wei::text,'effective_daily_limit_wei',effective_daily_limit_wei::text,'bonus_debit_wei',bonus_debit_wei::text,'main_debit_wei',main_debit_wei::text) FROM billing_user_hours h WHERE user_uuid=$1 ORDER BY hour_utc DESC LIMIT $2 OFFSET $3"
            }
        };
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(user)
            .bind(page.limit)
            .bind(page.offset)
            .fetch_all(&self.pool)
            .await?)
    }
    async fn grant(&self, user: Uuid, amount: String) -> Result<bool, ApplicationError> {
        let mut tx = self.billing_write().await?;
        let updated = sqlx::query(
            "WITH adjusted AS (
                UPDATE users SET bonus_balance_wei=bonus_balance_wei+$2::text::numeric
                WHERE uuid=$1 RETURNING uuid
             ) INSERT INTO billing_bonus_adjustments(user_uuid, amount_wei)
             SELECT uuid,$2::text::numeric FROM adjusted",
        )
        .bind(user)
        .bind(amount)
        .execute(&mut *tx)
        .await
        .context("Adjust a billing bonus")?;
        tx.commit().await.context("Commit billing bonus")?;
        self.billing_changed().await;
        Ok(updated.rows_affected() == 1)
    }
    async fn announce(&self, text: String) -> Result<()> {
        sqlx::query("INSERT INTO notifications (uuid,create_datetime,type,data,user_uuid,is_processed,is_read) SELECT gen_random_uuid(),now() AT TIME ZONE 'UTC','OwnerAnnouncement',jsonb_build_object('message',$1::text),uuid,false,false FROM users WHERE status='Active'").bind(text).execute(&self.pool).await?;
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
struct RateRow {
    price: String,
    q: i64,
    bytes: i64,
    recorded: Vec<Option<i64>>,
}

#[derive(serde::Serialize)]
struct Debit {
    id: Uuid,
    n: i64,
    b: i64,
    calculated: String,
    daily_limit: String,
    bonus: String,
    main: String,
}

async fn is_enabled(tx: &mut Transaction<'_, Postgres>) -> Result<bool> {
    sqlx::query_scalar("SELECT pu_ff_billing_enable FROM instance_settings WHERE uuid=$1 FOR SHARE")
        .bind(PostgresStore::SETTINGS_UUID)
        .fetch_one(&mut **tx)
        .await
        .context("Lock billing settings")
}

impl Ledger for PostgresStore {
    async fn save_minute(&self, at: DateTime<Utc>, k: i64) -> Result<()> {
        sqlx::query(
            "UPDATE billing_rate_hours SET minute_multipliers[1+extract(minute FROM $1::timestamptz AT TIME ZONE 'UTC')::int]=$2::bigint::numeric/1000000000000
             WHERE hour_utc=date_trunc('hour',$1::timestamptz,'UTC') AND closed_at IS NULL"
        ).bind(at).bind(k).execute(&self.pool).await?;
        Ok(())
    }

    async fn open_hour(&self, hour: DateTime<Utc>) -> Result<Vec<DateTime<Utc>>> {
        let mut tx = self.pool.begin().await?;
        if !is_enabled(&mut tx).await? {
            return Ok(Vec::new());
        }
        sqlx::query(
            "INSERT INTO billing_rate_hours (hour_utc,resource_price_wei,daily_bonus_wei,calibrated_ops_per_second,storage_capacity_bytes)
             SELECT $1,pu_billing_resource_price,pu_billing_daily_bonus_credits,pu_billing_calibrated_ops_per_second,
                    pu_instance_pg_size_limit+pu_instance_cc_size_limit
             FROM instance_settings CROSS JOIN billing_schedule WHERE next_hour<=$1 ON CONFLICT DO NOTHING"
        ).bind(hour).execute(&mut *tx).await?;
        let pending=sqlx::query_scalar(
            "SELECT hour_utc FROM billing_rate_hours WHERE closed_at IS NULL AND hour_utc<$1 ORDER BY hour_utc"
        ).bind(hour).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(pending)
    }
    async fn settle(
        &self,
        hour: DateTime<Utc>,
        usage: HourUsage,
        minutes: Vec<Option<i64>>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if !is_enabled(&mut tx).await? {
            return Ok(());
        }
        let row:Option<RateRow>=sqlx::query_as(
            "SELECT resource_price_wei::text AS price, calibrated_ops_per_second AS q, storage_capacity_bytes AS bytes,
                    ARRAY(SELECT (v*1000000000000)::bigint FROM unnest(minute_multipliers) WITH ORDINALITY AS m(v,i) ORDER BY i) AS recorded
             FROM billing_rate_hours WHERE hour_utc=$1 AND closed_at IS NULL FOR UPDATE"
        ).bind(hour).fetch_optional(&mut *tx).await?;
        let Some(RateRow {
            price,
            q,
            bytes,
            recorded,
        }) = row
        else {
            return Ok(());
        };
        let minutes = recorded
            .into_iter()
            .zip(minutes)
            .map(|(saved, recovered)| saved.or(recovered))
            .collect::<Vec<_>>();
        let scaled = minutes
            .iter()
            .map(|v| v.map(|k| k as u64))
            .collect::<Vec<_>>();
        let rate = Rate::new(price.parse()?, q.try_into()?, bytes.try_into()?, &scaled)
            .context("Invalid hour rate")?;
        let mut usage: HashMap<_, _> = usage.users.into_iter().map(|u| (u.user_uuid, u)).collect();
        let ids = usage.keys().copied().collect::<Vec<_>>();
        sqlx::query("SELECT uuid FROM users WHERE uuid=ANY($1) ORDER BY uuid FOR UPDATE")
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
        let funds: Vec<Funds> = sqlx::query_as(concat!(balances!(), " WHERE u.uuid=ANY($2)"))
            .bind(hour)
            .bind(ids)
            .fetch_all(&mut *tx)
            .await?;
        let mut debits = Vec::with_capacity(funds.len());
        for user in funds {
            let u = usage.remove(&user.uuid).context("Missing usage")?;
            let cost = rate.cost(u.weighted_messages, u.stored_bytes);
            let (bonus, main) = user.budget()?.debit(cost.clone());
            debits.push(Debit {
                id: user.uuid,
                n: u.weighted_messages.try_into()?,
                b: u.stored_bytes.try_into()?,
                calculated: cost.to_string(),
                daily_limit: user.daily_limit,
                bonus: bonus.to_string(),
                main: main.to_string(),
            });
        }
        sqlx::query("WITH booked AS (
            INSERT INTO billing_user_hours (user_uuid,hour_utc,weighted_messages,stored_bytes,calculated_wei,effective_daily_limit_wei,bonus_debit_wei,main_debit_wei)
            SELECT id,$1,n,b,calculated,daily_limit,bonus,main FROM jsonb_to_recordset($2::jsonb) AS d(id uuid,n bigint,b bigint,calculated numeric,daily_limit numeric,bonus numeric,main numeric)
            ON CONFLICT DO NOTHING RETURNING user_uuid,bonus_debit_wei)
            UPDATE users u SET bonus_balance_wei=u.bonus_balance_wei-b.bonus_debit_wei FROM booked b WHERE u.uuid=b.user_uuid AND b.bonus_debit_wei>0")
            .bind(hour).bind(Json(debits)).execute(&mut *tx).await?;
        sqlx::query("UPDATE billing_rate_hours SET closed_at=now(),minute_multipliers=ARRAY(SELECT v::numeric/1000000000000 FROM unnest($2::bigint[]) WITH ORDINALITY AS m(v,i) ORDER BY i) WHERE hour_utc=$1")
        .bind(hour).bind(minutes).execute(&mut *tx).await?;
        tx.commit().await?;
        self.billing_changed().await;
        Ok(())
    }
    async fn replenish(&self, now: DateTime<Utc>) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if !is_enabled(&mut tx).await? {
            return Ok(());
        }
        let result=sqlx::query("UPDATE billing_schedule SET last_bonus_day=$1 WHERE next_hour IS NOT NULL AND (last_bonus_day IS NULL OR last_bonus_day<$1)
          AND NOT EXISTS (SELECT FROM billing_rate_hours WHERE closed_at IS NULL AND hour_utc<$2)")
        .bind(now.date_naive()).bind(now).execute(&mut *tx).await?;
        if result.rows_affected() == 0 {
            return Ok(());
        }
        sqlx::query(
            "WITH daily AS (
                SELECT COALESCE(
                    (SELECT daily_bonus_wei FROM billing_rate_hours
                     WHERE hour_utc=date_trunc('day',$1::timestamptz,'UTC')),
                    pu_billing_daily_bonus_credits) AS amount
                FROM instance_settings WHERE pu_ff_billing_enable
             ) UPDATE users SET bonus_balance_wei=daily.amount FROM daily WHERE bonus_balance_wei<daily.amount"
        ).bind(now).execute(&mut *tx).await?;
        tx.commit().await?;
        self.billing_changed().await;
        Ok(())
    }
}
