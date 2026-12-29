use anyhow::{Context, Result, anyhow, ensure};
use serde_json::Value;
use sqlx::{Postgres, Transaction, types::Json};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::{
    devices::topics::Direction,
    federation::links::{Contract, LinkStatus, Proposal, SignedLink},
    notifications::ActivityNotice,
};
use crate::use_cases::{
    federation::links::{LinkCard, LinkFilter, LinkListItem, LinkStore},
    pagination::{Page, Paged},
};

#[derive(sqlx::FromRow)]
struct StoredLink {
    uuid: Uuid,
    creator_uuid: Option<Uuid>,
    output_uuid: Option<Uuid>,
    input_uuid: Option<Uuid>,
    remote_instance_key_hash: Option<String>,
    remote_unit_io_uuid: Option<Uuid>,
    proposal_uuid: Option<Uuid>,
    contract: Option<Json<Contract>>,
    output_declaration: Option<Json<Value>>,
    status: Option<String>,
    last_delivery_error: Option<String>,
}

impl StoredLink {
    fn signed(self, viewer: Option<Uuid>) -> Result<SignedLink> {
        let contract = self.contract.context("Missing contract")?.0;
        let proposal = Proposal::parse(&contract.payload)?;
        let mut creator_uuid = self.creator_uuid.context("Missing link owner")?;
        ensure!(
            Some(proposal.proposal_uuid) == self.proposal_uuid,
            "InvalidFrame"
        );
        let direction = if proposal.internal() {
            ensure!(
                self.remote_instance_key_hash.is_none()
                    && self.remote_unit_io_uuid.is_none()
                    && self.output_uuid == Some(proposal.output.unit_io_uuid)
                    && self.input_uuid == Some(proposal.input.unit_io_uuid),
                "InvalidFrame"
            );
            if let Some(user) = viewer
                && user != creator_uuid
            {
                creator_uuid = user;
                Direction::Input
            } else {
                Direction::Output
            }
        } else {
            let direction = if self.output_uuid.is_some() {
                Direction::Output
            } else {
                Direction::Input
            };
            let (local, remote) = proposal.sides(direction);
            ensure!(
                Some(local.unit_io_uuid) == self.output_uuid.or(self.input_uuid)
                    && Some(remote.unit_io_uuid) == self.remote_unit_io_uuid
                    && Some(&remote.instance_key_hash) == self.remote_instance_key_hash.as_ref(),
                "InvalidFrame"
            );
            direction
        };
        Ok(SignedLink {
            uuid: self.uuid,
            creator_uuid,
            direction,
            proposal,
            contract,
            output_declaration: self
                .output_declaration
                .context("Missing Output declaration")?
                .0,
            status: match self.status.as_deref() {
                Some("Pending") => LinkStatus::Pending,
                Some("Active") => LinkStatus::Active,
                _ => return Err(anyhow!("InvalidFrame")),
            },
            last_delivery_error: self.last_delivery_error,
        })
    }
}

#[derive(sqlx::FromRow)]
struct ListedLink {
    #[sqlx(flatten)]
    link: StoredLink,
    output_unit: Option<Uuid>,
    input_unit: Option<Uuid>,
    output_unit_name: Option<String>,
    input_unit_name: Option<String>,
    output_topic_name: Option<String>,
    input_topic_name: Option<String>,
}

impl ListedLink {
    fn card(self, user: Uuid) -> Result<LinkListItem> {
        let link = if self.link.proposal_uuid.is_some() {
            self.link.signed(Some(user))?.into()
        } else {
            LinkCard::Internal {
                kind: "Internal",
                uuid: self.link.uuid,
                output_uuid: self.link.output_uuid.context("Missing Output")?,
                input_uuid: self.link.input_uuid.context("Missing Input")?,
                output_unit_uuid: self.output_unit.context("Missing Output Unit")?,
                input_unit_uuid: self.input_unit.context("Missing Input Unit")?,
            }
        };
        Ok(LinkListItem {
            link,
            output_unit_name: self.output_unit_name,
            input_unit_name: self.input_unit_name,
            output_topic_name: self.output_topic_name,
            input_topic_name: self.input_topic_name,
        })
    }
}

macro_rules! list_filter {
    ()=>{ " FROM links l
           LEFT JOIN units_io outgoing ON outgoing.uuid=l.output_uuid
           LEFT JOIN units_io incoming ON incoming.uuid=l.input_uuid
           LEFT JOIN units source ON source.uuid=outgoing.unit_uuid
           LEFT JOIN units target ON target.uuid=incoming.unit_uuid
           WHERE (l.creator_uuid=$1 OR (l.remote_instance_key_hash IS NULL AND incoming.creator_uuid=$1))
             AND l.status IS DISTINCT FROM 'Deleted'
             AND ($2::boolean IS NULL OR (l.remote_instance_key_hash IS NOT NULL)=$2)
             AND ($3::text IS NULL OR COALESCE(l.status,'Active')=$3)
             AND ($4::uuid IS NULL OR $4 IN (l.input_uuid,l.output_uuid,l.remote_unit_io_uuid))
             AND ($5::text IS NULL OR strpos(lower(source.name),lower($5))>0
                                   OR strpos(lower(target.name),lower($5))>0)" };
}

async fn notify(tx: &mut Transaction<'_, Postgres>, link: &SignedLink) -> Result<()> {
    let recipient = match link.status {
        LinkStatus::Pending => link.proposal.recipient(),
        LinkStatus::Active => link.proposal.initiator,
    };
    if !link.proposal.internal() && link.direction != recipient {
        return Ok(());
    }
    let io = link.proposal.sides(recipient).0.unit_io_uuid;
    sqlx::query("INSERT INTO notifications(uuid,create_datetime,type,data,user_uuid,is_processed,is_read)
        SELECT gen_random_uuid(),now() AT TIME ZONE 'UTC',$1,
            jsonb_build_object('proposal_uuid',$2::uuid,'status',$3::text,'unit_io_uuid',$4::uuid),io.creator_uuid,false,false FROM units_io io
        WHERE io.uuid=$4")
        .bind(ActivityNotice::FederationLink.as_wire()).bind(link.proposal.proposal_uuid)
        .bind(link.status.name()).bind(io)
        .execute(&mut **tx).await?;
    Ok(())
}

async fn lock_endpoint(tx: &mut Transaction<'_, Postgres>, link: &SignedLink) -> Result<()> {
    let local = link.local();
    if link.proposal.internal() {
        let output = &link.proposal.output;
        let input = &link.proposal.input;
        let owners: Vec<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT io.uuid,io.creator_uuid FROM units_io io
             JOIN units u ON u.uuid=io.unit_uuid AND u.creator_uuid=io.creator_uuid
             JOIN users a ON a.uuid=u.creator_uuid
             WHERE (io.uuid=$1 AND io.unit_uuid=$2 AND io.type='Output' AND a.hash_public_key=$3)
                OR (io.uuid=$4 AND io.unit_uuid=$5 AND io.type='Input' AND a.hash_public_key=$6)
             ORDER BY io.uuid FOR UPDATE OF io FOR SHARE OF u,a",
        )
        .bind(output.unit_io_uuid)
        .bind(output.unit_uuid)
        .bind(&output.owner_key_hash)
        .bind(input.unit_io_uuid)
        .bind(input.unit_uuid)
        .bind(&input.owner_key_hash)
        .fetch_all(&mut **tx)
        .await?;
        ensure!(
            owners.len() == 2 && owners.contains(&(local.unit_io_uuid, link.creator_uuid)),
            "OwnerVerificationFailed"
        );
        return Ok(());
    }
    let exists:Option<Uuid>=sqlx::query_scalar(
        "SELECT io.uuid FROM units_io io
         JOIN units u ON u.uuid=io.unit_uuid AND u.creator_uuid=io.creator_uuid
         JOIN users a ON a.uuid=u.creator_uuid
         JOIN peers p ON p.instance_key_hash=$6 AND p.trust_status='Trust'
         WHERE io.uuid=$1 AND io.unit_uuid=$2 AND io.creator_uuid=$3 AND io.type=$4 AND a.hash_public_key=$5
         FOR UPDATE OF io FOR SHARE OF p,u,a")
        .bind(local.unit_io_uuid).bind(local.unit_uuid).bind(link.creator_uuid).bind(link.direction.as_wire())
        .bind(&local.owner_key_hash).bind(&link.remote().instance_key_hash)
        .fetch_optional(&mut **tx).await?;
    ensure!(exists.is_some(), "OwnerVerificationFailed");
    Ok(())
}

impl LinkStore for PostgresStore {
    async fn list_links(
        &self,
        user: Uuid,
        filter: LinkFilter,
        page: Page,
    ) -> Result<Paged<LinkListItem>> {
        let search = filter
            .search_string
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mut tx = self.read_snapshot().await?;
        let total_count = sqlx::query_scalar(concat!("SELECT count(*)", list_filter!()))
            .bind(user)
            .bind(filter.external)
            .bind(filter.status.map(LinkStatus::name))
            .bind(filter.unit_io_uuid)
            .bind(search)
            .fetch_one(&mut *tx)
            .await?;
        let rows: Vec<ListedLink> = sqlx::query_as(concat!(
            "SELECT l.*, outgoing.unit_uuid AS output_unit, incoming.unit_uuid AS input_unit,
                    source.name AS output_unit_name, target.name AS input_unit_name,
                    outgoing.topic_name AS output_topic_name, incoming.topic_name AS input_topic_name",
            list_filter!(),
            " ORDER BY (l.status='Pending') DESC NULLS LAST, l.uuid LIMIT $6 OFFSET $7"
        ))
        .bind(user)
        .bind(filter.external)
        .bind(filter.status.map(LinkStatus::name))
        .bind(filter.unit_io_uuid)
        .bind(search)
        .bind(page.limit)
        .bind(page.offset)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Paged {
            total_count,
            items: rows
                .into_iter()
                .map(|row| row.card(user))
                .collect::<Result<_>>()?,
        })
    }

    async fn owned(&self, user: Uuid, id: Uuid) -> Result<Option<SignedLink>> {
        sqlx::query_as::<_, StoredLink>(
            "SELECT l.* FROM links l
              WHERE l.uuid=$2 AND l.status IN ('Pending','Active') AND (l.creator_uuid=$1 OR
                (l.remote_instance_key_hash IS NULL AND EXISTS(
                    SELECT 1 FROM units_io io WHERE io.uuid=l.input_uuid AND io.creator_uuid=$1)))",
        )
        .bind(user)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| row.signed(Some(user)))
        .transpose()
    }

    async fn proposal(&self, peer: &str, proposal: Uuid) -> Result<Option<SignedLink>> {
        sqlx::query_as::<_, StoredLink>(
            "SELECT * FROM links WHERE remote_instance_key_hash=$1 AND proposal_uuid=$2
               AND status IN ('Pending','Active')",
        )
        .bind(peer)
        .bind(proposal)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| row.signed(None))
        .transpose()
    }

    async fn remember(&self, link: &SignedLink) -> Result<SignedLink> {
        let mut tx = self.pool.begin().await?;
        lock_endpoint(&mut tx, link).await?;
        let remote = link.remote();
        let internal = link.proposal.internal();
        let peer = (!internal).then_some(&remote.instance_key_hash);
        let remote_io = (!internal).then_some(remote.unit_io_uuid);
        let output = (internal || link.direction == Direction::Output)
            .then_some(link.proposal.output.unit_io_uuid);
        let input = (internal || link.direction == Direction::Input)
            .then_some(link.proposal.input.unit_io_uuid);
        let proposal = link.proposal.proposal_uuid;
        let created = sqlx::query(
            "INSERT INTO links(uuid,creator_uuid,output_uuid,input_uuid,remote_instance_key_hash,remote_unit_io_uuid,
                proposal_uuid,contract,output_declaration,status)
             SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,'Pending'
             WHERE NOT EXISTS (SELECT 1 FROM links WHERE output_uuid=$3 AND input_uuid=$4
                               AND status IS DISTINCT FROM 'Deleted')
             ON CONFLICT DO NOTHING",
        )
        .bind(link.uuid)
        .bind(link.creator_uuid)
        .bind(output)
        .bind(input)
        .bind(peer)
        .bind(remote_io)
        .bind(proposal)
        .bind(Json(&link.contract))
        .bind(Json(&link.output_declaration))
        .execute(&mut *tx)
        .await?
        .rows_affected() == 1;
        if created {
            notify(&mut tx, link).await?;
            tx.commit().await?;
            return Ok(link.clone());
        }
        let existing = sqlx::query_as::<_, StoredLink>(
            "SELECT * FROM links WHERE remote_instance_key_hash IS NOT DISTINCT FROM $1
               AND proposal_uuid=$2 AND status IN ('Pending','Active') FOR UPDATE",
        )
        .bind(peer)
        .bind(proposal)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| anyhow!("ProposalConflict"))?
        .signed(Some(link.creator_uuid))?;
        ensure!(existing.matches_proposal(link), "ProposalConflict");
        tx.commit().await?;
        Ok(existing)
    }

    async fn activate(&self, link: &SignedLink) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        lock_endpoint(&mut tx, link).await?;
        let existing = sqlx::query_as::<_, StoredLink>(
            "SELECT * FROM links WHERE uuid=$1 AND proposal_uuid=$2
               AND status IN ('Pending','Active') FOR UPDATE",
        )
        .bind(link.uuid)
        .bind(link.proposal.proposal_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| anyhow!("ProposalNotFound"))?
        .signed(Some(link.creator_uuid))?;
        ensure!(existing.matches_proposal(link), "ProposalConflict");
        if existing.status == LinkStatus::Active {
            ensure!(existing.contract == link.contract, "ProposalConflict");
        } else {
            sqlx::query("UPDATE links SET contract=$1, output_declaration=$2, status='Active' WHERE uuid=$3")
                .bind(Json(&link.contract))
                .bind(Json(&link.output_declaration))
                .bind(link.uuid)
                .execute(&mut *tx)
                .await?;
            notify(&mut tx, link).await?;
        }
        tx.commit().await?;
        Ok(existing.status == LinkStatus::Pending)
    }

    async fn remove(&self, user: Uuid, id: Uuid, pending_only: bool) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE links l SET status='Deleted'
             WHERE l.uuid=$2 AND l.status IN ('Pending','Active') AND (NOT $3 OR l.status='Pending')
               AND (l.creator_uuid=$1 OR (l.remote_instance_key_hash IS NULL AND EXISTS(
                   SELECT 1 FROM units_io io WHERE io.uuid=l.input_uuid AND io.creator_uuid=$1)))",
        )
        .bind(user)
        .bind(id)
        .bind(pending_only)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn peer_allowed(&self, peer: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM peers WHERE instance_key_hash=$1 AND trust_status='Trust')
           AND EXISTS(SELECT 1 FROM instance_settings WHERE pu_ff_federation_enable)",
        )
        .bind(peer)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn knows_owner(&self, peer: &str, owner: Uuid, skip: Uuid) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM links WHERE creator_uuid=$1 AND remote_instance_key_hash=$2 AND status='Active' AND uuid<>$3)")
            .bind(owner).bind(peer).bind(skip).fetch_one(&self.pool).await?)
    }

    async fn owner_key(&self, hash: &str) -> Result<Option<String>> {
        let mut keys: Vec<String> = sqlx::query_scalar(
            "SELECT public_key FROM users WHERE hash_public_key=$1
             UNION
             SELECT contract->>'output_public_key' FROM links
               WHERE remote_instance_key_hash IS NOT NULL AND status IN ('Pending','Active')
                 AND contract->>'output_public_key' <> ''
                 AND (contract->>'payload')::jsonb->'output'->>'owner_key_hash'=$1
             UNION
             SELECT contract->>'input_public_key' FROM links
               WHERE status IN ('Pending','Active') AND contract->>'input_public_key' <> ''
                 AND (contract->>'payload')::jsonb->'input'->>'owner_key_hash'=$1 LIMIT 2",
        )
        .bind(hash)
        .fetch_all(&self.pool)
        .await?;
        ensure!(keys.len() <= 1, "OwnerVerificationFailed");
        Ok(keys.pop())
    }

    async fn delivery_result(&self, id: Uuid, error: Option<&str>) -> Result<()> {
        sqlx::query("UPDATE links SET last_delivery_error=$2 WHERE uuid=$1 AND status='Active' AND last_delivery_error IS DISTINCT FROM $2")
            .bind(id).bind(error).execute(&self.pool).await?;
        Ok(())
    }
}
