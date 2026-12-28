use std::{future::Future, sync::Arc};

use anyhow::{Result, anyhow, ensure};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::{
    devices::{
        compatibility::LinkCompatibility,
        payload::Declaration,
        routing::UnitConversions,
        topics::{Direction, UnitIo},
    },
    federation::links::{Contract, Endpoint, LinkRequest, LinkStatus, Proposal, SignedLink},
    identity::{Agent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    devices::{
        links::CompareLinkContracts,
        unit::UnitCatalog,
        unit_io::UnitIoStore,
        unit_management::{ProcessorNotifier, manifest_field},
    },
    errors::{ApplicationError, Fault},
    identity::{
        authorization::Authorization,
        login::{LoginAccounts, VerifyIdentitySignature},
        registration::IdentityEnrollment,
    },
    pagination::{Page, Paged},
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
    telemetry::configuration::RepositoryDefinitions,
};

#[derive(Default)]
pub struct LinkFilter {
    pub external: Option<bool>,
    pub status: Option<LinkStatus>,
    pub unit_io_uuid: Option<Uuid>,
    pub search_string: Option<String>,
}

#[derive(Serialize)]
pub struct LinkListItem {
    #[serde(flatten)]
    pub link: LinkCard,
    pub output_unit_name: Option<String>,
    pub input_unit_name: Option<String>,
    pub output_topic_name: Option<String>,
    pub input_topic_name: Option<String>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum LinkCard {
    Internal {
        #[serde(rename = "type")]
        kind: &'static str,
        uuid: Uuid,
        output_uuid: Uuid,
        input_uuid: Uuid,
        output_unit_uuid: Uuid,
        input_unit_uuid: Uuid,
    },
    Signed {
        #[serde(rename = "type")]
        kind: &'static str,
        uuid: Uuid,
        output_uuid: Uuid,
        input_uuid: Uuid,
        output_unit_uuid: Uuid,
        input_unit_uuid: Uuid,
        direction: Direction,
        proposal_uuid: Uuid,
        status: LinkStatus,
        last_delivery_error: Option<String>,
        #[serde(flatten)]
        contract: Box<Contract>,
    },
}

impl From<SignedLink> for LinkCard {
    fn from(link: SignedLink) -> Self {
        Self::Signed {
            kind: if link.proposal.internal() {
                "Internal"
            } else {
                "External"
            },
            uuid: link.uuid,
            output_uuid: link.proposal.output.unit_io_uuid,
            input_uuid: link.proposal.input.unit_io_uuid,
            output_unit_uuid: link.proposal.output.unit_uuid,
            input_unit_uuid: link.proposal.input.unit_uuid,
            direction: link.direction,
            proposal_uuid: link.proposal.proposal_uuid,
            status: link.status,
            last_delivery_error: link.last_delivery_error,
            contract: Box::new(link.contract),
        }
    }
}

pub trait LinkStore: Send + Sync {
    fn list_links(
        &self,
        user: Uuid,
        filter: LinkFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<LinkListItem>>> + Send;
    fn owned(
        &self,
        user: Uuid,
        id: Uuid,
    ) -> impl Future<Output = Result<Option<SignedLink>>> + Send;
    fn proposal(
        &self,
        peer: &str,
        proposal: Uuid,
    ) -> impl Future<Output = Result<Option<SignedLink>>> + Send;
    fn remember(&self, link: &SignedLink) -> impl Future<Output = Result<SignedLink>> + Send;
    fn activate(&self, link: &SignedLink) -> impl Future<Output = Result<bool>> + Send;
    fn remove(
        &self,
        user: Uuid,
        id: Uuid,
        pending_only: bool,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn peer_allowed(&self, peer: &str) -> impl Future<Output = Result<bool>> + Send;
    fn knows_owner(
        &self,
        peer: &str,
        owner: Uuid,
        skip: Uuid,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn owner_key(&self, hash: &str) -> impl Future<Output = Result<Option<String>>> + Send;
    fn delivery_result(
        &self,
        id: Uuid,
        error: Option<&str>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait LinkTransport: Send + Sync {
    fn fingerprint(&self) -> &str;
    fn request(&self, target: &str, body: Value) -> impl Future<Output = Result<Value>> + Send;
}

pub trait LinkSchemas: Send + Sync {
    fn field(&self, io: &UnitIo) -> impl Future<Output = Result<Arc<Declaration>>> + Send;
    fn compatible(
        &self,
        from: &Declaration,
        to: &Declaration,
    ) -> impl Future<Output = Result<UnitConversions>> + Send;
}

impl<R: UnitCatalog, W: RepositoryTags, M: TaggedManifestReader, D: RepositoryDefinitions>
    LinkSchemas for CompareLinkContracts<R, W, M, D>
{
    async fn field(&self, io: &UnitIo) -> Result<Arc<Declaration>> {
        let (version, manifest) = self.selected.for_uuid(&self.store, io.unit_uuid).await?;
        ensure!(
            !manifest.is_reserved(io.direction, &io.topic_name),
            "InvalidUnitIo"
        );
        Ok(manifest_field(io, &version, &manifest)?.clone())
    }
    async fn compatible(&self, from: &Declaration, to: &Declaration) -> Result<UnitConversions> {
        let conversions = self
            .definitions
            .conversions(LinkCompatibility::required_conversions(from, to))
            .await?;
        ensure!(
            LinkCompatibility::compare(from, to, &conversions).compatible,
            "UnitYamlIncompatible"
        );
        Ok(conversions)
    }
}

pub struct Links<R, T, V, D, N> {
    pub store: R,
    pub transport: T,
    pub signatures: V,
    pub schemas: Arc<D>,
    pub notifier: N,
}

pub enum Action {
    Prepare { output_uuid: Uuid, input: Endpoint },
    Propose { payload: String, signature: String },
    Accept { uuid: Uuid, signature: String },
    Send(Uuid),
    Delete(Uuid),
}

pub fn api_error(error: anyhow::Error) -> ApplicationError {
    let code = error.to_string();
    match code.as_str() {
        "InvalidSignature" | "OwnerVerificationFailed" => {
            Fault::forbidden(ErrorCode::AccessSignatureMismatch, code).into()
        }
        "AccessNotCreator" => Fault::forbidden(ErrorCode::AccessNotCreator, code).into(),
        "InvalidUnitIo" => Fault::unit_io_invalid(ErrorCode::UnitIoNotFound, code).into(),
        "InvalidFrame" => Fault::unit_io_invalid(ErrorCode::UnitIoUuidInvalid, code).into(),
        "ProposalConflict" => Fault::invalid(ErrorCode::LinkExists, code).into(),
        "ProposalNotFound" | "LinkDeleted" => Fault::invalid(ErrorCode::LinkNotFound, code).into(),
        "UnitYamlIncompatible" => Fault::unit_io_invalid(ErrorCode::LinkIncompatible, code).into(),
        "PeerTrustRequired" => Fault::peer_invalid(ErrorCode::PeerCollectionTrust, code).into(),
        "FederationDisabled" => Fault::feature_disabled().into(),
        "PeerRateLimitExceeded"
        | "OwnerKeyRequired"
        | "RouteUnavailable"
        | "RequestTimeout"
        | "StreamClosed"
        | "InvalidResponse" => Fault::peer_invalid(ErrorCode::PeerCollectionFailed, code).into(),
        _ => ApplicationError::Internal(error),
    }
}

pub async fn verify_owner<V: VerifyIdentitySignature + IdentityEnrollment>(
    signatures: &V,
    expected: &str,
    key: &str,
    payload: &str,
    signature: &str,
) -> Result<()> {
    ensure!(key.len() <= 4096, "OwnerVerificationFailed");
    let identity = signatures
        .canonical_key(key)
        .map_err(|_| anyhow!("OwnerVerificationFailed"))?;
    ensure!(
        identity.digest == expected && identity.key == key,
        "OwnerVerificationFailed"
    );
    ensure!(
        signatures.verify(key, payload, signature).await?,
        "InvalidSignature"
    );
    Ok(())
}

pub fn output_schema(value: &Value) -> Result<Declaration> {
    ensure!(value.to_string().len() <= 64 * 1024, "InvalidFrame");
    serde_json::from_value(value.clone()).map_err(|_| anyhow!("UnitYamlIncompatible"))
}

impl<R, T, V, D, N> Links<R, T, V, D, N>
where
    R: LinkStore + UnitIoStore + LoginAccounts,
    T: LinkTransport,
    V: VerifyIdentitySignature + IdentityEnrollment,
    D: LinkSchemas,
    N: ProcessorNotifier,
{
    pub async fn list(
        &self,
        agent: &Agent,
        filter: LinkFilter,
        page: Page,
    ) -> Result<Paged<LinkListItem>, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        Ok(self.store.list_links(user.uuid, filter, page).await?)
    }

    pub async fn execute(&self, agent: &Agent, action: Action) -> Result<Value, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        self.manage(user.uuid, action).await.map_err(api_error)
    }

    async fn local(
        &self,
        id: Uuid,
        direction: Direction,
        user: Option<Uuid>,
    ) -> Result<(Uuid, Endpoint, String, Arc<Declaration>)> {
        let io = self
            .store
            .unit_io(id)
            .await?
            .ok_or_else(|| anyhow!("InvalidUnitIo"))?;
        ensure!(io.direction == direction, "InvalidUnitIo");
        ensure!(
            user.is_none_or(|id| id == io.creator_uuid),
            "AccessNotCreator"
        );
        let account = self
            .store
            .find_by_id(io.creator_uuid)
            .await?
            .ok_or_else(|| anyhow!("OwnerVerificationFailed"))?;
        let declaration = self.schemas.field(&io).await?;
        let endpoint = Endpoint {
            instance_key_hash: self.transport.fingerprint().to_owned(),
            unit_uuid: io.unit_uuid,
            unit_io_uuid: id,
            owner_key_hash: account.hash_public_key,
        };
        Ok((io.creator_uuid, endpoint, account.public_key, declaration))
    }

    async fn trusted(&self, target: &str) -> Result<()> {
        ensure!(
            target != self.transport.fingerprint() && self.store.peer_allowed(target).await?,
            "PeerTrustRequired"
        );
        Ok(())
    }

    async fn check_input(
        &self,
        output: &Declaration,
        input: &mut Endpoint,
        resolve_owner: bool,
    ) -> Result<()> {
        if input.instance_key_hash == self.transport.fingerprint() {
            let (_, endpoint, _, field) = self
                .local(input.unit_io_uuid, Direction::Input, None)
                .await?;
            if resolve_owner && input.owner_key_hash.is_empty() {
                input.owner_key_hash.clone_from(&endpoint.owner_key_hash);
            }
            ensure!(*input == endpoint, "OwnerVerificationFailed");
            self.schemas.compatible(output, &field).await?;
        } else {
            self.trusted(&input.instance_key_hash).await?;
        }
        ensure!(input.valid(), "InvalidUnitIo");
        Ok(())
    }

    async fn validate(&self, link: &SignedLink) -> Result<String> {
        if link.proposal.internal() {
            let (_, endpoint, key, field) = self
                .local(link.proposal.output.unit_io_uuid, Direction::Output, None)
                .await?;
            ensure!(
                endpoint == link.proposal.output && key == link.contract.output_public_key,
                "OwnerVerificationFailed"
            );
            ensure!(
                serde_json::to_value(field)? == link.output_declaration,
                "UnitYamlIncompatible"
            );
        } else {
            self.trusted(&link.remote().instance_key_hash).await?;
        }
        let (_, endpoint, key, declaration) = self
            .local(
                link.local().unit_io_uuid,
                link.direction,
                Some(link.creator_uuid),
            )
            .await?;
        ensure!(&endpoint == link.local(), "OwnerVerificationFailed");
        let contract = &link.contract;
        verify_owner(
            &self.signatures,
            &link.proposal.output.owner_key_hash,
            &contract.output_public_key,
            &contract.payload,
            &contract.output_signature,
        )
        .await?;
        if link.direction == Direction::Input {
            let from = output_schema(&link.output_declaration)?;
            self.schemas.compatible(&from, &declaration).await?;
        } else {
            ensure!(contract.output_public_key == key, "OwnerVerificationFailed");
            ensure!(
                serde_json::to_value(&declaration)? == link.output_declaration,
                "UnitYamlIncompatible"
            );
        }
        Ok(key)
    }

    async fn manage(&self, user: Uuid, action: Action) -> Result<Value> {
        let link = match action {
            Action::Prepare {
                output_uuid,
                mut input,
            } => {
                let (_, output, _, field) = self
                    .local(output_uuid, Direction::Output, Some(user))
                    .await?;
                self.check_input(&field, &mut input, true).await?;
                ensure!(
                    output.instance_key_hash != input.instance_key_hash
                        || output.owner_key_hash != input.owner_key_hash,
                    "InvalidUnitIo"
                );
                let payload = serde_json::to_string(&Proposal {
                    proposal_uuid: Uuid::new_v4(),
                    output,
                    input,
                })?;
                return Ok(json!({"payload":payload}));
            }
            Action::Propose { payload, signature } => {
                let mut proposal = Proposal::parse(&payload)?;
                let (_, output, output_public_key, field) = self
                    .local(proposal.output.unit_io_uuid, Direction::Output, Some(user))
                    .await?;
                ensure!(output == proposal.output, "OwnerVerificationFailed");
                self.check_input(&field, &mut proposal.input, false).await?;
                verify_owner(
                    &self.signatures,
                    &output.owner_key_hash,
                    &output_public_key,
                    &payload,
                    &signature,
                )
                .await?;
                let link = SignedLink {
                    uuid: Uuid::new_v4(),
                    creator_uuid: user,
                    direction: Direction::Output,
                    proposal,
                    contract: Contract {
                        payload,
                        output_public_key,
                        output_signature: signature,
                        input_public_key: None,
                        input_signature: None,
                    },
                    status: LinkStatus::Pending,
                    output_declaration: serde_json::to_value(field)?,
                    last_delivery_error: None,
                };
                output_schema(&link.output_declaration)?;
                let saved = self.store.remember(&link).await?;
                if saved.uuid != link.uuid {
                    return Ok(serde_json::to_value(LinkCard::from(saved))?);
                }
                saved
            }
            Action::Accept { uuid, signature } => {
                let mut link = self.owned(user, uuid).await?;
                ensure!(link.direction == Direction::Input, "ProposalConflict");
                let key = self.validate(&link).await?;
                if !self.activate(&mut link, key, signature).await? {
                    return Ok(serde_json::to_value(LinkCard::from(link))?);
                }
                link
            }
            Action::Delete(uuid) => {
                ensure!(
                    self.store.remove(user, uuid, false).await?,
                    "ProposalNotFound"
                );
                self.notifier.reload().await;
                return Ok(Value::Null);
            }
            Action::Send(uuid) => {
                let link = self.owned(user, uuid).await?;
                ensure!(!link.proposal.internal(), "ProposalConflict");
                self.validate(&link).await?;
                link
            }
        };
        if link.proposal.internal() {
            return Ok(serde_json::to_value(LinkCard::from(link))?);
        }
        let request = match (link.direction, link.status) {
            (Direction::Output, LinkStatus::Pending) => LinkRequest::Proposal {
                output_declaration: link.output_declaration.clone(),
                contract: link.contract.clone(),
            },
            (Direction::Input, LinkStatus::Active) => LinkRequest::Contract {
                proposal_uuid: link.proposal.proposal_uuid,
                input_public_key: link.contract.input_public_key.clone(),
                input_signature: link
                    .contract
                    .input_signature
                    .clone()
                    .ok_or_else(|| anyhow!("InvalidSignature"))?,
            },
            _ => return Err(anyhow!("ProposalConflict")),
        };
        let peer = &link.remote().instance_key_hash;
        let known = self
            .store
            .knows_owner(peer, link.creator_uuid, link.uuid)
            .await?;
        let mut body = serde_json::to_value(&request)?;
        if known {
            let (container, key) = match link.direction {
                Direction::Input => (&mut body, "input_public_key"),
                Direction::Output => (&mut body["contract"], "output_public_key"),
            };
            container
                .as_object_mut()
                .ok_or_else(|| anyhow!("InvalidFrame"))?
                .remove(key);
        }
        let mut response = self.transport.request(peer, body).await;
        if known
            && response
                .as_ref()
                .is_err_and(|e| e.to_string() == "OwnerKeyRequired")
        {
            response = self
                .transport
                .request(peer, serde_json::to_value(request)?)
                .await;
        }
        match response {
            Ok(body) => {
                let status = body.get("status").and_then(Value::as_str);
                ensure!(
                    status == Some("Active")
                        || (link.direction == Direction::Output && status == Some("Pending")),
                    "InvalidResponse"
                );
            }
            Err(error) => {
                if link.direction == Direction::Output
                    && error.to_string() == "UnitYamlIncompatible"
                {
                    self.store.remove(user, link.uuid, true).await?;
                }
                return Err(error);
            }
        }
        Ok(serde_json::to_value(LinkCard::from(
            self.owned(user, link.uuid).await?,
        ))?)
    }

    async fn owned(&self, user: Uuid, uuid: Uuid) -> Result<SignedLink> {
        self.store
            .owned(user, uuid)
            .await?
            .ok_or_else(|| anyhow!("ProposalNotFound"))
    }

    async fn activate(
        &self,
        link: &mut SignedLink,
        key: String,
        signature: String,
    ) -> Result<bool> {
        verify_owner(
            &self.signatures,
            &link.proposal.input.owner_key_hash,
            &key,
            &link.contract.payload,
            &signature,
        )
        .await?;
        if link.status == LinkStatus::Active {
            ensure!(
                link.contract.input_signature.as_ref() == Some(&signature)
                    && link.contract.input_public_key.as_ref() == Some(&key),
                "ProposalConflict"
            );
            return Ok(false);
        }
        link.contract.input_public_key = Some(key);
        link.contract.input_signature = Some(signature);
        link.status = LinkStatus::Active;
        if !self.store.activate(link).await? {
            return Ok(false);
        }
        if link.direction == Direction::Output || link.proposal.internal() {
            self.notifier.reload().await;
        }
        Ok(true)
    }

    async fn owner_key(&self, provided: Option<String>, expected: &str) -> Result<String> {
        match provided {
            Some(key) if !key.is_empty() => Ok(key),
            _ => self
                .store
                .owner_key(expected)
                .await?
                .ok_or_else(|| anyhow!("OwnerKeyRequired")),
        }
    }

    pub async fn negotiate(&self, source: &str, body: Value) -> Result<Value> {
        self.trusted(source).await?;
        let command: LinkRequest =
            serde_json::from_value(body).map_err(|_| anyhow!("InvalidFrame"))?;
        let status = match command {
            LinkRequest::Proposal {
                output_declaration,
                mut contract,
            } => {
                let proposal = Proposal::parse(&contract.payload)?;
                ensure!(
                    proposal.output.instance_key_hash == source
                        && proposal.input.instance_key_hash == self.transport.fingerprint(),
                    "InvalidFrame"
                );
                ensure!(
                    contract.input_public_key.is_none() && contract.input_signature.is_none(),
                    "ProposalConflict"
                );
                contract.output_public_key = self
                    .owner_key(
                        Some(contract.output_public_key),
                        &proposal.output.owner_key_hash,
                    )
                    .await?;
                let (creator_uuid, endpoint, _, field) = self
                    .local(proposal.input.unit_io_uuid, Direction::Input, None)
                    .await?;
                ensure!(endpoint == proposal.input, "OwnerVerificationFailed");
                verify_owner(
                    &self.signatures,
                    &proposal.output.owner_key_hash,
                    &contract.output_public_key,
                    &contract.payload,
                    &contract.output_signature,
                )
                .await?;
                self.schemas
                    .compatible(&output_schema(&output_declaration)?, &field)
                    .await?;
                let link = SignedLink {
                    uuid: Uuid::new_v4(),
                    creator_uuid,
                    direction: Direction::Input,
                    status: LinkStatus::Pending,
                    proposal,
                    contract,
                    output_declaration,
                    last_delivery_error: None,
                };
                self.store.remember(&link).await?.status
            }
            LinkRequest::Contract {
                proposal_uuid,
                input_public_key,
                input_signature,
            } => {
                let mut link = self
                    .store
                    .proposal(source, proposal_uuid)
                    .await?
                    .ok_or_else(|| anyhow!("ProposalNotFound"))?;
                ensure!(link.direction == Direction::Output, "InvalidFrame");
                self.validate(&link).await?;
                let key = self
                    .owner_key(input_public_key, &link.proposal.input.owner_key_hash)
                    .await?;
                self.activate(&mut link, key, input_signature).await?;
                link.status
            }
        };
        Ok(json!({"status":status}))
    }
}
