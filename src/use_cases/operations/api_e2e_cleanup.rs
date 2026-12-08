use std::{future::Future, sync::Arc};

use anyhow::Result;
use futures_util::{TryStreamExt, stream};
use regex::Regex;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::entities::{
    federation::PeerAddress,
    identity::{Agent, AgentType, UserRole, accounts::UserProfile},
};
use crate::use_cases::devices::unit_management::{ProcessorNotifier, UnitHistory};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::{
    accounts::UserProfiles,
    authorization::Authorization,
    registration::{GrafanaAccounts, GrafanaOrganizations},
};
use crate::use_cases::repositories::{PendingRepositoryRemoval, RepositoryRemovals};

pub struct ApiE2eNames {
    login: Regex,
    peer: Regex,
    current: String,
}

impl ApiE2eNames {
    pub const RUN_ID: &str = "[0-9a-f]{7}";
    pub const PREFIX: &str = "api_e2e_";

    pub fn new(current: String) -> Result<Self> {
        let probe_path = regex::escape(PeerAddress::CURRENT_PATH);
        Ok(Self {
            login: Regex::new(&format!(
                r"\A{}({})_[a-z][0-9a-f]{{3,}}\z",
                Self::PREFIX,
                Self::RUN_ID
            ))?,
            peer: Regex::new(&format!(
                r"\Ahttp://api-e2e-({})\.test:1{probe_path}\z",
                Self::RUN_ID
            ))?,
            current,
        })
    }

    fn account(&self, user: &UserProfile, run: Option<&str>) -> bool {
        if user.role == UserRole::Owner || user.telegram_chat_id.is_some() {
            return false;
        }
        let name = user.login.as_deref().unwrap_or_default();
        self.login.captures(name).is_some_and(|captures| {
            run.is_none_or(|run| captures.get(1).is_some_and(|value| value.as_str() == run))
        })
    }

    fn registered(&self, user: &UserProfile, key: &str) -> bool {
        user.hash_public_key == key && self.account(user, None)
    }

    fn peer(&self, url: &str, run: Option<&str>) -> bool {
        if url == self.current {
            return false;
        }
        self.peer.captures(url).is_some_and(|captures| {
            run.is_none_or(|run| captures.get(1).is_some_and(|value| value.as_str() == run))
        })
    }
}

pub trait E2eCleanupStore: UserProfiles + RepositoryRemovals + GrafanaAccounts {
    fn test_accounts(
        &self,
        login_prefix: &str,
    ) -> impl Future<Output = Result<Vec<UserProfile>>> + Send;
    fn owned_unit_history(
        &self,
        accounts: &[Uuid],
    ) -> impl Future<Output = Result<(Vec<Uuid>, Vec<Uuid>)>> + Send;
    fn delete_owned_units(
        &self,
        accounts: &[Uuid],
        units: &[Uuid],
    ) -> impl Future<Output = Result<()>> + Send;
    fn owned_repositories(&self, account: Uuid) -> impl Future<Output = Result<Vec<Uuid>>> + Send;
    fn delete_test_account(
        &self,
        expected: &UserProfile,
    ) -> impl Future<Output = Result<()>> + Send;
    fn known_peers(&self) -> impl Future<Output = Result<Vec<(Uuid, String)>>> + Send;
    fn delete_test_peer(&self, uuid: Uuid, url: &str) -> impl Future<Output = Result<()>> + Send;
}

pub struct TestAccountCleanup<R, H, G, P> {
    pub store: R,
    pub history: H,
    pub grafana: G,
    pub notifier: P,
    pub names: ApiE2eNames,
}

pub struct RemoveTestAccount<R, H, G, P>(pub Arc<TestAccountCleanup<R, H, G, P>>);
pub struct ClearApiE2eData<R, H, G, P> {
    cleanup: Arc<TestAccountCleanup<R, H, G, P>>,
    sweep: Semaphore,
}

impl<R: E2eCleanupStore, H: UnitHistory, G: GrafanaOrganizations, P: ProcessorNotifier>
    TestAccountCleanup<R, H, G, P>
{
    async fn delete_units(&self, accounts: &[Uuid]) -> Result<()> {
        let (units, topics) = self.store.owned_unit_history(accounts).await?;
        if !units.is_empty() {
            self.history.clear(&topics).await?;
            self.store.delete_owned_units(accounts, &units).await?;
            self.notifier.reload().await;
        }
        Ok(())
    }

    async fn delete_account(
        &self,
        account: Uuid,
        run: Option<&str>,
        grafana_enabled: bool,
    ) -> Result<()> {
        for repository in self.store.owned_repositories(account).await? {
            let Some(mut pending) = self.store.lock_for_removal(repository).await? else {
                continue;
            };
            if pending.creator() != Some(account) || pending.contains_units().await? {
                continue;
            }
            pending.stage_delete().await?;
            pending.commit().await?;
        }
        let Some(profile) = UserProfiles::find(&self.store, account)
            .await?
            .filter(|user| self.names.account(user, run))
        else {
            return Ok(());
        };
        if grafana_enabled
            && let Err(error) = self.grafana.delete_owned_organization(&profile).await
        {
            tracing::warn!(%error, user = %account, "Could not remove API E2E Grafana organization");
        }
        self.store.delete_test_account(&profile).await
    }
}

impl<R: E2eCleanupStore, H: UnitHistory, G: GrafanaOrganizations, P: ProcessorNotifier>
    RemoveTestAccount<R, H, G, P>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        key: &str,
    ) -> Result<(), ApplicationError> {
        Authorization(agent).require(&[AgentType::Backend])?;
        let Some(profile) = UserProfiles::find(&self.0.store, uuid).await? else {
            return Ok(());
        };
        if !self.0.names.registered(&profile, key) {
            return Ok(());
        }
        self.0.delete_units(&[uuid]).await?;
        let grafana_enabled = self.0.store.grafana_enabled().await?;
        self.0.delete_account(uuid, None, grafana_enabled).await?;
        Ok(())
    }
}

impl<R: E2eCleanupStore, H: UnitHistory, G: GrafanaOrganizations, P: ProcessorNotifier>
    ClearApiE2eData<R, H, G, P>
{
    const ACCOUNT_CONCURRENCY: usize = 8;

    pub fn new(cleanup: Arc<TestAccountCleanup<R, H, G, P>>) -> Self {
        Self {
            cleanup,
            sweep: Semaphore::new(1),
        }
    }

    pub async fn execute(&self, agent: &Agent, run: Option<&str>) -> Result<(), ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let _sweep = self.sweep.acquire().await.map_err(anyhow::Error::new)?;
        for (id, url) in self.cleanup.store.known_peers().await? {
            if self.cleanup.names.peer(&url, run) {
                self.cleanup.store.delete_test_peer(id, &url).await?;
            }
        }
        let prefix = format!("{}{}", ApiE2eNames::PREFIX, run.unwrap_or_default());
        let candidates = self.cleanup.store.test_accounts(&prefix).await?;
        let users: Vec<_> = candidates
            .into_iter()
            .filter(|user| self.cleanup.names.account(user, run))
            .map(|user| user.uuid)
            .collect();
        if !users.is_empty() {
            self.cleanup.delete_units(&users).await?;
            let grafana_enabled = self.cleanup.store.grafana_enabled().await?;
            stream::iter(users.into_iter().map(Ok))
                .try_for_each_concurrent(Self::ACCOUNT_CONCURRENCY, |user| {
                    self.cleanup.delete_account(user, run, grafana_enabled)
                })
                .await?;
        }
        Ok(())
    }
}
