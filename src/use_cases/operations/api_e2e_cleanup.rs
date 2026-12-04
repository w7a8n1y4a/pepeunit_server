use std::{future::Future, sync::Arc};

use anyhow::Result;
use futures_util::{TryStreamExt, stream};
use regex::Regex;
use tokio::sync::Semaphore;
use url::Url;
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType, UserRole, accounts::UserProfile};
use crate::use_cases::devices::unit_management::{ProcessorNotifier, UnitHistory};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::{
    accounts::UserProfiles,
    authorization::Authorization,
    registration::{GrafanaAccounts, GrafanaOrganizations},
};
use crate::use_cases::repositories::{
    PendingRepositoryRemoval, RepositoryRemovals, RepositoryWorktrees,
};

pub struct ApiE2eNames {
    login: Regex,
    peer: Regex,
    previous_peer: Regex,
    legacy_login: Regex,
    legacy_peer: Regex,
    legacy_hash: String,
    current: String,
}

impl ApiE2eNames {
    pub const RUN_ID: &str = "[0-9a-f]{7}";
    pub const PREFIX: &str = "api_e2e_";
    pub const LEGACY_HASH_LENGTH: usize = 5;
    const LEGACY_USER_KEYS: [&str; 2] = [
        "0d234c05b7db367517871a851d3817db3280ec9eb6602cd9829a1932e848b99d",
        "94c4c414cd55998c98229b7f2f19623db25b0eb11052659ed6df6f27829a7820",
    ];

    pub fn new(legacy_hash: &str, current: String) -> Result<Self> {
        let url = Url::parse(&current)?;
        let path = regex::escape(url.path());
        let digest = legacy_hash.to_owned();
        let legacy_hash = regex::escape(legacy_hash);
        Ok(Self {
            login: Regex::new(&format!(
                r"\A{}({})_[a-z][0-9a-f]{{3,}}\z",
                Self::PREFIX,
                Self::RUN_ID
            ))?,
            peer: Regex::new(&format!(
                r"\Ahttp://127\.0\.0\.1:1/api-e2e/({})(?:/(?:crud|scan))?/instances/current\z",
                Self::RUN_ID
            ))?,
            previous_peer: Regex::new(&format!(
                r"\Ahttp://127\.0\.0\.1:1/({})/(?:scan/)?instances/current\z",
                Self::RUN_ID
            ))?,
            legacy_login: Regex::new(&format!(
                r"\A(?:(?:regular|admin)_{legacy_hash}|extra_{legacy_hash}_[0-9a-f]{{5}}[0-9a-fxy])\z"
            ))?,
            legacy_peer: Regex::new(&format!(
                r"\A(?:https://[a-z_]+-[0-9a-f]{{6}}-{legacy_hash}\.pepeunit\.test{path}|http://127\.0\.0\.1:1/{legacy_hash}/instances/current)\z"
            ))?,
            legacy_hash: digest,
            current,
        })
    }

    fn account(&self, user: &UserProfile, run: Option<&str>) -> bool {
        if user.role == UserRole::Owner {
            return false;
        }
        let name = user.login.as_deref().unwrap_or_default();
        if let Some(captures) = self.login.captures(name) {
            return user.telegram_chat_id.is_none()
                && run
                    .is_none_or(|run| captures.get(1).is_some_and(|value| value.as_str() == run));
        }
        run.is_none()
            && (Self::LEGACY_USER_KEYS.contains(&user.hash_public_key.as_str())
                || self.legacy_login.is_match(name))
    }

    fn registered(&self, user: &UserProfile, key: &str) -> bool {
        user.hash_public_key == key
            && self
                .login
                .is_match(user.login.as_deref().unwrap_or_default())
            && self.account(user, None)
    }

    fn peer(&self, url: &str, run: Option<&str>) -> bool {
        if url == self.current {
            return false;
        }
        if let Some(captures) = self
            .peer
            .captures(url)
            .or_else(|| self.previous_peer.captures(url))
        {
            return run
                .is_none_or(|run| captures.get(1).is_some_and(|value| value.as_str() == run));
        }
        run.is_none() && self.legacy_peer.is_match(url)
    }
}

pub trait E2eCleanupStore: UserProfiles + RepositoryRemovals + GrafanaAccounts {
    fn test_accounts(
        &self,
        login_prefix: &str,
        legacy_hash: Option<&str>,
        legacy_keys: &[&str],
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

pub struct TestAccountCleanup<R, H, W, G, P> {
    pub store: R,
    pub history: H,
    pub worktrees: W,
    pub grafana: G,
    pub notifier: P,
    pub names: ApiE2eNames,
}

pub struct RemoveTestAccount<R, H, W, G, P>(pub Arc<TestAccountCleanup<R, H, W, G, P>>);
pub struct ClearApiE2eData<R, H, W, G, P> {
    cleanup: Arc<TestAccountCleanup<R, H, W, G, P>>,
    sweep: Semaphore,
}

impl<
    R: E2eCleanupStore,
    H: UnitHistory,
    W: RepositoryWorktrees,
    G: GrafanaOrganizations,
    P: ProcessorNotifier,
> TestAccountCleanup<R, H, W, G, P>
{
    async fn delete_units(&self, accounts: &[Uuid]) -> Result<()> {
        let (units, topics) = self.store.owned_unit_history(accounts).await?;
        if !units.is_empty() {
            self.history.clear(&units, &topics).await?;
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
            self.worktrees.evict(repository).await?;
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

impl<
    R: E2eCleanupStore,
    H: UnitHistory,
    W: RepositoryWorktrees,
    G: GrafanaOrganizations,
    P: ProcessorNotifier,
> RemoveTestAccount<R, H, W, G, P>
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

impl<
    R: E2eCleanupStore,
    H: UnitHistory,
    W: RepositoryWorktrees,
    G: GrafanaOrganizations,
    P: ProcessorNotifier,
> ClearApiE2eData<R, H, W, G, P>
{
    const ACCOUNT_CONCURRENCY: usize = 8;

    pub fn new(cleanup: Arc<TestAccountCleanup<R, H, W, G, P>>) -> Self {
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
        let (legacy_hash, legacy_keys) = if run.is_none() {
            (
                Some(self.cleanup.names.legacy_hash.as_str()),
                ApiE2eNames::LEGACY_USER_KEYS.as_slice(),
            )
        } else {
            (None, [].as_slice())
        };
        let candidates = self
            .cleanup
            .store
            .test_accounts(&prefix, legacy_hash, legacy_keys)
            .await?;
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
