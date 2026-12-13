use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::authorization::Authorization;
use crate::entities::identity::{Agent, AgentType, MAX_USER_SESSION_SECONDS};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct LoginAccount {
    pub uuid: Uuid,
    pub hash_public_key: String,
    pub public_key: String,
}

pub struct Challenge {
    pub uuid: Uuid,
    pub hash_public_key: String,
    pub nonce: String,
}

pub trait LoginAccounts: Send + Sync {
    fn find_by_key_hash(
        &self,
        digest: &str,
    ) -> impl Future<Output = Result<Option<LoginAccount>>> + Send;
    fn find_by_id(&self, uuid: Uuid) -> impl Future<Output = Result<Option<LoginAccount>>> + Send;
    fn token_lifetime(&self, uuid: Uuid) -> impl Future<Output = Result<Option<i32>>> + Send;
}

pub trait LoginTokens: Send + Sync {
    fn nonce(&self) -> Result<String>;
    fn issue_challenge(&self, claims: &Challenge, domain: &str, expires: i64) -> Result<String>;
    fn read_challenge(
        &self,
        token: &str,
        domain: &str,
        at: DateTime<Utc>,
    ) -> Result<Challenge, Fault>;
    fn issue_session(&self, uuid: Uuid, expires: i64) -> Result<String>;
}

pub trait PendingChallenges: Send + Sync {
    fn put(
        &self,
        nonce: &str,
        uuid: Uuid,
        ttl_seconds: u64,
    ) -> impl Future<Output = Result<()>> + Send;
    fn take(&self, nonce: &str) -> impl Future<Output = Result<Option<String>>> + Send;
}

pub trait VerifyIdentitySignature: Send + Sync {
    fn verify(
        &self,
        public_key: &str,
        challenge: &str,
        signature: &str,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub struct IssueLoginChallenge<A, T, P> {
    pub accounts: A,
    pub tokens: T,
    pub pending: P,
    pub domain: String,
}

pub struct AuthenticateUser<A, T, P, V> {
    pub accounts: A,
    pub tokens: T,
    pub pending: P,
    pub signature: V,
    pub domain: String,
}

impl<A: LoginAccounts, T: LoginTokens, P: PendingChallenges> IssueLoginChallenge<A, T, P> {
    const KEY_HASH_LENGTH: usize = 64;
    const TTL_SECONDS: u64 = 120;

    pub async fn execute(
        &self,
        agent: &Agent,
        hash_public_key: &str,
    ) -> Result<String, ApplicationError> {
        Authorization(agent).require(&[AgentType::Bot])?;
        let digest = hash_public_key.trim().to_ascii_lowercase();
        if digest.len() != Self::KEY_HASH_LENGTH
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(Fault::user_invalid(
                ErrorCode::UserPublicKeyHashInvalid,
                "Public key hash is not correct",
            )
            .into());
        }
        let user = self
            .accounts
            .find_by_key_hash(&digest)
            .await?
            .ok_or_else(|| Fault::invalid(ErrorCode::UserNotFound, "User does not exist"))?;
        let claims = Challenge {
            uuid: user.uuid,
            hash_public_key: user.hash_public_key,
            nonce: self.tokens.nonce()?,
        };
        let token = self.tokens.issue_challenge(
            &claims,
            &self.domain,
            Utc::now().timestamp() + Self::TTL_SECONDS as i64,
        )?;
        self.pending
            .put(&claims.nonce, user.uuid, Self::TTL_SECONDS)
            .await?;
        Ok(token)
    }
}

impl<A: LoginAccounts, T: LoginTokens, P: PendingChallenges, V: VerifyIdentitySignature>
    AuthenticateUser<A, T, P, V>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        challenge: &str,
        signature: &str,
    ) -> Result<String, ApplicationError> {
        Authorization(agent).require(&[AgentType::Bot])?;
        let claims = self
            .tokens
            .read_challenge(challenge, &self.domain, Utc::now())?;
        let user = self
            .accounts
            .find_by_id(claims.uuid)
            .await?
            .filter(|user| user.hash_public_key == claims.hash_public_key)
            .ok_or_else(|| {
                Fault::forbidden(ErrorCode::AccessChallengeInvalid, "Challenge is invalid")
            })?;
        if !self
            .signature
            .verify(&user.public_key, challenge, signature)
            .await?
        {
            return Err(Fault::forbidden(
                ErrorCode::AccessSignatureMismatch,
                "Signature mismatched",
            )
            .into());
        }
        let stored = self.pending.take(&claims.nonce).await?;
        if stored.as_deref()
            != Some(
                user.uuid
                    .as_hyphenated()
                    .encode_lower(&mut Uuid::encode_buffer()),
            )
        {
            return Err(Fault::forbidden(
                ErrorCode::AccessChallengeUsedOrExpired,
                "Challenge is used or expired",
            )
            .into());
        }
        let lifetime = self
            .accounts
            .token_lifetime(user.uuid)
            .await?
            .ok_or_else(|| {
                Fault::forbidden(
                    ErrorCode::AccessAgentBlockedOrNotFound,
                    "Agent is blocked or not found",
                )
            })?
            .min(MAX_USER_SESSION_SECONDS);
        Ok(self
            .tokens
            .issue_session(user.uuid, Utc::now().timestamp() + i64::from(lifetime))?)
    }
}
