use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use uuid::Uuid;

use crate::entities::identity::AgentType;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::FirmwareCredentials;
use crate::use_cases::errors::Fault;
use crate::use_cases::identity::grafana::GrafanaTokens;
use crate::use_cases::identity::login::{Challenge, LoginTokens};
use crate::use_cases::identity::{AgentClaims, AgentTokens};

type SigningKey = Hmac<Sha256>;

#[derive(Clone)]
pub struct JwtTokens {
    key: SigningKey,
}

#[derive(Deserialize)]
struct Header {
    alg: Algorithm,
}

#[derive(Deserialize)]
enum Algorithm {
    #[serde(rename = "HS256")]
    Hs256,
}

#[derive(Serialize)]
struct BackendClaims<'a> {
    domain: &'a str,
    #[serde(rename = "type")]
    kind: AgentType,
    #[serde(skip_serializing_if = "Option::is_none")]
    exp: Option<i64>,
}

#[derive(Serialize)]
struct SessionClaims {
    #[serde(rename = "type")]
    kind: AgentType,
    uuid: Uuid,
    exp: i64,
}

#[derive(Serialize)]
struct UnitClaims {
    #[serde(rename = "type")]
    kind: AgentType,
    uuid: Uuid,
}

#[derive(Serialize)]
struct GrafanaDatasourceClaims {
    #[serde(rename = "type")]
    kind: AgentType,
    uuid: Uuid,
    panel_uuid: Uuid,
}

#[derive(Serialize, Deserialize)]
enum TokenType {
    #[serde(rename = "challenge")]
    Challenge,
}

#[derive(Serialize, Deserialize)]
struct ChallengeClaims {
    #[serde(rename = "type")]
    kind: TokenType,
    uuid: String,
    hash_public_key: String,
    domain: String,
    jti: String,
    exp: i64,
}

#[derive(Deserialize)]
struct SignedClaims {
    #[serde(rename = "type")]
    kind: Option<AgentType>,
    uuid: Option<Uuid>,
    domain: Option<String>,
    panel_uuid: Option<Uuid>,
    exp: Option<i64>,
    nbf: Option<i64>,
    iat: Option<i64>,
    aud: Option<serde_json::Value>,
}

impl JwtTokens {
    const HEADER: &[u8] = br#"{"alg":"HS256","typ":"JWT"}"#;
    const NONCE_BYTES: usize = 32;

    pub fn new(secret: &str) -> Result<Self> {
        let key =
            SigningKey::new_from_slice(secret.as_bytes()).context("Invalid JWT signing key")?;
        Ok(Self { key })
    }

    pub fn issue_backend(&self, domain: &str) -> Result<String> {
        self.backend_token(domain, None)
    }

    pub fn issue_backend_session(&self, domain: &str, expires: i64) -> Result<String> {
        self.backend_token(domain, Some(expires))
    }

    pub fn telegram_webhook_secret(&self, bot_token: &str) -> String {
        let mut mac = self.key.clone();
        mac.update(bot_token.as_bytes());
        format!("{:x}", mac.finalize().into_bytes())
    }

    fn backend_token(&self, domain: &str, exp: Option<i64>) -> Result<String> {
        self.sign(&BackendClaims {
            domain,
            kind: AgentType::Backend,
            exp,
        })
    }

    fn sign(&self, claims: &impl Serialize) -> Result<String> {
        let header = URL_SAFE_NO_PAD.encode(Self::HEADER);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims)?);
        let input = format!("{header}.{payload}");
        let mut mac = self.key.clone();
        mac.update(input.as_bytes());
        let signature = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        Ok(format!("{input}.{signature}"))
    }

    fn read<C: DeserializeOwned>(&self, token: &str) -> Result<C> {
        let (input, signature) = token.rsplit_once('.').context("Missing JWT signature")?;
        let mut mac = self.key.clone();
        mac.update(input.as_bytes());
        mac.verify_slice(&URL_SAFE_NO_PAD.decode(signature)?)?;
        let (header, data) = input.split_once('.').context("Missing JWT headers")?;
        let Header { alg } = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header)?)?;
        ensure!(matches!(alg, Algorithm::Hs256), "Invalid JWT algorithm");
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(data)?).context("Invalid JWT claims")
    }

    fn invalid() -> Fault {
        Fault::forbidden(ErrorCode::AccessTokenInvalid, "Token is invalid")
    }
}

impl AgentTokens for JwtTokens {
    fn verify(&self, token: &str, at: DateTime<Utc>) -> Result<AgentClaims, Fault> {
        let claims: SignedClaims = self.read(token).map_err(|_| Self::invalid())?;
        let now = at.timestamp();
        if claims.iat.is_some_and(|at| at > now) || claims.nbf.is_some_and(|at| at > now) {
            return Err(Self::invalid());
        }
        if claims.exp.is_some_and(|expires| expires <= now) {
            return Err(Fault::forbidden(
                ErrorCode::AccessTokenExpired,
                "Token expired",
            ));
        }
        if claims.aud.is_some_and(|aud| match aud {
            serde_json::Value::Array(values) => !values.is_empty(),
            serde_json::Value::String(text) => !text.is_empty(),
            serde_json::Value::Null => false,
            _ => true,
        }) {
            return Err(Self::invalid());
        }
        Ok(AgentClaims {
            kind: claims.kind.unwrap_or(AgentType::Unknown),
            uuid: claims.uuid,
            domain: claims.domain,
            panel_uuid: claims.panel_uuid,
            has_expiration: claims.exp.is_some(),
        })
    }
}

impl FirmwareCredentials for JwtTokens {
    fn unit_token(&self, uuid: Uuid) -> Result<String> {
        self.sign(&UnitClaims {
            kind: AgentType::Unit,
            uuid,
        })
    }

    fn random_unit_key(&self) -> Result<String> {
        use base64::engine::general_purpose::STANDARD;

        const KEY_BYTES: usize = 32;
        let mut bytes = [0; KEY_BYTES];
        openssl::rand::rand_bytes(&mut bytes).context("Generate a Unit key")?;
        Ok(STANDARD.encode(bytes))
    }
}

impl LoginTokens for JwtTokens {
    fn nonce(&self) -> Result<String> {
        let mut bytes = [0; Self::NONCE_BYTES];
        openssl::rand::rand_bytes(&mut bytes).context("Generate a login nonce")?;
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    fn issue_challenge(&self, claims: &Challenge, domain: &str, expires: i64) -> Result<String> {
        self.sign(&ChallengeClaims {
            kind: TokenType::Challenge,
            uuid: claims.uuid.to_string(),
            hash_public_key: claims.hash_public_key.clone(),
            domain: domain.to_owned(),
            jti: claims.nonce.clone(),
            exp: expires,
        })
    }

    fn read_challenge(
        &self,
        token: &str,
        domain: &str,
        at: DateTime<Utc>,
    ) -> Result<Challenge, Fault> {
        let claims: ChallengeClaims = self.read(token).map_err(|_| {
            Fault::forbidden(ErrorCode::AccessChallengeInvalid, "Challenge is invalid")
        })?;
        if claims.exp <= at.timestamp() {
            return Err(Fault::forbidden(
                ErrorCode::AccessChallengeExpired,
                "Challenge expired",
            ));
        }
        if claims.domain != domain {
            return Err(Fault::forbidden(
                ErrorCode::AccessChallengeDomainMismatch,
                "Challenge domain mismatched",
            ));
        }
        let uuid = Uuid::try_parse(&claims.uuid).map_err(|_| {
            Fault::invalid(
                ErrorCode::UserUuidInvalid,
                format!("User '{}' is not a UUID", claims.uuid),
            )
        })?;
        Ok(Challenge {
            uuid,
            hash_public_key: claims.hash_public_key,
            nonce: claims.jti,
        })
    }

    fn issue_session(&self, uuid: Uuid, expires: i64) -> Result<String> {
        self.sign(&SessionClaims {
            kind: AgentType::User,
            uuid,
            exp: expires,
        })
    }
}

impl GrafanaTokens for JwtTokens {
    fn login_ticket(&self) -> Result<String> {
        self.nonce()
    }

    fn grafana_session(&self, uuid: Uuid, exp: i64) -> Result<String> {
        self.sign(&SessionClaims {
            kind: AgentType::Grafana,
            uuid,
            exp,
        })
    }

    fn grafana_datasource(&self, uuid: Uuid, panel_uuid: Uuid) -> Result<String> {
        self.sign(&GrafanaDatasourceClaims {
            kind: AgentType::GrafanaUnitIo,
            uuid,
            panel_uuid,
        })
    }
}
