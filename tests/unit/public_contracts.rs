use std::sync::Mutex;

use crate::entities::devices::{
    compatibility::{CompatibilityIssue, LinkCompatibility},
    payload::Declaration,
    routing::UnitConversions,
    topics::Visibility,
};
use crate::entities::identity::permissions::{DeviceResource, GrantHolder, ResourceOwners};
use crate::entities::instances::monitoring::TrafficPeriod;
use crate::entities::operations::integration_tests::IntegrationTestsStats;
use crate::entities::{
    identity::{Agent, AgentType, UserAgent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::security::{
    jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, text_cipher::AesGcmTextCipher,
};
use crate::use_cases::{
    devices::visibility::{DeviceVisibility, VisibilityGrants},
    errors::ApplicationError,
    identity::AgentTokens,
    identity::authorization::Authorization,
    identity::login::{Challenge, LoginTokens},
    operations::api_e2e_launch::{ApiE2eScheduler, ScheduleApiE2eTests},
    pagination::{PageRequest, Paged},
    repositories::RepositoryCredentialVault,
};
use anyhow::{Context, Result};
use chrono::{TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

#[test]
fn aborted_api_e2e_runs_count_only_executed_scenarios_in_pass_rate() -> Result<()> {
    let stats = IntegrationTestsStats::parse(
        "collected 6 items\n=== 2 passed, 1 failed, 1 skipped, 2 not run in 0.13s ===",
    )
    .context("Read the fail-fast API E2E report")?;
    assert_eq!(stats.success_percentage(), Some(66.67));
    assert_eq!(
        stats.short_summary().as_deref(),
        Some("total 6, passed 2, skipped 1, failed 1, error 0, not run 2 in 0.13s")
    );
    Ok(())
}

struct ScheduledTests {
    id: Uuid,
    users: Mutex<Vec<Uuid>>,
}

impl ApiE2eScheduler for ScheduledTests {
    async fn schedule(&self, owner: Uuid) -> Result<Uuid> {
        self.users.lock().unwrap().push(owner);
        Ok(self.id)
    }
}

struct NoVisibilityGrants;

impl VisibilityGrants for NoVisibilityGrants {
    async fn has_grant(&self, _: GrantHolder, _: DeviceResource) -> Result<bool> {
        Ok(false)
    }
}

#[tokio::test]
async fn unit_visibility_without_an_explicit_grant() -> Result<()> {
    let unit = Uuid::new_v4();
    let creator = Uuid::new_v4();
    let owner = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let other = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    for (level, anonymous_allowed, other_allowed) in [
        (Visibility::Public, true, true),
        (Visibility::Internal, false, true),
        (Visibility::Private, false, false),
    ] {
        for (agent, allowed, error_code) in [
            (
                &Agent::Bot,
                anonymous_allowed,
                ErrorCode::AccessVisibilityLevelNotAllowed,
            ),
            (&other, other_allowed, ErrorCode::AccessPrivateVisibility),
            (&owner, true, ErrorCode::AccessPrivateVisibility),
        ] {
            let resource = DeviceVisibility {
                resource: DeviceResource::Unit(unit),
                level,
                owners: ResourceOwners { creator, unit },
            };
            let outcome = Authorization(agent)
                .view_device(resource, &NoVisibilityGrants)
                .await;
            if allowed {
                outcome?;
            } else {
                assert!(
                    matches!(outcome, Err(ApplicationError::Fault(error)) if error.code == error_code)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn checks_link_compatibility_for_bounded_input_values() -> Result<()> {
    let bounds = json!({"type": "int", "min": 0, "max": 10, "codec": "json"});
    let input: Declaration = serde_json::from_value(bounds.clone())?;
    let units = UnitConversions::new([]);
    for (data, issue, depends_on_value) in [
        (
            json!({"type": "string", "codec": "json"}),
            Some(CompatibilityIssue::Type),
            false,
        ),
        (
            json!({"type": "int", "min": 11, "max": 20, "codec": "json"}),
            Some(CompatibilityIssue::Range),
            false,
        ),
        (json!({"type": "any", "codec": "json"}), None, true),
        (bounds, None, false),
    ] {
        let output: Declaration = serde_json::from_value(data)?;
        let result = LinkCompatibility::compare(&output, &input, &units);
        assert_eq!(result.compatible, issue.is_none());
        assert_eq!(
            result.issue.map(CompatibilityIssue::as_wire),
            issue.map(CompatibilityIssue::as_wire)
        );
        assert_eq!(result.depends_on_value, depends_on_value);
        assert!(result.path.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn only_the_owner_can_schedule_an_api_e2e_run() -> Result<()> {
    let case = ScheduleApiE2eTests(ScheduledTests {
        id: Uuid::new_v4(),
        users: Mutex::new(Vec::new()),
    });
    let agent = |role| {
        Agent::User(UserAgent {
            uuid: Uuid::new_v4(),
            role,
        })
    };
    for (agent, code) in [
        (Agent::Bot, ErrorCode::AccessAgentTypeNotAllowed),
        (agent(UserRole::User), ErrorCode::AccessRoleNotAllowed),
        (agent(UserRole::Admin), ErrorCode::AccessRoleNotAllowed),
    ] {
        let outcome = case.execute(&agent).await;
        assert!(matches!(outcome, Err(ApplicationError::Fault(error)) if error.code == code));
    }
    assert!(case.0.users.lock().unwrap().is_empty());
    let uuid = Uuid::new_v4();
    let owner = Agent::User(UserAgent {
        uuid,
        role: UserRole::Owner,
    });
    assert_eq!(case.execute(&owner).await?, case.0.id);
    assert_eq!(*case.0.users.lock().unwrap(), vec![uuid]);
    Ok(())
}

#[test]
fn reads_the_legacy_aes_gcm_credentials_in_insertion_order() -> Result<()> {
    let cipher = AesGcmTextCipher::new("AAECAwQFBgcICQoLDA0ODw==")?;
    let vault = EncryptedRepositoryVault::new(Some(cipher));
    let encrypted = concat!(
        "AAECAwQFBgcICQoL.6E6X/lYrx2R74ky6BpNAJYcWKtZ+1c3G1gzBHSR0kly1lOvHxLKV2Tv",
        "WapWl7bL8uPZ1nHelDAAMOwG32CJ3if8sz2w6LbhySlUDfVAYeDoc8/EEYvnz4Mzfob7OOv4",
        "qHQlpZ2JqqwHTfUT9pYi6cr/xxsyBfTrJFYyuQvzHzElehK33j2cStcyYtGVyWRdeo51DAqqk",
        "2fYdnKjDd/ZOV/ODFq8DBGO5v8RJC/rak3O7ACpoPTNB3yt7lZCeKdfjaSXzer7KJx+u7IHL",
        "dBA5nFi03Nu59wC54Kvjg1uUlijOryOLtT1EB2e1TTVQyDQXZxKpXrT4",
    );
    let credentials = vault.open(Some(encrypted))?;
    let selected = credentials
        .first_valid()
        .context("Missing valid credential")?;
    assert_eq!(selected.username, "earlier");
    assert_eq!(selected.pat_token, "first");
    let user = uuid::uuid!("00000000-0000-4000-8000-000000000001");
    let selected = credentials
        .for_user(user)
        .context("Missing user's credential")?;
    assert_eq!(selected.credentials.username, "later");
    assert_eq!(selected.credentials.pat_token, "second");
    Ok(())
}

#[test]
fn network_traffic_period_clamps_to_the_last_day_of_short_months() -> Result<()> {
    let moment = |year, month, day, hour, minute| {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
            .unwrap()
    };
    for (now, start, end) in [
        (
            moment(2024, 2, 28, 23, 59),
            moment(2024, 1, 31, 0, 0),
            moment(2024, 2, 29, 0, 0),
        ),
        (
            moment(2024, 2, 29, 0, 0),
            moment(2024, 2, 29, 0, 0),
            moment(2024, 3, 31, 0, 0),
        ),
        (
            moment(2026, 1, 1, 0, 0),
            moment(2025, 12, 31, 0, 0),
            moment(2026, 1, 31, 0, 0),
        ),
    ] {
        let billing = TrafficPeriod::at(now, 31)?;
        assert_eq!((billing.start, billing.end), (start, end));
    }
    Ok(())
}

#[test]
fn applies_the_legacy_offset_and_limit_errors() -> Result<()> {
    let invalid = [
        (Some(-1), Some(-1), ErrorCode::PaginationOffset),
        (None, Some(-1), ErrorCode::PaginationLimitNegative),
        (Some(1), Some(101), ErrorCode::PaginationLimitTooLarge),
    ];
    for (offset, limit, code) in invalid {
        let result = PageRequest {
            offset: offset.map(Into::into),
            limit: limit.map(Into::into),
        }
        .validate(100);
        assert!(matches!(result, Err(fault) if fault.code == code));
    }
    let page = PageRequest {
        offset: Some(1.into()),
        limit: Some(1.into()),
    }
    .validate(100)?;
    let Paged { total_count, items } = page.slice(&["first", "second", "third"]);
    assert_eq!((total_count, items), (3, vec!["second"]));

    let page = PageRequest {
        offset: None,
        limit: Some(0.into()),
    }
    .validate(100)?;
    let Paged { total_count, items } = page.slice(&["first"]);
    assert_eq!((total_count, items.len()), (1, 0));
    Ok(())
}

#[test]
fn login_token_binds_the_challenge_to_its_instance_and_expiration() -> Result<()> {
    let tokens = JwtTokens::new("test-instance-secret")?;
    let now = Utc.with_ymd_and_hms(2026, 11, 30, 0, 0, 0).unwrap();
    let challenge = Challenge {
        uuid: Uuid::new_v4(),
        hash_public_key: "a".repeat(64),
        nonce: tokens.nonce()?,
    };
    let token = tokens.issue_challenge(&challenge, "pepeunit.example", now.timestamp() + 1)?;
    let decoded = tokens.read_challenge(&token, "pepeunit.example", now)?;
    assert_eq!(decoded.uuid, challenge.uuid);
    assert_eq!(decoded.nonce, challenge.nonce);
    assert_eq!(decoded.hash_public_key, challenge.hash_public_key);

    let foreign = tokens.read_challenge(&token, "another.example", now);
    assert!(
        matches!(foreign, Err(fault) if fault.code == ErrorCode::AccessChallengeDomainMismatch)
    );
    let expired = tokens.read_challenge(
        &token,
        "pepeunit.example",
        now + chrono::Duration::seconds(1),
    );
    assert!(matches!(expired, Err(fault) if fault.code == ErrorCode::AccessChallengeExpired));

    let session = tokens.issue_session(challenge.uuid, now.timestamp() + 1)?;
    let claims = tokens.verify(&session, now)?;
    assert!(claims.has_expiration);
    assert_eq!(claims.uuid, Some(challenge.uuid));
    Ok(())
}

#[test]
fn backend_tokens_preserve_claims_and_reject_another_signing_key() -> Result<()> {
    let token = JwtTokens::new("test-instance-secret")?.issue_backend("pepeunit.example")?;
    let now = Utc.with_ymd_and_hms(2026, 11, 30, 0, 0, 0).unwrap();
    let claims = JwtTokens::new("test-instance-secret")?.verify(&token, now)?;
    assert!(matches!(claims.kind, AgentType::Backend));
    assert_eq!(claims.domain.as_deref(), Some("pepeunit.example"));

    let result = JwtTokens::new("another-instance-secret")?.verify(&token, now);
    assert!(matches!(result, Err(fault) if fault.code == ErrorCode::AccessTokenInvalid));
    Ok(())
}
