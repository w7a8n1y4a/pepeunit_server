use std::sync::{Arc, Mutex};

use crate::entities::devices::{
    compatibility::{CompatibilityIssue, LinkCompatibility},
    payload::Declaration,
    routing::UnitConversions,
    topics::{Direction, MqttAction},
};

use crate::entities::instances::monitoring::TrafficPeriod;
use crate::entities::language::Language;
use crate::entities::operations::integration_tests::IntegrationTestsStats;
use crate::entities::{
    identity::{Agent, AgentType, UserAgent, UserRole, UserStatus, accounts::UserProfile},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::security::{
    jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, text_cipher::AesGcmTextCipher,
};
use crate::interface_adapters::{
    inbound::http::manifests::ManifestReadme,
    outbound::documents::unit_manifest::UnitManifestRepository,
};
use crate::use_cases::{
    devices::{
        access::{AuthorizeMqttTopic, MqttTopicAccess, MqttTopics, TopicOwner},
        environment::FirmwareCredentials,
        manifest::ManifestDocuments,
        unit::{UnitOwners, check_device_ownership},
    },
    errors::ApplicationError,
    identity::authorization::Authorization,
    identity::login::{Challenge, LoginTokens},
    identity::{AccountStatus, AgentAccounts, AgentTokens, ResolveAgent},
    operations::api_e2e_launch::{ApiE2eScheduler, ScheduleApiE2eTests},
    pagination::{PageRequest, Paged},
    repositories::RepositoryCredentialVault,
};
use anyhow::{Context, Result};
use chrono::{TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

fn profile_preferences_match_the_public_schema() -> Result<()> {
    let schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../interface_adapters/inbound/http/openapi-v1.json"
    ))?;
    let types = &schema["components"]["schemas"];
    assert_eq!(types["UserLanguage"]["enum"], json!(UserProfile::LANGUAGES));
    assert_eq!(
        types["UserTimeZone"]["enum"],
        json!(UserProfile::TIME_ZONES.to_vec())
    );
    Ok(())
}

fn openapi_operations_have_unique_ids_valid_references_and_active_tags() -> Result<()> {
    use serde_json::Value;
    use std::collections::BTreeSet;

    fn references(schema: &Value, node: &Value) {
        if let Some(target) = node["$ref"].as_str() {
            assert!(
                target
                    .strip_prefix('#')
                    .and_then(|path| schema.pointer(path))
                    .is_some(),
                "{target}"
            );
        }
        match node {
            Value::Array(values) => values.iter().for_each(|child| references(schema, child)),
            Value::Object(entries) => entries.values().for_each(|child| references(schema, child)),
            _ => {}
        }
    }

    let schema: Value = serde_json::from_str(include_str!(
        "../../interface_adapters/inbound/http/openapi-v1.json"
    ))?;
    references(&schema, &schema);
    let mut tags = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for (path, operations) in schema["paths"].as_object().unwrap() {
        for (verb, operation) in operations.as_object().unwrap() {
            let id = operation["operationId"]
                .as_str()
                .context("Missing operation ID")?;
            assert!(ids.insert(id), "{id}");
            if !matches!(
                (verb.as_str(), path.as_str()),
                ("get", "/api/v1/metrics")
                    | (
                        "post",
                        "/api/v1/auth/challenge" | "/api/v1/auth/token" | "/api/v1/users"
                    )
            ) {
                assert!(
                    operation["security"]
                        .as_array()
                        .is_some_and(|requirements| !requirements.is_empty()),
                    "{id}"
                );
            }
            for tag in operation["tags"].as_array().unwrap() {
                tags.insert(tag.as_str().unwrap());
            }
        }
    }
    let declared = schema["tags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tag| tag["name"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(tags, declared);
    assert!(!tags.contains("Permissions"));
    Ok(())
}

fn instance_openapi_requires_an_account_and_includes_the_icon() -> Result<()> {
    let schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../interface_adapters/inbound/http/openapi-v1.json"
    ))?;
    let paths = &schema["paths"];
    assert!(paths.get("/api/v1").is_none());
    for path in [
        "/api/v1/instance",
        "/api/v1/error-codes",
        "/api/v1/icons",
        "/api/v1/icons/{uuid}",
    ] {
        let read = &paths[path]["get"];
        assert_eq!(read["security"], json!([{"APIKeyHeader": []}]), "{path}");
        assert!(read["responses"]["403"].is_object(), "{path}");
    }
    let batch = &paths["/api/v1/icons"]["get"];
    let query = &batch["parameters"][0];
    assert_eq!(query["name"], "uuids");
    assert_eq!(query["explode"], true);
    assert_eq!(query["schema"]["minItems"], 1);
    assert_eq!(query["schema"]["maxItems"], 50);
    let instance = &schema["components"]["schemas"]["CurrentInstanceSchemaV1"];
    let fields = &instance["properties"];
    let required = instance["required"]
        .as_array()
        .context("Required instance fields")?;
    for key in ["name", "description", "telegram_bot"] {
        assert!(fields.get(key).is_none());
        assert!(!required.iter().any(|field| field == key));
    }
    for key in [
        "image_bin",
        "icon_uuid",
        "settings",
        "state",
        "metrics",
        "contacts",
    ] {
        assert!(fields.get(key).is_some());
        assert!(required.iter().any(|field| field == key));
    }
    assert_eq!(fields["image_bin"]["type"], "string");
    assert_eq!(fields["image_bin"]["contentEncoding"], "base64");
    assert_eq!(fields["image_bin"]["contentMediaType"], "image/png");
    Ok(())
}

async fn icon_batches_fetch_only_cache_misses_in_one_call() -> Result<()> {
    use crate::entities::identity::icons::IconContent;
    use crate::interface_adapters::inbound::http::icons::IconCache;
    use crate::use_cases::identity::icons::{IconStore, ReadIcon, ReadIcons};
    use base64::{Engine, engine::general_purpose::STANDARD};

    #[derive(Clone, Default)]
    struct Store(Arc<Mutex<Vec<Vec<Uuid>>>>);
    impl IconStore for Store {
        async fn icon_contents(&self, uuids: &[Uuid]) -> Result<Vec<(Uuid, IconContent)>> {
            self.0.lock().unwrap().push(uuids.to_vec());
            Ok(uuids
                .iter()
                .map(|&uuid| {
                    (
                        uuid,
                        IconContent {
                            png: uuid.as_bytes().to_vec(),
                            image_hash: uuid.simple().to_string(),
                        },
                    )
                })
                .collect())
        }
    }

    let cache = IconCache::new();
    let store = Store::default();
    let one = ReadIcon(store.clone());
    let many = ReadIcons(store.clone());
    let [first, second, third] = [1, 2, 3].map(Uuid::from_u128);
    cache.read(&one, first).await?;
    for _ in 0..2 {
        let response = cache.batch(&many, [first, second, third].into()).await?;
        let value = serde_json::to_value(response)?;
        for uuid in [first, second, third] {
            assert_eq!(
                value["icons"][uuid.to_string()],
                STANDARD.encode(uuid.as_bytes())
            );
        }
    }
    let (etag, png) = cache.read(&one, second).await?;
    assert_eq!(etag.to_str()?, format!("\"{}\"", second.simple()));
    assert_eq!(png.as_ref(), second.as_bytes());
    assert!(many.execute(&[first; 51]).await.is_err());
    assert_eq!(*store.0.lock().unwrap(), [vec![first], vec![second, third]]);
    Ok(())
}

fn tagged_manifest_preserves_markdown_documentation() -> Result<()> {
    let manifest = UnitManifestRepository::new()?
        .read_tagged(include_bytes!("../api_e2e/data/unit_manifest/unit.yml"))?;
    assert_eq!(
        manifest.docs().installation.as_deref(),
        Some("Connect the external probe to the GPIO selected by PROBE_PIN."),
    );
    assert_eq!(
        manifest.docs().algorithm.as_deref(),
        Some("Sample the probe and publish the temperature in degrees Celsius.\n"),
    );
    assert!(manifest.docs().schema.is_none());
    Ok(())
}

async fn readme_uses_compact_tables_and_command_names() -> Result<()> {
    let manifest = br#"
contract_version: v1
search: {type: actor, name: test-readme, platforms: [linux], description: Table fixture.}
docs:
  video: {link: https://example.com/demo, preview: https://example.com/preview.png}
  schema: {link: https://example.com/wiring.png}
  images: {Custom view: https://example.com/side.png}
  models: {Motor: https://example.com/motor.stl}
  algorithm: Run the **algorithm**.
  installation: Follow the installation guide.
env:
  POSITION:
    type: string
    max_length: 31
    default: 'A|`B`'
    description: |
      Pick **A | B**.
      See [notes](https://example.com).
  OPTIONAL_TEXT: {type: string, max_length: 32, nullable: true, default: null}
  PASSWORD: {type: string, max_length: 32, secret: true, default: private_default}
  SETTINGS:
    type: object
    extra: false
    fields:
      token: {type: string, max_length: 32, secret: true}
    default: {token: nested_private_default}
input:
  motor:
    type: object
    qos: 1
    fields:
      action: {type: string, enum: [firmware_wire_value]}
    description: Set the motor.
    examples: {Stop motor: {action: firmware_wire_value}}
output:
  status: {type: bool, description: Return the current status.}
"#;
    let documentation = Arc::new(UnitManifestRepository::new()?)
        .read_documentation(manifest.to_vec())
        .await??;
    let readme = ManifestReadme::render(&documentation, Language::En);
    for part in [
        "Parameter | Implementation",
        "## Video\n\n[![Video](https://example.com/preview.png)](https://example.com/demo)",
        "## Models\n\n1. [Motor](https://example.com/motor.stl)",
        "## Schema",
        "https://example.com/wiring.png",
        "## Work algorithm\n\nRun the **algorithm**.",
        "## Installation\n\nFollow the installation guide.",
        "## Environment\n\n| Name | Type | Default | Description |",
        r#"| `POSITION` | `string` | `` "A\|`B`" `` | Pick **A \| B**. See [notes](https://example.com). |"#,
        "| `OPTIONAL_TEXT` | `string` | `null` |  |",
        "| `PASSWORD` | `string` | — |  |",
        "| `SETTINGS` | `object` | — |  |",
        "## Input\n\n| Topic | Type | QoS | Description |",
        "| `motor` | `object` | `1` | Set the motor. |",
        "### Commands\n\n- `motor` · `Stop motor`",
        "## Output\n\n| Topic | Type | QoS | Description |",
        "| `status` | `bool` | `0` | Return the current status. |",
        "| `state` | `object` | `0` | Report the program version and system state. |",
    ] {
        assert!(readme.contains(part), "Missing {part} in README: {readme}");
    }
    let russian = ManifestReadme::render(&documentation, Language::Ru);
    for part in [
        "# test-readme\n\nTable fixture.",
        "Параметр | Значение\n-- | --\nТип | actor\nПлатформы | linux\nВерсия контракта | v1",
        "## Видео\n\n[![Видео](https://example.com/preview.png)](https://example.com/demo)",
        "## Схема",
        "## Custom view",
        "## Модели\n\n1. [Motor](https://example.com/motor.stl)",
        "## Алгоритм работы\n\nRun the **algorithm**.",
        "## Установка\n\nFollow the installation guide.",
        "## Переменные окружения\n\n| Имя | Тип | По умолчанию | Описание |",
        "## Входы\n\n| Топик | Тип | QoS | Описание |",
        "### Команды\n\n- `motor` · `Stop motor`",
        "## Выходы\n\n| Топик | Тип | QoS | Описание |",
    ] {
        assert!(russian.contains(part), "Missing {part} in Russian README");
    }
    let data_rows = |text: &str| {
        text.lines()
            .filter(|line| line.starts_with("| `"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(data_rows(&readme), data_rows(&russian));
    for absent in [
        "```json",
        "private_default",
        "nested_private_default",
        "firmware_wire_value",
    ] {
        assert!(
            !readme.contains(absent) && !russian.contains(absent),
            "Unexpected {absent} in README"
        );
    }
    Ok(())
}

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
    async fn schedule(
        &self,
        owner: Uuid,
    ) -> Result<Uuid, crate::use_cases::errors::ApplicationError> {
        self.users.lock().unwrap().push(owner);
        Ok(self.id)
    }
}

struct AgentDirectory {
    active_user: Uuid,
    blocked_user: Uuid,
    unit: Uuid,
}

impl AgentAccounts for AgentDirectory {
    async fn user_status(&self, id: Uuid) -> Result<Option<AccountStatus>> {
        Ok(if id == self.active_user {
            Some(AccountStatus {
                language: Default::default(),
                role: UserRole::Admin,
                status: UserStatus::Active,
            })
        } else if id == self.blocked_user {
            Some(AccountStatus {
                language: Default::default(),
                role: UserRole::User,
                status: UserStatus::Blocked,
            })
        } else {
            None
        })
    }

    async fn unit_exists(&self, id: Uuid) -> Result<bool> {
        Ok(id == self.unit)
    }
}

async fn signed_sessions_use_the_current_account_and_expiration() -> Result<()> {
    let tokens = JwtTokens::new("session-test-key")?;
    let active_user = Uuid::new_v4();
    let blocked_user = Uuid::new_v4();
    let unit = Uuid::new_v4();
    let resolver = ResolveAgent {
        tokens: tokens.clone(),
        accounts: AgentDirectory {
            active_user,
            blocked_user,
            unit,
        },
    };
    let now = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).single().unwrap();
    let expiry = now.timestamp() + 60;
    let user = tokens.issue_session(active_user, expiry)?;
    let session = resolver.execute(Some(&user), now).await?;
    assert!(
        matches!(session.agent, Agent::User(user) if user.uuid == active_user && user.role == UserRole::Admin)
    );
    assert!(session.expires_at.is_some());
    let device = tokens.unit_token(unit)?;
    assert!(
        matches!(resolver.execute(Some(&device), now).await?.agent, Agent::Unit(id) if id == unit)
    );
    for token in [None, Some("")] {
        assert!(matches!(
            resolver.execute(token, now).await?.agent,
            Agent::Bot
        ));
    }

    for (token, code) in [
        (
            tokens.issue_session(active_user, now.timestamp())?,
            ErrorCode::AccessTokenExpired,
        ),
        (
            tokens.issue_session(blocked_user, expiry)?,
            ErrorCode::AccessAgentBlockedOrNotFound,
        ),
        (
            tokens.issue_session(Uuid::new_v4(), expiry)?,
            ErrorCode::AccessUserNotFound,
        ),
        (
            tokens.unit_token(Uuid::new_v4())?,
            ErrorCode::AccessUnitNotFound,
        ),
        ("malformed-token".to_owned(), ErrorCode::AccessTokenInvalid),
    ] {
        assert!(matches!(resolver.execute(Some(&token), now).await,
            Err(ApplicationError::Fault(error)) if error.code == code));
    }
    Ok(())
}

fn user_role_requirements_distinguish_all_agents_and_roles() {
    let uuid = Uuid::new_v4();
    let roles = [UserRole::User, UserRole::Admin, UserRole::Owner];
    for (role, allowed) in roles.into_iter().zip([
        [true, false, false],
        [true, true, false],
        [true, true, true],
    ]) {
        let agent = Agent::User(UserAgent { uuid, role });
        for (minimum, allowed) in roles.into_iter().zip(allowed) {
            let result = Authorization(&agent).user(minimum);
            if allowed {
                assert!(matches!(result, Ok(user) if user.uuid == uuid && user.role == role));
            } else {
                assert!(
                    matches!(result, Err(error) if error.code == ErrorCode::AccessRoleNotAllowed)
                );
            }
        }
    }
    for agent in [
        Agent::Bot,
        Agent::Unit(uuid),
        Agent::Backend("instance".into()),
    ] {
        for required in roles {
            assert!(matches!(Authorization(&agent).user(required),
                Err(error) if error.code == ErrorCode::AccessAgentTypeNotAllowed));
        }
        assert!(Authorization(&agent).require(&[agent.kind()]).is_ok());
        assert!(matches!(Authorization(&agent).require(&[AgentType::User]),
            Err(error) if error.code == ErrorCode::AccessAgentTypeNotAllowed));
    }
}

fn owner_and_admin_roles_do_not_confer_resource_ownership() {
    let creator = Uuid::new_v4();
    let other = Uuid::new_v4();
    for role in [UserRole::User, UserRole::Admin, UserRole::Owner] {
        assert!(
            Authorization(&Agent::User(UserAgent {
                uuid: creator,
                role
            }))
            .check_creator(Some(creator), "Unit")
            .is_ok()
        );
        let agent = Agent::User(UserAgent { uuid: other, role });
        for owner in [Some(creator), None] {
            assert!(matches!(Authorization(&agent).check_creator(owner, "Unit"),
                Err(error) if error.code == ErrorCode::AccessNotCreator));
        }
    }
}

async fn unit_and_io_values_require_the_creator_or_the_device() -> Result<()> {
    struct Directory;
    impl UnitOwners for Directory {
        async fn unit_owner(&self, _: Uuid) -> Result<Option<Uuid>> {
            Ok(None)
        }
        async fn unit_name(&self, _: Uuid) -> Result<Option<String>> {
            Ok(None)
        }
    }
    let creator = Uuid::new_v4();
    let unit = Uuid::new_v4();
    let account = |uuid, role| Agent::User(UserAgent { uuid, role });
    for entity in ["Unit", "UnitIO"] {
        for viewer in [account(creator, UserRole::User), Agent::Unit(unit)] {
            check_device_ownership(&Directory, &viewer, entity, creator, unit).await?;
        }
        for viewer in [
            Agent::Bot,
            Agent::Unit(Uuid::new_v4()),
            account(Uuid::new_v4(), UserRole::Admin),
            account(Uuid::new_v4(), UserRole::Owner),
        ] {
            assert!(
                check_device_ownership(&Directory, &viewer, entity, creator, unit)
                    .await
                    .is_err()
            );
        }
    }
    Ok(())
}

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

fn nested_link_contracts_identify_the_incompatible_field() -> Result<()> {
    let input = |field| json!({"type": "object", "extra": false, "fields": {"reading": field}});
    let comparison = [
        (
            input(json!({"type": "int", "nullable": true})),
            input(json!({"type": "int"})),
            Some(("nullable", vec!["reading"])),
        ),
        (
            input(json!({"type": "float", "unit": "s"})),
            input(json!({"type": "float", "unit": "K"})),
            Some(("unit", vec!["reading"])),
        ),
        (
            input(json!({"type": "array", "items": {"type": "int"}})),
            input(json!({"type": "array", "max_items": 3, "items": {"type": "int"}})),
            Some(("length", vec!["reading", "max_items"])),
        ),
        (
            input(json!({"type": "array", "items": {"type": "string"}})),
            input(json!({"type": "array", "items": {"type": "int"}})),
            Some(("type", vec!["reading", "items"])),
        ),
        (
            input(json!({"type": "int", "optional": true})),
            input(json!({"type": "int"})),
            Some(("required_field", vec!["reading"])),
        ),
        (
            json!({"type": "object", "extra": true, "fields": {}}),
            json!({"type": "object", "extra": false, "fields": {}}),
            Some(("extra_field", vec!["extra"])),
        ),
        (
            json!({"type": "object", "routing": "selected-link", "fields": {
                "input_uuid": {"type": "string"},
                "data": {"type": "int", "min": 0, "max": 10}
            }}),
            json!({"type": "int", "min": 1}),
            Some(("range", vec!["data"])),
        ),
        (
            json!({"type": "object", "variants": {"set": {"value": {"type": "int"}}}}),
            json!({"type": "object", "variants": {"reset": {}}}),
            Some(("variant", vec!["variants", "set"])),
        ),
        (
            input(json!({"type": "int", "min": 1, "max": 3})),
            input(json!({"type": "int", "min": 0, "max": 3})),
            None,
        ),
    ];
    let units = UnitConversions::new([]);
    for (mut output, mut input, failure) in comparison {
        output["codec"] = json!("json");
        input["codec"] = json!("json");
        let output: Declaration = serde_json::from_value(output)?;
        let input: Declaration = serde_json::from_value(input)?;
        let result = LinkCompatibility::compare(&output, &input, &units);
        assert_eq!(result.compatible, failure.is_none());
        assert!(!result.depends_on_value);
        let (issue, path) = failure.map_or((None, vec![]), |(issue, path)| (Some(issue), path));
        assert_eq!(result.issue.map(CompatibilityIssue::as_wire), issue);
        assert_eq!(result.path, path);
    }
    Ok(())
}

struct MqttDirectory {
    accounts: AgentDirectory,
    topics: [(Uuid, Uuid, Direction); 3],
}

impl AgentAccounts for MqttDirectory {
    async fn user_status(&self, id: Uuid) -> Result<Option<AccountStatus>> {
        self.accounts.user_status(id).await
    }

    async fn unit_exists(&self, id: Uuid) -> Result<bool> {
        self.accounts.unit_exists(id).await
    }
}

impl MqttTopics for MqttDirectory {
    async fn topic_access(&self, uuid: Uuid, unit: Option<Uuid>) -> Result<MqttTopicAccess> {
        let owner = self.topics.iter().find_map(|&(id, unit_uuid, direction)| {
            (id == uuid).then_some(TopicOwner {
                unit_uuid,
                direction,
            })
        });
        Ok(MqttTopicAccess {
            unit_exists: unit.is_none_or(|uuid| uuid == self.accounts.unit),
            owner,
        })
    }
}

async fn mqtt_permissions_bind_tokens_to_the_instance_unit_direction_and_action() -> Result<()> {
    let tokens = JwtTokens::new("mqtt-authorization-test-key")?;
    let unit = Uuid::new_v4();
    let user = Uuid::new_v4();
    let input = Uuid::from_u128(0xabc);
    let output = Uuid::new_v4();
    let foreign = Uuid::new_v4();
    let topics = || MqttDirectory {
        accounts: AgentDirectory {
            active_user: user,
            blocked_user: Uuid::new_v4(),
            unit,
        },
        topics: [
            (input, unit, Direction::Input),
            (output, unit, Direction::Output),
            (foreign, Uuid::nil(), Direction::Input),
        ],
    };
    let check = AuthorizeMqttTopic {
        identity: ResolveAgent {
            tokens: tokens.clone(),
            accounts: topics(),
        },
        topics: topics(),
        domain: "instance".into(),
    };
    let at = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).single().unwrap();
    let expires = at.timestamp() + 60;
    let unit_token = tokens.unit_token(unit)?;
    let user_token = tokens.issue_session(user, expires)?;
    let backend = tokens.issue_backend("instance")?;
    let backend_session = tokens.issue_backend_session("instance", expires)?;
    let wrong_backend = tokens.issue_backend("other")?;
    let removed_unit = tokens.unit_token(Uuid::nil())?;
    for (token, expiration) in [
        (&unit_token, None),
        (&backend, None),
        (&backend_session, Some(expires)),
    ] {
        assert_eq!(check.connect(token, at).await?.expires_at, expiration);
    }
    for token in [&user_token, &wrong_backend, &removed_unit] {
        assert!(matches!(
            check.connect(token, at).await,
            Err(ApplicationError::Fault(_))
        ));
    }
    let domain = |id| format!("instance/{id}");
    for (token, topic, action, cacheable) in [
        (&unit_token, domain(input), MqttAction::Subscribe, true),
        (&unit_token, domain(output), MqttAction::Publish, true),
        (&backend, domain(input), MqttAction::Publish, true),
        (&backend, "instance/+".into(), MqttAction::Subscribe, true),
        (
            &backend_session,
            "instance/+".into(),
            MqttAction::Subscribe,
            false,
        ),
    ] {
        assert_eq!(
            check
                .execute(token, &topic, action, at)
                .await?
                .expires_at
                .is_none(),
            cacheable
        );
    }
    for (token, topic, action, code) in [
        (
            &unit_token,
            domain(input),
            MqttAction::Publish,
            ErrorCode::AccessTopicDestinationInvalid,
        ),
        (
            &unit_token,
            domain(output),
            MqttAction::Subscribe,
            ErrorCode::AccessTopicDestinationInvalid,
        ),
        (
            &unit_token,
            domain(foreign),
            MqttAction::Subscribe,
            ErrorCode::AccessDockedUnitOnly,
        ),
        (
            &unit_token,
            domain(Uuid::nil()),
            MqttAction::Subscribe,
            ErrorCode::UnitIoNotFound,
        ),
        (
            &removed_unit,
            domain(foreign),
            MqttAction::Subscribe,
            ErrorCode::AccessUnitNotFound,
        ),
        (
            &removed_unit,
            "other/".into(),
            MqttAction::Subscribe,
            ErrorCode::AccessUnitNotFound,
        ),
        (
            &unit_token,
            format!("other/{input}"),
            MqttAction::Subscribe,
            ErrorCode::MqttTopicDomain,
        ),
        (
            &unit_token,
            "instance/".into(),
            MqttAction::Subscribe,
            ErrorCode::MqttTopicStruct,
        ),
        (
            &unit_token,
            format!("instance/{input}/extra"),
            MqttAction::Subscribe,
            ErrorCode::MqttTopicStruct,
        ),
        (
            &unit_token,
            format!("instance/{}", input.to_string().to_uppercase()),
            MqttAction::Subscribe,
            ErrorCode::MqttTopicStruct,
        ),
        (
            &unit_token,
            "instance/+".into(),
            MqttAction::Subscribe,
            ErrorCode::UnitIoUuidInvalid,
        ),
        (
            &backend,
            domain(output),
            MqttAction::Subscribe,
            ErrorCode::AccessTopicDestinationInvalid,
        ),
        (
            &backend,
            domain(output),
            MqttAction::Publish,
            ErrorCode::AccessTopicDestinationInvalid,
        ),
        (
            &wrong_backend,
            "instance/+".into(),
            MqttAction::Subscribe,
            ErrorCode::MqttTopicDomain,
        ),
        (
            &user_token,
            domain(input),
            MqttAction::Subscribe,
            ErrorCode::AccessAgentTypeNotAllowed,
        ),
    ] {
        let rejected = check.execute(token, &topic, action, at).await;
        assert!(
            matches!(rejected, Err(ApplicationError::Fault(ref error)) if error.code == code),
            "Wrong decision for {topic}"
        );
    }
    Ok(())
}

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

fn reads_aes_gcm_credentials_in_insertion_order() -> Result<()> {
    let cipher = AesGcmTextCipher::new("AAECAwQFBgcICQoLDA0ODw==")?;
    let vault = EncryptedRepositoryVault::new(Some(cipher));
    assert!(vault.open(None)?.first_valid().is_none());
    assert!(vault.open(Some("")).is_err());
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

fn reports_invalid_pagination_parameters() -> Result<()> {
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
    assert!(claims.expires_at.is_some());
    assert_eq!(claims.uuid, Some(challenge.uuid));
    Ok(())
}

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

unit_cases! {
    sync profile_preferences_match_the_public_schema,
    sync openapi_operations_have_unique_ids_valid_references_and_active_tags,
    sync instance_openapi_requires_an_account_and_includes_the_icon,
    async icon_batches_fetch_only_cache_misses_in_one_call,
    sync tagged_manifest_preserves_markdown_documentation,
    async readme_uses_compact_tables_and_command_names,
    sync aborted_api_e2e_runs_count_only_executed_scenarios_in_pass_rate,
    async signed_sessions_use_the_current_account_and_expiration,
    sync user_role_requirements_distinguish_all_agents_and_roles,
    sync owner_and_admin_roles_do_not_confer_resource_ownership,
    async unit_and_io_values_require_the_creator_or_the_device,
    sync checks_link_compatibility_for_bounded_input_values,
    sync nested_link_contracts_identify_the_incompatible_field,
    async mqtt_permissions_bind_tokens_to_the_instance_unit_direction_and_action,
    async only_the_owner_can_schedule_an_api_e2e_run,
    sync reads_aes_gcm_credentials_in_insertion_order,
    sync network_traffic_period_clamps_to_the_last_day_of_short_months,
    sync reports_invalid_pagination_parameters,
    sync login_token_binds_the_challenge_to_its_instance_and_expiration,
    sync backend_tokens_preserve_claims_and_reject_another_signing_key,
}
