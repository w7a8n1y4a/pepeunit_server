use super::*;

async fn icon_batches_return_only_requested_images_and_omit_missing_rows() -> Result<()> {
    let database = TestDatabase::new().await?;
    let first = database.register(&TestDatabase::key()?).await?.icon_uuid;
    let second = database.register(&TestDatabase::key()?).await?.icon_uuid;
    let missing = Uuid::new_v4();
    let read = ReadIcon(database.store.clone());
    let batch = ReadIcons(database.store);
    let rows = batch.execute(&[second, first, missing, second]).await?;
    assert_eq!(rows.len(), 2);
    let icons: BTreeMap<_, _> = rows.into_iter().collect();
    for uuid in [first, second] {
        let expected = read.execute(uuid).await?;
        assert_eq!(icons[&uuid].png, expected.png);
        assert_eq!(icons[&uuid].image_hash, expected.image_hash);
    }
    assert!(matches!(
        read.execute(missing).await,
        Err(ApplicationError::Fault(error)) if error.code == ErrorCode::IconNotFound
    ));
    Ok(())
}

async fn registration_quota_serializes_writes_and_owner_assignment_is_atomic() -> Result<()> {
    let database = TestDatabase::new().await?;
    let previous = database.register(&TestDatabase::key()?).await?;
    let assign = AssignInstanceOwner(database.store.clone());
    assert_eq!(assign.execute(previous.uuid).await?.role, UserRole::Owner);
    let failure = assign.execute(Uuid::new_v4()).await;
    assert!(
        matches!(failure, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UserNotFound)
    );
    assert_eq!(database.store.owner_uuid().await?, Some(previous.uuid));

    sqlx::query("UPDATE instance_settings SET pu_instance_user_max_count = 2")
        .execute(&database.sql)
        .await?;
    let first = TestDatabase::key()?;
    let second = TestDatabase::key()?;
    let (first, second) = tokio::join!(database.register(&first), database.register(&second));
    let (replacement, rejected) = match (first, second) {
        (Ok(account), Err(error)) | (Err(error), Ok(account)) => (account, error),
        _ => anyhow::bail!("Expected one registration at the persisted quota"),
    };
    assert!(
        matches!(rejected, ApplicationError::Fault(error) if error.code == ErrorCode::UserCountLimit)
    );
    assign.execute(replacement.uuid).await?;
    assert_eq!(database.store.owner_uuid().await?, Some(replacement.uuid));
    let previous_role: String = sqlx::query_scalar("SELECT role FROM users WHERE uuid = $1")
        .bind(previous.uuid)
        .fetch_one(&database.sql)
        .await?;
    assert_eq!(previous_role, UserRole::User.as_wire());
    Ok(())
}

struct NoAccountMenu;

impl RefreshAccountMenu for NoAccountMenu {
    fn schedule_refresh(&self, _: &UserProfile) {}
}

async fn account_access_protects_the_instance_owner() -> Result<()> {
    let database = TestDatabase::new().await?;
    let owner = database.register(&TestDatabase::key()?).await?;
    let admin = database.register(&TestDatabase::key()?).await?;
    let assign = AssignInstanceOwner(database.store.clone());
    assign.execute(owner.uuid).await?;
    let owner_agent = Agent::User(UserAgent {
        uuid: owner.uuid,
        role: UserRole::Owner,
    });
    let admin_agent = Agent::User(UserAgent {
        uuid: admin.uuid,
        role: UserRole::Admin,
    });
    let access = ChangeAccountAccess {
        store: database.store.clone(),
        menu: NoAccountMenu,
    };
    access
        .execute(&owner_agent, admin.uuid, AccessChange::GrantAdmin)
        .await?;
    for (actor, change) in [
        (&owner_agent, AccessChange::GrantAdmin),
        (&owner_agent, AccessChange::RevokeAdmin),
        (&owner_agent, AccessChange::Block),
        (&admin_agent, AccessChange::Block),
    ] {
        let result = access.execute(actor, owner.uuid, change).await;
        assert!(matches!(result, Err(ApplicationError::Fault(error))
            if error.code == ErrorCode::AccessRoleNotAllowed));
        assert!(
            database
                .store
                .set_access(owner.uuid, change)
                .await?
                .is_none()
        );
    }
    assert_eq!(database.store.owner_uuid().await?, Some(owner.uuid));

    let blocked = access
        .execute(&owner_agent, admin.uuid, AccessChange::Block)
        .await?;
    assert!(matches!(blocked.status, UserStatus::Blocked));
    assert!(assign.execute(admin.uuid).await.is_err());
    assert_eq!(database.store.owner_uuid().await?, Some(owner.uuid));
    access
        .execute(&owner_agent, admin.uuid, AccessChange::Unblock)
        .await?;
    sqlx::query("UPDATE users SET status = $1 WHERE uuid = $2")
        .bind(UserStatus::Blocked.as_wire())
        .bind(owner.uuid)
        .execute(&database.sql)
        .await?;
    let recovered = access
        .execute(&admin_agent, owner.uuid, AccessChange::Unblock)
        .await?;
    assert!(matches!(recovered.status, UserStatus::Active));
    assert_eq!(recovered.role, UserRole::Owner);
    Ok(())
}

async fn auth_challenges_and_telegram_codes_are_consumed_once() -> Result<()> {
    let database = TestDatabase::new().await?;
    let key = TestDatabase::key()?;
    let profile = database.register(&key).await?;
    let agent = Agent::User(UserAgent {
        uuid: profile.uuid,
        role: profile.role,
    });
    let pending = RedisChallenges::new(&database.redis)?;
    let tokens = JwtTokens::new(TestDatabase::SECRET)?;
    let issue_challenge = IssueLoginChallenge {
        accounts: database.store.clone(),
        tokens: tokens.clone(),
        pending: pending.clone(),
        domain: TestDatabase::DOMAIN.into(),
    };
    let challenge = issue_challenge
        .execute(&Agent::Bot, &profile.hash_public_key)
        .await?;
    let signature = STANDARD
        .encode(Signer::new_without_digest(&key)?.sign_oneshot_to_vec(challenge.as_bytes())?);
    let authentication = AuthenticateUser {
        accounts: database.store.clone(),
        tokens: tokens.clone(),
        pending,
        signature: Mldsa87,
        domain: TestDatabase::DOMAIN.into(),
    };
    let default_lifetime: i32 =
        sqlx::query_scalar("SELECT pu_instance_user_auth_token_expiration FROM instance_settings")
            .fetch_one(&database.sql)
            .await?;
    assert_eq!(default_lifetime, MAX_USER_SESSION_SECONDS);
    sqlx::query("UPDATE instance_settings SET pu_instance_user_auth_token_expiration = 2678400")
        .execute(&database.sql)
        .await?;
    let earliest = Utc::now() + TimeDelta::seconds(i64::from(MAX_USER_SESSION_SECONDS) - 1);
    let (first, second) = tokio::join!(
        authentication.execute(&Agent::Bot, &challenge, &signature),
        authentication.execute(&Agent::Bot, &challenge, &signature),
    );
    let (issued, rejected) = match (first, second) {
        (Ok(token), Err(error)) | (Err(error), Ok(token)) => (token, error),
        _ => anyhow::bail!("Expected just one valid login"),
    };
    assert!(
        matches!(rejected, ApplicationError::Fault(error) if error.code == ErrorCode::AccessChallengeUsedOrExpired)
    );
    assert!(tokens.verify(&issued, earliest).is_ok());
    let latest = Utc::now() + TimeDelta::seconds(i64::from(MAX_USER_SESSION_SECONDS));
    assert!(matches!(tokens.verify(&issued, latest), Err(error)
        if error.code == ErrorCode::AccessTokenExpired));

    let challenge = issue_challenge
        .execute(&Agent::Bot, &profile.hash_public_key)
        .await?;
    let signature = STANDARD
        .encode(Signer::new_without_digest(&key)?.sign_oneshot_to_vec(challenge.as_bytes())?);
    database
        .store
        .set_access(profile.uuid, AccessChange::Block)
        .await?;
    let rejected = authentication
        .execute(&Agent::Bot, &challenge, &signature)
        .await;
    assert!(matches!(rejected, Err(ApplicationError::Fault(error))
        if error.code == ErrorCode::AccessAgentBlockedOrNotFound));
    database
        .store
        .set_access(profile.uuid, AccessChange::Unblock)
        .await?;

    sqlx::query("UPDATE instance_settings SET pu_ff_telegram_bot_enable = true, pu_telegram_bot_link = 'https://t.me/test_bot'")
        .execute(&database.sql).await?;
    let codes = RedisTelegramLinks::new(&database.redis)?;
    let verification = OfferTelegramVerification {
        runtime: database.store.clone(),
        codes: codes.clone(),
    }
    .execute(&agent)
    .await?;
    let verify = VerifyTelegramAccount {
        accounts: database.store.clone(),
        codes,
    };
    let verified = verify.execute("12345678", &verification.code).await?;
    assert_eq!(verified.telegram_chat_id.as_deref(), Some("12345678"));
    let repeated = verify.execute("12345679", &verification.code).await;
    assert!(
        matches!(repeated, Err(ApplicationError::Fault(error)) if error.code == ErrorCode::UserVerificationCodeNotFound)
    );
    assert_eq!(
        database
            .store
            .account_by_chat("12345678")
            .await?
            .context("Missing linked account")?
            .uuid,
        profile.uuid
    );
    Ok(())
}

cases! {
    async icon_batches_return_only_requested_images_and_omit_missing_rows,
    async registration_quota_serializes_writes_and_owner_assignment_is_atomic,
    async account_access_protects_the_instance_owner,
    async auth_challenges_and_telegram_codes_are_consumed_once,
}
