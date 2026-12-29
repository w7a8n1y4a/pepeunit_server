use super::*;

async fn link_search_filters_visible_unit_names_before_pagination() -> Result<()> {
    let db = TestDatabase::new().await?;
    let creator = db.register(&TestDatabase::key()?).await?.uuid;
    let author = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = db.local_repo(creator).await?;
    let hub = db
        .local_unit(creator, repo, "hub-one", Visibility::Private)
        .await?;
    let output = db
        .local_io(hub, "signal", Direction::Output, Visibility::Private, 0)
        .await?;
    for name in ["lamp_a", "lamp_b", "lampX"] {
        let unit = db
            .local_unit(creator, repo, name, Visibility::Private)
            .await?;
        let input = db
            .local_io(unit, "power", Direction::Input, Visibility::Private, 0)
            .await?;
        db.local_link(creator, output, input).await?;
    }
    let links = service(&db, &"a".repeat(64))?;
    let search = |s: &str| LinkFilter {
        search_string: Some(s.into()),
        external: Some(false),
        status: Some(LinkStatus::Active),
        ..Default::default()
    };
    let page = |offset| Page { offset, limit: 1 };
    let mut names = Vec::new();
    for offset in 0..=2 {
        let result = links.list(&author, search("LaMp_"), page(offset)).await?;
        assert_eq!(result.total_count, 2);
        assert_eq!(result.items.len(), usize::from(offset < 2));
        for item in result.items {
            assert_eq!(item.output_unit_name.as_deref(), Some("hub-one"));
            assert_eq!(item.output_topic_name.as_deref(), Some("signal"));
            assert_eq!(item.input_topic_name.as_deref(), Some("power"));
            names.push(item.input_unit_name.unwrap());
        }
    }
    names.sort();
    assert_eq!(names, ["lamp_a", "lamp_b"]);
    for (text, count) in [("hub", 3), ("   ", 3), ("power", 0), ("%", 0)] {
        assert_eq!(
            links
                .list(&author, search(text), page(0))
                .await?
                .total_count,
            count
        );
    }
    let outsider = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let result = links.list(&outsider, search("hub"), page(0)).await?;
    assert_eq!(result.total_count, 0);
    assert!(result.items.is_empty());
    Ok(())
}

async fn federation_proposals_validate_owners_endpoints_signatures_and_compatibility() -> Result<()>
{
    let f = fixture(false).await?;
    let a = f.source.transport.fingerprint();
    let b = f.target.transport.fingerprint();
    let payload = f.prepare().await?;
    let proposal = Proposal::parse(&payload)?;
    let wrong = Action::Propose {
        payload: payload.clone(),
        signature: signature(&f.in_key, payload.as_bytes())?,
    };
    assert_eq!(
        f.source
            .execute(&f.author, wrong)
            .await
            .unwrap_err()
            .to_string(),
        "InvalidSignature"
    );
    let mut changed = proposal.clone();
    changed.output.unit_uuid = Uuid::new_v4();
    let revoked = f.offer(&serde_json::to_string(&changed)?)?;
    assert_eq!(
        f.source
            .execute(&f.author, revoked)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerVerificationFailed"
    );
    assert!(f.source.transport.requests.lock().unwrap().is_empty());
    let request = f.request(&payload).await?;
    for (field, value, code) in [
        ("output_signature", json!("bad"), "InvalidSignature"),
        (
            "output_public_key",
            json!(STANDARD.encode(f.in_key.raw_public_key()?)),
            "OwnerVerificationFailed",
        ),
        ("input_signature", json!("bad"), "ProposalConflict"),
        ("payload", json!(format!("{payload} ")), "InvalidSignature"),
    ] {
        let mut bad = request.clone();
        bad["contract"][field] = value;
        assert_eq!(
            f.target.negotiate(a, bad).await.unwrap_err().to_string(),
            code
        );
    }
    let mut misplaced = request.clone();
    let mut wrong_input = proposal.clone();
    wrong_input.input.owner_key_hash = proposal.output.owner_key_hash.clone();
    let text = serde_json::to_string(&wrong_input)?;
    misplaced["contract"]["output_signature"] = json!(signature(&f.out_key, text.as_bytes())?);
    misplaced["contract"]["payload"] = json!(text);
    assert_eq!(
        f.target
            .negotiate(a, misplaced)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerVerificationFailed"
    );
    let mut bad_schema = request.clone();
    bad_schema["output_declaration"]["type"] = json!("string");
    assert_eq!(
        f.target
            .negotiate(a, bad_schema)
            .await
            .unwrap_err()
            .to_string(),
        "UnitYamlIncompatible"
    );
    let mut unknown = request.clone();
    let mut missing = proposal.clone();
    missing.output.owner_key_hash = "e".repeat(64);
    unknown["contract"]["payload"] = json!(serde_json::to_string(&missing)?);
    unknown["contract"]
        .as_object_mut()
        .unwrap()
        .remove("output_public_key");
    assert_eq!(
        f.target
            .negotiate(a, unknown)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerKeyRequired"
    );
    assert!(
        f.db.store
            .proposal(a, proposal.proposal_uuid)
            .await?
            .is_none()
    );
    let outsider = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let card =
        f.db.store
            .proposal(b, proposal.proposal_uuid)
            .await?
            .unwrap();
    assert!(
        f.source
            .execute(&outsider, Action::Delete(card.uuid))
            .await
            .is_err()
    );
    assert!(
        f.source
            .execute(&outsider, Action::Send(card.uuid))
            .await
            .is_err()
    );
    let listed = f
        .source
        .list(
            &outsider,
            LinkFilter::default(),
            Page {
                limit: 50,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(listed.total_count, 0);
    assert!(listed.items.is_empty());
    let (left, right) = tokio::try_join!(
        f.target.negotiate(a, request.clone()),
        f.target.negotiate(a, request.clone())
    )?;
    assert_eq!(left, right);
    let mut conflict = request;
    let alternate = format!("{payload} ");
    conflict["contract"]["payload"] = json!(alternate);
    conflict["contract"]["output_signature"] = json!(signature(&f.out_key, alternate.as_bytes())?);
    assert_eq!(
        f.target
            .negotiate(a, conflict)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalConflict"
    );
    let incoming =
        f.db.store
            .proposal(a, proposal.proposal_uuid)
            .await?
            .unwrap();
    let proof = signature(&f.in_key, payload.as_bytes())?;
    let accept = || Action::Accept {
        uuid: incoming.uuid,
        signature: proof.clone(),
    };
    assert!(f.target.execute(&outsider, accept()).await.is_err());
    assert!(f.target.execute(&f.author, accept()).await.is_err());
    let (first, second) = tokio::try_join!(
        f.target.execute(&f.recipient, accept()),
        f.target.execute(&f.recipient, accept())
    )?;
    assert_eq!(first, second);
    let contract = {
        let mut sent = f.target.transport.requests.lock().unwrap();
        assert_eq!(sent.len(), 1);
        sent.pop().unwrap()
    };
    for (field, value, code) in [
        ("proposal_uuid", json!(Uuid::new_v4()), "ProposalNotFound"),
        ("input_signature", json!("invalid"), "InvalidSignature"),
        (
            "input_public_key",
            json!(STANDARD.encode(f.out_key.raw_public_key()?)),
            "OwnerVerificationFailed",
        ),
    ] {
        let mut bad = contract.clone();
        bad[field] = value;
        assert_eq!(
            f.source.negotiate(b, bad).await.unwrap_err().to_string(),
            code
        );
    }
    assert_eq!(
        f.db.store
            .proposal(b, proposal.proposal_uuid)
            .await?
            .unwrap()
            .status,
        LinkStatus::Pending
    );
    let (first, second) = tokio::try_join!(
        f.source.negotiate(b, contract.clone()),
        f.source.negotiate(b, contract)
    )?;
    assert_eq!(first, second);
    assert_eq!(first["status"], "Active");
    let notices: i64 = sqlx::query_scalar("SELECT count(*) FROM notifications WHERE type=$1")
        .bind(ActivityNotice::FederationLink.as_wire())
        .fetch_one(&f.db.sql)
        .await?;
    assert_eq!(notices, 2);
    Ok(())
}

async fn federation_offer_timeout_preserves_pending_until_rejected_or_deleted() -> Result<()> {
    let f = fixture(false).await?;
    let payload = f.prepare().await?;
    let id = Proposal::parse(&payload)?.proposal_uuid;
    let b = f.target.transport.fingerprint();
    f.source.transport.replies.lock().unwrap().extend([
        Err("RequestTimeout"),
        Ok(json!({"status":"Active"})),
        Err("UnitYamlIncompatible"),
    ]);
    let error = f
        .source
        .execute(&f.author, f.offer(&payload)?)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "RequestTimeout");
    let link = f.db.store.proposal(b, id).await?.unwrap();
    assert_eq!(link.status, LinkStatus::Pending);
    let retry = || Action::Send(link.uuid);
    let card = f.source.execute(&f.author, retry()).await?;
    assert_eq!(card["status"], "Pending");
    assert!(card.get("input_signature").is_none());
    assert_eq!(
        f.source
            .execute(&f.author, retry())
            .await
            .unwrap_err()
            .to_string(),
        "UnitYamlIncompatible"
    );
    assert!(f.db.store.proposal(b, id).await?.is_none());
    assert_eq!(
        f.source
            .execute(&f.author, retry())
            .await
            .unwrap_err()
            .to_string(),
        "ProposalNotFound"
    );
    assert!(
        f.source
            .execute(&f.author, f.offer(&payload)?)
            .await
            .is_err()
    );
    let next = f.activate().await?;
    assert_ne!(id, next);
    Ok(())
}

async fn federation_known_owner_key_is_omitted_and_retried_only_once_per_side() -> Result<()> {
    let mut f = fixture(false).await?;
    let first = f.activate().await?;
    let a = f.source.transport.fingerprint();
    let b = f.target.transport.fingerprint();
    let (creator, repo): (Uuid, Uuid) =
        sqlx::query_as("SELECT creator_uuid,repo_uuid FROM units WHERE uuid=$1")
            .bind(f.input.unit_uuid)
            .fetch_one(&f.db.sql)
            .await?;
    f.input.unit_uuid =
        f.db.local_unit(creator, repo, "second-lamp", Visibility::Private)
            .await?;
    f.input.unit_io_uuid =
        f.db.local_io(
            f.input.unit_uuid,
            "power",
            Direction::Input,
            Visibility::Private,
            1,
        )
        .await?;
    let payload = f.prepare().await?;
    let id = Proposal::parse(&payload)?.proposal_uuid;
    assert_ne!(id, first);
    f.source
        .transport
        .replies
        .lock()
        .unwrap()
        .extend([Err("OwnerKeyRequired"), Err("OwnerKeyRequired")]);
    let failed = f
        .source
        .execute(&f.author, f.offer(&payload)?)
        .await
        .unwrap_err();
    assert_eq!(failed.to_string(), "OwnerKeyRequired");
    let mut sent = std::mem::take(&mut *f.source.transport.requests.lock().unwrap());
    assert_eq!(sent.len(), 2);
    let mut complete = sent.pop().unwrap();
    let compact = sent.pop().unwrap();
    assert_eq!(
        complete["contract"]["output_public_key"],
        STANDARD.encode(f.out_key.raw_public_key()?)
    );
    complete["contract"]
        .as_object_mut()
        .unwrap()
        .remove("output_public_key");
    assert_eq!(complete, compact);
    let pending = f.db.store.proposal(b, id).await?.unwrap();
    assert_eq!(pending.status, LinkStatus::Pending);
    f.source
        .execute(&f.author, Action::Send(pending.uuid))
        .await?;
    let manual = f.source.transport.requests.lock().unwrap().pop().unwrap();
    assert_eq!(manual, compact);
    assert_eq!(f.target.negotiate(a, manual).await?["status"], "Pending");
    let received = f.db.store.proposal(a, id).await?.unwrap();
    assert_eq!(
        received.contract.output_public_key,
        pending.contract.output_public_key
    );
    f.target
        .transport
        .replies
        .lock()
        .unwrap()
        .push_back(Err("OwnerKeyRequired"));
    f.target
        .execute(
            &f.recipient,
            Action::Accept {
                uuid: received.uuid,
                signature: signature(&f.in_key, payload.as_bytes())?,
            },
        )
        .await?;
    let mut sent = std::mem::take(&mut *f.target.transport.requests.lock().unwrap());
    assert_eq!(sent.len(), 2);
    let mut complete = sent.pop().unwrap();
    let compact = sent.pop().unwrap();
    assert_eq!(
        complete["input_public_key"],
        STANDARD.encode(f.in_key.raw_public_key()?)
    );
    complete.as_object_mut().unwrap().remove("input_public_key");
    assert_eq!(complete, compact);
    assert_eq!(f.source.negotiate(b, compact).await?["status"], "Active");
    let listed = f
        .source
        .list(
            &f.author,
            LinkFilter {
                external: Some(true),
                status: Some(LinkStatus::Active),
                unit_io_uuid: Some(f.output_uuid),
                search_string: Some("SenS".into()),
            },
            Page {
                limit: 1,
                offset: 1,
            },
        )
        .await?;
    assert_eq!(listed.total_count, 2);
    assert_eq!(listed.items.len(), 1);
    let card = serde_json::to_value(&listed.items[0])?;
    assert_eq!(card["output_unit_name"], "sensor");
    assert_eq!(card["output_topic_name"], "signal");
    assert_eq!(card.get("input_unit_name"), Some(&Value::Null));
    assert_eq!(card.get("input_topic_name"), Some(&Value::Null));
    Ok(())
}

async fn input_proposals_require_compatible_signed_endpoints_and_cannot_reopen_deleted_links()
-> Result<()> {
    let f = fixture(false).await?;
    let a = f.source.transport.fingerprint();
    let b = f.target.transport.fingerprint();
    let draft = f
        .target
        .execute(
            &f.recipient,
            Action::PrepareInput {
                input_uuid: f.input.unit_io_uuid,
                output: Proposal::parse(&f.prepare().await?)?.output,
            },
        )
        .await?;
    let payload = draft["payload"].as_str().context("missing payload")?;
    let proposal = Proposal::parse(payload)?;
    let id = proposal.proposal_uuid;
    let offer = f
        .target
        .execute(
            &f.recipient,
            Action::Propose {
                payload: payload.into(),
                signature: signature(&f.in_key, payload.as_bytes())?,
            },
        )
        .await?;
    let request = f.target.transport.requests.lock().unwrap().pop().unwrap();
    assert_eq!(request["stage"], "InputProposal");
    let mut invalid = request.clone();
    invalid["contract"]["input_signature"] = json!("invalid");
    assert!(f.source.negotiate(b, invalid).await.is_err());
    let mut invalid = request.clone();
    invalid["input_declaration"] = json!({"codec":"raw", "type":"bytes"});
    assert!(f.source.negotiate(b, invalid).await.is_err());
    assert!(f.db.store.proposal(b, id).await?.is_none());
    for _ in 0..2 {
        assert_eq!(
            f.source.negotiate(b, request.clone()).await?["status"],
            "Pending"
        );
    }
    let original = f.db.store.proposal(b, id).await?.unwrap();
    f.source
        .execute(
            &f.author,
            Action::Accept {
                uuid: original.uuid,
                signature: signature(&f.out_key, payload.as_bytes())?,
            },
        )
        .await?;
    let response = f.source.transport.requests.lock().unwrap().pop().unwrap();
    assert_eq!(response["stage"], "OutputContract");
    for (field, invalid) in [
        ("output_signature", json!("invalid")),
        ("output_declaration", Value::Null),
        ("output_declaration", json!({"codec":"raw", "type":"bytes"})),
    ] {
        let mut bad = response.clone();
        bad[field] = invalid;
        assert!(f.target.negotiate(a, bad).await.is_err());
        assert_eq!(
            f.db.store.proposal(a, id).await?.unwrap().status,
            LinkStatus::Pending
        );
    }
    let recipients: Vec<Uuid> = sqlx::query_scalar("SELECT user_uuid FROM notifications WHERE type='FederationLink' AND data->>'proposal_uuid'=$1")
        .bind(id.to_string()).fetch_all(&f.db.sql).await?;
    assert_eq!(recipients, [original.creator_uuid]);
    f.target
        .execute(
            &f.recipient,
            Action::Delete(serde_json::from_value(offer["uuid"].clone())?),
        )
        .await?;
    assert_eq!(
        f.target
            .negotiate(a, response)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalNotFound"
    );
    f.source
        .execute(&f.author, Action::Delete(original.uuid))
        .await?;
    assert!(f.source.negotiate(b, request).await.is_err());
    assert_deleted(&f.db, id, 2).await?;
    Ok(())
}

cases! {
    async input_proposals_require_compatible_signed_endpoints_and_cannot_reopen_deleted_links,
    async link_search_filters_visible_unit_names_before_pagination,
    async federation_proposals_validate_owners_endpoints_signatures_and_compatibility,
    async federation_offer_timeout_preserves_pending_until_rejected_or_deleted,
    async federation_known_owner_key_is_omitted_and_retried_only_once_per_side,
}
