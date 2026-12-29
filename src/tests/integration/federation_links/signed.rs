use super::*;

async fn signed_links(internal: bool) -> Result<()> {
    let LinkFixture {
        db,
        source,
        target,
        author,
        recipient: recipient_agent,
        out_key,
        in_key,
        output_uuid,
        input,
    } = fixture(internal).await?;
    let a = source.transport.own.clone();
    let b = target.transport.own.clone();
    let input_id = input.unit_io_uuid;
    let prepare = || Action::Prepare {
        output_uuid,
        input: input.clone(),
    };
    assert!(source.execute(&recipient_agent, prepare()).await.is_err());
    let body = source.execute(&author, prepare()).await?;
    let payload = body["payload"].as_str().context("missing payload")?;
    let proposal = Proposal::parse(payload)?;
    assert_eq!(
        proposal.input.owner_key_hash,
        Mldsa87
            .canonical_key(&STANDARD.encode(in_key.raw_public_key()?))?
            .digest
    );
    let proof = signature(&out_key, payload.as_bytes())?;
    let propose = || Action::Propose {
        payload: payload.into(),
        signature: proof.clone(),
    };
    let pending = source.execute(&author, propose()).await?;
    assert_eq!(pending["status"], "Pending");
    assert_eq!(pending["direction"], "Output");
    assert_eq!(
        pending["type"],
        if internal { "Internal" } else { "External" }
    );
    assert_eq!(source.execute(&author, propose()).await?, pending);
    assert_eq!(
        source.transport.requests.lock().unwrap().len(),
        usize::from(!internal)
    );
    let request = if internal {
        Value::Null
    } else {
        let request = source.transport.requests.lock().unwrap().pop().unwrap();
        for _ in 0..2 {
            assert_eq!(
                target.negotiate(&a, request.clone()).await?["status"],
                "Pending"
            );
        }
        request
    };
    let rows = db.store.rows().await?;
    assert!(rows.links.is_empty() && rows.external.is_empty());
    let page = target
        .list(
            &recipient_agent,
            LinkFilter {
                external: Some(!internal),
                status: Some(LinkStatus::Pending),
                unit_io_uuid: Some(input_id),
                search_string: Some(" AMp ".into()),
            },
            Page {
                offset: 0,
                limit: 10,
            },
        )
        .await?;
    assert_eq!(page.total_count, 1);
    let card = serde_json::to_value(&page.items[0])?;
    assert_eq!(card["direction"], "Input");
    assert_eq!(card["payload"], payload);
    assert_eq!(card["input_unit_name"], "lamp");
    assert_eq!(card["input_topic_name"], "power");
    assert_eq!(
        card["output_unit_name"].as_str(),
        internal.then_some("sensor")
    );
    assert_eq!(
        card["output_topic_name"].as_str(),
        internal.then_some("signal")
    );
    let matching = source
        .list(
            &author,
            LinkFilter {
                search_string: Some("lamp".into()),
                ..Default::default()
            },
            Page {
                limit: 1,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(matching.total_count, i64::from(internal));
    let uuid = serde_json::from_value(card["uuid"].clone())?;
    let accept = |signature| Action::Accept { uuid, signature };
    assert!(
        target
            .execute(&recipient_agent, accept(proof.clone()))
            .await
            .is_err()
    );
    let input_proof = signature(&in_key, payload.as_bytes())?;
    let accepted = target
        .execute(&recipient_agent, accept(input_proof.clone()))
        .await?;
    assert_eq!(accepted["status"], "Active");
    assert_eq!(
        target
            .execute(&recipient_agent, accept(input_proof))
            .await?,
        accepted
    );
    assert_eq!(
        target.transport.requests.lock().unwrap().len(),
        usize::from(!internal)
    );
    if internal {
        assert!(target.transport.requests.lock().unwrap().is_empty());
        assert_eq!(db.store.rows().await?.links.len(), 1);
    } else {
        let contract = target.transport.requests.lock().unwrap().pop().unwrap();
        for _ in 0..2 {
            assert_eq!(
                source.negotiate(&b, contract.clone()).await?["status"],
                "Active"
            );
        }
        assert_eq!(db.store.rows().await?.external.len(), 1);
        assert_eq!(
            target.negotiate(&a, request.clone()).await?["status"],
            "Active"
        );
    }
    assert_eq!(
        source.execute(&author, propose()).await?["status"],
        "Active"
    );
    assert!(source.transport.requests.lock().unwrap().is_empty());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM notifications WHERE type=$1")
        .bind(ActivityNotice::FederationLink.as_wire())
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(count, 2);
    if internal {
        target
            .execute(&recipient_agent, Action::Delete(uuid))
            .await?;
        assert!(source.execute(&author, propose()).await.is_err());
        assert_deleted(&db, proposal.proposal_uuid, 1).await?;
        let endpoints = LinkEndpoints {
            output_uuid,
            input_uuid: input_id,
        };
        assert!(db.store.find_link(endpoints).await?.is_none());
        assert!(!db.store.contains_link(endpoints).await?);
        let inputs = ListUnitIos {
            units: db.store.clone(),
            reserved_inputs: Arc::from([]),
        }
        .execute(
            &author,
            UnitIoFilter {
                uuids: vec![],
                unit_uuid: None,
                output_uuid: Some(output_uuid),
                dashboard_source: false,
                search: String::new(),
                directions: vec![Direction::Input.as_wire().to_owned()],
                order: SortOrder::Ascending,
            },
            PageRequest::default(),
            1,
        )
        .await?;
        assert_eq!(inputs.total_count, 0);
        let fresh = source.execute(&author, prepare()).await?;
        let payload = fresh["payload"].as_str().context("missing payload")?;
        let new_id = Proposal::parse(payload)?.proposal_uuid;
        assert_ne!(new_id, proposal.proposal_uuid);
        source
            .execute(
                &author,
                Action::Propose {
                    payload: payload.into(),
                    signature: signature(&out_key, payload.as_bytes())?,
                },
            )
            .await?;
        let page = target
            .list(
                &recipient_agent,
                LinkFilter::default(),
                Page {
                    offset: 0,
                    limit: 1,
                },
            )
            .await?;
        assert_eq!(page.total_count, 1);
        assert_eq!(
            serde_json::to_value(&page.items[0])?["proposal_uuid"],
            new_id.to_string()
        );
        RemoveLink {
            store: db.store.clone(),
            notifier: NoProcessor,
        }
        .execute(&author, endpoints)
        .await?;
        assert_deleted(&db, new_id, 1).await?;
        return Ok(());
    }

    let delivery = Delivery {
        links: target.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let outgoing = Delivery {
        links: source.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let (output, destination) = db
        .store
        .rows()
        .await?
        .external
        .pop()
        .context("missing route")?;
    source
        .transport
        .sends
        .lock()
        .unwrap()
        .push_back(Attempt::Fail("StreamClosed"));
    let dispatch = Dispatch {
        output,
        destination: destination.clone(),
        value: json!(true),
        queued_at: Instant::now(),
    };
    let exchange = async {
        source.transport.ready.notified().await;
        let mut frames = source.transport.packets.lock().unwrap().clone();
        assert_eq!(frames.len(), 2);
        let mut first = frames.remove(0);
        let second = frames.remove(0);
        assert!(first["signature"].is_string() && first["signature"] != second["signature"]);
        let first = &mut first["signed_bytes"];
        let packet = &second["signed_bytes"];
        assert_eq!(first["route"], json!([a, "c".repeat(64), b]));
        assert_eq!(packet["route"], json!([a, "d".repeat(64), b]));
        delivery.receive_verified(first.clone()).await?;
        let gateway = "c".repeat(64);
        delivery.state.cancel_peer(&gateway);
        outgoing.state.cancel_peer(&gateway);
        let stale_ack = target.transport.packets.lock().unwrap()[0]["signed_bytes"].clone();
        assert!(outgoing.receive_verified(stale_ack).await.is_err());
        first["route"][1] = json!("d".repeat(64));
        assert_eq!(first, packet);
        delivery.receive_verified(packet.clone()).await?;
        let mut ack = target.transport.packets.lock().unwrap()[1]["signed_bytes"].clone();
        ack["proposal_uuid"] = json!(Uuid::new_v4());
        assert!(outgoing.receive_verified(ack.clone()).await.is_err());
        ack["proposal_uuid"] = json!(proposal.proposal_uuid);
        let mut too_late = ack.clone();
        too_late["issued_at"] = packet["expires_at"].clone();
        too_late["expires_at"] = json!(packet["expires_at"].as_i64().unwrap() + 1);
        assert!(outgoing.receive_verified(too_late).await.is_err());
        outgoing.receive_verified(ack).await?;
        Ok::<_, anyhow::Error>(packet.clone())
    };
    let (_, packet) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(outgoing.dispatch(dispatch), exchange)
    })
    .await??;
    let cancel_only_gateway = async {
        source.transport.ready.notified().await;
        outgoing.state.cancel_peer(&"c".repeat(64));
        Ok::<(), anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::try_join!(
            outgoing.dispatch(Dispatch {
                output,
                destination,
                value: json!(false),
                queued_at: Instant::now(),
            }),
            cancel_only_gateway
        )
    })
    .await??;
    assert_eq!(source.transport.packets.lock().unwrap().len(), 3);
    let source_link = db
        .store
        .proposal(&b, proposal.proposal_uuid)
        .await?
        .context("missing contract")?;
    assert_eq!(
        source_link.last_delivery_error.as_deref(),
        Some("RouteUnavailable")
    );
    let owner = Agent::User(UserAgent {
        uuid: source_link.creator_uuid,
        role: UserRole::Owner,
    });
    let routes = ["c".repeat(64), "d".repeat(64)];
    let gateways = [Uuid::new_v4(), Uuid::new_v4()];
    for (uuid, hash) in gateways.iter().zip(&routes) {
        sqlx::query("INSERT INTO peers(uuid,url,trust_status,consecutive_success_count,create_datetime,instance_key_hash)
            VALUES($1,$2,'Trust',0,now(),$3)")
            .bind(uuid).bind(format!("https://{uuid}.test")).bind(hash).execute(&db.sql).await?;
    }
    sqlx::query("UPDATE peers SET relay_instance_key_hashes=$1 WHERE instance_key_hash=$2")
        .bind(routes.as_slice())
        .bind(&b)
        .execute(&db.sql)
        .await?;
    let remove = RemovePeer(db.store.clone());
    assert!(remove.execute(&author, gateways[0]).await.is_err());
    assert_eq!(
        remove
            .execute(&owner, gateways[0])
            .await?
            .instance_key_hash
            .as_ref(),
        Some(&routes[0])
    );
    assert!(remove.execute(&owner, gateways[0]).await.is_err());
    assert!(
        db.store
            .proposal(&b, proposal.proposal_uuid)
            .await?
            .is_some()
    );
    remove.execute(&owner, gateways[1]).await?;
    assert!(
        db.store
            .proposal(&b, proposal.proposal_uuid)
            .await?
            .is_none()
    );
    assert!(db.store.peer_allowed(&b).await?);
    assert!(
        db.store
            .proposal(&a, proposal.proposal_uuid)
            .await?
            .is_some()
    );
    assert!(source.execute(&author, propose()).await.is_err());
    let mut changed = packet.clone();
    changed["value"] = json!(false);
    assert!(delivery.receive_verified(changed).await.is_err());
    target
        .execute(&recipient_agent, Action::Delete(uuid))
        .await?;
    assert_deleted(&db, proposal.proposal_uuid, 2).await?;
    delivery.receive_verified(packet).await?;
    assert!(target.negotiate(&a, request).await.is_err());
    let broker = delivery.publisher.0.lock().unwrap();
    assert_eq!(broker.len(), 1);
    assert_eq!(broker[0].wire, "true");
    assert_eq!(broker[0].unit_io_uuid, input_id);
    assert_eq!(broker[0].qos, 1);
    let sent = target.transport.packets.lock().unwrap();
    assert_eq!(sent.len(), 3);
    for (packet, status) in sent.iter().zip(["Success", "Success", "LinkDeleted"]) {
        assert_eq!(packet["signed_bytes"]["type"], "Ack");
        assert_eq!(packet["signed_bytes"]["status"], status);
        assert_eq!(packet["signed_bytes"]["route"][0], b);
        assert!(packet["signature"].is_string());
    }
    Ok(())
}

pub(super) async fn reverse_across_gateway(
    sending: &ActiveLinks<Broker>,
    receiving: &ActiveLinks<Broker>,
    (output_owner, out_key, old_output): (&Agent, &PKey<Private>, Uuid),
    (input_owner, in_key, old_input): (&Agent, &PKey<Private>, Uuid),
    previous: &Proposal,
) -> Result<()> {
    let output = &sending.links;
    let input = &receiving.links;
    output
        .execute(output_owner, Action::Delete(old_output))
        .await?;
    input
        .execute(input_owner, Action::Delete(old_input))
        .await?;

    let prepare = || Action::PrepareInput {
        input_uuid: previous.input.unit_io_uuid,
        output: previous.output.clone(),
    };
    assert!(input.execute(output_owner, prepare()).await.is_err());
    let draft = input.execute(input_owner, prepare()).await?;
    let payload = draft["payload"]
        .as_str()
        .context("missing input proposal")?;
    let id = Proposal::parse(payload)?.proposal_uuid;
    assert_ne!(id, previous.proposal_uuid);
    assert_eq!(
        serde_json::from_str::<Value>(payload)?,
        json!({
            "proposal_uuid": id, "output": previous.output,
            "input": previous.input, "initiator": "Input"
        })
    );
    let input_proof = signature(in_key, payload.as_bytes())?;
    let output_proof = signature(out_key, payload.as_bytes())?;
    let propose = |proof: &str| Action::Propose {
        payload: payload.into(),
        signature: proof.into(),
    };
    for (actor, proof) in [(output_owner, &input_proof), (input_owner, &output_proof)] {
        assert!(input.execute(actor, propose(proof)).await.is_err());
    }
    let pending = input.execute(input_owner, propose(&input_proof)).await?;
    assert_eq!(pending["direction"], "Input");
    assert_eq!(pending["status"], "Pending");
    assert_eq!(
        pending["input_public_key"],
        STANDARD.encode(in_key.raw_public_key()?)
    );
    assert_eq!(pending["input_signature"], input_proof);
    assert_eq!(pending["output_public_key"], "");
    assert_eq!(pending["output_signature"], "");
    let input_id = serde_json::from_value(pending["uuid"].clone())?;
    let received = output
        .store
        .proposal(&previous.input.instance_key_hash, id)
        .await?
        .context("missing proposal from the input owner")?;
    assert_eq!(received.status, LinkStatus::Pending);
    assert!(received.direction == Direction::Output);
    assert_eq!(received.contract.payload, payload);
    assert_eq!(
        received.contract.input_signature.as_ref(),
        Some(&input_proof)
    );
    assert!(received.contract.output_signature.is_empty());
    for action in [propose(&input_proof), Action::Send(input_id)] {
        assert_eq!(input.execute(input_owner, action).await?, pending);
    }
    assert!(output.store.rows().await?.external.is_empty());

    let accept = |uuid, proof: &str| Action::Accept {
        uuid,
        signature: proof.into(),
    };
    assert!(
        input
            .execute(input_owner, accept(input_id, &input_proof))
            .await
            .is_err()
    );
    for (actor, action) in [
        (output_owner, Action::Send(received.uuid)),
        (input_owner, accept(received.uuid, &output_proof)),
        (output_owner, accept(received.uuid, &input_proof)),
    ] {
        assert!(output.execute(actor, action).await.is_err());
    }
    let active = output
        .execute(output_owner, accept(received.uuid, &output_proof))
        .await?;
    assert_eq!(active["direction"], "Output");
    assert_eq!(active["status"], "Active");
    assert_eq!(active["payload"], payload);
    assert_eq!(active["input_public_key"], pending["input_public_key"]);
    assert_eq!(active["input_signature"], input_proof);
    assert_eq!(
        active["output_public_key"],
        STANDARD.encode(out_key.raw_public_key()?)
    );
    assert_eq!(active["output_signature"], output_proof);
    let activated = input
        .store
        .proposal(&previous.output.instance_key_hash, id)
        .await?
        .context("missing confirmed input contract")?;
    assert_eq!(activated.status, LinkStatus::Active);
    assert_eq!(activated.contract.output_signature, output_proof);
    for action in [
        accept(received.uuid, &output_proof),
        Action::Send(received.uuid),
    ] {
        assert_eq!(output.execute(output_owner, action).await?, active);
    }
    let confirmed = input.execute(input_owner, propose(&input_proof)).await?;
    assert_eq!(confirmed["uuid"], pending["uuid"]);
    assert_eq!(confirmed["status"], "Active");
    assert_eq!(confirmed["direction"], "Input");
    for field in [
        "payload",
        "input_public_key",
        "input_signature",
        "output_public_key",
        "output_signature",
    ] {
        assert_eq!(confirmed[field], active[field]);
    }
    assert!(
        input
            .execute(input_owner, Action::Send(input_id))
            .await
            .is_err()
    );

    assert!(input.store.rows().await?.external.is_empty());
    let mut routes = output.store.rows().await?.external;
    assert_eq!(routes.len(), 1);
    let (output_uuid, destination) = routes.pop().context("missing output route")?;
    assert_eq!(output_uuid, previous.output.unit_io_uuid);
    assert_eq!(destination.proposal, id);
    assert_eq!(destination.input, previous.input.unit_io_uuid);
    tokio::time::timeout(
        Duration::from_secs(8),
        sending.dispatch(Dispatch {
            output: output_uuid,
            destination,
            value: json!(false),
            queued_at: Instant::now(),
        }),
    )
    .await??;
    let delivered = output
        .store
        .proposal(&previous.input.instance_key_hash, id)
        .await?
        .context("lost active output contract")?;
    assert_eq!(delivered.last_delivery_error, None);
    let broker = receiving.publisher.0.lock().unwrap();
    assert_eq!(broker.len(), 2);
    assert_eq!(broker[1].wire, "false");
    assert_eq!(broker[1].qos, 1);
    assert_eq!(broker[1].unit_io_uuid, previous.input.unit_io_uuid);
    Ok(())
}

async fn local_links_between_users_require_both_signatures_without_network() -> Result<()> {
    signed_links(true).await
}
async fn federation_link_negotiation_and_qos1_delivery_are_idempotent() -> Result<()> {
    signed_links(false).await
}

cases! {
    async local_links_between_users_require_both_signatures_without_network,
    async federation_link_negotiation_and_qos1_delivery_are_idempotent,
}
