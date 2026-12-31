use super::*;

#[derive(Default)]
struct PendingBroker {
    calls: AtomicUsize,
    started: Notify,
    confirm: Notify,
}

impl InputPublisher for PendingBroker {
    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        assert_eq!(message.qos, 1);
        assert!(message.is_external);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.started.notify_one();
        self.confirm.notified().await;
        if message.wire == "false" {
            anyhow::bail!("Broker rejected publish");
        }
        Ok(())
    }
}

async fn federation_qos1_waits_for_puback_and_deduplicates_both_success_and_failure() -> Result<()>
{
    let f = fixture(false).await?;
    let id = f.activate().await?;
    let incoming = Delivery {
        links: f.target.clone(),
        publisher: PendingBroker::default(),
        state: DeliveryState::default(),
    };
    for (index, (value, status)) in [(true, "Success"), (false, "MqttPublishFailed")]
        .into_iter()
        .enumerate()
    {
        let mut first = f.packet(id);
        first["value"] = json!(value);
        let mut retry = first.clone();
        retry["route"]
            .as_array_mut()
            .unwrap()
            .insert(1, json!("e".repeat(64)));
        let repeat = async {
            incoming.publisher.started.notified().await;
            let duplicate = incoming.receive_verified(retry.clone());
            tokio::pin!(duplicate);
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut duplicate)
                    .await
                    .is_err()
            );
            assert!(f.target.transport.packets.lock().unwrap().is_empty());
            incoming.publisher.confirm.notify_one();
            duplicate.await
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(incoming.receive_verified(first.clone()), repeat)
        })
        .await??;
        incoming.receive_verified(first.clone()).await?;
        assert_eq!(incoming.publisher.calls.load(Ordering::Relaxed), index + 1);
        let frames = std::mem::take(&mut *f.target.transport.packets.lock().unwrap());
        assert_eq!(frames.len(), 3);
        for frame in frames {
            let ack = &frame["signed_bytes"];
            assert_eq!(ack["type"], "Ack");
            assert_eq!(ack["status"], status);
            assert_eq!(ack["message_uuid"], first["message_uuid"]);
            assert_eq!(ack["proposal_uuid"], id.to_string());
        }
        for field in ["issued_at", "expires_at"] {
            let mut changed = first.clone();
            changed[field] =
                json!(first[field].as_i64().unwrap() + if field == "issued_at" { 1 } else { -1 });
            assert_eq!(
                incoming
                    .receive_verified(changed)
                    .await
                    .unwrap_err()
                    .to_string(),
                "InvalidFrame"
            );
        }
        assert!(f.target.transport.packets.lock().unwrap().is_empty());
    }
    let mut expiring = f.packet(id);
    expiring["expires_at"] = json!(1100);
    let expire = async {
        incoming.publisher.started.notified().await;
        f.target.transport.clock.store(1100, Ordering::Relaxed);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(incoming.receive_verified(expiring), expire)
    })
    .await?;
    assert_eq!(result.unwrap_err().to_string(), "PacketExpired");
    assert_eq!(incoming.publisher.calls.load(Ordering::Relaxed), 3);
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    Ok(())
}

async fn federation_delivery_rechecks_trust_link_state_and_payload_before_publish() -> Result<()> {
    let f = fixture(false).await?;
    let a = f.source.transport.fingerprint();
    let incoming = Delivery {
        links: f.target.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let payload = f.prepare().await?;
    let proposal = Proposal::parse(&payload)?;
    let request = f.request(&payload).await?;
    f.target.negotiate(a, request.clone()).await?;
    let id = proposal.proposal_uuid;
    let packet = f.packet(id);
    let take_status = || {
        f.target.transport.packets.lock().unwrap().pop().unwrap()["signed_bytes"]["status"].clone()
    };
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "LinkNotActive");
    let record = f.db.store.proposal(a, id).await?.unwrap();
    let accept = || -> Result<Action> {
        Ok(Action::Accept {
            uuid: record.uuid,
            signature: signature(&f.in_key, payload.as_bytes())?,
        })
    };
    sqlx::query("UPDATE peers SET trust_status='Blocked' WHERE instance_key_hash=$1")
        .bind(a)
        .execute(&f.db.sql)
        .await?;
    assert_eq!(
        f.target
            .execute(&f.recipient, accept()?)
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert_eq!(
        f.target
            .negotiate(a, request.clone())
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert_eq!(
        incoming
            .receive_verified(packet.clone())
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    sqlx::query("UPDATE peers SET trust_status='Trust' WHERE instance_key_hash=$1")
        .bind(a)
        .execute(&f.db.sql)
        .await?;
    f.target.execute(&f.recipient, accept()?).await?;
    let mut bad = f.packet(id);
    bad["value"] = json!({"power":true});
    incoming.receive_verified(bad).await?;
    assert_eq!(take_status(), "UnitIoStateInvalid");
    incoming.receive_verified(f.packet(Uuid::new_v4())).await?;
    assert_eq!(take_status(), "LinkDeleted");
    assert!(incoming.publisher.0.lock().unwrap().is_empty());
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "Success");
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=false")
        .execute(&f.db.sql)
        .await?;
    assert!(incoming.receive_verified(packet.clone()).await.is_err());
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=true")
        .execute(&f.db.sql)
        .await?;
    f.target
        .execute(&f.recipient, Action::Delete(record.uuid))
        .await?;
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "LinkDeleted");
    assert_eq!(incoming.publisher.0.lock().unwrap().len(), 1);
    assert_eq!(
        f.target
            .negotiate(a, request)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalConflict"
    );
    let b = f.target.transport.fingerprint();
    let contract = f.target.transport.requests.lock().unwrap().pop().unwrap();
    let outgoing = f.db.store.proposal(b, id).await?.unwrap();
    f.source
        .execute(&f.author, Action::Delete(outgoing.uuid))
        .await?;
    assert_deleted(&f.db, id, 2).await?;
    for (service, user, uuid) in [
        (&f.source, &f.author, outgoing.uuid),
        (&f.target, &f.recipient, record.uuid),
    ] {
        let page = service
            .list(
                user,
                LinkFilter::default(),
                Page {
                    offset: 0,
                    limit: 1,
                },
            )
            .await?;
        assert_eq!(page.total_count, 0);
        assert!(page.items.is_empty());
        assert_eq!(
            service
                .execute(user, Action::Delete(uuid))
                .await
                .unwrap_err()
                .to_string(),
            "ProposalNotFound"
        );
    }
    let replacement = f.activate().await?;
    assert_ne!(replacement, id);
    assert_eq!(
        f.source
            .negotiate(b, contract)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalNotFound"
    );
    incoming.receive_verified(packet).await?;
    assert_eq!(take_status(), "LinkDeleted");
    incoming.receive_verified(f.packet(replacement)).await?;
    assert_eq!(take_status(), "Success");
    assert_eq!(incoming.publisher.0.lock().unwrap().len(), 2);
    Ok(())
}

async fn federation_outbound_retries_once_then_records_ack_timeout_and_backpressure() -> Result<()>
{
    let f = fixture(false).await?;
    let id = f.activate().await?;
    let outgoing = Delivery {
        links: f.source.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let transport = &f.source.transport;
    transport.ttl.store(1, Ordering::Relaxed);
    let mut expired = f.dispatch(id);
    expired.queued_at -= Duration::from_secs(2);
    outgoing.dispatch(expired).await?;
    assert!(transport.packets.lock().unwrap().is_empty());
    assert_eq!(
        f.delivery_error(id).await?.as_deref(),
        Some("PacketExpired")
    );
    transport
        .sends
        .lock()
        .unwrap()
        .extend([Attempt::AdvanceTo(1000), Attempt::AdvanceTo(22_000)]);
    tokio::time::timeout(Duration::from_secs(3), outgoing.dispatch(f.dispatch(id))).await??;
    assert_eq!(f.delivery_error(id).await?.as_deref(), Some("AckTimeout"));
    let frames = std::mem::take(&mut *transport.packets.lock().unwrap());
    assert_eq!(frames.len(), 2);
    let mut first = frames[0]["signed_bytes"].clone();
    let second = &frames[1]["signed_bytes"];
    assert_ne!(first["route"], second["route"]);
    first["route"] = second["route"].clone();
    assert_eq!(&first, second);
    assert_eq!(
        first["expires_at"].as_i64().unwrap() - first["issued_at"].as_i64().unwrap(),
        1000
    );
    let late_ack = json!({
        "type":"Ack", "protocol_version":"V1", "status":"Success",
        "message_uuid": first["message_uuid"], "proposal_uuid":id, "issued_at":1999,
        "expires_at":21999, "route":[f.target.transport.fingerprint(),"d".repeat(64),transport.fingerprint()]
    });
    assert_eq!(
        outgoing
            .receive_verified(late_ack)
            .await
            .unwrap_err()
            .to_string(),
        "PacketExpired"
    );
    assert_eq!(f.delivery_error(id).await?.as_deref(), Some("AckTimeout"));
    for (error, expected) in [
        ("PeerRateLimitExceeded", "PeerRateLimitExceeded"),
        ("ResponseTooLarge", "BufferFull"),
        ("StreamClosed", "RouteUnavailable"),
    ] {
        transport
            .sends
            .lock()
            .unwrap()
            .extend([Attempt::Fail(error), Attempt::Fail(error)]);
        outgoing.dispatch(f.dispatch(id)).await?;
        assert_eq!(f.delivery_error(id).await?.as_deref(), Some(expected));
        assert_eq!(
            std::mem::take(&mut *transport.packets.lock().unwrap()).len(),
            2
        );
    }
    Ok(())
}

cases! {
    async federation_qos1_waits_for_puback_and_deduplicates_both_success_and_failure,
    async federation_delivery_rechecks_trust_link_state_and_payload_before_publish,
    async federation_outbound_retries_once_then_records_ack_timeout_and_backpressure,
}
