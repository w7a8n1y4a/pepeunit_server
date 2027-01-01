use super::{Direction, InstanceDescriptor, PeerTrust, PublishInstance, TestDatabase, Visibility};
use crate::{
    entities::{
        identity::{Agent, UserAgent, UserRole},
        instances::PublicRepository,
    },
    interface_adapters::{
        federation::{
            Configuration, Federation, Identity, wire::federation_client::FederationClient,
        },
        outbound::{documents::unit_manifest::UnitManifestRepository, postgres::EndpointPeer},
        publication::PublishedView,
    },
    use_cases::{
        errors::ApplicationError,
        federation::{
            collection::DiscoveredRepositories,
            management::{ChangePeerTrust, PeerManagement, RegisterPeer},
        },
    },
};
use anyhow::{Context, Result};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

struct Repos(Arc<AtomicUsize>);
impl DiscoveredRepositories for Repos {
    async fn import(&self, _: PublicRepository) -> Result<(), ApplicationError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct TestNode {
    node: Federation,
    imports: Arc<AtomicUsize>,
    db: TestDatabase,
    owner: Agent,
    shutdown: CancellationToken,
}
impl Drop for TestNode {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}
impl TestNode {
    async fn new(url: Option<&str>) -> Result<Self> {
        Self::with_publication(url, |_| {}).await
    }

    async fn with_publication(
        url: Option<&str>,
        configure: impl FnOnce(&mut crate::entities::instances::CurrentInstance),
    ) -> Result<Self> {
        let db = TestDatabase::new().await?;
        let creator = db.register(&TestDatabase::key()?).await?.uuid;
        sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=true")
            .execute(&db.sql)
            .await?;
        let mut snapshot = PublishInstance::new(
            db.store.clone(),
            InstanceDescriptor {
                version: "1.7.0",
                license: "AGPL-3.0-only",
                swagger: String::new(),
                mqtt_host: "localhost".into(),
                mqtt_port: 1883,
                mqtt_secure: false,
            },
            "https://instance.test/api/v1/instance".into(),
        )
        .execute()
        .await?;
        configure(&mut snapshot.instance);
        let published = Arc::new(PublishedView::new(snapshot, 50)?);
        let shutdown = CancellationToken::new();
        let config = Configuration {
            store: db.store.clone(),
            url: url.map(str::to_owned),
            published,
            manifests: Arc::new(UnitManifestRepository::new()?),
            shutdown: shutdown.clone(),
            ntp: String::new(),
        };
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("key.pem");
        Identity::generate(&path)?;
        let identity = Arc::new(Identity::load(&path)?);
        let imports = Arc::new(AtomicUsize::new(0));
        let node = Federation::new(config, identity, Repos(imports.clone())).await?;
        Ok(Self {
            node,
            imports,
            db,
            owner: Agent::User(UserAgent {
                uuid: creator,
                role: UserRole::Owner,
            }),
            shutdown,
        })
    }
    async fn serve(&self) -> Result<FederationClient<Channel>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let router = self.node.grpc_router();
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            use axum::serve::ListenerExt;
            axum::serve(
                listener.tap_io(|tcp| tcp.set_nodelay(true).unwrap()),
                router,
            )
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .unwrap();
        });
        Ok(FederationClient::connect(format!("http://{addr}")).await?)
    }
    async fn peer(&self, remote: &Self) -> Result<EndpointPeer> {
        self.db
            .store
            .endpoint(remote.node.fingerprint())
            .await?
            .context("Missing federation peer")
    }
    async fn trust(&self, remote: &Self) -> Result<EndpointPeer> {
        let p = self.peer(remote).await?;
        assert_eq!(p.trust_status, "Pending");
        let change = ChangePeerTrust(self.db.store.clone());
        assert!(
            change
                .execute(
                    &self.owner,
                    p.uuid,
                    PeerTrust::Trust,
                    Some(self.node.fingerprint()),
                    None
                )
                .await
                .is_err()
        );
        change
            .execute(
                &self.owner,
                p.uuid,
                PeerTrust::Trust,
                Some(remote.node.fingerprint()),
                None,
            )
            .await?;
        self.peer(remote).await
    }
    async fn register_peer(&self, global: &Self) -> Result<EndpointPeer> {
        let peer = RegisterPeer(self.db.store.clone())
            .execute(&self.owner, global.node.own_address().unwrap())
            .await?;
        self.db
            .store
            .endpoint_by_uuid(peer.uuid)
            .await?
            .context("Missing registered peer")
    }
    async fn join(&self, global: &Self, client: FederationClient<Channel>) -> Result<()> {
        let endpoint = self.register_peer(global).await?;
        self.node
            .probe(&endpoint, async { Ok(client.clone()) })
            .await?;
        if !self.node.is_local() {
            let other = self.serve().await?;
            global
                .node
                .probe(&global.peer(self).await?, async { Ok(other) })
                .await?;
        }
        let peer = self.trust(global).await?;
        global.node.wait_for_invites().await?;
        assert!(self.node.open(&peer, client.clone()).await.is_err());
        global.trust(self).await?;
        self.node.open(&peer, client).await?;
        Ok(())
    }
}

async fn first_peer_verification_notifies_only_the_active_owner_once() -> Result<()> {
    use super::{AssignInstanceOwner, Uuid};

    async fn notices(node: &TestNode) -> Result<Vec<(Uuid, serde_json::Value)>> {
        Ok(sqlx::query_as(
            "SELECT user_uuid, data FROM notifications WHERE type = 'FederationPending'",
        )
        .fetch_all(&node.db.sql)
        .await?)
    }

    let gateway = TestNode::new(Some("https://gateway.test")).await?;
    let local = TestNode::new(None).await?;
    let owner_uuid = |node: &TestNode| match node.owner {
        Agent::User(owner) => owner.uuid,
        _ => unreachable!(),
    };
    for node in [&gateway, &local] {
        AssignInstanceOwner(node.db.store.clone())
            .execute(owner_uuid(node))
            .await?;
    }
    let admin = gateway.db.register(&TestDatabase::key()?).await?;
    sqlx::query("UPDATE users SET role = 'Admin' WHERE uuid = $1")
        .bind(admin.uuid)
        .execute(&gateway.db.sql)
        .await?;
    gateway.db.register(&TestDatabase::key()?).await?;

    let client = gateway.serve().await?;
    let endpoint = local.register_peer(&gateway).await?;
    assert_eq!(endpoint.trust_status, "New");
    assert!(notices(&local).await?.is_empty());
    sqlx::query(
        "ALTER TABLE notifications ADD CONSTRAINT reject_pending CHECK (type <> 'FederationPending')",
    )
    .execute(&gateway.db.sql)
    .await?;
    let probe = || local.node.probe(&endpoint, async { Ok(client.clone()) });
    assert!(probe().await.is_err());
    assert_eq!(gateway.peer(&local).await?.trust_status, "New");
    assert!(notices(&gateway).await?.is_empty());
    sqlx::query("ALTER TABLE notifications DROP CONSTRAINT reject_pending")
        .execute(&gateway.db.sql)
        .await?;
    tokio::try_join!(probe(), probe())?;
    for (node, remote) in [(&gateway, &local), (&local, &gateway)] {
        let expected = vec![(
            owner_uuid(node),
            json!({"instance_key_hash": remote.node.fingerprint(), "url": remote.node.own_address().unwrap_or_default()}),
        )];
        assert_eq!(notices(node).await?, expected);
        let trusted = node.trust(remote).await?;
        ChangePeerTrust(node.db.store.clone())
            .execute(&node.owner, trusted.uuid, PeerTrust::Pending, None, None)
            .await?;
        assert_eq!(notices(node).await?, expected);
    }

    sqlx::query("UPDATE users SET status = 'Blocked' WHERE role = 'Owner'")
        .execute(&gateway.db.sql)
        .await?;
    let other = TestNode::new(None).await?;
    let candidate = other.register_peer(&gateway).await?;
    other.node.probe(&candidate, async { Ok(client) }).await?;
    assert_eq!(gateway.peer(&other).await?.trust_status, "Pending");
    assert_eq!(notices(&gateway).await?.len(), 1);
    Ok(())
}

async fn grpc_exchanges_cards_lists_and_signed_search_across_a_gateway() -> Result<()> {
    let gateway = TestNode::new(Some("https://gateway.test")).await?;
    let client = gateway.serve().await?;
    let a = TestNode::new(Some("https://a.test")).await?;
    let c = TestNode::with_publication(None, |instance| {
        instance.feature_flags.pu_ff_billing_enable = true;
        instance.settings.billing_daily_bonus_wei = Some("12345678901234567890".into());
        instance.settings.billing_message_price_wei = Some("12.34".into());
        instance.settings.billing_storage_price_wei = Some("0.0000001".into());
    })
    .await?;
    a.join(&gateway, client.clone()).await?;
    c.join(&gateway, client).await?;
    let a_hash = a.node.fingerprint();
    let b_hash = gateway.node.fingerprint();
    let c_hash = c.node.fingerprint();
    let peers = a
        .node
        .request(b_hash, "ListPeers", json!({"limit":50,"offset":0}))
        .await?;
    assert_eq!(peers["count"], 1);
    assert_eq!(peers["peers"][0]["instance_key_hash"], c_hash);
    assert_eq!(
        peers["peers"][0]["relay_instance_key_hashes"],
        json!([b_hash])
    );
    a.db.store
        .add_candidate("", c_hash, &[b_hash.into()])
        .await?;
    a.node.verify_remote(&a.peer(&c).await?).await?;
    c.node
        .verify_remote(&EndpointPeer {
            relay_instance_key_hashes: vec![b_hash.into()],
            ..c.peer(&a).await?
        })
        .await?;
    a.trust(&c).await?;
    c.trust(&a).await?;
    let Agent::User(owner) = c.owner else {
        unreachable!()
    };
    let repo = c.db.local_repo(owner.uuid).await?;
    let unit =
        c.db.local_unit(owner.uuid, repo, "sensor", Visibility::Private)
            .await?;
    let input =
        c.db.local_io(unit, "power", Direction::Input, Visibility::Private, 1)
            .await?;
    let page = gateway
        .node
        .request(c_hash, "ListRepositories", json!({"limit":50,"offset":0}))
        .await?;
    assert_eq!(page["count"], 1);
    sqlx::query("INSERT INTO repo (uuid,icon_uuid,platform,repository_url,is_public_repository,branches,is_have_front_unit_yml,create_datetime,last_update_datetime,creator_uuid)
        SELECT gen_random_uuid(),icon_uuid,platform,'https://git.example/group/project-'||n::text||'.git',true,branches,false,now(),now(),creator_uuid
        FROM repo CROSS JOIN generate_series(1,50) n WHERE uuid=$1").bind(repo).execute(&c.db.sql).await?;
    let first = gateway
        .node
        .request(c_hash, "ListRepositories", json!({"limit":50,"offset":0}))
        .await?;
    assert_eq!(first["count"], 51);
    assert_eq!(first["repos"].as_array().unwrap().len(), 50);
    sqlx::query("UPDATE repo SET is_public_repository=false WHERE uuid=$1")
        .bind(repo)
        .execute(&c.db.sql)
        .await?;
    let error = gateway
        .node
        .request(c_hash, "ListRepositories", json!({"limit":50,"offset":50}))
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "SnapshotUnavailable");
    sqlx::query("UPDATE repo SET is_public_repository=true WHERE uuid=$1")
        .bind(repo)
        .execute(&c.db.sql)
        .await?;
    let first = gateway
        .node
        .request(c_hash, "ListRepositories", json!({"limit":50,"offset":0}))
        .await?;
    let last = gateway
        .node
        .request(c_hash, "ListRepositories", json!({"limit":50,"offset":50}))
        .await?;
    assert_eq!(last["count"], first["count"]);
    assert_eq!(last["repos"].as_array().unwrap().len(), 1);
    assert_ne!(first["repos"][49], last["repos"][0]);
    assert!(
        a.node
            .request(c_hash, "ListRepositories", json!({"limit":50,"offset":0}))
            .await
            .is_err()
    );
    let card = a.node.card().await?;
    let response = a.node.request(c_hash, "GetInstance", card.clone()).await?;
    assert_eq!(response["state"]["unit_count"], 1);
    let settings = &response["instance"]["settings"];
    assert_eq!(settings["billing_daily_bonus_wei"], "12345678901234567890");
    assert_eq!(settings["billing_message_price_wei"], "12.34");
    assert_eq!(settings["billing_storage_price_wei"], "0.0000001");
    assert!(card["instance"]["settings"]["billing_daily_bonus_wei"].is_null());
    assert!(
        response["instance"]["settings"]
            .get("pu_instance_federation_publication_interval")
            .is_none()
    );
    assert!(a.node.request(c_hash, "GetInstance", card).await.is_err());
    assert_eq!(c.node.summary(true).await?["user_count"], 2);
    let response = a
        .node
        .request(c_hash, "SearchUsers", json!({"limit":10,"offset":0}))
        .await?;
    assert_eq!(response["users"][0]["uuid"], owner.uuid.to_string());
    for user in response["users"]
        .as_array()
        .context("Expected peer users")?
    {
        assert!(user.get("bonus_balance_wei").is_none());
        assert!(user.get("main_balance_wei").is_none());
    }
    let hash = response["users"][0]["hash_public_key"]
        .as_str()
        .context("Missing public key hash")?
        .to_ascii_uppercase();
    let search_users = async |query: &str| {
        a.node
            .request(
                c_hash,
                "SearchUsers",
                json!({"limit":1,"offset":0,"search_string":query}),
            )
            .await
    };
    for query in [
        hash[15..31].to_owned(),
        format!("{}-{}", &hash[..6], &hash[hash.len() - 6..]),
        format!("{}…{}", &hash[..7], &hash[hash.len() - 7..]),
    ] {
        let found = search_users(&query).await?;
        assert_eq!(found["count"], 1);
        assert_eq!(found["users"][0]["uuid"], owner.uuid.to_string());
    }
    assert_eq!(search_users("%").await?["count"], 0);
    let response = a
        .node
        .request(
            c_hash,
            "SearchUnits",
            json!({"limit":10,"offset":0,"creator_uuid":owner.uuid}),
        )
        .await?;
    assert_eq!(response["units"][0]["name"], "sensor");
    for i in 1..10 {
        c.db.local_unit(
            owner.uuid,
            repo,
            &format!("sensor-{i}"),
            Visibility::Private,
        )
        .await?;
    }
    let mut times = Vec::new();
    for _ in 0..20 {
        let at = std::time::Instant::now();
        let reply = a
            .node
            .request(
                c_hash,
                "SearchUnits",
                json!({"limit":10,"offset":0,"creator_uuid":owner.uuid}),
            )
            .await?;
        times.push(at.elapsed());
        assert_eq!(reply["units"].as_array().unwrap().len(), 10);
        assert!(
            reply["units"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["uuid"] == unit.to_string())
        );
    }
    times.sort_unstable();
    println!(
        "Federation SearchUnits p95 on loopback with one relay, ten results: {:?}",
        times[18]
    );
    let response = a
        .node
        .request(c_hash, "ListUnitIO", json!({"unit_uuid":unit}))
        .await?;
    assert_eq!(
        response["unit_ios"],
        json!([{"name":"power","uuid":input,"type":"Input"}])
    );
    super::federation_links::across_gateway(&a.db, &a.node, &c.db, &c.node, repo).await?;
    let output =
        c.db.local_io(unit, "meter", Direction::Output, Visibility::Private, 2)
            .await?;
    c.db.local_link(owner.uuid, output, input).await?;
    for source in [&a.node, &gateway.node] {
        let reply = source
            .request(c_hash, "GetInstance", source.card().await?)
            .await?;
        assert_eq!(
            reply["instance"]["feature_flags"]["pu_ff_federation_enable"],
            true
        );
        assert_eq!(
            reply["state"],
            json!({
                "user_count":2, "unit_count":11, "unit_io_count":3, "repo_count":51,
                "internal_link_count":1, "external_link_count":1, "trust_peer_count":2
            })
        );
    }
    let p = c.peer(&a).await?;
    c.db.store
        .collection_failed(p.uuid, "RequestTimeout")
        .await?;
    let summary = c.node.summary(false).await?;
    assert_eq!(summary["user_count"], 5);
    assert_eq!(summary["unit_count"], 12);
    assert_eq!(summary["unit_io_count"], 4);
    assert_eq!(summary["repo_count"], 51);
    assert_eq!(summary["internal_link_count"], 1);
    assert_eq!(summary["external_link_count"], 1);
    c.db.store
        .update_peer_trust(p.uuid, PeerTrust::Blocking, Some(a_hash), Some("Other"))
        .await?;
    for moderator in [false, true] {
        let summary = c.node.summary(moderator).await?;
        assert_eq!(summary["blocked_count"], u64::from(moderator));
        assert_eq!(summary["user_count"], 3);
        assert_eq!(summary["unit_count"], 11);
        assert_eq!(summary["unit_io_count"], 3);
    }
    assert!(c.node.path(a_hash, None).await.is_err());
    assert!(
        a.node
            .request(c_hash, "SearchUsers", json!({"limit":10,"offset":0}))
            .await
            .is_err()
    );
    Ok(())
}

async fn scheduler_pulls_once_publishes_to_the_direct_neighbor_and_stops_when_disabled()
-> Result<()> {
    use std::time::Duration;
    let global = TestNode::new(Some("https://gateway.test")).await?;
    let local = TestNode::new(None).await?;
    local.join(&global, global.serve().await?).await?;
    let source = local.node.fingerprint();
    let Agent::User(owner) = &global.owner else {
        unreachable!()
    };
    let repo = global.db.local_repo(owner.uuid).await?;
    sqlx::query("UPDATE repo SET last_update_datetime=(now() AT TIME ZONE 'UTC')-interval '4 days' WHERE uuid=$1")
        .bind(repo).execute(&global.db.sql).await?;
    global.node.start();
    local.node.start();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if !global.peer(&local).await?.needs_schedule
                && !local.peer(&global).await?.needs_schedule
                && local.imports.load(Ordering::Relaxed) == 1
                && global.node.summary(true).await?["user_count"] == 2
                && local.node.summary(true).await?["user_count"] == 2
            {
                break Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .context("Missing first card or Pull")??;
    for (node, other) in [(&global, &local), (&local, &global)] {
        let (success,scheduled):(i32,bool)=sqlx::query_as(
        "SELECT consecutive_success_count,next_publication_datetime BETWEEN now()-interval '10 seconds' AND now()+interval '1 hour' FROM peers")
        .fetch_one(&node.db.sql).await?;
        assert!(scheduled);
        assert_eq!(success, 1);
        assert!(node.node.connected(other.node.fingerprint()));
        assert_eq!(node.node.summary(true).await?["connected_count"], 1);
        assert!(
            !node
                .db
                .store
                .schedule_publication(node.peer(other).await?.uuid, 3600.)
                .await?
        );
    }
    sqlx::query("INSERT INTO repo (uuid,icon_uuid,platform,repository_url,is_public_repository,branches,is_have_front_unit_yml,create_datetime,last_update_datetime,creator_uuid)
        SELECT gen_random_uuid(),icon_uuid,platform,'https://git.example/group/new.git',true,branches,false,now(),now() AT TIME ZONE 'UTC',creator_uuid FROM repo WHERE uuid=$1")
        .bind(repo).execute(&global.db.sql).await?;
    sqlx::query("UPDATE peers SET next_publication_datetime=now()-interval '1 second'")
        .execute(&global.db.sql)
        .await?;
    global.node.wake();
    tokio::time::timeout(Duration::from_secs(8), async {
        while global.peer(&local).await?.publish_due || local.imports.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    assert_eq!(local.imports.load(Ordering::Relaxed), 2);
    assert_eq!(global.node.summary(true).await?["repo_count"], 2);
    assert_eq!(local.node.summary(true).await?["repo_count"], 0);
    assert_eq!(local.node.summary(true).await?["user_count"], 2);
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=false")
        .execute(&global.db.sql)
        .await?;
    global.node.refresh().await?;
    assert_eq!(global.node.summary(true).await?["connected_count"], 0);
    assert!(global.node.path(source, None).await.is_err());
    local.shutdown.cancel();
    global.shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(local.node.drain(), global.node.drain());
    })
    .await?;
    Ok(())
}
async fn local_instances_exchange_through_two_gateways_with_neighbor_trust() -> Result<()> {
    let b = TestNode::new(Some("https://b.test")).await?;
    let d = TestNode::new(Some("https://d.test")).await?;
    let a = TestNode::new(None).await?;
    let c = TestNode::new(None).await?;
    b.join(&d, d.serve().await?).await?;
    a.join(&b, b.serve().await?).await?;
    c.join(&d, d.serve().await?).await?;

    // Both gateways know the distant origin's key but only trust their neighbors.
    for (node, target, via) in [(&b, &c, &d), (&d, &a, &b), (&a, &c, &d), (&c, &a, &b)] {
        node.db
            .store
            .add_candidate(
                "",
                target.node.fingerprint(),
                &[via.node.fingerprint().into()],
            )
            .await?;
        node.node.verify_remote(&node.peer(target).await?).await?;
        assert_eq!(node.peer(target).await?.trust_status, "Pending");
    }
    a.trust(&c).await?;
    let target = c.node.fingerprint();
    let search = || {
        a.node
            .request(target, "SearchUsers", json!({"limit":10,"offset":0}))
    };
    assert_eq!(search().await.unwrap_err().to_string(), "PeerTrustRequired");
    c.trust(&a).await?;
    let path = a.node.path(target, None).await?;
    assert_eq!(
        path,
        [
            a.node.fingerprint(),
            b.node.fingerprint(),
            d.node.fingerprint(),
            target
        ]
    );
    assert_eq!(search().await?["count"], 1);
    let reply = c
        .node
        .request(a.node.fingerprint(), "GetInstance", c.node.card().await?)
        .await?;
    assert_eq!(reply["state"]["user_count"], 1);
    assert_eq!(b.peer(&c).await?.trust_status, "Pending");
    assert_eq!(d.peer(&a).await?.trust_status, "Pending");
    Ok(())
}
async fn peer_batches_keep_trust_and_clean_up_only_expired_routes() -> Result<()> {
    use crate::use_cases::federation::management::PeerCandidate;
    let db = TestDatabase::new().await?;
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=true")
        .execute(&db.sql)
        .await?;
    let (a, b, c, blocked) = (
        "a".repeat(64),
        "b".repeat(64),
        "c".repeat(64),
        "d".repeat(64),
    );
    let group = [
        PeerCandidate {
            url: "https://first.example".into(),
            hash: &a,
            relays: vec![],
        },
        PeerCandidate {
            url: "https://second.example".into(),
            hash: &b,
            relays: vec![],
        },
        PeerCandidate {
            url: String::new(),
            hash: &c,
            relays: vec![&a, &b],
        },
        PeerCandidate {
            url: String::new(),
            hash: &blocked,
            relays: vec![&b],
        },
    ];
    assert_eq!(db.store.add_candidates(&group).await?, 4);
    assert_eq!(db.store.add_candidates(&group).await?, 0);
    sqlx::query(
        "UPDATE peers SET create_datetime=now()-interval '4 days',
        trust_status=CASE WHEN instance_key_hash=$1 THEN 'Blocked' ELSE trust_status END
        WHERE instance_key_hash<>$2",
    )
    .bind(&blocked)
    .bind(&c)
    .execute(&db.sql)
    .await?;
    let mut expired = db.store.expire_peers().await?;
    expired.sort();
    assert_eq!(expired, vec![a, b]);
    assert!(db.store.expire_peers().await?.is_empty());
    assert!(
        db.store
            .endpoint(&c)
            .await?
            .unwrap()
            .relay_instance_key_hashes
            .is_empty()
    );
    assert_eq!(
        db.store.endpoint(&blocked).await?.unwrap().trust_status,
        "Blocked"
    );
    Ok(())
}

async fn federation_summary_counts_the_current_instance_once() -> Result<()> {
    let node = TestNode::new(None).await?;
    let before = node.node.summary(false).await?;
    assert_eq!(before["user_count"], 1);
    let own = node.node.fingerprint();
    sqlx::query("INSERT INTO peers(uuid,url,trust_status,instance_key_hash,consecutive_success_count,create_datetime)
              VALUES(gen_random_uuid(),'','Trust',$1,0,now())")
        .bind(own).execute(&node.db.sql).await?;
    assert!(
        node.db
            .store
            .set_card(own, node.node.card().await?, None)
            .await?
    );
    assert_eq!(node.node.summary(false).await?, before);
    Ok(())
}
cases! {
    async first_peer_verification_notifies_only_the_active_owner_once,
    async peer_batches_keep_trust_and_clean_up_only_expired_routes,
    async federation_summary_counts_the_current_instance_once,
    async local_instances_exchange_through_two_gateways_with_neighbor_trust,
    async grpc_exchanges_cards_lists_and_signed_search_across_a_gateway,
    async scheduler_pulls_once_publishes_to_the_direct_neighbor_and_stops_when_disabled,
}
