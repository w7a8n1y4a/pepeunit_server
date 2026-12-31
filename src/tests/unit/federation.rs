use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::interface_adapters::federation::{Identity, InviteCache};
use crate::use_cases::federation::protocol::{
    Command, Page, Search, Timing, check_versions, fingerprint_valid, public_address, route_index,
};

fn federation_key_requires_explicit_creation_and_preserves_existing_files() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("federation/identity.pem");
    let error = Identity::load(&path).err().expect("Missing key accepted");
    assert!(error.to_string().contains("make federation-key"));
    assert!(!path.parent().unwrap().exists());
    std::thread::scope(|scope| -> Result<()> {
        let a = scope.spawn(|| Identity::generate(&path));
        let b = scope.spawn(|| Identity::generate(&path));
        assert_ne!(a.join().unwrap()?, b.join().unwrap()?);
        Ok(())
    })?;
    let identity = Identity::load(&path)?;
    let pem = std::fs::read(&path)?;
    assert!(pem.starts_with(b"-----BEGIN PRIVATE KEY-----"));
    assert!(!Identity::generate(&path)?);
    assert!(pem == std::fs::read(&path)?);
    assert_eq!(identity.hash, Identity::load(&path)?.hash);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        assert_eq!(path.metadata()?.permissions().mode() & 0o777, 0o600);
        let alias = dir.path().join("alias.pem");
        symlink(&path, &alias)?;
        assert!(Identity::generate(&alias).is_err());
        assert!(alias.is_symlink() && std::fs::read(&path)? == pem);
        let missing = dir.path().join("missing.pem");
        let dangling = dir.path().join("dangling.pem");
        symlink(&missing, &dangling)?;
        assert!(Identity::generate(&dangling).is_err());
        assert!(dangling.is_symlink() && !missing.exists());
    }
    let invalid = dir.path().join("invalid.pem");
    for data in ["", "invalid private key"] {
        std::fs::write(&invalid, data)?;
        assert!(Identity::load(&invalid).is_err());
        assert!(Identity::generate(&invalid).is_err());
        assert_eq!(std::fs::read_to_string(&invalid)?, data);
    }
    Ok(())
}

fn federation_invites_are_single_use_per_issuer_until_expiry() -> Result<()> {
    let cache = InviteCache::new(0, 1000);
    let id = Uuid::new_v4();
    let accept = || cache.register(("a".into(), id), 100, 110, 100_000).is_ok();
    std::thread::scope(|scope| {
        let first = scope.spawn(accept);
        let second = scope.spawn(accept);
        assert_ne!(first.join().unwrap(), second.join().unwrap());
    });
    cache.register(("b".into(), id), 100, 110, 100_000)?;
    cache.expire(109_999);
    assert!(cache.register(("a".into(), id), 100, 110, 109_999).is_err());
    cache.expire(110_000);
    assert!(cache.register(("a".into(), id), 100, 110, 110_000).is_err());
    assert!(cache.register(("a".into(), id), 100, 110, 109_999).is_err());
    cache.register(("a".into(), id), 110, 120, 110_000)?;
    Ok(())
}

fn federation_invites_exclude_the_restart_window() -> Result<()> {
    let cache = InviteCache::new(100_400, 1000);
    let key = ("a".into(), Uuid::new_v4());
    for iat in [100, 101] {
        assert!(cache.register(key.clone(), iat, iat + 10, 102_000).is_err());
    }
    cache.register(key, 102, 112, 102_000)?;
    Ok(())
}

fn federation_accepts_only_https_origins_for_global_peers() -> Result<()> {
    assert_eq!(
        public_address("https://INSTANCE.example:443/")?,
        "https://instance.example"
    );
    assert_eq!(
        public_address("https://instance.example:8443")?,
        "https://instance.example:8443"
    );
    for invalid in [
        "http://instance.example",
        "https://localhost",
        "https://node.localhost",
        "https://instance.example:0",
        "https://user@example.com",
        "https://instance.example?query",
        "https://instance.example#section",
        "https://instance.example/api/v1/instance",
        "https://instance.example/proxy/..",
        " https://instance.example",
        "https://instance.example\\path",
    ] {
        assert!(public_address(invalid).is_err(), "{invalid}");
    }
    Ok(())
}

fn federation_commands_bind_list_and_search_fields() -> Result<()> {
    use Command::*;
    for command in [
        GetInstance,
        ListPeers,
        ListRepositories,
        SearchUsers,
        SearchUnits,
        ListUnitIO,
        NegotiateUnitIOLink,
        VerifyPeer,
    ] {
        assert_eq!(Command::parse(command.name())?, command);
    }
    assert!(Command::parse("Unknown").is_err());
    assert_eq!(ListPeers.list_field(), Some("peers"));
    assert_eq!(ListRepositories.list_field(), Some("repos"));
    assert_eq!(SearchUnits.list_field(), None);
    let account = json!({"limit": 50,"offset": 4,"hash_public_key":"a".repeat(64)});
    let units = json!({"limit":30,"offset":3,"creator_uuid":Uuid::new_v4(),"unit_io_uuids":[Uuid::new_v4()]});
    assert_eq!(Search::parse(SearchUsers, account.clone())?.offset, 4);
    assert_eq!(Search::parse(SearchUnits, units.clone())?.limit, 30);
    assert!(Search::parse(SearchUsers, units).is_err());
    assert!(Search::parse(SearchUnits, account).is_err());
    for input in [
        json!({"limit":51,"offset":0}),
        json!({"limit":1,"offset":-1}),
        json!({"limit":1,"offset":0,"uuids":[]}),
        json!({"limit":1,"offset":0,"uuids":vec![Uuid::new_v4();51]}),
        json!({"limit":1,"offset":0,"page":10}),
        json!({"limit":1,"offset":0,"search_string":"s".repeat(257)}),
        json!({"limit":1,"offset":0,"hash_public_key":"z".repeat(64)}),
    ] {
        assert!(Search::parse(SearchUsers, input).is_err());
    }
    Ok(())
}

fn federation_list_pagination_uses_the_returned_size_and_total_count() -> Result<()> {
    let mut offset = 0usize;
    for (length, next) in [(50, 50), (30, 80), (2, 82)] {
        let page = Page::from_request(json!({"limit":50,"offset":offset}))?;
        offset = page.validate(82, length)?;
        assert_eq!(offset, next);
    }
    assert_eq!(
        Page {
            limit: 50,
            offset: 0
        }
        .validate(0, 0)?,
        0
    );
    for input in [
        json!({"limit":0,"offset":0}),
        json!({"limit":51,"offset":0}),
        json!({"limit":10,"offset":-1}),
        json!({"limit":1}),
        json!({"limit":1,"page":1,"offset":0}),
    ] {
        assert!(Page::from_request(input).is_err());
    }
    let page = Page {
        limit: 30,
        offset: 20,
    };
    assert!(page.validate(80, 0).is_err());
    assert!(page.validate(80, 31).is_err());
    assert!(page.validate(27, 8).is_err());
    assert!(
        Page {
            limit: 1,
            offset: usize::MAX
        }
        .validate(usize::MAX, 1)
        .is_err()
    );
    Ok(())
}

fn federation_routes_check_the_previous_hop_and_reject_loops() -> Result<()> {
    let [a, b, c, d, e] = ["a", "b", "c", "d", "e"].map(|v| v.repeat(64));
    let path = [a.clone(), b.clone(), c.clone(), d.clone()];
    assert_eq!(route_index(&path, &b, &a)?, 1);
    assert_eq!(route_index(&path, &d, &c)?, 3);
    assert!(route_index(&path, &d, &a).is_err());
    assert!(route_index(&path, &a, &d).is_err());
    assert!(route_index(&path, &e, &b).is_err());
    assert!(route_index(&[a.clone(), b.clone(), a.clone()], &b, &a).is_err());
    assert!(route_index(&[a.clone(), b.clone(), c, d, e], &b, &a).is_err());
    assert!(!fingerprint_valid(&"A".repeat(64)));
    assert!(!fingerprint_valid(&"0".repeat(63)));
    assert!(!fingerprint_valid(&"z".repeat(64)));
    Ok(())
}

fn federation_instance_cards_validate_versions_counters_and_clock_skew() -> Result<()> {
    let timing = Timing {
        enabled: true,
        grpc_timeout: 10.,
        unit_io_ttl: 20.,
        ntp_tolerance: 0.5,
        federation_publication_interval: 28800.,
    };
    let now = 1_800_000_000_000i64;
    let card = |age: i64| {
        json!({
            "time":{"instance_datetime":DateTime::<Utc>::from_timestamp_millis(now-age).unwrap().to_rfc3339()},
            "instance":{"version":"1.7.0","license":"AGPL","feature_flags":{},"settings":{},
                "supported_protocol_versions":["1.7.0"],"deprecated_protocol_versions":[]},
            "state":{"user_count":3,"repo_count":2,"unit_count":1,"unit_io_count":6,
                "internal_link_count":1,"external_link_count":2,"trust_peer_count":1},
            "image_bin":""
        })
    };
    for age in [-500, 0, 10_000] {
        assert_eq!(timing.check_card(&card(age), now)?, now - age);
    }
    for age in [-501, 10_001] {
        assert!(timing.check_card(&card(age), now).is_err());
    }
    for bad in [Value::Null, json!(-1), json!(i64::MAX), json!("2")] {
        let mut snapshot = card(1);
        snapshot["state"]["repo_count"] = bad;
        assert!(timing.check_card(&snapshot, now).is_err());
    }
    assert!(check_versions(&[], &[]).is_err());
    assert!(check_versions(&["1.7.0".into()], &["1.8.0".into()]).is_err());
    check_versions(&["1.7.0".into(), "1.8.0".into()], &["1.7.0".into()])?;
    Ok(())
}

fn dashboard_preserves_only_valid_daily_bonuses_from_billing_peers() {
    use crate::entities::federation::{Peer, PeerTrust};
    use crate::use_cases::instances::public_dashboard::DashboardInstance;

    for (enabled, bonus, expected) in [
        (
            true,
            json!("12345678901234567890"),
            Some("12345678901234567890"),
        ),
        (true, json!("0"), Some("0")),
        (false, json!("25"), None),
        (true, json!("1.5"), None),
        (true, json!("9".repeat(79)), None),
        (true, Value::Null, None),
    ] {
        let mut peer = Peer::new("https://example.test".into(), PeerTrust::Trust, Utc::now());
        peer.state = Some(serde_json::Map::from_iter([(
            "instance".into(),
            json!({
                "feature_flags": {"pu_ff_billing_enable": enabled},
                "settings": {"billing_daily_bonus_wei": bonus}
            }),
        )]));
        let row = DashboardInstance::from(peer);
        assert_eq!(row.billing_daily_bonus_wei.as_deref(), expected);
    }
}

unit_cases! {
    sync dashboard_preserves_only_valid_daily_bonuses_from_billing_peers,
    sync federation_key_requires_explicit_creation_and_preserves_existing_files,
    sync federation_invites_are_single_use_per_issuer_until_expiry,
    sync federation_invites_exclude_the_restart_window,
    sync federation_accepts_only_https_origins_for_global_peers,
    sync federation_commands_bind_list_and_search_fields,
    sync federation_list_pagination_uses_the_returned_size_and_total_count,
    sync federation_routes_check_the_previous_hop_and_reject_loops,
    sync federation_instance_cards_validate_versions_counters_and_clock_skew,
}
