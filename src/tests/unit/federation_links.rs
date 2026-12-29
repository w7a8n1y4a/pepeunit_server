use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use openssl::{
    pkey::{KeyType, PKey},
    rand::rand_bytes,
    sign::Signer,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::{
    devices::{payload::Payload, routing::UnitConversions, topics::Direction},
    federation::links::{DeliveryStatus, Endpoint, LinkRequest, Message, Packet, Proposal},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::security::signatures::Mldsa87;
use crate::use_cases::{
    federation::{
        delivery::{input_wire, outgoing_value},
        links::{api_error, output_schema, verify_owner},
    },
    identity::registration::IdentityEnrollment,
};

fn endpoint(instance: &str, owner: &str) -> Endpoint {
    Endpoint {
        instance_key_hash: instance.repeat(64),
        owner_key_hash: owner.to_owned(),
        unit_uuid: Uuid::new_v4(),
        unit_io_uuid: Uuid::new_v4(),
    }
}

async fn federation_link_signature_binds_both_endpoints_and_exact_payload_bytes() -> Result<()> {
    let mut seed = [0u8; 32];
    rand_bytes(&mut seed)?;
    let key = PKey::private_key_from_seed(None, KeyType::ML_DSA_87, None, &seed)?;
    let public = STANDARD.encode(key.raw_public_key()?);
    let hash = Mldsa87.canonical_key(&public)?.digest;
    let proposal = Proposal {
        initiator: Direction::Output,
        proposal_uuid: Uuid::new_v4(),
        output: endpoint("a", &hash),
        input: endpoint("b", &"d".repeat(64)),
    };
    let payload = serde_json::to_string(&proposal)?;
    assert_eq!(Proposal::parse(&payload)?, proposal);
    let signature =
        STANDARD.encode(Signer::new_without_digest(&key)?.sign_oneshot_to_vec(payload.as_bytes())?);
    verify_owner(&Mldsa87, &hash, &public, &payload, &signature).await?;
    for bad in [format!("{public} "), "invalid".to_owned(), "x".repeat(4097)] {
        assert_eq!(
            verify_owner(&Mldsa87, &hash, &bad, &payload, &signature)
                .await
                .unwrap_err()
                .to_string(),
            "OwnerVerificationFailed"
        );
    }
    for bad in [
        String::new(),
        "!".repeat(signature.len()),
        signature[4..].to_owned(),
    ] {
        assert_eq!(
            verify_owner(&Mldsa87, &hash, &public, &payload, &bad)
                .await
                .unwrap_err()
                .to_string(),
            "InvalidSignature"
        );
    }
    for changed in [
        format!("{payload} "),
        payload.replace(
            &proposal.input.unit_uuid.to_string(),
            &Uuid::new_v4().to_string(),
        ),
    ] {
        assert!(
            verify_owner(&Mldsa87, &hash, &public, &changed, &signature)
                .await
                .is_err()
        );
    }
    assert!(
        verify_owner(
            &Mldsa87,
            &proposal.input.owner_key_hash,
            &public,
            &payload,
            &signature
        )
        .await
        .is_err()
    );
    assert!(Proposal::parse(&payload.replace(&proposal.input.owner_key_hash, "")).is_err());
    let local = payload.replace(
        &proposal.input.instance_key_hash,
        &proposal.output.instance_key_hash,
    );
    assert!(Proposal::parse(&local)?.internal());
    assert!(Proposal::parse(&local.replace(&proposal.input.owner_key_hash, &hash)).is_err());
    Ok(())
}

fn federation_proposal_rejects_malformed_identifiers_unknown_fields_and_oversize_payloads()
-> Result<()> {
    let proposal = Proposal {
        initiator: Direction::Output,
        proposal_uuid: Uuid::new_v4(),
        output: endpoint("a", &"c".repeat(64)),
        input: endpoint("b", &"d".repeat(64)),
    };
    let value = serde_json::to_value(&proposal)?;
    assert!(value.get("initiator").is_none());
    let mut reverse = value.clone();
    reverse["initiator"] = json!("Output");
    assert!(Proposal::parse(&reverse.to_string()).is_err());
    reverse["initiator"] = json!("Input");
    let parsed = Proposal::parse(&reverse.to_string())?;
    assert_eq!(parsed.initiator, Direction::Input);
    assert_eq!(parsed.recipient(), Direction::Output);
    reverse["output"]["instance_key_hash"] = reverse["input"]["instance_key_hash"].clone();
    assert!(Proposal::parse(&reverse.to_string()).is_err());
    for side in ["input", "output"] {
        for field in ["unit_uuid", "unit_io_uuid"] {
            let mut bad = value.clone();
            bad[side][field] = json!(Uuid::nil());
            assert!(Proposal::parse(&bad.to_string()).is_err());
        }
        for field in ["owner_key_hash", "instance_key_hash"] {
            for hash in [
                "a".repeat(63),
                "G".repeat(64),
                "A".repeat(64),
                "f".repeat(65),
            ] {
                let mut bad = value.clone();
                bad[side][field] = json!(hash);
                assert!(Proposal::parse(&bad.to_string()).is_err());
            }
        }
        let mut extra = value.clone();
        extra[side]["other"] = json!(true);
        assert!(Proposal::parse(&extra.to_string()).is_err());
    }
    let mut invalid = value.clone();
    invalid["proposal_uuid"] = json!(Uuid::nil());
    assert!(Proposal::parse(&invalid.to_string()).is_err());
    let serialized = value.to_string();
    let padded = format!("{serialized:<4096}");
    assert_eq!(Proposal::parse(&padded)?, proposal);
    assert_eq!(
        Proposal::parse(&format!("{padded} "))
            .unwrap_err()
            .to_string(),
        "InvalidFrame"
    );
    let contract = json!({"stage":"Contract","proposal_uuid":proposal.proposal_uuid,"input_signature":"signature"});
    assert!(serde_json::from_value::<LinkRequest>(contract.clone()).is_ok());
    for field in ["output_declaration", "contract", "payload", "status"] {
        let mut mixed = contract.clone();
        mixed[field] = json!(true);
        assert!(serde_json::from_value::<LinkRequest>(mixed).is_err());
    }
    Ok(())
}

fn federation_packets_enforce_ttl_clock_skew_route_and_ids_for_data_and_ack() -> Result<()> {
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    for message in [
        Message::Data {
            value: json!(false),
        },
        Message::Ack {
            status: DeliveryStatus::Success,
        },
    ] {
        let packet = Packet {
            protocol_version: "V1".into(),
            route: vec![a.clone(), b.clone()],
            message_uuid: Uuid::new_v4(),
            proposal_uuid: Uuid::new_v4(),
            issued_at: 1000,
            expires_at: 21000,
            message,
        };
        packet.verify(&b, 990, 10)?;
        packet.verify(&b, 20999, 10)?;
        assert_eq!(
            packet.verify(&b, 989, 10).unwrap_err().to_string(),
            "InvalidPacketTime"
        );
        assert_eq!(
            packet.verify(&b, 21000, 1000).unwrap_err().to_string(),
            "PacketExpired"
        );
        for (start, end) in [
            (1000, 1000),
            (1000, 999),
            (1000, 21001),
            (i64::MIN, i64::MAX),
        ] {
            let mut invalid = packet.clone();
            invalid.issued_at = start;
            invalid.expires_at = end;
            assert_eq!(
                invalid.verify(&b, 1000, 10).unwrap_err().to_string(),
                "InvalidPacketTime"
            );
        }
        for (field, value) in [
            ("proposal_uuid", json!(Uuid::nil())),
            ("message_uuid", json!(Uuid::nil())),
            ("protocol_version", json!("V2")),
            ("route", json!([])),
            ("route", json!([b])),
            ("route", json!([a, b, a, b])),
            (
                "route",
                json!([a, "c".repeat(64), "d".repeat(64), "e".repeat(64), b]),
            ),
        ] {
            let mut invalid = serde_json::to_value(&packet)?;
            invalid[field] = value;
            let invalid = serde_json::from_value::<Packet>(invalid)?;
            assert_eq!(
                invalid.verify(&b, 1000, 10).unwrap_err().to_string(),
                "InvalidFrame"
            );
        }
        let mut mixed = serde_json::to_value(&packet)?;
        mixed["status"] = json!("Success");
        mixed["value"] = json!(false);
        assert!(serde_json::from_value::<Packet>(mixed).is_err());
    }
    Ok(())
}

fn federation_packet_retries_change_only_the_middle_of_the_route() -> Result<()> {
    let packet = Packet {
        protocol_version: "V1".into(),
        route: vec!["a".repeat(64), "b".repeat(64), "c".repeat(64)],
        message_uuid: Uuid::new_v4(),
        proposal_uuid: Uuid::new_v4(),
        issued_at: 100,
        expires_at: 20_100,
        message: Message::Data { value: json!(true) },
    };
    let local = "c".repeat(64);
    packet.verify(&local, 150, 20)?;
    assert!(packet.verify(&local, 79, 20).is_err());
    assert!(packet.verify(&local, 20_100, 20).is_err());
    assert!(packet.verify(&packet.route[0], 110, 20).is_err());
    let json = serde_json::to_value(&packet)?;
    assert_eq!(json["type"], "Data");
    assert_eq!(json["value"], true);
    let mut retry: Packet = serde_json::from_value(json)?;
    retry.route[1] = "d".repeat(64);
    assert!(retry.matches_retry(&packet));
    retry.route.remove(1);
    assert!(retry.matches_retry(&packet));
    for (field, value) in [
        ("message_uuid", json!(Uuid::new_v4())),
        ("proposal_uuid", json!(Uuid::new_v4())),
        ("protocol_version", json!("V2")),
        ("issued_at", json!(101)),
        ("expires_at", json!(20101)),
        ("route", json!(["d".repeat(64), local])),
        ("route", json!(["a".repeat(64), "e".repeat(64)])),
    ] {
        let mut invalid = serde_json::to_value(&packet)?;
        invalid[field] = value;
        assert!(!serde_json::from_value::<Packet>(invalid)?.matches_retry(&packet));
    }
    retry.route.insert(1, "d".repeat(64));
    retry.message = Message::Data {
        value: Value::Bool(false),
    };
    assert!(!retry.matches_retry(&packet));
    retry.route[1] = local.clone();
    assert!(retry.verify(&local, 101, 20).is_err());
    Ok(())
}

fn federation_payload_validates_selected_input_limits_and_binary_data() -> Result<()> {
    let uuid = Uuid::new_v4();
    let output = output_schema(
        &json!({"type":"object","codec":"json","routing":"selected-link","fields":{
            "input_uuid":{"type":"string","format":"uuid"},"data":{"type":"int","default":123,"secret":true}
        }}),
    )?;
    let wire_schema = serde_json::to_value(&output)?;
    assert!(wire_schema["fields"]["data"].get("default").is_none());
    assert!(wire_schema["fields"]["data"].get("secret").is_none());
    let input = output_schema(&json!({"type":"int","codec":"json","max":10}))?;
    let units = UnitConversions::default();
    let selected = |endpoint, data| {
        input_wire(
            &output,
            &input,
            uuid,
            &json!({"input_uuid":endpoint,"data":data}),
            &units,
        )
    };
    assert_eq!(selected(uuid, 9)?, "9");
    assert!(selected(uuid, 11).is_err());
    assert!(selected(Uuid::new_v4(), 5).is_err());
    let binary = output_schema(&json!({"type":"bytes","codec":"raw"}))?;
    let payload = outgoing_value(&Payload::Raw(vec![255u8, 0, 17].into()));
    assert_eq!(
        &input_wire(&binary, &binary, uuid, &payload, &units)?[..],
        &[255, 0, 17]
    );
    Ok(())
}

fn federation_payload_checks_utf8_base64_and_both_schema_limits() -> Result<()> {
    let uuid = Uuid::new_v4();
    let units = UnitConversions::default();
    let text = output_schema(&json!({"type":"string","codec":"utf8","max_length":5}))?;
    let narrow = output_schema(&json!({"type":"string","codec":"json","max_length":3}))?;
    let wire = outgoing_value(&Payload::Text("лам".into()));
    assert_eq!(input_wire(&text, &narrow, uuid, &wire, &units)?, "\"лам\"");
    for invalid in [json!("abcd"), json!(false), json!("a\u{0}")] {
        assert!(input_wire(&text, &narrow, uuid, &invalid, &units).is_err());
    }
    assert!(input_wire(&narrow, &text, uuid, &json!("abcd"), &units).is_err());
    let bytes = output_schema(&json!({"type":"bytes","codec":"raw","max_bytes":2}))?;
    for invalid in [json!("not base64"), json!("AQID"), json!([1, 2])] {
        assert!(input_wire(&bytes, &bytes, uuid, &invalid, &units).is_err());
    }
    assert_eq!(
        output_schema(&json!({"type":"bool","codec":"json","label":"x".repeat(65536)}))
            .unwrap_err()
            .to_string(),
        "InvalidFrame"
    );
    assert_eq!(
        output_schema(&json!({"type":"bool","codec":"unknown"}))
            .unwrap_err()
            .to_string(),
        "UnitYamlIncompatible"
    );
    Ok(())
}

fn federation_link_errors_keep_public_codes_and_do_not_expose_internal_failures() {
    for (message, code) in [
        ("InvalidSignature", ErrorCode::AccessSignatureMismatch),
        (
            "OwnerVerificationFailed",
            ErrorCode::AccessSignatureMismatch,
        ),
        ("AccessNotCreator", ErrorCode::AccessNotCreator),
        ("ProposalConflict", ErrorCode::LinkExists),
        ("ProposalNotFound", ErrorCode::LinkNotFound),
        ("UnitYamlIncompatible", ErrorCode::LinkIncompatible),
        ("PeerTrustRequired", ErrorCode::PeerCollectionTrust),
        ("RequestTimeout", ErrorCode::PeerCollectionFailed),
        ("OwnerKeyRequired", ErrorCode::PeerCollectionFailed),
        ("FederationDisabled", ErrorCode::FeatureDisabled),
    ] {
        let error = api_error(anyhow::anyhow!(message));
        assert_eq!(error.error_code(), Some(code.number()));
    }
    assert!(
        api_error(anyhow::anyhow!("database unavailable"))
            .error_code()
            .is_none()
    );
}

unit_cases! {
    async federation_link_signature_binds_both_endpoints_and_exact_payload_bytes,
    sync federation_proposal_rejects_malformed_identifiers_unknown_fields_and_oversize_payloads,
    sync federation_packets_enforce_ttl_clock_skew_route_and_ids_for_data_and_ack,
    sync federation_packet_retries_change_only_the_middle_of_the_route,
    sync federation_payload_validates_selected_input_limits_and_binary_data,
    sync federation_payload_checks_utf8_base64_and_both_schema_limits,
    sync federation_link_errors_keep_public_codes_and_do_not_expose_internal_failures,
}
