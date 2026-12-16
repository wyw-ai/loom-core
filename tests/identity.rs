use anyhow::Result;
use loom_core::{
    db::Connection,
    journal::Journal,
    wire::{ActorRef, Envelope, InvocationContext, Peer},
};
use serde_json::{Value, json};

const VALID: &str = include_str!("fixtures/invocation.valid.jsonl");
const INVALID: &str = include_str!("fixtures/invocation.invalid.jsonl");

fn command(invocation: &str) -> Result<Envelope> {
    let raw = [
        r#"{"v":1,"kind":"command","type":"publish","schema_version":1,"realm":"office","from":"relay","to":"publisher","message_id":"m","request_id":"r","created_at":"2026-12-13T01:00:00Z","deadline":"2026-12-13T01:00:30Z","payload":{"invocation":"#,
        invocation,
        r#", "arguments":{"caller":"other"}}}"#,
    ].concat();
    Envelope::decode(raw.as_bytes())
}

#[test]
fn invocation_wire() -> Result<()> {
    let sender = Peer::new("office", "relay", "publisher", b"unit-test")?;
    let receiver = Peer::new("office", "publisher", "relay", b"unit-test")?;
    let schema = jsonschema::validator_for(&serde_json::from_str(include_str!(
        "../docs/spec/identity.v1.schema.json"
    ))?)?;
    let mut valid = Vec::new();
    for line in VALID.lines() {
        let value: Value = serde_json::from_str(line)?;
        assert!(schema.is_valid(&value));
        let context: InvocationContext = serde_json::from_str(line)?;
        assert_eq!(serde_json::to_value(&context)?, value);
        let cmd = command(line)?;
        let (raw, mac) = sender.sign(&cmd)?;
        let verified = receiver.verify(&raw, &mac)?;
        assert_eq!(verified.require_invocation()?, context);
        valid.push(context);
    }
    assert_eq!(valid[1], valid[2]);
    assert_ne!(valid[3].caller, valid[4].caller);
    for line in INVALID.lines() {
        assert!(
            serde_json::from_str::<InvocationContext>(line).is_err(),
            "{line}"
        );
        assert!(command(line).is_err(), "{line}");
    }
    let system = sender.command(
        "read",
        "r",
        None,
        "2099-01-01T00:00:00Z",
        json!({"arguments":{"invocation":valid[0]}}),
    )?;
    let (raw, mac) = sender.sign(&system)?;
    let verified = receiver.verify(&raw, &mac)?;
    assert!(verified.invocation()?.is_none());
    assert!(verified.require_invocation().is_err());
    let receipt = verified.receipt(1, "succeeded", json!({"invocation":valid[0]}))?;
    assert!(receipt.require_invocation().is_err());
    Ok(())
}

#[test]
fn binding_requires_both_actors() -> Result<()> {
    let caller = ActorRef::new("automation.office", "rule-17")?;
    let subject = ActorRef::new("one.canfuu", "jev")?;
    let other = ActorRef::new("another.issuer", "jev")?;
    assert!(ActorRef::new("one", "x y").is_err());
    assert!(
        serde_json::from_str::<ActorRef>(r#"{"issuer":"one","subject":"x","subject":"jev"}"#)
            .is_err()
    );
    for line in VALID.lines().take(2) {
        let ctx: InvocationContext = serde_json::from_str(line)?;
        let target = ctx.on_behalf_of.as_ref().map(|_| &subject);
        assert_eq!(ctx.bound_actor(&caller, target)?, target.unwrap_or(&caller));
        assert!(
            ctx.bound_actor(&ActorRef::new("automation.office", "Rule-17")?, target)
                .is_err()
        );
        for delegated in [None, Some(&subject), Some(&other), ctx.initiator.as_ref()] {
            if delegated != target {
                assert!(ctx.bound_actor(&caller, delegated).is_err());
            }
        }
    }
    Ok(())
}

#[test]
fn replay_binds_the_whole_invocation() -> Result<()> {
    let mut c = Connection::open_in_memory()?;
    let journal = Journal::attach(&mut c, "test")?;
    let mut cases = VALID.lines().skip(1);
    let first = command(cases.next().unwrap())?;
    assert!(journal.register(&c, &first, "principal")?);
    assert!(!journal.register(&c, &command(cases.next().unwrap())?, "principal")?);
    for key in ["caller", "on_behalf_of", "initiator"] {
        let mut changed = (*first).clone();
        changed["message_id"] = json!("new");
        changed["payload"]["invocation"][key]["subject"] = json!("changed");
        assert!(
            journal
                .register(&c, &Envelope::new(changed.clone())?, "principal")
                .is_err()
        );
        if key != "caller" {
            changed["payload"]["invocation"]
                .as_object_mut()
                .unwrap()
                .remove(key);
            assert!(
                journal
                    .register(&c, &Envelope::new(changed)?, "principal")
                    .is_err()
            );
        }
    }
    Ok(())
}
