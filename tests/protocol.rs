use anyhow::Result;
use loom_core::{
    bus::Link,
    db::{Connection, Postgres, TransactionBehavior},
    journal::{Journal, Progress},
    wire::{Envelope, Peer},
};
use serde_json::json;
use uuid::Uuid;

fn peers() -> Result<(Peer, Peer)> {
    Ok((
        Peer::new("unit", "sender", "receiver", b"unit-test")?,
        Peer::new("unit", "receiver", "sender", b"unit-test")?,
    ))
}
#[test]
fn signed_protocol_rejects_wrong_peers_and_malformed_values() -> Result<()> {
    let (a, b) = peers()?;
    let e = a.command(
        "read",
        "1",
        Some("target"),
        "2099-01-01T00:00:00Z",
        json!({"message":"中文"}),
    )?;
    let (body, tag) = a.sign(&e)?;
    assert_eq!(b.verify(&body, &tag)?, e);
    assert!(a.verify(&body, &tag).is_err());
    assert!(b.verify(&body, &"0".repeat(64)).is_err());
    for change in [
        json!({"v":2}),
        json!({"payload":{"id":9007199254740992_u64}}),
        json!({"kind":"receipt"}),
        json!({"seq":1}),
        json!({"a":true}),
        json!({"created_at":"badZ"}),
    ] {
        let mut v = (*e).clone();
        v.as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        assert!(Envelope::new(v).is_err());
    }
    let duplicate = e
        .to_string()
        .replace("\"message\":", "\"message\":null,\"message\":");
    assert!(Envelope::decode(duplicate.as_bytes()).is_err());
    Ok(())
}

fn exercise(mut c: Connection, mut other: Connection) -> Result<()> {
    let a = Journal::attach(&mut c, "one")?;
    let b = Journal::attach(&mut other, "one")?;
    assert_ne!(a.instance(), b.instance());
    a.append(&c, "rollback", &json!({"test":true}))?;
    assert!(
        a.once(&c, "cancelled", "rollback", |tx| {
            a.append(tx, "only_if_committed", &json!({}))?;
            anyhow::bail!("abort")
        })
        .is_err()
    );
    assert!(b.get(&other, "only_if_committed").is_err());
    assert!(b.once(&other, "cancelled", "rollback", |_| Ok(()))?);
    a.published(&c, "rollback")?;
    for sub in ["sub", "sub2"] {
        assert!(a.once(&c, sub, "rollback", |_| Ok(()))?);
    }
    let isolated = Journal::attach(&mut c, "two")?;
    c.execute_batch("CREATE TABLE test_count(n INTEGER);INSERT INTO test_count VALUES(0)")?;
    for commit in [false, true] {
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("UPDATE test_count SET n=n+1", [])?;
        a.append(&tx, "first", &json!({"n":1}))?;
        if commit {
            tx.commit()?
        }
        assert_eq!(b.unpublished(&other, 1)?.len(), commit as usize);
    }
    assert_eq!(
        other.query_row("SELECT n FROM test_count", [], |r| r.get::<_, i64>(0))?,
        1
    );
    assert!(isolated.get(&c, "first").is_err());
    assert_eq!(b.available(&other, "sub", 1)?, ["first"]);
    for commit in [false, true] {
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        assert!(a.once(&tx, "sub", "first", |tx| {
            assert!(a.available(tx, "sub", 1)?.is_empty());
            tx.execute("UPDATE test_count SET n=n+1", [])?;
            Ok(())
        })?);
        if commit {
            tx.commit()?
        }
    }
    assert!(!b.once(&other, "sub", "first", |_| panic!())?);
    assert_eq!(b.available(&other, "sub2", 1)?, ["first"]);
    b.advance(&other, "sub", "p", "v1", 0, 1)?;
    assert!(b.advance(&other, "sub", "p", "v1", 2, 3).is_err());
    let (peer, _) = peers()?;
    let cmd = peer.command(
        "operation",
        "r",
        Some("opaque"),
        "2099-01-01T00:00:00Z",
        json!({"number":12}),
    )?;
    let lease = a.acquire(&c, "unit", "receiver", "opaque", 10000)?.unwrap();
    assert!(
        b.acquire(&other, "unit", "receiver", "opaque", 1000)?
            .is_none()
    );
    assert!(a.register(&c, &cmd, "caller")?);
    assert!(!b.register(&other, &cmd, "caller")?);
    assert!(!a.eligible(&c, &cmd, None, None)?);
    assert!(a.dispatch(&c, &cmd, "caller", "attempt", Some(&lease), Some("opaque"))?);
    assert!(a.renew(&c, &lease, 0)?);
    let new = b
        .acquire(&other, "unit", "receiver", "opaque", 10000)?
        .unwrap();
    assert!(new.generation > lease.generation);
    assert!(!a.renew(&c, &lease, 1000)?);
    assert!(!a.eligible(&c, &cmd, Some(&lease), Some("opaque"))?);
    assert!(!b.dispatch(&other, &cmd, "caller", "after", Some(&new), Some("opaque"))?);
    let conflict = peer.command(
        "operation",
        "r",
        Some("opaque"),
        "2099-01-01T00:00:00Z",
        json!({"number":13}),
    )?;
    assert!(b.register(&other, &conflict, "caller").is_err());
    a.enqueue(&c, &cmd)?;
    assert_eq!(b.pending(&other, &peer.stream(true), 10)?, [cmd.clone()]);
    b.sent(&other, &cmd)?;
    assert!(a.pending(&c, &peer.stream(true), 10)?.is_empty());
    assert!(b.receive(&other, &cmd)?);
    assert!(!a.receive(&c, &cmd)?);
    let reply = cmd.receipt(2, "unknown", json!({}))?;
    assert_eq!(b.receipt(&other, &reply, "other")?, Progress::Orphan);
    assert_eq!(a.receipt(&c, &reply, "caller")?, Progress::Updated);
    assert_eq!(b.receipt(&other, &reply, "caller")?, Progress::Duplicate);
    assert_eq!(
        a.receipt(&c, &cmd.receipt(1, "progress", json!({}))?, "caller")?,
        Progress::Stale
    );
    assert_eq!(
        a.receipt(&c, &cmd.receipt(3, "succeeded", json!({}))?, "caller")?,
        Progress::Updated
    );
    assert_eq!(
        a.receipt(&c, &cmd.receipt(4, "failed", json!({}))?, "caller")?,
        Progress::Conflict
    );
    Ok(())
}

#[test]
fn sqlite_transactions() -> Result<()> {
    let d = tempfile::tempdir()?;
    let path = d.path().join("test.db");
    exercise(Connection::open(&path)?, Connection::open(&path)?)?;
    let (j, c) = Journal::open(path, "one")?;
    assert!(j.available(&c, "sub", 10)?.is_empty());
    assert_eq!(j.get(&c, "first")?, json!({"n":1}));
    Ok(())
}
#[test]
#[ignore = "requires LOOM_TEST_PG"]
fn postgres_transactions() -> Result<()> {
    let pool = Postgres::new(&std::env::var("LOOM_TEST_PG")?, &Uuid::new_v4().to_string())?;
    exercise(pool.connect()?, pool.connect()?)
}
#[tokio::test]
#[ignore = "requires LOOM_TEST_REDIS and Go peer binary LOOM_TEST_PEER"]
async fn go_protocol() -> Result<()> {
    let redis = std::env::var("LOOM_TEST_REDIS")?;
    let realm = Uuid::new_v4().simple().to_string();
    let key = "01234567890123456789012345678901";
    let mut child = tokio::process::Command::new(std::env::var("LOOM_TEST_PEER")?)
        .env("LOOM_REDIS_URL", &redis)
        .env("LOOM_REALM", &realm)
        .env("LOOM_ENDPOINT", "echo")
        .env("LOOM_PEER", "client")
        .env("LOOM_CORE_KEY", key)
        .env("LOOM_INTEROP_REVERSE", "1")
        .kill_on_drop(true)
        .spawn()?;
    let mut link = Link::new(&redis, Peer::new(&realm, "client", "echo", key.as_bytes())?)?;
    let cmd = link.peer.command(
        "example",
        "id",
        Some("opaque"),
        "2099-01-01T00:00:00Z",
        json!({"a":"中文"}),
    )?;
    link.publish(&cmd).await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(frame) = link.receive().await?.into_iter().next() {
                let reply = frame.envelope?;
                assert_eq!(reply["request_id"], "id");
                assert_eq!(reply["status"], "succeeded");
                assert_eq!(reply["payload"], cmd["payload"]);
                link.ack(&frame.id).await?;
                break Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await??;
    // Rust event -> Go command -> Rust receipt -> Go event.
    let event = link.peer.event(
        "sample",
        "source-id",
        json!([{"id":"updates","revision":"v1"}]),
        json!({"path":"文档","n":3}),
    )?;
    link.publish(&event).await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut replied = false;
        loop {
            for frame in link.receive().await? {
                let e = frame.envelope?;
                assert_eq!(e["payload"], event["payload"]);
                if !replied {
                    assert_eq!(e["kind"], "command");
                    assert_eq!(e["cause_ref"]["id"], "source-id");
                    link.publish(&e.receipt(1, "succeeded", e["payload"].clone())?)
                        .await?;
                    link.ack(&frame.id).await?;
                    replied = true;
                } else {
                    assert_eq!(e["kind"], "event");
                    assert_eq!(e["event_ref"]["id"], "source-id");
                    assert_eq!(e["subscriptions"][0]["position"], "9");
                    link.ack(&frame.id).await?;
                    return Ok::<(), anyhow::Error>(());
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await??;
    child.kill().await?;
    Ok(())
}
