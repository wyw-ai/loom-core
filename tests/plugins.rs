use anyhow::Result;
use loom_core::{
    db::{Connection, TransactionBehavior},
    journal::Journal,
    plugin::{Instance, Package, Runtime},
};
use serde_json::json;
use std::collections::BTreeSet;

const SCRIPT: &str = r#"
return function(api)
   api.register_filter(function(settings, input)
     assert(io==nil and os==nil and load==nil and require==nil)
     return {answer=input.n+settings.offset}
   end)
   api:subscribe({id='items',types={'changed'},source='publisher'},function(settings,event)
      return {n=event.n+settings.offset}
   end)
end"#;

#[test]
fn restart_upgrade_failure_and_revocation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let (j, mut db) = Journal::open(&path, "unit")?;
    let hooks = [("register_filter", "filter")];
    let mut rt = Runtime {
        journal: &j,
        hooks: &hooks,
    };
    let grants = BTreeSet::from(["filter".into(), "subscribe".into()]);
    let mut pkg = Package {
        name: "testing",
        version: "1",
        api_version: 1,
        source: SCRIPT,
        required: grants.clone(),
    };
    let mut inst = Instance {
        id: "first",
        revision: "1",
        grants: BTreeSet::new(),
        settings: json!({"offset":1}),
    };
    assert!(rt.activate(&db, &pkg, &inst).is_err());
    inst.grants = grants;
    rt.activate(&db, &pkg, &inst)?;
    assert_eq!(
        rt.hook(&db, "first", "filter", json!({"n":1}), |_, _| true)?,
        json!({"answer":2})
    );
    assert!(
        rt.hook(&db, "first", "filter", json!({"n":1}), |_, _| false)
            .is_err()
    );
    j.append(
        &db,
        "a",
        &json!({"type":"changed","source":"publisher","n":2}),
    )?;
    j.append(
        &db,
        "b",
        &json!({"type":"changed","source":"publisher","n":3}),
    )?;
    j.append(
        &db,
        "c",
        &json!({"type":"changed","source":"elsewhere","n":3}),
    )?;
    db.execute_batch("CREATE TABLE outputs(n INTEGER PRIMARY KEY)")?;
    {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        assert!(
            rt.consume(
                &tx,
                "first",
                "items",
                "a",
                |_, _| true,
                |_, _| anyhow::bail!("rollback")
            )
            .is_err()
        );
    }
    let apply = |tx: &Connection, v: serde_json::Value| {
        tx.execute("INSERT INTO outputs VALUES(?)", [v["n"].as_i64().unwrap()])?;
        Ok(())
    };
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    assert!(rt.consume(&tx, "first", "items", "a", |_, _| true, apply)?);
    tx.commit()?;
    drop(db);
    let (other, db) = Journal::open(&path, "unit")?;
    rt.journal = &other;
    inst.settings = json!({"offset":10});
    assert!(rt.activate(&db, &pkg, &inst).is_err());
    inst.revision = "2";
    // An instance revision cannot silently replace an existing package version.
    pkg.source = "return function(api) end";
    assert!(rt.activate(&db, &pkg, &inst).is_err());
    assert_eq!(
        rt.hook(&db, "first", "filter", json!({"n":1}), |_, _| true)?,
        json!({"answer":2})
    );
    pkg.source = SCRIPT;
    pkg.version = "2";
    rt.activate(&db, &pkg, &inst)?;
    assert!(!rt.consume(&db, "first", "items", "a", |_, _| true, apply)?);
    assert!(!rt.consume(&db, "first", "items", "c", |_, _| true, apply)?);
    assert!(
        rt.consume(&db, "first", "items", "b", |_, _| false, apply)
            .is_err()
    );
    assert!(rt.consume(&db, "first", "items", "b", |_, _| true, apply)?);
    assert_eq!(
        db.query_row("SELECT sum(n) FROM outputs", [], |r| r.get::<_, i64>(0))?,
        16
    );
    rt.disable(&db, "first")?;
    assert!(
        rt.consume(&db, "first", "items", "b", |_, _| true, apply)
            .is_err()
    );
    assert!(
        rt.hook(&db, "first", "filter", json!({"n":2}), |_, _| true)
            .is_err()
    );
    Ok(())
}
