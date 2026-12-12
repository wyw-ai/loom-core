use anyhow::Result;
use loom_core::{
    db::{Connection, Postgres},
    journal::Journal,
};
use serde_json::json;
use std::sync::{Arc, Barrier};
use uuid::Uuid;

#[test]
fn interrupted_initialization_preserves_the_host_and_old_events() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.db");
    let (j, c) = Journal::open(&path, "demo")?;
    j.append(&c, "first", &json!({"n":1}))?;
    c.execute_batch("CREATE TABLE host(n INTEGER); INSERT INTO host VALUES (17)")?;
    c.execute_batch("BEGIN; UPDATE core_version SET v=2; DROP TABLE core_events;")?;
    // Simulate losing the connection part way through a migration.
    drop(c);
    let (old, mut reopened) = Journal::open(&path, "demo")?;
    assert_eq!(old.get(&reopened, "first")?, json!({"n":1}));
    assert!(old.append(&reopened, "first", &json!({"n":2})).is_err());
    assert_eq!(old.get(&reopened, "first")?, json!({"n":1}));
    reopened.execute("UPDATE core_version SET v=99", [])?;
    assert!(Journal::attach(&mut reopened, "demo").is_err());
    assert_eq!(
        reopened.query_row("SELECT n FROM host", [], |r| r.get::<_, i64>(0))?,
        17
    );
    let (other, other_db) = Journal::open(dir.path().join("other.db"), "demo")?;
    other.append(&other_db, "first", &json!({"n":7}))?;
    assert_eq!(other.get(&other_db, "first")?, json!({"n":7}));
    Ok(())
}

#[test]
#[ignore = "requires LOOM_TEST_PG"]
fn independent_pools_share_startup_and_only_one_committed_effect() -> Result<()> {
    let url = std::env::var("LOOM_TEST_PG")?;
    let ns = Uuid::new_v4().to_string();
    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for _ in 0..3 {
        let pool = Postgres::new(&url, &ns)?;
        let barrier = barrier.clone();
        workers.push(std::thread::spawn(move || -> Result<_> {
            barrier.wait();
            let mut db = pool.connect()?;
            let j = Journal::attach(&mut db, "host")?;
            j.append(&db, "same", &json!({"n":1}))?;
            let took = j.once(&db, "count", "same", |tx: &Connection| {
                j.append(tx, "output", &json!({"winner":j.instance()}))?;
                Ok(())
            })?;
            Ok((j.instance().to_string(), took))
        }));
    }
    let rows = workers
        .into_iter()
        .map(|w| w.join().unwrap())
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows.iter().filter(|w| w.1).count(), 1);
    let mut db = Postgres::new(&url, &ns)?.connect()?;
    let j = Journal::attach(&mut db, "host")?;
    assert_eq!(
        j.get(&db, "output")?["winner"],
        rows.iter().find(|w| w.1).unwrap().0
    );
    let mut isolated = Postgres::new(&url, &format!("{ns}-other"))?.connect()?;
    let other = Journal::attach(&mut isolated, "host")?;
    assert!(other.get(&isolated, "same").is_err());
    Ok(())
}
