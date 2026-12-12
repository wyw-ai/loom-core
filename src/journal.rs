//! All methods join the caller's transaction and never perform network IO.
//! The namespace is deployment-wide. The worker identity changes on restart.
use crate::{
    db::{Connection, OptionalExtension, TransactionBehavior, params},
    wire::Envelope,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::path::Path;
use uuid::Uuid;

#[derive(Clone)]
pub struct Journal {
    ns: String,
    instance: String,
}
#[derive(Clone, Debug)]
pub struct Lease {
    resource: String,
    holder: String,
    pub generation: i64,
}
#[derive(Debug, PartialEq)]
pub enum Progress {
    Updated,
    Duplicate,
    Stale,
    Conflict,
    Orphan,
}

fn route(m: &Envelope) -> String {
    format!(
        "loom:{}:{}:{}:v1",
        m.field("realm"),
        m.field("from"),
        m.field("to")
    )
}
fn call_key(m: &Envelope, principal: &str) -> String {
    let (source, target) = if m["kind"] == "receipt" {
        (&m["to"], &m["from"])
    } else {
        (&m["from"], &m["to"])
    };
    json!([m["realm"], source, target, principal, m["request_id"]]).to_string()
}
fn millis(c: &Connection) -> Result<i64> {
    Ok(c.query_row(
        if c.is_postgres() {
            "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint"
        } else {
            "SELECT CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)"
        },
        [],
        |r| r.get(0),
    )?)
}
impl Journal {
    pub fn open(path: impl AsRef<Path>, ns: &str) -> Result<(Self, Connection)> {
        let mut c = Connection::open(path)?;
        c.busy_timeout(std::time::Duration::from_secs(10))?;
        Ok((Self::attach(&mut c, ns)?, c))
    }
    pub fn attach(c: &mut Connection, ns: &str) -> Result<Self> {
        ensure!(!ns.trim().is_empty(), "missing namespace");
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(include_str!("schema.sql"))?;
        tx.execute(
            "INSERT INTO core_version(ns,v) VALUES(?,1) ON CONFLICT DO NOTHING",
            [ns],
        )?;
        ensure!(
            tx.query_row("SELECT v FROM core_version WHERE ns=?", [ns], |r| r
                .get::<_, i64>(0))?
                == 1,
            "unsupported schema"
        );
        tx.commit()?;
        Ok(Self {
            ns: ns.into(),
            instance: Uuid::new_v4().to_string(),
        })
    }
    /// Lightweight handle for a database that has already run attach().
    pub fn handle(namespace: &str) -> Self {
        Self {
            ns: namespace.into(),
            instance: Uuid::new_v4().to_string(),
        }
    }
    pub fn instance(&self) -> &str {
        &self.instance
    }
    pub fn namespace(&self) -> &str {
        &self.ns
    }
    pub fn append(&self, c: &Connection, id: &str, body: &Value) -> Result<()> {
        ensure!(!id.trim().is_empty(), "empty event ID");
        let inserted = c.execute(
            "INSERT INTO core_events(ns,id,body) VALUES(?,?,?) ON CONFLICT(ns,id) DO NOTHING",
            params![self.ns, id, body.to_string()],
        )?;
        if inserted == 0 {
            ensure!(&self.get(c, id)? == body, "conflicting event ID");
        }
        Ok(())
    }
    pub fn get(&self, c: &Connection, id: &str) -> Result<Value> {
        Ok(serde_json::from_str(&c.query_row(
            "SELECT body FROM core_events WHERE ns=? AND id=?",
            params![self.ns, id],
            |r| r.get::<_, String>(0),
        )?)?)
    }
    pub fn unpublished(&self, c: &Connection, limit: i64) -> Result<Vec<String>> {
        Ok(
            c.prepare(
                "SELECT id FROM core_events WHERE ns=? AND published=0 ORDER BY seq LIMIT ?",
            )?
            .query_map(params![self.ns, limit], |r| r.get(0))?
            .collect::<crate::db::Result<_>>()?,
        )
    }
    pub fn published(&self, c: &Connection, id: &str) -> Result<()> {
        c.execute(
            "UPDATE core_events SET published=1 WHERE ns=? AND id=?",
            params![self.ns, id],
        )?;
        Ok(())
    }
    pub fn available(&self, c: &Connection, sub: &str, limit: i64) -> Result<Vec<String>> {
        Ok(c.prepare("SELECT id FROM core_events e WHERE ns=? AND NOT EXISTS (SELECT 1 FROM core_effects d WHERE d.ns=e.ns AND d.sub=? AND d.id=e.id) ORDER BY seq LIMIT ?")?.query_map(params![self.ns,sub,limit],|r|r.get(0))?.collect::<crate::db::Result<_>>()?)
    }
    pub fn once(
        &self,
        c: &Connection,
        sub: &str,
        id: &str,
        apply: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<bool> {
        c.atomic(|| {
            self.get(c, id)?;
            let first = c.execute(
                "INSERT INTO core_effects(ns,sub,id) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                params![self.ns, sub, id],
            )? == 1;
            if first {
                apply(c)?
            }
            Ok(first)
        })
    }
    pub fn advance(
        &self,
        c: &Connection,
        sub: &str,
        partition: &str,
        revision: &str,
        previous: i64,
        next: i64,
    ) -> Result<()> {
        ensure!(next > previous, "position regression");
        c.atomic(|| {
            let pos: Option<(String, i64)> = c
            .query_row(
                "SELECT revision,pos FROM core_positions WHERE ns=? AND sub=? AND partition_id=?",
                params![self.ns, sub, partition],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
            ensure!(
                pos.is_none_or(|(rev, p)| rev == revision && p == previous),
                "subscription gap or changed revision"
            );
            self.set_position(c, sub, partition, revision, next)
        })
    }
    pub fn set_position(
        &self,
        c: &Connection,
        sub: &str,
        partition: &str,
        revision: &str,
        position: i64,
    ) -> Result<()> {
        c.execute("INSERT INTO core_positions(ns,sub,partition_id,revision,pos) VALUES(?,?,?,?,?) ON CONFLICT(ns,sub,partition_id) DO UPDATE SET revision=excluded.revision,pos=excluded.pos",params![self.ns,sub,partition,revision,position])?;
        Ok(())
    }
    pub fn acquire(
        &self,
        c: &Connection,
        realm: &str,
        endpoint: &str,
        key: &str,
        ttl_ms: i64,
    ) -> Result<Option<Lease>> {
        ensure!(!key.is_empty() && ttl_ms > 0, "bad resource lease");
        // Acquire and renew use the same transaction fence as dispatch.
        c.atomic(|| {
            let resource = json!([realm, endpoint, key]).to_string();
            let now = millis(c)?;
            let expires = now.checked_add(ttl_ms).context("lease duration overflow")?;
            let generation: Option<i64> = c
                .query_row(
                    "INSERT INTO core_owners(ns,resource,holder,generation,expires)
                 VALUES(?,?,?,1,?) ON CONFLICT(ns,resource) DO UPDATE SET
                 holder=excluded.holder, generation=core_owners.generation+1,
                 expires=excluded.expires WHERE core_owners.expires<=? RETURNING generation",
                    params![self.ns, resource, self.instance, expires, now],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(generation.map(|generation| Lease {
                resource,
                holder: self.instance.clone(),
                generation,
            }))
        })
    }
    pub fn renew(&self, c: &Connection, lease: &Lease, ttl_ms: i64) -> Result<bool> {
        ensure!(ttl_ms >= 0, "bad lease duration");
        if lease.holder != self.instance {
            return Ok(false);
        }
        c.atomic(|| {
            let now = millis(c)?;
            let expires = now.checked_add(ttl_ms).context("lease duration overflow")?;
            Ok(c.execute(
                "UPDATE core_owners SET expires=? WHERE ns=? AND resource=?
                 AND holder=? AND generation=? AND expires>?",
                params![
                    expires,
                    self.ns,
                    lease.resource,
                    self.instance,
                    lease.generation,
                    now
                ],
            )? == 1)
        })
    }
    pub fn eligible(
        &self,
        c: &Connection,
        e: &Envelope,
        lease: Option<&Lease>,
        binding: Option<&str>,
    ) -> Result<bool> {
        if e["kind"] != "command" || e.expired() || e["routing_key"].as_str() != binding {
            return Ok(false);
        }
        let Some(key) = binding else { return Ok(true) };
        let Some(l) = lease else { return Ok(false) };
        if l.resource != json!([e["realm"], e["to"], key]).to_string() || l.holder != self.instance
        {
            return Ok(false);
        }
        Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM core_owners WHERE ns=? AND resource=? AND holder=? AND generation=? AND expires>?)",
            params![self.ns,l.resource,self.instance,l.generation,millis(c)?],|r|r.get(0))?)
    }
    pub fn quarantine(&self, c: &Connection, origin: &str, reason: &str) -> Result<()> {
        c.execute(
            "INSERT INTO core_quarantine(ns,origin,reason) VALUES(?,?,?)",
            params![self.ns, origin, reason],
        )?;
        Ok(())
    }
    pub fn receive(&self, c: &Connection, e: &Envelope) -> Result<bool> {
        let body = e.to_string();
        let fresh = c.execute(
            "INSERT INTO core_inbox(ns,k,body) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            params![self.ns, e.key(), body],
        )? == 1;
        if !fresh {
            let prior: String = c.query_row(
                "SELECT body FROM core_inbox WHERE ns=? AND k=?",
                params![self.ns, e.key()],
                |r| r.get(0),
            )?;
            ensure!(prior == body, "conflicting message ID")
        }
        Ok(fresh)
    }
    pub fn enqueue(&self, c: &Connection, e: &Envelope) -> Result<()> {
        let result=c.execute("INSERT INTO core_pending(ns,route,k,body) VALUES(?,?,?,?) ON CONFLICT(ns,k) DO UPDATE SET sent=0 WHERE core_pending.body=excluded.body",
            params![self.ns,route(e),e.key(),e.to_string()])?;
        ensure!(result == 1, "conflicting message ID");
        Ok(())
    }
    pub fn pending(&self, c: &Connection, stream: &str, limit: i64) -> Result<Vec<Envelope>> {
        c.prepare(
            "SELECT body FROM core_pending WHERE ns=? AND route=? AND sent=0 ORDER BY seq LIMIT ?",
        )?
        .query_map(params![self.ns, stream, limit], |r| r.get::<_, String>(0))?
        .map(|s| Envelope::decode(s?.as_bytes()))
        .collect()
    }
    pub fn sent(&self, c: &Connection, e: &Envelope) -> Result<()> {
        c.execute(
            "UPDATE core_pending SET sent=1 WHERE ns=? AND k=?",
            params![self.ns, e.key()],
        )?;
        Ok(())
    }
    pub fn register(&self, c: &Connection, e: &Envelope, principal: &str) -> Result<bool> {
        ensure!(e["kind"] == "command", "expected command");
        let k = call_key(e, principal);
        let created = c.execute(
            "INSERT INTO core_calls(ns,k,command) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            params![self.ns, k, e.to_string()],
        )? == 1;
        if !created {
            let old: String = c.query_row(
                "SELECT command FROM core_calls WHERE ns=? AND k=?",
                params![self.ns, k],
                |r| r.get(0),
            )?;
            ensure!(
                Envelope::decode(old.as_bytes())?.identity() == e.identity(),
                "conflicting request ID"
            );
        }
        Ok(created)
    }
    pub fn dispatch(
        &self,
        c: &Connection,
        e: &Envelope,
        principal: &str,
        attempt: &str,
        lease: Option<&Lease>,
        binding: Option<&str>,
    ) -> Result<bool> {
        c.atomic(|| {
            if !self.eligible(c, e, lease, binding)? {
                return Ok(false);
            }
            let key = call_key(e, principal);
            let original: String = c.query_row(
                "SELECT command FROM core_calls WHERE ns=? AND k=?",
                params![self.ns, key],
                |r| r.get(0),
            )?;
            ensure!(
                Envelope::decode(original.as_bytes())?.identity() == e.identity(),
                "changed dispatch"
            );
            Ok(c.execute(
                "UPDATE core_calls SET attempt=? WHERE ns=? AND k=?
                 AND attempt IS NULL AND receipt IS NULL",
                params![attempt, self.ns, key],
            )? == 1)
        })
    }
    pub fn lookup(
        &self,
        c: &Connection,
        realm: &str,
        from: &str,
        to: &str,
        principal: &str,
        request: &str,
    ) -> Result<Option<(Envelope, Option<Envelope>)>> {
        let key = json!([realm, from, to, principal, request]).to_string();
        let found: Option<(String, Option<String>)> = c
            .query_row(
                "SELECT command,receipt FROM core_calls WHERE ns=? AND k=?",
                params![self.ns, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        found
            .map(|(body, reply)| {
                Ok((
                    Envelope::decode(body.as_bytes())?,
                    reply.map(|x| Envelope::decode(x.as_bytes())).transpose()?,
                ))
            })
            .transpose()
    }
    pub fn receipt(&self, c: &Connection, e: &Envelope, principal: &str) -> Result<Progress> {
        ensure!(e["kind"] == "receipt", "expected receipt");
        c.atomic(|| {
            let Some((original, old)) = self.lookup(
                c,
                e.field("realm"),
                e.field("to"),
                e.field("from"),
                principal,
                e.field("request_id"),
            )?
            else {
                return Ok(Progress::Orphan);
            };
            if original["type"] != e["type"] || original["schema_version"] != e["schema_version"] {
                return Ok(Progress::Conflict);
            }
            if let Some(old) = old {
                let (n, p) = (
                    e["seq"].as_u64().context("seq")?,
                    old["seq"].as_u64().context("seq")?,
                );
                if old.identity() == e.identity() {
                    return Ok(Progress::Duplicate);
                }
                if old.final_status()
                    && e.final_status()
                    && (old["status"] != e["status"] || old["payload"] != e["payload"])
                {
                    return Ok(Progress::Conflict);
                }
                if n == p {
                    return Ok(Progress::Conflict);
                }
                if old.final_status()
                    || n < p
                    || (old["status"] == "unknown" && !e.final_status())
                    || (old["status"] == "progress" && e["status"] == "accepted")
                {
                    return Ok(Progress::Stale);
                }
            }
            c.execute(
                "UPDATE core_calls SET receipt=? WHERE ns=? AND k=?",
                params![e.to_string(), self.ns, call_key(e, principal)],
            )?;
            Ok(Progress::Updated)
        })
    }
}
