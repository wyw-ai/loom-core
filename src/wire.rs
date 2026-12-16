//! Authenticated cross-deployment protocol. Validate exact bytes before interpreting routing.
use anyhow::{Context, Result, ensure};
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Value, json};
use sha2::Sha256;
use std::{fmt, sync::LazyLock};
use uuid::Uuid;

mod identity;
pub use identity::{ActorRef, InvocationContext};

static SCHEMA: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    let schema: Value = serde_json::from_str(include_str!(
        "../docs/proposals/cross-host/envelope.v1.schema.json"
    ))
    .unwrap();
    jsonschema::options()
        .should_validate_formats(true)
        .build(&schema)
        .expect("v1 schema")
});
pub const LIMIT: usize = 8 * 1024 * 1024;
pub const GROUP: &str = "loom-v1";

struct Checked(Value);
struct Strict;
impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Strict)
    }
}
impl<'de> Visitor<'de> for Strict {
    type Value = Checked;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("wire JSON")
    }
    fn visit_bool<E>(self, b: bool) -> Result<Checked, E> {
        Ok(Checked(b.into()))
    }
    fn visit_unit<E>(self) -> Result<Checked, E> {
        Ok(Checked(Value::Null))
    }
    fn visit_str<E>(self, s: &str) -> Result<Checked, E> {
        Ok(Checked(s.into()))
    }
    fn visit_u64<E: de::Error>(self, n: u64) -> Result<Checked, E> {
        if n >= 1 << 53 {
            return Err(E::custom("unsafe integer"));
        }
        Ok(Checked(n.into()))
    }
    fn visit_i64<E: de::Error>(self, n: i64) -> Result<Checked, E> {
        if n.unsigned_abs() >= 1 << 53 {
            return Err(E::custom("unsafe integer"));
        }
        Ok(Checked(n.into()))
    }
    fn visit_f64<E: de::Error>(self, n: f64) -> Result<Checked, E> {
        if !n.is_finite() || n.abs() >= 9007199254740992. {
            return Err(E::custom("unsafe number"));
        }
        Ok(Checked(n.into()))
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Checked, M::Error> {
        let mut data = serde_json::Map::new();
        while let Some(k) = map.next_key::<String>()? {
            if data.contains_key(&k) {
                return Err(de::Error::custom("duplicate field"));
            }
            data.insert(k, map.next_value::<Checked>()?.0);
        }
        Ok(Checked(data.into()))
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Checked, S::Error> {
        let mut data = Vec::new();
        while let Some(v) = seq.next_element::<Checked>()? {
            data.push(v.0);
        }
        Ok(Checked(data.into()))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Envelope(Value);
impl std::ops::Deref for Envelope {
    type Target = Value;
    fn deref(&self) -> &Value {
        &self.0
    }
}
impl Envelope {
    pub fn decode(raw: &[u8]) -> Result<Self> {
        ensure!(raw.len() <= LIMIT, "message too large");
        let v = serde_json::from_slice::<Checked>(raw)?.0;
        ensure!(SCHEMA.is_valid(&v), "invalid envelope");
        for k in ["v", "seq", "schema_version"] {
            ensure!(v.get(k).is_none_or(Value::is_u64), "expected integer");
        }
        let envelope = Self(v);
        if envelope.field("kind") == "command" {
            envelope.invocation()?;
        }
        Ok(envelope)
    }
    pub fn new(value: Value) -> Result<Self> {
        Self::decode(&serde_json::to_vec(&value)?)
    }
    pub fn bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.0).expect("valid json")
    }
    pub fn field(&self, k: &str) -> &str {
        self[k].as_str().unwrap_or_default()
    }
    pub fn key(&self) -> String {
        json!([self["realm"], self["from"], self["to"], self["message_id"]]).to_string()
    }
    pub fn final_status(&self) -> bool {
        matches!(
            self.field("status"),
            "succeeded" | "failed" | "cancelled" | "rejected"
        )
    }
    pub fn expired(&self) -> bool {
        self.field("kind") == "command"
            && chrono::DateTime::parse_from_rfc3339(self.field("deadline"))
                .map_or(true, |at| at <= Utc::now())
    }
    pub fn identity(&self) -> Value {
        let mut x = self.0.clone();
        for key in ["message_id", "created_at"] {
            x.as_object_mut().unwrap().remove(key);
        }
        x
    }
    pub fn receipt(&self, seq: u64, status: &str, payload: Value) -> Result<Self> {
        ensure!(self["kind"] == "command", "not a command");
        Self::new(
            json!({"v":1,"realm":self["realm"],"from":self["to"],"to":self["from"],
            "kind":"receipt","type":self["type"],"schema_version":self["schema_version"],
            "message_id":Uuid::new_v4().to_string(),"created_at":timestamp(),"request_id":self["request_id"],
            "seq":seq,"status":status,"payload":payload}),
        )
    }
}
pub fn timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}
pub fn route(value: &str) -> bool {
    let alpha = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    value.len() <= 96
        && value.bytes().next().is_some_and(alpha)
        && value.bytes().all(|c| alpha(c) || b"._-".contains(&c))
}
#[derive(Clone)]
pub struct Peer {
    realm: String,
    local: String,
    remote: String,
    secret: Hmac<Sha256>,
}
impl Peer {
    pub fn new(realm: &str, local: &str, remote: &str, key: &[u8]) -> Result<Self> {
        ensure!(
            route(realm) && route(local) && route(remote) && local != remote,
            "bad route"
        );
        ensure!(!key.is_empty(), "empty key");
        Ok(Self {
            realm: realm.into(),
            local: local.into(),
            remote: remote.into(),
            secret: Hmac::new_from_slice(key)?,
        })
    }
    pub fn stream(&self, outbound: bool) -> String {
        let (a, b) = if outbound {
            (&self.local, &self.remote)
        } else {
            (&self.remote, &self.local)
        };
        format!("loom:{}:{a}:{b}:v1", self.realm)
    }
    pub fn command(
        &self,
        topic: &str,
        request: &str,
        routing: Option<&str>,
        deadline: &str,
        payload: Value,
    ) -> Result<Envelope> {
        let mut v = json!({"v":1,"realm":self.realm,"from":self.local,"to":self.remote,"kind":"command","type":topic,
          "schema_version":1,"message_id":Uuid::new_v4().to_string(),"created_at":timestamp(),"request_id":request,"deadline":deadline,"payload":payload});
        if let Some(r) = routing {
            v["routing_key"] = r.into();
        }
        Envelope::new(v)
    }
    pub fn event(
        &self,
        topic: &str,
        id: &str,
        subscriptions: Value,
        payload: Value,
    ) -> Result<Envelope> {
        Envelope::new(
            json!({"v":1,"realm":self.realm,"from":self.local,"to":self.remote,"kind":"event","type":topic,
          "schema_version":1,"message_id":Uuid::new_v4().to_string(),"created_at":timestamp(),
          "event_ref":{"realm":self.realm,"producer":self.local,"id":id},"subscriptions":subscriptions,"payload":payload}),
        )
    }
    pub fn sign(&self, e: &Envelope) -> Result<(Vec<u8>, String)> {
        ensure!(
            e["realm"] == self.realm && e["from"] == self.local && e["to"] == self.remote,
            "wrong outbound route"
        );
        let body = e.bytes();
        let mut mac = self.secret.clone();
        mac.update(&body);
        Ok((body, hex::encode(mac.finalize().into_bytes())))
    }
    pub fn verify(&self, body: &[u8], tag: &str) -> Result<Envelope> {
        ensure!(body.len() <= LIMIT && tag.len() == 64, "invalid frame size");
        let mut mac = self.secret.clone();
        mac.update(body);
        mac.verify_slice(&hex::decode(tag)?)
            .context("invalid signature")?;
        let e = Envelope::decode(body)?;
        ensure!(
            e["realm"] == self.realm && e["from"] == self.remote && e["to"] == self.local,
            "wrong inbound route"
        );
        Ok(e)
    }
}
