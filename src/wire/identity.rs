//! Wire identity values. Trust in an issuer and grants for an action belong to the host.
use super::{Checked, Envelope};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Exact, case-sensitive pair assigned by the issuer. No normalization.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Checked")]
pub struct ActorRef {
    issuer: String,
    subject: String,
}

impl ActorRef {
    pub fn new(issuer: impl Into<String>, subject: impl Into<String>) -> Result<Self> {
        let actor = Self {
            issuer: issuer.into(),
            subject: subject.into(),
        };
        for name in [&actor.issuer, &actor.subject] {
            ensure!(
                !name.is_empty() && !name.contains(|c: char| c.is_whitespace() || c == '\u{feff}'),
                "invalid actor identifier"
            );
        }
        Ok(actor)
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    fn parse(value: &Value) -> Result<Self> {
        let fields = value.as_object().context("expected actor object")?;
        ensure!(fields.len() == 2, "invalid actor fields");
        Self::new(
            value["issuer"].as_str().context("missing issuer")?,
            value["subject"].as_str().context("missing subject")?,
        )
    }
}

impl TryFrom<Checked> for ActorRef {
    type Error = anyhow::Error;

    fn try_from(value: Checked) -> Result<Self> {
        Self::parse(&value.0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Checked")]
pub struct InvocationContext {
    pub caller: ActorRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<ActorRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initiator: Option<ActorRef>,
}

impl InvocationContext {
    fn parse(value: &Value) -> Result<Self> {
        let fields = value.as_object().context("expected invocation object")?;
        ensure!(
            fields
                .keys()
                .all(|k| matches!(k.as_str(), "caller" | "on_behalf_of" | "initiator")),
            "unexpected invocation field"
        );
        Ok(Self {
            caller: ActorRef::parse(&value["caller"])?,
            on_behalf_of: value.get("on_behalf_of").map(ActorRef::parse).transpose()?,
            initiator: value.get("initiator").map(ActorRef::parse).transpose()?,
        })
    }

    /// Match independent host evidence for this operation. A direct binding
    /// accepts no delegation. The initiator is for attribution only.
    pub fn bound_actor(
        &self,
        authenticated: &ActorRef,
        delegated: Option<&ActorRef>,
    ) -> Result<&ActorRef> {
        ensure!(
            &self.caller == authenticated && self.on_behalf_of.as_ref() == delegated,
            "invocation binding mismatch"
        );
        Ok(self.on_behalf_of.as_ref().unwrap_or(&self.caller))
    }
}

impl TryFrom<Checked> for InvocationContext {
    type Error = anyhow::Error;

    fn try_from(value: Checked) -> Result<Self> {
        Self::parse(&value.0)
    }
}

impl Envelope {
    /// Only the command's payload.invocation can supply identity.
    pub fn invocation(&self) -> Result<Option<InvocationContext>> {
        ensure!(self.field("kind") == "command", "expected command");
        self["payload"]
            .get("invocation")
            .map(InvocationContext::parse)
            .transpose()
    }

    /// Use for actions that cannot run with service credentials alone.
    pub fn require_invocation(&self) -> Result<InvocationContext> {
        self.invocation()?.context("missing invocation")
    }
}
