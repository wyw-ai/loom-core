use super::{BATCH, RedisBus};
use crate::wire::{Envelope, GROUP, Peer};
use anyhow::{Context, Result};
use redis::streams::StreamReadReply;
use uuid::Uuid;

/// One ordered stream per security boundary and direction. Invalid frames are
/// returned to the host for quarantine, never implicitly ACKed or replied to.
pub struct Link {
    pub peer: Peer,
    bus: RedisBus,
    worker: String,
    cursor: String,
}
pub struct Delivery {
    pub id: String,
    pub envelope: Result<Envelope>,
}

impl Link {
    pub fn new(redis_url: &str, peer: Peer) -> Result<Self> {
        Ok(Self {
            bus: RedisBus::new(redis_url, &peer.stream(false))?,
            peer,
            worker: Uuid::new_v4().to_string(),
            cursor: "0-0".into(),
        })
    }
    pub async fn publish(&self, message: &Envelope) -> Result<String> {
        let (body, tag) = self.peer.sign(message)?;
        let mut cmd = redis::cmd("XADD");
        cmd.arg(self.peer.stream(true))
            .arg("*")
            .arg("envelope")
            .arg(body)
            .arg("mac")
            .arg(tag);
        Ok(self.bus.query(&cmd).await?)
    }
    pub async fn receive(&mut self) -> Result<Vec<Delivery>> {
        let pending = self.bus.claim(GROUP, &self.worker, &self.cursor).await?;
        self.cursor = pending.next_stream_id;
        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP")
            .arg(GROUP)
            .arg(&self.worker)
            .arg("COUNT")
            .arg(BATCH)
            .arg("STREAMS")
            .arg(self.peer.stream(false))
            .arg(">");
        let fresh: Option<StreamReadReply> = self.bus.query(&cmd).await?;
        let rows = fresh.into_iter().flat_map(|s| s.keys).flat_map(|s| s.ids);
        Ok(pending
            .claimed
            .into_iter()
            .chain(rows)
            .map(|row| {
                let envelope = (|| {
                    let body: Vec<u8> = row.get("envelope").context("missing envelope")?;
                    let tag: String = row.get("mac").context("missing MAC")?;
                    self.peer.verify(&body, &tag)
                })();
                Delivery {
                    id: row.id,
                    envelope,
                }
            })
            .collect())
    }
    pub async fn ack(&self, id: &str) -> Result<()> {
        let mut cmd = redis::cmd("XACK");
        cmd.arg(self.peer.stream(false)).arg(GROUP).arg(id);
        self.bus.query::<usize>(&cmd).await?;
        Ok(())
    }
}
