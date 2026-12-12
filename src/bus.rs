//! Transport of immutable event references within one database boundary.
use anyhow::Result;
use std::{future::Future, pin::Pin, sync::Arc};
mod peer;
mod redis_stream;
pub use peer::{Delivery, Link};
pub use redis_stream::RedisBus;
pub const BATCH: usize = 32;
pub type BusFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

pub struct Entry {
    pub receipt: String,
    pub event_id: String,
}

pub struct Batch {
    pub entries: Vec<Entry>,
    pub next_pending_cursor: String,
}

/// External brokers need a relay from the transactional outbox.
pub trait OutboxPublisher: Send + Sync {
    fn publish<'a>(&'a self, event_id: &'a str) -> BusFuture<'a, ()>;
}

/// The transport returns both abandoned deliveries and newly available ones.
/// A receipt is opaque outside its group and is acknowledged only after commit.
pub trait EventBus: Send + Sync {
    fn publisher(self: Arc<Self>) -> Option<Arc<dyn OutboxPublisher>> {
        None
    }
    fn receive<'a>(
        &'a self,
        group: &'a str,
        worker: &'a str,
        pending_cursor: &'a str,
    ) -> BusFuture<'a, Batch>;
    fn ack<'a>(&'a self, group: &'a str, receipt: &'a str) -> BusFuture<'a, ()>;
}

pub mod dispatch;
