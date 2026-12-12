//! Recovery loop shared by hosts using durable event references.
use super::{BATCH, Batch, BusFuture, Entry, EventBus, OutboxPublisher};
use anyhow::{Context, Result};
use std::{sync::Arc, time::Duration};
use tokio::{
    task::{JoinHandle, JoinSet},
    time::sleep,
};

pub trait EventSource: Clone + Send + Sync + 'static {
    fn unpublished(&self, limit: usize) -> Result<Vec<String>>;
    fn mark_published(&self, id: &str) -> Result<()>;
}

pub trait Consumer<S>: Send + Sync {
    fn group(&self) -> &str;
    /// Reload the event, check current grants, and commit idempotently.
    fn commit(&self, store: &S, id: &str) -> Result<()>;
}

pub trait LocalQueue: Send + Sync {
    fn claim(&self, group: &str, limit: usize, lease_ms: i64)
    -> Result<Vec<(i64, String, String)>>;
    fn confirm(&self, group: &str, seq: i64, lease: &str) -> Result<()>;
}
/// The committed SQLite outbox is the local stream. The published flag tracks
/// forwarding to an external broker and has no bearing on local visibility.
pub struct LocalBus<S> {
    store: S,
}

impl<S> LocalBus<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

impl<S: LocalQueue> EventBus for LocalBus<S> {
    fn receive<'a>(&'a self, group: &'a str, _: &'a str, _: &'a str) -> BusFuture<'a, Batch> {
        Box::pin(async move {
            let entries = self
                .store
                .claim(group, BATCH, 10_000)?
                .into_iter()
                .map(|(seq, lease, event_id)| Entry {
                    receipt: format!("{seq}:{lease}"),
                    event_id,
                })
                .collect();
            Ok(Batch {
                entries,
                next_pending_cursor: String::new(),
            })
        })
    }

    fn ack<'a>(&'a self, group: &'a str, receipt: &'a str) -> BusFuture<'a, ()> {
        Box::pin(async move {
            let (seq, lease) = receipt
                .split_once(':')
                .context("invalid local bus receipt")?;
            self.store.confirm(group, seq.parse()?, lease)?;
            Ok(())
        })
    }
}

pub async fn publish_pending(store: &impl EventSource, bus: &dyn OutboxPublisher) -> Result<usize> {
    let pending = store.unpublished(BATCH)?;
    for id in &pending {
        bus.publish(id).await?;
        store.mark_published(id)?;
    }
    Ok(pending.len())
}

pub async fn consume_batch<S: EventSource>(
    store: &S,
    bus: &dyn EventBus,
    subscription: &impl Consumer<S>,
    worker: &str,
    cursor: &mut String,
) -> Result<usize> {
    let batch = bus.receive(subscription.group(), worker, cursor).await?;
    *cursor = batch.next_pending_cursor;
    let mut first_error = None;
    for entry in &batch.entries {
        // Never trust payload or authorization attributes from the transport.
        let result = subscription.commit(store, &entry.event_id);
        let result = match result {
            Ok(()) => bus.ack(subscription.group(), &entry.receipt).await,
            Err(err) => Err(err),
        };
        if let Err(err) = result {
            first_error.get_or_insert(err);
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    Ok(batch.entries.len())
}

/// Publisher and each group retry independently. Aborting this task drops the
/// JoinSet and stops all of its child loops, including an in-flight retry.
pub fn spawn_bus<S: EventSource>(
    store: S,
    bus: Arc<dyn EventBus>,
    worker: String,
    subscriptions: Vec<impl Consumer<S> + 'static>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tasks: JoinSet<()> = JoinSet::new();
        for subscription in subscriptions {
            let (store, bus, worker) = (store.clone(), bus.clone(), worker.clone());
            tasks.spawn(async move {
                let mut cursor = String::from("0-0");
                let mut failures = 0;
                loop {
                    let result =
                        consume_batch(&store, &*bus, &subscription, &worker, &mut cursor).await;
                    pace(subscription.group(), result, &mut failures).await;
                }
            });
        }
        if let Some(publisher) = bus.publisher() {
            tasks.spawn(async move {
                let mut failures = 0;
                loop {
                    let result = publish_pending(&store, &*publisher).await;
                    pace("outbox", result, &mut failures).await;
                }
            });
        }
        while let Some(result) = tasks.join_next().await {
            if let Err(err) = result {
                eprintln!("event bus task stopped: {err}");
            }
        }
    })
}

pub async fn pace(task: &str, result: Result<usize>, failures: &mut u32) {
    match result {
        Ok(count) => {
            *failures = 0;
            if count == 0 {
                sleep(Duration::from_millis(150)).await;
            } else {
                // SQLite batches may finish without an async suspension. Let
                // API and run tasks make progress while replaying a backlog.
                tokio::task::yield_now().await;
            }
        }
        Err(err) => {
            *failures = failures.saturating_add(1);
            if failures.is_power_of_two() {
                eprintln!("event bus {task} attempt {failures}: {err:#}");
            }
            sleep(Duration::from_millis(200 * 2u64.pow((*failures).min(5)))).await;
        }
    }
}
