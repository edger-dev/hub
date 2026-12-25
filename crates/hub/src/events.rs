//! Event fan-out — events the hub carries and never reads.
//!
//! A subscriber names a topic prefix; every published event whose topic starts
//! with it is delivered, in the order the hub received them. Each subscriber
//! has a bounded queue of its own and a task that forwards from it, so a
//! publisher never waits on any subscriber: one that falls `QUEUE` events
//! behind (it stopped reading, its link stalled) is dropped, and re-reads the
//! store it was being told about. A subscriber that is gone is dropped too —
//! whether a send to it fails or its subscribe call was cancelled.
//!
//! Publishers may opt into MQTT-style latest-value retention (`retain: true`):
//! non-empty payloads store `(topic -> latest opaque bytes, ts_unix_ms,
//! publisher)` and empty payloads delete the retained entry. Matching retained
//! entries are replayed (`retained: true`) immediately after `hub/subscribed`
//! and before subsequent live events.
//!
//! implements: 19983ca5288dc57fe00341ecd0dc00c1c97138a2312cd965a1b86acc9f2e01a8@4f23b5ddf579143ea18d609c2d070468bd37c0296c0d9b258e1437ed6c2861eb
//! implements: 9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc@9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! implements: cf9e6a3c94fccd234c5b9b6af68082960948ff3d4d79e2cae3b57264fd546666@cf9e6a3c94fccd234c5b9b6af68082960948ff3d4d79e2cae3b57264fd546666
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935
//! task: 3fd2ea59d761fa80c627b25220c14b317589ad6b3b2f7ab93d8e86a5cecf09ee@3fd2ea59d761fa80c627b25220c14b317589ad6b3b2f7ab93d8e86a5cecf09ee

use std::collections::BTreeMap;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use hub_protocol::HubEvent;
use tokio::sync::{mpsc, oneshot};
use vox::Tx;

use crate::retained::{RetainedEntry, RetainedStore};

/// Events one subscriber may fall behind by before it is dropped.
const QUEUE: usize = 256;
/// A peer hub's subscription idle this long is pinged (`hub/ping`): a send is
/// the only way to learn its far side let go, and a quiet one would
/// otherwise hold the peer's call forever.
const PEER_PING: std::time::Duration = std::time::Duration::from_secs(5);
/// The topic of that ping; peer hubs ignore `hub/` topics.
pub const PING_TOPIC: &str = "hub/ping";

fn now_unix_ms() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(ms).unwrap_or(u64::MAX).max(1)
}

/// One subscriber: its prefix, its queue, and the token whose drop evicts it
/// (stopping its forwarding task).
struct Subscriber {
    prefix: String,
    /// A peer hub's subscription: never handed events carried from a peer.
    local_only: bool,
    queue: mpsc::Sender<HubEvent>,
    _evict: oneshot::Sender<()>,
}

/// The live event subscribers and retained latest-value snapshots.
#[derive(Default)]
pub struct EventSubscribers {
    subscribers: Vec<Subscriber>,
    /// Retained snapshots published locally to this hub (optionally persisted).
    retained: BTreeMap<String, RetainedEntry>,
    /// In-memory per-peer cache of retained snapshots carried from one-hop peers.
    /// Never persisted locally and never replayed to `local_only` peer subscriptions.
    carried_retained: BTreeMap<String, BTreeMap<String, RetainedEntry>>,
    /// Optional durable disk store backing `retained`.
    store: Option<RetainedStore>,
}

impl EventSubscribers {
    /// No subscribers or retained entries yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach a durable store and seed local retained snapshots from disk.
    pub fn set_store(&mut self, store: RetainedStore) -> io::Result<()> {
        let loaded = store.load()?;
        self.retained = loaded;
        self.store = Some(store);
        Ok(())
    }

    /// Add a subscriber for every topic starting with `prefix`; `hello` is
    /// sent first, followed by matching retained snapshots (`retained: true`),
    /// then every subsequent live event. The returned receiver resolves when
    /// the subscriber's forwarding stops — the call holding its channel open
    /// then returns.
    pub fn add(
        &mut self,
        prefix: String,
        events: Tx<HubEvent>,
        hello: HubEvent,
    ) -> oneshot::Receiver<()> {
        self.insert(prefix, events, hello, false)
    }

    /// As [`EventSubscribers::add`], for a peer hub: it gets only events and
    /// retained snapshots published here, never ones carried from a peer, so
    /// nothing echoes.
    pub fn add_local(
        &mut self,
        prefix: String,
        events: Tx<HubEvent>,
        hello: HubEvent,
    ) -> oneshot::Receiver<()> {
        self.insert(prefix, events, hello, true)
    }

    fn matching_retained(&self, prefix: &str, local_only: bool) -> Vec<HubEvent> {
        let mut merged: BTreeMap<&str, &RetainedEntry> = BTreeMap::new();
        if !local_only {
            for peer_entries in self.carried_retained.values() {
                for (topic, entry) in peer_entries {
                    if !topic.starts_with(prefix) {
                        continue;
                    }
                    match merged.get(topic.as_str()) {
                        Some(existing) if existing.ts_unix_ms >= entry.ts_unix_ms => {}
                        _ => {
                            merged.insert(topic.as_str(), entry);
                        }
                    }
                }
            }
        }
        for (topic, entry) in &self.retained {
            if !topic.starts_with(prefix) {
                continue;
            }
            match merged.get(topic.as_str()) {
                Some(existing) if existing.ts_unix_ms > entry.ts_unix_ms => {}
                _ => {
                    merged.insert(topic.as_str(), entry);
                }
            }
        }
        merged
            .into_iter()
            .map(|(topic, entry)| HubEvent {
                topic: topic.to_string(),
                payload: entry.payload.clone(),
                retain: true,
                retained: true,
                ts_unix_ms: entry.ts_unix_ms,
                publisher: entry.publisher.clone(),
            })
            .collect()
    }

    fn insert(
        &mut self,
        prefix: String,
        events: Tx<HubEvent>,
        hello: HubEvent,
        local_only: bool,
    ) -> oneshot::Receiver<()> {
        self.subscribers.retain(|s| !s.queue.is_closed());
        let replay = self.matching_retained(&prefix, local_only);
        let (queue, mut queued) = mpsc::channel::<HubEvent>(QUEUE);
        let (alive, gone) = oneshot::channel::<()>();
        let (evict, mut evicted) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut alive = alive;
            // Send `hub/subscribed` first, then all matching retained snapshots
            // captured atomically at subscribe time, before draining live events.
            for initial in std::iter::once(hello).chain(replay) {
                tokio::select! {
                    sent = events.send(initial) => if sent.is_err() { return },
                    _ = alive.closed() => return,
                    _ = &mut evicted => return,
                }
            }
            loop {
                let idle = async {
                    if local_only {
                        tokio::time::sleep(PEER_PING).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                let event = tokio::select! {
                    event = queued.recv() => match event {
                        Some(event) => event,
                        None => break,
                    },
                    () = idle => HubEvent::new(PING_TOPIC, Vec::new()),
                    _ = alive.closed() => break,
                    _ = &mut evicted => break,
                };
                tokio::select! {
                    sent = events.send(event) => if sent.is_err() { break },
                    _ = alive.closed() => break,
                    _ = &mut evicted => break,
                }
            }
            // Dropping `alive` ends the subscriber's call.
        });
        self.subscribers.push(Subscriber {
            prefix,
            local_only,
            queue,
            _evict: evict,
        });
        gone
    }

    /// How many subscribers are attached and still forwarding.
    pub fn len(&self) -> usize {
        self.subscribers
            .iter()
            .filter(|s| !s.queue.is_closed())
            .count()
    }

    /// Drop every subscriber but peer hubs': a peer's events were lost on the
    /// way here, so each re-reads what it follows, as when it falls behind.
    pub fn drop_followers(&mut self) {
        self.subscribers.retain(|s| s.local_only);
    }

    /// Drop cached carried retained snapshots for `peer` (on disconnect or release).
    pub fn clear_carried(&mut self, peer: &str) {
        self.carried_retained.remove(peer);
    }

    /// Whether anyone is listening.
    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// Apply opt-in retained persistence (if `event.retain`) and queue `event`
    /// for every subscriber whose prefix matches its topic, without waiting on
    /// any; one whose queue is full or closed is dropped. Returns how many it
    /// was queued for.
    pub fn publish(&mut self, event: &HubEvent) -> io::Result<u32> {
        let mut delivered = event.clone();
        delivered.retained = false;
        if delivered.ts_unix_ms == 0 {
            delivered.ts_unix_ms = now_unix_ms();
        }

        if delivered.retain {
            self.apply_local_retained(&delivered)?;
        }

        Ok(self.fan_out(&delivered, true))
    }

    fn apply_local_retained(&mut self, event: &HubEvent) -> io::Result<()> {
        if event.payload.is_empty() {
            let Some(previous) = self.retained.remove(&event.topic) else {
                return Ok(());
            };
            if let Some(store) = &self.store
                && let Err(err) = store.save(&self.retained)
            {
                self.retained.insert(event.topic.clone(), previous);
                return Err(err);
            }
        } else {
            let entry = RetainedEntry {
                payload: event.payload.clone(),
                ts_unix_ms: event.ts_unix_ms,
                publisher: event.publisher.clone(),
            };
            let previous = self.retained.insert(event.topic.clone(), entry);
            if let Some(store) = &self.store
                && let Err(err) = store.save(&self.retained)
            {
                match previous {
                    Some(prev) => {
                        self.retained.insert(event.topic.clone(), prev);
                    }
                    None => {
                        self.retained.remove(&event.topic);
                    }
                }
                return Err(err);
            }
        }
        Ok(())
    }

    /// Queue an event carried from a peer hub: as [`EventSubscribers::publish`],
    /// qualifying `publisher` as `<peer>::<publisher>` (or just `<peer>` when
    /// absent or empty), updating the in-memory per-peer retained cache when
    /// `event.retain`, and never forwarding to another peer's subscription, so
    /// it crosses one hop.
    pub fn publish_carried(&mut self, peer: &str, event: &HubEvent) -> u32 {
        let mut delivered = event.clone();
        if delivered.ts_unix_ms == 0 {
            delivered.ts_unix_ms = now_unix_ms();
        }
        delivered.publisher = Some(match &delivered.publisher {
            Some(publisher) if !publisher.is_empty() => format!("{peer}::{publisher}"),
            _ => peer.to_string(),
        });
        if delivered.retain {
            if delivered.payload.is_empty() {
                if let Some(peer_map) = self.carried_retained.get_mut(peer) {
                    peer_map.remove(&delivered.topic);
                }
            } else {
                self.carried_retained
                    .entry(peer.to_string())
                    .or_default()
                    .insert(
                        delivered.topic.clone(),
                        RetainedEntry {
                            payload: delivered.payload.clone(),
                            ts_unix_ms: delivered.ts_unix_ms,
                            publisher: delivered.publisher.clone(),
                        },
                    );
            }
        }
        self.fan_out(&delivered, false)
    }

    fn fan_out(&mut self, event: &HubEvent, local: bool) -> u32 {
        let mut queued = 0u32;
        self.subscribers.retain(|s| {
            if !event.topic.starts_with(&s.prefix) || (s.local_only && !local) {
                return !s.queue.is_closed();
            }
            match s.queue.try_send(event.clone()) {
                Ok(()) => {
                    queued = queued.saturating_add(1);
                    true
                }
                // Full: it stopped keeping up. Closed: it is gone.
                Err(_) => false,
            }
        });
        queued
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Delivery is proven end to end (tests/events.rs and tests/retained.rs): a
    // local Tx/Rx pair is never bound, so it cannot carry a value here.
    #[test]
    fn event_subscribers_start_empty() {
        let subs = EventSubscribers::new();
        assert!(subs.is_empty());
        assert_eq!(subs.len(), 0);
    }
}
