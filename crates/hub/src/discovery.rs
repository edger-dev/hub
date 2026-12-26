//! Discovery fan-out — the live topology tail (§2.6).
//!
//! Consumers subscribe with a `Tx<TopologyEvent>`; every registry change is
//! delivered to all of them. Subscribers come in two kinds: a plain consumer
//! sees local changes and events carried from one-hop peers, while a *local*
//! subscriber (a peer hub following this hub's tail) carries only local changes
//! the caller chose to hand it — never one forwarded from another peer, so a
//! topology event crosses one hop and never echoes.
//!
//! Each subscriber has a bounded queue of its own and a task that forwards
//! from it, so a registry change never waits on a subscriber: one that falls
//! [`QUEUE`] events behind, or whose connection is gone, is dropped silently.
//!
//! implements: 7c924d1c2994326c261f907f81c39f0fa676381b53f7898556893bb4f750d85c@7c924d1c2994326c261f907f81c39f0fa676381b53f7898556893bb4f750d85c
//! implements: 9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993@9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993

use hub_protocol::TopologyEvent;
use tokio::sync::{mpsc, oneshot};
use vox::Tx;

/// Topology events one subscriber may fall behind by before it is dropped.
const QUEUE: usize = 256;

/// One subscriber: its queue and the token whose drop stops its forwarding
/// task (its channel is then closed).
struct Subscriber {
    /// A peer hub's own tail: never handed a topology event carried from a
    /// peer, so nothing echoes.
    local_only: bool,
    queue: mpsc::Sender<TopologyEvent>,
    _evict: oneshot::Sender<()>,
}

/// The set of live topology subscribers.
#[derive(Default)]
pub struct Subscribers {
    subscribers: Vec<Subscriber>,
}

impl Subscribers {
    /// No subscribers yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a consumer's channel to the fan-out: matching local changes and
    /// events carried from peers. Returns the receiver that resolves when the
    /// subscriber is gone — the call holding its channel open then returns.
    pub fn add(&mut self, events: Tx<TopologyEvent>) -> oneshot::Receiver<()> {
        self.insert(events, false)
    }

    /// Add a local-only subscriber (a peer hub following this hub): `initial`
    /// is sent first, then every change handed to [`Subscribers::broadcast`];
    /// [`Subscribers::broadcast_carried`] never reaches it.
    pub fn add_local(
        &mut self,
        events: Tx<TopologyEvent>,
        initial: Vec<TopologyEvent>,
    ) -> oneshot::Receiver<()> {
        self.insert_with(events, initial, true)
    }

    fn insert(&mut self, events: Tx<TopologyEvent>, local_only: bool) -> oneshot::Receiver<()> {
        self.insert_with(events, Vec::new(), local_only)
    }

    fn insert_with(
        &mut self,
        events: Tx<TopologyEvent>,
        initial: Vec<TopologyEvent>,
        local_only: bool,
    ) -> oneshot::Receiver<()> {
        self.subscribers.retain(|s| !s.queue.is_closed());
        let (queue, mut queued) = mpsc::channel::<TopologyEvent>(QUEUE);
        let (alive, gone) = oneshot::channel::<()>();
        let (evict, mut evicted) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut alive = alive;
            // Send the captured initial state first, before draining live events.
            for event in initial {
                tokio::select! {
                    sent = events.send(event) => if sent.is_err() { return },
                    _ = alive.closed() => return,
                    _ = &mut evicted => return,
                }
            }
            loop {
                let event = tokio::select! {
                    event = queued.recv() => match event {
                        Some(event) => event,
                        None => break,
                    },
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
            local_only,
            queue,
            _evict: evict,
        });
        gone
    }

    /// How many subscribers are currently attached.
    pub fn len(&self) -> usize {
        self.subscribers
            .iter()
            .filter(|s| !s.queue.is_closed())
            .count()
    }

    /// Whether anyone is listening.
    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// Deliver a local registry change to every subscriber, dropping those that
    /// have gone away or fallen behind. Returns the number it was queued for.
    pub fn broadcast(&mut self, event: TopologyEvent) -> usize {
        self.fan_out(event, true)
    }

    /// Deliver a topology event carried from a one-hop peer: only plain
    /// consumers see it; a local-only subscriber (a peer hub's tail) never
    /// does, so the event crosses one hop and never echoes. Returns the number
    /// it was queued for.
    pub fn broadcast_carried(&mut self, event: TopologyEvent) -> usize {
        self.fan_out(event, false)
    }

    fn fan_out(&mut self, event: TopologyEvent, local: bool) -> usize {
        let mut delivered = 0;
        self.subscribers.retain(|s| {
            if s.local_only && !local {
                return !s.queue.is_closed();
            }
            match s.queue.try_send(event.clone()) {
                Ok(()) => {
                    delivered += 1;
                    true
                }
                // Full: it stopped keeping up. Closed: it is gone.
                Err(_) => false,
            }
        });
        delivered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // NOTE: delivery is deliberately *not* unit-tested here. A `Tx` only carries
    // values once the framework binds it, which happens when the handle is passed
    // in an RPC method's arguments (see vox's `channel()` docs); a locally paired
    // Tx/Rx never binds, so `send` would block forever. Fan-out delivery is proven
    // end-to-end against real `subscribe_topology` / `subscribe_local_topology`
    // calls instead (tests/peers.rs).

    #[test]
    fn subscribers_start_empty() {
        let subs = Subscribers::new();
        assert!(subs.is_empty());
        assert_eq!(subs.len(), 0);
    }
}
