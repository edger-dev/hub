//! The hub's shared state — the registry plus its discovery subscribers.
//!
//! Every mutation goes through here so the topology and the tail can never
//! disagree: the event a change implies is broadcast as part of applying it.
//!
//! implements: 9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc@9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! implements: 9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993@9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use std::marker::PhantomData;
use std::sync::Arc;

use hub_protocol::{
    HubError, LinkSelector, NodeLink, Registration, TopologyEvent, TopologySnapshot, TrustStore,
};
use tokio::sync::{Mutex, mpsc, oneshot};
use vox::Tx;

use crate::discovery::Subscribers;
use crate::events::EventSubscribers;
use crate::peers::{Carried, Peers};
use crate::registry::Registry;
use crate::retained::RetainedStore;
use crate::sessions::Sessions;

/// Shared hub state, cloneable across connection tasks.
///
/// `T` is the per-link handle used to call a node back (a `NodeService` client
/// in production), which keeps this testable without a transport.
pub struct Hub<T> {
    inner: Arc<Mutex<Inner<T>>>,
    /// Event subscribers, under a lock of their own: a slow subscriber must not
    /// hold up registration or routing.
    events: Arc<Mutex<EventSubscribers>>,
    /// This hub's name and its peer hubs.
    peers: Peers,
    sessions: Sessions,
    auth_token: Option<std::sync::Arc<str>>,
    auth_trust: TrustStore,
}

struct Inner<T> {
    registry: Registry<T>,
    subscribers: Subscribers,
    _links: PhantomData<T>,
}

impl<T> Clone for Hub<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            events: Arc::clone(&self.events),
            peers: self.peers.clone(),
            sessions: self.sessions.clone(),
            auth_token: self.auth_token.clone(),
            auth_trust: self.auth_trust.clone(),
        }
    }
}

impl<T: Clone + Send + 'static> Default for Hub<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone + Send + 'static> Hub<T> {
    /// A hub with nothing connected.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                registry: Registry::new(),
                subscribers: Subscribers::new(),
                _links: PhantomData,
            })),
            events: Arc::new(Mutex::new(EventSubscribers::new())),
            peers: Peers::default(),
            sessions: Sessions::default(),
            auth_token: None,
            auth_trust: TrustStore::default(),
        }
    }

    /// Configure optional local on-disk persistence for retained snapshots,
    /// loading any existing snapshot from `dir` immediately.
    pub fn with_retained_store(self, dir: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        let store = RetainedStore::open_dir(dir)?;
        let mut events = self
            .events
            .try_lock()
            .map_err(|_| std::io::Error::other("hub events lock busy during setup"))?;
        events.set_store(store)?;
        drop(events);
        Ok(self)
    }

    /// Require this token on every inbound connection.
    pub fn with_auth_token(mut self, token: impl Into<Arc<str>>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// The credential required of inbound connections, when one is configured.
    pub fn auth_token(&self) -> Option<Arc<str>> {
        self.auth_token.clone()
    }

    /// Trust these public keys on inbound connections.
    pub fn with_auth_trust(mut self, trust: TrustStore) -> Self {
        self.auth_trust = trust;
        self
    }

    /// Public keys trusted on inbound connections.
    pub fn auth_trust(&self) -> TrustStore {
        self.auth_trust.clone()
    }

    /// This hub, named and peered by `peers`; events carried from a peer
    /// enter this hub's fan-out, never to a peer's own subscription. Needs a
    /// tokio runtime.
    pub fn with_peers(mut self, peers: Peers) -> Self {
        let (sink, mut carried) = mpsc::channel::<Carried>(1024);
        peers.set_sink(sink);
        // A peer's own topology events enter this hub's topology fan-out,
        // never its local-only subscribers (a peer hub's tail), so they cross
        // one hop and never echo.
        let (topo_sink, mut carried_topology) = mpsc::channel::<TopologyEvent>(1024);
        peers.set_topology_sink(topo_sink);
        let events = Arc::clone(&self.events);
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            while let Some(carried) = carried.recv().await {
                match carried {
                    Carried::Event { peer, event } => {
                        events.lock().await.publish_carried(&peer, &event);
                    }
                    Carried::Lost { peer } => {
                        let mut locked = events.lock().await;
                        locked.clear_carried(&peer);
                        locked.drop_followers();
                    }
                    Carried::Released { peer } => {
                        events.lock().await.clear_carried(&peer);
                    }
                }
            }
        });
        tokio::spawn(async move {
            while let Some(event) = carried_topology.recv().await {
                inner.lock().await.subscribers.broadcast_carried(event);
            }
        });
        self.peers = peers;
        self
    }

    /// This hub's name and its peers.
    pub fn peers(&self) -> &Peers {
        &self.peers
    }

    /// Register a link and broadcast the topology change it implies (§2.1, §2.6).
    ///
    /// Returns the registration token that [`Hub::disconnect`] requires so a
    /// stale connection's teardown cannot remove a newer registration.
    pub async fn register(&self, registration: Registration, handle: T) -> u64 {
        let mut inner = self.inner.lock().await;
        let (id, event) = inner.registry.register(registration, handle);
        if let Some(event) = event {
            inner.subscribers.broadcast(event);
        }
        id
    }

    /// Drop a link if `registration` still matches the current entry, and
    /// broadcast the topology change it implies (§2.6).
    pub async fn disconnect(&self, target: &NodeLink, registration: u64) {
        let mut inner = self.inner.lock().await;
        if let Some(event) = inner.registry.remove(target, registration) {
            inner.subscribers.broadcast(event);
        }
    }

    /// The live topology (§2.6).
    pub async fn snapshot(&self) -> TopologySnapshot {
        self.inner.lock().await.registry.snapshot()
    }

    pub(crate) fn register_session(
        &self,
        info: hub_protocol::SessionInfo,
        client: hub_protocol::service::SessionServiceClient,
    ) -> Result<u64, HubError> {
        self.sessions.register(info, client)
    }

    pub(crate) fn unregister_session(&self, id: &str, registration: u64) {
        self.sessions.unregister(id, registration);
    }

    pub(crate) fn local_sessions(&self) -> Vec<hub_protocol::SessionInfo> {
        self.sessions.snapshot()
    }

    pub(crate) fn session_is_current(&self, id: &str, registration: u64) -> bool {
        self.sessions.is_current(id, registration)
    }

    pub(crate) fn session_client(
        &self,
        id: &str,
    ) -> Option<(
        hub_protocol::SessionInfo,
        hub_protocol::service::SessionServiceClient,
    )> {
        self.sessions.client(id)
    }

    /// Attach a consumer to the live topology tail (§2.6): this hub's local
    /// changes and the events carried from one-hop peers. The returned receiver
    /// resolves once the consumer is gone (or fell too far behind) and its call
    /// should return.
    pub async fn subscribe(&self, events: Tx<TopologyEvent>) -> oneshot::Receiver<()> {
        self.inner.lock().await.subscribers.add(events)
    }

    /// Attach a peer hub to this hub's own topology tail: atomically snapshot
    /// the currently connected local nodes as initial `NodeConnected` events
    /// and register a local-only subscriber under the same lock, so no local
    /// change falls between the replay and the live tail, and no event carried
    /// from another peer is ever delivered. The returned receiver resolves once
    /// the subscriber is gone.
    pub async fn subscribe_local_topology(
        &self,
        events: Tx<TopologyEvent>,
    ) -> oneshot::Receiver<()> {
        let mut inner = self.inner.lock().await;
        let initial: Vec<TopologyEvent> = inner
            .registry
            .snapshot()
            .nodes
            .into_iter()
            .map(TopologyEvent::NodeConnected)
            .collect();
        inner.subscribers.add_local(events, initial)
    }

    /// Resolve a routing target to the handle that should answer it (§2.5).
    pub async fn resolve(&self, target: &LinkSelector) -> Result<T, HubError> {
        let inner = self.inner.lock().await;
        inner
            .registry
            .resolve(target)
            .map(|(_, entry)| entry.handle.clone())
    }

    /// Apply opt-in retention and queue an event for every subscriber whose
    /// prefix matches its topic; returns how many it was queued for. Never
    /// waits on a subscriber.
    pub async fn publish(&self, event: hub_protocol::HubEvent) -> Result<u32, HubError> {
        self.events
            .lock()
            .await
            .publish(&event)
            .map_err(|err| HubError::Internal(format!("retained store write failed: {err}")))
    }

    /// Attach a consumer to every event whose topic starts with `prefix`; its
    /// first event says the subscription is live. The returned receiver
    /// resolves once the consumer is gone or dropped for falling behind.
    pub async fn subscribe_events(
        &self,
        prefix: String,
        events: Tx<hub_protocol::HubEvent>,
    ) -> tokio::sync::oneshot::Receiver<()> {
        let hello = hub_protocol::HubEvent::new(
            hub_protocol::SUBSCRIBED_TOPIC,
            prefix.clone().into_bytes(),
        );
        self.events.lock().await.add(prefix, events, hello)
    }

    /// As [`Hub::subscribe_events`], for a peer hub: only events published
    /// here, never ones carried from a peer.
    pub async fn subscribe_local_events(
        &self,
        prefix: String,
        events: Tx<hub_protocol::HubEvent>,
    ) -> tokio::sync::oneshot::Receiver<()> {
        let hello = hub_protocol::HubEvent::new(
            hub_protocol::SUBSCRIBED_TOPIC,
            prefix.clone().into_bytes(),
        );
        self.events.lock().await.add_local(prefix, events, hello)
    }

    /// How many event subscribers are attached, peer hubs' included
    /// (test/observability helper).
    pub async fn event_subscriber_count(&self) -> usize {
        self.events.lock().await.len()
    }

    /// How many subscribers are attached (test/observability helper).
    pub async fn subscriber_count(&self) -> usize {
        self.inner.lock().await.subscribers.len()
    }
}
