//! The hub's shared state — the registry plus its discovery subscribers.
//!
//! Every mutation goes through here so the topology and the tail can never
//! disagree: the event a change implies is broadcast as part of applying it.
//!
//! implements: 9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc@9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use std::sync::Arc;

use hub_protocol::{HubError, LinkSelector, NodeLink, Registration, TopologySnapshot, TrustStore};
use tokio::sync::Mutex;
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

impl<T: Clone> Default for Hub<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> Hub<T> {
    /// A hub with nothing connected.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                registry: Registry::new(),
                subscribers: Subscribers::new(),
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
        let (sink, mut carried) = tokio::sync::mpsc::channel::<Carried>(1024);
        peers.set_sink(sink);
        let events = Arc::clone(&self.events);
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
            inner.subscribers.broadcast(event).await;
        }
        id
    }

    /// Drop a link if `registration` still matches the current entry, and
    /// broadcast the topology change it implies (§2.6).
    pub async fn disconnect(&self, target: &NodeLink, registration: u64) {
        let mut inner = self.inner.lock().await;
        if let Some(event) = inner.registry.remove(target, registration) {
            inner.subscribers.broadcast(event).await;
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

    /// Attach a consumer to the live topology tail (§2.6).
    pub async fn subscribe(&self, events: Tx<hub_protocol::TopologyEvent>) -> u64 {
        self.inner.lock().await.subscribers.add(events)
    }

    /// Drop one topology subscriber; its connection, if any, is then free.
    pub async fn unsubscribe_topology(&self, id: u64) {
        self.inner.lock().await.subscribers.remove(id);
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
