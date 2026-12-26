//! End-to-end: after the hub drops the connection, the node re-dials and
//! re-registers — reconnect forever (§2.1).

// Test code: panicking on a setup failure *is* the failure signal, and the
// `allow-*-in-tests` clippy config only reaches `#[test]` bodies, not the
// top-level helpers/impls here.
// rule: jig::rust::no-unwrap-in-lib (test carve-out)
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hub_protocol::service::{ConsumerApiDispatcher, NodeIngressDispatcher};
use hub_protocol::{
    AuthChallenge, AuthProof, ConsumerApi, HubError, HubEvent, LinkInfo, LinkLabel, LinkSelector,
    NodeId, NodeInfo, NodeIngress, Registration, RouteError, RoutedCall, RoutedReply, SessionInfo,
    TopologyEvent, TopologySnapshot,
};
use node::connector::Connectors;
use node::reconnect::{Backoff, DialOutcome, SelfCheck};
use node::{HubEndpoint, NodeConfig};

/// A stand-in hub that records every registration it receives.
#[derive(Clone)]
struct CountingHub {
    registrations: Arc<Mutex<Vec<Registration>>>,
}

impl NodeIngress for CountingHub {
    async fn authenticate(&self, _token: String) -> Result<(), HubError> {
        Ok(())
    }

    async fn authentication_challenge(&self) -> Result<AuthChallenge, HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn authenticate_key(&self, _proof: AuthProof) -> Result<(), HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn register(&self, registration: Registration) -> Result<(), HubError> {
        self.registrations
            .lock()
            .expect("registrations mutex poisoned")
            .push(registration);
        Ok(())
    }
}

fn config() -> NodeConfig {
    NodeConfig::new(
        NodeId("alpha".to_string()),
        LinkLabel::stable(),
        Some(HubEndpoint("memory://test".to_string())),
        vec![],
        "0.0.0".to_string(),
    )
    .expect("config")
}

#[tokio::test]
async fn node_re_registers_after_the_hub_drops_the_connection() {
    let registrations = Arc::new(Mutex::new(Vec::new()));
    let drops = Arc::new(Mutex::new(0usize));

    // Every dial attempt gets a fresh link and a fresh fake hub — the hub that
    // "comes back" after a blink. Each hub holds its connection briefly, then
    // shuts it down, which is the disconnect the node must recover from.
    let dial = {
        let registrations = Arc::clone(&registrations);
        move || {
            let registrations = Arc::clone(&registrations);
            async move {
                let (node_link, hub_link) = vox::memory_link_pair(16);
                tokio::spawn(async move {
                    let factory = vox::lane_acceptor_fn(
                        move |request: &vox::LaneRequest,
                              lane: vox::PendingLane|
                              -> Result<(), vox::LaneRejection> {
                            match request.service() {
                                "NodeIngress" => {
                                    lane.handle_with(NodeIngressDispatcher::new(CountingHub {
                                        registrations: Arc::clone(&registrations),
                                    }));
                                    Ok(())
                                }
                                _ => Err(vox::LaneRejection::new(
                                    vox::LaneRejectReason::UnknownService,
                                )),
                            }
                        },
                    );
                    let connection = vox::acceptor_on(hub_link)
                        .on_lane(factory)
                        .establish_connection()
                        .await
                        .expect("hub establish");
                    // Stay up long enough for the node to register, then blink.
                    // `shutdown()` (not a bare drop) is what signals the peer: a
                    // memory link keeps its driver tasks alive when a handle is
                    // dropped, so nothing would close. Over a real transport a
                    // dying hub sends FIN/RST and has the same effect.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    connection.shutdown().expect("hub shutdown");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    drop(connection);
                });
                Some(node_link)
            }
        }
    };

    // Stop the loop once the node has survived two disconnects.
    let observe = {
        let drops = Arc::clone(&drops);
        move |outcome: DialOutcome| {
            if outcome == DialOutcome::ConnectedThenDropped {
                let mut seen = drops.lock().expect("drops mutex poisoned");
                *seen += 1;
                return *seen < 2;
            }
            true
        }
    };

    let backoff = Backoff {
        initial: Duration::from_millis(5),
        max: Duration::from_millis(20),
    };

    tokio::time::timeout(
        Duration::from_secs(20),
        node::reconnect::run(&config(), &backoff, dial, tokio::time::sleep, observe),
    )
    .await
    .expect("reconnect loop should finish once the observer stops it");

    // Reconnect forever (§2.1): the node came back and registered again.
    let count = registrations.lock().expect("registrations mutex").len();
    assert!(
        count >= 2,
        "node should have re-registered after a disconnect, saw {count} registration(s)"
    );
    assert_eq!(
        *drops.lock().expect("drops mutex"),
        2,
        "survived two blinks"
    );
}

#[derive(Clone)]
struct SelfCheckHub {
    registrations: Arc<AtomicUsize>,
    listed: Arc<AtomicBool>,
    fail_first: Arc<AtomicUsize>,
    topology_calls: Arc<AtomicUsize>,
}

impl NodeIngress for SelfCheckHub {
    async fn authenticate(&self, _token: String) -> Result<(), HubError> {
        Ok(())
    }

    async fn authentication_challenge(&self) -> Result<AuthChallenge, HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn authenticate_key(&self, _proof: AuthProof) -> Result<(), HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn register(&self, _registration: Registration) -> Result<(), HubError> {
        self.registrations.fetch_add(1, Ordering::SeqCst);
        self.listed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

impl ConsumerApi for SelfCheckHub {
    async fn authenticate(&self, _token: String) -> Result<(), HubError> {
        Ok(())
    }

    async fn authentication_challenge(&self) -> Result<AuthChallenge, HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn authenticate_key(&self, _proof: AuthProof) -> Result<(), HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn topology(&self) -> Result<TopologySnapshot, HubError> {
        self.local_topology().await
    }

    async fn local_topology(&self) -> Result<TopologySnapshot, HubError> {
        let call = self.topology_calls.fetch_add(1, Ordering::SeqCst);
        if call < self.fail_first.load(Ordering::SeqCst) {
            return Err(HubError::Internal("transient topology error".into()));
        }
        let nodes = if self.listed.load(Ordering::SeqCst) {
            vec![NodeInfo {
                node: NodeId("alpha".to_string()),
                links: vec![LinkInfo {
                    link: LinkLabel::stable(),
                    connectors: vec![],
                }],
            }]
        } else {
            vec![]
        };
        Ok(TopologySnapshot { nodes })
    }

    async fn subscribe_topology(&self, _events: vox::Tx<TopologyEvent>) -> Result<(), HubError> {
        Ok(())
    }

    async fn subscribe_local_topology(
        &self,
        _events: vox::Tx<TopologyEvent>,
    ) -> Result<(), HubError> {
        Err(HubError::Rejected("not used by this test".into()))
    }

    async fn route(
        &self,
        _target: LinkSelector,
        _call: RoutedCall,
    ) -> Result<RoutedReply, RouteError> {
        Err(RouteError::Hub(HubError::UnknownNode))
    }

    async fn publish(&self, _event: HubEvent) -> Result<u32, HubError> {
        Ok(0)
    }

    async fn subscribe_events(
        &self,
        _prefix: String,
        _events: vox::Tx<HubEvent>,
    ) -> Result<(), HubError> {
        Ok(())
    }

    async fn subscribe_local_events(
        &self,
        _prefix: String,
        _events: vox::Tx<HubEvent>,
    ) -> Result<(), HubError> {
        Ok(())
    }

    async fn sessions(&self) -> Result<Vec<SessionInfo>, HubError> {
        Ok(vec![])
    }

    async fn local_sessions(&self) -> Result<Vec<SessionInfo>, HubError> {
        Ok(vec![])
    }

    async fn send_session(
        &self,
        _target: String,
        _id: String,
        _body: String,
    ) -> Result<(), HubError> {
        Err(HubError::UnknownNode)
    }

    async fn forward_session(
        &self,
        _target: String,
        _message: hub_protocol::SessionMessage,
    ) -> Result<(), HubError> {
        Err(HubError::UnknownNode)
    }
}

fn spawn_self_check_hub(
    hub: SelfCheckHub,
    hub_link: vox::MemoryLink,
) -> tokio::sync::oneshot::Sender<()> {
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let factory = vox::lane_acceptor_fn(
            move |request: &vox::LaneRequest,
                  lane: vox::PendingLane|
                  -> Result<(), vox::LaneRejection> {
                match request.service() {
                    "NodeIngress" => {
                        lane.handle_with(NodeIngressDispatcher::new(hub.clone()));
                        Ok(())
                    }
                    "ConsumerApi" => {
                        lane.handle_with(ConsumerApiDispatcher::new(hub.clone()));
                        Ok(())
                    }
                    _ => Err(vox::LaneRejection::new(
                        vox::LaneRejectReason::UnknownService,
                    )),
                }
            },
        );
        let connection = vox::acceptor_on(hub_link)
            .on_lane(factory)
            .establish_connection()
            .await
            .expect("hub establish");
        tokio::select! {
            _ = connection.closed() => {}
            _ = stop_rx => {
                let _ = connection.shutdown();
                let _ = tokio::time::timeout(Duration::from_secs(1), connection.closed()).await;
            }
        }
    });
    stop_tx
}

#[tokio::test]
async fn node_redials_when_hub_drops_registration_while_link_stays_up() {
    let registrations = Arc::new(AtomicUsize::new(0));
    let listed = Arc::new(AtomicBool::new(false));
    let topology_calls = Arc::new(AtomicUsize::new(0));
    let hub = SelfCheckHub {
        registrations: Arc::clone(&registrations),
        listed: Arc::clone(&listed),
        fail_first: Arc::new(AtomicUsize::new(0)),
        topology_calls: Arc::clone(&topology_calls),
    };

    // Once the first registration lands, silently drop it on the hub side
    // while keeping the connection alive.
    let drop_task = {
        let registrations = Arc::clone(&registrations);
        let listed = Arc::clone(&listed);
        tokio::spawn(async move {
            while registrations.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            listed.store(false, Ordering::SeqCst);
        })
    };

    let stops = Arc::new(Mutex::new(Vec::new()));
    let dial = {
        let hub = hub.clone();
        let stops = Arc::clone(&stops);
        move || {
            let hub = hub.clone();
            let stops = Arc::clone(&stops);
            async move {
                let (node_link, hub_link) = vox::memory_link_pair(16);
                let stop_tx = spawn_self_check_hub(hub, hub_link);
                stops.lock().expect("stops").push(stop_tx);
                Some(node_link)
            }
        }
    };

    let observe = {
        let registrations = Arc::clone(&registrations);
        move |outcome: DialOutcome| {
            // Stop once the node has redialed and re-registered after the silent drop.
            !(outcome == DialOutcome::ConnectedThenDropped
                && registrations.load(Ordering::SeqCst) >= 2)
        }
    };

    let backoff = Backoff {
        initial: Duration::from_millis(5),
        max: Duration::from_millis(20),
    };
    let self_check = SelfCheck {
        interval: Duration::from_millis(25),
        timeout: Duration::from_millis(500),
        max_misses: 2,
    };

    // Wait until a second registration occurs, then shut down the second hub
    // connection so `observe` sees `ConnectedThenDropped` and exits cleanly.
    let finish_task = {
        let registrations = Arc::clone(&registrations);
        let stops = Arc::clone(&stops);
        tokio::spawn(async move {
            while registrations.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for tx in stops.lock().expect("stops").drain(..) {
                let _ = tx.send(());
            }
        })
    };

    tokio::time::timeout(
        Duration::from_secs(3),
        node::reconnect::run_with_self_check(
            &config(),
            Arc::new(Connectors::new()),
            &backoff,
            &self_check,
            dial,
            tokio::time::sleep,
            observe,
        ),
    )
    .await
    .expect("node must detect dropped registration and re-register within the check window");

    let _ = drop_task.await;
    let _ = finish_task.await;
    assert!(
        registrations.load(Ordering::SeqCst) >= 2,
        "node must have re-registered after silent hub drop"
    );
}

#[tokio::test]
async fn transient_self_check_rpc_failure_does_not_redial() {
    let registrations = Arc::new(AtomicUsize::new(0));
    let listed = Arc::new(AtomicBool::new(false));
    let topology_calls = Arc::new(AtomicUsize::new(0));
    let hub = SelfCheckHub {
        registrations: Arc::clone(&registrations),
        listed: Arc::clone(&listed),
        fail_first: Arc::new(AtomicUsize::new(3)),
        topology_calls: Arc::clone(&topology_calls),
    };

    let stops = Arc::new(Mutex::new(Vec::new()));
    let dial = {
        let hub = hub.clone();
        let stops = Arc::clone(&stops);
        move || {
            let hub = hub.clone();
            let stops = Arc::clone(&stops);
            async move {
                let (node_link, hub_link) = vox::memory_link_pair(16);
                let stop_tx = spawn_self_check_hub(hub, hub_link);
                stops.lock().expect("stops").push(stop_tx);
                Some(node_link)
            }
        }
    };

    // Wait for 4 self-check calls (3 transient errors + 1 healthy response),
    // then shut the hub down to end the test cleanly.
    let finish_task = {
        let topology_calls = Arc::clone(&topology_calls);
        let stops = Arc::clone(&stops);
        tokio::spawn(async move {
            while topology_calls.load(Ordering::SeqCst) < 4 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for tx in stops.lock().expect("stops").drain(..) {
                let _ = tx.send(());
            }
        })
    };

    let backoff = Backoff {
        initial: Duration::from_millis(5),
        max: Duration::from_millis(20),
    };
    let self_check = SelfCheck {
        interval: Duration::from_millis(20),
        timeout: Duration::from_millis(500),
        max_misses: 1,
    };

    tokio::time::timeout(
        Duration::from_secs(3),
        node::reconnect::run_with_self_check(
            &config(),
            Arc::new(Connectors::new()),
            &backoff,
            &self_check,
            dial,
            tokio::time::sleep,
            |_| false,
        ),
    )
    .await
    .expect("test should finish after 4 self-check calls");

    let _ = finish_task.await;
    assert_eq!(
        registrations.load(Ordering::SeqCst),
        1,
        "transient RPC errors must not cause the node to redial"
    );
    assert!(
        topology_calls.load(Ordering::SeqCst) >= 4,
        "self-check should have survived 3 transient failures and completed a healthy check"
    );
}
