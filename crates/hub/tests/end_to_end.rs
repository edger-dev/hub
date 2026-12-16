#![allow(clippy::unwrap_used, clippy::expect_used)]
//! The real `node` crate against the real hub: reverse-dial, register, appear in
//! live discovery, and answer a consumer's routed call (§2.1, §2.5, §2.6).

use std::time::Duration;

use hub::{ServedHub, serve_connection};
use hub_protocol::service::ConsumerApiClient;
use hub_protocol::{Connector, ConnectorKind, LinkLabel, LinkSelector, NodeId, RoutedCall};

fn node_config(link: LinkLabel) -> node::NodeConfig {
    node::NodeConfig::new(
        NodeId("alpha".to_string()),
        link,
        Some(node::HubEndpoint("memory://e2e".to_string())),
        vec![Connector {
            id: "pm-0".to_string(),
            kind: ConnectorKind::ProcessManager,
        }],
        "1.2.3".to_string(),
    )
    .expect("config")
}

/// Attach a peer to the hub over a fresh memory link; returns the peer's side.
fn attach(hub: &ServedHub) -> vox::MemoryLink {
    let (peer_link, hub_link) = vox::memory_link_pair(16);
    let hub = hub.clone();
    tokio::spawn(async move {
        let _ = serve_connection(hub, hub_link).await;
    });
    peer_link
}

#[tokio::test]
async fn node_registers_appears_in_discovery_and_answers_a_routed_call() {
    let hub: ServedHub = ServedHub::new();

    // 1. The real node daemon reverse-dials the real hub and registers.
    let node_conn = tokio::time::timeout(
        Duration::from_secs(10),
        node::serve_and_register(attach(&hub), &node_config(LinkLabel::stable())),
    )
    .await
    .expect("no timeout")
    .expect("node should register with the hub");

    // 2. A consumer sees it in live discovery (§2.6).
    let consumer: ConsumerApiClient = vox::initiator_on(attach(&hub))
        .establish_connection()
        .await
        .expect("consumer establish")
        .open_lane()
        .await
        .expect("open ConsumerApi lane");

    let snapshot = consumer.topology().await.expect("topology");
    assert_eq!(snapshot.nodes.len(), 1, "the node is discoverable");
    assert_eq!(snapshot.nodes[0].node, NodeId("alpha".to_string()));
    assert_eq!(snapshot.nodes[0].links.len(), 1);
    assert!(snapshot.nodes[0].links[0].link.is_stable());
    assert_eq!(snapshot.nodes[0].links[0].connectors[0].id, "pm-0");

    // 3. A routed call reaches the node. The stub refuses every call, so the
    //    error must come back as the *node's* — proving the hub delivered it and
    //    preserved which side failed.
    let result = consumer
        .route(
            LinkSelector::node(NodeId("alpha".to_string())),
            RoutedCall {
                connector: "pm-0".to_string(),
                method: "spawn".to_string(),
                payload: vec![1, 2, 3],
            },
        )
        .await;
    // Structurally the node's own refusal — the hub delivered it and the error
    // says which side failed (§ route-error spec).
    match result.expect_err("the stub refuses every call") {
        vox::VoxError::User(route_error) => match *route_error {
            hub_protocol::RouteError::Node(hub_protocol::NodeError::UnknownConnector) => {}
            other => panic!("expected the node's UnknownConnector, got {other:?}"),
        },
        other => panic!("expected a domain error, got {other:?}"),
    }

    // 4. Routing to an unknown node is the hub's failure, not a node's (§2.5).
    let result = consumer
        .route(
            LinkSelector::node(NodeId("ghost".to_string())),
            RoutedCall {
                connector: "pm-0".to_string(),
                method: "spawn".to_string(),
                payload: vec![],
            },
        )
        .await;
    match result.expect_err("routing to a ghost must fail") {
        vox::VoxError::User(route_error) => match *route_error {
            hub_protocol::RouteError::Hub(hub_protocol::HubError::UnknownNode) => {}
            other => panic!("expected the hub's UnknownNode, got {other:?}"),
        },
        other => panic!("expected a domain error, got {other:?}"),
    }

    drop(node_conn);
}

fn owned_topology(got: vox::SelfRef<hub_protocol::TopologyEvent>) -> hub_protocol::TopologyEvent {
    let mut out = None;
    let _ = got.map(|e| out = Some(e));
    out.expect("a topology event")
}

#[tokio::test]
async fn stale_node_connection_close_does_not_drop_replacement() {
    let hub: ServedHub = ServedHub::new();

    // Subscribe to topology events so we observe any spurious disconnect.
    let consumer_conn = vox::initiator_on(attach(&hub))
        .establish_connection()
        .await
        .expect("consumer establish");
    let consumer: ConsumerApiClient = consumer_conn.open_lane().await.expect("ConsumerApi lane");
    let sub_client: ConsumerApiClient = consumer_conn
        .open_lane()
        .await
        .expect("ConsumerApi sub lane");
    let (tx, mut rx) = vox::channel::<hub_protocol::TopologyEvent>();
    let _subscription = tokio::spawn(async move {
        let _ = sub_client.subscribe_topology(tx).await;
    });
    // Wait until the hub has registered the topology subscriber.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while hub.subscriber_count().await == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "topology subscriber did not attach"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 1. Connection A registers (alpha, stable).
    let (peer_a, hub_a) = vox::memory_link_pair(16);
    let hub_for_a = hub.clone();
    let serve_a = tokio::spawn(async move { serve_connection(hub_for_a, hub_a).await });
    let conn_a = tokio::time::timeout(
        Duration::from_secs(10),
        node::serve_and_register(peer_a, &node_config(LinkLabel::stable())),
    )
    .await
    .expect("no timeout A")
    .expect("node A should register");

    let connected = owned_topology(
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("NodeConnected timeout")
            .expect("recv ok")
            .expect("stream open"),
    );
    assert!(
        matches!(&connected, hub_protocol::TopologyEvent::NodeConnected(info) if info.node == NodeId("alpha".to_string())),
        "expected NodeConnected(alpha), got {connected:?}"
    );

    // 2. Connection B registers the same (alpha, stable), replacing A.
    let (peer_b, hub_b) = vox::memory_link_pair(16);
    let hub_for_b = hub.clone();
    let serve_b = tokio::spawn(async move { serve_connection(hub_for_b, hub_b).await });
    let conn_b = tokio::time::timeout(
        Duration::from_secs(10),
        node::serve_and_register(peer_b, &node_config(LinkLabel::stable())),
    )
    .await
    .expect("no timeout B")
    .expect("node B should register");

    // 3. Stale connection A closes and finishes its hub-side teardown.
    conn_a.shutdown().expect("shutdown A");
    drop(conn_a);
    tokio::time::timeout(Duration::from_secs(5), serve_a)
        .await
        .expect("serve_a teardown timeout")
        .expect("serve_a join")
        .expect("serve_a ok");

    // 4. B must still be listed, and no disconnect event may have been broadcast.
    let snapshot = consumer.topology().await.expect("topology after A closed");
    assert_eq!(
        snapshot.nodes.len(),
        1,
        "replacement connection B must remain listed after stale connection A closes"
    );
    assert_eq!(snapshot.nodes[0].node, NodeId("alpha".to_string()));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err(),
        "stale connection A must not broadcast NodeDisconnected or LinkDisconnected"
    );

    // 5. Closing live connection B removes the node and emits NodeDisconnected.
    conn_b.shutdown().expect("shutdown B");
    drop(conn_b);
    tokio::time::timeout(Duration::from_secs(5), serve_b)
        .await
        .expect("serve_b teardown timeout")
        .expect("serve_b join")
        .expect("serve_b ok");

    let disconnected = owned_topology(
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("NodeDisconnected timeout")
            .expect("recv ok")
            .expect("stream open"),
    );
    assert!(
        matches!(&disconnected, hub_protocol::TopologyEvent::NodeDisconnected(id) if *id == NodeId("alpha".to_string())),
        "expected NodeDisconnected(alpha), got {disconnected:?}"
    );
    assert!(
        consumer
            .topology()
            .await
            .expect("topology after B closed")
            .nodes
            .is_empty(),
        "node should disappear once live connection B closes"
    );
}
