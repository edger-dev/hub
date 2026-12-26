#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Peer hubs: a consumer on one hub sees and reaches another hub's nodes one
//! hop away, as `<peer>::<node>`, and follows its events.
//!
//! implements: a297d880b240fa86f9872753ebc3009c0d3af0dd572ec9eaa2a17a3f815f8d45@55ffeceb39795324eb405923fdba976d6b9a2e959425e4dee7511dc681794e87

use std::sync::Arc;
use std::time::Duration;

use hub::{Dialer, Peers, ServedHub, serve_connection};
use hub_protocol::service::{ConsumerApiClient, PeerIngressClient};
use hub_protocol::{HubEvent, LinkLabel, LinkSelector, NodeId, RouteError, RoutedCall};
use node::files::{FileContents, PathRequest};
use node::{Connectors, FilesConnector};

fn attach(hub: &ServedHub) -> vox::MemoryLink {
    let (peer, hub_link) = vox::memory_link_pair(64);
    let hub = hub.clone();
    tokio::spawn(async move {
        let _ = serve_connection(hub, hub_link).await;
    });
    peer
}

/// A dialer reaching `remote` in memory and serving `local` on its reverse lane.
fn dialer(remote: &ServedHub, local: &ServedHub) -> Dialer {
    let peer = remote.peers().name().unwrap().to_string();
    let (remote, local) = (remote.clone(), local.clone());
    Arc::new(move || {
        let link = attach(&remote);
        let acceptor = hub::serve::peer_consumer_acceptor(&local, &peer);
        Box::pin(async move {
            vox::initiator_on(link)
                .on_lane(acceptor)
                .establish_connection()
                .await
                .map_err(|e| format!("{e:?}"))
        })
    })
}

fn recording_dialer(
    remote: &ServedHub,
    local: &ServedHub,
) -> (Dialer, Arc<std::sync::Mutex<Vec<vox::ConnectionHandle>>>) {
    let peer = remote.peers().name().unwrap().to_string();
    let (remote, local) = (remote.clone(), local.clone());
    let connections = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&connections);
    let dialer: Dialer = Arc::new(move || {
        let link = attach(&remote);
        let acceptor = hub::serve::peer_consumer_acceptor(&local, &peer);
        let recorded = Arc::clone(&recorded);
        Box::pin(async move {
            let connection = vox::initiator_on(link)
                .on_lane(acceptor)
                .establish_connection()
                .await
                .map_err(|e| format!("{e:?}"))?;
            recorded.lock().unwrap().push(connection.clone());
            Ok(connection)
        })
    });
    (dialer, connections)
}

async fn register_peer(connection: &vox::ConnectionHandle, name: &str) -> Result<(), String> {
    let ingress: PeerIngressClient = connection
        .open_lane()
        .await
        .map_err(|error| format!("{error:?}"))?;
    ingress
        .register(name.to_string())
        .await
        .map_err(|error| format!("{error:?}"))
}

fn forward_only_dialer(remote: &ServedHub) -> Dialer {
    let remote = remote.clone();
    Arc::new(move || {
        let link = attach(&remote);
        Box::pin(async move {
            vox::initiator_on(link)
                .establish_connection()
                .await
                .map_err(|e| format!("{e:?}"))
        })
    })
}

async fn consumer(hub: &ServedHub) -> ConsumerApiClient {
    let client: ConsumerApiClient = vox::initiator_on(attach(hub))
        .establish_connection()
        .await
        .expect("establish")
        .open_lane()
        .await
        .expect("lane");
    if let Some(token) = hub.auth_token() {
        client.authenticate(token.to_string()).await.unwrap();
    }
    client
}

/// A node named `name` on `hub`, serving a files connector over `dir`.
async fn node_on(hub: &ServedHub, name: &str, dir: &std::path::Path) -> vox::ConnectionHandle {
    let mut connectors = Connectors::new();
    connectors.register(Box::new(FilesConnector::new("files-0", dir)));
    let mut config = node::NodeConfig::new(
        NodeId(name.to_string()),
        LinkLabel::stable(),
        Some(node::HubEndpoint("memory://peers".to_string())),
        Vec::new(),
        "1.0.0".to_string(),
    )
    .expect("config");
    if let Some(token) = hub.auth_token() {
        config = config.with_auth_token(token.to_string());
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        node::serve_and_register_with(attach(hub), &config, Arc::new(connectors)),
    )
    .await
    .expect("no timeout")
    .expect("node registers")
}

fn read(path: &str) -> RoutedCall {
    RoutedCall {
        connector: "files-0".to_string(),
        method: "read".to_string(),
        payload: facet_json::to_string(&PathRequest {
            path: path.to_string(),
        })
        .unwrap()
        .into_bytes(),
    }
}

fn names(snapshot: &hub_protocol::TopologySnapshot) -> Vec<String> {
    let mut n: Vec<String> = snapshot.nodes.iter().map(|n| n.node.0.clone()).collect();
    n.sort();
    n
}

/// Until `check` holds, for up to five seconds.
async fn eventually<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..100 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never held");
}

/// Two hubs, `pc` and `edger`, each peered with the other.
fn two_hubs() -> (ServedHub, ServedHub) {
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    pc.peers().add("edger", dialer(&edger, &pc)).unwrap();
    edger.peers().add("pc", dialer(&pc, &edger)).unwrap();
    (pc, edger)
}

#[test]
fn a_qualified_id_names_the_peer_and_the_node() {
    let q = NodeId::qualified("edger", &NodeId("yolo".into()));
    assert_eq!(q.0, "edger::yolo");
    assert_eq!(q.split_peer(), Some(("edger", NodeId("yolo".into()))));
    assert_eq!(NodeId("yolo".into()).split_peer(), None);
}

#[test]
fn hub_peers_parses_name_equals_addr() {
    assert_eq!(
        hub::parse_peers(" edger=10.0.0.2:15400 , b=h:1").unwrap(),
        vec![
            ("edger".to_string(), "10.0.0.2:15400".to_string()),
            ("b".to_string(), "h:1".to_string())
        ]
    );
    assert_eq!(hub::parse_peers("").unwrap(), vec![]);
    assert!(hub::parse_peers("no-equals").is_err());
    assert!(
        hub::parse_peers("a::b=h:1").is_err(),
        "a peer name may not hold ::"
    );
    assert!(
        hub::parse_peers("a=h:1,a=h:2").is_err(),
        "a peer named twice"
    );
}

#[tokio::test]
async fn a_node_name_holding_the_separator_is_refused() {
    let hub = ServedHub::new();
    let dir = tempdir::TempDir::new("peers-sep").unwrap();
    let mut connectors = Connectors::new();
    connectors.register(Box::new(FilesConnector::new("files-0", dir.path())));
    let config = node::NodeConfig::new(
        NodeId("edger::yolo".to_string()),
        LinkLabel::stable(),
        Some(node::HubEndpoint("memory://peers".to_string())),
        Vec::new(),
        "1.0.0".to_string(),
    )
    .expect("config");
    let refused = tokio::time::timeout(
        Duration::from_secs(10),
        node::serve_and_register_with(attach(&hub), &config, Arc::new(connectors)),
    )
    .await
    .expect("no timeout");
    assert!(
        matches!(refused, Err(node::DialError::Rejected(_))),
        "{:?}",
        refused.err()
    );
    assert!(hub.snapshot().await.nodes.is_empty());
}

#[tokio::test]
async fn a_consumer_sees_and_reaches_a_peers_node() {
    let (pc, edger) = two_hubs();
    let dir = tempdir::TempDir::new("peers-route").unwrap();
    std::fs::write(dir.path().join("motd.txt"), "hello from edger").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;
    let _local = node_on(&pc, "local", dir.path()).await;

    let on_pc = consumer(&pc).await;
    eventually(|| {
        let on_pc = on_pc.clone();
        async move { names(&on_pc.topology().await.unwrap()) == ["edger::yolo", "local"] }
    })
    .await;
    // What a peer reads: only the hub's own nodes, so two hubs never recurse.
    assert_eq!(names(&on_pc.local_topology().await.unwrap()), ["local"]);

    let reply = on_pc
        .route(
            LinkSelector::node(NodeId("edger::yolo".into())),
            read("motd.txt"),
        )
        .await
        .expect("routed one hop");
    let contents: FileContents =
        facet_json::from_str(std::str::from_utf8(&reply.payload).unwrap()).unwrap();
    assert_eq!(contents.contents, "hello from edger");

    // The hub's own name qualifies its own nodes too.
    on_pc
        .route(
            LinkSelector::node(NodeId("pc::local".into())),
            read("motd.txt"),
        )
        .await
        .expect("own name is local");

    // A peer's node refusing is still the node's error.
    let err = on_pc
        .route(
            LinkSelector::node(NodeId("edger::yolo".into())),
            read("../escape"),
        )
        .await
        .expect_err("refused");
    assert!(
        matches!(&err, vox::VoxError::User(e) if matches!(**e, RouteError::Node(_))),
        "{err:?}"
    );
}

#[tokio::test]
async fn one_outbound_peer_connection_carries_both_directions() {
    let public = ServedHub::new()
        .with_auth_token("secret")
        .with_peers(Peers::new("hub").with_auth_token("secret"));
    let edger = ServedHub::new()
        .with_auth_token("secret")
        .with_peers(Peers::new("edger").with_auth_token("secret"));
    edger.peers().add("hub", dialer(&public, &edger)).unwrap();

    let edger_dir = tempdir::TempDir::new("reverse-peer-edger").unwrap();
    std::fs::write(edger_dir.path().join("motd.txt"), "hello from edger").unwrap();
    let public_dir = tempdir::TempDir::new("reverse-peer-public").unwrap();
    std::fs::write(public_dir.path().join("motd.txt"), "hello from public").unwrap();
    let _yolo = node_on(&edger, "yolo", edger_dir.path()).await;
    let _public_node = node_on(&public, "public-node", public_dir.path()).await;
    let on_edger = consumer(&edger).await;
    let on_public = consumer(&public).await;

    eventually(|| {
        let (on_edger, on_public) = (on_edger.clone(), on_public.clone());
        async move {
            names(&on_edger.topology().await.unwrap()) == ["hub::public-node", "yolo"]
                && names(&on_public.topology().await.unwrap()) == ["edger::yolo", "public-node"]
        }
    })
    .await;

    for (client, node, expected) in [
        (&on_edger, "hub::public-node", "hello from public"),
        (&on_public, "edger::yolo", "hello from edger"),
    ] {
        let reply = client
            .route(LinkSelector::node(NodeId(node.into())), read("motd.txt"))
            .await
            .expect("routed over the reverse-registered connection");
        let contents: FileContents =
            facet_json::from_str(std::str::from_utf8(&reply.payload).unwrap()).unwrap();
        assert_eq!(contents.contents, expected);
    }
}

#[tokio::test]
async fn a_reverse_registration_disconnects_and_reconnects_with_its_connection() {
    let public = ServedHub::new().with_peers(Peers::new("hub"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let (dialer, connections) = recording_dialer(&public, &edger);
    edger.peers().add("hub", dialer).unwrap();
    let dir = tempdir::TempDir::new("reverse-peer-reconnect").unwrap();
    std::fs::write(dir.path().join("motd.txt"), "still here").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;
    let on_public = consumer(&public).await;

    eventually(|| {
        let on_public = on_public.clone();
        async move { names(&on_public.topology().await.unwrap()) == ["edger::yolo"] }
    })
    .await;
    let first = connections.lock().unwrap()[0].clone();
    let _ = first.shutdown();
    eventually(|| {
        let on_public = on_public.clone();
        async move { on_public.topology().await.unwrap().nodes.is_empty() }
    })
    .await;
    eventually(|| {
        let on_public = on_public.clone();
        let connections = Arc::clone(&connections);
        async move {
            connections.lock().unwrap().len() >= 2
                && names(&on_public.topology().await.unwrap()) == ["edger::yolo"]
        }
    })
    .await;
}

#[tokio::test]
async fn an_old_reverse_disconnect_cannot_clear_a_newer_registration() {
    let public = ServedHub::new().with_peers(Peers::new("hub"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let (dialer, _connections) = recording_dialer(&public, &edger);
    let dir = tempdir::TempDir::new("reverse-peer-generations").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;
    let on_public = consumer(&public).await;

    let first = dialer().await.unwrap();
    register_peer(&first, "edger").await.unwrap();
    eventually(|| {
        let on_public = on_public.clone();
        async move { names(&on_public.topology().await.unwrap()) == ["edger::yolo"] }
    })
    .await;
    assert!(register_peer(&first, "another").await.is_err());

    let second = dialer().await.unwrap();
    register_peer(&second, "edger").await.unwrap();
    let _ = first.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(names(&on_public.topology().await.unwrap()), ["edger::yolo"]);
    let client = public.peers().client("edger").await.unwrap();
    assert_eq!(names(&client.local_topology().await.unwrap()), ["yolo"]);
}

#[tokio::test]
async fn reverse_registration_refuses_invalid_and_configured_names() {
    let public = ServedHub::new().with_peers(Peers::new("hub"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let (dialer, _connections) = recording_dialer(&public, &edger);
    let connection = dialer().await.unwrap();
    for name in ["", "bad::name", "hub"] {
        assert!(register_peer(&connection, name).await.is_err(), "{name}");
    }

    let down: Dialer = Arc::new(|| Box::pin(async { Err("down".to_string()) }));
    public.peers().add("edger", down).unwrap();
    assert!(register_peer(&connection, "edger").await.is_err());
    assert_eq!(public.peers().names(), ["edger"]);
}

#[tokio::test]
async fn a_forward_only_peer_still_works_without_registering() {
    let public = ServedHub::new().with_peers(Peers::new("hub"));
    let older = ServedHub::new().with_peers(Peers::new("older"));
    older
        .peers()
        .add("hub", forward_only_dialer(&public))
        .unwrap();
    let dir = tempdir::TempDir::new("forward-only-peer").unwrap();
    let _public_node = node_on(&public, "public-node", dir.path()).await;
    let on_older = consumer(&older).await;

    eventually(|| {
        let on_older = on_older.clone();
        async move { names(&on_older.topology().await.unwrap()) == ["hub::public-node"] }
    })
    .await;
    assert!(public.peers().names().is_empty());
    assert!(public.snapshot().await.nodes.len() == 1);
}

#[tokio::test]
async fn an_unreachable_peer_hides_its_nodes_and_its_calls_fail_fast() {
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    pc.peers()
        .add(
            "edger",
            Arc::new(|| Box::pin(async { Err("down".to_string()) })),
        )
        .unwrap();
    let dir = tempdir::TempDir::new("peers-down").unwrap();
    let _local = node_on(&pc, "local", dir.path()).await;
    let on_pc = consumer(&pc).await;
    let started = std::time::Instant::now();
    assert_eq!(names(&on_pc.topology().await.unwrap()), ["local"]);
    let err = on_pc
        .route(LinkSelector::node(NodeId("edger::yolo".into())), read("x"))
        .await
        .expect_err("no peer");
    assert!(
        matches!(&err, vox::VoxError::User(e) if matches!(**e, RouteError::Hub(hub_protocol::HubError::UnknownNode))),
        "{err:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "fast: {:?}",
        started.elapsed()
    );
}

fn owned(got: vox::SelfRef<HubEvent>) -> HubEvent {
    let mut out = None;
    let _ = got.map(|e| out = Some(e));
    out.expect("an event")
}

/// The topics received from `rx` until every one of `wanted` has come (5 s at
/// most).
async fn until_all(rx: &mut vox::Rx<HubEvent>, wanted: &[&str]) -> Vec<String> {
    let mut seen: Vec<String> = Vec::new();
    let done = |seen: &[String]| wanted.iter().all(|w| seen.iter().any(|t| t == w));
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while !done(&seen) {
            match rx.recv().await {
                Ok(Some(event)) => seen.push(owned(event).topic),
                _ => break,
            }
        }
    })
    .await;
    assert!(done(&seen), "wanted {wanted:?}, saw {seen:?}");
    seen
}

async fn publish(c: &ConsumerApiClient, topic: &str) {
    c.publish(HubEvent::new(topic, Vec::new())).await.unwrap();
}

async fn subscribe(c: &ConsumerApiClient) -> vox::Rx<HubEvent> {
    let (tx, rx) = vox::channel::<HubEvent>();
    let c = c.clone();
    tokio::spawn(async move {
        let _ = c.subscribe_events("kudo/".into(), tx).await;
    });
    rx
}

#[tokio::test]
async fn an_event_crosses_one_hop_and_never_echoes() {
    let (pc, edger) = two_hubs();
    let on_pc = consumer(&pc).await;
    let on_edger = consumer(&edger).await;
    let mut pc_rx = subscribe(&on_pc).await;
    let mut edger_rx = subscribe(&on_edger).await;

    // Until each side follows the other: probe until a probe crosses.
    for (from, rx) in [(&on_edger, &mut pc_rx), (&on_pc, &mut edger_rx)] {
        let mut crossed = false;
        for n in 0..100 {
            let topic = format!("kudo/probe/{n}");
            publish(from, &topic).await;
            let got = tokio::time::timeout(Duration::from_millis(50), async {
                loop {
                    match rx.recv().await {
                        Ok(Some(e)) => {
                            if owned(e).topic.starts_with("kudo/probe/") {
                                return;
                            }
                        }
                        _ => std::future::pending::<()>().await,
                    }
                }
            })
            .await;
            if got.is_ok() {
                crossed = true;
                break;
            }
        }
        assert!(crossed, "a peer's subscription never came up");
    }

    // One event from each side reaches each subscriber exactly once.
    publish(&on_edger, "kudo/from-edger").await;
    publish(&on_pc, "kudo/from-pc").await;
    publish(&on_edger, "kudo/end-edger").await;
    publish(&on_pc, "kudo/end-pc").await;
    for rx in [&mut pc_rx, &mut edger_rx] {
        let mut seen = until_all(rx, &["kudo/end-edger", "kudo/end-pc"]).await;
        // Anything echoed would come after its original: give it a moment.
        if let Ok(Ok(Some(e))) = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await {
            seen.push(owned(e).topic);
        }
        for topic in ["kudo/from-edger", "kudo/from-pc"] {
            assert_eq!(
                seen.iter().filter(|t| *t == topic).count(),
                1,
                "{topic} once: {seen:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_event_crosses_a_reverse_registered_peer() {
    let public = ServedHub::new().with_peers(Peers::new("hub"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    edger.peers().add("hub", dialer(&public, &edger)).unwrap();
    let on_public = consumer(&public).await;
    let on_edger = consumer(&edger).await;
    let mut rx = subscribe(&on_public).await;

    let mut crossed = false;
    for n in 0..100 {
        let topic = format!("kudo/reverse/{n}");
        publish(&on_edger, &topic).await;
        let got = tokio::time::timeout(Duration::from_millis(50), async {
            loop {
                match rx.recv().await {
                    Ok(Some(event)) => {
                        if owned(event).topic.starts_with("kudo/reverse/") {
                            return;
                        }
                    }
                    _ => std::future::pending::<()>().await,
                }
            }
        })
        .await;
        if got.is_ok() {
            crossed = true;
            break;
        }
    }
    assert!(crossed, "the reverse peer's subscription never came up");
}

/// The same over TCP, with the daemon's own dialer: two hubs on their own
/// ports, peered, a node on one seen from the other.
#[tokio::test]
async fn peers_reach_each_other_over_tcp() {
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let edger_listener = hub::HubListener::bind("127.0.0.1:0").await.unwrap();
    let edger_addr = edger_listener.local_addr().to_string();
    tokio::spawn(edger_listener.serve(edger.clone()));

    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    pc.peers()
        .add("edger", hub::tcp_dialer(&pc, "edger", edger_addr))
        .unwrap();
    let dir = tempdir::TempDir::new("peers-tcp").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;

    let on_pc = consumer(&pc).await;
    eventually(|| {
        let on_pc = on_pc.clone();
        async move { names(&on_pc.topology().await.unwrap()) == ["edger::yolo"] }
    })
    .await;
}

/// A peer never forwards a call onward: a name still qualified after one hop
/// is refused, not routed again.
#[tokio::test]
async fn a_call_never_goes_two_hops() {
    let (pc, edger) = two_hubs();
    let dir = tempdir::TempDir::new("peers-hops").unwrap();
    let _local = node_on(&pc, "local", dir.path()).await;
    let _yolo = node_on(&edger, "yolo", dir.path()).await;
    let on_pc = consumer(&pc).await;
    eventually(|| {
        let on_pc = on_pc.clone();
        async move { names(&on_pc.topology().await.unwrap()).len() == 2 }
    })
    .await;
    let err = on_pc
        .route(
            LinkSelector::node(NodeId("edger::pc::local".into())),
            read("x"),
        )
        .await
        .expect_err("two hops refused");
    assert!(
        matches!(&err, vox::VoxError::User(e) if matches!(**e, RouteError::Hub(hub_protocol::HubError::UnknownNode))),
        "{err:?}"
    );
}

/// A hub cannot peer with itself or with one peer twice.
#[test]
fn a_hub_refuses_itself_and_a_second_peer_of_one_name() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let pc = ServedHub::new().with_peers(Peers::new("pc"));
        let down: Dialer = Arc::new(|| Box::pin(async { Err("down".to_string()) }));
        assert!(pc.peers().add("pc", down.clone()).is_err(), "itself");
        pc.peers().add("edger", down.clone()).unwrap();
        assert!(pc.peers().add("edger", down).is_err(), "twice");
        assert_eq!(pc.peers().names(), ["edger"]);
    });
}

/// Many subscribers on one hub share one subscription per peer: every one of
/// them still gets the peer's events, and calls to the peer still go through.
#[tokio::test]
async fn many_subscribers_neither_starve_calls_nor_miss_events() {
    let (pc, edger) = two_hubs();
    let dir = tempdir::TempDir::new("peers-many").unwrap();
    std::fs::write(dir.path().join("motd.txt"), "still answering").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;
    let mut rxs = Vec::new();
    for _ in 0..4 {
        let c = consumer(&pc).await;
        for _ in 0..25 {
            rxs.push(subscribe(&c).await);
        }
    }
    let on_edger = consumer(&edger).await;
    // Until the first subscriber follows edger.
    let mut crossed = false;
    for n in 0..100 {
        publish(&on_edger, &format!("kudo/probe/{n}")).await;
        let got = tokio::time::timeout(Duration::from_millis(50), async {
            loop {
                if let Ok(Some(e)) = rxs[0].recv().await
                    && owned(e).topic.starts_with("kudo/probe/")
                {
                    return;
                }
            }
        })
        .await;
        if got.is_ok() {
            crossed = true;
            break;
        }
    }
    assert!(crossed);
    publish(&on_edger, "kudo/everyone").await;
    for rx in &mut rxs {
        until_all(rx, &["kudo/everyone"]).await;
    }
    let on_pc = consumer(&pc).await;
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        on_pc.route(
            LinkSelector::node(NodeId("edger::yolo".into())),
            read("motd.txt"),
        ),
    )
    .await
    .expect("not starved")
    .expect("routed");
    assert!(!reply.payload.is_empty());
}

/// When nobody here follows events any more, the peer lets go of this hub's
/// subscription too (a quiet peer included), so reloads never pile up calls.
#[tokio::test]
async fn a_peer_lets_go_once_nobody_follows() {
    let (pc, edger) = two_hubs();
    let c = consumer(&pc).await;
    let sub = {
        let c = c.clone();
        let (tx, rx) = vox::channel::<HubEvent>();
        (
            tokio::spawn(async move {
                let _ = c.subscribe_events("kudo/".into(), tx).await;
            }),
            rx,
        )
    };
    eventually(|| {
        let edger = edger.clone();
        async move { edger.event_subscriber_count().await == 1 }
    })
    .await;
    sub.0.abort();
    drop(sub.1);
    // pc learns its own subscriber is gone on its next send (vox cancels
    // nothing when a caller drops): one event here, then nobody follows.
    publish(&c, "kudo/after").await;
    drop(c);
    for _ in 0..200 {
        if edger.event_subscriber_count().await == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the peer still holds this hub's subscription");
}

// ---------------------------------------------------------------------------
// Peer topology forwarding
// implements: 9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993@9c7dec92aed7fcbd46c1f6e835026e204dd2464595cae70ff50f04354999a993
// ---------------------------------------------------------------------------

async fn subscribe_topology(c: &ConsumerApiClient) -> vox::Rx<hub_protocol::TopologyEvent> {
    let (tx, rx) = vox::channel::<hub_protocol::TopologyEvent>();
    let c = c.clone();
    tokio::spawn(async move {
        let _ = c.subscribe_topology(tx).await;
    });
    rx
}

fn owned_topology(got: vox::SelfRef<hub_protocol::TopologyEvent>) -> hub_protocol::TopologyEvent {
    let mut out = None;
    let _ = got.map(|e| out = Some(e));
    out.expect("a topology event")
}

/// The next topology event from `rx`, or `None` if the stream ends within five
/// seconds.
async fn next_topology(
    rx: &mut vox::Rx<hub_protocol::TopologyEvent>,
) -> Option<hub_protocol::TopologyEvent> {
    match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
        Ok(Ok(Some(event))) => Some(owned_topology(event)),
        _ => None,
    }
}

/// Receive topology events until `want` says one matches (the events it did
/// not match are returned alongside, preceded by the matching one).
async fn until_topology(
    rx: &mut vox::Rx<hub_protocol::TopologyEvent>,
    what: &str,
    want: impl Fn(&hub_protocol::TopologyEvent) -> bool,
) -> Vec<hub_protocol::TopologyEvent> {
    let mut seen: Vec<hub_protocol::TopologyEvent> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, rx.recv()).await {
            Ok(Ok(Some(event))) => {
                let event = owned_topology(event);
                let hit = want(&event);
                seen.push(event);
                if hit {
                    return seen;
                }
            }
            _ => panic!("never saw {what}; saw {seen:?}"),
        }
    }
}

fn node_connected(node: &str) -> impl Fn(&hub_protocol::TopologyEvent) -> bool {
    let node = node.to_string();
    move |event| {
        matches!(event, hub_protocol::TopologyEvent::NodeConnected(info) if info.node.0 == node)
    }
}

fn node_disconnected(node: &str) -> impl Fn(&hub_protocol::TopologyEvent) -> bool {
    let node = node.to_string();
    move |event| {
        matches!(event, hub_protocol::TopologyEvent::NodeDisconnected(id) if id.0 == node)
    }
}

fn topology_mentions(event: &hub_protocol::TopologyEvent, node: &str) -> bool {
    match event {
        hub_protocol::TopologyEvent::NodeConnected(info) => info.node.0 == node,
        hub_protocol::TopologyEvent::NodeDisconnected(id) => id.0 == node,
        hub_protocol::TopologyEvent::LinkConnected(id, _) => id.0 == node,
        hub_protocol::TopologyEvent::LinkDisconnected(link) => link.node.0 == node,
    }
}

/// The consumer subscribes to `pc`'s topology tail first; a node that then
/// connects on peer `edger` is streamed live as `edger::node`, and its
/// disconnect likewise.
#[tokio::test]
async fn a_peers_node_connect_and_disconnect_are_streamed_live() {
    let (pc, edger) = two_hubs();
    let on_pc = consumer(&pc).await;
    let mut rx = subscribe_topology(&on_pc).await;

    // Wait until the hub has attached the subscriber (and peers' follower).
    eventually(|| {
        let pc = pc.clone();
        async move { pc.subscriber_count().await > 0 }
    })
    .await;

    let dir = tempdir::TempDir::new("peer-topo-live").unwrap();
    let node = node_on(&edger, "node", dir.path()).await;
    until_topology(&mut rx, "NodeConnected(edger::node)", node_connected("edger::node")).await;

    let _ = node.shutdown();
    until_topology(
        &mut rx,
        "NodeDisconnected(edger::node)",
        node_disconnected("edger::node"),
    )
    .await;
}

/// A consumer subscribes before the peer link exists at all: when `pc` peers
/// with `edger` afterwards, the peer's already-connected node is replayed as
/// `NodeConnected(edger::node)`.
#[tokio::test]
async fn a_consumer_subscribed_before_the_peer_connects_still_gets_its_node() {
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let dir = tempdir::TempDir::new("peer-topo-before").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;

    let on_pc = consumer(&pc).await;
    let mut rx = subscribe_topology(&on_pc).await;
    eventually(|| {
        let pc = pc.clone();
        async move { pc.subscriber_count().await > 0 }
    })
    .await;

    pc.peers().add("edger", dialer(&edger, &pc)).unwrap();
    until_topology(&mut rx, "NodeConnected(edger::yolo)", node_connected("edger::yolo")).await;
}

/// A peer link that drops and redials streams `NodeDisconnected` for the
/// peer's nodes and then `NodeConnected` again from the fresh subscription's
/// initial replay.
#[tokio::test]
async fn a_peer_link_drop_disconnects_and_redial_reconnects_its_nodes() {
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let (dialer, connections) = recording_dialer(&edger, &pc);
    pc.peers().add("edger", dialer).unwrap();
    let dir = tempdir::TempDir::new("peer-topo-drop").unwrap();
    let _yolo = node_on(&edger, "yolo", dir.path()).await;

    let on_pc = consumer(&pc).await;
    let mut rx = subscribe_topology(&on_pc).await;
    until_topology(&mut rx, "NodeConnected(edger::yolo)", node_connected("edger::yolo")).await;

    let first = connections.lock().unwrap()[0].clone();
    let _ = first.shutdown();
    until_topology(
        &mut rx,
        "NodeDisconnected(edger::yolo)",
        node_disconnected("edger::yolo"),
    )
    .await;

    until_topology(&mut rx, "NodeConnected(edger::yolo) again", node_connected("edger::yolo"))
        .await;
}

/// One hop only: in `a <-> b <-> c`, a node on `c` reaches `b`'s topology tail
/// as `c::node` and never reaches `a`'s.
#[tokio::test]
async fn a_peers_node_reaches_one_hop_and_never_echoes_further() {
    let a = ServedHub::new().with_peers(Peers::new("a"));
    let b = ServedHub::new().with_peers(Peers::new("b"));
    let c = ServedHub::new().with_peers(Peers::new("c"));
    b.peers().add("a", dialer(&a, &b)).unwrap();
    b.peers().add("c", dialer(&c, &b)).unwrap();

    let on_a = consumer(&a).await;
    let on_b = consumer(&b).await;
    let mut a_rx = subscribe_topology(&on_a).await;
    let mut b_rx = subscribe_topology(&on_b).await;
    eventually(|| {
        let (a, b) = (a.clone(), b.clone());
        async move {
            a.subscriber_count().await > 0 && b.subscriber_count().await > 0
        }
    })
    .await;

    let dir = tempdir::TempDir::new("peer-topo-onehop").unwrap();
    let _node = node_on(&c, "node", dir.path()).await;

    until_topology(&mut b_rx, "NodeConnected(c::node)", node_connected("c::node")).await;

    // `a` must not hear about `c`'s node at all — wait a while for any leak.
    let leaked = tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            match a_rx.recv().await {
                Ok(Some(event)) => {
                    let event = owned_topology(event);
                    if topology_mentions(&event, "c::node") {
                        return Some(event);
                    }
                }
                _ => return None,
            }
        }
    })
    .await;
    assert!(
        leaked.is_err(),
        "a's topology tail heard about c's node two hops away: {leaked:?}"
    );
}

/// Reverse peer direction: `edger` dials `hub` and registers there; a node
/// connecting or disconnecting on `edger` streams live to `hub`'s topology
/// consumer as `edger::node`, though `hub` has no dialer for `edger`.
#[tokio::test]
async fn a_reverse_registered_peers_node_connect_and_disconnect_stream_live() {
    let hub = ServedHub::new().with_peers(Peers::new("hub"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    edger.peers().add("hub", dialer(&hub, &edger)).unwrap();

    let on_hub = consumer(&hub).await;
    let mut rx = subscribe_topology(&on_hub).await;
    eventually(|| {
        let hub = hub.clone();
        async move { !hub.peers().names().is_empty() || hub.subscriber_count().await > 0 }
    })
    .await;

    let dir = tempdir::TempDir::new("peer-topo-reverse").unwrap();
    let node = node_on(&edger, "node", dir.path()).await;
    until_topology(&mut rx, "NodeConnected(edger::node)", node_connected("edger::node")).await;

    let _ = node.shutdown();
    until_topology(
        &mut rx,
        "NodeDisconnected(edger::node)",
        node_disconnected("edger::node"),
    )
    .await;
}
