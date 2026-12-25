#![allow(clippy::unwrap_used, clippy::expect_used)]
//! RFC-0008 Slice 0 tests: opaque `retain: true` pub/sub, replay-on-subscribe,
//! empty-payload delete, local persistence across hub restarts, passive mirror,
//! and one-hop peer carry without echo loops.
//!
//! implements: 19983ca5288dc57fe00341ecd0dc00c1c97138a2312cd965a1b86acc9f2e01a8@4f23b5ddf579143ea18d609c2d070468bd37c0296c0d9b258e1437ed6c2861eb
//! implements: 9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc@9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! implements: 0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03@0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03
//! implements: cf9e6a3c94fccd234c5b9b6af68082960948ff3d4d79e2cae3b57264fd546666@cf9e6a3c94fccd234c5b9b6af68082960948ff3d4d79e2cae3b57264fd546666
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935
//! task: 3fd2ea59d761fa80c627b25220c14b317589ad6b3b2f7ab93d8e86a5cecf09ee@3fd2ea59d761fa80c627b25220c14b317589ad6b3b2f7ab93d8e86a5cecf09ee

use std::sync::Arc;
use std::time::{Duration, Instant};

use hub::{Dialer, HubListener, Peers, RetainedStore, ServedHub, mirror, serve_connection};
use hub_protocol::HubEvent;
use hub_protocol::service::ConsumerApiClient;
use tokio::sync::oneshot;

fn owned(got: vox::SelfRef<HubEvent>) -> HubEvent {
    let mut out = None;
    let _ = got.map(|e| out = Some(e));
    out.expect("an event")
}

async fn recv_event(rx: &mut vox::Rx<HubEvent>) -> HubEvent {
    owned(
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("event arrived in time")
            .expect("vox rx ok")
            .expect("stream still open"),
    )
}

async fn consumer_tcp(addr: &str) -> ConsumerApiClient {
    let socket = tokio::net::TcpStream::connect(addr).await.expect("connect");
    vox::initiator_on(vox::transport::tcp::StreamLink::tcp(socket))
        .establish_connection()
        .await
        .expect("consumer establish")
        .open_lane()
        .await
        .expect("open ConsumerApi lane")
}

async fn subscribe_tcp(addr: &str, prefix: &str) -> vox::Rx<HubEvent> {
    let consumer = consumer_tcp(addr).await;
    let (tx, mut rx) = vox::channel::<HubEvent>();
    let prefix = prefix.to_string();
    tokio::spawn(async move {
        let _ = consumer.subscribe_events(prefix, tx).await;
    });
    let hello = recv_event(&mut rx).await;
    assert_eq!(hello.topic, hub_protocol::SUBSCRIBED_TOPIC);
    assert!(!hello.retained);
    rx
}

async fn subscribe_local_tcp(addr: &str, prefix: &str) -> vox::Rx<HubEvent> {
    let consumer = consumer_tcp(addr).await;
    let (tx, mut rx) = vox::channel::<HubEvent>();
    let prefix = prefix.to_string();
    tokio::spawn(async move {
        let _ = consumer.subscribe_local_events(prefix, tx).await;
    });
    let hello = recv_event(&mut rx).await;
    assert_eq!(hello.topic, hub_protocol::SUBSCRIBED_TOPIC);
    assert!(!hello.retained);
    rx
}

fn attach(hub: &ServedHub) -> vox::MemoryLink {
    let (peer, hub_link) = vox::memory_link_pair(64);
    let hub = hub.clone();
    tokio::spawn(async move {
        let _ = serve_connection(hub, hub_link).await;
    });
    peer
}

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

async fn consumer_mem(hub: &ServedHub) -> ConsumerApiClient {
    vox::initiator_on(attach(hub))
        .establish_connection()
        .await
        .expect("establish")
        .open_lane()
        .await
        .expect("lane")
}

async fn subscribe_mem(client: &ConsumerApiClient, prefix: &str) -> vox::Rx<HubEvent> {
    let (tx, mut rx) = vox::channel::<HubEvent>();
    let client = client.clone();
    let prefix = prefix.to_string();
    tokio::spawn(async move {
        let _ = client.subscribe_events(prefix, tx).await;
    });
    let hello = recv_event(&mut rx).await;
    assert_eq!(hello.topic, hub_protocol::SUBSCRIBED_TOPIC);
    rx
}

fn two_hubs() -> (ServedHub, ServedHub) {
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    pc.peers().add("edger", dialer(&edger, &pc)).unwrap();
    edger.peers().add("pc", dialer(&pc, &edger)).unwrap();
    (pc, edger)
}

async fn eventually<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition never held before deadline");
}

#[tokio::test(flavor = "multi_thread")]
async fn non_retained_events_remain_live_only_with_no_replay() {
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    let mut live_rx = subscribe_tcp(&addr, "fleet/").await;

    publisher
        .publish(HubEvent::new("fleet/ephemeral", b"once"))
        .await
        .expect("publish");

    let live = recv_event(&mut live_rx).await;
    assert_eq!(live.topic, "fleet/ephemeral");
    assert_eq!(live.payload, b"once");
    assert!(!live.retain);
    assert!(!live.retained);

    // A late subscriber must NOT receive the non-retained event.
    let mut late_rx = subscribe_tcp(&addr, "fleet/").await;
    publisher
        .publish(HubEvent::new("fleet/sentinel", b"after"))
        .await
        .expect("publish sentinel");
    let first = recv_event(&mut late_rx).await;
    assert_eq!(first.topic, "fleet/sentinel");
    assert!(!first.retained);
}

#[tokio::test(flavor = "multi_thread")]
async fn retained_event_fans_out_live_and_replays_to_late_subscribers_in_order() {
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    let mut live_rx = subscribe_tcp(&addr, "fleet/").await;

    let opaque_b = vec![0u8, 1, 2, 255, b'\n'];
    let reached = publisher
        .publish(HubEvent::retained("fleet/b", opaque_b.clone()).with_publisher("node-b"))
        .await
        .expect("publish fleet/b");
    assert_eq!(reached, 1);

    publisher
        .publish(HubEvent::retained("fleet/a", b"alpha").with_publisher("node-a"))
        .await
        .expect("publish fleet/a");

    publisher
        .publish(HubEvent::retained("other/x", b"unrelated").with_publisher("other"))
        .await
        .expect("publish other/x");

    // Live subscriber sees live deliveries (`retained: false`) in publish order.
    let live_b = recv_event(&mut live_rx).await;
    assert_eq!(live_b.topic, "fleet/b");
    assert_eq!(live_b.payload, opaque_b);
    assert!(live_b.retain);
    assert!(!live_b.retained);
    assert!(live_b.ts_unix_ms > 0, "hub stamps non-zero ts_unix_ms");
    assert_eq!(live_b.publisher.as_deref(), Some("node-b"));

    let live_a = recv_event(&mut live_rx).await;
    assert_eq!(live_a.topic, "fleet/a");
    assert_eq!(live_a.payload, b"alpha");
    assert!(live_a.retain);
    assert!(!live_a.retained);
    assert!(live_a.ts_unix_ms > 0);
    assert_eq!(live_a.publisher.as_deref(), Some("node-a"));

    // Late subscriber receives matching retained snapshots (`retained: true`)
    // immediately after `hub/subscribed`, then subsequent live events.
    let mut late_rx = subscribe_tcp(&addr, "fleet/").await;
    publisher
        .publish(HubEvent::new("fleet/live-after", b"now"))
        .await
        .expect("publish live-after");

    let replay_1 = recv_event(&mut late_rx).await;
    let replay_2 = recv_event(&mut late_rx).await;
    let live_after = recv_event(&mut late_rx).await;

    assert_eq!(replay_1.topic, "fleet/a");
    assert_eq!(replay_1.payload, b"alpha");
    assert!(replay_1.retain);
    assert!(replay_1.retained);
    assert_eq!(replay_1.ts_unix_ms, live_a.ts_unix_ms);
    assert_eq!(replay_1.publisher.as_deref(), Some("node-a"));

    assert_eq!(replay_2.topic, "fleet/b");
    assert_eq!(replay_2.payload, opaque_b);
    assert!(replay_2.retain);
    assert!(replay_2.retained);
    assert_eq!(replay_2.ts_unix_ms, live_b.ts_unix_ms);
    assert_eq!(replay_2.publisher.as_deref(), Some("node-b"));

    assert_eq!(live_after.topic, "fleet/live-after");
    assert!(!live_after.retained);

    // `subscribe_local_events` also replays local retained entries after `hub/subscribed`.
    let mut local_rx = subscribe_local_tcp(&addr, "fleet/").await;
    let local_1 = recv_event(&mut local_rx).await;
    let local_2 = recv_event(&mut local_rx).await;
    assert_eq!(local_1.topic, "fleet/a");
    assert!(local_1.retained);
    assert_eq!(local_2.topic, "fleet/b");
    assert!(local_2.retained);
}

#[tokio::test(flavor = "multi_thread")]
async fn overwriting_a_retained_topic_replays_only_the_latest_bytes() {
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    publisher
        .publish(HubEvent::retained("fleet/node-1", b"v1").with_publisher("p1"))
        .await
        .expect("publish v1");
    publisher
        .publish(HubEvent::retained("fleet/node-1", b"v2").with_publisher("p2"))
        .await
        .expect("publish v2");

    let mut late_rx = subscribe_tcp(&addr, "fleet/").await;
    publisher
        .publish(HubEvent::new("fleet/sentinel", b"end"))
        .await
        .expect("publish sentinel");

    let replayed = recv_event(&mut late_rx).await;
    assert_eq!(replayed.topic, "fleet/node-1");
    assert_eq!(replayed.payload, b"v2");
    assert!(replayed.retained);
    assert_eq!(replayed.publisher.as_deref(), Some("p2"));

    let sentinel = recv_event(&mut late_rx).await;
    assert_eq!(sentinel.topic, "fleet/sentinel");
    assert!(!sentinel.retained);
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_payload_retained_event_deletes_snapshot_and_notifies_live_watchers() {
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    publisher
        .publish(HubEvent::retained("fleet/node-1", b"alive").with_publisher("p1"))
        .await
        .expect("publish alive");

    let mut live_rx = subscribe_tcp(&addr, "fleet/").await;
    let replayed = recv_event(&mut live_rx).await;
    assert_eq!(replayed.topic, "fleet/node-1");
    assert_eq!(replayed.payload, b"alive");
    assert!(replayed.retained);

    // Delete with empty payload + retain: true.
    publisher
        .publish(HubEvent::delete_retained("fleet/node-1").with_publisher("p1"))
        .await
        .expect("delete retained");

    let removal = recv_event(&mut live_rx).await;
    assert_eq!(removal.topic, "fleet/node-1");
    assert!(removal.payload.is_empty());
    assert!(removal.retain);
    assert!(!removal.retained);
    assert!(removal.ts_unix_ms > 0);

    // Late subscriber sees no replay for the deleted topic.
    let mut late_rx = subscribe_tcp(&addr, "fleet/").await;
    publisher
        .publish(HubEvent::new("fleet/sentinel", b"ok"))
        .await
        .expect("publish sentinel");
    let first = recv_event(&mut late_rx).await;
    assert_eq!(first.topic, "fleet/sentinel");
}

#[tokio::test(flavor = "multi_thread")]
async fn hub_topics_and_oversized_payloads_are_rejected_even_with_retain() {
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    assert!(
        publisher
            .publish(HubEvent::retained(hub_protocol::SUBSCRIBED_TOPIC, b"x"))
            .await
            .is_err()
    );
    assert!(
        publisher
            .publish(HubEvent::retained("hub/custom", b"x"))
            .await
            .is_err()
    );
    assert!(
        publisher
            .publish(HubEvent::delete_retained("hub/custom"))
            .await
            .is_err()
    );
    let oversized = vec![0u8; hub_protocol::MAX_EVENT_PAYLOAD + 1];
    assert!(
        publisher
            .publish(HubEvent::retained("fleet/too-big", oversized))
            .await
            .is_err()
    );

    // Nothing rejected was retained.
    let mut rx = subscribe_tcp(&addr, "").await;
    publisher
        .publish(HubEvent::new("fleet/sentinel", b"clean"))
        .await
        .expect("publish sentinel");
    let first = recv_event(&mut rx).await;
    assert_eq!(first.topic, "fleet/sentinel");
}

#[tokio::test(flavor = "multi_thread")]
async fn retained_events_persist_across_hub_restart_and_deletions_stay_gone() {
    let dir = tempdir::TempDir::new("hub-retained-persist").expect("tempdir");

    // Hub 1: write, overwrite, delete, and publish live-only.
    let keep_ts = {
        let hub1 = ServedHub::new()
            .with_retained_store(dir.path())
            .expect("open retained store");
        let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().to_string();
        let server = tokio::spawn(async move { listener.serve(hub1).await });

        let publisher = consumer_tcp(&addr).await;
        let mut live_rx = subscribe_tcp(&addr, "fleet/").await;

        publisher
            .publish(
                HubEvent::retained("fleet/keep", vec![0xde, 0xad, 0x00, 0xbe, 0xef])
                    .with_publisher("host-1"),
            )
            .await
            .expect("publish keep v1");
        let _ = recv_event(&mut live_rx).await;

        publisher
            .publish(
                HubEvent::retained("fleet/keep", vec![0xca, 0xfe, 0x00, 0xff])
                    .with_publisher("host-1"),
            )
            .await
            .expect("publish keep v2");
        let keep_v2 = recv_event(&mut live_rx).await;

        publisher
            .publish(HubEvent::retained("fleet/gone", b"transient"))
            .await
            .expect("publish gone");
        let _ = recv_event(&mut live_rx).await;

        publisher
            .publish(HubEvent::delete_retained("fleet/gone"))
            .await
            .expect("delete gone");
        let _ = recv_event(&mut live_rx).await;

        publisher
            .publish(HubEvent::new("fleet/ephemeral", b"not-retained"))
            .await
            .expect("publish ephemeral");
        let _ = recv_event(&mut live_rx).await;

        server.abort();
        keep_v2.ts_unix_ms
    };

    // Hub 2: fresh Hub instance backed by the same state directory.
    let hub2 = ServedHub::new()
        .with_retained_store(dir.path())
        .expect("reopen retained store");
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind hub2");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(hub2).await });

    let publisher = consumer_tcp(&addr).await;
    let mut rx = subscribe_tcp(&addr, "fleet/").await;
    publisher
        .publish(HubEvent::new("fleet/sentinel", b"done"))
        .await
        .expect("publish sentinel");

    let replayed = recv_event(&mut rx).await;
    assert_eq!(replayed.topic, "fleet/keep");
    assert_eq!(replayed.payload, vec![0xca, 0xfe, 0x00, 0xff]);
    assert!(replayed.retain);
    assert!(replayed.retained);
    assert_eq!(replayed.ts_unix_ms, keep_ts);
    assert_eq!(replayed.publisher.as_deref(), Some("host-1"));

    let sentinel = recv_event(&mut rx).await;
    assert_eq!(sentinel.topic, "fleet/sentinel");
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_mirror_writes_updates_and_deletes_local_snapshot() {
    let dir = tempdir::TempDir::new("hub-retained-mirror").expect("tempdir");
    let out_path = dir.path().join("mirror.bin");

    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let publisher = consumer_tcp(&addr).await;
    publisher
        .publish(HubEvent::retained("fleet/init", vec![1, 2, 3]).with_publisher("p0"))
        .await
        .expect("publish init");

    let mirror_client = consumer_tcp(&addr).await;
    let (ready_tx, ready_rx) = oneshot::channel();
    let mirror_out = out_path.clone();
    let mirror_task = tokio::spawn(async move {
        let _ = mirror::mirror_from_client_ready(
            &mirror_client,
            "fleet/".into(),
            mirror_out,
            Some(ready_tx),
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .expect("mirror ready in time")
        .expect("mirror signaled ready");

    // Initial replay lands in the local snapshot file.
    eventually(|| {
        let out_path = out_path.clone();
        async move {
            RetainedStore::load_file(&out_path)
                .ok()
                .and_then(|map| map.get("fleet/init").cloned())
                .is_some_and(|e| {
                    e.payload == vec![1, 2, 3]
                        && e.publisher.as_deref() == Some("p0")
                        && e.ts_unix_ms > 0
                })
        }
    })
    .await;

    // Live-only event must be ignored; retained insert/overwrite/delete must be reflected.
    publisher
        .publish(HubEvent::new("fleet/live-only", b"ephemeral"))
        .await
        .expect("publish live-only");
    publisher
        .publish(HubEvent::retained("fleet/added", b"v1").with_publisher("p1"))
        .await
        .expect("publish added v1");
    publisher
        .publish(HubEvent::retained("fleet/added", b"v2").with_publisher("p2"))
        .await
        .expect("publish added v2");
    publisher
        .publish(HubEvent::delete_retained("fleet/init"))
        .await
        .expect("delete init");

    eventually(|| {
        let out_path = out_path.clone();
        async move {
            let Ok(map) = RetainedStore::load_file(&out_path) else {
                return false;
            };
            map.len() == 1
                && map.get("fleet/added").is_some_and(|e| {
                    e.payload == b"v2" && e.publisher.as_deref() == Some("p2") && e.ts_unix_ms > 0
                })
                && !map.contains_key("fleet/init")
                && !map.contains_key("fleet/live-only")
        }
    })
    .await;

    mirror_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_mirror_preserves_existing_snapshot_on_subscribed_and_skips_noop_delete() {
    let dir = tempdir::TempDir::new("hub-retained-mirror-existing").expect("tempdir");
    let out_path = dir.path().join("mirror.bin");

    // Pre-populate an existing backup snapshot on disk.
    let mut prior = std::collections::BTreeMap::new();
    prior.insert(
        "fleet/prior".to_string(),
        hub::RetainedEntry {
            payload: b"backup".to_vec(),
            ts_unix_ms: 1_700_000_000_000,
            publisher: Some("prior-pub".to_string()),
        },
    );
    RetainedStore::save_file(&out_path, &prior).expect("seed existing snapshot");

    // Start an empty hub and attach the mirror pointing at the existing file.
    let listener = HubListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().to_string();
    tokio::spawn(async move { listener.serve(ServedHub::new()).await });

    let mirror_client = consumer_tcp(&addr).await;
    let (ready_tx, ready_rx) = oneshot::channel();
    let mirror_out = out_path.clone();
    let mirror_task = tokio::spawn(async move {
        let _ = mirror::mirror_from_client_ready(
            &mirror_client,
            "fleet/".into(),
            mirror_out,
            Some(ready_tx),
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .expect("mirror ready in time")
        .expect("mirror signaled ready");

    // `hub/subscribed` must NOT truncate the existing snapshot file.
    let after_sub = RetainedStore::load_file(&out_path).expect("load existing snapshot");
    assert_eq!(after_sub, prior);

    // A no-op delete for an unknown topic must also leave the existing file intact.
    let publisher = consumer_tcp(&addr).await;
    publisher
        .publish(HubEvent::delete_retained("fleet/never-existed"))
        .await
        .expect("publish noop delete");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_noop = RetainedStore::load_file(&out_path).expect("load after noop delete");
    assert_eq!(after_noop, prior);

    mirror_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_hub_carries_retained_events_one_hop_without_echo_loops() {
    let (pc, edger) = two_hubs();
    let on_pc = consumer_mem(&pc).await;
    let on_edger = consumer_mem(&edger).await;

    // Publish a retained snapshot on `edger` BEFORE anyone subscribes on `pc`.
    on_edger
        .publish(HubEvent::retained("fleet/from-edger", b"edger-v1").with_publisher("edger-pub"))
        .await
        .expect("publish on edger");

    // First subscriber on `pc` wakes `pc`'s peer follower and receives `edger`'s retained snapshot.
    let mut pc_rx1 = subscribe_mem(&on_pc, "fleet/").await;
    let got_on_pc1 = recv_event(&mut pc_rx1).await;
    assert_eq!(got_on_pc1.topic, "fleet/from-edger");
    assert_eq!(got_on_pc1.payload, b"edger-v1");
    assert!(got_on_pc1.retain);
    assert!(got_on_pc1.retained);
    assert!(got_on_pc1.ts_unix_ms > 0);
    assert_eq!(got_on_pc1.publisher.as_deref(), Some("edger::edger-pub"));

    // Second subscriber on `pc` also receives `edger`'s retained snapshot immediately on subscribe.
    let mut pc_rx2 = subscribe_mem(&on_pc, "fleet/").await;
    let got_on_pc2 = recv_event(&mut pc_rx2).await;
    assert_eq!(got_on_pc2.topic, "fleet/from-edger");
    assert_eq!(got_on_pc2.payload, b"edger-v1");
    assert!(got_on_pc2.retained);

    // Subscribe on `edger` too and wait until both directions are live.
    let mut edger_rx = subscribe_mem(&on_edger, "fleet/").await;
    let edger_replay = recv_event(&mut edger_rx).await;
    assert_eq!(edger_replay.topic, "fleet/from-edger");
    assert!(edger_replay.retained);

    // Wait for edger's follower of pc to attach before publishing from pc.
    eventually(|| {
        let pc = pc.clone();
        async move { pc.event_subscriber_count().await >= 3 }
    })
    .await;

    on_pc
        .publish(HubEvent::retained("fleet/from-pc", b"pc-v1").with_publisher("pc-pub"))
        .await
        .expect("publish on pc");
    on_edger
        .publish(HubEvent::retained("fleet/from-edger", b"edger-v2").with_publisher("edger-pub"))
        .await
        .expect("overwrite on edger");

    // Collect events on both sides and confirm zero echo loops.
    let mut pc_seen = Vec::new();
    while pc_seen.len() < 2 {
        pc_seen.push(recv_event(&mut pc_rx1).await);
    }
    if let Ok(Ok(Some(extra))) =
        tokio::time::timeout(Duration::from_millis(250), pc_rx1.recv()).await
    {
        pc_seen.push(owned(extra));
    }
    assert_eq!(
        pc_seen
            .iter()
            .filter(|e| e.topic == "fleet/from-pc")
            .count(),
        1,
        "pc-origin retained event must not echo back: {pc_seen:?}"
    );
    assert_eq!(
        pc_seen
            .iter()
            .filter(|e| e.topic == "fleet/from-edger" && e.payload == b"edger-v2")
            .count(),
        1,
        "edger overwrite must arrive once on pc: {pc_seen:?}"
    );

    let mut edger_seen = Vec::new();
    while edger_seen.len() < 2 {
        edger_seen.push(recv_event(&mut edger_rx).await);
    }
    if let Ok(Ok(Some(extra))) =
        tokio::time::timeout(Duration::from_millis(250), edger_rx.recv()).await
    {
        edger_seen.push(owned(extra));
    }
    assert_eq!(
        edger_seen
            .iter()
            .filter(|e| e.topic == "fleet/from-pc" && e.payload == b"pc-v1")
            .count(),
        1,
        "pc-origin retained event must reach edger once: {edger_seen:?}"
    );
    assert_eq!(
        edger_seen
            .iter()
            .filter(|e| e.topic == "fleet/from-edger" && e.payload == b"edger-v2")
            .count(),
        1,
        "edger-origin overwrite must not echo back: {edger_seen:?}"
    );

    // Delete on `edger` propagates to `pc` and clears `pc`'s carried retained cache.
    on_edger
        .publish(HubEvent::delete_retained("fleet/from-edger"))
        .await
        .expect("delete on edger");
    let deleted_on_pc = recv_event(&mut pc_rx1).await;
    assert_eq!(deleted_on_pc.topic, "fleet/from-edger");
    assert!(deleted_on_pc.payload.is_empty());
    assert!(!deleted_on_pc.retained);

    let mut pc_rx3 = subscribe_mem(&on_pc, "fleet/").await;
    on_pc
        .publish(HubEvent::new("fleet/sentinel", b"done"))
        .await
        .expect("sentinel");
    let mut pc3_topics = Vec::new();
    loop {
        let ev = recv_event(&mut pc_rx3).await;
        let topic = ev.topic.clone();
        pc3_topics.push(topic.clone());
        if topic == "fleet/sentinel" {
            break;
        }
    }
    assert!(
        !pc3_topics.iter().any(|t| t == "fleet/from-edger"),
        "deleted peer retained topic must not replay on pc: {pc3_topics:?}"
    );
    assert!(
        pc3_topics.iter().any(|t| t == "fleet/from-pc"),
        "local retained topic still replays on pc: {pc3_topics:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn carried_event_qualifies_publisher_by_peer_live_and_on_replay() {
    let (pc, edger) = two_hubs();
    let on_pc = consumer_mem(&pc).await;
    let on_edger = consumer_mem(&edger).await;

    // Subscribe on `pc` first so its peer follower is attached and receives
    // `edger`'s events live.
    let mut pc_live = subscribe_mem(&on_pc, "fleet/").await;
    eventually(|| {
        let edger = edger.clone();
        async move { edger.event_subscriber_count().await >= 1 }
    })
    .await;

    on_edger
        .publish(HubEvent::retained("fleet/yolo.nix", b"labeled").with_publisher("yolo"))
        .await
        .expect("publish labeled");
    let live_labeled = recv_event(&mut pc_live).await;
    assert_eq!(live_labeled.topic, "fleet/yolo.nix");
    assert_eq!(live_labeled.publisher.as_deref(), Some("edger::yolo"));
    assert!(live_labeled.retain);
    assert!(!live_labeled.retained);

    on_edger
        .publish(HubEvent::retained("fleet/unlabeled", b"none"))
        .await
        .expect("publish unlabeled");
    let live_unlabeled = recv_event(&mut pc_live).await;
    assert_eq!(live_unlabeled.topic, "fleet/unlabeled");
    assert_eq!(live_unlabeled.publisher.as_deref(), Some("edger"));

    on_edger
        .publish(HubEvent::retained("fleet/empty-publisher", b"empty").with_publisher(""))
        .await
        .expect("publish empty publisher");
    let live_empty = recv_event(&mut pc_live).await;
    assert_eq!(live_empty.topic, "fleet/empty-publisher");
    assert_eq!(live_empty.publisher.as_deref(), Some("edger"));

    // A subscriber joining after the fact replays the cached carried snapshots
    // with the same peer-qualified publisher.
    let mut pc_replay = subscribe_mem(&on_pc, "fleet/").await;
    let mut replayed = Vec::new();
    while replayed.len() < 3 {
        replayed.push(recv_event(&mut pc_replay).await);
    }
    replayed.sort_by(|a, b| a.topic.cmp(&b.topic));
    assert_eq!(replayed[0].topic, "fleet/empty-publisher");
    assert_eq!(replayed[0].publisher.as_deref(), Some("edger"));
    assert!(replayed[0].retained);
    assert_eq!(replayed[1].topic, "fleet/unlabeled");
    assert_eq!(replayed[1].publisher.as_deref(), Some("edger"));
    assert!(replayed[1].retained);
    assert_eq!(replayed[2].topic, "fleet/yolo.nix");
    assert_eq!(replayed[2].publisher.as_deref(), Some("edger::yolo"));
    assert!(replayed[2].retained);
}

#[tokio::test(flavor = "multi_thread")]
async fn carried_events_from_different_peers_keep_distinct_publishers() {
    let center = ServedHub::new().with_peers(Peers::new("center"));
    let edger = ServedHub::new().with_peers(Peers::new("edger"));
    let pc = ServedHub::new().with_peers(Peers::new("pc"));
    center
        .peers()
        .add("edger", dialer(&edger, &center))
        .expect("add edger");
    center
        .peers()
        .add("pc", dialer(&pc, &center))
        .expect("add pc");

    let on_edger = consumer_mem(&edger).await;
    let on_pc = consumer_mem(&pc).await;
    on_edger
        .publish(HubEvent::retained("fleet.yolo.nix", b"from-edger").with_publisher("yolo"))
        .await
        .expect("publish on edger");
    on_pc
        .publish(HubEvent::retained("fleet.yolo.nix", b"from-pc").with_publisher("yolo"))
        .await
        .expect("publish on pc");

    let on_center = consumer_mem(&center).await;
    let mut rx = subscribe_mem(&on_center, "fleet.").await;
    let mut seen = Vec::new();
    while seen.len() < 2 {
        let event = recv_event(&mut rx).await;
        if event.topic == "fleet.yolo.nix" {
            seen.push(event);
        }
    }

    let edger_event = seen
        .iter()
        .find(|e| e.publisher.as_deref() == Some("edger::yolo"))
        .expect("edger-origin snapshot keeps peer-qualified publisher");
    assert_eq!(edger_event.payload, b"from-edger");
    let pc_event = seen
        .iter()
        .find(|e| e.publisher.as_deref() == Some("pc::yolo"))
        .expect("pc-origin snapshot keeps peer-qualified publisher");
    assert_eq!(pc_event.payload, b"from-pc");
}
