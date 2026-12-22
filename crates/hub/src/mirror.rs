//! Passive mirror subscriber over standard `ConsumerApi::subscribe_events`.
//!
//! Follows retained events matching a topic prefix with zero protocol
//! additions and atomically mirrors them to a local snapshot file in the same
//! opaque binary format as [`crate::RetainedStore`].
//!
//! implements: 0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03@0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

use hub_protocol::service::ConsumerApiClient;
use hub_protocol::{HubEvent, SUBSCRIBED_TOPIC};
use tokio::sync::oneshot;

use crate::retained::{RetainedEntry, RetainedStore};

/// Mirror retained events matching `prefix` from `client` into `out_path`.
pub async fn mirror_from_client(
    client: &ConsumerApiClient,
    prefix: String,
    out_path: PathBuf,
) -> io::Result<()> {
    mirror_from_client_ready(client, prefix, out_path, None).await
}

/// As [`mirror_from_client`], signalling `ready` once `hub/subscribed` arrives.
pub async fn mirror_from_client_ready(
    client: &ConsumerApiClient,
    prefix: String,
    out_path: PathBuf,
    mut ready: Option<oneshot::Sender<()>>,
) -> io::Result<()> {
    let (tx, mut rx) = vox::channel::<HubEvent>();
    let call = client.subscribe_events(prefix, tx);
    tokio::pin!(call);

    let mut entries: BTreeMap<String, RetainedEntry> = BTreeMap::new();
    let mut call_done = false;

    loop {
        let incoming = if call_done {
            rx.recv().await
        } else {
            tokio::select! {
                biased;
                got = rx.recv() => got,
                res = &mut call => {
                    call_done = true;
                    if let Err(err) = res {
                        return Err(io::Error::other(format!("subscribe_events failed: {err:?}")));
                    }
                    continue;
                }
            }
        };

        let event = match incoming {
            Ok(Some(raw)) => {
                let mut owned = None;
                let _ = raw.map(|e| owned = Some(e));
                let Some(event) = owned else { continue };
                event
            }
            Ok(None) => return Ok(()),
            Err(err) => {
                return Err(io::Error::other(format!("mirror stream error: {err:?}")));
            }
        };

        if event.topic == SUBSCRIBED_TOPIC {
            if !out_path.exists() {
                RetainedStore::save_file(&out_path, &entries)?;
            }
            if let Some(tx) = ready.take() {
                let _ = tx.send(());
            }
            continue;
        }

        if event.topic.starts_with("hub/") {
            continue;
        }

        // Only mirror retained snapshots (initial replay or live retain/delete).
        if !event.retain && !event.retained {
            continue;
        }

        if event.payload.is_empty() {
            if entries.remove(&event.topic).is_some() {
                RetainedStore::save_file(&out_path, &entries)?;
            }
        } else {
            entries.insert(
                event.topic,
                RetainedEntry {
                    payload: event.payload,
                    ts_unix_ms: event.ts_unix_ms,
                    publisher: event.publisher,
                },
            );
            RetainedStore::save_file(&out_path, &entries)?;
        }
    }
}

/// Connect over TCP to a hub and mirror retained events matching `prefix` to `out_path`.
pub async fn mirror_tcp(
    addr: &str,
    prefix: String,
    out_path: PathBuf,
    auth_token: Option<String>,
) -> io::Result<()> {
    let socket = tokio::net::TcpStream::connect(addr).await?;
    let connection = vox::initiator_on(vox::transport::tcp::StreamLink::tcp(socket))
        .establish_connection()
        .await
        .map_err(|err| io::Error::other(format!("connect to {addr} failed: {err:?}")))?;
    let client: ConsumerApiClient = connection
        .open_lane()
        .await
        .map_err(|err| io::Error::other(format!("open ConsumerApi lane failed: {err:?}")))?;
    if let Some(token) = auth_token {
        client
            .authenticate(token)
            .await
            .map_err(|err| io::Error::new(io::ErrorKind::PermissionDenied, format!("{err:?}")))?;
    }
    mirror_from_client(&client, prefix, out_path).await
}
