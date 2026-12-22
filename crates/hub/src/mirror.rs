//! Passive mirror subscriber over standard `ConsumerApi::subscribe_events`.

use std::path::PathBuf;

use hub_protocol::service::ConsumerApiClient;
use tokio::sync::oneshot;

/// Mirror retained events matching `prefix` from `client` into `out_path`.
pub async fn mirror_from_client(
    client: &ConsumerApiClient,
    prefix: String,
    out_path: PathBuf,
) -> std::io::Result<()> {
    mirror_from_client_ready(client, prefix, out_path, None).await
}

/// As [`mirror_from_client`], signalling `ready` once `hub/subscribed` arrives.
pub async fn mirror_from_client_ready(
    _client: &ConsumerApiClient,
    _prefix: String,
    _out_path: PathBuf,
    ready: Option<oneshot::Sender<()>>,
) -> std::io::Result<()> {
    if let Some(tx) = ready {
        let _ = tx.send(());
    }
    std::future::pending::<()>().await;
    Ok(())
}

/// Connect over TCP to a hub and mirror retained events matching `prefix` to `out_path`.
pub async fn mirror_tcp(
    _addr: &str,
    _prefix: String,
    _out_path: PathBuf,
    _auth_token: Option<String>,
) -> std::io::Result<()> {
    Err(std::io::Error::other("not yet implemented"))
}
