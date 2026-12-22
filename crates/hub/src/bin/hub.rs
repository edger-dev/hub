//! The hub daemon: bind, accept, serve — until killed.
//!
//! Address from the first argument or `HUB_ADDR`, defaulting to 127.0.0.1:15400;
//! several, comma-separated, serve the same hub on each (a bridge for local
//! nodes, a private network for peer hubs).
//! Peer hubs: `HUB_NAME` (this hub's name, defaulting to the hostname) and
//! `HUB_PEERS` (`name=addr,…`); without `HUB_PEERS` the hub stands alone.
//! Retained events: `HUB_STATE_DIR` enables optional local atomic persistence
//! (purely in-memory when unset).
//! Passive mirror: `hub mirror --hub <addr> --prefix <prefix> --out <path>`.
//! WebSocket peers may also use `CF_ACCESS_CLIENT_ID` and
//! `CF_ACCESS_CLIENT_SECRET` as a pair.
//!
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! implements: 0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03@0c5b6d1f29200978df97aa5b1e5314c486cd75fbab58fef82f93e2b3d0cdcf03
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use std::path::PathBuf;

use hub::AccessServiceToken;

/// This machine's hostname, as the kernel has it.
fn hostname() -> Option<String> {
    ["/proc/sys/kernel/hostname", "/etc/hostname"]
        .iter()
        .find_map(|path| std::fs::read_to_string(path).ok())
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

fn access_service_token(
    id: Option<String>,
    secret: Option<String>,
) -> Result<Option<AccessServiceToken>, String> {
    match (id, secret) {
        (Some(id), Some(secret)) if !id.is_empty() && !secret.is_empty() => {
            Ok(Some(AccessServiceToken { id, secret }))
        }
        (None, None) => Ok(None),
        _ => Err(
            "CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET must both be nonempty and set together"
                .into(),
        ),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct MirrorArgs {
    hub: String,
    prefix: String,
    out: PathBuf,
}

fn parse_mirror_args(
    args: impl IntoIterator<Item = String>,
    default_hub: String,
) -> Result<MirrorArgs, String> {
    let mut hub = default_hub;
    let mut prefix = String::new();
    let mut out: Option<PathBuf> = None;
    let mut iter = args.into_iter();
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--hub" => {
                hub = iter
                    .next()
                    .ok_or_else(|| "missing value for --hub".to_string())?;
            }
            "--prefix" => {
                prefix = iter
                    .next()
                    .ok_or_else(|| "missing value for --prefix".to_string())?;
            }
            "--out" => {
                out = Some(PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "missing value for --out".to_string())?,
                ));
            }
            other => {
                return Err(format!(
                    "unknown flag {other:?}; usage: hub mirror [--hub ADDR] [--prefix PREFIX] --out PATH"
                ));
            }
        }
    }
    let out = out.ok_or_else(|| {
        "missing required --out PATH; usage: hub mirror [--hub ADDR] [--prefix PREFIX] --out PATH"
            .to_string()
    })?;
    Ok(MirrorArgs { hub, prefix, out })
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let first = args.next();
    if first.as_deref() == Some("mirror") {
        let default_hub =
            std::env::var("HUB_ADDR").unwrap_or_else(|_| "127.0.0.1:15400".to_string());
        let parsed = parse_mirror_args(args, default_hub)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        let auth_token = std::env::var("HUB_AUTH_TOKEN")
            .ok()
            .filter(|t| !t.is_empty());
        return hub::mirror::mirror_tcp(&parsed.hub, parsed.prefix, parsed.out, auth_token).await;
    }
    if first.as_deref() == Some("keygen") {
        let peer = args.next().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "usage: hub keygen PEER PATH",
            )
        })?;
        let path = args.next().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "usage: hub keygen PEER PATH",
            )
        })?;
        let key = hub_protocol::SigningKey::generate(&peer)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        std::fs::write(&path, format!("{}\n", key.private_hex()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        }
        println!("peer={peer}");
        println!("key_id={}", key.key_id());
        println!("public={}", key.public_hex());
        return Ok(());
    }
    let addr = first
        .or_else(|| std::env::var("HUB_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:15400".to_string());

    let auth_token = std::env::var("HUB_AUTH_TOKEN")
        .ok()
        .map(|token| {
            if token.is_empty() {
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "HUB_AUTH_TOKEN must not be empty",
                ))
            } else {
                Ok(token)
            }
        })
        .transpose()?;

    let peers = std::env::var("HUB_PEERS").unwrap_or_default();
    let peers = hub::parse_peers(&peers)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let mut hub = hub::ServedHub::new();
    if let Ok(state_dir) = std::env::var("HUB_STATE_DIR")
        && !state_dir.is_empty()
    {
        hub = hub.with_retained_store(state_dir)?;
    }
    if let Some(token) = &auth_token {
        hub = hub.with_auth_token(token.as_str());
    }
    let name = std::env::var("HUB_NAME").ok().or_else(hostname);
    if !peers.is_empty() && name.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "peer hubs need a name: set HUB_NAME",
        ));
    }
    if let Some(name) = &name
        && name.contains(hub_protocol::PEER_SEPARATOR)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("HUB_NAME {name:?}: a name without `::`"),
        ));
    }
    if let Ok(path) = std::env::var("HUB_TRUST_FILE") {
        let trust = hub_protocol::TrustStore::from_file(path)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        hub = hub.with_auth_trust(trust);
    }
    let signing_key = std::env::var("HUB_PRIVATE_KEY_FILE")
        .ok()
        .map(|path| {
            let peer = name.clone().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "HUB_PRIVATE_KEY_FILE requires HUB_NAME",
                )
            })?;
            hub_protocol::SigningKey::from_private_file(peer, path)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))
        })
        .transpose()?;
    let mut set = name
        .as_ref()
        .map_or_else(hub::Peers::default, |name| hub::Peers::new(name.clone()));
    if let Some(key) = signing_key {
        set = set.with_signing_key(key);
    }
    if let Some(token) = &auth_token {
        set = set.with_auth_token(token.clone());
    }
    hub = hub.with_peers(set);
    if !peers.is_empty() {
        let access = access_service_token(
            std::env::var("CF_ACCESS_CLIENT_ID").ok(),
            std::env::var("CF_ACCESS_CLIENT_SECRET").ok(),
        )
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        for (peer, peer_addr) in peers {
            println!(
                "hub {}: peer {peer} at {peer_addr}",
                name.as_deref().unwrap_or("unnamed")
            );
            hub.peers()
                .add(
                    peer.clone(),
                    hub::peer_dialer(&hub, &peer, peer_addr, access.clone()),
                )
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        }
    }

    let mut serving = tokio::task::JoinSet::new();
    if let Ok(ws_addr) = std::env::var("HUB_WS_ADDR") {
        let listener = hub::WsHubListener::bind(&ws_addr).await?;
        println!("hub listening for WebSocket on {}", listener.local_addr());
        serving.spawn(listener.serve(hub.clone()));
    }
    for addr in addr.split(',').map(str::trim).filter(|a| !a.is_empty()) {
        let listener = hub::HubListener::bind(addr).await?;
        println!("hub listening on {}", listener.local_addr());
        serving.spawn(listener.serve(hub.clone()));
    }
    // Any listener ending ends the hub (its service restarts it).
    match serving.join_next().await {
        Some(Ok(result)) => result,
        Some(Err(e)) => Err(std::io::Error::other(e)),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "no address to listen on",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn access_service_tokens_must_be_a_nonempty_pair() {
        assert!(access_service_token(None, None).unwrap().is_none());
        assert!(
            access_service_token(Some("id".into()), Some("secret".into()))
                .unwrap()
                .is_some()
        );
        for (id, secret) in [
            (Some("id".into()), None),
            (None, Some("secret".into())),
            (Some(String::new()), Some("secret".into())),
            (Some("id".into()), Some(String::new())),
        ] {
            assert!(access_service_token(id, secret).is_err());
        }
    }

    #[test]
    fn mirror_args_parse_flags_and_require_out() {
        let parsed = parse_mirror_args(
            [
                "--hub",
                "127.0.0.1:19999",
                "--prefix",
                "fleet/",
                "--out",
                "/tmp/snap.bin",
            ]
            .into_iter()
            .map(String::from),
            "127.0.0.1:15400".into(),
        )
        .unwrap();
        assert_eq!(
            parsed,
            MirrorArgs {
                hub: "127.0.0.1:19999".into(),
                prefix: "fleet/".into(),
                out: PathBuf::from("/tmp/snap.bin"),
            }
        );

        let defaults = parse_mirror_args(
            ["--out", "snap.bin"].into_iter().map(String::from),
            "127.0.0.1:15400".into(),
        )
        .unwrap();
        assert_eq!(defaults.hub, "127.0.0.1:15400");
        assert_eq!(defaults.prefix, "");
        assert_eq!(defaults.out, PathBuf::from("snap.bin"));

        assert!(parse_mirror_args(Vec::<String>::new(), "127.0.0.1:15400".into()).is_err());
        assert!(
            parse_mirror_args(
                ["--bogus", "x", "--out", "a"].into_iter().map(String::from),
                "127.0.0.1:15400".into()
            )
            .is_err()
        );
    }
}
