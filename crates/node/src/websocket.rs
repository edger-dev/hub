//! Dialing a hub over Vox WebSocket links.
//!
//! implements: hub::spec::node-websocket-dialing@48b41b726a48a78ab316b83935f2e27276ea4c2d3238f8d5a29549aa83dc8053

use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use vox::transport::websocket::WsLink;

use crate::config::{ConfigError, HubEndpoint};

pub type WebSocketLink = WsLink<MaybeTlsStream<tokio::net::TcpStream>>;

/// Dial `ws://` or `wss://`, returning no link for a temporarily unreachable hub.
pub async fn dial(endpoint: &HubEndpoint) -> Result<Option<WebSocketLink>, ConfigError> {
    match endpoint.0.split_once("://") {
        Some(("ws" | "wss", _)) => {}
        Some((scheme, _)) => return Err(ConfigError::UnsupportedScheme(scheme.to_string())),
        None => return Err(ConfigError::UnsupportedScheme("tcp".into())),
    }
    let request = endpoint
        .0
        .as_str()
        .into_client_request()
        .map_err(|error| ConfigError::InvalidWebSocketAddress(error.to_string()))?;
    match tokio_tungstenite::connect_async(request).await {
        Ok((stream, _)) => Ok(Some(WsLink::new(stream))),
        Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rustls::NamedGroup;
    use tokio_tungstenite::tungstenite::Error;
    use tokio_tungstenite::tungstenite::error::UrlError;

    #[tokio::test]
    async fn wss_dialing_has_tls_compiled_in() {
        // Bind a live TCP listener so `connect_async` gets past the TCP connect
        // and reaches the TLS upgrade. With no TLS feature compiled into
        // `tokio-tungstenite`, that upgrade fails immediately with
        // `Url(TlsFeatureNotEnabled)` — which `dial` would swallow into a silent
        // reconnect loop. With TLS enabled the dial instead blocks inside the
        // handshake against this plain listener (which never speaks TLS).
        //
        // The embedded Mozilla roots must be used: with `rustls-tls-native-roots`
        // a host whose native CA store is unreadable (e.g. Nix sandboxes set
        // `SSL_CERT_FILE=/no-cert-file.crt`) fails before the handshake with
        // `no native root CA certificates found`.
        crate::install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback listener");
        let addr = listener.local_addr().expect("listener address");
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.expect("accept");
                // Hold the socket open so the TLS handshake stays in flight.
                tokio::spawn(async move {
                    let _socket = socket;
                    std::future::pending::<()>().await;
                });
            }
        });

        let outcome = tokio::time::timeout(
            Duration::from_millis(300),
            tokio_tungstenite::connect_async(format!("wss://{addr}")),
        )
        .await;
        match outcome {
            // TLS compiled out: the dial fails at once, before the timeout.
            Ok(Err(Error::Url(UrlError::TlsFeatureNotEnabled))) => {
                panic!("wss dial failed for lack of TLS support")
            }
            // Native root loading failed before the handshake: a sandbox without
            // a readable native CA store must still dial over embedded roots.
            Ok(Err(error)) if error.to_string().contains("root CA") => {
                panic!("wss dial failed to load roots: {error}")
            }
            // TLS compiled in: the dial blocks on the TLS handshake.
            Err(_) => {}
            other => panic!("unexpected wss dial outcome: {other:?}"),
        }
    }

    #[test]
    fn crypto_provider_offers_hybrid_post_quantum_and_classical_x25519() {
        // The hub's TLS front end completes only with the provider that offers
        // both the hybrid X25519MLKEM768 group and classical X25519; the ring
        // provider has no post-quantum group at all.
        crate::install_crypto_provider();
        let provider =
            rustls::crypto::CryptoProvider::get_default().expect("a default crypto provider");
        let groups: Vec<NamedGroup> = provider.kx_groups.iter().map(|g| g.name()).collect();
        // X25519MLKEM768 must be FIRST: the ClientHello only carries a key_share
        // for the leading group. Listed later, the client sends a 32-byte X25519
        // key_share that a middlebox RSTs before the upgrade can complete.
        assert_eq!(
            groups.first(),
            Some(&NamedGroup::X25519MLKEM768),
            "X25519MLKEM768 must lead kx_groups: {groups:?}"
        );
        assert!(
            groups.contains(&NamedGroup::X25519MLKEM768),
            "provider lacks X25519MLKEM768: {groups:?}"
        );
        assert!(
            groups.contains(&NamedGroup::X25519),
            "provider lacks X25519: {groups:?}"
        );
    }
}
