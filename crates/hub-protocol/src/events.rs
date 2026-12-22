//! Events the hub carries and never reads.
//!
//! implements: 19983ca5288dc57fe00341ecd0dc00c1c97138a2312cd965a1b86acc9f2e01a8@4f23b5ddf579143ea18d609c2d070468bd37c0296c0d9b258e1437ed6c2861eb
//! implements: 9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc@9949b6fdb45438ca4c71ca9fde1a2f03a9ff8489c0b1656e5952561c8878f4dc
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use facet::Facet;

/// The topic of the first event every subscription receives: the hub's word
/// that the subscription is live, so nothing published after it can be missed.
/// Its payload is the prefix subscribed to.
pub const SUBSCRIBED_TOPIC: &str = "hub/subscribed";

/// The largest payload one event may carry.
pub const MAX_EVENT_PAYLOAD: usize = 64 * 1024;

/// One event: a topic subscribers match by prefix, and bytes only the
/// publisher and its readers understand.
#[derive(Facet, Debug, Clone, PartialEq, Eq)]
pub struct HubEvent {
    pub topic: String,
    pub payload: Vec<u8>,
    /// Publisher opt-in: retain the latest opaque payload for `topic` (or
    /// delete the retained entry when `payload` is empty). Defaults to `false`.
    pub retain: bool,
    /// Set by the hub to `true` on snapshots replayed on subscribe and `false`
    /// on live deliveries.
    pub retained: bool,
    /// Unix epoch timestamp in milliseconds stamped by the hub when zero.
    pub ts_unix_ms: u64,
    /// Optional opaque publisher label.
    pub publisher: Option<String>,
}

impl HubEvent {
    /// A live-only (`retain: false`) event.
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            retain: false,
            retained: false,
            ts_unix_ms: 0,
            publisher: None,
        }
    }

    /// An opt-in retained (`retain: true`) event carrying opaque bytes.
    pub fn retained(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            retain: true,
            retained: false,
            ts_unix_ms: 0,
            publisher: None,
        }
    }

    /// An empty-payload retained event that deletes any retained entry for `topic`.
    pub fn delete_retained(topic: impl Into<String>) -> Self {
        Self::retained(topic, Vec::new())
    }

    /// Attach an opaque publisher label.
    pub fn with_publisher(mut self, publisher: impl Into<String>) -> Self {
        self.publisher = Some(publisher.into());
        self
    }

    /// Set the Unix epoch millisecond timestamp explicitly.
    pub fn with_ts_unix_ms(mut self, ts_unix_ms: u64) -> Self {
        self.ts_unix_ms = ts_unix_ms;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_event_round_trips_over_facet_json() {
        let live = HubEvent::new("kudo/a", vec![0, 1, 255]);
        assert!(!live.retain);
        assert!(!live.retained);
        assert_eq!(live.ts_unix_ms, 0);
        assert_eq!(live.publisher, None);

        let retained = HubEvent::retained("fleet/node-1", b"opaque")
            .with_publisher("node-1")
            .with_ts_unix_ms(1_700_000_000_000);
        assert!(retained.retain);
        assert!(!retained.retained);

        let deleted = HubEvent::delete_retained("fleet/node-1");
        assert!(deleted.retain);
        assert!(deleted.payload.is_empty());

        for event in [live, retained, deleted] {
            let json = facet_json::to_string(&event).unwrap();
            let back: HubEvent = facet_json::from_str(&json).unwrap();
            assert_eq!(event, back);
        }
    }
}
