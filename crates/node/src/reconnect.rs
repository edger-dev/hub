//! Reconnect forever (§2.1).
//!
//! A node keeps retrying until the hub answers, and re-dials whenever an
//! established connection drops. A hub restart, a sleeping hub host, a crash, or
//! a deploy all reduce to the same transient — "the hub blinked" — and the node
//! recovers on its own. The loop never gives up; it only backs off.

// implements: d661c899202c18f1d5a968f14d5c87a9d6b422aa62e450dd2134a1c1bfdec4cc@d661c899202c18f1d5a968f14d5c87a9d6b422aa62e450dd2134a1c1bfdec4cc

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use hub_protocol::service::ConsumerApiClient;
use vox::{ConnectionHandle, Link};

use crate::config::NodeConfig;
use crate::connector::Connectors;
use crate::dial::{DialError, serve_and_register_with};

/// Bounded exponential backoff between dial attempts.
///
/// "Forever" is patient, not a hot loop (§2.1 escape hatch): the delay doubles up
/// to `max`, and resets once a connection is established.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backoff {
    pub initial: Duration,
    pub max: Duration,
}

impl Backoff {
    /// The delay after `failures` consecutive failed attempts, capped at `max`.
    pub fn delay(&self, failures: u32) -> Duration {
        if failures == 0 {
            return Duration::ZERO;
        }
        let shift = failures.saturating_sub(1).min(32);
        self.initial
            .saturating_mul(1u32.checked_shl(shift).unwrap_or(u32::MAX))
            .min(self.max)
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(250),
            max: Duration::from_secs(30),
        }
    }
}

/// Configuration for the node's periodic registration self-check.
///
/// While a connection stays up, the node periodically asks the hub for its
/// local topology over a `ConsumerApi` lane on the same connection. If the hub
/// no longer lists this `(node, link)`, the node shuts the connection down so
/// the reconnect loop redials and re-registers cleanly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfCheck {
    /// How often to check whether this `(node, link)` is still registered.
    pub interval: Duration,
    /// Maximum time to wait for each `local_topology` RPC.
    pub timeout: Duration,
    /// Consecutive confirmed absences from local topology before redialing.
    pub max_misses: u32,
}

impl Default for SelfCheck {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
            timeout: Duration::from_secs(5),
            max_misses: 2,
        }
    }
}

/// What happened on one pass of the reconnect loop — reported to the observer so
/// a caller (or a test) can watch the loop without draining it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DialOutcome {
    /// Dialed, served, and registered; the connection then dropped.
    ConnectedThenDropped,
    /// The attempt failed before a connection was established.
    Failed(DialError),
}

/// Dial the hub and stay connected, re-dialing forever (§2.1).
///
/// `dial` produces a fresh [`Link`] per attempt (the transport is the caller's
/// choice, which keeps this testable over memory links). `sleep` is the delay
/// hook — `tokio::time::sleep` in production. `observe` is called once per pass;
/// return `false` from it to stop the loop, which is how a caller shuts a node
/// down (and how tests bound the run).
pub async fn run<L, Dial, DialFut, Sleep, SleepFut, Observe>(
    config: &NodeConfig,
    backoff: &Backoff,
    dial: Dial,
    sleep: Sleep,
    observe: Observe,
) where
    L: Link + Send + 'static,
    L::Tx: Send + 'static,
    L::Rx: Send + 'static,
    Dial: FnMut() -> DialFut,
    DialFut: Future<Output = Option<L>>,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
    Observe: FnMut(DialOutcome) -> bool,
{
    run_with(
        config,
        Arc::new(Connectors::new()),
        backoff,
        dial,
        sleep,
        observe,
    )
    .await
}

/// As [`run`], but serving `connectors` on every connection (§1).
pub async fn run_with<L, Dial, DialFut, Sleep, SleepFut, Observe>(
    config: &NodeConfig,
    connectors: Arc<Connectors>,
    backoff: &Backoff,
    dial: Dial,
    sleep: Sleep,
    observe: Observe,
) where
    L: Link + Send + 'static,
    L::Tx: Send + 'static,
    L::Rx: Send + 'static,
    Dial: FnMut() -> DialFut,
    DialFut: Future<Output = Option<L>>,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
    Observe: FnMut(DialOutcome) -> bool,
{
    run_with_self_check(
        config,
        connectors,
        backoff,
        &SelfCheck::default(),
        dial,
        sleep,
        observe,
    )
    .await
}

/// As [`run_with`], with an explicit [`SelfCheck`] schedule.
pub async fn run_with_self_check<L, Dial, DialFut, Sleep, SleepFut, Observe>(
    config: &NodeConfig,
    connectors: Arc<Connectors>,
    backoff: &Backoff,
    self_check: &SelfCheck,
    mut dial: Dial,
    mut sleep: Sleep,
    mut observe: Observe,
) where
    L: Link + Send + 'static,
    L::Tx: Send + 'static,
    L::Rx: Send + 'static,
    Dial: FnMut() -> DialFut,
    DialFut: Future<Output = Option<L>>,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
    Observe: FnMut(DialOutcome) -> bool,
{
    let mut failures: u32 = 0;
    loop {
        let delay = backoff.delay(failures);
        if !delay.is_zero() {
            sleep(delay).await;
        }

        // A dialer that yields no link is itself a failed attempt — the hub host
        // may be down or asleep; keep trying (§2.1).
        let Some(link) = dial().await else {
            failures = failures.saturating_add(1);
            if !observe(DialOutcome::Failed(DialError::Establish(
                "no link from dialer".to_string(),
            ))) {
                return;
            }
            continue;
        };

        match serve_and_register_with(link, config, Arc::clone(&connectors)).await {
            Ok(connection) => {
                failures = 0;
                // Hold the connection until the hub goes away or the periodic
                // self-check confirms our registration was dropped, then re-dial.
                hold_until_dropped(&connection, config, self_check).await;
                if !observe(DialOutcome::ConnectedThenDropped) {
                    return;
                }
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                if !observe(DialOutcome::Failed(error)) {
                    return;
                }
            }
        }
    }
}

/// Wait for `connection` to close, periodically checking `local_topology` on a
/// `ConsumerApi` lane so a registration dropped while the link stays up still
/// triggers a clean redial.
///
/// Transient RPC errors and timeouts are treated as unknown (they do not count
/// toward `max_misses` and do not tear down a healthy link); a dead transport
/// is caught by vox's connection keepalive.
async fn hold_until_dropped(
    connection: &ConnectionHandle,
    config: &NodeConfig,
    self_check: &SelfCheck,
) {
    let threshold = self_check.max_misses.max(1);
    let mut consumer: Option<ConsumerApiClient> = None;
    let mut misses: u32 = 0;
    let mut ticker = tokio::time::interval(self_check.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick so we wait one full interval after register.
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = connection.closed() => return,
            _ = ticker.tick() => {
                if consumer.is_none() {
                    match tokio::time::timeout(
                        self_check.timeout,
                        connection.open_lane::<ConsumerApiClient>(),
                    )
                    .await
                    {
                        Ok(Ok(client)) => consumer = Some(client),
                        Ok(Err(_)) | Err(_) => continue,
                    }
                }
                let Some(client) = consumer.as_ref() else {
                    continue;
                };
                match tokio::time::timeout(self_check.timeout, client.local_topology()).await {
                    Ok(Ok(snapshot)) => {
                        let present = snapshot.nodes.iter().any(|n| {
                            n.node == config.node
                                && n.links.iter().any(|l| l.link == config.link)
                        });
                        if present {
                            misses = 0;
                        } else {
                            misses = misses.saturating_add(1);
                            if misses >= threshold {
                                let _ = connection.shutdown();
                                let _ = tokio::time::timeout(
                                    self_check.timeout,
                                    connection.closed(),
                                )
                                .await;
                                return;
                            }
                        }
                    }
                    Ok(Err(_)) | Err(_) => {
                        // Transient failure or timeout: treat as unknown so a
                        // healthy link is not torn down. Drop the lane handle
                        // so the next tick can open a fresh one if needed.
                        consumer = None;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_then_caps() {
        let b = Backoff {
            initial: Duration::from_millis(100),
            max: Duration::from_millis(500),
        };
        assert_eq!(b.delay(0), Duration::ZERO, "first attempt is immediate");
        assert_eq!(b.delay(1), Duration::from_millis(100));
        assert_eq!(b.delay(2), Duration::from_millis(200));
        assert_eq!(b.delay(3), Duration::from_millis(400));
        assert_eq!(b.delay(4), Duration::from_millis(500), "capped");
        assert_eq!(b.delay(99), Duration::from_millis(500), "stays capped");
    }
}
