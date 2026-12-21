//! Per-peer sign-in failure limiter for the MCP bearer gate.
//!
//! The key is the peer IP address from the accepted socket. Proxy headers are
//! never read, and the port is ignored because it changes per connection.

use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use super::Clock;

/// Failed sign-ins allowed inside one window before the peer is limited.
pub const FAILURE_THRESHOLD: u32 = 10;
/// Length of the failure window, measured from its first failure.
pub const FAILURE_WINDOW: Duration = Duration::from_secs(300);
/// Upper bound on tracked peers; expired windows are pruned past it.
const PRUNE_AT: usize = 10_000;

#[derive(Clone, Copy)]
struct Window {
    started: Instant,
    failures: u32,
}

pub struct SignInLimiter {
    clock: Arc<dyn Clock>,
    threshold: u32,
    window: Duration,
    peers: Mutex<HashMap<IpAddr, Window>>,
}

impl SignInLimiter {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self::with_policy(clock, FAILURE_THRESHOLD, FAILURE_WINDOW)
    }

    pub fn with_policy(clock: Arc<dyn Clock>, threshold: u32, window: Duration) -> Self {
        Self {
            clock,
            threshold,
            window,
            peers: Mutex::new(HashMap::new()),
        }
    }

    /// True while the peer has reached the threshold inside its current window.
    pub fn blocked(&self, peer: IpAddr) -> bool {
        let now = self.clock.now();
        let peers = self.peers.lock().expect("limiter lock");
        peers
            .get(&peer)
            .is_some_and(|window| self.live(window, now) && window.failures >= self.threshold)
    }

    /// Records one failed sign-in and returns whether the peer is now limited.
    pub fn record_failure(&self, peer: IpAddr) -> bool {
        let now = self.clock.now();
        let mut peers = self.peers.lock().expect("limiter lock");
        if peers.len() >= PRUNE_AT {
            peers.retain(|_, window| self.live(window, now));
        }
        let window = peers.entry(peer).or_insert(Window {
            started: now,
            failures: 0,
        });
        if !self.live(window, now) {
            *window = Window {
                started: now,
                failures: 0,
            };
        }
        window.failures = window.failures.saturating_add(1);
        window.failures >= self.threshold
    }

    fn live(&self, window: &Window, now: Instant) -> bool {
        now.saturating_duration_since(window.started) < self.window
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::mcp::test_support::ManualClock;

    fn limiter(clock: Arc<ManualClock>) -> SignInLimiter {
        SignInLimiter::new(clock)
    }

    #[test]
    fn threshold_th_failure_inside_the_window_limits_the_peer() {
        let clock = Arc::new(ManualClock::new());
        let limiter = limiter(clock.clone());
        let peer = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10));
        for _ in 0..(FAILURE_THRESHOLD - 1) {
            assert!(!limiter.record_failure(peer));
            assert!(!limiter.blocked(peer));
        }
        assert!(
            limiter.record_failure(peer),
            "the threshold-th failure limits"
        );
        assert!(limiter.blocked(peer));
    }

    #[test]
    fn window_resets_after_five_minutes_on_the_injected_clock() {
        let clock = Arc::new(ManualClock::new());
        let limiter = limiter(clock.clone());
        let peer = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 11));
        for _ in 0..FAILURE_THRESHOLD {
            limiter.record_failure(peer);
        }
        assert!(limiter.blocked(peer));
        clock.advance(Duration::from_secs(299));
        assert!(limiter.blocked(peer), "still inside the window");
        clock.advance(Duration::from_secs(1));
        assert!(!limiter.blocked(peer), "window expired at 300 s");
        assert!(!limiter.record_failure(peer), "a new window starts at one");
    }

    #[test]
    fn state_is_per_peer_address() {
        let clock = Arc::new(ManualClock::new());
        let limiter = limiter(clock);
        let first = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 20));
        let second = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 21));
        for _ in 0..FAILURE_THRESHOLD {
            limiter.record_failure(first);
        }
        assert!(limiter.blocked(first));
        assert!(!limiter.blocked(second));
        assert!(!limiter.record_failure(second));
    }

    #[test]
    fn expired_windows_are_pruned_past_the_cap() {
        let clock = Arc::new(ManualClock::new());
        let limiter = SignInLimiter::with_policy(clock.clone(), 2, Duration::from_secs(60));
        for index in 0..PRUNE_AT as u32 {
            limiter.record_failure(IpAddr::V4(Ipv4Addr::from(index + 1)));
        }
        clock.advance(Duration::from_secs(61));
        assert!(!limiter.record_failure(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        let peers = limiter.peers.lock().unwrap();
        assert_eq!(peers.len(), 1, "expired peers were dropped");
    }
}
