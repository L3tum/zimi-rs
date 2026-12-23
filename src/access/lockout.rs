//! Per-source-IP auth-failure lockout policy (SEC-M1). M-B: the tracker is an
//! access-control policy object held live by `AppState` at the serve layer's
//! level; `serve::middleware` *applies* it as the per-request auth gate.

use std::collections::HashMap;
use std::net::IpAddr;
use std::time::{Duration, Instant};

/// Per-source-IP auth-failure lockout (SEC-M1). In-memory, capped, per
/// process. After [`Self::MAX_FAILURES`] failures within [`Self::WINDOW`], the
/// IP is locked out for the remainder of the window. A successful auth clears
/// the IP. The map is bounded to `MAX_TRACKED` distinct IPs; when the cap is
/// hit a victim is evicted from a bounded random sample (see
/// [`Self::record_failure`]).
#[derive(Default)]
pub struct LockoutTracker {
    /// (failure count, first_failure instant) per IP. `pub(crate)`: only
    /// in-crate tests read it directly; production goes through the
    /// capped-eviction API below.
    pub(crate) inner: std::sync::Mutex<HashMap<IpAddr, (u32, Instant)>>,
}

impl LockoutTracker {
    /// Failure count at which an IP is locked out.
    pub const MAX_FAILURES: u32 = 5;
    /// Lockout window; failures are counted from the first failure in it.
    pub const WINDOW: Duration = Duration::from_secs(15 * 60);
    /// Bound on distinct tracked IPs.
    const MAX_TRACKED: usize = 10_000;
    /// Cap-eviction sample size: the maximum number of entries `record_failure`
    /// inspects when choosing a victim at `MAX_TRACKED`.
    const EVICT_SAMPLE: usize = 32;

    /// True if `ip` is currently locked out.
    pub fn is_locked_out(&self, ip: &IpAddr) -> bool {
        self.lockout_remaining(ip).is_some()
    }

    /// Remaining lockout time for `ip`, if any.
    ///
    /// PERF: no O(n) prune on this path — it runs on **every** auth-gated
    /// request, and a full `retain` over up to `MAX_TRACKED` entries
    /// under the process-wide mutex would serialize all concurrent requests
    /// (worst case: a scanner from many IPs). Expired entries are harmless
    /// here: the per-entry `first.elapsed()` filter below returns `None` for
    /// them, and the map stays bounded by `record_failure`'s cap eviction.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn lockout_remaining(&self, ip: &IpAddr) -> Option<Duration> {
        let m = self.inner.lock().expect("lockout mutex");
        m.get(ip)
            .filter(|(n, first)| *n >= Self::MAX_FAILURES && first.elapsed() < Self::WINDOW)
            .map(|(_, first)| Self::WINDOW - first.elapsed())
    }

    /// Record a failed auth for `ip`, keeping the first_failure instant of
    /// the current window. An entry whose window has fully elapsed restarts
    /// the count (no stale-window carry-over). At the cap, evicts the oldest
    /// entry of a bounded random sample (preferring fully expired entries) —
    /// the map is bounded without any O(n) work on the read path or per
    /// new-IP failure under the auth mutex.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn record_failure(&self, ip: &IpAddr) {
        let mut m = self.inner.lock().expect("lockout mutex");
        let window_active = m
            .get(ip)
            .map(|(_, first)| first.elapsed() < Self::WINDOW)
            .unwrap_or(false);
        if window_active {
            if let Some((n, _)) = m.get_mut(ip) {
                *n += 1;
            }
            return;
        }
        // New IP (or expired window): start a fresh count.
        if m.len() >= Self::MAX_TRACKED {
            // PERF: bounded-cost cap eviction. A full `min_by_key` scan of
            // all MAX_TRACKED entries would run under the process-wide
            // lockout mutex on EVERY new-IP failure once the map saturates —
            // exactly the many-IP flood this tracker exists to absorb —
            // serializing all auth requests. Scan at most `EVICT_SAMPLE`
            // entries instead: `HashMap` iteration order is process-random
            // (RandomState), so the first K are an effective random sample.
            // Victim choice: prefer the oldest *fully expired* sampled entry
            // (its window elapsed, so evicting loses nothing); otherwise the
            // oldest of the K sampled entries.
            //
            // Trade-off, stated honestly: a sampled non-expired victim may
            // still be inside its window — its failure count (or an active
            // lockout) is lost. The harm is bounded: triggering this path
            // requires flooding NEW IPs, and every new IP consumes one slot
            // of the cap, so an attacker who can force enough evictions to
            // clear their own lockout has already spent the resource the cap
            // protects (and rebuilding counts costs the same failures as
            // building them the first time). Exact oldest-first eviction was
            // "correct" but O(MAX_TRACKED) per insert under the mutex — the
            // failure mode being fixed here.
            let sample = m.iter().take(Self::EVICT_SAMPLE);
            let expired_victim = sample
                .clone()
                .filter(|(_, (_, first))| first.elapsed() >= Self::WINDOW)
                .min_by_key(|(_, (_, first))| *first)
                .map(|(k, _)| *k);
            let oldest_sampled = sample.min_by_key(|(_, (_, first))| *first).map(|(k, _)| *k);
            if let Some(victim) = expired_victim.or(oldest_sampled) {
                m.remove(&victim);
            }
        }
        m.insert(*ip, (1, Instant::now()));
    }

    /// Clear any failure count / lockout for `ip` on a successful auth.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn record_success(&self, ip: &IpAddr) {
        self.inner.lock().expect("lockout mutex").remove(ip);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn ip(n: u32) -> IpAddr {
        std::net::Ipv4Addr::new(10, (n >> 16) as u8, (n >> 8) as u8, n as u8).into()
    }

    #[test]
    fn lockout_not_tripped_below_threshold() {
        let t = LockoutTracker::default();
        let a = ip(1);
        for _ in 0..LockoutTracker::MAX_FAILURES - 1 {
            t.record_failure(&a);
            assert!(!t.is_locked_out(&a), "below threshold must not lock");
        }
        t.record_failure(&a);
        assert!(t.is_locked_out(&a), "at threshold must lock");
    }

    #[test]
    fn lockout_success_resets() {
        let t = LockoutTracker::default();
        let a = ip(2);
        for _ in 0..LockoutTracker::MAX_FAILURES {
            t.record_failure(&a);
        }
        assert!(t.is_locked_out(&a));
        t.record_success(&a);
        assert!(!t.is_locked_out(&a), "success must clear the lockout");
        // A single failure after the reset is below threshold again.
        t.record_failure(&a);
        assert!(!t.is_locked_out(&a));
    }

    #[test]
    fn lockout_expires_after_window() {
        let t = LockoutTracker::default();
        let a = ip(3);
        // White-box seed: a past-due window must be treated as not locked.
        {
            let mut m = t.inner.lock().unwrap();
            m.insert(
                a,
                (
                    LockoutTracker::MAX_FAILURES,
                    Instant::now() - LockoutTracker::WINDOW - Duration::from_secs(1),
                ),
            );
        }
        assert!(t.lockout_remaining(&a).is_none());
        assert!(!t.is_locked_out(&a), "expired window must not lock");
    }

    /// Eviction at the cap picks from a bounded random sample, so *which*
    /// entry is evicted is not deterministic — the invariant the tracker
    /// promises is the bound itself. Flood cap+N distinct IPs and assert
    /// `len() <= MAX_TRACKED` at every step (10k-scale inserts are cheap).
    #[test]
    fn lockout_cap_bounds_map_under_new_ip_flood() {
        let t = LockoutTracker::default();
        // Fill the tracker to the cap with distinct IPs.
        for n in 0..LockoutTracker::MAX_TRACKED as u32 {
            t.record_failure(&ip(n));
        }
        assert_eq!(t.inner.lock().unwrap().len(), LockoutTracker::MAX_TRACKED);
        // Flood 100 brand-new IPs (ip(70000..) is disjoint from ip(0..10k):
        // ip()'s second octet is 0 below 65536, 1 at 70000).
        const FLOOD: u32 = 100;
        for k in 0..FLOOD {
            t.record_failure(&ip(70000 + k));
            assert!(
                t.inner.lock().unwrap().len() <= LockoutTracker::MAX_TRACKED,
                "cap must hold after every sampled eviction+insert"
            );
        }
        // Each insertion evicts exactly one entry once saturated, so the map
        // sits exactly at the cap. (Individual flood entries may themselves
        // be sampled victims of later insertions — only the bound holds.)
        assert_eq!(t.inner.lock().unwrap().len(), LockoutTracker::MAX_TRACKED);
    }

    /// The documented trade-off: at the cap with no expired entries, every
    /// eviction necessarily displaces a still-in-window entry (one is
    /// deterministically displaced by the first new-IP insert below). Lockout
    /// semantics survive that: 5 in-window failures from one IP still lock
    /// it, even while the tracker is saturated.
    #[test]
    fn lockout_at_cap_still_locks_after_in_window_eviction() {
        let t = LockoutTracker::default();
        // Saturate at the cap with fresh (in-window) entries: no eviction
        // candidate here has expired, so the sampled victim is in-window by
        // construction — the lossy case is not hypothetical.
        for n in 0..LockoutTracker::MAX_TRACKED as u32 {
            t.record_failure(&ip(n));
        }
        let a = ip(80000);
        for i in 0..LockoutTracker::MAX_FAILURES {
            t.record_failure(&a);
            assert_eq!(
                t.inner.lock().unwrap().len(),
                LockoutTracker::MAX_TRACKED,
                "insert #{i} kept the map exactly at the cap (evicted one in-window victim)"
            );
            if i + 1 < LockoutTracker::MAX_FAILURES {
                assert!(!t.is_locked_out(&a), "below threshold must not lock");
            }
        }
        assert!(
            t.is_locked_out(&a),
            "5 in-window failures lock even while at the cap"
        );
    }
}
