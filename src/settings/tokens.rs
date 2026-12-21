//! Security-sensitive settings state extracted out of `SettingsCache`
//! (Architecture M1, continuing the decomposition). The fields themselves
//! stay on `SettingsInner` (the process-wide shared state — `settings/
//! cache.rs`); this module owns the access rules around them:
//!
//! - **the two token-verify caches** — the admin/legacy-password cache
//!   (`SettingsInner::token_cache`) and the read-only token cache
//!   (`SettingsInner::ro_token_cache`; the `VerifiedTokenCache` type itself
//!   lives in `auth`) — with the centralized lock helpers, plus the sticky
//!   in-memory halves of the two secrets they verify against
//!   (`admin_password_raw`/`set`, `read_only_token_raw`/`set`, the
//!   in-memory half of `SettingsAuth::upgrade`/`upgrade_read_only`);
//! - **the type-mismatch observability record** (ARCH Major #3): the
//!   `SettingsCache::type_mismatches` accessors and the snapshot/warn
//!   passes `reload()` runs;
//! - **the read redaction rules** (S6): the per-entry shaping of
//!   `all_grouped_for` output (secret redaction, the unauthenticated
//!   topology `"[redacted]"` substitution, the `locked`/`locked_by`
//!   annotations).

use std::collections::HashMap;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::auth::VerifiedTokenCache;
use super::cache::{SettingsCache, SettingsInner};
use super::defs::{
    def, redact, type_mismatch, KEY_ACCESS_ADMIN_PASSWORD, KEY_ACCESS_READ_ONLY_TOKEN,
};

impl SettingsInner {
    /// Centralized lock+expect for the token-cache accessors (read flavor):
    /// one helper per flavor so the grandfathered LINT-3 expect lives in a
    /// single place; `name` feeds the exact per-cache panic message.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    fn cache_read<'a>(
        &self,
        cache: &'a RwLock<VerifiedTokenCache>,
        name: &str,
    ) -> RwLockReadGuard<'a, VerifiedTokenCache> {
        let msg = format!("{name} cache rwlock poisoned");
        cache.read().expect(&msg)
    }

    /// Write-flavor twin of `cache_read` (same message construction).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    fn cache_write<'a>(
        &self,
        cache: &'a RwLock<VerifiedTokenCache>,
        name: &str,
    ) -> RwLockWriteGuard<'a, VerifiedTokenCache> {
        let msg = format!("{name} cache rwlock poisoned");
        cache.write().expect(&msg)
    }

    /// True if `token` verified successfully within the TTL (O(1) memory
    /// work; the KDF never runs under the lock — see `auth_service`).
    pub(crate) fn token_is_fresh(&self, token: &str) -> bool {
        self.cache_read(&self.token_cache, "token").is_fresh(token)
    }

    /// True if `token` failed verification within the negative TTL.
    pub(crate) fn token_is_negative_fresh(&self, token: &str) -> bool {
        self.cache_read(&self.token_cache, "token")
            .is_negative_fresh(token)
    }

    /// Record a KDF verdict for `token` (positive or negative).
    pub(crate) fn token_record(&self, token: &str, ok: bool) {
        self.cache_write(&self.token_cache, "token")
            .record(token, ok);
    }

    /// Drop all cached verified tokens (any path that can change the
    /// effective password: reload/update/upgrade).
    pub(crate) fn token_invalidate_all(&self) {
        self.cache_write(&self.token_cache, "token").clear();
    }

    /// Drop all cached verified read-only tokens (same sites as
    /// [`Self::token_invalidate_all`] — see `ro_token_cache`'s doc).
    pub(crate) fn ro_token_invalidate_all(&self) {
        self.cache_write(&self.ro_token_cache, "read-only token")
            .clear();
    }

    /// True if `token` verified against the read-only token within the TTL.
    pub(crate) fn ro_token_is_fresh(&self, token: &str) -> bool {
        self.cache_read(&self.ro_token_cache, "read-only token")
            .is_fresh(token)
    }

    /// True if `token` failed read-only verification within the negative TTL.
    pub(crate) fn ro_token_is_negative_fresh(&self, token: &str) -> bool {
        self.cache_read(&self.ro_token_cache, "read-only token")
            .is_negative_fresh(token)
    }

    /// Record a KDF verdict for `token` against the read-only token.
    pub(crate) fn ro_token_record(&self, token: &str, ok: bool) {
        self.cache_write(&self.ro_token_cache, "read-only token")
            .record(token, ok);
    }

    /// The raw (unredacted) stored admin password, or empty when unset. The
    /// in-memory map always holds the real (possibly `sha2:`-hashed) value —
    /// `redact()` only applies to `all_grouped_for` output.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn admin_password_raw(&self) -> String {
        self.cache
            .read()
            .expect("settings cache lock poisoned")
            .get(KEY_ACCESS_ADMIN_PASSWORD)
            .and_then(|v| v.as_str().map(String::from))
            .unwrap_or_default()
    }

    /// Overwrite the cached admin password (the legacy-upgrade path; the
    /// sticky in-memory half of `SettingsAuth::upgrade`).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn admin_password_set(&self, hashed: &str) {
        self.cache
            .write()
            .expect("settings cache lock poisoned")
            .insert(KEY_ACCESS_ADMIN_PASSWORD.into(), serde_json::json!(hashed));
    }

    /// The raw (unredacted) stored read-only token, or empty when unset.
    /// Mirrors [`Self::admin_password_raw`]: the in-memory map always holds
    /// the real (possibly hashed) value — `redact()` only applies to
    /// `all_grouped_for` output.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn read_only_token_raw(&self) -> String {
        self.cache
            .read()
            .expect("settings cache lock poisoned")
            .get(KEY_ACCESS_READ_ONLY_TOKEN)
            .and_then(|v| v.as_str().map(String::from))
            .unwrap_or_default()
    }

    /// Overwrite the cached read-only token (the legacy-upgrade path; the
    /// sticky in-memory half of `SettingsAuth::upgrade_read_only`).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn read_only_token_set(&self, hashed: &str) {
        self.cache
            .write()
            .expect("settings cache lock poisoned")
            .insert(KEY_ACCESS_READ_ONLY_TOKEN.into(), serde_json::json!(hashed));
    }
}

impl SettingsCache {
    /// Keys whose stored value does not match its expected JSON type, each as
    /// `"key: reason"`. These settings silently run on their defaults —
    /// surfaced by the authenticated `/diagnostic` route as
    /// `settings_mismatches` so a corrupted settings row is not invisible.
    /// The record is seeded at each `reload()` (startup)
    /// and pruned per-key as a successful [`Self::update`] re-validates a row,
    /// so it tracks the current cache, not a frozen startup view. Empty when
    /// every value deserializes.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn type_mismatches(&self) -> Vec<String> {
        let g = self
            .inner
            .type_mismatches
            .read()
            .expect("settings type-mismatch lock poisoned");
        g.iter()
            .map(|(key, reason)| format!("{key}: {reason}"))
            .collect()
    }

    /// Set the recorded type mismatches (used by `reload()` and tests).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn set_type_mismatches(
        &self,
        mismatches: std::collections::BTreeMap<String, String>,
    ) {
        *self
            .inner
            .type_mismatches
            .write()
            .expect("settings type-mismatch lock poisoned") = mismatches;
    }

    /// Drop the mismatch record for each key (a successful [`Self::update`]
    /// re-validates the row, so a stale startup flag must not survive the
    /// fix until a restart). No-op for keys with no record.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub(crate) fn clear_type_mismatches(&self, keys: &[&str]) {
        let mut mm = self
            .inner
            .type_mismatches
            .write()
            .expect("settings type-mismatch lock poisoned");
        for key in keys {
            mm.remove(*key);
        }
    }
}

/// Collect the keys whose value fails its `json_type` check — the same check
/// `update()` runs at write time, applied to *stored* contents (a corrupted
/// row, a bad direct SQL edit, or a migration that wrote the wrong shape). A
/// failed key silently runs on its (fail-closed) default; this is what makes
/// that visible (ARCH Major #3). Pure + DB-free, so unit-testable. Ordered by
/// key so the warn log and the `/diagnostic` report are deterministic.
pub(super) fn snapshot_type_mismatches(
    map: &HashMap<String, serde_json::Value>,
) -> std::collections::BTreeMap<String, String> {
    map.iter()
        .filter_map(|(key, value)| type_mismatch(key, value).map(|reason| (key.clone(), reason)))
        .collect()
}

/// Log one warn per type-mismatched key (the warn pass `reload()` runs).
/// Extracted so the format is asserted against the *code path* — `reload()`
/// and the test both call this — instead of the test verbatim-copying the
/// log string (which a `reload()` regression could silently diverge from).
pub(super) fn warn_type_mismatches(mismatches: &std::collections::BTreeMap<String, String>) {
    for (key, reason) in mismatches {
        tracing::warn!("settings value ignored, running on the default: {reason} ({key})");
    }
}

/// One row of `SettingsCache::all_grouped_for`: the stored value shaped for
/// the caller — secrets redacted per the `secret` policy ([`redact`]),
/// topology values replaced with `"[redacted]"` for unauthenticated callers
/// (S6), and the `locked`/`locked_by` annotation from the env lock or the
/// policy flags. `env_var` is the env-lock annotation for `key`
/// (`Some(name)` = locked by that env var at startup).
pub(super) fn redacted_entry(
    key: &str,
    value: &serde_json::Value,
    authenticated: bool,
    env_var: Option<&String>,
) -> serde_json::Value {
    let setting = def(key);
    let mut entry = serde_json::json!({ "value": redact(key, value) });
    // Topology keys (policy flag) exposed to unauthenticated callers
    // are replaced with "[redacted]" so an open GET /settings doesn't
    // leak internal URLs.
    if !authenticated
        && setting.is_some_and(|d| d.policy.topology)
        && value.as_str().is_some_and(|s| !s.is_empty())
    {
        entry["value"] = serde_json::json!("[redacted]");
        // The UI can't see the key, so it needs the flag to distinguish a
        // masked topology value (present, revealable with auth) from a
        // genuine value — it renders these disabled with an Unlock action.
        entry["redacted"] = serde_json::json!(true);
    }
    if setting.is_some_and(|d| d.policy.secret) {
        // Secret display value is always `***` (defs::redact) — the UI must
        // know never to treat it as the literal stored value.
        entry["secret"] = serde_json::json!(true);
    }
    if let Some(env_var) = env_var {
        entry["locked"] = serde_json::json!(true);
        entry["locked_by"] = serde_json::json!(env_var);
    } else if setting.is_some_and(|d| d.policy.api_immutable) {
        entry["locked"] = serde_json::json!(true);
        entry["locked_by"] = serde_json::json!("set via environment at startup");
    } else if setting.is_some_and(|d| d.policy.config_only) {
        entry["locked"] = serde_json::json!(true);
        entry["locked_by"] = serde_json::json!("environment (not runtime)");
    }
    entry
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// A `SettingsCache` backed by an in-memory map over a dead pool (the
    /// token caches are pure memory — the pool is never touched on the
    /// paths exercised here).
    fn fresh_cache() -> SettingsCache {
        SettingsCache::new_with_map(
            crate::testing::dead_pool(),
            super::super::defs::default_settings(),
            HashMap::new(),
        )
    }

    /// Acquire the cache's write lock on a background thread (holding its
    /// own `Arc` to the same `SettingsInner`) and panic while holding it,
    /// so the lock is poisoned; wait until the poison lands.
    /// `ro` selects the read-only-token cache (`false` = the admin cache).
    fn poison_cache(inner: &Arc<SettingsInner>, ro: bool) {
        let worker = Arc::clone(inner);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let lock = if ro {
                &worker.ro_token_cache
            } else {
                &worker.token_cache
            };
            let _guard = lock.write().expect("write lock");
            tx.send(()).ok();
            // Panic while the guard is still held → the lock is poisoned.
            std::thread::sleep(Duration::from_millis(10));
            panic!("poison the token cache");
        });
        rx.recv().expect("lock acquired");
        let is_poisoned = || {
            if ro {
                inner.ro_token_cache.is_poisoned()
            } else {
                inner.token_cache.is_poisoned()
            }
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !is_poisoned() {
            assert!(Instant::now() < deadline, "lock never became poisoned");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn cache_read_guard_reads_what_cache_write_recorded() {
        // The two wrappers are two flavors of ONE lock: a record made
        // through the write-flavor helper (the `token_record` path) must
        // be visible through the read-flavor helper (the `token_is_fresh`
        // path) — no second, divergent cache.
        let cache = fresh_cache();
        cache.inner.token_record("tok", true);
        let guard = cache.inner.cache_read(&cache.inner.token_cache, "token");
        assert!(guard.is_fresh("tok"));
        assert!(cache.inner.token_is_fresh("tok"));
        assert!(!cache.inner.token_is_negative_fresh("tok"));
    }

    #[test]
    fn cache_write_guard_records_into_the_same_map() {
        // Direct write-flavor guard use records into the very map the
        // read-flavor accessors read from.
        let cache = fresh_cache();
        cache
            .inner
            .cache_write(&cache.inner.token_cache, "token")
            .record("bad", false);
        assert!(cache.inner.token_is_negative_fresh("bad"));
        assert!(!cache.inner.token_is_fresh("bad"));
    }

    #[test]
    fn the_two_caches_are_independent() {
        // The admin-token cache and the read-only-token cache are separate
        // maps behind separate locks: recording in one never surfaces in
        // the other.
        let cache = fresh_cache();
        cache.inner.token_record("tok", true);
        cache.inner.ro_token_record("tok", true);
        assert!(cache.inner.token_is_fresh("tok"));
        assert!(cache.inner.ro_token_is_fresh("tok"));
        cache.inner.token_invalidate_all();
        assert!(!cache.inner.token_is_fresh("tok"));
        assert!(
            cache.inner.ro_token_is_fresh("tok"),
            "ro cache untouched by admin invalidation"
        );
    }

    #[test]
    fn poisoned_token_cache_panics_with_the_token_name() {
        // LINT-3 grandfathered expect: a poisoned lock must panic with the
        // PER-CACHE message ("token …"), not a generic one — the `name`
        // argument is what makes the two caches distinguishable in a
        // backtrace.
        let cache = fresh_cache();
        poison_cache(&cache.inner, false);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cache.inner.token_is_fresh("x")
        }));
        let msg = res
            .err()
            .and_then(|payload| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            msg.contains("token cache rwlock poisoned"),
            "the panic message must name the cache, got: {msg}"
        );
    }

    #[test]
    fn poisoned_ro_cache_panics_with_the_read_only_name() {
        // The read-only flavor's message names "read-only token" — the
        // exact string the production call sites pass.
        let cache = fresh_cache();
        poison_cache(&cache.inner, true);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cache.inner.ro_token_is_fresh("x")
        }));
        let msg = res
            .err()
            .and_then(|payload| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            msg.contains("read-only token cache rwlock poisoned"),
            "the panic message must name the read-only cache, got: {msg}"
        );
    }

    #[test]
    fn unpoisoned_caches_do_not_panic() {
        // The happy path: healthy locks hand out guards without panicking
        // (guards the expect against over-eager poison detection).
        let cache = fresh_cache();
        cache.inner.token_record("a", true);
        cache.inner.ro_token_record("b", false);
        assert!(cache.inner.token_is_fresh("a"));
        assert!(cache.inner.ro_token_is_negative_fresh("b"));
    }
}
