//! Task & access audit log (`docs/ARCHITECTURE.md`) — the
//! **write side**: event shape, the single INSERT site, bounded retention.
//!
//! Events cover what an operator acts on (indexing / vector-index / download
//! transitions, admin mutations, settings changes, access failures, server
//! start/stop, and any request that **puts a stored credential on the wire**
//! — the Settings connection probes) and are surfaced in the UI's Activity
//! tab. Deliberately NOT an access log of every request: OWASP's Logging
//! Cheat Sheet warns a blind checklist becomes "alarm fog"; every call site
//! here records an event an operator would act on.
//!
//! Contract for every recorded event (see `migrations/020_audit_log.sql`
//! for the wire shape):
//! - `category` — coarse UI grouping: `system`, `task`, `zim`, `download`,
//!   `catalog`, `settings`, `collection`, `access`.
//! - `action` — dotted, stable identifier (`server.started`,
//!   `index.completed`, `settings.updated`, `access.denied`,
//!   `embedding.test`, `torrent.test`, `opds.test` for the Settings probes —
//!   the action string is stored verbatim, the category is a separate column).
//! - `actor` — `system` for background/lifecycle events, `admin` for a
//!   request that passed auth, `read-only` for a scoped token, `anonymous`
//!   for open-mode requests. Never any token material.
//! - `status` — `started` | `ok` | `error` | `cancelled` (plus `denied` /
//!   `denied-lockout` on the access path).
//! - `detail` — structured extras (counts, changed key *names*, reasons).
//!   Secret *values* are never placed here by design; call sites pass key
//!   names only, and reasons are sanitized (control chars stripped, clamped)
//!   so neither the DB rows, the mirrored `tracing` lines, nor the UI can be
//!   forged with embedded newlines (log-injection).
//!
//! Writes are **best-effort by construction** ([`record`]): the insert runs
//! on the background pool in a detached task and a failed write only logs —
//! logging must never break or slow the operation it describes, and must
//! never leak secret values on its error path.
//!
//! Growth is bounded (OWASP: logging must not deplete resources): every
//! `AUDIT_PRUNE_EVERY` successful inserts the writer deletes everything
//! older than the newest `AUDIT_MAX_ROWS` rows — inside `insert`, the
//! one write path, so *every* writer shape is covered (the three copies this
//! used to be written from pruned in only one of them).
//!
//! Layering: this module depends on nothing in the presentation layer,
//! because background workers write events as well as HTTP handlers. The
//! read side is [`crate::db::audit_log`] (SQL) behind
//! [`crate::serve::handlers::audit`] (`GET /audit`); boundary lints P2/P4
//! (`scripts/check-boundaries.sh`) keep it that way.

use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

use crate::db::raw;
use crate::db::Pool;
use crate::state::AppState;

pub use crate::util::sanitize;

/// Rows kept before the writer prunes (UI pages through the newest slice;
/// anything older was beyond any operator's lookback anyway).
pub const AUDIT_MAX_ROWS: i64 = 10_000;
/// Prune after this many inserts — a per-insert `DELETE` would double the
/// write cost of every event while pruning a table that changes once in a
/// thousand events.
const AUDIT_PRUNE_EVERY: u64 = 100;

/// Process-global count of inserts since the last prune (shared by every
/// task on this instance; concurrent instances each prune their own way,
/// which is fine for an idempotent `DELETE … WHERE id < max - N`).
///
/// Global rather than per-[`Pool`] because every writer shares one
/// `audit_log` table, so one counter is what bounds it — and the write API
/// is deliberately pool-based ([`record_on`]) with no state object to carry
/// it. It is a hint, not an exact counter: a restart loses it, and two
/// writers can cross the threshold at once. Both are harmless (see
/// `insert` for the reset arithmetic).
static INSERTS_SINCE_PRUNE: AtomicU64 = AtomicU64::new(0);

/// One event to record. Constructed via [`AuditEvent::new`] at system/task
/// sites or [`AuditEvent::from_request`] at request sites.
#[derive(Debug)]
pub struct AuditEvent {
    /// Event category — the filter vocabulary (`system`, `access`,
    /// `settings`, `zim`, `download`, `task`, `catalog`, `collection`).
    pub category: &'static str,
    /// Machine-readable dotted action name (`download.queued`).
    pub action: &'static str,
    /// Who performed it: an actor label (`admin`, `read-only`,
    /// `anonymous`) or `system` for background work.
    pub actor: String,
    /// Source IP when the event came from a request; `None` for system.
    pub addr: Option<String>,
    /// What was acted on (ZIM name, download id, key list, …).
    pub target: Option<String>,
    /// Outcome: `started` | `ok` | `error` | `cancelled`.
    pub status: &'static str,
    /// Structured extra context (never secrets, never full payloads).
    pub detail: Option<Value>,
}

impl AuditEvent {
    /// A `system`-actor event (background loops, lifecycle).
    pub fn new(
        category: &'static str,
        action: &'static str,
        target: Option<String>,
        status: &'static str,
        detail: Option<Value>,
    ) -> Self {
        Self {
            category,
            action,
            actor: "system".into(),
            addr: None,
            target: target.map(|t| sanitize(&t)),
            status,
            detail,
        }
    }

    /// A request-driven event: the actor label + client address come from
    /// the auth middleware's decision, carried in [`AuditMeta`].
    pub fn from_request(
        meta: &AuditMeta,
        category: &'static str,
        action: &'static str,
        target: Option<String>,
        status: &'static str,
        detail: Option<Value>,
    ) -> Self {
        Self {
            category,
            action,
            actor: meta.actor.clone(),
            addr: meta.addr.clone(),
            target: target.map(|t| sanitize(&t)),
            status,
            detail,
        }
    }
}

/// Handler-side audit context: the actor label decided by the auth
/// middleware plus the client address (same resolution the lockout uses,
/// i.e. XFF-aware behind trusted proxies).
///
/// The struct is core event data, so it lives here — the audit write path
/// must not depend on the presentation layer. The `FromRequestParts` impl
/// that fills it from a live request lives with the middleware that decided
/// the label ([`crate::serve::middleware`], which re-exports this type).
/// Infallible: an absent extension (a router under test without the
/// middleware, or the health bypass) reads as `anonymous`, and a missing
/// `ConnectInfo` (oneshot router tests) reads as no address — the event is
/// still recorded.
#[derive(Clone, Debug)]
pub struct AuditMeta {
    /// Actor label (`admin` / `read-only` / `anonymous`) decided by the
    /// auth middleware.
    pub actor: String,
    /// Client IP when known — the address the auth middleware keyed its
    /// decision on (`ClientIp`, so XFF-resolved behind a trusted proxy),
    /// falling back to the socket peer. `None` for oneshot router tests.
    pub addr: Option<String>,
}

impl AuditMeta {
    /// A meta for handler calls made **outside** an HTTP request
    /// (integration tests, tooling): no middleware ran, so the action is
    /// attributed to a named synthetic actor with no peer address.
    pub fn synthetic(actor: &str) -> Self {
        Self {
            // Same sanitizer as `target`: a synthetic actor name reaches the
            // row and the mirrored log line, so it must not carry a newline.
            actor: sanitize(actor),
            addr: None,
        }
    }
}

/// Mirror one event to `tracing` (decision D: the log is the source of
/// truth, the DB is the UI's query surface; both keep the same vocabulary).
///
/// One function for every write path on purpose: the three INSERT sites used
/// to carry three copies of this call, and two of them had quietly dropped
/// `addr`/`target`/`detail` — so a background `index.*` event was
/// ungreppable by target while a settings event was not.
fn mirror(ev: &AuditEvent) {
    let detail_compact = ev
        .detail
        .as_ref()
        .map(|d| d.to_string())
        .unwrap_or_default();
    tracing::info!(
        target: "audit",
        category = ev.category,
        action = ev.action,
        actor = %ev.actor,
        addr = ev.addr.as_deref().unwrap_or("-"),
        target = ev.target.as_deref().unwrap_or("-"),
        status = ev.status,
        "audit: {} {} ({}{})",
        ev.category,
        ev.action,
        ev.status,
        if detail_compact.is_empty() {
            String::new()
        } else {
            format!(" {detail_compact}")
        }
    );
}

/// The one `INSERT INTO audit_log` in the crate, and the one place the
/// retention prune runs.
///
/// Best-effort: a failure (including a dead pool) is logged, never
/// propagated — audit must not take down the action it records. The DB is
/// the same database the operation just used, so "the write could not
/// happen" almost always means "nothing else worked either" — and the log
/// line is the signal.
async fn insert(pool: &Pool, ev: AuditEvent) {
    let res = raw::execute(
        pool,
        "INSERT INTO audit_log (category, action, actor, addr, target, status, detail) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        |q| {
            q.bind(ev.category)
                .bind(ev.action)
                .bind(ev.actor)
                .bind(ev.addr)
                .bind(ev.target)
                .bind(ev.status)
                .bind(ev.detail)
        },
    )
    .await;

    if let Err(e) = res {
        tracing::warn!("audit write failed ({}/{}): {e}", ev.category, ev.action);
        return;
    }

    // Every AUDIT_PRUNE_EVERY successful inserts, drop the rows older than
    // the newest AUDIT_MAX_ROWS.
    //
    // `fetch_add` hands back the count *before* this write; on reaching the
    // threshold we subtract the window instead of `store(0)`, so an increment
    // landing between the two operations is not silently lost (a `store`
    // would stretch the interval), and `saturating_sub` keeps two writers
    // crossing the threshold together from wrapping the counter.
    if INSERTS_SINCE_PRUNE.fetch_add(1, Ordering::Relaxed) + 1 >= AUDIT_PRUNE_EVERY {
        let _ = INSERTS_SINCE_PRUNE.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            Some(n.saturating_sub(AUDIT_PRUNE_EVERY))
        });
        let res = raw::execute(
            pool,
            "DELETE FROM audit_log \
             WHERE id < (SELECT COALESCE(MAX(id), 0) - $1 FROM audit_log)",
            |q| q.bind(AUDIT_MAX_ROWS),
        )
        .await;
        if let Err(e) = res {
            tracing::warn!("audit prune failed: {e}");
        }
    }
}

/// Record an event: mirror it to `tracing` and persist it best-effort on the
/// background pool. Never blocks the caller beyond the spawn, never fails
/// the caller.
pub fn record(state: &AppState, ev: AuditEvent) {
    mirror(&ev);
    let pool = state.db_bg.clone();
    // Detached: a slow/failed audit write must never delay or fail the
    // operation it describes (OWASP: logging failures must not break the
    // application).
    tokio::spawn(async move {
        insert(&pool, ev).await;
    });
}

/// Awaited variant of [`record`]: the same insert, but the caller waits for
/// it. ONLY for the last event of the process (`server.stopped`) — a
/// detached spawn would race the process exit and drop the row.
pub async fn record_now(pool: &Pool, ev: AuditEvent) {
    mirror(&ev);
    insert(pool, ev).await;
}

/// Record an event without a live `AppState` (the pre-router startup window
/// and the shutdown tail, or a worker holding only a pool): the same
/// mirror-then-detached-insert semantics as [`record`].
pub fn record_on(pool: Pool, ev: AuditEvent) {
    mirror(&ev);
    tokio::spawn(async move {
        insert(&pool, ev).await;
    });
}

/// Record a `system`-actor event from an `AppState` (the common background
/// /lifecycle call shape). Best-effort; never fails the caller.
pub fn system(
    state: &AppState,
    category: &'static str,
    action: &'static str,
    target: Option<String>,
    status: &'static str,
    detail: Option<Value>,
) {
    record(
        state,
        AuditEvent::new(category, action, target, status, detail),
    );
}

/// Record a request-driven event from an `AppState`, the actor/address
/// coming from the handler's [`AuditMeta`].
pub fn request(
    state: &AppState,
    meta: &AuditMeta,
    category: &'static str,
    action: &'static str,
    target: Option<String>,
    status: &'static str,
    detail: Option<Value>,
) {
    record(
        state,
        AuditEvent::from_request(meta, category, action, target, status, detail),
    );
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn audit_shape_table() {
        let ev = AuditEvent::new(
            "task",
            "index.started",
            Some("wiki_en".into()),
            "started",
            Some(json!({"x": 1})),
        );
        assert_eq!(ev.category, "task");
        assert_eq!(ev.actor, "system");
        assert_eq!(ev.status, "started");
        assert_eq!(ev.target.as_deref(), Some("wiki_en"));
    }

    /// `target` is the free-text field that reaches the row from an
    /// arbitrary source (a client-supplied name, a reason string), so both
    /// constructors sanitize it: a newline there would forge a mirrored log
    /// line and a UI row.
    #[test]
    fn target_is_sanitized_by_both_constructors() {
        let ev = AuditEvent::new("task", "x", Some("a\nb\u{0}c".into()), "ok", None);
        assert_eq!(ev.target.as_deref(), Some("abc"));
        let meta = AuditMeta::synthetic("operator\nFORGED");
        assert_eq!(meta.actor, "operatorFORGED", "synthetic actors too");
        let ev = AuditEvent::from_request(&meta, "access", "x", Some("t\rx".into()), "ok", None);
        assert_eq!(ev.actor, "operatorFORGED");
        assert_eq!(ev.target.as_deref(), Some("tx"));
    }

    #[test]
    fn synthetic_meta_has_no_address() {
        let meta = AuditMeta::synthetic("system");
        assert_eq!(meta.actor, "system");
        assert_eq!(meta.addr, None);
    }
}
