//! In-process indexing trigger — `POST /index`.
//!
//! Why this exists: the CLI `zimservice index` command REFUSES to run while
//! a `serve` process holds the instance advisory lock (the single-instance
//! invariant, and vice versa — `serve` refuses to start while the CLI holds
//! it), so a serve-host has no way to index manually placed ZIM files
//! without stopping the server. The only auto-indexing path before this was
//! ZIMs queued through `POST /downloads`. This endpoint is the missing
//! in-process trigger: it spawns the same pipeline the CLI runs
//! (`crate::zim::index::index_zims`) on the capped background pool
//! (`AppState::db_bg`) and returns immediately.
//!
//! Response contract: the request is accepted immediately and the work
//! runs in spawned task(s) on the capped background pool (`db_bg`). The
//! response's `started` field reports whether the request actually spawned
//! new work (`true`) or was accepted as a no-op because every requested
//! target was already in flight (`false`) — a 200 with `started: false` is
//! an accepted no-op, not a failure (a non-2xx status is the failure
//! signal). Progress is read from `index_status` / `index_progress` on
//! `GET /list` — there is no `GET /index` status endpoint.
//!
//! Idempotency: the pipeline's skip-if-unchanged gate plus its per-ZIM
//! `pg_try_advisory_lock` make repeated triggers safe — already-indexed,
//! unchanged ZIMs are near-instant no-ops, and a run that cannot acquire
//! another run's per-ZIM lock skips cleanly.
//!
//! In-flight guard (2026-12, F1): a module-level
//! `static IN_FLIGHT: std::sync::LazyLock<std::sync::Mutex<HashMap<String, u32>>>`
//! records the names
//! with a run currently in flight (reference-counted — see the
//! `IN_FLIGHT` static),
//! plus the `BULK_SENTINEL` entry
//! (`"*"`) while a bulk run is in flight (a bulk run covers every name).
//! A targeted request's names that are already covered are dropped from
//! the spawn set; when nothing remains — or when a bulk request arrives
//! while the sentinel is set — the request is a 200 `started: false`
//! no-op and nothing is spawned. The guard is **in-process only** (this is
//! a single-instance service); cross-process overlap is already covered by
//! `index_zims`' per-ZIM `pg_try_advisory_lock`. The mutex is never held
//! across an await: the handler snapshots it, decides, then increments at
//! spawn time; each spawned task holds an RAII token (`InFlightGuard`) whose
//! `Drop` decrements the count (removing the entry at zero) — so a panic
//! anywhere in the task body still releases its share (2026-12 review
//! High 3).
//!
//! Post-run memory refresh (2026-12, F1): after each spawned run
//! completes, the task calls
//! [`ZimManager::refresh_from_db`](crate::zim::ZimManager::refresh_from_db)
//! with the DB-authoritative fields for the run's name(s). The pipeline
//! writes status/progress to Postgres only, and a pure index run changes
//! no files, so `resync`'s (mtime, size) early-out would never fire to
//! pick the change up — without this refresh `/list` would keep reporting
//! `pending` forever and the pipeline's ready-skip gate (which reads the
//! in-memory `index_status`) would re-run the full work on every repeated
//! trigger.
//!
//! No `GET /index`: per-ZIM progress already flows through
//! `index_status` / `index_progress` on `GET /list`.

use axum::{extract::State, response::Json};
use serde::Deserialize;
use utoipa::ToSchema;

use crate::error::{Error, Result};
use crate::serve::openapi::ErrorResponse;
use crate::state::AppState;

/// Maximum names accepted by a targeted `POST /index` run. Bigger batches
/// should use the bulk form (no body).
pub(crate) const MAX_TARGET_NAMES: usize = 50;

/// Optional `POST /index` request body.
///
/// `names: null` / omitted = the bulk form (index every ZIM in the library).
#[derive(Debug, Deserialize, ToSchema)]
pub struct IndexRequest {
    /// ZIM names to index (the filename stem without `.zim`).
    /// `null` / omitted = index all ZIMs.
    #[schema(value_type = Option<Vec<String>>)]
    #[serde(default)]
    pub names: Option<Vec<String>>,
}

/// The run form the `POST /index` response's `targets` field refers to:
/// the bulk form or the targeted form. Serialized to the wire format the
/// web UI consumes — byte-identical to the previous free-form
/// `serde_json::Value` shape (`"all"` / an array of names) — so this is a
/// type-level change only, not a wire change.
#[derive(Debug, Clone)]
pub enum IndexTargets {
    /// The bulk form (no body / `names: null`): every ZIM in the library.
    All,
    /// The targeted form: the requested ZIM names, echoed verbatim
    /// (including names dropped as already in flight).
    Names(Vec<String>),
}

impl serde::Serialize for IndexTargets {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            IndexTargets::All => serializer.serialize_str("all"),
            IndexTargets::Names(names) => names.serialize(serializer),
        }
    }
}

/// The OpenAPI schema for [`IndexTargets`] — a oneOf of the bulk-form
/// string (with `"all"` as example) and the targeted-form string array.
/// The typed replacement for the previous free-form `serde_json::Value`
/// field (which documented nothing in the generated spec).
impl utoipa::PartialSchema for IndexTargets {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        let all = utoipa::openapi::ObjectBuilder::new()
            .schema_type(utoipa::openapi::schema::SchemaType::Type(
                utoipa::openapi::Type::String,
            ))
            .examples([serde_json::Value::String("all".into())])
            .build();
        let names = utoipa::openapi::schema::ArrayBuilder::new()
            .items(utoipa::openapi::Object::with_type(
                utoipa::openapi::Type::String,
            ))
            .build();
        utoipa::openapi::schema::OneOfBuilder::new()
            .item(all)
            .item(names)
            .into()
    }
}

impl utoipa::ToSchema for IndexTargets {
    fn name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("IndexTargets")
    }
}

/// `POST /index` response: whether new work was spawned; the indexing
/// itself runs in the background (progress via `GET /list`).
#[derive(Debug, serde::Serialize, ToSchema)]
pub struct IndexStartedResponse {
    /// `true` when at least one run was newly spawned by this request;
    /// `false` when every requested target was already in flight and
    /// nothing was spawned (a running bulk covers all names). A 200 with
    /// `started: false` is an accepted no-op — a non-2xx status is the
    /// failure signal.
    pub started: bool,
    /// The run form this response reports: `"all"` for the bulk form, or
    /// the targeted names as requested (echoed verbatim, including names
    /// dropped as already in flight). See [`IndexTargets`] for the
    /// serialization contract.
    pub targets: IndexTargets,
}

// ── In-flight guard (2026-12, F1) ────────────────────────────────────────

/// Sentinel key inside [`IN_FLIGHT`] for a bulk run: a bulk run covers
/// every name, so one entry stands for "everything is in flight".
pub(crate) const BULK_SENTINEL: &str = "*";

/// Names with a `POST /index` run currently in flight, plus
/// [`BULK_SENTINEL`] while a bulk run is in flight. **Reference-counted**
/// (2026-12 themed review, Bugs F1): the value is the number of runs
/// currently covering that name, and the entry stays in the map until the
/// LAST covering run ends. Two concurrent same-name requests both pass
/// the pre-spawn "already in flight?" check (it runs before either
/// inserts), so both spawn; with a plain `HashSet` the first task's `Drop`
/// removed the entry while the second run was still in flight, letting a
/// third request double-start the name. `std::sync::Mutex` (never held
/// across an await — see the module docs); `LazyLock` because
/// `HashMap::new` is not `const` (the `EMBED_FAILS` idiom).
///
/// Deliberate deviation from the "all shared state via `AppState`"
/// convention (2026-12 review, Architecture m3): it is endpoint-scoped
/// process bookkeeping for `POST /index` dedup, kept out of `AppState` so
/// the handler test seams (`in_flight_preseed` / `in_flight_reset`) can
/// drive it without constructing a state, and no handler outside this
/// module reads it.
static IN_FLIGHT: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// Whether `name` is already covered by an in-flight run: an explicit
/// entry for that name, or the bulk sentinel (a running bulk covers all
/// names).
pub(crate) fn name_in_flight(guarded: &std::collections::HashSet<String>, name: &str) -> bool {
    guarded.contains(BULK_SENTINEL) || guarded.contains(name)
}

/// Pure decision core for a targeted `POST /index`: the requested names
/// minus the ones already covered by an in-flight run
/// ([`name_in_flight`]), request order preserved. (A duplicated name in
/// the request keeps one task per occurrence, as before the guard — the
/// per-ZIM advisory lock makes concurrent same-name runs no-ops.)
pub(crate) fn filter_spawnable(
    guarded: &std::collections::HashSet<String>,
    names: &[String],
) -> Vec<String> {
    names
        .iter()
        .filter(|n| !name_in_flight(guarded, n))
        .cloned()
        .collect()
}

/// Snapshot of the guard (the `std::sync::Mutex` is never held across an
/// await — see the module docs). Every key has a count ≥ 1 by invariant,
/// so the snapshot is just the key set.
// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
#[allow(clippy::expect_used)]
fn guard_snapshot() -> std::collections::HashSet<String> {
    IN_FLIGHT
        .lock()
        .expect("in-flight index guard lock poisoned")
        .keys()
        .cloned()
        .collect()
}

// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
#[allow(clippy::expect_used)]
fn guard_insert(name: &str) {
    let mut g = IN_FLIGHT
        .lock()
        .expect("in-flight index guard lock poisoned");
    *g.entry(name.to_string()).or_insert(0) += 1;
}

// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
#[allow(clippy::expect_used)]
fn guard_remove(name: &str) {
    let mut g = IN_FLIGHT
        .lock()
        .expect("in-flight index guard lock poisoned");
    if let Some(count) = g.get_mut(name) {
        // One token drops exactly once per `insert` (RAII, no `Clone` on
        // the token), so underflow cannot happen — `saturating_sub` is
        // defensive and keeps "covered until the last run ends" true even
        // if it ever did.
        *count = count.saturating_sub(1);
        if *count == 0 {
            g.remove(name);
        }
    }
}

/// RAII entry for [`IN_FLIGHT`] (2026-12 review High 3): created when the
/// handler increments the name at spawn time, the token moves into the
/// spawned task, and `Drop` decrements the reference count (removing the
/// entry at zero — see [`IN_FLIGHT`]) — so a panic anywhere in the task
/// body (e.g. the poisoned-lock `expect` in `refresh_from_db`) still
/// releases this run's share on unwind. The previous contract —
/// `guard_remove` as the task's last statement — leaked the entry
/// forever on a mid-task panic (a leaked `BULK_SENTINEL` makes every
/// future `POST /index` a no-op until process restart); the pre-refcount
/// `HashSet` form had the mirror-image bug where the FIRST of two
/// concurrent same-name drops released the entry while the second run was
/// still in flight (2026-12 themed review, Bugs F1).
///
/// Note: a panic inside `Drop` (poisoned mutex — the same grandfathered
/// LINT-3 `expect` idiom as `guard_remove`) aborts, same risk profile as
/// today's end-of-task `guard_remove`.
struct InFlightGuard(String);

impl InFlightGuard {
    /// Insert `name` into [`IN_FLIGHT`] and return the release token.
    /// The token must be moved into the spawned task; if the task is
    /// dropped before it runs, the token drops with it — the run never
    /// happened, so the entry must not outlive it.
    fn insert(name: impl Into<String>) -> Self {
        let name: String = name.into();
        guard_insert(&name);
        Self(name)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        guard_remove(&self.0);
    }
}

/// Serializes every test that touches the process-global [`IN_FLIGHT`] guard.
///
/// `IN_FLIGHT` is one process-wide static and `cargo test` runs tests in
/// parallel threads, so guard state written by one test used to be able to
/// land in the middle of another test's request. That is what made
/// [`in_flight_guard_refcounts_same_name`] fail only on a loaded machine: a
/// `POST /index` test's `in_flight_reset()` (these seams clear the WHOLE map)
/// dropped the name the refcount test had just covered, and its
/// `guard_snapshot` came back empty. Holding a lock for the whole test —
/// rather than resetting at the start — is what makes the two suites able to
/// run concurrently.
///
/// The seams below refuse to run while the lock is unheld, so this is a
/// mechanical rule, not a comment to remember.
#[cfg(test)]
pub(crate) static IN_FLIGHT_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Take [`IN_FLIGHT_TEST_LOCK`] and start from a clean guard. Keep the
/// returned guard alive for the whole test:
/// `let _g = in_flight_locked().await;`.
///
/// The lock is taken FIRST and the reset happens under it — resetting before
/// acquiring would race a still-running task spawned by the previous holder
/// (its `InFlightGuard::drop` removes its own entry whenever its run fails).
#[cfg(test)]
pub(crate) async fn in_flight_locked() -> tokio::sync::MutexGuard<'static, ()> {
    let g = IN_FLIGHT_TEST_LOCK.lock().await;
    in_flight_reset();
    g
}

/// Test seam: force the guard to exactly `names` so a request can be put
/// into the "already in flight" state deterministically (pass
/// [`BULK_SENTINEL`] to simulate a running bulk). Preseeded entries get a
/// reference count of 1 — the "one run in flight" state.
///
/// Panics unless [`IN_FLIGHT_TEST_LOCK`] is held (see there).
#[cfg(test)]
// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
#[allow(clippy::expect_used)]
pub(crate) fn in_flight_preseed(names: &[&str]) {
    assert_in_flight_locked("preseed");
    let mut g = IN_FLIGHT
        .lock()
        .expect("in-flight index guard lock poisoned");
    g.clear();
    for n in names {
        g.insert(n.to_string(), 1);
    }
}

/// Test seam: clear the in-flight guard (tests start from a known state).
///
/// Clears EVERY name, which is exactly why it needs the lock: another test's
/// in-flight name must not be wiped out from under it.
/// Panics unless [`IN_FLIGHT_TEST_LOCK`] is held (see there).
#[cfg(test)]
// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
#[allow(clippy::expect_used)]
pub(crate) fn in_flight_reset() {
    assert_in_flight_locked("reset");
    IN_FLIGHT
        .lock()
        .expect("in-flight index guard lock poisoned")
        .clear();
}

/// The guard for [`IN_FLIGHT_TEST_LOCK`]: `try_lock().is_err()` proves
/// *someone* holds it, which is all the seams can check (each test acquires
/// before it touches the map, so a holder is by construction the test in
/// progress).
#[cfg(test)]
fn assert_in_flight_locked(what: &str) {
    assert!(
        IN_FLIGHT_TEST_LOCK.try_lock().is_err(),
        "IN_FLIGHT is process-global: {what} must run while in_flight_locked() is held, \
         otherwise a concurrent test's guard state is clobbered"
    );
}

// ── Handler ──────────────────────────────────────────────────────────────

/// `POST /index` — start indexing in-process (see the module docs for why
/// this endpoint exists).
///
/// - No body at all, `{}`, or `{"names": null}` → bulk: ONE background task
///   running `index_zims(..., None)` (the CLI `index --all` semantics) —
///   UNLESS a bulk run is already in flight, in which case the request is
///   a 200 `started: false` no-op (nothing is spawned).
/// - `{"names": ["a", "b"]}` → targeted: at most `MAX_TARGET_NAMES`
///   (50) names, each must exist in the live library (404 naming the first
///   missing one, mirroring `index_zims`' own convention). Names already in
///   flight (an explicit run for that name, or a running bulk — which
///   covers every name) are dropped; the remainder is spawned one task per
///   name. `started` is `true` only when at least one task was actually
///   spawned.
/// - `targets` echoes the request form (`"all"` for the bulk form, the
///   requested names array for the targeted form) — including names that
///   were dropped as already in flight.
/// - A non-empty malformed body is a 400 — it is NEVER demoted to the bulk
///   form (a typo'd targeted request must not silently index the whole
///   library).
#[utoipa::path(
    post,
    path = "/index",
    request_body = IndexRequest,
    responses(
        (status = 200, description = "Accepted. `started: true` when at least \
         one run was newly spawned; `started: false` when every requested \
         target was already in flight (a running bulk covers all names) and \
         nothing was spawned — progress via GET /list either way", body = IndexStartedResponse),
        (status = 400, description = "Malformed JSON body, or more than 50 \
         targeted names (use the bulk form for the full library)", body = ErrorResponse),
        (status = 404, description = "One of the requested ZIM names does not \
         exist in the library", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn start_indexing(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    body: axum::body::Bytes,
) -> Result<Json<IndexStartedResponse>> {
    // The guard's mutex is never held across an await: snapshot first, then
    // decide, then insert at spawn time (see the module docs).
    let guarded = guard_snapshot();

    // No body at all = the bulk form (the CLI `index --all` spelling).
    if body.is_empty() {
        return bulk_response(&state, &meta, &guarded);
    }

    // Parse strictly: a malformed body is a 400, never a silent bulk run.
    let req: IndexRequest = serde_json::from_slice(&body)
        .map_err(|_| Error::InvalidInput("invalid JSON body".into()))?;

    match req.names {
        // `null` / omitted = bulk.
        None => bulk_response(&state, &meta, &guarded),
        Some(names) if names.is_empty() => Err(Error::InvalidInput(
            "names is empty — use the bulk form (no body) to index all ZIMs".into(),
        )),
        Some(names) => {
            if names.len() > MAX_TARGET_NAMES {
                return Err(Error::InvalidInput(format!(
                    "too many names ({n}): max is {MAX_TARGET_NAMES} — \
                     use the bulk form (no body) for the full library",
                    n = names.len()
                )));
            }
            // Validate every name against the live library BEFORE spawning
            // anything (mirrors `index_zims`' own NotFound convention).
            let known = state.zims.list_names();
            for name in &names {
                if !known.iter().any(|k| k == name) {
                    return Err(Error::NotFound(format!("ZIM '{name}' not found")));
                }
            }
            // Drop the names a run already covers (an explicit run for that
            // name, or a running bulk — which covers every name); spawn one
            // task per remaining name, all sharing ONE request-wide WP5.4
            // bundle (2026-12 review High 2 — see below).
            let spawnable = filter_spawnable(&guarded, &names);
            if spawnable.is_empty() {
                tracing::info!(
                    "POST /index: all {} requested name(s) already in flight — not spawning",
                    names.len()
                );
                return Ok(Json(IndexStartedResponse {
                    started: false,
                    targets: IndexTargets::Names(names),
                }));
            }
            // One shared WP5.4 bundle for the whole request (2026-12 review
            // High 2): a 50-name request must not drive 50 full-width rayon
            // pools / unbounded concurrent runs — the request-wide semaphore
            // bounds it to MAX_PARALLEL_ZIMS concurrent runs sharing one
            // sized pool, exactly like a bulk run.
            let concurrency = crate::zim::index::IndexConcurrency::new();
            let database_url = state.database_url.clone();
            for name in spawnable.clone() {
                let guard = InFlightGuard::insert(&name);
                let zims = state.zims.clone();
                let db_bg = state.db_bg.clone();
                let concurrency = concurrency.clone();
                let database_url = database_url.clone();
                tokio::spawn(async move {
                    let _guard = guard; // High 3: entry released on drop (panic-safe)
                    if let Err(e) = crate::zim::index::index_zims(
                        &zims,
                        &db_bg,
                        Some(&name),
                        &database_url,
                        Some(&concurrency),
                    )
                    .await
                    {
                        tracing::error!("POST /index run for '{name}' failed: {e}");
                    }
                    // F1: refresh the in-memory library from the
                    // DB-authoritative fields AFTER the run — success or
                    // error (the error path wrote `index_status = 'error'`
                    // to the DB via `mark_index_error` and that must be
                    // visible to `/list` too; see the module docs for why
                    // the memory would otherwise stay stale).
                    let refresh_names = vec![name.clone()];
                    if let Err(e) = zims.refresh_from_db(&db_bg, &refresh_names).await {
                        tracing::warn!("POST /index: refresh_from_db for '{name}' failed: {e}");
                    }
                });
            }
            tracing::info!(
                "POST /index: targeted run started for {} of {} requested name(s)",
                spawnable.len(),
                names.len()
            );
            crate::audit::request(
                &state,
                &meta,
                "task",
                "task.index-requested",
                Some(spawnable.join(", ")),
                "started",
                Some(serde_json::json!({ "requested": names.len() })),
            );
            Ok(Json(IndexStartedResponse {
                started: true,
                targets: IndexTargets::Names(names),
            }))
        }
    }
}

/// The bulk-form response: spawn one all-ZIMs task unless a bulk run is
/// already in flight (then a 200 `started: false` no-op — nothing spawns).
fn bulk_response(
    state: &AppState,
    meta: &crate::serve::middleware::AuditMeta,
    guarded: &std::collections::HashSet<String>,
) -> Result<Json<IndexStartedResponse>> {
    if guarded.contains(BULK_SENTINEL) {
        tracing::info!("POST /index: bulk run already in flight — not spawning");
        return Ok(Json(IndexStartedResponse {
            started: false,
            targets: IndexTargets::All,
        }));
    }
    // Capture the library's names AT SPAWN TIME: the post-run refresh
    // covers exactly the ZIMs that existed when the run started.
    let names_at_spawn = state.zims.list_names();
    let count_at_spawn = names_at_spawn.len();
    spawn_bulk_index(state, names_at_spawn);
    tracing::info!("POST /index: bulk run started ({count_at_spawn} ZIMs at spawn time)");
    crate::audit::request(
        state,
        meta,
        "task",
        "task.index-requested",
        Some("all".into()),
        "started",
        Some(serde_json::json!({ "zims": count_at_spawn })),
    );
    Ok(Json(IndexStartedResponse {
        started: true,
        targets: IndexTargets::All,
    }))
}

/// Spawn the bulk (all-ZIMs) indexing task on the capped background pool.
/// After `index_zims` returns (success or error) the in-memory library is
/// refreshed from the DB-authoritative fields for the names captured at
/// spawn time (F1 — see the module docs). The guard's sentinel is held by
/// an RAII token the task owns, so it is released on `Drop` even when the
/// task panics mid-body (2026-12 review High 3).
fn spawn_bulk_index(state: &AppState, names_at_spawn: Vec<String>) {
    let zims = state.zims.clone();
    let db_bg = state.db_bg.clone();
    let database_url = state.database_url.clone();
    let guard = InFlightGuard::insert(BULK_SENTINEL);
    tokio::spawn(async move {
        let _guard = guard; // High 3: sentinel released on drop (panic-safe)
        if let Err(e) =
            crate::zim::index::index_zims(&zims, &db_bg, None, &database_url, None).await
        {
            tracing::error!("POST /index bulk run failed: {e}");
        }
        // F1: refresh AFTER the await, regardless of Result (see the
        // targeted task for why). `names_at_spawn` may be empty (an empty
        // library at spawn time) — `refresh_from_db` is a no-op then.
        if let Err(e) = zims.refresh_from_db(&db_bg, &names_at_spawn).await {
            tracing::warn!("POST /index: bulk refresh_from_db failed: {e}");
        }
    });
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    /// Pins the generated OpenAPI spec's typed `targets` contract (the
    /// typed-index item of the 2026-12 cleanup wave): the named
    /// `IndexTargets` component must be a oneOf of the bulk-form string
    /// (example `"all"`) and the targeted-form string array, and
    /// `IndexStartedResponse.targets` must `$ref` it. A future change
    /// that reverts `targets` to free-form `serde_json::Value` (which
    /// documented nothing in the spec) fails this test.
    #[test]
    fn openapi_spec_pins_typed_index_targets() {
        use utoipa::openapi::schema::Schema;
        use utoipa::openapi::RefOr;
        use utoipa::OpenApi;
        let doc = crate::serve::openapi::ApiDoc::openapi();
        let schemas = &doc.components.as_ref().expect("components present").schemas;
        // The named `IndexTargets` component: oneOf(string, string[]).
        let one_of = match schemas
            .get("IndexTargets")
            .expect("IndexTargets component registered")
        {
            RefOr::T(Schema::OneOf(o)) => o,
            other => panic!(
                "IndexTargets should be a oneOf object schema, got: {}",
                serde_json::to_string(other).unwrap_or_default()
            ),
        };
        assert_eq!(one_of.items.len(), 2, "oneOf of exactly the two forms");
        match &one_of.items[0] {
            RefOr::T(Schema::Object(obj)) => {
                let st = serde_json::to_value(&obj.schema_type).expect("serializes");
                assert_eq!(st.as_str(), Some("string"), "bulk form is a string");
            }
            other => panic!(
                "first oneOf arm should be a string object: {}",
                serde_json::to_string(other).unwrap_or_default()
            ),
        }
        match &one_of.items[1] {
            RefOr::T(Schema::Array(arr)) => {
                let items_json = serde_json::to_value(&arr.items).expect("serializes");
                assert_eq!(
                    items_json.get("type").and_then(|v| v.as_str()),
                    Some("string"),
                    "array items are strings"
                );
            }
            other => panic!(
                "second oneOf arm should be an array schema: {}",
                serde_json::to_string(other).unwrap_or_default()
            ),
        }
        // `IndexStartedResponse.targets` references the named component.
        let resp = match schemas
            .get("IndexStartedResponse")
            .expect("IndexStartedResponse component registered")
        {
            RefOr::T(Schema::Object(obj)) => obj,
            other => panic!(
                "IndexStartedResponse should be an object schema: {}",
                serde_json::to_string(other).unwrap_or_default()
            ),
        };
        match resp.properties.get("targets") {
            Some(RefOr::Ref(r)) => assert_eq!(
                r.ref_location, "#/components/schemas/IndexTargets",
                "targets must $ref the typed IndexTargets component"
            ),
            other => {
                let shown = other
                    .map(|o| serde_json::to_string(o).unwrap_or_default())
                    .unwrap_or_else(|| "<property missing>".into());
                panic!(
                    "targets should be a $ref to IndexTargets (a free-form Value field \
                     would not be), got: {shown}"
                )
            }
        }
    }

    /// Wire-format confirmation (2026-12 cleanup wave): `IndexTargets`
    /// serializes byte-identically to the previous free-form
    /// `serde_json::Value` shapes the web UI consumes — the string
    /// `"all"` for the bulk form, a JSON array of names for the targeted
    /// form.
    #[test]
    fn index_targets_wire_format_matches_previous_value_shape() {
        assert_eq!(
            serde_json::to_string(&IndexTargets::All).unwrap(),
            "\"all\""
        );
        let names = IndexTargets::Names(vec!["a".into(), "b".into()]);
        assert_eq!(serde_json::to_string(&names).unwrap(), "[\"a\",\"b\"]");
    }

    #[test]
    fn bulk_sentinel_covers_every_name() {
        let guarded: HashSet<String> = HashSet::from([BULK_SENTINEL.to_string()]);
        assert!(name_in_flight(&guarded, "anything-at-all"));
        assert!(name_in_flight(&guarded, BULK_SENTINEL));
    }

    #[test]
    fn explicit_entry_covers_its_name_only() {
        let guarded: HashSet<String> = HashSet::from(["a".to_string()]);
        assert!(name_in_flight(&guarded, "a"));
        assert!(!name_in_flight(&guarded, "b"));
        assert!(!name_in_flight(&guarded, BULK_SENTINEL));
    }

    #[test]
    fn filter_spawnable_drops_in_flight_names_preserving_order() {
        let guarded: HashSet<String> = HashSet::from(["a".to_string(), "c".to_string()]);
        let names: Vec<String> = ["a", "b", "c", "d"].iter().map(|s| s.to_string()).collect();
        assert_eq!(
            filter_spawnable(&guarded, &names),
            vec!["b".to_string(), "d".to_string()]
        );
    }

    #[test]
    fn filter_spawnable_drops_all_names_under_bulk_sentinel() {
        let guarded: HashSet<String> = HashSet::from([BULK_SENTINEL.to_string()]);
        let names: Vec<String> = vec!["a".to_string(), "b".to_string()];
        assert!(filter_spawnable(&guarded, &names).is_empty());
    }

    #[test]
    fn filter_spawnable_empty_request_is_empty() {
        let guarded: HashSet<String> = HashSet::new();
        assert!(filter_spawnable(&guarded, &[]).is_empty());
    }

    /// Reference-count contract (2026-12 themed review, Bugs F1): two
    /// same-name tokens keep the name covered until BOTH drop — the first
    /// drop must not release the entry while the second run is still in
    /// flight (the old `HashSet` removed it on the first `Drop`).
    #[tokio::test]
    async fn in_flight_guard_refcounts_same_name() {
        // The lock is what makes this test deterministic: the `POST /index`
        // tests in handlers_test reset the SAME process-global map, and an
        // unserialized reset could land between our insert and our snapshot
        // (it did — this failed only on a loaded machine, where the guard
        // came back empty and the second token looked uncovered).
        let _guard = in_flight_locked().await;
        let g1 = InFlightGuard::insert("demo");
        let g2 = InFlightGuard::insert("demo");
        drop(g1);
        assert!(
            name_in_flight(&guard_snapshot(), "demo"),
            "the second token must keep the name covered after the first drops"
        );
        drop(g2);
        assert!(
            !name_in_flight(&guard_snapshot(), "demo"),
            "the last token's drop must release the entry"
        );
    }

    /// Defensive path: releasing a name with no entry (impossible through
    /// the `insert`/`Drop` pairing — one token drops exactly once per
    /// increment) must neither panic nor disturb other entries.
    #[tokio::test]
    async fn in_flight_guard_remove_unknown_name_is_noop() {
        let _guard = in_flight_locked().await;
        let g = InFlightGuard::insert("known");
        guard_remove("unknown");
        drop(g);
        assert!(!name_in_flight(&guard_snapshot(), "known"));
        assert!(!name_in_flight(&guard_snapshot(), "unknown"));
    }

    /// The serialization is only as good as its enforcement: a seam used
    /// while no test holds [`IN_FLIGHT_TEST_LOCK`] must panic. Without this,
    /// a future test could quietly reintroduce the cross-test clobber that
    /// made `in_flight_guard_refcounts_same_name` fail only under load.
    #[test]
    #[should_panic(expected = "must run while in_flight_locked() is held")]
    fn seam_refuses_to_reset_without_the_lock() {
        in_flight_reset();
    }
}
