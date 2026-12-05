//! Multi-engine article search (FTS + trigram + pgvector) with score merge.
//!
//! `SearchEngine` runs the configured branches, dedups by `articles.id`
//! keeping the highest score, and interleaves results by score descending;
//! the SQL builders are pure and unit-tested (placeholder shapes, not
//! interpolated).
mod query_cache;
mod sql;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::Executor;

use crate::db::pool::Pool;
use crate::embed::{format_vector, EmbedClient, EmbedConfig};
use crate::error::Result;
use crate::settings::{SearchParamsSnapshot, SettingsCache};

use self::query_cache::QueryEmbedCache;

pub use self::sql::SqlQuery;
// Re-exported (T-3) so the query-plan regression gate in
// `tests/integration/trgm_plan.rs` can EXPLAIN the exact arm SQL without
// re-transcribing it. The private `use` below still serves the in-module
// call sites and unit tests.
use self::sql::{
    branch_fetch_limit, build_trgm_arms, vector_fetch_limit, SEARCH_HARD_LIMIT, SEARCH_HARD_OFFSET,
};
pub use self::sql::{fts_sql, trgm_contains_sql, trgm_prefix_sql, trgm_similarity_sql, vector_sql};

/// PERF-2: the trigram *contains*/*similarity* arms need at least 3 chars to
/// be index-useful (Postgres trigrams are built from 3-char windows), so gate
/// them off for short queries and keep only the btree-backed prefix arm
/// (`LIKE 'q%'`). Counts **chars**, so a multi-byte "日" is 1 (not 3).
pub(crate) fn trgm_arms_enabled(query: &str) -> bool {
    query.chars().count() >= 3
}

/// One search-branch row, in the fixed column order every branch SELECT
/// emits (id, zim_id, path, title, snippet, content_preview, language,
/// zim_name, score).
type SearchRow = (
    i64,
    i32,
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    f64,
);

/// Short timeout for the search-path embed HTTP call (3 s).
///
/// A slow embed must not stall interactive search: the vector branch degrades
/// to empty results and FTS+trgm still answer in ms. The batch pipeline keeps
/// its own longer client-level timeout (`embedding.timeout_secs`, default 60 s)
/// via `EmbedConfig` — this constant applies only to the per-query call on the
/// search path.
/// `suggest` default limit (MCP↔HTTP contract, 2026-10 review): the MCP
/// tool schema and the HTTP `GET /suggest` OpenAPI description both
/// advertise these two constants — the pure-data contract test
/// (`src/mcp/mod.rs` `mcp_tool_schema_matches_http_handler_constants`)
/// pins the MCP side against them so the two front ends can't drift.
pub(crate) const SUGGEST_DEFAULT_LIMIT: usize = 10;
/// `suggest` max limit (see [`SUGGEST_DEFAULT_LIMIT`]).
pub(crate) const SUGGEST_MAX_LIMIT: usize = 20;

/// Query-length cap shared by BOTH presentation front ends (2026-12 review,
/// High #2): the HTTP `GET /search` handler (`serve::handlers::search`'s
/// `resolve_query`) and the MCP `search` / `suggest` / `deep_search` tools
/// (`mcp::req_query_str`) all enforce this one constant, so the two surfaces
/// cannot drift. The MCP schema advertises the cap on `search.query` and the
/// pure-data contract test (`mcp_tool_schema_matches_http_handler_constants`
/// in `src/mcp/mod.rs`) pins the advertised value against this constant.
///
/// Bounds the LIKE/trgm/FTS work a single request can trigger (a 10 MB `q`
/// would build a huge pattern and run a full-scan trgm similarity pass);
/// 500 is far beyond any real query, and the HTTP layer's 10 MB body limit
/// stays as a backstop for other parameters.
pub(crate) const MAX_QUERY_CHARS: usize = 500;

/// The known `mode=` spellings — the single known-mode source of truth
/// (Arch M1, 2026-12): the HTTP front end (`crate::serve::handlers::search`)
/// validates `?mode=` against exactly this list (unknown → 400 — strict,
/// never a silent fallback), and `SearchEngine::build_search_arms`' mode
/// handling is pinned against the list by
/// `known_modes_cover_the_sql_builder_modes` (set-equality test). `hybrid`
/// is the explicit spelling of the builder's `None` default profile — the
/// builder itself never sees the literal "hybrid".
pub(crate) const KNOWN_MODES: &[&str] = &[
    "fts", "trgm", "fuzzy", "prefix", "vector", "semantic", "hybrid",
];

const SEARCH_EMBED_TIMEOUT: Duration = Duration::from_secs(3);

/// Pool connections the arm gate keeps **outside** the search fan-out
/// (2026-10 review, High — search fan-out exhausts the DB pool): non-search
/// foreground work on the same pool (`/health` db probe, `ensure_trgm`,
/// `/snippet`, `/random`, settings reads) must always find a connection,
/// so the gate caps concurrent arm checkouts at `pool_max - ARM_GATE_RESERVE`.
const ARM_GATE_RESERVE: u32 = 2;

/// Backpressure capacity of the search arm gate: pool ceiling minus the
/// non-search reserve, floored at 1 (a size-1 test pool still runs its arms,
/// serially). Pure so the sizing is unit-pinned.
fn arm_gate_capacity(pool_max: u32) -> usize {
    pool_max.saturating_sub(ARM_GATE_RESERVE).max(1) as usize
}

/// Deadline for acquiring an arm-gate permit (2026-10 quick review 🟡):
/// without it the queue *before* the gate is unbounded — a permit only
/// frees when the in-gate checkout+query finishes, so under sustained
/// search overload a request would stall indefinitely. With the deadline
/// the worst-case stall is bounded (this timeout + the in-gate 10 s pool
/// checkout) and then the request surfaces as a 503 exactly like a
/// pool-exhausted search. Mirrors the pool's own 10 s acquire timeout so
/// the total stall budget stays predictable.
const ARM_GATE_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);

/// THE production query-embed cache key format: `model|dimension|trimmed-query`
/// (case is preserved — embedding models are case-sensitive). This is the
/// single checkable place for the key format: `VectorEmbedArm::embed_query`
/// builds the key through this fn, and the `cache_key_includes_model_and_dimension`
/// test pins it directly, so a production-format change can no longer
/// silently desync from the test (the old test asserted a *local copy* of the
/// format string, not the production fn).
///
/// PERF-13: the cache key and the embed-client fingerprint both derive from
/// the same per-request `SearchParamsSnapshot`, so they can't disagree across
/// a concurrent settings write; centralising the key format here gives that
/// invariant one checkable place.
fn query_cache_key(model: &str, dimension: u32, query: &str) -> String {
    format!("{model}|{dimension}|{}", query.trim())
}

/// Merge the three suggest branches into the final list, preserving the old
/// single-query `ORDER BY CASE WHEN prefix THEN 0 ELSE 1 END, similarity
/// DESC` semantics: prefix matches first, then the other branches, similarity
/// (score) descending within each group. Dedup by id — the prefix group wins
/// a duplicate (in the old SQL such a row was classified as prefix by the
/// CASE). Truncated to `limit` (the old single-query `LIMIT` — neither
/// consumer caps the result itself).
fn merge_suggest(
    prefix: Vec<SearchResult>,
    others: Vec<SearchResult>,
    limit: usize,
) -> Vec<SearchResult> {
    let by_score_desc = |a: &SearchResult, b: &SearchResult| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    };
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut p = prefix;
    p.retain(|r| seen.insert(r.id));
    p.sort_by(by_score_desc);
    let mut o = others;
    o.retain(|r| seen.insert(r.id));
    o.sort_by(by_score_desc);
    let mut out = p;
    out.extend(o);
    out.truncate(limit);
    out
}

/// Search engine that wraps Postgres FTS + trgm + optional vector (semantic) queries.
#[derive(Clone)]
pub struct SearchEngine {
    /// Foreground read pool: the arms, `suggest()`, the `ensure_trgm` slow
    /// path, and the vector ANN seek all check out from here.
    ///
    /// **Startup contract (2026-12 review, Arch F2):** this pool is resolved
    /// EXACTLY ONCE at construction — `startup::build_state` wires it to the
    /// read replica when `DATABASE_URL_READ` is set, else to the primary pool
    /// (PERF-10: search must not contend with background work on the shared
    /// pool). `DATABASE_URL_READ` is startup-only env config, so the one-shot
    /// resolution is safe today. It is deliberately distinct from the
    /// per-request resolution `AppState::db_read_or_primary` uses everywhere
    /// else (which re-reads the replica choice on every call).
    ///
    /// Revisit trigger: if the replica DSN ever becomes runtime-changeable
    /// (e.g. a settings-table key), switch this field to per-request
    /// resolution via `AppState::db_read_or_primary`.
    ///
    /// Test helpers pass a live or dead test pool directly.
    pool: Pool,
    settings: SettingsCache,
    /// Lazily-built embedding client, keyed by a settings fingerprint so it
    /// is rebuilt when the endpoint/key/model/dimension change at runtime.
    embed_client: Arc<Mutex<Option<(String, EmbedClient)>>>,
    /// Bounded FIFO cache of normalised query → embedding vector for the
    /// SEARCH path only (not the batch pipeline). Keyed on
    /// `(model, dimension, trimmed_query)` so a model/dimension change
    /// naturally produces misses. 256 entries × ~3 KB (768-dim) ≈ 768 KB.
    query_embed_cache: Arc<std::sync::Mutex<QueryEmbedCache>>,
    /// Whether the `pg_trgm` extension is available, resolved once per engine
    /// and cached (`WI-37`). Uses a TTL-based cache (WI-5): when the cached
    /// value is `false` (trgm unavailable), the next `ensure_trgm` call
    /// re-probes after the 60 s TTL — a lazy re-probe, not a background task
    /// of the engine's own (in the production binary a WI-5 task in
    /// `main.rs` drives that call every 60 s while the cache holds `false`,
    /// so the arms recover when the extension is installed at runtime
    /// without a restart). Only probe OUTCOMES are ever cached: a probe
    /// CHECKOUT failure is neither cached nor recorded (see `ensure_trgm`),
    /// so a pool blip demotes the trgm arms for a single request, not the
    /// 60 s TTL. `Arc` so the `Clone` derive shares the cache across engine
    /// copies.
    trgm_ready: Arc<std::sync::Mutex<Option<(bool, std::time::Instant)>>>,
    /// Per-branch degradation tracker (WI-5): records failures so `/health`
    /// and search responses can surface silent capability loss.
    degradation: crate::health::DegradationTracker,
    /// Backpressure gate for the concurrent arm fan-out (2026-10 review,
    /// High — the PERF-10 5-arm fan-out can exceed the pool ceiling under
    /// concurrent search load: 4 text arms + 1 ANN seek per hybrid search ×
    /// N searches > pool size → checkouts queue past the 10 s acquire
    /// timeout → 503s). A `Semaphore` sized to `arm_gate_capacity(pool_max)`
    /// (`pool_max - ARM_GATE_RESERVE`, floored at 1): each arm acquires one
    /// permit **before** its checkout (deadline-bounded by
    /// `ARM_GATE_ACQUIRE_TIMEOUT` — see there) and holds it only across the
    /// checkout+query span (the same span the connection is held — H2), so
    /// excess fan-out queues for capacity (backpressure) instead of
    /// exhausting the pool. `Arc` so the `Clone` derive shares one gate
    /// across engine copies — one gate per process, sized from the pool.
    arm_gate: Arc<tokio::sync::Semaphore>,
}

/// One article match from the merged multi-engine result set (FTS/trigram/vector).
#[derive(Debug, Clone, serde::Serialize, utoipa::ToSchema)]
pub struct SearchResult {
    /// Row id of the matched `articles` record.
    pub id: i64,
    /// Id of the ZIM the article belongs to.
    pub zim_id: i32,
    /// Name of the ZIM the article belongs to.
    pub zim_name: String,
    /// Article path inside the ZIM.
    pub path: String,
    /// Article title.
    pub title: String,
    /// Stored FTS snippet; when highlighting is on, a `ts_headline`
    /// fragment with `<b>`-marked query terms instead.
    pub snippet: String,
    /// First ~600 chars of the article content (headline source); `None`
    /// when the branch has no stored content (e.g. vector-only results).
    pub content_preview: Option<String>,
    /// Weighted match score (branch weight × raw score).
    pub score: f64,
    /// Article language code.
    pub language: String,
}

/// Optional filters and pagination for [`SearchEngine::search`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchParams<'a> {
    /// Restrict to one ZIM name.
    pub zim: Option<&'a str>,
    /// Restrict to one language code.
    pub language: Option<&'a str>,
    /// Which engine(s) run: `fts`, `vector`, `semantic`; `None`/other = hybrid.
    pub mode: Option<&'a str>,
    /// Max results (clamped to the configured max).
    pub limit: Option<usize>,
    /// Skip the first N results (pagination).
    pub offset: Option<usize>,
    /// Return `ts_headline` snippets with `<b>`-marked query terms.
    pub highlight: bool,
}

impl SearchEngine {
    /// Create the engine. The embed client and trgm-ready cache start
    /// empty — both are resolved lazily on first use (and the embed
    /// client is rebuilt at runtime when its settings change).
    pub fn new(
        pool: Pool,
        settings: SettingsCache,
        degradation: crate::health::DegradationTracker,
    ) -> Self {
        // Arm-gate capacity is derived from THIS pool's configured ceiling
        // (`db_pool_size` clamped by `effective_pool_size`), so a smaller
        // deployment (or a test pool) gets proportionally smaller fan-out
        // backpressure without configuration. Read before the struct literal
        // moves `pool` in.
        let arm_gate_capacity = arm_gate_capacity(pool.options().get_max_connections());
        Self {
            pool,
            settings,
            embed_client: Arc::new(Mutex::new(None)),
            query_embed_cache: Arc::new(std::sync::Mutex::new(QueryEmbedCache::default())),
            trgm_ready: Arc::new(std::sync::Mutex::new(None)),
            degradation,
            arm_gate: Arc::new(tokio::sync::Semaphore::new(arm_gate_capacity)),
        }
    }

    /// TTL for the trgm probe cache: 60 s when `false` (stale → re-probe),
    /// effectively infinite when `true` (no reason to re-probe a positive).
    /// Applies to cached ABSENT outcomes only — a probe CHECKOUT failure is
    /// never cached (see `ensure_trgm`).
    const TRGM_TTL: std::time::Duration = std::time::Duration::from_secs(60);

    /// Whether the `pg_trgm` extension is available, resolved with a
    /// TTL-based cache (WI-5). A `false` result is re-probed after 60 s so
    /// the trgm arms recover when the extension is installed at runtime. A
    /// `true` result is cached permanently (no reason to re-probe). A probe
    /// CHECKOUT failure is neither cached nor recorded (see the slow path):
    /// that `false` lasts one request — only a probe OUTCOME (absent → 60 s
    /// re-probe / present → permanent) is cached.
    ///
    /// Acquires a pool connection for the probe — taken BEFORE the
    /// `search()`/`suggest()` arm fan-out (the arms then take their own
    /// checkouts), so a pool blip soft-fails the trgm arms instead of
    /// stalling a nested checkout at `DB_POOL_SIZE=1`.
    pub async fn ensure_trgm(&self) -> bool {
        if let Some(val) = self.trgm_cached_if_fresh() {
            return val;
        }
        // Slow path: probe the DB on a checked-out connection
        // (`acquire_timed`: explicit checkout behind the /diagnostic
        // checkout-wait metric, Architecture M1).
        let probed = match crate::db::pool::acquire_timed(&self.pool, "trgm_probe").await {
            Ok(mut client) => Some(self.trgm_probe(&mut *client).await),
            // CHECKOUT failure (pool dead/exhausted): a POOL problem, not a
            // missing extension — deliberately NOT cached (a single blip
            // must not demote the trgm arms for the 60 s TTL) and NOT
            // recorded as a `pg_trgm_probe` degradation failure (that
            // signal means "extension absent"; the pool problem is already
            // visible in the /diagnostic checkout-wait metric under the
            // `trgm_probe` site). `false` for this request only: the
            // contains/similarity arms deselect as if absent, and the
            // always-selected anchor arm (search's FTS / suggest's prefix)
            // still carries the dead-pool 503 corner.
            Err(_) => None,
        };
        match probed {
            Some(ok) => self.trgm_store(ok),
            None => false,
        }
    }

    /// The `pg_trgm` catalog probe on any executor. Raw SQL (catalog probe —
    /// `pg_extension` is a catalog table with no `db::raw` helper; plain
    /// SELECT, no special operators).
    async fn trgm_probe<'e, E>(&self, executor: E) -> bool
    where
        E: Executor<'e, Database = sqlx::Postgres>,
    {
        // catalog probe of pg_extension — no db::raw helper exists for
        // catalog tables (sanctioned class per the db::raw doc).
        // RAW-OK: raw catalog probe; no db::raw helper exists for it.
        sqlx::query("SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm'")
            .fetch_optional(executor)
            .await
            .is_ok()
    }

    /// Fast path: the cached trgm value, if still fresh (see the `trgm_ready`
    /// field for the TTL semantics).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    fn trgm_cached_if_fresh(&self) -> Option<bool> {
        let g = self.trgm_ready.lock().expect("trgm_ready lock poisoned");
        if let Some((val, ts)) = *g {
            if val || self.trgm_ready_fresh(ts) {
                return Some(val);
            }
        }
        None
    }

    /// Record a probe outcome (a failure feeds the degradation tracker) and
    /// refresh the cache with it. `false` here means EXTENSION ABSENT on a
    /// healthy pool — a probe CHECKOUT failure never reaches this fn
    /// (`ensure_trgm` handles it separately), so the `pg_trgm_probe`
    /// degradation record is accurate.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    fn trgm_store(&self, ok: bool) -> bool {
        if !ok {
            self.degradation.record_failure("pg_trgm_probe");
        }
        let mut g = self.trgm_ready.lock().expect("trgm_ready lock poisoned");
        *g = Some((ok, std::time::Instant::now()));
        ok
    }

    /// Whether a cached trgm timestamp is still within the TTL.
    fn trgm_ready_fresh(&self, ts: std::time::Instant) -> bool {
        std::time::Instant::now()
            .checked_duration_since(ts)
            .is_some_and(|age| age < Self::TRGM_TTL)
    }

    /// Public accessor for the background re-probe task (WI-5).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn trgm_is_degraded(&self) -> bool {
        let g = self.trgm_ready.lock().expect("trgm_ready lock poisoned");
        matches!(*g, Some((false, _)))
    }

    /// Current entry count in the query-embedding FIFO cache (reported by `/diagnostic`).
    // LINT-3: intentional panic-on-poisoned-lock idiom.
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn query_embed_cache_len(&self) -> usize {
        self.query_embed_cache
            .lock()
            .expect("query embed cache mutex poisoned")
            .len()
    }

    /// Settings fingerprint for the embed client cache key. Read from the
    /// per-request [`SearchParamsSnapshot`] (WI-35) so `search()` reuses the
    /// single-pass read instead of re-hitting the cache per field.
    fn embed_fingerprint(&self, snap: &SearchParamsSnapshot) -> String {
        format!(
            "{}|{}|{}|{}|{}",
            snap.embed_endpoint,
            snap.embed_api_key,
            snap.embed_model,
            snap.embed_dimension,
            snap.embed_batch_size
        )
    }

    /// Embedding client for the current settings, or `None` when embedding is
    /// disabled/unconfigured. Rebuilds the client only when the relevant
    /// settings change. Callers pass the precomputed `fingerprint`
    /// (`embed_fingerprint`) so `search()` computes it once per request
    /// instead of per cache operation.
    ///
    /// Async: on a fingerprint miss the endpoint's resolved address is
    /// looked up (DNS-rebinding pin) **outside** the cache lock — a DNS call
    /// must not serialize concurrent `search()` calls — then the guard is
    /// re-acquired and the fingerprint re-checked (another task may have
    /// filled the cache during the await).
    ///
    /// Cache write policy (re-checked after the await): the cache is written
    /// only when it is EMPTY or holds the SAME fingerprint as ours (a
    /// same-fingerprint entry is kept as-is — an equivalent client). A cache
    /// holding a *different* fingerprint is left untouched: that writer
    /// started after a settings change and is newer, so it wins; the next
    /// request carrying our fingerprint rebuilds. Our own freshly-built
    /// client serves this request regardless of the cache state.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    async fn embed_client_with(&self, fingerprint: &str) -> Option<EmbedClient> {
        {
            let guard = self
                .embed_client
                .lock()
                .expect("embed client mutex poisoned");
            if guard
                .as_ref()
                .map(|(fp, _)| fp.as_str() == fingerprint)
                .unwrap_or(false)
            {
                return guard.as_ref().map(|(_, c)| c.clone());
            }
        }
        let config = EmbedConfig::from_settings(&self.settings)?;
        let pin = match crate::netguard::resolve_download_host(&config.endpoint, false, true).await
        {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("vector search disabled: {e}");
                return None;
            }
        };
        let client = match EmbedClient::new(config, pin) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("vector search disabled: {e}");
                return None;
            }
        };
        let mut guard = self
            .embed_client
            .lock()
            .expect("embed client mutex poisoned");
        // Re-check: another task may have filled the cache during the await.
        // Write policy (see the method doc): insert into an empty cache;
        // keep an existing same-fingerprint entry; NEVER clobber a different
        // fingerprint — a concurrent newer writer wins, and the next request
        // with our fingerprint rebuilds. Our own client serves this request
        // regardless of what the cache ends up holding.
        match guard.as_ref() {
            None => {
                *guard = Some((fingerprint.to_string(), client));
                guard.as_ref().map(|(_, c)| c.clone())
            }
            Some((fp, _)) if fp == fingerprint => guard.as_ref().map(|(_, c)| c.clone()),
            Some(_) => Some(client),
        }
    }

    /// Perform a search using full-text (FTS) and/or trigram (fuzzy/prefix) engines.
    ///
    /// `mode` selects which engine(s) run:
    ///   - `"fts"` → full-text search only
    ///   - `"trgm"` / `"fuzzy"` / `"prefix"` → trigram/prefix only
    ///   - `"vector"` / `"semantic"` → semantic (embedding) search only
    ///   - `"hybrid"` or `None` → all enabled engines, merged and de-duplicated
    ///
    /// `highlight` wraps matched terms in the contextual snippet using Postgres
    /// `ts_headline` over `content_preview` (full content is not stored in DB).
    ///
    /// The selected arms run CONCURRENTLY — each text arm on its own pool
    /// checkout, the vector arm (embed + ANN seek) in the same `tokio::join!`
    /// (PERF-10 decision record in `build_search_arms`): merge/dedup
    /// semantics and per-arm soft-fail are preserved exactly, and checkout
    /// pressure is observable per arm via the /diagnostic checkout-wait
    /// metric.
    pub async fn search(&self, query: &str, p: &SearchParams<'_>) -> Result<Vec<SearchResult>> {
        let start = Instant::now();
        // WI-35: read every search-path setting in one `cache.read()` pass so
        // this request never observes a torn mix across a concurrent mutation.
        let snap = self.settings.search_params_snapshot();
        let limit = p
            .limit
            .unwrap_or(snap.default_limit)
            .min(snap.max_limit)
            .min(SEARCH_HARD_LIMIT);
        let offset = p.offset.unwrap_or(0).min(SEARCH_HARD_OFFSET);

        // Decide which arms run for this mode and build them up front (the
        // FTS/trgm branch SQL, the vector arm, the pg_trgm probe); the
        // arm-selection and concurrency-design decision records live in
        // `build_search_arms`.
        let arms = self.build_search_arms(query, p, snap, limit, offset).await;
        let SearchArms {
            fts_sq,
            sq_prefix,
            sq_contains,
            sq_similarity,
            vector_arm,
            trgm_ok,
        } = arms;

        // Each text arm: own checkout → query → return-to-pool (H2: no
        // connection is ever held across the embed). A CHECKOUT failure is
        // returned to `search()` (which decides the hard-fail corner across
        // the arm set); an arm QUERY failure soft-fails to empty inside
        // `run_sql_on`, as before. `&str` labels are unique per arm for the
        // /diagnostic checkout-wait metric (Architecture M1).
        let pool = &self.pool;
        let arm_gate = &self.arm_gate;
        let degradation = &self.degradation;
        // Q0: full-text search
        let fts_arm = async {
            match fts_sq.as_ref() {
                Some(sq) => {
                    run_text_arm(pool, arm_gate, sq, "FTS", "search_fts", "fts", degradation).await
                }
                None => Ok(Vec::new()),
            }
        };
        // Q1: prefix match — uses btree index on title_lower
        let prefix_arm = async {
            match sq_prefix.as_ref().filter(|_| trgm_ok) {
                Some(sq) => {
                    run_text_arm(
                        pool,
                        arm_gate,
                        sq,
                        "trgm prefix query",
                        "search_trgm_prefix",
                        "trgm_prefix",
                        degradation,
                    )
                    .await
                }
                None => Ok(Vec::new()),
            }
        };
        // Q2: contains match — uses GIN trgm index
        let contains_arm = async {
            match sq_contains.as_ref().filter(|_| trgm_ok) {
                Some(sq) => {
                    run_text_arm(
                        pool,
                        arm_gate,
                        sq,
                        "trgm contains query",
                        "search_trgm_contains",
                        "trgm_contains",
                        degradation,
                    )
                    .await
                }
                None => Ok(Vec::new()),
            }
        };
        // Q3: similarity threshold — uses GiST trgm index
        let similarity_arm = async {
            match sq_similarity.as_ref().filter(|_| trgm_ok) {
                Some(sq) => {
                    run_text_arm(
                        pool,
                        arm_gate,
                        sq,
                        "trgm similarity query",
                        "search_trgm_similarity",
                        "trgm_similarity",
                        degradation,
                    )
                    .await
                }
                None => Ok(Vec::new()),
            }
        };

        // The join: 4 text arms + the vector arm (embed → ANN seek) run
        // concurrently. Only the text arms' CHECKOUT outcomes can error; the
        // vector arm soft-fails inside and returns rows.
        let (fts_r, prefix_r, contains_r, similarity_r, vector_results) = tokio::join!(
            fts_arm,
            prefix_arm,
            contains_arm,
            similarity_arm,
            vector_arm.run(),
        );

        // Hard-fail corner (the decision record now lives in
        // `build_search_arms`): at least one text arm selected AND every
        // selected text arm failed to check out
        // → the pool is dead/exhausted → the search errors, exactly like the
        // old sequential DB-arm checkout failure. Any mix with ≥1 checkout
        // that succeeded degrades the failed arms to empty (per-arm
        // soft-fail); failed arms contribute their empty vec.
        let [fts_rows, prefix_rows, contains_rows, similarity_rows] = join_text_arms([
            (fts_sq.is_some(), fts_r),
            (sq_prefix.is_some() && trgm_ok, prefix_r),
            (sq_contains.is_some() && trgm_ok, contains_r),
            (sq_similarity.is_some() && trgm_ok, similarity_r),
        ])?;

        // ── Merge trgm branches: dedup by article id, first-wins by arm
        // order (Q1 prefix matches are generally the most relevant) — see
        // `dedup_trgm_by_first` for the asymmetry vs the final merge. ──
        let trgm_results: Vec<SearchRow> = dedup_trgm_by_first(
            prefix_rows
                .into_iter()
                .chain(contains_rows)
                .chain(similarity_rows),
        );

        // ── Merge: dedup by `articles.id` (rows from the FTS/trgm/vector arms
        // are joined on id; equal-score ties keep the first arm's row) ──
        let fts_mapped: Vec<SearchResult> = fts_rows.iter().map(row_to_result).collect();
        let trgm_mapped: Vec<SearchResult> = trgm_results.iter().map(row_to_result).collect();
        let vector_mapped: Vec<SearchResult> = vector_results.iter().map(row_to_result).collect();
        let merged = merge_results(fts_mapped, trgm_mapped, vector_mapped, limit, offset);

        tracing::debug!(
            "search done: {} results in {:?}",
            merged.len(),
            start.elapsed()
        );

        Ok(merged)
    }

    /// The retrieval-arm half of `search()` (PONY N2 extraction): which
    /// arms run for this mode (FTS / trgm trio / vector), their branch SQL
    /// (or the pre-built vector arm), and the `pg_trgm` probe state — built
    /// in `search()`'s original order of operations, so the concurrent
    /// fan-out consuming the result only runs and merges. The arm-selection
    /// and concurrency-design decision records live below the code.
    async fn build_search_arms<'a>(
        &'a self,
        query: &str,
        p: &SearchParams<'a>,
        snap: SearchParamsSnapshot,
        limit: usize,
        offset: usize,
    ) -> SearchArms<'a> {
        let SearchParams {
            zim: zim_filter,
            language: lang_filter,
            mode,
            limit: _,
            offset: _,
            highlight,
        } = *p;
        let run_fts = !matches!(
            mode,
            Some("trgm") | Some("fuzzy") | Some("prefix") | Some("vector") | Some("semantic")
        );
        let run_trgm = !matches!(mode, Some("fts") | Some("vector") | Some("semantic"));
        // Vector branch: runs for explicit vector/semantic modes and for
        // hybrid/None modes — but always only when embedding is enabled. An
        // explicit `mode=vector` with embedding disabled degrades to no
        // results (as documented) instead of calling the embedding API.
        let run_vector = snap.embedding_enabled
            && (matches!(mode, Some("vector") | Some("semantic"))
                || !matches!(
                    mode,
                    Some("fts") | Some("trgm") | Some("fuzzy") | Some("prefix")
                ));

        let fts_weight = snap.fts_weight;
        let trgm_weight = snap.trgm_weight;
        let vector_weight = snap.vector_weight;
        // Offset-aware per-branch fetch: each branch's LIMIT must reach
        // `offset + limit` rows so the post-dedup merged pool can cover the
        // requested page. The old flat `limit * 2` capped the pooled max at
        // ~6×limit, so any offset beyond ~3 pages always came back empty
        // even with thousands of matches. Capped at SEARCH_FETCH_HARD_CAP
        // (= max offset + max limit = 5500).
        let fetch_i32 = branch_fetch_limit(limit, offset);

        // ── Build all branch SQL up front (pure, index-friendly shapes) ──
        let fts_sq: Option<SqlQuery> = if run_fts {
            Some(fts_sql(
                query,
                highlight,
                zim_filter,
                lang_filter,
                fetch_i32,
                fts_weight,
            ))
        } else {
            None
        };
        // PERF-2: lift the shared lowered query + threshold so the trigram
        // arms can be gated on length (short queries → prefix arm only).
        let query_lower = query.to_lowercase();
        let trgm_threshold = snap.trgm_threshold;
        let (sq_prefix, sq_contains, sq_similarity) = build_trgm_arms(
            run_trgm,
            &query_lower,
            zim_filter,
            lang_filter,
            fetch_i32,
            trgm_weight,
            trgm_threshold,
        );
        for sq in [&fts_sq, &sq_prefix, &sq_contains, &sq_similarity]
            .into_iter()
            .flatten()
        {
            debug_assert!(sq.placeholder_count() == sq.params.len());
        }

        // ── Concurrency design (PERF-10 decision record) ───────────────────
        // (sequential-arm history: docs/perf-notes.md)
        //
        // 2026-09-18 decision (this code): the documented revisit trigger
        // fired — Postgres moved to a remote host, so every arm seek now pays
        // a network RTT (the sub-10ms local-DB assumption is gone), and the
        // per-search clone/checkout churn was measured. The selected arms
        // therefore run CONCURRENTLY: each text arm takes its own pool
        // checkout, and the vector arm (embed HTTP + ANN seek) joins them in
        // the same `tokio::join!`. Total latency is now
        // max(embed, fts, trgm×3, ann) — not the sum.
        //
        // Preserved exactly:
        // - Arm SQL text (tests/integration/trgm_plan.rs EXPLAINs these
        //   builders as the plan gate — unchanged).
        // - Merge/scoring/dedup semantics: arms keep a FIXED position in the
        //   merge (fts, [prefix⊕contains⊕similarity pre-deduped], vector) and
        //   every arm SQL is `ORDER BY score DESC, a.id`, so per-arm order is
        //   deterministic regardless of completion order; `merge_results`'s
        //   stable sort then keeps equal-score rows in that fixed arm order.
        // - Per-arm soft-fail: an arm QUERY failure degrades that arm to
        //   empty (`run_sql_on`), and an ANN-checkout failure soft-fails too
        //   (warn + empty) — an error in one arm never takes down the others.
        // - The hard-fail corner: if at least one text arm is selected and
        //   ALL selected text arms fail to CHECK OUT, the search errors, just
        //   like the old sequential DB-arm checkout failure (a dead pool must
        //   not surface as a silent empty result).
        //
        // Deliberate changes (small, documented):
        // - A vector-ONLY search (mode "vector"/"semantic") against a dead
        //   pool now returns empty instead of erroring: the old hard fail
        //   came from an incidental no-op DB-arm checkout, not from any
        //   arm's work, and the vector arm's ANN checkout soft-fails by
        //   contract.
        // - Checkout count: a full hybrid search briefly holds up to 4 text
        //   checkouts + 1 ANN (the ANN only after its embed lands — the embed
        //   itself still holds NO connection: H2, pinned by
        //   `search_does_not_hold_pool_connection_during_embed`). The pool
        //   default is 20 (`db_pool_size`, clamped [1,100]); every checkout
        //   is recorded under its own label (`search_fts`, `search_trgm_*`,
        //   `search_vector_ann`) in the /diagnostic checkout-wait metric, so
        //   fan-out pressure is observable per site.
        // - Arm gate backpressure (2026-10 review, High — fan-out exhausts
        //   the pool): each arm (4 text arms + the ANN seek) takes a permit
        //   from the engine's `arm_gate` — a `Semaphore` sized to
        //   `pool_max - ARM_GATE_RESERVE`, floored at 1 (`arm_gate_capacity`) —
        //   **before** its checkout, held only across the checkout+query span
        //   (H2). Concurrent fan-outs therefore queue for pool capacity
        //   (bounded backpressure) instead of piling checkouts past the
        //   ceiling (N searches × 5 checkouts > pool size → 10 s acquire
        //   timeouts → 503s). The gate is per engine instance (one per
        //   process, sized from the pool at construction) and bounds
        //   fan-out, not pool size; `ARM_GATE_RESERVE` keeps non-search
        //   foreground work (the `/health` db probe, `ensure_trgm`,
        //   `/snippet`, `/random`, settings reads) able to check out on the
        //   same pool.
        // - trgm probe cadence unchanged: one probe per search when the
        //   in-process cache is cold (`ensure_trgm`, own checkout — taken
        //   before the fan-out so the arms' selected state is known up
        //   front), zero checkouts when warm, none when the trgm arms are
        //   off for the mode/query length.
        // PERF-13: the settings snapshot is built EXACTLY ONCE above
        // (`search_params_snapshot` = ~13 Value clones + per-key JSON
        // deserializes) and shared as an `Arc` across every arm — no arm
        // re-derives settings, and the embed cache key and the client
        // fingerprint both come from this one snapshot.
        let fingerprint = self.embed_fingerprint(&snap);
        let ann_filtered = zim_filter.is_some() || lang_filter.is_some();
        let vector_arm = VectorEmbedArm {
            engine: self,
            snap: Arc::new(snap),
            fingerprint,
            query: query.to_string(),
            enabled: run_vector,
            ann_zim: zim_filter,
            ann_lang: lang_filter,
            // Multiplier + cap interaction is documented on
            // `vector_fetch_limit` (capped ANN top-k, see there for the
            // filtered vector-only corner).
            ann_limit: vector_fetch_limit(fetch_i32 as usize, ann_filtered),
            ann_weight: vector_weight,
        };
        // WI-37: resolve the `pg_trgm` extension once (cached). A missing
        // extension (or a pool blip) soft-disables all three trgm arms; FTS
        // always runs regardless. (A pool-blip `false` is not cached — one
        // request only, see `ensure_trgm`; an absent extension soft-disables
        // for the 60 s TTL.)
        let trgm_ok = if run_trgm {
            self.ensure_trgm().await
        } else {
            false
        };
        SearchArms {
            fts_sq,
            sq_prefix,
            sq_contains,
            sq_similarity,
            vector_arm,
            trgm_ok,
        }
    }

    /// Title autocomplete/suggest.
    ///
    /// The old single OR query (prefix OR contains OR similarity) was not
    /// index-friendly as a whole, so it runs as the same 3-query split as
    /// `search` (weight 1.0 keeps the raw-similarity score) and merges in
    /// Rust with the old ORDER BY semantics. The three arms now run
    /// CONCURRENTLY — each on its own pool checkout (the PERF-14 decision
    /// record below) — so latency is RTT + max(arm), not 3×RTT + Σarms; branch
    /// failures still degrade to an empty contribution (a dead branch can't
    /// 500 the whole suggestion), and a pool that can't check out the anchor
    /// arm hard-fails exactly as before.
    pub async fn suggest(
        &self,
        query: &str,
        zim_filter: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<SearchResult>> {
        let limit = limit
            .unwrap_or(SUGGEST_DEFAULT_LIMIT)
            .min(SUGGEST_MAX_LIMIT);
        let query_lower = query.to_lowercase();
        // N3: read the trgm threshold from the same single-pass search
        // snapshot `search()` uses, so the two code paths can't disagree
        // across a concurrent settings write (the snapshot already applies the
        // 0.3 floor via `floor_trgm_threshold`).
        let threshold = self.settings.search_params_snapshot().trgm_threshold;
        let lim = limit as i32;

        // No language filter for suggest; weight 1.0 = raw similarity score.
        // PERF-2: short queries skip the trigram contains/similarity arms
        // (prefix arm only — btree-backed `LIKE 'q%'`).
        let arms_ok = trgm_arms_enabled(&query_lower);
        let sq_prefix = trgm_prefix_sql(&query_lower, zim_filter, None, lim, 1.0);
        let sq_contains =
            arms_ok.then(|| trgm_contains_sql(&query_lower, zim_filter, None, lim, 1.0));
        let sq_similarity = arms_ok
            .then(|| trgm_similarity_sql(&query_lower, threshold, zim_filter, None, lim, 1.0));
        debug_assert!(sq_prefix.placeholder_count() == sq_prefix.params.len());
        for sq in [&sq_contains, &sq_similarity].into_iter().flatten() {
            debug_assert!(sq.placeholder_count() == sq.params.len());
        }

        // ── Concurrency design (PERF-14 decision record) ───────────────────
        // (sequential-arm history: PERF-10 in `build_search_arms`;
        // docs/perf-notes.md "Superseded decisions")
        //
        // 2026-09-26 decision (this code): PERF-10's rationale applies to
        // suggest unchanged — Postgres is remote, so every arm seek pays a
        // network RTT, yet suggest still ran its 3 trgm arms SEQUENTIALLY on
        // ONE pooled connection (3×RTT + Σarms instead of RTT + max(arm)).
        // Autocomplete is the hot path, so the selected arms now run
        // CONCURRENTLY, exactly like `search()`'s: each text arm takes its
        // OWN pool checkout, held only for its query's duration, and all
        // three join in one `tokio::join!`. The trgm probe moves to the
        // pre-fan-out `ensure_trgm` (own checkout, cached — exactly what
        // `build_search_arms` does), replacing the old on-connection
        // `ensure_trgm_on` probe.
        //
        // Preserved exactly:
        // - Arm SQL text (same `trgm_*_sql` builders, same `ORDER BY score
        //   DESC, a.id` shape as `search()`'s arms).
        // - Merge/dedup semantics: `merge_suggest` re-sorts by score within
        //   each group and dedups prefix-first, so the result is
        //   order-independent with respect to arm completion order.
        // - Per-arm soft-fail: an arm QUERY failure degrades that arm to
        //   empty (`run_sql_on`) — one dead branch can't 500 the suggestion.
        // - The hard-fail corner (decided below with the existing unit-pinned
        //   `join_text_arms`): every SELECTED arm fails CHECKOUT → Err (a
        //   dead/exhausted pool must never surface as a silent empty
        //   result); any mix with ≥1 successful checkout → failed arms
        //   degrade to empty.
        //
        // Anchor arm (the one deliberate difference vs the strict `search()`
        // shape): `search()` carries its dead-pool hard-fail on the
        // always-selected FTS arm, but suggest has no non-trgm arm. So the
        // PREFIX arm — the one arm always built — is suggest's anchor: it is
        // ALWAYS selected (always attempts a checkout), so a dead/exhausted
        // pool still hard-fails (503), pinned by
        // `suggest_dead_pool_returns_503`. When `pg_trgm` is merely missing
        // (pool healthy), the prefix arm soft-fails to empty and
        // contains/similarity are skipped → the same 200-empty result as
        // before.
        //
        // Deliberate changes (small, documented):
        // - Checkout count: up to 3 concurrent checkouts on the foreground
        //   pool (default 20, `db_pool_size`), each held only for its query's
        //   duration — the old code held one connection across all three
        //   sequential arms. Each is recorded under its own label
        //   (`suggest_prefix`, `suggest_contains`, `suggest_similarity`) in
        //   the /diagnostic checkout-wait metric, so fan-out pressure is
        //   observable per site (the old single `suggest` label is gone).
        // - Saturated-pool partial results (new bounded mode): the old
        //   single-connection shape returned either a FULL result or a
        //   503 (the one checkout won or timed out); now a pool that can
        //   serve the anchor checkout but not all three arms within the
        //   ~10 s acquire timeout returns 200 with the arms that checked
        //   out (typically prefix-only) after ~10 s. Bounded, observable
        //   via the per-arm /diagnostic checkout-wait labels
        //   (`suggest_*`), and deliberately kept at parity with
        //   `search()`'s arm waits (one timeout policy per pool) — a
        //   shorter per-arm wait is the follow-up if 10 s partial latency
        //   on autocomplete is ever unacceptable.
        // WI-37: resolve the `pg_trgm` extension once (cached), taken
        // BEFORE the fan-out so the arms' selected state is known up front.
        // A missing extension (or a pool blip) soft-disables the
        // contains/similarity arms; the prefix anchor still runs (see above).
        // (A pool-blip `false` is not cached — one request only, see
        // `ensure_trgm`; an absent extension soft-disables for the 60 s TTL.)
        let trgm_ok = self.ensure_trgm().await;

        // Each text arm: own checkout → query → return-to-pool (the
        // `search()` arm shape). A CHECKOUT failure is returned to the join
        // below (which decides the hard-fail corner); an arm QUERY failure
        // soft-fails to empty inside `run_sql_on`. `&str` site labels are
        // unique per arm for the /diagnostic checkout-wait metric
        // (Architecture M1).
        let pool = &self.pool;
        let arm_gate = &self.arm_gate;
        let degradation = &self.degradation;
        // Anchor arm (ALWAYS selected — see the PERF-14 record): carries the
        // dead-pool hard-fail corner the way `search()`'s FTS arm does.
        let prefix_arm = async {
            run_text_arm(
                pool,
                arm_gate,
                &sq_prefix,
                "suggest prefix query",
                "suggest_prefix",
                "trgm_prefix",
                degradation,
            )
            .await
        };
        // Contains arm — GIN trgm index (selected only when built AND the
        // extension is live).
        let contains_arm = async {
            match sq_contains.as_ref().filter(|_| trgm_ok) {
                Some(sq) => {
                    run_text_arm(
                        pool,
                        arm_gate,
                        sq,
                        "suggest contains query",
                        "suggest_contains",
                        "trgm_contains",
                        degradation,
                    )
                    .await
                }
                None => Ok(Vec::new()),
            }
        };
        // Similarity arm — GiST trgm index (selected only when built AND the
        // extension is live).
        let similarity_arm = async {
            match sq_similarity.as_ref().filter(|_| trgm_ok) {
                Some(sq) => {
                    run_text_arm(
                        pool,
                        arm_gate,
                        sq,
                        "suggest similarity query",
                        "suggest_similarity",
                        "trgm_similarity",
                        degradation,
                    )
                    .await
                }
                None => Ok(Vec::new()),
            }
        };

        let (prefix_r, contains_r, similarity_r) =
            tokio::join!(prefix_arm, contains_arm, similarity_arm);

        // Hard-fail corner: the existing unit-pinned `join_text_arms`
        // (PERF-10 shape). The 4th slot is UNUSED — suggest has 3 arms, not
        // 4 — and passes an unselected `Ok(empty)` so it can neither select
        // nor error. The prefix arm is ALWAYS selected (`true`, not
        // `trgm_ok`): it is the anchor that carries the dead-pool hard-fail
        // (see the PERF-14 record), mirroring `search()`'s always-selected
        // FTS arm.
        let [prefix_rows, contains_rows, similarity_rows, _] = join_text_arms([
            (true, prefix_r),
            (sq_contains.is_some() && trgm_ok, contains_r),
            (sq_similarity.is_some() && trgm_ok, similarity_r),
            (false, Ok(Vec::new())),
        ])?;

        let prefix: Vec<SearchResult> = prefix_rows.iter().map(row_to_result).collect();
        let others: Vec<SearchResult> = contains_rows
            .iter()
            .chain(similarity_rows.iter())
            .map(row_to_result)
            .collect();

        Ok(merge_suggest(prefix, others, limit))
    }
}

/// One concurrent text arm: check out a pool connection, run the arm SQL,
/// return it to the pool the moment the query finishes (H2: no connection
/// is ever held across the embed). A CHECKOUT failure is returned to the
/// caller — `search()`/`suggest()` — (which decides the hard-fail corner
/// across the arm set); an arm QUERY failure soft-fails to empty inside
/// [`run_sql_on`], as before.
///
/// `gate` is the engine's arm backpressure gate (see `SearchEngine::arm_gate`):
/// the permit is taken before the checkout and held only across the
/// checkout+query span, so concurrent fan-outs queue for pool capacity
/// instead of exhausting it. The acquire itself is deadline-bounded
/// (`ARM_GATE_ACQUIRE_TIMEOUT`): on timeout the arm fails like a checkout
/// failure, so an overloaded search 503s fast instead of stalling
/// unboundedly in the pre-gate queue.
async fn run_text_arm(
    pool: &Pool,
    gate: &tokio::sync::Semaphore,
    sq: &SqlQuery,
    what: &str,
    site: &'static str,
    branch: &'static str,
    degradation: &crate::health::DegradationTracker,
) -> std::result::Result<Vec<SearchRow>, sqlx::Error> {
    // Arm gate first: backpressure (a permit frees when the query below
    // finishes and the connection returns to the pool). The acquire is
    // deadline-bounded (`ARM_GATE_ACQUIRE_TIMEOUT`) — on timeout fail like
    // a checkout failure so `join_text_arms` counts it and the request
    // 503s fast under overload instead of stalling in the pre-gate queue.
    let _permit = match tokio::time::timeout(ARM_GATE_ACQUIRE_TIMEOUT, gate.acquire()).await {
        Ok(p) => p,
        Err(_) => {
            return Err(sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("arm gate permit wait exceeded {ARM_GATE_ACQUIRE_TIMEOUT:?}"),
            )));
        }
    };
    // `acquire_timed`: explicit checkout behind the /diagnostic
    // checkout-wait metric (Architecture M1), one label per arm.
    let mut client = crate::db::pool::acquire_timed(pool, site).await?;
    Ok(run_sql_on(&mut *client, sq, what, degradation, branch).await)
}

/// Decide the hard-fail corner of the concurrent text arms (PERF-10,
/// 2026-09-18 decision) and hand back the rows. `arms` is the
/// (selected, checkout+query result) state of each text arm, consumed in
/// arm order (fts, prefix, contains, similarity).
///
/// Returns `Err(e)` — the first errored arm's checkout error, moved out
/// (`sqlx::Error` is not `Clone`) — when the search must hard-fail: at
/// least one arm is selected AND every selected arm failed to CHECK OUT
/// (a dead/exhausted pool must never surface as a silent empty result; this
/// preserves the old sequential DB-arm checkout failure). Otherwise
/// `Ok(rows)`: one `Vec<SearchRow>` per arm in arm order, a failed arm
/// contributing its soft-failed empty vec (per-arm soft-fail).
///
/// Pure over its inputs (no pool/DB access), so the corner is unit-pinned.
fn join_text_arms(
    arms: [(bool, std::result::Result<Vec<SearchRow>, sqlx::Error>); 4],
) -> std::result::Result<[Vec<SearchRow>; 4], sqlx::Error> {
    let mut selected_any = false;
    let mut checked_out_any = false;
    let mut first_err: Option<sqlx::Error> = None;
    let mut rows = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    for (i, (selected, res)) in arms.into_iter().enumerate() {
        if !selected {
            continue;
        }
        selected_any = true;
        match res {
            Ok(r) => {
                checked_out_any = true;
                rows[i] = r;
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    if selected_any && !checked_out_any {
        // Invariant: ≥1 selected arm and none checked out ⇒ ≥1 selected arm
        // errored ⇒ `first_err` was captured. Pinned by
        // `checkout_hard_fail_when_every_selected_text_arm_fails`.
        return match first_err {
            Some(e) => Err(e),
            None => unreachable!("hard-fail corner implies an errored selected arm"),
        };
    }
    Ok(rows)
}

/// The constructed retrieval arms of one `search()` call (returned by
/// `SearchEngine::build_search_arms`, consumed by its concurrent fan-out):
/// the FTS/trgm branch SQL, the pre-built vector arm, and the `pg_trgm`
/// probe state.
struct SearchArms<'a> {
    /// Q0: full-text arm SQL (`None` when the mode excludes FTS).
    fts_sq: Option<SqlQuery>,
    /// Q1: trgm prefix arm SQL (`None` when the trgm arms are off for the
    /// mode or the query length).
    sq_prefix: Option<SqlQuery>,
    /// Q2: trgm contains arm SQL (gated like the prefix arm).
    sq_contains: Option<SqlQuery>,
    /// Q3: trgm similarity arm SQL (gated like the prefix arm).
    sq_similarity: Option<SqlQuery>,
    /// The vector (embed + ANN seek) arm, run in the same `tokio::join!`.
    vector_arm: VectorEmbedArm<'a>,
    /// Whether the `pg_trgm` extension is live (WI-37 probe, taken before
    /// the fan-out so the arms' selected state is known up front); `false`
    /// soft-disables the three trgm arms even where their SQL is built.
    trgm_ok: bool,
}

/// The vector (semantic) arm of [`SearchEngine::search`]: the embed HTTP
/// call plus the ANN seek, extracted from the join so `search()` reads
/// uniformly as build branch queries → run branches (concurrently) → merge.
///
/// PERF-10 (2026-09-18): the arm now spans the whole vector branch —
/// embed, then the ANN seek on its own pool checkout — and runs
/// CONCURRENTLY with the text arms in the same `tokio::join!`.
///
/// `run()` resolves the engine's cached embed client for this request's
/// `fingerprint` (via `embed_client_with`, which rebuilds it only on a
/// settings change), embeds `query`, records `vector_embed`
/// success/failure on the engine's degradation tracker (WI-5), and returns
/// the `format_vector`-formatted vector string. Returns `None` when the
/// branch is disabled (`enabled == false`) or unconfigured, or on a failed
/// call (warned, degrades this branch only). An `Ok` response with **zero**
/// embeddings (the provider answered `{"data": []}`) is likewise recorded as
/// a `vector_embed` failure and returns `None` — see
/// [`vector_from_response`]. Only on `Some` does the arm proceed to the ANN
/// seek, which soft-fails to empty (warn + no rows) on a checkout failure —
/// exactly the behavior the old post-join ANN seek had.
///
/// H2 (preserved): the EMBED itself holds no pool connection; the ANN seek
/// checks out only after the embed has resolved, never across it.
struct VectorEmbedArm<'a> {
    /// The engine whose cached embed client, settings (client-rebuild path),
    /// and degradation tracker the arm touches — nothing else.
    engine: &'a SearchEngine,
    /// The search-wide settings snapshot (PERF-13: built once per `search()`
    /// call and shared across every arm) — source of the cache key's
    /// model/dimension and of the ANN filters/limit/weight.
    snap: Arc<SearchParamsSnapshot>,
    /// Settings fingerprint computed once per request (`embed_fingerprint`).
    fingerprint: String,
    /// The query to embed (moved into the join — runs concurrently with the
    /// text arms).
    query: String,
    /// Whether the vector branch runs at all (the mode + embedding-enabled
    /// gate computed in `search()`); `false` skips the embed HTTP entirely.
    enabled: bool,
    /// ANN seek filter: restrict to one ZIM name.
    ann_zim: Option<&'a str>,
    /// ANN seek filter: restrict to one language code.
    ann_lang: Option<&'a str>,
    /// ANN seek top-k (`vector_fetch_limit(fetch, filtered)` — the
    /// multiplier + cap interaction is documented there).
    ann_limit: i32,
    /// ANN seek score weight (the snapshot's `vector_weight`).
    ann_weight: f64,
}

impl<'a> VectorEmbedArm<'a> {
    /// Run the whole vector arm: embed (cached client → cache check → 3
    /// s-timeout HTTP → `vector_from_response`), then the ANN seek on a
    /// fresh pool checkout. Returns the arm's rows — empty on any failure,
    /// the per-arm soft-fail contract.
    ///
    /// Cache: a bounded FIFO of `(model, dimension, trimmed_query) → Vec<f32>`
    /// avoids the HTTP round-trip on repeated searches (the dominant p95 cost
    /// for hybrid/None modes). Only successful embeddings are cached.
    ///
    /// Timeout: `SEARCH_EMBED_TIMEOUT` (3 s) wraps the HTTP call so a slow
    /// embed API cannot stall interactive search; the vector branch degrades
    /// to empty and FTS+trgm still answer. The batch pipeline is unaffected
    /// (its client keeps the `embedding.timeout_secs` default of 60 s).
    async fn run(self) -> Vec<SearchRow> {
        let Some(vec_str) = self.embed_query().await else {
            return Vec::new();
        };
        // ANN seek — own checkout, taken only AFTER the embed has resolved
        // (H2). A checkout failure degrades this arm only (warn + empty),
        // matching the old post-join ANN seek. `acquire_timed`: explicit
        // checkout behind the /diagnostic checkout-wait metric (M1).
        let sq = vector_sql(
            &vec_str,
            self.ann_zim,
            self.ann_lang,
            self.ann_limit,
            self.ann_weight,
        );
        debug_assert!(sq.placeholder_count() == sq.params.len());
        // Arm gate (see `SearchEngine::arm_gate`): the ANN seek is the
        // fifth concurrent checkout of a hybrid search — it takes a permit
        // like the text arms so the fan-out cannot exhaust the pool.
        // Deadline-bounded like the text arms: on timeout this arm
        // soft-fails to empty, matching the arm's checkout-failure
        // contract (warn + empty).
        let _permit =
            match tokio::time::timeout(ARM_GATE_ACQUIRE_TIMEOUT, self.engine.arm_gate.acquire())
                .await
            {
                Ok(p) => p,
                Err(_) => {
                    tracing::warn!(
                        "vector search skipped for this query: arm gate permit wait exceeded \
                     {ARM_GATE_ACQUIRE_TIMEOUT:?} (search overload)"
                    );
                    return Vec::new();
                }
            };
        match crate::db::pool::acquire_timed(&self.engine.pool, "search_vector_ann").await {
            Ok(mut client) => {
                run_sql_on(
                    &mut *client,
                    &sq,
                    "vector search",
                    &self.engine.degradation,
                    "vector_ann",
                )
                .await
            }
            Err(e) => {
                tracing::warn!("vector search disabled for this query: {e}");
                Vec::new()
            }
        }
    }

    /// The EMBED half of the arm (never touches the pool): cached client →
    /// cache check → embed (3 s timeout) → `format_vector`, with the
    /// `vector_embed` success/failure degradation recording.
    async fn embed_query(&self) -> Option<String> {
        if !self.enabled {
            return None;
        }
        let ec = match self.engine.embed_client_with(&self.fingerprint).await {
            Some(c) => c,
            None => return None,
        };
        // PERF-13: model/dimension come from the shared search snapshot, so
        // the cache key can't disagree with the fingerprint (computed from
        // the same snapshot) across a concurrent settings write. The key
        // format itself lives in `query_cache_key` (the one checkable place).
        let cache_key = query_cache_key(
            &self.snap.embed_model,
            self.snap.embed_dimension,
            &self.query,
        );
        // Check the FIFO cache (short lock, no await while held).
        // LINT-3: intentional panic-on-poisoned-lock idiom.
        #[allow(clippy::expect_used)]
        let cached = {
            let mut g = self
                .engine
                .query_embed_cache
                .lock()
                .expect("query embed cache mutex poisoned");
            g.get(&cache_key).cloned()
        };
        if let Some(vec) = cached {
            tracing::debug!(
                "search embed cache hit (model={}, dim={}, query_len={})",
                self.snap.embed_model,
                self.snap.embed_dimension,
                self.query.len()
            );
            return Some(format_vector(&vec));
        }
        // Cache miss: embed with a short timeout so a slow API cannot stall
        // the interactive search. The batch pipeline (auto_loop/pipeline) is
        // unaffected — it uses the client-level `embedding.timeout_secs`.
        let query_owned = self.query.clone();
        let embed_result =
            tokio::time::timeout(SEARCH_EMBED_TIMEOUT, ec.embed(&[query_owned])).await;
        match embed_result {
            Ok(Ok(vecs)) => {
                // Cache the successful embedding (only non-empty vectors are
                // meaningful; `vector_from_response` handles the empty case).
                if let Some(first) = vecs.first() {
                    if !first.is_empty() {
                        // LINT-3: intentional panic-on-poisoned-lock idiom.
                        #[allow(clippy::expect_used)]
                        let mut g = self
                            .engine
                            .query_embed_cache
                            .lock()
                            .expect("query embed cache mutex poisoned");
                        g.insert(cache_key, first.clone());
                    }
                }
                vector_from_response(&self.engine.degradation, vecs)
            }
            Ok(Err(e)) => {
                self.engine.degradation.record_failure("vector_embed");
                tracing::warn!("vector search disabled for this query: {e}");
                None
            }
            Err(_) => {
                // Timeout elapsed: degrade the vector branch. FTS+trgm still
                // answer, so the overall search is not affected.
                self.engine.degradation.record_failure("vector_embed");
                tracing::debug!(
                    "search embed timed out after {:?} — vector branch degraded",
                    SEARCH_EMBED_TIMEOUT
                );
                None
            }
        }
    }
}

/// Decide the vector-branch outcome from a *successful* embed response,
/// recording `vector_embed` on the degradation tracker (WI-5).
///
/// A response with **zero** embeddings is a FAILURE, not a success:
/// `EmbedClient::embed` returns `Ok(vec![])` for a `{"data": []}` provider
/// response (the index check is vacuous on an empty slice), and recording a
/// success would leave the tracker reporting HEALTHY while the vector branch
/// is silently off for the query — the same 0≠n reason the embed pipeline's
/// `store_guard` rejects count mismatches. Extracted from
/// [`VectorEmbedArm::run`] so the decision + degradation recording is
/// unit-testable without HTTP.
fn vector_from_response(
    degradation: &crate::health::DegradationTracker,
    vecs: Vec<Vec<f32>>,
) -> Option<String> {
    if vecs.is_empty() {
        degradation.record_failure("vector_embed");
        tracing::warn!(
            "vector search disabled for this query: embed provider returned an empty embedding \
            (no vectors in the response)"
        );
        return None;
    }
    degradation.record_success("vector_embed");
    vecs.first().map(|v| format_vector(v))
}

/// Pre-merge dedup for the trgm arms: **first-wins by arm order** (prefix →
/// contains → similarity), so a duplicate article id keeps the row from the
/// EARLIEST arm — typically the prefix arm's row, even if a later arm scored
/// it higher. This asymmetry against [`merge_results`], whose final dedup
/// keeps the HIGHEST score, is deliberate (prefix matches are generally the
/// most relevant — the old single-query semantics). A change to
/// highest-score-wins here must be deliberate; the behavior is pinned by
/// `trgm_pre_merge_dedup_first_wins_by_arm_order`.
fn dedup_trgm_by_first(rows: impl Iterator<Item = SearchRow>) -> Vec<SearchRow> {
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut out: Vec<SearchRow> = Vec::new();
    for row in rows {
        if seen.insert(row.0) {
            out.push(row);
        }
    }
    out
}

/// Query on a *shared* pooled connection, warn-and-empty on failure (H3):
/// the same per-branch degradation as the old per-branch pool-get, but
/// without taking a second pool connection — one failed branch degrades to
/// an empty contribution rather than failing the whole search. `pub` for the
/// soft-fail integration test.
///
/// The executor bound is a plain `Executor<'e>` (not HRTB `for<'c>`): the
/// sqlx build in use only implements `Executor` for `&'e mut PgConnection` /
/// `&'e Pool` for the specific borrow lifetime, so an HRTB bound cannot be
/// satisfied by a pooled-connection deref (`&mut *conn`).
pub async fn run_sql_on<'e, E>(
    client: E,
    sq: &SqlQuery,
    what: &str,
    degradation: &crate::health::DegradationTracker,
    branch: &'static str,
) -> Vec<SearchRow>
where
    E: Executor<'e, Database = sqlx::Postgres>,
{
    // sqlx 0.9: runtime SQL must be wrapped in `AssertSqlSafe` (the `db::raw`
    // helpers are the central audit point; this hybrid branch query cannot go
    // through them, so it asserts itself).
    // RAW-OK: dynamic hybrid SQL + $n binds — unexpressible via db::raw.
    let mut query = sqlx::query_as::<_, SearchRow>(sqlx::AssertSqlSafe(sq.sql.as_str()));
    for p in &sq.params {
        query = query.bind(p);
    }
    match query.fetch_all(client).await {
        Ok(rows) => {
            // BUG-B3: record success even on zero rows — a branch that
            // *recovers* with a legitimately empty result set must clear
            // its degradation state; the old `!rows.is_empty()` guard kept
            // a recovered zero-row branch stuck in "degraded" forever.
            degradation.record_success(branch);
            rows
        }
        Err(e) => {
            degradation.record_failure(branch);
            tracing::warn!("{what} query failed: {e}");
            Vec::new()
        }
    }
}

fn row_to_result(row: &SearchRow) -> SearchResult {
    SearchResult {
        id: row.0,
        zim_id: row.1,
        path: row.2.clone(),
        title: row.3.clone(),
        snippet: row.4.clone(),
        content_preview: row.5.clone(),
        language: row.6.clone(),
        zim_name: row.7.clone(),
        score: row.8,
    }
}

/// Merge full-text, trigram and vector results into a single de-duplicated,
/// score-ordered list. Dedup by `articles.id` (rows from the FTS/trgm/vector
/// arms are joined on id; equal-score ties keep the first arm's row).
/// Applies `offset` then `limit`.
///
/// PERF L2 (2026-09-21, evaluated — no change): the materialization peak is
/// deliberately bounded at 3×SEARCH_FETCH_HARD_CAP rows in the absolute
/// corner (offset=5000, limit=500 ≈ 20 MB, once per request) — every arm's
/// SQL is already `LIMIT branch_fetch_limit(limit, offset)` /
/// `vector_fetch_limit` (capped at SEARCH_FETCH_HARD_CAP), the trgm group
/// arrives pre-deduped (fixed merge positions), and the scan below stops at
/// `limit + offset` distinct ids (the provable minimum for the page). A
/// k-way heap merge to avoid the `all` concat was considered and rejected —
/// a large refactor for a bounded transient, zero correctness gain; see the
/// "Closed optimizations" note in docs/perf-notes.md.
fn merge_results(
    fts: Vec<SearchResult>,
    trgm: Vec<SearchResult>,
    vector: Vec<SearchResult>,
    limit: usize,
    offset: usize,
) -> Vec<SearchResult> {
    let by_score_desc = |a: &SearchResult, b: &SearchResult| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    };
    let mut all = fts;
    all.extend(trgm);
    all.extend(vector);
    all.sort_by(by_score_desc);

    let mut merged: Vec<SearchResult> = Vec::new();
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();

    for next in all {
        if merged.len() >= limit + offset {
            break;
        }
        // `insert` returns true only when the key was newly added → skip dupes.
        // `id` is the `articles` PK, globally unique across all three engines,
        // so it is the canonical dedup key (and avoids cloning `path`).
        if seen.insert(next.id) {
            merged.push(next);
        }
    }

    merged.into_iter().skip(offset).take(limit).collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::sql::{escape_like, SEARCH_FETCH_HARD_CAP};
    use super::*;

    use crate::settings::KEY_SEARCH_DEFAULT_LIMIT;

    fn mk(id: i64, zim_id: i32, path: &str, score: f64) -> SearchResult {
        SearchResult {
            id,
            zim_id,
            path: path.to_string(),
            title: path.to_string(),
            snippet: String::new(),
            content_preview: None,
            score,
            language: "en".to_string(),
            zim_name: "test".to_string(),
        }
    }

    #[test]
    fn known_modes_cover_the_sql_builder_modes() {
        // Arch M1 (2026-12): `KNOWN_MODES` is the single known-mode source
        // of truth. Set-equality with the SQL builder side: the mode
        // spellings `build_search_arms` distinguishes via its `matches!`
        // arms are exactly `KNOWN_MODES` minus `hybrid` (the builder's
        // `None` default IS the hybrid profile; `hybrid` is its explicit
        // spelling at the HTTP layer — the builder never sees the literal).
        // The builder side is transcribed here because the builder keeps
        // its exhaustive match-arm shape by design; a mode added to one
        // side but not the other fails this test instead of silently
        // 400-ing at the HTTP layer (or silently behaving like `hybrid`
        // inside the builder).
        let builder_side: std::collections::BTreeSet<&str> =
            ["fts", "trgm", "fuzzy", "prefix", "vector", "semantic"]
                .into_iter()
                .collect();
        let known: std::collections::BTreeSet<&str> = KNOWN_MODES.iter().copied().collect();
        let mut known_without_hybrid = known.clone();
        known_without_hybrid.remove("hybrid");
        assert_eq!(
            known_without_hybrid, builder_side,
            "KNOWN_MODES minus `hybrid` must equal the SQL builder's mode set"
        );
        assert!(
            known.contains("hybrid"),
            "`hybrid` must be accepted as the explicit spelling of the hybrid profile"
        );
    }

    #[tokio::test]
    async fn search_reads_settings_from_one_snapshot() {
        use crate::settings::{default_settings, SettingsCache};
        let pool = crate::testing::dead_pool();
        let mut map = default_settings();
        map.insert(KEY_SEARCH_DEFAULT_LIMIT.into(), serde_json::json!(7));
        let settings =
            SettingsCache::new_with_map(pool.clone(), map, std::collections::HashMap::new());
        let engine =
            SearchEngine::new(pool, settings, crate::health::DegradationTracker::default());
        // The search path reads all settings through one snapshot; a mutated
        // key flows into it. (A dead pool soft-fails `search()` to Err, so we
        // assert the snapshot directly rather than the result rows.)
        let snap = engine.settings.search_params_snapshot();
        assert_eq!(
            snap.default_limit, 7,
            "mutated default_limit flows into the snapshot"
        );
        let res = engine
            .search(
                "hello",
                &SearchParams {
                    zim: None,
                    language: None,
                    mode: Some("fts"),
                    limit: None,
                    offset: None,
                    highlight: true,
                },
            )
            .await;
        assert!(res.is_err(), "dead pool → search() soft-fails to Err");
    }

    #[tokio::test]
    async fn ensure_trgm_soft_fails_without_caching_on_dead_pool() {
        // 2026-10 review follow-up (renamed from
        // `ensure_trgm_soft_fails_and_caches_on_dead_pool`): a probe CHECKOUT
        // failure is a POOL problem, not a missing extension — it must not
        // be cached for the 60 s TTL nor recorded as a `pg_trgm_probe`
        // failure (that signal means "extension absent").
        use crate::settings::{default_settings, SettingsCache};
        let pool = crate::testing::dead_pool();
        let settings = SettingsCache::new_with_map(
            pool.clone(),
            default_settings(),
            std::collections::HashMap::new(),
        );
        let engine =
            SearchEngine::new(pool, settings, crate::health::DegradationTracker::default());
        // Dead pool → the probe CHECKOUT fails → `false` for this request
        // only: nothing is cached, so every call re-probes.
        assert!(!engine.ensure_trgm().await);
        assert!(
            engine.trgm_ready.lock().unwrap().is_none(),
            "a failed probe checkout must not populate the trgm cache"
        );
        assert!(
            !engine.ensure_trgm().await,
            "second call re-probes (no cached `false` to reuse)"
        );
        // Degradation tracker: the only public read is `degraded_snapshot`
        // (branches with ≥3 consecutive failures — no per-branch count
        // getter exists). A probe checkout failure never reaches
        // `trgm_store`, so no `pg_trgm_probe` entry may exist after three
        // re-probing calls — and if a regression ever recorded each failed
        // checkout (nothing caches now to suppress re-probes), this third
        // call would be the one crossing the ≥3 threshold and surfacing it
        // here.
        let _ = engine.ensure_trgm().await;
        let degraded = engine.degradation.degraded_snapshot();
        assert!(
            !degraded.iter().any(|(branch, _)| branch == "pg_trgm_probe"),
            "a probe CHECKOUT failure must not record a `pg_trgm_probe` failure"
        );
    }

    #[test]
    fn dedups_by_zim_path_keeps_highest_score() {
        // Same article from both engines; the higher score should win.
        let out = merge_results(
            vec![mk(1, 1, "A/Paris", 0.9)],
            vec![mk(1, 1, "A/Paris", 0.4)],
            vec![],
            10,
            0,
        );
        assert_eq!(out.len(), 1);
        assert!((out[0].score - 0.9).abs() < f64::EPSILON);

        // Reversed: trgm has the higher score this time.
        let out = merge_results(
            vec![mk(1, 1, "A/Paris", 0.4)],
            vec![mk(1, 1, "A/Paris", 0.9)],
            vec![],
            10,
            0,
        );
        assert_eq!(out.len(), 1);
        assert!((out[0].score - 0.9).abs() < f64::EPSILON);
    }

    #[test]
    fn dedups_across_three_engines() {
        // Same article from all three engines; highest score wins, one entry kept.
        let out = merge_results(
            vec![mk(1, 1, "A/Paris", 0.5)],
            vec![mk(1, 1, "A/Paris", 0.9)],
            vec![mk(1, 1, "A/Paris", 0.7)],
            10,
            0,
        );
        assert_eq!(out.len(), 1);
        assert!((out[0].score - 0.9).abs() < f64::EPSILON);

        // Vector is the highest this time.
        let out = merge_results(
            vec![mk(1, 1, "A/Paris", 0.5)],
            vec![mk(1, 1, "A/Paris", 0.6)],
            vec![mk(1, 1, "A/Paris", 0.95)],
            10,
            0,
        );
        assert_eq!(out.len(), 1);
        assert!((out[0].score - 0.95).abs() < f64::EPSILON);
    }

    #[test]
    fn interleaves_by_score_desc() {
        let fts = vec![mk(1, 1, "a", 1.0), mk(2, 1, "c", 0.3)];
        let trgm = vec![mk(3, 2, "b", 0.7)];
        let vec_ = vec![mk(4, 3, "d", 0.85)];
        let out = merge_results(fts, trgm, vec_, 10, 0);
        let paths: Vec<&str> = out.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(paths, vec!["a", "d", "b", "c"]);
    }

    #[test]
    fn applies_offset_and_limit() {
        let fts = vec![
            mk(1, 1, "a", 4.0),
            mk(2, 1, "b", 3.0),
            mk(3, 1, "c", 2.0),
            mk(4, 1, "d", 1.0),
        ];
        let out = merge_results(fts, vec![], vec![], 2, 1);
        let paths: Vec<&str> = out.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(paths, vec!["b", "c"]);
    }

    #[test]
    fn offset_past_end_returns_empty() {
        let out = merge_results(vec![mk(1, 1, "a", 1.0)], vec![], vec![], 10, 5);
        assert!(out.is_empty());
    }

    #[test]
    fn trgm_pre_merge_dedup_first_wins_by_arm_order() {
        // Pin the PRE-merge trgm dedup: rows arrive in arm order prefix →
        // contains → similarity, and a duplicate id keeps the EARLIEST
        // arm's row even though a later arm scored it higher. (merge_results
        // dedups by highest score instead — see
        // dedups_by_zim_path_keeps_highest_score.)
        let row = |id: i64, score: f64| {
            (
                id,
                1,
                "A/Paris".to_string(),
                "Paris".to_string(),
                String::new(),
                None,
                "en".to_string(),
                "zim".to_string(),
                score,
            )
        };
        let out = dedup_trgm_by_first(vec![row(7, 0.4), row(7, 0.9), row(8, 0.5)].into_iter());
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].0, 7);
        assert!(
            (out[0].8 - 0.4).abs() < f64::EPSILON,
            "prefix arm's (lower) row wins, not the similarity arm's 0.9"
        );
        assert_eq!(out[1].0, 8, "a distinct id survives");
    }

    #[test]
    fn vector_from_response_empty_records_failure() {
        let tracker = crate::health::DegradationTracker::default();
        // Three empty responses → the branch is degraded and reported.
        for _ in 0..3 {
            assert!(
                vector_from_response(&tracker, Vec::new()).is_none(),
                "zero-embedding response must yield no vector"
            );
        }
        let degraded = tracker.degraded_snapshot();
        assert!(
            degraded
                .iter()
                .any(|(name, count)| name == "vector_embed" && *count == 3),
            "empty embed response must be recorded as a vector_embed failure: {degraded:?}"
        );
    }

    #[test]
    fn vector_from_response_non_empty_records_success() {
        let tracker = crate::health::DegradationTracker::default();
        // A fresh failure streak is cleared by a real (non-empty) response.
        tracker.record_failure("vector_embed");
        tracker.record_failure("vector_embed");
        tracker.record_failure("vector_embed");
        assert!(!tracker.degraded_snapshot().is_empty());
        let out = vector_from_response(&tracker, vec![vec![0.1, 0.2]]);
        assert_eq!(out.as_deref(), Some("[0.1000000,0.2000000]"));
        assert!(
            tracker.degraded_snapshot().is_empty(),
            "non-empty response must record success and clear the failure count"
        );
    }

    #[test]
    fn cross_zim_same_path_dedup_by_id() {
        // Two genuinely distinct articles (different `articles` PKs) that share
        // a path across ZIMs both survive — `id` is the dedup key, not path.
        let out = merge_results(
            vec![mk(10, 1, "A/Paris", 0.9)],
            vec![mk(20, 2, "A/Paris", 0.8)],
            vec![],
            10,
            0,
        );
        assert_eq!(out.len(), 2);

        // The same `id` (a true duplicate from two engines) dedups to one.
        let out = merge_results(
            vec![mk(10, 1, "A/Paris", 0.9)],
            vec![mk(10, 2, "A/Paris", 0.8)],
            vec![],
            10,
            0,
        );
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn empty_inputs_return_empty() {
        assert!(merge_results(vec![], vec![], vec![], 10, 0).is_empty());
    }

    #[test]
    fn escape_like_table() {
        let cases = [
            ("", ""),
            ("hello", "hello"),
            ("100%", "100\\%"),
            ("under_score", "under\\_score"),
            ("back\\slash", "back\\\\slash"),
            ("a%b_c\\", "a\\%b\\_c\\\\"),
            ("%_%\\", "\\%\\_\\%\\\\"),
            ("café", "café"),
            ("日本語", "日本語"),
        ];
        for (input, expected) in cases {
            assert_eq!(escape_like(input), expected, "input: {input:?}");
        }
    }

    // m4 property test: ALL 1555 strings of length ≤ 4 over the alphabet
    // [a, '\\', '%', '_', 'é', '日'] (1 + 6 + 36 + 216 + 1296): (a) a local
    // `unescape` inverse round-trips every input, and (b) inputs free of the
    // three LIKE specials are left byte-identical (identity).
    #[test]
    fn escape_like_property_roundtrip_and_identity() {
        // Local inverse of `escape_like`: a backslash always escapes the
        // character immediately after it (in valid output that char is one
        // of the three specials), everything else is literal.
        fn unescape(escaped: &str) -> String {
            let mut out = String::new();
            let mut chars = escaped.chars();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    match chars.next() {
                        Some(esc) => out.push(esc),
                        None => out.push(c), // trailing lone backslash: not
                                             // producible by escape_like
                    }
                } else {
                    out.push(c);
                }
            }
            out
        }
        let alphabet: [char; 6] = ['a', '\\', '%', '_', 'é', '日'];
        for len in 0..=4usize {
            for i in 0..6usize.pow(len as u32) {
                let mut s = String::new();
                let mut v = i;
                for _ in 0..len {
                    s.push(alphabet[v % 6]);
                    v /= 6;
                }
                assert_eq!(unescape(&escape_like(&s)), s, "round-trip: {s:?}");
                let has_special = s.chars().any(|c| matches!(c, '\\' | '%' | '_'));
                if !has_special {
                    assert_eq!(escape_like(&s), s, "identity: {s:?}");
                }
            }
        }
    }

    // ── PERF-2 short-query trigram gate ──────────────────────────────────

    #[test]
    fn trgm_arms_enabled_matrix() {
        // <3 chars → contains/similarity arms off; >=3 → on.
        assert!(!trgm_arms_enabled(""));
        assert!(!trgm_arms_enabled("a"));
        assert!(!trgm_arms_enabled("ab"));
        assert!(trgm_arms_enabled("abc"));
        assert!(trgm_arms_enabled("abcd"));
        // Multi-byte counts by **chars**: "日" is 1 char (not 3 bytes).
        assert!(!trgm_arms_enabled("日"));
        assert!(!trgm_arms_enabled("日a"));
        assert!(trgm_arms_enabled("日ab"));
    }

    #[test]
    fn build_trgm_arms_short_query_prefix_only() {
        // 2-char query: prefix arm present, contains/similarity omitted.
        let (p, c, s) = build_trgm_arms(true, "ab", None, None, 20, 1.0, 0.3);
        assert!(p.is_some());
        assert!(c.is_none(), "2-char query must skip the contains arm");
        assert!(s.is_none(), "2-char query must skip the similarity arm");
        // The prefix arm's placeholder count must match its param count.
        let p = p.unwrap();
        assert_eq!(p.placeholder_count(), p.params.len());
    }

    #[test]
    fn build_trgm_arms_three_char_all_arms() {
        // 3-char query: all three arms present.
        let (p, c, s) = build_trgm_arms(true, "abc", None, None, 20, 1.0, 0.3);
        assert!(p.is_some());
        assert!(c.is_some(), "3-char query keeps the contains arm");
        assert!(s.is_some(), "3-char query keeps the similarity arm");
        for sq in [p.unwrap(), c.unwrap(), s.unwrap()] {
            assert_eq!(sq.placeholder_count(), sq.params.len());
        }
    }

    #[test]
    fn build_trgm_arms_disabled_mode_no_arms() {
        // run=false (fts/vector/semantic mode) → no trigram arms at all.
        let (p, c, s) = build_trgm_arms(false, "abc", None, None, 20, 1.0, 0.3);
        assert!(p.is_none());
        assert!(c.is_none());
        assert!(s.is_none());
    }

    // ── SQL builder placeholder-count tests ──────────────────────────────

    type FtsCase<'a> = (&'a str, bool, Option<&'a str>, Option<&'a str>, i32);

    #[test]
    fn fts_sql_placeholders() {
        let cases: Vec<FtsCase<'_>> = vec![
            ("query", false, None, None, 400),
            ("query", true, None, None, 400),
            ("query", false, Some("zim"), None, 400),
            ("query", false, None, Some("en"), 400),
            ("query", true, Some("zim"), Some("en"), 400),
        ];
        for (q, hl, zim, lang, lim) in cases {
            let sq = fts_sql(q, hl, zim, lang, lim, 1.0);
            sq.assert_placeholders_match();
            // $1 is always the query
            assert!(sq.sql.contains("$1"));
        }
    }

    #[test]
    fn trgm_prefix_sql_placeholders() {
        let cases: Vec<(Option<&str>, Option<&str>)> = vec![
            (None, None),
            (Some("zim"), None),
            (None, Some("en")),
            (Some("zim"), Some("en")),
        ];
        for (zim, lang) in cases {
            let sq = trgm_prefix_sql("alpine", zim, lang, 400, 1.0);
            sq.assert_placeholders_match();
            // Pattern is always the 2nd param (or 1st if no query, but query is always $1)
            assert!(
                sq.params[1].ends_with('%'),
                "prefix pattern should end with %: {}",
                sq.params[1]
            );
        }
    }

    #[test]
    fn trgm_contains_sql_placeholders() {
        let cases: Vec<(Option<&str>, Option<&str>)> = vec![
            (None, None),
            (Some("zim"), None),
            (None, Some("en")),
            (Some("zim"), Some("en")),
        ];
        for (zim, lang) in cases {
            let sq = trgm_contains_sql("alpine", zim, lang, 400, 1.0);
            sq.assert_placeholders_match();
            assert!(sq.params[1].starts_with('%') && sq.params[1].ends_with('%'));
        }
    }

    #[test]
    fn trgm_similarity_sql_placeholders() {
        let cases: Vec<(Option<&str>, Option<&str>)> = vec![
            (None, None),
            (Some("zim"), None),
            (None, Some("en")),
            (Some("zim"), Some("en")),
        ];
        for (zim, lang) in cases {
            let sq = trgm_similarity_sql("alpine", 0.3, zim, lang, 400, 1.0);
            sq.assert_placeholders_match();
            // BUG-1: executable, index-usable predicate (see the builder doc).
            assert!(sq.sql.contains("a.title_lower % $1"));
            assert!(sq
                .sql
                .contains("similarity(a.title_lower, $1) > $2::float8"));
        }
    }

    #[test]
    fn trgm_similarity_sql_live_predicate() {
        // BUG-1 regression pin (plan test `trgm_similarity_sql_typed_f32`,
        // adapted: `SqlQuery.params` stays the pub `Vec<String>` contract, so
        // the "typed bind" is the explicit `::float8` cast on the threshold).
        let sq = trgm_similarity_sql("alp", 0.5, None, Some("en"), 20, 0.5);
        // query, threshold, weight (Sec L1: bound, not interpolated), lang,
        // limit
        assert_eq!(sq.params.len(), 5);
        assert_eq!(sq.params[0], "alp");
        assert_eq!(sq.params[1], "0.5");
        assert!(
            sq.sql.contains("a.title_lower % $1"),
            "must use the index-usable % operator: {}",
            sq.sql
        );
        assert!(!sq.sql.contains("::text"));
        sq.assert_placeholders_match();
    }

    #[test]
    fn vector_sql_placeholders() {
        let cases: Vec<(Option<&str>, Option<&str>)> = vec![
            (None, None),
            (Some("zim"), None),
            (None, Some("en")),
            (Some("zim"), Some("en")),
        ];
        for (zim, lang) in cases {
            let sq = vector_sql("[0.1,0.2]", zim, lang, 400, 1.0);
            sq.assert_placeholders_match();
            assert!(sq.sql.contains("$1::vector"));
        }
    }

    #[test]
    fn vector_fetch_limit_scales_with_filters() {
        // Unfiltered: the classic fetch*2 over-fetch.
        assert_eq!(vector_fetch_limit(10, false), 20);
        assert_eq!(vector_fetch_limit(0, false), 0);
        // Filtered: ANN top-k is not filter-aware, so over-fetch 2× more.
        assert_eq!(vector_fetch_limit(10, true), 40);
        assert_eq!(vector_fetch_limit(0, true), 0);
        // Bounded by the caller: search clamps limit to SEARCH_HARD_LIMIT
        // before this, so no i32 overflow here.
        assert_eq!(vector_fetch_limit(SEARCH_HARD_LIMIT, true), 2000);
        // Deepest legal page: the multiplier no longer escapes the cap
        // (5500×4 = 22000 → 5500), keeping the ANN top-k bounded.
        assert_eq!(
            vector_fetch_limit(SEARCH_FETCH_HARD_CAP, true),
            SEARCH_FETCH_HARD_CAP as i32
        );
        assert_eq!(
            vector_fetch_limit(SEARCH_FETCH_HARD_CAP, false),
            SEARCH_FETCH_HARD_CAP as i32
        );
    }

    // ── Deep-paging fetch budget (regression: offset > ~3 pages → always []) ─

    #[test]
    fn fetch_hard_cap_is_max_offset_plus_max_limit() {
        // The cap must cover the deepest legal page exactly: the request
        // clamps (limit ≤ SEARCH_HARD_LIMIT, offset ≤ SEARCH_HARD_OFFSET),
        // and `merge_results` stops at `limit + offset` rows.
        assert_eq!(
            SEARCH_FETCH_HARD_CAP,
            SEARCH_HARD_OFFSET + SEARCH_HARD_LIMIT
        );
        assert_eq!(SEARCH_FETCH_HARD_CAP, 5500);
    }

    #[test]
    fn branch_fetch_limit_is_offset_aware_and_capped() {
        // Shallow page: fetch == limit + offset (supersedes the old flat
        // limit*2 — for offset=0 it is `limit`, and the post-dedup pool is
        // still the union of every branch's top-`limit` rows).
        assert_eq!(branch_fetch_limit(20, 0), 20);
        assert_eq!(branch_fetch_limit(20, 100), 120);
        // Deep page: the bug-hunt case — limit=20, offset=120 (> 5×limit)
        // must fetch 140 rows per branch, not 40.
        assert_eq!(branch_fetch_limit(20, 120), 140);
        // Deepest legal page hits the cap, and offsets past the clamp still
        // cannot push a branch past it.
        assert_eq!(branch_fetch_limit(500, 5000), 5500);
        assert_eq!(branch_fetch_limit(500, 999_999), 5500);
        assert_eq!(branch_fetch_limit(0, 0), 0);
    }

    /// Built-SQL pin (DB-free): each branch's LIMIT param is the caller-
    /// supplied fetch count verbatim — deep paging works iff `search()`
    /// passes the offset-aware fetch, which `branch_fetch_limit` pins and the
    /// live `search_deep_paging_*` integration test exercises end-to-end.
    #[test]
    fn branch_sql_limit_is_the_fetch_count_verbatim() {
        for sq in [
            fts_sql("deep", false, None, None, 140, 1.0),
            trgm_prefix_sql("deep", None, None, 140, 1.0),
            trgm_contains_sql("deep", None, None, 140, 1.0),
            trgm_similarity_sql("deep", 0.3, None, None, 140, 1.0),
        ] {
            assert!(
                sq.sql
                    .ends_with(&format!("LIMIT ${}::int8", sq.params.len())),
                "LIMIT must be the final (param) placeholder: {}",
                sq.sql
            );
            assert_eq!(sq.params.last().unwrap(), "140");
            sq.assert_placeholders_match();
        }
    }

    /// Determinism pin (DB-free): every score branch orders by
    /// `(score DESC, a.id)` so equal-score rows keep a stable order across
    /// requests and page boundaries can't skip/duplicate rows.
    #[test]
    fn score_branches_order_by_score_then_id() {
        let branch_sqls = [
            fts_sql("deep", false, None, None, 40, 1.0),
            trgm_prefix_sql("deep", None, None, 40, 1.0),
            trgm_contains_sql("deep", None, None, 40, 1.0),
            trgm_similarity_sql("deep", 0.3, None, None, 40, 1.0),
        ];
        for sq in branch_sqls {
            assert!(
                sq.sql.contains("ORDER BY score DESC, a.id"),
                "missing a.id tiebreaker: {}",
                sq.sql
            );
            sq.assert_placeholders_match();
        }
    }

    /// Determinism pin (DB-free) for the vector branch: the INNER query keeps
    /// the pure ANN ordering (a secondary key there would defeat the top-k
    /// index seek), and the OUTER wrapper adds the `(score DESC, id)`
    /// tiebreaker over the fetched rows only.
    #[test]
    fn vector_sql_ann_inner_order_with_deterministic_outer_sort() {
        for (zim, lang) in [(None, None), (Some("zim"), Some("en"))] {
            let sq = vector_sql("[0.1,0.2]", zim, lang, 140, 1.0);
            // Inner ANN ordering intact (index-usable, top-k seek preserved).
            assert!(
                sq.sql.contains("ORDER BY a.embedding <=> $1::vector LIMIT"),
                "inner ANN order must remain a pure top-k: {}",
                sq.sql
            );
            // Outer deterministic re-sort over the fetched rows, with its own
            // LIMIT param (so `params` grew by one vs the inner shape).
            assert!(
                sq.sql.contains("ORDER BY s.score DESC, s.id LIMIT"),
                "outer id tiebreaker missing: {}",
                sq.sql
            );
            assert!(
                sq.sql.starts_with("SELECT * FROM ("),
                "must wrap the ANN query: {}",
                sq.sql
            );
            assert_eq!(
                sq.params.last().unwrap(),
                "140",
                "outer LIMIT = same fetch count"
            );
            sq.assert_placeholders_match();
        }
    }

    /// Deep paging through `merge_results`: with a pool as deep as
    /// `limit + offset` (what the offset-aware branch fetch now provides),
    /// a page past 5×limit still serves real rows (DB-free half of the
    /// regression; the DB-gated half is
    /// `search_deep_paging_...` in tests/integration/search.rs).
    #[test]
    fn merge_results_serves_deep_page_from_full_pool() {
        let pool: Vec<SearchResult> = (1..=130)
            .map(|i| mk(i as i64, 1, &format!("A/probe_{i}"), i as f64))
            .collect();
        // offset 120 > 5×limit (100): the old limit*2 pool (≤ 40 rows for
        // limit=20) returned [] here; the full pool must return the tail.
        let out = merge_results(pool.clone(), vec![], vec![], 20, 120);
        assert_eq!(out.len(), 10, "page 7 of 130 rows (limit 20) → 10 rows");
        // Highest scores win the score-desc merge, so the deep page is the
        // lowest-scored tail: ids 10..=1 (score-descending order).
        let ids: Vec<i64> = out.iter().map(|r| r.id).collect();
        assert_eq!(ids, (1..=10).rev().collect::<Vec<_>>());
        // Deepest legal page: offset 5000, limit 500, pool of exactly
        // limit+offset rows → 500 rows back.
        let big: Vec<SearchResult> = (1..=5501).map(|i| mk(i as i64, 1, "x", 0.0)).collect();
        let out = merge_results(big, vec![], vec![], 500, 5000);
        assert_eq!(out.len(), 500, "deepest legal page is satisfiable");
    }

    #[test]
    fn merge_suggest_prefix_first_then_similarity_desc_truncated() {
        // mk() shares id 0, but we need distinct ids — build directly.
        let s = |path: &str, score: f64, id: i64| SearchResult {
            id,
            zim_id: 1,
            path: path.to_string(),
            title: path.to_string(),
            snippet: String::new(),
            content_preview: None,
            score,
            language: "en".to_string(),
            zim_name: "test".to_string(),
        };
        let out = merge_suggest(
            vec![s("A/apple pie", 0.5, 1), s("A/apples", 0.9, 2)],
            vec![
                s("A/green apple", 0.8, 3),
                s("A/apples", 0.99, 2), // dupe of prefix id 2 — prefix keeps the slot
            ],
            10,
        );
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].path, "A/apples"); // prefix, 0.9 (not the 0.99 dupe)
        assert_eq!(out[1].path, "A/apple pie"); // prefix, 0.5
        assert_eq!(out[2].path, "A/green apple"); // other group after all prefix

        // Truncation: limit 2 drops the last row (≤ limit guarantee).
        let out = merge_suggest(
            vec![s("A/apple pie", 0.5, 1), s("A/apples", 0.9, 2)],
            vec![s("A/green apple", 0.8, 3)],
            2,
        );
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn sql_builder_escape_interaction() {
        // Verify that special LIKE characters are escaped in trgm patterns
        let sq = trgm_prefix_sql("100%_test", None, None, 10, 1.0);
        assert_eq!(
            sq.params[1], "100\\%\\_test%",
            "pattern should escape % and _"
        );

        let sq = trgm_contains_sql("back\\slash", None, None, 10, 1.0);
        assert_eq!(
            sq.params[1], "%back\\\\slash%",
            "pattern should escape backslash"
        );

        // Unicode passes through unchanged
        let sq = trgm_prefix_sql("日本語", None, None, 10, 1.0);
        assert_eq!(sq.params[1], "日本語%");
    }

    // ── SEARCH_EMBED_TIMEOUT (search-path short timeout) ───────────────

    #[test]
    fn search_embed_timeout_is_three_seconds() {
        assert_eq!(SEARCH_EMBED_TIMEOUT, Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_degrades_slow_embed_to_elapsed() {
        // Verify the mechanism: a future that takes longer than
        // SEARCH_EMBED_TIMEOUT produces `Err(elapsed)` — which
        // `VectorEmbedArm::embed_query` maps to `None` (degraded vector
        // branch).
        let slow = tokio::time::sleep(Duration::from_secs(100));
        let result = tokio::time::timeout(SEARCH_EMBED_TIMEOUT, slow).await;
        assert!(
            result.is_err(),
            "a 100 s sleep must exceed the 3 s search timeout"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fast_embed_completes_before_timeout() {
        // A fast future (1 ms) completes well within the 3 s window.
        let fast = tokio::time::sleep(Duration::from_millis(1));
        let result = tokio::time::timeout(SEARCH_EMBED_TIMEOUT, fast).await;
        assert!(
            result.is_ok(),
            "a 1 ms future must complete before the 3 s timeout"
        );
    }

    // ── Query embed cache on SearchEngine ─────────────────────────────

    #[test]
    fn search_engine_initializes_query_embed_cache() {
        use crate::settings::{default_settings, SettingsCache};
        let pool = crate::testing::dead_pool();
        let settings = SettingsCache::new_with_map(
            pool.clone(),
            default_settings(),
            std::collections::HashMap::new(),
        );
        let engine =
            SearchEngine::new(pool, settings, crate::health::DegradationTracker::default());
        let cache = engine.query_embed_cache.lock().unwrap();
        assert_eq!(cache.len(), 0, "a fresh engine's cache is empty");
    }

    #[test]
    fn cache_key_includes_model_and_dimension() {
        // The PRODUCTION key format is `{model}|{dimension}|{trimmed_query}`
        // (see `query_cache_key`). Different model or dimension → different
        // key → no false hits. This pins the production fn directly (not a
        // local copy of the format string).
        assert_eq!(query_cache_key("nomic", 768, "hello"), "nomic|768|hello");
        assert_eq!(
            query_cache_key("bge-m3", 1024, "hello"),
            "bge-m3|1024|hello"
        );
        assert_ne!(
            query_cache_key("nomic", 768, "hello"),
            query_cache_key("nomic", 1024, "hello")
        );
        assert_ne!(
            query_cache_key("nomic", 768, "hello"),
            query_cache_key("bge-m3", 768, "hello")
        );
        // Whitespace is trimmed.
        assert_eq!(
            query_cache_key("nomic", 768, "  hello  "),
            query_cache_key("nomic", 768, "hello")
        );
        // Case is preserved (embedding models are case-sensitive).
        assert_ne!(
            query_cache_key("nomic", 768, "Hello"),
            query_cache_key("nomic", 768, "hello")
        );
    }

    // ── PERF-10 (2026-09-18): concurrent-arm checkout failure corner ──────

    #[test]
    fn checkout_hard_fail_when_every_selected_text_arm_fails() {
        let ok = || Ok::<Vec<SearchRow>, sqlx::Error>(Vec::new());
        let fail = || Err(sqlx::Error::Configuration("acquire timeout".into()));
        // Every selected arm failed to check out → hard-fail with the
        // checkout error (the old sequential DB-arm failure, preserved).
        assert!(
            join_text_arms([(true, fail()), (true, fail()), (false, ok()), (false, ok())]).is_err(),
            "all selected arms failed → hard-fail"
        );
        // No arm selected (vector-only search) → never a hard-fail: the
        // vector arm's ANN checkout soft-fails by contract.
        assert!(
            join_text_arms([
                (false, fail()),
                (false, fail()),
                (false, fail()),
                (false, fail())
            ])
            .is_ok(),
            "no selected arm → no hard-fail"
        );
        // Mixed: at least one arm checked out → the failed arm degrades to
        // empty (per-arm soft-fail), no hard-fail; rows keep arm order.
        let rows = join_text_arms([(true, ok()), (true, fail()), (false, ok()), (false, ok())])
            .expect("a checked-out arm → per-arm soft-fail, no hard-fail");
        assert_eq!(rows.len(), 4, "one vec per arm, in arm order");
        // All selected arms checked out → obviously fine.
        assert!(join_text_arms([(true, ok()), (true, ok()), (false, ok()), (false, ok())]).is_ok());
        // The first errored arm's error is the one surfaced.
        let e1 = Err(sqlx::Error::Configuration("first".into()));
        let e2 = Err(sqlx::Error::Configuration("second".into()));
        let surfaced =
            join_text_arms([(true, e1), (true, e2), (false, ok()), (false, ok())]).map(|_| "");
        assert!(
            matches!(&surfaced, Err(e) if e.to_string().contains("first")),
            "first errored arm's error surfaces"
        );
    }

    /// 2026-10 review (High — search fan-out exhausts the DB pool): the arm
    /// gate capacity is `pool_max - ARM_GATE_RESERVE`, floored at 1. The
    /// floor matters for the test-pool convention (`dead_pool`/`test_pool`
    /// use small ceilings): a size-1 pool must still run its arms, serially.
    #[test]
    fn arm_gate_capacity_sizing() {
        assert_eq!(
            arm_gate_capacity(20),
            18,
            "default pool (20) → 18 arm permits, 2 reserved"
        );
        assert_eq!(arm_gate_capacity(100), 98, "pool ceiling (100) → 98");
        assert_eq!(arm_gate_capacity(3), 1, "small pool (3) → 3 - 2 = 1");
        assert_eq!(arm_gate_capacity(2), 1, "pool (2) → floored at 1");
        assert_eq!(
            arm_gate_capacity(1),
            1,
            "test pool (1) → floored at 1 — arms run serially"
        );
        assert_eq!(
            arm_gate_capacity(0),
            1,
            "degenerate (0) → floored at 1, no underflow"
        );
    }

    /// The engine's arm gate is sized from the pool it wraps: a size-1 pool
    /// (`dead_pool` convention) yields exactly one permit — concurrent arms
    /// on such a pool serialize instead of piling checkouts.
    #[tokio::test]
    async fn engine_arm_gate_is_sized_from_its_pool() {
        use crate::settings::{default_settings, SettingsCache};
        let pool = crate::testing::dead_pool(); // max_connections(1)
        let settings = SettingsCache::new_with_map(
            pool.clone(),
            default_settings(),
            std::collections::HashMap::new(),
        );
        let engine =
            SearchEngine::new(pool, settings, crate::health::DegradationTracker::default());
        assert_eq!(
            engine.arm_gate.available_permits(),
            arm_gate_capacity(1),
            "gate sized from the pool's configured ceiling"
        );
    }
}
