# zimservice Architecture

zimservice is a single-instance, cross-ZIM search and serve platform written in
Rust (`README.md`, `src/lib.rs`). One process: an axum HTTP server (REST API +
embedded static web UI), Postgres (full-text search, pg_trgm, optional pgvector),
ZIM archive reading (the `zim` crate, mmap-backed), SIMD HTML→text extraction
(`deformat`), rayon-parallel indexing, a qBittorrent download poller with
hardlink-based file sharing, an OpenAI-compatible embedding pipeline, and an MCP
(stdio) server for AI agents. The CLI (`src/main.rs`) exposes `serve`, `list
[--sync]`, `status`, `index`, `mcp`, and `embed`.

## Module map

- **`src/config.rs`** — startup/process configuration: compiled-in defaults
  (`/zims`, `postgres://localhost:5432/zimservice`, pool size 20, loopback
  bind) overridden by env vars. Owns the env→settings lock/snapshot helpers
  that seed and lock runtime settings from the environment; runtime tunables
  deliberately live in the `settings` table, not here.

- **`src/startup/`** — startup orchestration and the single-instance guards
  (moved from `src/main.rs` so the guard order around the mutating
  `build_state` is a testable unit). `StartupMode::{Serve, Mutating, ReadOnly}`
  selects whether the ZIM cache is reconciled with disk; `build_state` assembles
  the `AppState` (pool → migrations → settings → ZIM scan → search engine →
  qBittorrent client cache) and never acquires the instance lock itself —
  `cmd_serve` does via `acquire_instance_guard` before state is built, so the
  startup resync (a DELETE/INSERT cycle on `zims`) can never interleave between
  two starting instances.

- **`src/state.rs`** — `AppState`: the shared state object passed to every
  axum handler (field set in `src/state.rs`: primary db pool, optional
  read-replica pool, background db pool, settings, ZIM manager, search
  engine, qBittorrent cache, rate limiter, probes, lockout, degradation,
  vector-index build probe, index-building flag, PG-notify listener);
  sub-state regrouping is re-evaluated on every field change (documented
  active trigger) and kept flat.

- **`src/db/`** — the persistence layer: `pool.rs` (the shared
  `sqlx::PgPool`, TLS mode from the DSN, 10 s acquire timeout), `migrate.rs`
  (applies `migrations/*.sql`), `raw` (the raw-SQL data-access helpers, see
  Persistence), and domain query modules: `collections.rs`, `downloads.rs`,
  `downloads_lifecycle.rs` (the download status state-machine row helpers),
  `qid.rs` (Wikidata Q-ID / interlanguage lookups), `random_article.rs`,
  `audit_log.rs` (the `GET /audit` page/follow query — the *write* side and the
  retention prune live in `src/audit.rs`, where the background callers are),
  `stats.rs` (the `pg_stat_user_tables` / `pg_index` introspection behind
  `GET /db-stats`, run as one `tokio::join!`; the exact embedded-row
  `count(*)` is issued only when the vector-index probe cannot supply its
  snapshot count as a hint — see `snapshot`'s `embedded_hint`), and
  `notify.rs` (cross-process cache invalidation over Postgres `LISTEN`/
  `NOTIFY`: the settings and catalog channels with their producer
  inventory, reconnect-with-full-resync, and fail-closed listener
  supervision — see "Single-instance invariant").

- **`src/zim/`** — `ZimManager` (`mod.rs`): on-disk discovery, per-file
  (mtime, size) snapshots for resync early-out, an LRU cache of open ZIM
  handles (cap 16, stat invalidation), and reconciliation of the `zims` table
  with disk. `discovery.rs` watches `zim_dir` for changes; `index.rs` is the
  indexing pipeline (see Data flow).

- **`src/search/`** — `SearchEngine`: runs the configured branches (Postgres
  FTS via `websearch_to_tsquery`, pg_trgm prefix/contains/similarity arms on
  `title_lower`, optional pgvector semantic arm), dedups by `(zim, path)`
  keeping the highest score, and interleaves by score. SQL builders in `sql.rs`
  are pure and unit-tested. The pg_trgm availability flag is cached with a
  60 s background re-probe so arms recover if the extension is installed
  without a restart (`src/main.rs`).

- **`src/embed/`** — optional semantic-search pipeline. `run_pipeline` embeds
  article snippets in batches through an OpenAI-compatible `/v1/embeddings`
  endpoint and stores pgvector rows in `articles.embedding`; `auto_embed_loop`
  is the background task spawned by `serve` that picks up newly indexed
  articles; a vector index (hnsw/ivfflat, threshold-driven) is built as row
  counts cross their thresholds. Dimension changes `ALTER` the column.

- **`src/torrent/`** — qBittorrent integration: `mod.rs` (authenticated REST
  client with fingerprint-keyed runtime cache, the `DownloadStatus` state
  machine and its allowed-transition table), `files.rs` (locate/verify/install
  — hardlink preferred, copy fallback; `verify_zim` is structural-only),
  `opds.rs` (Kiwix OPDS catalog: the shipped default points at the working
  `opds.library.kiwix.org/v2/entries?count=5000` feed — the old
  `opds.kiwix.com/opds_catalog` default is NXDOMAIN-dead; the v2 feed's
  acquisition links are `.zim.meta4` metalink documents, resolved to the
  real `.zim` download URL by `metalink.rs`; auto-updates, publisher
  digest-claim checks, and the `POST /catalog/match` local-row matcher),
  and `poller/` (background download lifecycle: `reconcile`, `inflight`,
  `direct` for plain `.zim` HTTP downloads, `complete`, `stats`).

- **`src/access/`** — access-control policy objects held live by `AppState`
  at the serve layer's level (the `src/health.rs` precedent: policy objects
  that `serve` applies as HTTP middleware, not inside `serve` — M-B).
  `ratelimit.rs` (service-wide token bucket, live-reloaded from settings);
  `lockout.rs` (per-IP auth-failure lockout); `cidr.rs` (trusted-proxy CIDR
  validation + `X-Forwarded-For` client-IP resolution).

- **`src/serve/`** — the HTTP layer. `mod.rs` builds the axum router (routes +
  layers); `handlers/` (search, content, downloads, settings, zims, audit,
  external-connection probes, web UI pages); `middleware.rs` (shared-password
  auth, `access_token` log sanitization, rate-limiting middleware, and the
  `AuthContext`/`AuditMeta` extractors that tell a handler who the caller was);
  `db_stats.rs` (`GET /db-stats`); `openapi.rs` (utoipa-generated OpenAPI 3.1
  served at `/openapi.json`). **No serve-layer file owns SQL** — boundary lints
  P2/P4 (`scripts/check-boundaries.sh`) reject a SQL string literal or a
  `db::raw::*` call anywhere under `src/serve/` (in either spelling), so a
  handler reaches data through `src/db/` only. `handlers/audit.rs` and
  `db_stats.rs` exist in that shape deliberately: gating + response shape,
  zero SQL.

- **`src/settings/`** — Postgres-backed runtime settings: `defs.rs` (setting
  table, seeds, security-sensitive classification), `cache.rs`
  (`SettingsCache`: in-memory, env-locked writes, secret redaction, typed
  accessors), `auth.rs` (argon2id hashing, legacy sha2/plaintext
  verification, verified-token cache), `auth_service.rs`
  (`SettingsAuth`: the extracted admin-auth surface — TTL-cached token
  verification with the process-wide KDF cap, and the legacy-plaintext
  upgrade; reads the stored password through the shared cache),
  `encrypt.rs` (SEC-L5 at-rest encryption: `SECURITY_KEY` HKDF-derives the
  AES-256-GCM KEK; the three secret `settings` rows are stored
  `enc:v1:`-prefixed, transparently decrypted by `cache.rs` — the only
  crypto boundary), `snapshots.rs` (read snapshots for search/poller params).

- **`src/mcp/`** — MCP server over stdio: hand-rolled JSON-RPC 2.0,
  newline-delimited; tools: `search`, `read`, `suggest`, `list_sources`,
  `random`, `get_chunks`, `deep_search`, `article_languages`,
  `list_collections`. In password mode it requires `MCP_AUTH_PASSWORD` to match
  the configured admin password (fail-closed, `mcp_auth_ok`).

- **`src/netguard.rs`** — shared SSRF/network guards for all outbound HTTP
  (downloads, OPDS, embeddings): scheme allowlist, always-blocked
  link-local/metadata ranges, private ranges gated by
  `downloads.allow_private_networks`, per-redirect-hop re-validation, and host
  pinning to close the DNS-rebinding window.

- **`src/content.rs`** — the shared content service (article reading with
  live-ZIM + DB-preview fallback, entry reads, chunking, response DTOs)
  consumed by both the HTTP handlers and the MCP tools so neither
  presentation layer depends on the other; HTTP glue (extractors, ranges,
  ETag/304, security headers) stays in `src/serve/handlers/content.rs`.

- **`src/health.rs`** — `/health` probes: both the qBittorrent ping and the
  Postgres `SELECT 1` probe are memoized at a 2 s TTL (the 2026-09 PERF
  review re-memoized the db probe, overriding PONY-N3's de-memoization).
  `DegradationTracker` records which search capabilities are degraded.

- **`src/process.rs`** — live readers for the process-mode opt-out flags
  (`multi_instance_allowed`, `multi_db_allowed`): read the two
  `ZIMSERVICE_ALLOW_*` env vars at call time so the guards, the `/health`
  flags, and the settings-divergence warnings all agree. Leaf module (no
  crate-internal deps) so `settings/` and `serve/` can use it without
  inverting the `startup` dependency graph (P5, 2026-10 layering fix).

- **`src/audit.rs`** — the structured event trail (migration 020's
  `audit_log` table). One `AuditEvent` (category / action / actor / addr /
  target / status / detail) built by the auth middleware (denials, lockout
  trips) and by every mutating or background operation that an operator needs
  to reconstruct: `settings.updated`, `zim.indexed`, `download.*`,
  `vector_index.*`. Design notes that are cheap to break:
  **one `INSERT` site** (`insert()`, with the mirror-to-`tracing` in `mirror()`
  beside it) behind `record` / `record_now` / `record_on` — three copies of the
  statement have already drifted once, and the retention prune only lives
  inside `insert()`, so a fourth write path silently un-bounds the table;
  **bounded retention** (delete past `AUDIT_RETENTION_MAX_ROWS` every
  `AUDIT_PRUNE_EVERY` inserts, OWASP A09) with the failure kept in-process,
  because Postgres logs a failed statement's full text — including the bound
  parameter — into a journald that is itself the disk we are protecting;
  **best-effort by contract** (a trail that can fail a request is worse than a
  gap); and `access.denied` throttled process-wide to one row per second so an
  attack cannot use the trail as storage. Read side: `src/db/audit_log.rs`.

- **`src/util.rs`** — `redact_url`: rewrites `user:pass@` in a URL's authority
  to `***@` so credentials never reach logs (re-exported at the crate root).

  plus `sanitize` (the single control-char-stripping, 512-char-clamping text
  filter used by every audit field *and* every audit filter value — free text
  round-trips through a UI cell and a mirrored log line, so it is scrubbed on
  the way in and the way out) and `escape_like` (LIKE-wildcard escaping,
  shared by `search::sql` and the audit page query; the two copies had already
  drifted on empty-input handling).

- **`src/testing.rs`** — `#[doc(hidden)]` internal test support: `dead_pool`,
  `test_state`, the MCP tool seam, and `DbExclusiveGuard` (see Testing).

**Accepted dependency edges.** The boundary lints encode negative edges
(presentation-layer separation, no SQL below `db/`, no `startup` reach-ups);
two cycles are positive exceptions, accepted deliberately and not gated:

- **`db` ↔ `audit`.** `src/audit.rs` writes through `db::raw` and the pool,
  and persistence writes back through `audit::record_on` /
  `audit::record_now` (the `downloads_lifecycle` state machine records its
  own transitions at the row flip; `db::audit_log` holds the read SQL).
  The invariant that keeps the cycle safe is the write *shape* — exactly
  one `INSERT`, in `audit::insert()`, prune included — not its direction.
- **`config` ↔ `settings` ↔ `db`.** `config` reads the settings defs to
  seed/lock from env, and `SettingsCache` reads the env-lock back from
  `Config` (`sync_from_config`); `settings` reaches the table through
  `db::raw`, and `db::pool` builds connections from `Config`. Crate-
  internal cycles only — the boundary scripts do not gate them, and none
  of them is a presentation-layer edge.

## Data flow

**Downloads → library → index.** `POST /downloads` inserts a `queued` row in
the `downloads` table. `serve` spawns the `DownloadPoller`
(`src/torrent/poller/mod.rs`), which on each `torrent.poll_secs` tick:
reconciles rows against live qBittorrent state (startup), promotes `queued`
rows to qBittorrent torrents (subject to `torrent.max_active`) or to direct
`.zim` HTTP downloads, refreshes progress/ETA, and on completion applies the
seed-ratio cap, locates the `.zim` in the torrent's content dir, runs
`verify_zim` (structural parse check only), installs it into `zim_dir`
(hardlink or copy), resyncs the library, and kicks off background indexing.
The OPDS arm periodically checks the Kiwix catalog and queues auto-updates
when `torrent.auto_update` is enabled. Every status write goes through the
`DownloadStatus` machine in `src/torrent/mod.rs`.

**Indexing.** `src/zim/index.rs`: open the ZIM, enumerate the C-namespace
entry range, extract text/snippet/Q-ID per entry in rayon, then bulk-insert in
chunks — **COPY** into the UNLOGGED `articles_staging` table (via
`PgConnection::copy_in_raw`), then
upsert staging rows into `articles`, with the `search_vector` tsvector
computed in Postgres. A pid-scoped checkpoint file under the temp dir makes a
run resumable; finalization prunes stale rows atomically with the
`index_status = 'ready'` flip so a reindex never leaves the ZIM search-empty.
**In-process trigger.** The CLI `zimservice index` refuses to run while
`serve` holds the instance advisory lock (and vice versa), so a serve-host
could not index manually placed ZIM files without stopping the server.
`POST /index` closes that gap: no body = bulk run, `{"names": [...]}` =
targeted (max 50). The request is acknowledged immediately and the work is
spawned on the capped `db_bg` pool (mirroring the poller's auto-index
pattern). Response semantics: `started: true` when at least one run was
newly spawned; a 200 with `started: false` is an accepted no-op — every
requested target was already in flight (an in-process guard: a
reference-counted `HashMap<String, u32>` of in-flight names — the count
lets two concurrent runs of the same name each hold a share without the
first one releasing the entry while the second is still running — plus a
`"*"` bulk sentinel in `src/serve/handlers/indexing.rs`; the guard is never
held across an await, and each spawned task's RAII token releases its
share on drop, so a mid-task panic cannot leak the entry). Idempotency comes from `run_index`'s skip-if-unchanged gate +
per-ZIM advisory locks, so already-indexed ZIMs are no-ops. After each
spawned run the task calls `ZimManager::refresh_from_db` with the run's
names — the pipeline writes status/progress to Postgres only and a pure
index run changes no files, so without that refresh the in-memory library
(the source of truth for `GET /list` and the pipeline's ready-skip gate)
would stay `pending` until a restart.
`POST /catalog/match` complements it by enriching unindexed rows
(`pending`/`error`) with the catalog feed's metadata via exact stem match
before indexing — indexed rows are never touched (archive-derived metadata
is authoritative once indexed).

**Embedding.** `auto_embed_loop` (spawned by `serve`; no-op when embedding is
disabled) picks up newly indexed articles, batch-calls the endpoint, and
writes pgvector rows; `run_pipeline` (the `embed` subcommand) does the same on
demand, building the vector index when row counts cross thresholds.

**Request path.** `serve::build_router` (`src/serve/mod.rs`) assembles routes
from `AppState`; axum layers apply innermost-first: auth middleware (shared
password; only active in password mode) → rate limit (token bucket,
service-wide; unauthenticated requests count too, `/health` exempt) →
`TraceLayer` (spans with `access_token`-sanitized URIs) → CORS (allowlist from
`general.cors_origins`, built once at startup — changing it requires a
restart) → 10 MiB request-body limit. Content handlers read live ZIM entries
through `src/content.rs`; search handlers run the `SearchEngine` branch merge.

## Single-instance invariant

zimservice is designed as a single instance per database *and* per `zim_dir`.
A second `serve` must fail before binding the port because two live servers
would race over the shared in-process state — the settings cache, the rate
limiter, the qBittorrent client cache, and the ZIM LRU (`src/main.rs` bail,
`README.md` "Single-instance deployment").

Enforcement (`src/startup/`):

1. **Per-database advisory lock.**
   `pg_try_advisory_lock(hashtext('zimservice:instance'))` —
   `INSTANCE_LOCK_SQL` — taken on a *dedicated non-pooled* connection held for
   the process lifetime by `SingleInstanceGuard` (a pooled connection could be
   recycled and silently release the lock). `cmd_serve` refuses to start when
   the lock is already held.
2. **Per-`zim_dir` PID lockfile.** `<zim_dir>/.zimservice.lock` records
   the holder PID plus a creation timestamp; a live holder blocks startup,
   a dead holder's stale file is stolen, and the guard unlinks it on drop.
   The liveness check is namespace-aware (2026-11): PIDs are
   container-namespace-local, so after a container restart the recorded
   PID often reads "alive" in the *new* namespace — a live "holder" that
   demonstrably started *after* the lock file's creation timestamp
   (reconstructed from `/proc/<pid>/stat`'s start time) cannot be its
   writer, so the file is stolen. Complementarily, `cmd_serve` treats
   SIGTERM as a graceful-shutdown signal (Docker's stop signal), so
   `docker stop`/`restart` ends with the guard drop that unlinks the file
   instead of leaving residue behind. The advisory lock is
   per-database and cannot exclude a different-database deployment on the same
   disk, so the PID lock covers that case (a one-time startup warning
   documents the remaining risk).
3. **Liveness monitor.** A background task probes the lock connection with
   `SELECT 1` every 30 s; if it dies mid-run (Postgres restart, network drop —
   Postgres silently releases the lock) the process exits non-zero
   fail-closed, because a running server whose uniqueness guarantee evaporated
   must not keep serving.
4. **Warn-only `pg_locks` probe.** `build_state` checks
   `pg_locks`/`pg_stat_activity` with a predicate matching the same 1-argument
   advisory lock (`ADVISORY_LOCK_MATCH`) and warns for guardless paths
   (read-only subcommands, opt-outs).
5. **Mutating-CLI guard.** `index`, `embed`, and `list --sync` take the same
   advisory lock via `MutatingGuard` *before* any mutation and refuse when a
   running server holds it. The refusal is about writer serialization, not
   staleness any more: the CLI runs the same pipeline code as `POST /index`,
   whose run-start and terminal `index_status` flips fire the catalog
   invalidation channel (`src/zim/index.rs`), so a connected peer converges
   on them like on any other low-frequency `zims` write (`embed` writes
   `articles.embedding` only, which invalidates nothing and needs no
   invalidation — search reads `articles` live, and each process's
   vector-index snapshot refreshes in its own loop). What the lock still
   buys is serialization of the `zims` DELETE/INSERT resync cycle against
   the server's own membership writes and against concurrent mutating runs
   ("resyncs must not interleave", `cmd_index`), which the advisory lock is
   the only mechanism for — the CLI itself runs no listener, so during a
   long opted-out overlap its *own* view is what goes stale.
6. **Cross-process convergence (the opt-out's mitigation, not an
   enforcement).** The `LISTEN`/`NOTIFY` machinery in `src/db/notify.rs`
   gives the opted-out deployment a contract: every `serve` spawns its
   listener regardless of its own opt-out posture (the env var describes
   *this* process's lock posture, not whether peers write — D1, 2026
   project-wide review), so a connected peer's settings commits and
   low-frequency `zims` writes converge within one notification round-trip,
   every (re)connect re-runs a full resync of both caches, and a
   notification that never lands degrades to the pre-`NOTIFY` bound (stale
   until the peer's next local resync or restart) rather than corrupting
   anything. The README "Single-instance deployment" section states the
   full guarantee / best-effort / failure-mode / operator-visibility
   contract (`/diagnostic`'s `notify` section is the operator's signal).

Opt-outs: `ZIMSERVICE_ALLOW_MULTI_DB=1` keeps the PID lock but makes the
advisory lock best-effort (different-database deployments sharing a `zim_dir`);
`ZIMSERVICE_ALLOW_MULTI_INSTANCE=1` disables all guards. Read-only subcommands
(`status`, `mcp`, plain `list`) never take the lock — warn-only.

No process-global state survives the opt-out: `src/db/random_article.rs`
re-measures MIN/MAX `articles.id` bounds from the shared pool on each request,
so a `ZIMSERVICE_ALLOW_MULTI_DB=1` deployment can never serve bounds measured
against another database's article set.

## Persistence layer

Postgres through three `sqlx::PgPool` pools (`src/db/pool.rs`; each with the
10 s acquire timeout and TLS mode derived from its DSN's `sslmode` / `+tls`
scheme):

- the **primary** pool (default 20 connections): authoritative for all
  writes and DDL, and the pool every read path uses when no read replica is
  configured;
- an **optional read-replica** pool (from `DATABASE_URL_READ`): foreground
  READ checkouts (search arms, `suggest`, the `ensure_trgm` slow path,
  `/snippet`, `/random`, the article-read DB fallback, the `/health` db
  probe) use it via `AppState::db_read_or_primary`; when the replica is
  unreachable those paths fail (503) rather than failing over silently —
  `/diagnostic` (`pool_read`) is the operator's pre-503 signal, and
  unsetting the env var reverts to the single-pool default;
- a dedicated **background** pool on the primary URL, capped at 4
  connections (`db_bg`, PERF-10): the auto-embed loop, the vector-index
  builds, the poller-triggered ZIM auto-index, and the `POST /index`
  in-process trigger check out from here,
  never from the primary pool, so a background burst can never starve
  foreground search/API checkouts.

The poller-triggered auto-index (the reindex `COPY` for freshly downloaded
ZIMs) now runs on that background pool, so a long reindex can no longer
starve foreground search/API checkouts (2026-09-26 review fix — the
previously documented trigger, observed reindex-related 503s with checkout
waits instrumented in `/diagnostic`, was acted on). The CLI `index` path
still shares the primary pool — with no server foreground traffic in play,
the 20-connection ceiling plus the 10 s acquire timeout (a fast 503 by
design, mapped in `src/error.rs`) bound its blast radius.

**Search arm gate (fan-out backpressure).** A hybrid search checks out up
to 5 pool connections concurrently (4 text arms + the vector ANN seek), so
~4–5 concurrent searches can exhaust the 20-connection primary pool and
later arms time out (10 s) into 503s with no backpressure. Each engine
therefore owns a `Semaphore` sized to `pool_max − ARM_GATE_RESERVE` (2,
floored at 1 — `arm_gate_capacity` in `src/search/mod.rs`); every arm takes
a permit **before** its checkout and holds it only across the
checkout+query span. Concurrent fan-outs now queue for pool capacity
(bounded backpressure) instead of piling checkouts past the ceiling, and
the reserve keeps non-search foreground work (`/health` db probe,
`ensure_trgm`, `/snippet`, `/random`, settings reads) able to check out on
the same pool (2026-10 review, High). The permit *acquire* is itself
deadline-bounded (`ARM_GATE_ACQUIRE_TIMEOUT`, 10 s — mirrors the pool's
own acquire timeout): without it the pre-gate queue would be unbounded
under sustained search overload (a permit only frees when the in-gate
checkout+query finishes), so an overloaded search now stalls at most
~20 s in total and then 503s — fast, not indefinite (2026-10 quick
review).

**Pure sqlx.** Application-table queries go through the `db::raw` helpers
(`src/db/mod.rs`) against the pool (or transaction) they are given — no ORM,
no extra connections, the same TLS mode as everything else. The helper shapes (`execute`,
`fetch_optional`, `fetch_all`, `fetch_scalar_optional`, `fetch_scalar_all`)
take a plain SQL string, a `|q| q.bind(a).bind(b)` bind closure, and an
executor (`&pool`, `&mut conn`, or `&mut *tx` for transactions). Postgres-
specific column types have no first-class sqlx types: `articles.search_vector`
(tsvector) and `articles.embedding` (pgvector) are bound/decoded as `String`.

**Raw-SQL policy.** All SQL is raw, but it is confined: application SQL lives
in `src/db/` (which owns the `db::raw` helpers and is therefore exempt from
`scripts/check-raw-sql.sh`); any other direct `sqlx::query*` call site must
carry a `// RAW-OK: <reason>` marker on the call line or the line directly
above it (the lint's self-test pins both positions and the turbofish form; the
"line directly above" form exists because call lines are often too long for a
trailing comment within the 100-column budget). The sanctioned raw classes:
session-level advisory locks, batch DDL — migration files are multi-statement,
executed as one raw-string script split server-side (`db::raw::execute_script`)
—, catalog probes (`pg_locks`, `pg_stat_activity`), the `COPY`
bulk insert, and Postgres-specific operators — `websearch_to_tsquery`/tsvector,
pg_trgm `similarity()`, pgvector distance operators, and `$n::vector` /
`::tsvector` casts. The SQLSTATE/HTTP mapping in `Error` redacts DB details;
23505 unique-violations are domain duplicates (409), not DB faults (503).
`scripts/check-boundaries.sh` closes the half this rule cannot see: rules P2
and P4 reject a SQL *string literal* or a `db::raw::*` call site anywhere
under `src/serve/` or `src/mcp/` (P4 matches both the `db::raw::fetch_all(`
and the import-abbreviated `raw::fetch_all(` spelling — the second is how a
stats module kept four catalog queries in the presentation layer without any
lint noticing). The audit point is the marker discipline, not one function:
the one runtime-composed query (search's hybrid branch SQL, `run_sql_on`)
cannot go through the helpers, so it carries its own marker and wraps the
string in `sqlx::AssertSqlSafe`.

**Event trail (`audit_log`, migration 020).** Two properties hold the table
useful and bounded, and both are easy to undo by accident, so they are stated
here as well as in `src/audit.rs`: retention is bounded by the write path
(delete-past-cap every N inserts, OWASP A09) — which means **every** writer
must go through `audit::insert()`, since the prune lives inside it; and the
prune's own failure is reported in-process only, because Postgres logs a
failed statement's text (bound parameters included) into the journald whose
disk the prune exists to protect. Reads go to the replica like every other
foreground read (`db_read_or_primary`), and the follow-mode shape (`min_id`,
no `COUNT(*)`) is what lets the Activity page auto-refresh without turning a
10k-row cap into a per-poll full-table count.

**Migrations.** Numbered `.sql` files in `migrations/` (005 is a reserved
void/retired number, never reused — the numbering test in `src/db/migrate.rs`
pins it) are embedded with `include_str!` and applied by `src/db/migrate.rs`
at **every** startup,
in every subcommand mode: tracked in `schema_migrations` by filename + content
hash, idempotent, and serialized by a session-level advisory lock so
concurrent startups cannot interleave DDL. DDL does not live in Rust: even
runtime DDL such as the vector-dimension `ALTER` (`src/embed/mod.rs`) and
invalid-index cleanup (`drop_invalid_indexes`) go through the migration/raw
path.

## Error containment contract

`src/error.rs` defines the crate-wide `Error` enum and its HTTP mapping
(`status_and_message`):

- **Client-error variants** (`NotFound`, `Forbidden`, `InvalidInput`,
  `Conflict`) return their text to the client.
- **`Error::Internal(anyhow::Error)`** is the containment boundary: it
  deliberately has *no* `From<anyhow::Error>` impl, so anyhow errors from
  CLI/startup code cannot leak into the HTTP path; it always maps to a
  redacted `500 "internal server error"` with the detail logged only.
- **SQLSTATE mapping** (`Error::Database`): `23505`/`23503` → 409 (the
  23505 message is derived from the constraint name via `duplicate_field`,
  never raw DB text), `23502`/`23514` → 400, everything else → 503. Pool
  checkout timeouts → `503 "database unavailable"`; connection-level failures
  → 503.
- **Upstream failures** (`Torrent`, `Http`) → 502 with a generic message;
  raw upstream text is logged, never returned.
- **DSN redaction**: `util::redact_url` strips `user:pass@` before any URL
  reaches logs or CLI output; `sanitize_uri_for_logs` (serve middleware)
  strips `access_token` from logged request URIs.

## Non-goals

Explicitly declared out of scope:

- **High availability / clustering.** Single instance by design: at most one
  `serve` per database *and* per `zim_dir` (`src/main.rs`, `src/startup/`,
  `README.md` "Single-instance deployment"). The guards exist so a violation
  fails fast, not to enable it.
- **Per-client rate limiting.** The token bucket is service-wide by design
  (single-operator model); one heavy client can 429 every other client
  (`src/access/ratelimit.rs`, `README.md` "Threat model"). Trigger to revisit
  (2026-09 review, Sec M1 × Perf): the moment the instance goes
  network-facing with multiple independent clients, replace the single
  service-wide bucket with per-IP buckets in a **bounded, evicted** map
  (the map bound is the fairness ceiling — an unbounded per-IP state map is
  itself the DoS vector the service-wide bucket avoids). Until then, the
  loopback / few-client trade-off stands: one global bucket means one
  aggressive authenticated client can self-DoS the others, and the 1 M
  ceilings only stop operator misconfiguration. Ownership and the agreed fix
  when triggered (per-client buckets keyed by trusted-proxy-resolved IP via
  `general.trusted_proxy_cidrs`, or token-derived; owner = repo owner) are
  tracked in AGENTS.md "Accepted trade-offs (review decisions)".
- **Persistent bounded-retry counts for the download requeue guard.** The
  give-up-after-N-consecutive-transient-failures policy is process-local
  (`DownloadPoller::last_error` / `requeue_passes`) and **resets on process
  restart**: a row whose error message keeps changing across restarts is not
  counted toward give-up, and a restarting operator can in theory cycle a row
  past the N-failure bound. Accepted trade-off (2026-09 review): the
  alternative — persisting a per-row `retry_count` column — was judged not
  worth a migration for a single-instance operator tool, since `downloads.error`
  still carries the last message and the bounded retry window (10 min) plus the
  single-instance invariant keep the blast radius small. Do not "fix" this by
  deleting the restart-reset notes in `src/torrent/poller/mod.rs` / `requeue.rs`.
  If the operator model ever changes (unattended long-running deployments),
  revisit persisting the count.
- **Content authentication of downloaded ZIMs.** `verify_zim` checks
  structural integrity only — the `zim` crate exposes no checksum/signature
  API. Trust is the source (torrent tracker, OPDS feed), not the file
  (`src/torrent/files.rs`, `README.md`).
- **TLS in-process.** The server speaks plain HTTP; terminate TLS at a reverse
  proxy (`README.md`; startup warning in `src/main.rs`).
- **Unauthenticated reads on network-facing binds.** In password mode, reads
  are open by default on a **loopback** bind (local trust), but **gated by
  default on non-loopback binds**: `access.require_auth_for_reads` starts as
  `true` there unless `REQUIRE_AUTH_FOR_READS` is set explicitly (M-1
  hardening — the bind-based startup default is injected into the env
  snapshot in `src/startup/` via
  `config::Config::apply_require_reads_default`; the all-zero CIDR refusal
  (M-3) for `general.trusted_proxy_cidrs` is enforced in `src/main.rs`).
  `README.md` "Security model".
- **`?access_token=` query-string token transport.** Auth is a single shared
  admin password presented as `Authorization: Bearer <password>` (preferred)
  or `?access_token=<password>` — the query-string form is accepted **only on
  read-only GET/HEAD/OPTIONS requests** (`src/serve/middleware.rs`, SEC-M3).
  In-app request logs are sanitized (`sanitize_uri_for_logs` strips the token,
  including percent-encoded forms), but that is in-app only: a fronting
  **reverse proxy's access log, browser history, and `Referer` headers capture
  the full query string**, which the app cannot control. Consequence:
  `?access_token=` is a last-resort channel (it exists for same-tab anchor
  navigations that cannot carry a header) — prefer `Authorization: Bearer`
  wherever possible, and if a proxy fronts the service, configure it to
  omit/scrub `access_token` from its access log. `README.md` "Security model".
- **Public API stability.** The crate is 0.x: no stable public API; `testing`
  is internal test support (`src/lib.rs`).

## Testing architecture

- **DB gating.** Tests that need a live Postgres connect to
  `DATABASE_URL` (default the dev loopback instance) and *skip cleanly* when
  it is unreachable; setting `ZIMSERVICE_REQUIRE_DB=1` turns a skip into a
  hard failure — that is the strict/CI gate (`Makefile`: `test-strict`,
  `test-strict-ci`). `src/testing.rs` provides `dead_pool()` (lazy pool to an
  unreachable URL, 250 ms acquire timeout) and `test_state()` (full in-memory
  `AppState`, no DB) so unit tests never need a database.
- **`DbExclusiveGuard`.** Every DB-gated test takes this guard: an
  in-process mutex slot plus a per-`DATABASE_URL` cross-process lockfile
  (atomic `create_new`, FNV-1a-scoped name, 120 s stale-steal) — so the suite
  is safe under parallel `--test-threads` *across* the lib and integration
  test binaries, which otherwise interleave migrations and fixture writes
  against the shared dev DB.
- **wiremock.** `tests/wiremock.rs` exercises the qBittorrent client against
  `MockServer` instances on loopback (the SSRF guard admits loopback for
  this); no real qBittorrent is needed.
- **CI mirror.** `make test-strict-ci` is the local twin of the CI `test`
  job's DB-backed selection (one `cargo test` invocation over
  lib/bins/wiremock/integration with `ZIMSERVICE_REQUIRE_DB=1` and
  `ZIMSERVICE_LOOP_TEST_BUDGET_SECS=300`); the Makefile requires the two
  selections to stay in sync. The `test` job is a two-leg matrix that runs
  the suite with `ZIMSERVICE_ALLOW_MULTI_INSTANCE`/`ZIMSERVICE_ALLOW_MULTI_DB`
  set to `"0"` and to `"1"`, so both arms of the live opt-out readers
  (`src/process.rs`) — including the guard refusal test, which self-skips
  on the opt-out leg — are exercised on the gate.
- **Coverage ratchet.** The CI `coverage` job is the ratchet-only
  instrumented companion of the uninstrumented `test` regression gate (an
  llvm-cov/infra failure there cannot vacate DB-backed regression
  coverage): it runs `cargo llvm-cov` against a Postgres service
  (`.github/workflows/ci.yml`) over its lib/bins/wiremock plus integration
  selection with `ZIMSERVICE_REQUIRE_DB=1`, so DB-gated code counts toward
  the line-coverage floor in `.github/coverage_floor.txt`. The floor can
  only effectively rise: the job fails if measured coverage drops below it,
  so it should be bumped to the newly measured value after coverage gains
  land.
