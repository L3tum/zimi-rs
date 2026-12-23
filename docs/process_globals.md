# Process-global statics — inventory

The codebase is fully dependency-injected: everything that varies is built
in `AppState` (or a test) and passed down. A small set of `static`
process globals exists as a **documented exception** to that standard. This
file is the inventory that keeps the exception enforceable: anything not
listed here is a violation until it is justified and added.

## The standard (the "DI exception" rule)

A new process global is justified **only** when the state must hold across
the *whole process* — every request handler, middleware layer, and
background task — rather than per instance (the wording in
`KDF_SEM`'s doc, `src/settings/cache.rs`). In addition, a qualifying global
must be:

- a **constant** (no config dependency), or a **bounded, self-healing
  metric/counter**;
- read/written by **one module** (nothing outside that module may touch it);
- **documented with its limit** — a reset-on-restart bound, an overflow
  cap, or an explicit revisit trigger.

Add a new global and this inventory in the **same commit**, with the file,
purpose, and revisit condition. Prefer DI; the bar for a global is
"per-instance would be *wrong*", not "less boilerplate".

## Mutable process globals (the DI exceptions)

| Static | Location | Purpose | Documented limit / revisit condition |
|---|---|---|---|
| `KDF_SEM` | `src/settings/auth_service.rs` | `LazyLock` tokio semaphore (16) capping concurrent admin-password KDF verifications. Kept outside `SettingsAuth` because the cap must hold process-wide, and it is a constant. | Nothing else may read or write it. No explicit trigger; the global lives as long as the cap must be process-wide and unconfigured. |
| `EMBED_FAILS` | `src/embed/pipeline.rs` | `LazyLock<Mutex<HashMap<i64, u32>>>` per-row embed-failure counter (W6.5): drops poison rows from claims after 3 failures. Touched only by `filter_poisoned_ids`, `record_batch_failure`, and `record_batch_success` in `src/embed/pipeline.rs` (the module is the enforced boundary). | Resets on restart (≤ 3 wasted cycles, self-healing); fail-open map cap (100k) clears on overflow. Durable alternative (`embed_fail_count` column = a new migration) was deliberately not adopted — see the 014 note below. |
| `CHECKOUT_WAIT` | `src/db/pool.rs` | Process-global aggregate of explicit pool-checkout waits (Architecture M1), behind the "shared 20-connection pool is the main scalability limiter" decision. | **PERF-10 revisit trigger:** a non-trivial max/avg checkout wait under sustained search QPS is the signal to move the search arms onto separate connections (`src/search/mod.rs`). |
| `CHECKOUT_WAIT_BY_SITE` | `src/db/pool.rs` | Per-call-site buckets of the same metric, keyed by `&'static str` labels, so `/diagnostic` can attribute the wait to the checkout that caused it. | Label set is fixed by construction (finite explicit checkout sites — never grows under load). Same PERF-10 trigger as `CHECKOUT_WAIT`. |
| `TMP_SEQ` | `src/torrent/files.rs` | `AtomicU64` making install tmp names unique per call (`tmp-<pid>-<n>`); a deterministic `tmp-<pid>` name let a concurrent install of the same ZIM delete the first install's in-flight tmp (B5). | Resets to 0 on restart — safe because names also carry the pid and stale-tmp cleanup is mtime-gated (`STALE_TMP_AGE`) and skips the current call's tmp. |
| `INSERTS_SINCE_PRUNE` | `src/audit.rs` | `AtomicU64` write counter driving the audit table's bounded retention (prune past `AUDIT_MAX_ROWS` every `AUDIT_PRUNE_EVERY` inserts, OWASP A09). Lives in the process, not the table, because the alternative is a `COUNT(*)` per write. | Resets to 0 on restart → the first prune happens up to `AUDIT_PRUNE_EVERY` inserts late. Harmless: the cap is a ceiling with slack, and every writer goes through `audit::insert()`, which owns the counter and the prune together. |
| `LAST_DENIED_AUDIT_SECS` | `src/serve/middleware.rs` | `AtomicU64` second-stamp making `access.denied` once-per-second process-wide, so an unauthenticated attacker cannot use the audit table as storage or the auth-failure path as a flood (the lockout *trip* is exempt and always recorded — it is the interesting signal). | Resets on restart (≤ 1 extra row per process). Worst case under contention: two rows in the same second (Relaxed swap races), never a missed second. |
| `DEPRECATION_WARNED` | `src/serve/handlers/search.rs` | `AtomicBool` once-per-process warn for the deprecated `query` parameter alias (subsequent uses log `debug!`), so a pinned client can't flood the log. | Resets on restart (≤ 1 extra warn per process). Retire when the `query` alias is removed. |
| `IN_FLIGHT` | `src/serve/handlers/indexing.rs` | `LazyLock<Mutex<HashMap<String, u32>>>` in-flight guard for `POST /index` (2026-12, F1): ZIM name → count of runs currently in flight, plus the `BULK_SENTINEL` (`"*"`) entry while a bulk run covers every name. Covered names are dropped from the spawn set, so a repeated trigger is a 200 `started: false` no-op. Kept out of `AppState` deliberately (2026-12 review, Architecture m3) so the handler test seams (`in_flight_preseed` / `in_flight_reset`) can drive it without constructing state; no module outside the handler reads it. | In-process only — honest for a single-instance service: cross-process overlap is already covered by `index_zims`' per-ZIM `pg_try_advisory_lock`, and Postgres (not this map) is the restart-authoritative state; a restart resets to empty (in-flight runs die with the process). The mutex is never held across an await; each spawned task holds an RAII `InFlightGuard` whose `Drop` decrements, so a panic still releases its share. |

## Memoized statics (not shared mutable state)

Built once, immutable, deterministic — no cross-instance or cross-test
state. Listed so a grep for `static` stays auditable:

- `QID_RE` — `src/zim/index.rs` — `OnceLock<regex::Regex>`, regex memo.
- `RUN_NONCE` — `src/zim/index.rs` — `OnceLock<String>`, per-process nonce
  (hex wall-time + nanos) making the index-checkpoint directory unique across
  PID reuse, so a checkpoint left by a dead incarnation is never loaded by a
  new process; stable for the life of the process (computed on first use).
- `SETTING_DEFS` — `src/settings/defs.rs` — `LazyLock` settings table, the
  single source of truth for settings policy (constant data, not state).
- `INDEX_STAMPED` / `SEARCH_STAMPED` / `SETTINGS_STAMPED` /
  `CATALOG_STAMPED` / `ACTIVITY_STAMPED` — `src/serve/handlers/web.rs` —
  `LazyLock<String>` memos of the asset-stamped web pages. Forced at router
  build (`prime_stamped_pages`) so a malformed page trips at boot, not on
  the first request.
- `DEFAULTS` (fn-local) — `src/settings/defs.rs` — `LazyLock` memo of the
  seed-defaults map.
- `SPEC` / `SPEC_JSON` (fn-local) — `src/serve/openapi.rs` — `LazyLock`
  memo of the OpenAPI spec.
- `NEWLINE_RE` (fn-local) — `src/zim/index.rs` — `OnceLock<regex::Regex>`
  regex memo for the 3+-newline collapse in snippet generation.
- `ANCHOR` (fn-local) — `src/access/ratelimit.rs` — `OnceLock<Instant>`,
  the rate limiter's process-lifetime monotonic clock anchor
  (`monotonic_ns`); only differences between readings feed the bucket
  math, so the anchor point itself is irrelevant.

## Test-only statics (out of the DI scope)

`LIB_SKIPPED`, `DB_LOCK`, `DB_CV` (`src/testing.rs`, module-gated
`cfg(any(test, feature = "testing"))`), `EMBED_TESTS_LOCK`
(`src/embed/pipeline.rs`), `IN_FLIGHT_TEST_LOCK`
(`src/serve/handlers/indexing.rs`, the only top-level `#[cfg(test)]`
static — the mutual-exclusion seam for the `IN_FLIGHT` test seams),
`COUNTER` (`src/settings/auth.rs`,
`#[cfg(test)]`), the `A`/`B` flags in `src/startup.rs` test modules, the
`RT` fallback-runtime memo and `TEST_LOCK` (fn-local, `src/testing.rs`),
and the `ROW` fixture-url counter (fn-local, poller test helper).
These exist only under `cfg(test)` / test support and are not DI
exceptions.

## Migration number 014 (historical)

Migration number 014 was reserved by the deferred PERF-4 decision: the
2026-09 measurement recorded KEEP for `idx_articles_title_prefix` (see
`docs/perf-notes.md` — the fixed drop rule was not met), so
`migrations/014_articles_title_prefix_drop.sql` was never created. Number
014 was subsequently allocated to `migrations/014_drop_dead_schema.sql`. A
future migration could still be a durable replacement for a global above
(e.g. persisting `EMBED_FAILS` as an `embed_fail_count` column).
