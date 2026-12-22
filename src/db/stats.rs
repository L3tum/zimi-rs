//! Database introspection for the operator-facing stats panel.
//!
//! SQL for `GET /db-stats` lives here rather than in the presentation layer
//! (boundary lints P2/P4). Cost profile — every statement is catalog-sized,
//! which is what lets the Library panel refresh on every open with no
//! server-side cache:
//!
//! - `pg_database_size` / `pg_total_relation_size` / `pg_relation_size` are
//!   catalog lookups, not scans.
//! - Table row counts are `pg_stat_user_tables` **estimates** (autovacuum
//!   stats). Approximate by design: an exact `count(*)` on a million-row
//!   table is not a panel query.
//! - The embedded-row count is either an exact index-only scan on the
//!   partial `idx_articles_embedding` index, or — the normal case — the
//!   count the vector-index probe already measured (see
//!   `snapshot`'s `embedded_hint`), in which case the statement is **not
//!   sent at all**: an open Library tab costs three statements per refresh,
//!   not four, and never re-counts `articles` while a reindex has the pool
//!   tightest.
//!
//! The statements run concurrently ([`tokio::join!`]): they are independent,
//! and serializing them multiplied the panel's latency by the number of pool
//! checkouts it needed.

use serde::Serialize;
use sqlx::postgres::PgRow;
use sqlx::{FromRow, Row};
use utoipa::ToSchema;

use super::raw;
use super::Pool;
use crate::error::Result;

/// One user table: estimated live rows and on-disk total size.
#[derive(Debug, Serialize, ToSchema)]
pub struct TableStat {
    /// Table name. Comes from `pg_stat_user_tables`, i.e. every non-system
    /// table visible to the connection's `search_path` (this deployment has
    /// one schema; a second one would show up here too — unlike
    /// [`DbStats::indexes`], which is filtered to `public`).
    pub name: String,
    /// Live-row estimate from `pg_stat_user_tables` (autovacuum stats —
    /// approximate by design; exact counts on million-row tables are not).
    pub rows_estimate: i64,
    /// Total on-disk size in bytes, indexes and TOAST included
    /// (`pg_total_relation_size`).
    pub total_bytes: i64,
    /// Indexes on this table (`pg_index` count).
    pub index_count: i32,
}

impl<'r> FromRow<'r, PgRow> for TableStat {
    fn from_row(row: &'r PgRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            name: row.try_get("name")?,
            rows_estimate: row.try_get::<i64, _>("rows_estimate")?,
            total_bytes: row.try_get::<i64, _>("total_bytes")?,
            index_count: row.try_get::<i32, _>("index_count")?,
        })
    }
}

/// One user index: size and validity.
#[derive(Debug, Serialize, ToSchema)]
pub struct IndexStat {
    /// Table the index belongs to.
    pub table: String,
    /// Index name.
    pub name: String,
    /// Index size in bytes (`pg_relation_size`).
    pub bytes: i64,
    /// `pg_index.indisvalid`: false after a failed/in-progress
    /// `CREATE INDEX CONCURRENTLY` (an invalid index is not used by the
    /// planner and must be dropped + rebuilt).
    pub valid: bool,
}

impl<'r> FromRow<'r, PgRow> for IndexStat {
    fn from_row(row: &'r PgRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            table: row.try_get("table")?,
            name: row.try_get("name")?,
            bytes: row.try_get::<i64, _>("bytes")?,
            valid: row.try_get::<bool, _>("valid")?,
        })
    }
}

/// `articles` aggregates.
#[derive(Debug, Serialize, ToSchema)]
pub struct ArticleStats {
    /// Live-row estimate (see [`TableStat::rows_estimate`]).
    pub rows_estimate: i64,
    /// Exact count of rows with a non-NULL `embedding`.
    pub embedded: i64,
}

/// Everything `GET /db-stats` reports from the database side. The ZIM
/// inventory comes from the in-memory manager, so it is composed by the
/// handler ([`crate::serve::db_stats`]).
#[derive(Debug, Serialize, ToSchema)]
pub struct DbStats {
    /// `pg_database_size(current_database())` in bytes — **this database
    /// only**. Postgres' `pg_database_size` is per-database, so other
    /// databases on the same cluster (and cluster-level wal/temp files) are
    /// not included; read it as "what this ZIM service's schema costs", not
    /// "what the server costs".
    pub db_size_bytes: i64,
    /// Every user table (see [`TableStat::name`] for the scope), largest
    /// first.
    pub tables: Vec<TableStat>,
    /// Every user-table index in the public schema, largest first.
    pub indexes: Vec<IndexStat>,
    /// `articles` aggregates.
    pub articles: ArticleStats,
}

/// Run the introspection statements concurrently: three when `embedded_hint`
/// is `Some`, four when it is `None`.
///
/// `embedded_hint` is the count the vector-index probe already holds
/// (snapshot-cached, at most `crate::embed::vector_index::VECTOR_INDEX_SNAPSHOT_TTL` (300 s)
/// old). When present it is reported as-is **and the count statement is
/// never built or awaited** — not merely discarded — because `tokio::join!`
/// polls every future it is handed, so a constructed count would cost a pool
/// checkout plus a scan over `articles` on every panel refresh. `None` (probe
/// failed, or no hint available) falls back to the exact count, as before.
///
/// The behavior is pinned by `embedded_hint_skips_the_count_statement`
/// (this module's test module).
pub async fn snapshot(pool: &Pool, embedded_hint: Option<i64>) -> Result<DbStats> {
    let size_fut = raw::fetch_scalar_optional::<i64, _, _>(
        pool,
        "SELECT pg_database_size(current_database())",
        |q| q,
    );
    let tables_fut = raw::fetch_all::<TableStat, _, _>(
        pool,
        "SELECT s.relname AS name, s.n_live_tup AS rows_estimate, \
               pg_total_relation_size(s.relid) AS total_bytes, \
               (SELECT count(*)::int FROM pg_index ix WHERE ix.indrelid = s.relid) AS index_count \
         FROM pg_stat_user_tables s \
         ORDER BY pg_total_relation_size(s.relid) DESC",
        |q| q,
    );
    let indexes_fut = raw::fetch_all::<IndexStat, _, _>(
        pool,
        "SELECT t.relname AS \"table\", i.relname AS name, \
               pg_relation_size(i.oid) AS bytes, ix.indisvalid AS valid \
         FROM pg_index ix \
         JOIN pg_class i ON i.oid = ix.indexrelid \
         JOIN pg_class t ON t.oid = ix.indrelid \
         JOIN pg_namespace n ON n.oid = t.relnamespace \
         WHERE n.nspname = 'public' \
         ORDER BY pg_relation_size(i.oid) DESC",
        |q| q,
    );
    // The exact count is LAZY: with a hint it is never built, let alone
    // awaited. `tokio::join!` polls everything it is handed, so an
    // unconditionally constructed `embedded_fut` would take a fourth pool
    // checkout and re-scan `articles` on every panel refresh even though its
    // value is discarded — i.e. exactly while an operator is watching the DB
    // panel during a reindex, when the pool is tightest. Keeping the query
    // inside a block that only constructs it on the `None` arm makes the hint
    // path three concurrent statements; the `None` path is unchanged
    // (statement + error semantics identical to the old unconditional one).
    let embedded_fut = async move {
        if embedded_hint.is_some() {
            return Ok(embedded_hint);
        }
        raw::fetch_scalar_optional::<i64, _, _>(
            pool,
            "SELECT count(*) FROM articles WHERE embedding IS NOT NULL",
            |q| q,
        )
        .await
    };

    let (size, tables, indexes, embedded) =
        tokio::join!(size_fut, tables_fut, indexes_fut, embedded_fut);

    let tables = tables?;
    let articles = ArticleStats {
        rows_estimate: tables
            .iter()
            .find(|t| t.name == "articles")
            .map(|t| t.rows_estimate)
            .unwrap_or(0),
        // `Some(hint)` short-circuits inside `embedded_fut` (no query); the
        // `None` arm ran the exact count and propagated its error, `NULL`
        // (impossible for `count(*)`) reading as 0 — both as before.
        embedded: embedded?.unwrap_or(0),
    };
    Ok(DbStats {
        db_size_bytes: size?.unwrap_or(0),
        tables,
        indexes: indexes?,
        articles,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use sqlx::Executor;

    /// Probe schema, deliberately NOT in the default `search_path`: only the
    /// test's own pool (which sets `search_path` explicitly, see
    /// [`SET_PROBE_SEARCH_PATH`]) resolves an unqualified `articles` to these
    /// objects, so the shared dev schema behaves normally for every other test
    /// and every other connection.
    const PROBE: &str = "zimservice_dbstats_probe";

    /// The probe pool's session GUC. The probe schema shadows `public` for
    /// *unqualified* names; `pg_catalog` is still searched implicitly, so the
    /// three catalog statements of [`snapshot`] are untouched by it.
    const SET_PROBE_SEARCH_PATH: &str = "SET search_path = 'zimservice_dbstats_probe', public";

    /// The statement under test, for the assertion messages.
    const COUNT_SQL: &str = "count(*) … embedding IS NOT NULL";

    /// Build the probe objects on the base pool (fully-qualified names, so no
    /// `search_path` dependency):
    ///
    /// - `{PROBE}.ticks` — a sequence with the default `CACHE 1`, so every
    ///   `nextval` is one visible increment.
    /// - `{PROBE}.tick()` — a VOLATILE function returning exactly one row whose
    ///   `embedding` is that `nextval` (non-NULL, so the count's `WHERE`
    ///   keeps it).
    /// - `{PROBE}.articles` — a VIEW over `tick()`, i.e. a shadow of
    ///   `public.articles` whose *scan* is an observable side effect.
    ///
    /// That shadow is the seam: `SELECT count(*) FROM articles WHERE embedding
    /// IS NOT NULL` issued on a probe-`search_path` connection must execute
    /// `tick()`, so "was the statement sent?" becomes a deterministic
    /// `last_value` read rather than a timing guess — and the answer stays
    /// readable even though [`snapshot`] **discards** the count's value (and
    /// its error) whenever a hint is present, which is exactly why an
    /// error/value-based probe cannot prove anything here.
    async fn setup_probe(base: &Pool) {
        // Idempotent: a leaked probe from a panicking earlier run is rebuilt.
        teardown_probe(base).await;
        for ddl in [
            format!("CREATE SCHEMA {PROBE}"),
            format!("CREATE SEQUENCE {PROBE}.ticks"),
            format!(
                "CREATE FUNCTION {PROBE}.tick() RETURNS TABLE(embedding int) LANGUAGE sql \
                 VOLATILE AS $$ SELECT nextval('{PROBE}.ticks') $$"
            ),
            format!("CREATE VIEW {PROBE}.articles AS SELECT embedding FROM {PROBE}.tick()"),
        ] {
            crate::db::raw::execute(base, &ddl, |q| q)
                .await
                .expect("probe DDL");
        }
    }

    /// Remove the probe (CASCADE drops the view, function and sequence).
    /// Best-effort: a probe left behind by a panicking run is invisible to
    /// every other test (nothing else has it in its `search_path`) and is
    /// swept by the next [`setup_probe`].
    async fn teardown_probe(base: &Pool) {
        let sql = format!("DROP SCHEMA IF EXISTS {PROBE} CASCADE");
        let _ = crate::db::raw::execute(base, &sql, |q| q).await;
    }

    /// Number of `nextval`s issued so far — one per scan of the shadow view.
    ///
    /// Sequence state is not MVCC, so a plain read on another connection sees
    /// other sessions' allocations immediately; `last_value` alone cannot be
    /// the counter, though, because a *fresh* sequence reads `1 / is_called
    /// = false` and its first `nextval` therefore leaves `last_value` at `1`
    /// too. The `last_value + is_called` expression (the canonical "value the
    /// next `nextval` returns") steps by exactly 1 per call, including the
    /// first.
    async fn ticks(base: &Pool) -> i64 {
        let sql = format!(
            "SELECT COALESCE(last_value, 0) + CASE WHEN is_called THEN 1 ELSE 0 END \
             FROM {PROBE}.ticks"
        );
        crate::db::raw::fetch_scalar_optional::<i64, _, _>(base, &sql, |q| q)
            .await
            .expect("read probe counter")
            .expect("sequence always returns a row")
    }

    /// A pool on the same database whose every connection runs under the probe
    /// `search_path` — so `snapshot`'s three catalog statements behave as
    /// they always do, and its optional count hits [`PROBE`]'s shadow instead
    /// of `public.articles`.
    ///
    /// Built directly (not `testing::test_pool`) because that helper cannot
    /// carry an `after_connect` hook; the gate + exclusive slot already came
    /// from `test_pool`, and the DSN is its own source of truth.
    async fn probe_pool() -> Pool {
        let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://zimservice:zimservice@127.0.0.1:5432/zimservice".into()
        });
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .min_connections(0)
            .test_before_acquire(false)
            .acquire_timeout(std::time::Duration::from_secs(10))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    conn.execute(SET_PROBE_SEARCH_PATH).await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("probe pool")
    }

    /// Pins the perf fix: **a supplied `embedded_hint` must mean the
    /// `articles` count statement is never built or awaited**, not merely that
    /// its value goes unreported.
    ///
    /// Mechanism: the probe shadow (see [`setup_probe`]) turns "the statement
    /// ran" into a sequence increment observable on a *different* connection,
    /// so the assertion is not fooled by `snapshot` discarding the count (and
    /// its error) on the hint path — the reason a `search_path`-breaks-the-
    /// query probe would pass vacuously against the unfixed build.
    #[tokio::test]
    async fn embedded_hint_skips_the_count_statement() {
        // DB gate + the cross-process exclusive slot (a counted skip, or a
        // hard failure under `ZIMSERVICE_REQUIRE_DB`, inside `test_pool`).
        let Some((base, _guard)) = crate::testing::test_pool().await else {
            return;
        };
        // The no-hint arm still needs a real `articles` to count.
        crate::db::migrate::run_migrations(&base)
            .await
            .expect("migrations");
        setup_probe(&base).await;
        let pool = probe_pool().await;

        // ── 1. `None`: the count IS issued (and this pool proves it) ───────
        // Without this arm, an "optimization" that skipped the count in *both*
        // arms (reporting 0) would keep the hint assertion green: this is the
        // no-vacuous-green half of the pin.
        let before = ticks(&base).await;
        let stats = snapshot(&pool, None).await.expect("no-hint snapshot");
        let issued = ticks(&base).await - before;
        assert!(
            issued >= 1,
            "the {COUNT_SQL} fallback must still run when embedded_hint is None \
             (probe tick fired {issued} times)"
        );
        // The value it reports is the probe's (1), never the real table's —
        // proof that the statement executed through the shadow.
        assert_eq!(
            stats.articles.embedded, 1,
            "the no-hint arm must report the {COUNT_SQL} it just ran (the probe \
             shadow counts exactly 1)"
        );
        // The three catalog statements are unchanged: `pg_database_size` read
        // the real database through the probe search_path.
        assert!(
            stats.db_size_bytes > 0,
            "the catalog statements must still run: {:?}",
            stats.db_size_bytes
        );

        // ── 2. `Some(hint)`: zero statements against `articles` ───────────
        let before = ticks(&base).await;
        let stats = snapshot(&pool, Some(9_000_000))
            .await
            .expect("hinted snapshot");
        let issued = ticks(&base).await - before;
        assert_eq!(
            issued, 0,
            "with a hint the {COUNT_SQL} must not be built or awaited at all \
             (join! polls everything it is handed, so a constructed future costs \
             a pool checkout + a scan); the probe tick fired {issued} time(s)"
        );
        assert_eq!(
            stats.articles.embedded, 9_000_000,
            "the hint is still reported as-is"
        );

        teardown_probe(&base).await;
        pool.close().await;
    }
}
