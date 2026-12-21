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
//!   `snapshot`'s `embedded_hint`), so an open Library tab does not pay a
//!   fresh `count(*)` every refresh.
//!
//! The four statements run concurrently ([`tokio::join!`]): they are
//! independent, and serializing them multiplied the panel's latency by the
//! number of pool checkouts it needed.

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

/// Run the four introspection statements concurrently.
///
/// `embedded_hint` is the count the vector-index probe already holds
/// (snapshot-cached, at most `crate::embed::vector_index::VECTOR_INDEX_SNAPSHOT_TTL` (300 s)
/// old); when present it is reported as-is instead of re-running
/// `count(*) … embedding IS NOT NULL`. `None` (probe failed, or no hint
/// available) falls back to the exact count.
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
    let embedded_fut = raw::fetch_scalar_optional::<i64, _, _>(
        pool,
        "SELECT count(*) FROM articles WHERE embedding IS NOT NULL",
        |q| q,
    );

    let (size, tables, indexes, embedded) =
        tokio::join!(size_fut, tables_fut, indexes_fut, embedded_fut);

    let tables = tables?;
    let articles = ArticleStats {
        rows_estimate: tables
            .iter()
            .find(|t| t.name == "articles")
            .map(|t| t.rows_estimate)
            .unwrap_or(0),
        embedded: match embedded_hint {
            Some(hint) => hint,
            None => embedded?.unwrap_or(0),
        },
    };
    Ok(DbStats {
        db_size_bytes: size?.unwrap_or(0),
        tables,
        indexes: indexes?,
        articles,
    })
}
