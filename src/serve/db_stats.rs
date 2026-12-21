//! `GET /db-stats`: database size, counts, and index health for the
//! Library page's status panel — the operator-facing "what does the DB
//! actually hold" view (indexes, sizes, counts).
//!
//! This file is presentation only: it composes [`crate::db::stats::snapshot`]
//! (the SQL, which lives in the persistence layer per boundary lints P2/P4)
//! with the in-memory ZIM inventory and the vector-index probe. The response
//! carries aggregates only — no rows, no secrets, no per-ZIM paths.
//!
//! Access: gated like the other operator reads — the admin credential in
//! `access.mode == "password"`, open in open mode (see
//! [`crate::serve::middleware::AuthContext::require_operator_read`]). Table and
//! index *names* plus sizes are deployment topology; unlike `/health`
//! (connectivity + counts) this endpoint enumerates internal structure, so
//! it is not a public read.

use axum::extract::State;
use axum::Json;
use serde::Serialize;
use utoipa::ToSchema;

use crate::db::stats::{ArticleStats, IndexStat, TableStat};
use crate::error::Result;
use crate::serve::diagnostics::VectorIndexDiagnostic;
use crate::serve::middleware::AuthContext;
use crate::serve::openapi::ErrorResponse;
use crate::state::AppState;

/// ZIM inventory by index status (in-memory manager — the same counts the
/// Library page groups by).
#[derive(Debug, Serialize, ToSchema)]
pub struct ZimStatusCounts {
    /// ZIMs discovered on disk.
    pub total: i64,
    /// Indexed and searchable.
    pub ready: i64,
    /// Index run in flight.
    pub indexing: i64,
    /// Never indexed — not searchable yet.
    pub pending: i64,
    /// Last index run failed (reasons: `/list`'s `index_error`).
    pub error: i64,
    /// Anything else (defensive bucket; 0 in normal operation).
    pub other: i64,
}

/// Full `GET /db-stats` response — the DB aggregates from
/// [`crate::db::stats::snapshot`] plus the in-memory ZIM inventory.
#[derive(Debug, Serialize, ToSchema)]
pub struct DbStatsResponse {
    /// `pg_database_size(current_database())` in bytes — **this database
    /// only**. Postgres' `pg_database_size` is per-database, so other
    /// databases on the same cluster (and cluster-level wal/temp files) are
    /// not included; read it as "what this ZIM service's schema costs", not
    /// "what the server costs".
    pub db_size_bytes: i64,
    /// Every user table, largest first.
    pub tables: Vec<TableStat>,
    /// Every user-table index in the public schema, largest first.
    pub indexes: Vec<IndexStat>,
    /// `articles` aggregates.
    pub articles: ArticleStats,
    /// ZIM inventory by status.
    pub zims: ZimStatusCounts,
    /// Partial `idx_articles_embedding` state incl. the sequential-scan
    /// degradation note (same probe as `/diagnostic`; absent when the
    /// catalog probe fails).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_index: Option<VectorIndexDiagnostic>,
}

/// Build the panel snapshot: probe first, then the DB aggregates (the
/// probe's count is reused instead of re-counting embeddings), then the
/// in-memory ZIM counts.
pub async fn db_stats_snapshot(state: &AppState) -> Result<DbStatsResponse> {
    // Same probe `/diagnostic` serves — snapshot-cached inside embed, so
    // this is a mutex read unless the snapshot is stale. It stays on the
    // primary pool because publishing the snapshot also feeds the auto-embed
    // build decision, which must not act on replica lag.
    let vector_index =
        crate::embed::vector_index_diagnostic(&state.vector_index_snapshot, &state.db)
            .await
            .map(|d| VectorIndexDiagnostic {
                embedded_rows: d.embedded_rows,
                index: d.index,
                degraded: d.degraded,
                count_at: d.count_at,
            });

    // The probe just measured `count(*) … embedding IS NOT NULL`; hand it to
    // the snapshot instead of paying for that count again per refresh.
    let embedded_hint = vector_index.as_ref().map(|v| v.embedded_rows);
    let stats = crate::db::stats::snapshot(state.db_read_or_primary(), embedded_hint).await?;

    // In-memory manager counts (no DB read): same rows as `list_zims`.
    let mut zims = ZimStatusCounts {
        total: 0,
        ready: 0,
        indexing: 0,
        pending: 0,
        error: 0,
        other: 0,
    };
    for z in state.zims.list() {
        zims.total += 1;
        match z.index_status.as_str() {
            "ready" => zims.ready += 1,
            "indexing" => zims.indexing += 1,
            "pending" => zims.pending += 1,
            "error" => zims.error += 1,
            _ => zims.other += 1,
        }
    }

    Ok(DbStatsResponse {
        db_size_bytes: stats.db_size_bytes,
        tables: stats.tables,
        indexes: stats.indexes,
        articles: stats.articles,
        zims,
        vector_index,
    })
}

#[utoipa::path(
    get,
    path = "/db-stats",
    responses(
        (status = 200, description = "Database size/counts/index aggregates", body = DbStatsResponse),
        (status = 401, description = "Password mode, no valid admin token", body = ErrorResponse),
        (status = 503, description = "Database unreachable", body = ErrorResponse)
    )
)]
/// `GET /db-stats` handler — the gate plus [`db_stats_snapshot`].
pub async fn get_db_stats(
    State(state): State<AppState>,
    auth: AuthContext,
) -> Result<Json<DbStatsResponse>> {
    // Operator read: admin credential in password mode, open in open mode.
    auth.require_operator_read()?;
    Ok(Json(db_stats_snapshot(&state).await?))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn response_serializes_with_expected_shape() {
        let r = DbStatsResponse {
            db_size_bytes: 12345,
            tables: vec![TableStat {
                name: "articles".into(),
                rows_estimate: 10,
                total_bytes: 8192,
                index_count: 5,
            }],
            indexes: vec![IndexStat {
                table: "articles".into(),
                name: "idx_articles_embedding".into(),
                bytes: 4096,
                valid: true,
            }],
            articles: ArticleStats {
                rows_estimate: 10,
                embedded: 7,
            },
            zims: ZimStatusCounts {
                total: 2,
                ready: 1,
                indexing: 0,
                pending: 1,
                error: 0,
                other: 0,
            },
            vector_index: None,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["db_size_bytes"], 12345);
        assert_eq!(v["articles"]["embedded"], 7);
        assert_eq!(v["tables"][0]["rows_estimate"], 10);
        assert_eq!(v["indexes"][0]["table"], "articles");
        assert_eq!(v["zims"]["pending"], 1);
        // Absent, not null: the panel distinguishes "probe failed" from 0.
        assert!(v.get("vector_index").is_none());
    }
}
