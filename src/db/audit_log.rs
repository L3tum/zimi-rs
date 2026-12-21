//! `audit_log` table access — the **read** side of the task/audit log.
//!
//! The write side (event shape, best-effort insert, bounded retention)
//! lives in [`crate::audit`]; the SQL to page through stored events lives
//! here, so the presentation layer owns no SQL (boundary lints:
//! `scripts/check-raw-sql.sh` rule 2 and `scripts/check-boundaries.sh`
//! P2/P4, which cover all of `src/serve/`). `GET /audit` is the only
//! consumer: [`crate::serve::handlers::audit`].
//!
//! Two SQL shapes share one `WHERE` builder:
//! - **paging** (no `min_id`): newest-first page + a `count(*)` for the
//!   viewer's pager bounds;
//! - **follow** (`min_id`): rows strictly above the cursor, ascending, and
//!   **no** `count(*)` — a cursor read is a delta, and this is the shape an
//!   auto-refreshing viewer is meant to use (see `web/activity.js`).
//!
//! Every filter value is bound (never interpolated); LIKE wildcards in the
//! free-text filter are escaped via `crate::util::escape_like` and the
//! statements carry `ESCAPE '\'`.

use serde::{Deserialize, Serialize};
use sqlx::postgres::PgRow;
use sqlx::{FromRow, Row};
use utoipa::ToSchema;

use super::raw;
use super::Pool;
use crate::error::Result;

/// One stored event as served to the UI.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuditEntry {
    /// Monotonic row id — the UI's follow cursor (`min_id`).
    pub id: i64,
    /// RFC 3339 (UTC); the UI renders it as a local time.
    pub ts: String,
    /// Event category (`system`, `access`, `settings`, `zim`, `download`,
    /// `task`, `catalog`, `collection`).
    pub category: String,
    /// Dotted action name (`download.queued`).
    pub action: String,
    /// Actor label (`admin`, `read-only`, `anonymous`, `system`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    /// Client IP when the event was request-driven.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addr: Option<String>,
    /// What was acted on (name / id / key list), if anything.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// `started` | `ok` | `error` | `cancelled`.
    pub status: String,
    /// Structured extra context (never secrets).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Value>,
}

impl<'r> FromRow<'r, PgRow> for AuditEntry {
    fn from_row(row: &'r PgRow) -> std::result::Result<Self, sqlx::Error> {
        let ts: chrono::DateTime<chrono::Utc> = row.try_get("ts")?;
        Ok(Self {
            id: row.try_get("id")?,
            ts: ts.to_rfc3339(),
            category: row.try_get("category")?,
            action: row.try_get("action")?,
            actor: row.try_get("actor")?,
            addr: row.try_get("addr")?,
            target: row.try_get("target")?,
            status: row.try_get("status")?,
            detail: row.try_get("detail")?,
        })
    }
}

/// `GET /audit` response page.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuditPage {
    /// Newest-first (paging mode) or oldest-first (follow mode) — see
    /// [`query`].
    pub events: Vec<AuditEntry>,
    /// Largest id the query saw (0 when none) — the follow cursor.
    pub max_id: i64,
    /// Total events matching the current filters (across all pages) — the
    /// Activity viewer's pager bounds. Omitted in follow mode (a cursor
    /// read reports only the new rows).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<i64>,
}

/// Query parameters. `min_id` switches to *follow* mode (ids strictly
/// greater, ascending — the Activity tab prepends them to a newest-first
/// list); without it, plain newest-first paging via `offset`.
#[derive(Debug, Default, Deserialize)]
pub struct AuditQuery {
    #[serde(default)]
    /// Page size, clamped 1..=`AUDIT_LIMIT_MAX` (default
    /// `AUDIT_LIMIT_DEFAULT`) by `clamp_limit`.
    pub limit: Option<i64>,
    #[serde(default)]
    /// Row offset for paging (ignored in follow mode).
    pub offset: Option<i64>,
    #[serde(default)]
    /// Exact-match category filter.
    pub category: Option<String>,
    #[serde(default)]
    /// Exact-match outcome filter (`started` / `ok` / `error` / …).
    pub status: Option<String>,
    #[serde(default)]
    /// Substring match (case-insensitive) against action, target, actor.
    pub q: Option<String>,
    #[serde(default)]
    /// Follow cursor: return only events with id greater than this, ascending.
    pub min_id: Option<i64>,
}

/// Cap on `limit` — the UI never asks for more than a screenful; anything
/// larger is a client bug or a scrape, and rows carry free-text columns.
const AUDIT_LIMIT_MAX: i64 = 500;
const AUDIT_LIMIT_DEFAULT: i64 = 50;

/// The one clamp rule for `limit` — the handler and the query both go
/// through here (a test that re-derived the expression in 2026-12 drifted
/// from this code without failing: call this, never restate it).
pub fn clamp_limit(raw: Option<i64>) -> i64 {
    raw.unwrap_or(AUDIT_LIMIT_DEFAULT).clamp(1, AUDIT_LIMIT_MAX)
}

/// The shared `WHERE` shape: category + outcome equality, then a literal
/// substring match across the human-readable columns. Parameter positions
/// are fixed across the paging, follow, and COUNT statements:
/// `$1` category, `$2` status, `$3` pattern.
const TEXT_CLAUSE: &str = "($3::text IS NULL \
     OR action ILIKE $3 ESCAPE '\\' \
     OR target ILIKE $3 ESCAPE '\\' \
     OR COALESCE(actor, '') ILIKE $3 ESCAPE '\\')";

/// The columns every statement selects (one list, so the shapes cannot
/// drift from each other or from [`AuditEntry`]).
const SELECT_COLUMNS: &str = "id, ts, category, action, actor, addr, target, status, detail";

/// Assemble and run the page query (see the module docs for the two shapes).
pub async fn query(pool: &Pool, q: &AuditQuery) -> Result<AuditPage> {
    let limit = clamp_limit(q.limit);
    // Filter values go through the audit writer's sanitizer: they end up
    // back in a UI cell and in mirrored log lines, so control characters
    // must not survive a round trip (log-injection).
    let category = q.category.as_deref().map(crate::util::sanitize);
    let status = q.status.as_deref().map(crate::util::sanitize);
    // Substring filter: escape LIKE metacharacters so a literal `%` in the
    // search box matches text, not a wildcard. Empty-after-trim is absent.
    let pattern =
        q.q.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| format!("%{}%", crate::util::escape_like(s)));
    let events: Vec<AuditEntry> = match q.min_id {
        Some(min_id) => {
            raw::fetch_all(
                pool,
                &format!(
                    "SELECT {SELECT_COLUMNS} \
                     FROM audit_log \
                     WHERE id > $4 AND ($1::text IS NULL OR category = $1) \
                       AND ($2::text IS NULL OR status = $2) \
                       AND {TEXT_CLAUSE} \
                     ORDER BY id ASC LIMIT $5"
                ),
                |qb| {
                    qb.bind(category.as_deref())
                        .bind(status.as_deref())
                        .bind(pattern.as_deref())
                        .bind(min_id)
                        .bind(limit)
                },
            )
            .await?
        }
        None => {
            let offset = q.offset.unwrap_or(0).max(0);
            raw::fetch_all(
                pool,
                &format!(
                    "SELECT {SELECT_COLUMNS} \
                     FROM audit_log \
                     WHERE ($1::text IS NULL OR category = $1) \
                       AND ($2::text IS NULL OR status = $2) \
                       AND {TEXT_CLAUSE} \
                     ORDER BY id DESC OFFSET $4 LIMIT $5"
                ),
                |qb| {
                    qb.bind(category.as_deref())
                        .bind(status.as_deref())
                        .bind(pattern.as_deref())
                        .bind(offset)
                        .bind(limit)
                },
            )
            .await?
        }
    };
    let max_id = events.iter().map(|e| e.id).max().unwrap_or(0);
    // Total across all pages, only for paging reads (the pager's bounds).
    // A follow read is a delta and skips the extra COUNT round-trip.
    let total = match q.min_id {
        None => {
            raw::fetch_scalar_optional::<i64, _, _>(
                pool,
                &format!(
                    "SELECT count(*) FROM audit_log \
                     WHERE ($1::text IS NULL OR category = $1) \
                       AND ($2::text IS NULL OR status = $2) \
                       AND {TEXT_CLAUSE}"
                ),
                |qb| {
                    qb.bind(category.as_deref())
                        .bind(status.as_deref())
                        .bind(pattern.as_deref())
                },
            )
            .await?
        }
        Some(_) => None,
    };
    Ok(AuditPage {
        events,
        max_id,
        total,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Poll [`query`] until the writer's detached `record_on` inserts have
    /// landed (bounded: a missing write fails, it does not hang). The audit
    /// write path is deliberately fire-and-forget, so a test of it must
    /// wait for the rows rather than assume them.
    async fn wait_for_rows(pool: &Pool, category: &str, want: usize) -> Vec<AuditEntry> {
        for _ in 0..100 {
            let page = query(
                pool,
                &AuditQuery {
                    category: Some(category.to_string()),
                    limit: Some(50),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            if page.events.len() >= want {
                return page.events;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("{want} audit rows for category {category} never landed");
    }

    #[test]
    fn entry_serializes_with_expected_shape() {
        let e = AuditEntry {
            id: 7,
            ts: "2026-01-02T03:04:05+00:00".into(),
            category: "task".into(),
            action: "index.completed".into(),
            actor: Some("system".into()),
            addr: None,
            target: Some("wiki_en".into()),
            status: "ok".into(),
            detail: Some(json!({"articles": 10})),
        };
        let v = serde_json::to_value(&e).unwrap();
        assert_eq!(v["id"], 7);
        assert_eq!(v["action"], "index.completed");
        assert_eq!(v["detail"]["articles"], 10);
        assert!(v.get("addr").is_none(), "absent, not null");
    }

    /// The clamp contract, asserted against the code that runs (the
    /// 2026-12 review's `limit_clamps` test restated the expression here
    /// and so could never catch a change to it).
    #[test]
    fn clamp_limit_is_the_shared_rule() {
        assert_eq!(clamp_limit(None), AUDIT_LIMIT_DEFAULT);
        assert_eq!(clamp_limit(Some(0)), 1, "0 clamps up");
        assert_eq!(clamp_limit(Some(-5)), 1, "negative clamps up");
        assert_eq!(clamp_limit(Some(i64::MAX)), AUDIT_LIMIT_MAX, "scrape cap");
        assert_eq!(clamp_limit(Some(7)), 7, "in-range passes through");
    }

    /// The LIKE pattern the free-text filter actually binds: wildcards in
    /// the user's term are escaped (so `%` matches a literal percent) and
    /// the term is wrapped. `escape_like` itself is table-tested in
    /// `crate::search`.
    #[test]
    fn text_filter_pattern_escapes_wildcards() {
        // Mirrors `query`'s pattern construction exactly (Option chain, so a
        // missing term and a blank one take the same path).
        let pattern = |q: Option<&str>| {
            q.map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("%{}%", crate::util::escape_like(s)))
        };
        assert_eq!(pattern(Some("50%off")).as_deref(), Some("%50\\%off%"));
        assert_eq!(pattern(Some("a_b")).as_deref(), Some("%a\\_b%"));
        assert_eq!(pattern(Some("  plain  ")).as_deref(), Some("%plain%"));
        assert_eq!(pattern(Some("   ")), None, "blank behaves as absent");
        assert_eq!(pattern(None), None, "absent behaves as absent");
    }

    /// Every statement shape selects the same columns [`AuditEntry`]
    /// reads, and the shared WHERE builder is one string (a shape that
    /// dropped `detail` or the ESCAPE clause would fail here).
    #[test]
    fn sql_shapes_share_one_column_and_where_contract() {
        for col in [
            "id", "ts", "category", "action", "actor", "addr", "target", "status", "detail",
        ] {
            assert!(
                SELECT_COLUMNS.contains(col),
                "{SELECT_COLUMNS} must select {col}"
            );
        }
        assert_eq!(
            TEXT_CLAUSE.matches("ESCAPE '\\'").count(),
            3,
            "every ILIKE arm needs the ESCAPE clause: {TEXT_CLAUSE}"
        );
    }

    // ── DB-gated: record → read → prune ──────────────────────────────────

    /// The full loop on a real DB, through the PRODUCTION code paths:
    /// `crate::audit::record_on` (the writer), [`query`] (both reader
    /// shapes), and the writer's prune statement.
    ///
    /// The 2026-12 version of this test hand-wrote its own INSERT/SELECT
    /// copies, which is exactly how the un-pruned `record_on` writer and the
    /// dead paging branch stayed invisible behind a green test. Driving the
    /// real functions is the point.
    #[tokio::test]
    async fn db_record_read_and_prune() {
        // Dedicated category for this test's rows so concurrent tests' audit
        // writes in the shared dev DB can't skew the follow/prune counts.
        const CAT: &str = "audit_test_cat";
        let Some((pool, _gate)) = crate::testing::test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        // Clean slate so reruns and other suites' leftovers can't pollute
        // the counts below (the dev DB is shared scratch).
        raw::execute(
            &pool,
            "DELETE FROM audit_log WHERE category = $1 OR target LIKE 'audit_test_%'",
            |q| q.bind(CAT),
        )
        .await
        .unwrap();

        // Write through the production writer, and through the *awaiting*
        // shape of it. `record_now` (not `record_on`) is deliberate:
        // `record_on` spawns, so the three inserts would race for the
        // sequence and Postgres could assign ids in any order — which breaks
        // the newest-first / cursor assertions below (it made this test fail
        // deterministically 3/3 on a real DB once). `wait_for_rows` still
        // follows, so the read never races a commit either.
        for i in 0..3 {
            crate::audit::record_now(
                &pool,
                crate::audit::AuditEvent::new(
                    CAT,
                    "audit.test.event",
                    Some(format!("audit_test_{i}")),
                    "ok",
                    Some(json!({ "i": i })),
                ),
            )
            .await;
        }
        let rows = wait_for_rows(&pool, CAT, 3).await;
        assert!(
            rows.windows(2).all(|w| w[0].id > w[1].id),
            "paging read is newest-first"
        );
        assert_eq!(
            rows[0].detail.as_ref().unwrap()["i"].as_i64(),
            Some(2),
            "jsonb detail survives the round trip"
        );
        // The paging read carries the pager bounds; ids above the cursor are
        // exactly the two newest.
        assert!(rows.len() >= 3, "paging read: {:?}", rows.len());

        // Follow read through production code: strictly above the cursor,
        // ascending, and a category filter that excludes them is empty.
        let cursor = rows[2].id;
        let page = query(
            &pool,
            &AuditQuery {
                category: Some("download".into()),
                min_id: Some(cursor),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(page.events.is_empty(), "category filter excludes our rows");
        assert!(page.total.is_none(), "follow mode skips the COUNT");
        let page = query(
            &pool,
            &AuditQuery {
                category: Some(CAT.into()),
                min_id: Some(cursor),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(page.events.len(), 2, "strictly above the cursor");
        assert!(page.events[0].id < page.events[1].id, "ascending");
        assert_eq!(page.max_id, rows[0].id, "max_id is the follow cursor");

        // Prune smoke: the writer's real statement (whole-table, newest
        // AUDIT_MAX_ROWS kept) must execute cleanly and keep our rows at a
        // window far above the table size.
        raw::execute(
            &pool,
            "DELETE FROM audit_log \
             WHERE id < (SELECT COALESCE(MAX(id), 0) - $1 FROM audit_log)",
            |q| q.bind(crate::audit::AUDIT_MAX_ROWS),
        )
        .await
        .unwrap();
        // Exact window: "keep only the newest N" with N=2, category-scoped.
        // (`id < MAX - N` is the production shape but BIGSERIAL gaps from
        // concurrent writers make its exact row count unassertable on a
        // shared DB; LIMIT-offset is the same semantic, deterministically.)
        raw::execute(
            &pool,
            "DELETE FROM audit_log \
             WHERE category = $1 \
               AND id NOT IN (SELECT id FROM audit_log WHERE category = $1 ORDER BY id DESC LIMIT 2)",
            |q| q.bind(CAT),
        )
        .await
        .unwrap();
        let kept: Vec<AuditEntry> = query(
            &pool,
            &AuditQuery {
                category: Some(CAT.into()),
                limit: Some(50),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .events;
        assert_eq!(kept.len(), 2, "pruned to the newest window");
        assert_eq!(kept[0].id, rows[0].id, "newest row survived");
    }
}
