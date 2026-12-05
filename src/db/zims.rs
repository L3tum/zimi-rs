//! `zims`-table writes owned by the serve layer's catalog-match endpoint
//! (`POST /catalog/match`).
//!
//! The presentation layer must not own SQL text (the
//! `scripts/check-raw-sql.sh` rule-2 boundary, enforced by `make
//! boundary-lint`): the handler validates input, runs the pure
//! [`crate::torrent::opds::match_local_to_catalog`] match, and maps the
//! outcomes to an HTTP response; this module owns the one UPDATE that
//! applies the feed's metadata to a local row.
//!
//! Query layer: raw SQL via [`crate::db::raw`]. `updated_at = now()` stays
//! a *server-side* timestamp (the SQL `now()`, never a Rust-side clock).
use crate::db::{pool::Pool, raw};
use crate::error::Result;

/// Apply catalog-feed metadata to one unindexed `zims` row
/// (`POST /catalog/match`).
///
/// Present-only semantics: a `None` field binds `NULL` and `COALESCE`
/// leaves the column at its current value — a sparse feed entry enriches
/// without clobbering. The `index_status IN ('pending', 'error')`
/// predicate re-guards eligibility server-side: a row that was indexed
/// between the handler's read and this write simply does not match (0
/// affected rows), so archive-derived metadata stays authoritative once
/// indexed.
///
/// `date` is the leading `YYYY-MM-DD` of the feed's `<dc:issued>` timestamp
/// (the `::date` cast); `None` keeps the current value.
///
/// Returns `true` when the row was updated, `false` when it no longer
/// qualifies (indexed concurrently) or no longer exists.
#[allow(clippy::too_many_arguments)] // one parameter per SQL column
pub async fn apply_catalog_metadata(
    pool: &Pool,
    name: &str,
    display_title: Option<&str>,
    description: Option<&str>,
    language: Option<&str>,
    publisher: Option<&str>,
    creator: Option<&str>,
    date: Option<&str>,
) -> Result<bool> {
    let affected = raw::execute(
        pool,
        "UPDATE zims SET display_title = COALESCE($1, display_title), \
         description = COALESCE($2, description), \
         language = COALESCE($3, language), \
         publisher = COALESCE($4, publisher), \
         creator = COALESCE($5, creator), \
         date = COALESCE($6::date, date), updated_at = now() \
         WHERE name = $7 AND index_status IN ('pending', 'error')",
        |q| {
            q.bind(display_title)
                .bind(description)
                .bind(language)
                .bind(publisher)
                .bind(creator)
                .bind(date)
                .bind(name)
        },
    )
    .await?;
    Ok(affected > 0)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::testing::test_pool;

    // ── H4 companion: flip branch + COALESCE present-only semantics ──────

    /// The columns `apply_catalog_metadata` may change — the six catalog
    /// fields plus `index_status` and `updated_at` — read back verbatim so
    /// an untouched row compares equal field-for-field.
    #[derive(Debug, PartialEq)]
    struct CatalogRow {
        display_title: String,
        description: Option<String>,
        language: String,
        publisher: Option<String>,
        creator: Option<String>,
        date: Option<chrono::NaiveDate>,
        index_status: String,
        updated_at: chrono::DateTime<chrono::Utc>,
    }

    /// Raw SELECT of exactly those columns for one `name`; `None` when the
    /// row does not exist.
    async fn fetch_catalog_row(pool: &Pool, name: &str) -> Option<CatalogRow> {
        crate::db::raw::fetch_optional(
            pool,
            "SELECT display_title, description, language, publisher, creator, \
             date, index_status, updated_at FROM zims WHERE name = $1",
            |q| q.bind(name),
        )
        .await
        .expect("select zims row")
        .map(
            |(
                display_title,
                description,
                language,
                publisher,
                creator,
                date,
                index_status,
                updated_at,
            )| CatalogRow {
                display_title,
                description,
                language,
                publisher,
                creator,
                date,
                index_status,
                updated_at,
            },
        )
    }

    /// H4 companion (flip branch): a row whose `index_status` is not in
    /// `('pending','error')` (here `'ready'`) does not qualify for the
    /// catalog UPDATE — `Ok(false)`, every column untouched. DB-gated via
    /// `test_pool` (counted skip, `ZIMSERVICE_REQUIRE_DB` hard-fail).
    #[tokio::test]
    async fn apply_catalog_metadata_ready_row_returns_false() {
        // DB gate (src/testing.rs): counted skip, strict-mode hard-fail.
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        // A row already indexed (`ready`) with pre-set values in every
        // catalog field. Idempotent clean slate first so a rerun (or a
        // crashed prior run) cannot collide on `name`.
        const NAME: &str = "__icatmatch_ready__";
        {
            let mut conn = pool.acquire().await.expect("connection");
            crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
                q.bind(NAME)
            })
            .await
            .unwrap();
            crate::db::raw::execute(
                &mut *conn,
                "INSERT INTO zims (name, display_title, description, language, \
                 publisher, creator, date, file_path, file_size, file_mtime, \
                 index_status)\
                 VALUES ($1, 'PreTitle', 'PreDesc', 'en', 'PrePublisher', \
                 'PreCreator', '2020-01-02', \
                 '/nonexistent/__icatmatch_ready__.zim', 2048, now(), 'ready')",
                |q| q.bind(NAME),
            )
            .await
            .unwrap();
        }

        let before = fetch_catalog_row(&pool, NAME)
            .await
            .expect("row must exist");
        assert_eq!(before.index_status, "ready", "fixture must start ready");

        // All-Some feed values, each clearly different from the pre-set
        // ones, so any leaked write would be visible.
        let applied = apply_catalog_metadata(
            &pool,
            NAME,
            Some("PostTitle"),
            Some("PostDesc"),
            Some("fr"),
            Some("PostPublisher"),
            Some("PostCreator"),
            Some("2021-03-04"),
        )
        .await
        .expect("update must not error");
        assert!(
            !applied,
            "a 'ready' row does not qualify; expect 0 affected rows"
        );

        let after = fetch_catalog_row(&pool, NAME)
            .await
            .expect("row must exist");
        assert_eq!(after, before, "'ready' row must be untouched");

        // Cleanup (best-effort; the clean-slate DELETE above handles reruns).
        let mut conn = pool.acquire().await.expect("connection");
        let _ = crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind(NAME)
        })
        .await;
    }

    /// H4 companion (COALESCE present-only): `None` fields bind NULL and
    /// `COALESCE` leaves the column at its current value — only the present
    /// `language` is written, the other five pre-set values survive, and
    /// `updated_at` is bumped. If the SQL naively set a column from its
    /// bind, the pre-set values would be wiped and this fails.
    #[tokio::test]
    async fn apply_catalog_metadata_sparse_entry_only_touches_present_fields() {
        // DB gate (src/testing.rs): counted skip, strict-mode hard-fail.
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        // DISTINCT pre-set values in every catalog field, so a clobbered
        // field is immediately visible. Idempotent clean slate first so a
        // rerun (or a crashed prior run) cannot collide on `name`.
        const NAME: &str = "__icatmatch_sparse__";
        {
            let mut conn = pool.acquire().await.expect("connection");
            crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
                q.bind(NAME)
            })
            .await
            .unwrap();
            crate::db::raw::execute(
                &mut *conn,
                "INSERT INTO zims (name, display_title, description, language, \
                 publisher, creator, date, file_path, file_size, file_mtime, \
                 index_status)\
                 VALUES ($1, 'PreTitle', 'PreDesc', 'en', 'PrePublisher', \
                 'PreCreator', '2020-01-02', \
                 '/nonexistent/__icatmatch_sparse__.zim', 2048, now(), 'pending')",
                |q| q.bind(NAME),
            )
            .await
            .unwrap();
        }

        let before = fetch_catalog_row(&pool, NAME)
            .await
            .expect("row must exist");

        // ONLY `language` is present in the feed entry; the other five
        // fields bind NULL and must be left at their current values.
        let applied = apply_catalog_metadata(
            &pool,
            NAME,
            None,       // display_title
            None,       // description
            Some("fr"), // language — the only present field
            None,       // publisher
            None,       // creator
            None,       // date
        )
        .await
        .expect("update must not error");
        assert!(applied, "a 'pending' row qualifies; expect 1 affected row");

        let after = fetch_catalog_row(&pool, NAME)
            .await
            .expect("row must exist");
        assert_eq!(after.language, "fr", "the present field must be written");
        assert_eq!(
            after.display_title, "PreTitle",
            "None bind must not clobber display_title"
        );
        assert_eq!(
            after.description.as_deref(),
            Some("PreDesc"),
            "None bind must not clobber description"
        );
        assert_eq!(
            after.publisher.as_deref(),
            Some("PrePublisher"),
            "None bind must not clobber publisher"
        );
        assert_eq!(
            after.creator.as_deref(),
            Some("PreCreator"),
            "None bind must not clobber creator"
        );
        assert_eq!(
            after.date,
            Some(chrono::NaiveDate::from_ymd_opt(2020, 1, 2).expect("valid date")),
            "None bind must not clobber date"
        );
        assert!(
            after.updated_at >= before.updated_at,
            "updated_at must be bumped on the updated row"
        );

        // Cleanup (best-effort; the clean-slate DELETE above handles reruns).
        let mut conn = pool.acquire().await.expect("connection");
        let _ = crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind(NAME)
        })
        .await;
    }

    /// H4 companion (missing row): a name with no `zims` row affects 0 rows
    /// → `Ok(false)`, and the UPDATE must not create anything.
    #[tokio::test]
    async fn apply_catalog_metadata_missing_name_returns_false() {
        // DB gate (src/testing.rs): counted skip, strict-mode hard-fail.
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        const NAME: &str = "__icatmatch_absent__";
        // Clean slate so a crashed prior run can never have left a row
        // behind (the function itself never inserts).
        let mut conn = pool.acquire().await.expect("connection");
        crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind(NAME)
        })
        .await
        .unwrap();

        let applied = apply_catalog_metadata(
            &pool,
            NAME,
            Some("PostTitle"),
            Some("PostDesc"),
            Some("fr"),
            Some("PostPublisher"),
            Some("PostCreator"),
            Some("2021-03-04"),
        )
        .await
        .expect("update must not error");
        assert!(!applied, "no row → 0 affected rows → false");

        let row = fetch_catalog_row(&pool, NAME).await;
        assert!(row.is_none(), "the UPDATE must not create rows");
    }
}
