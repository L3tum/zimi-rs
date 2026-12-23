//! `zims`-table repository: the single home for every **mutation** of the
//! catalog table *and* for the `NOTIFY zimservice_catalog` firing that
//! makes those mutations visible to peer processes.
//!
//! **Why this module owns the NOTIFY** (2026-12 themed review,
//! Architecture M1): the catalog invalidation used to be fired by hand at
//! each caller of a `zims` write, so a new writer that forgot the `NOTIFY`
//! kept every in-process test GREEN while silently serving stale catalog
//! data to peers under `ZIMSERVICE_ALLOW_MULTI_INSTANCE=1` — a
//! hand-maintained invariant that had already drifted once. Routing every
//! mutation through this module turns the convention into structure: a
//! caller of a self-notifying mutation here *cannot* forget the fire, and
//! `scripts/check-boundaries.sh` rule P6 fails CI on a raw
//! `INSERT INTO zims` / `UPDATE zims` / `DELETE FROM zims` statement
//! anywhere outside this module (with the `// RAW-OK: <reason>` marker
//! exemption contract shared with `check-raw-sql.sh`).
//!
//! **Firing modes** — the wire contract lives in [`crate::db::notify`]:
//! Postgres delivers a transactional `NOTIFY` only at COMMIT and drops it
//! on ROLLBACK (a rolled-back mutation therefore never mis-informs peers;
//! pinned by the integration test
//! `transactional_catalog_fire_delivers_on_commit_and_silently_on_rollback`).
//! - *Self-notifying* (the default): [`crate::db::zims::mark_index_error`],
//!   [`crate::db::zims::mark_index_run_start`],
//!   [`crate::db::zims::set_content_digest`] — the mutation and
//!   the fire are one unit; the fire is best-effort (a failure degrades to
//!   the pre-LISTEN/NOTIFY staleness bound and never fails the write).
//! - *Transaction participant* (escape hatch): [`crate::db::zims::
//!   mark_index_ready_in_tx`] runs on the caller's `&mut PgConnection`
//!   because the flip composes
//!   into a caller-owned transaction that also mutates tables this module
//!   does not own (`zim::index::finalize_zim` prunes `articles` /
//!   `qid_index` alongside the ready-flip). **Caller obligation:** execute
//!   [`crate::db::zims::fire_catalog_invalidation`] on the same
//!   transaction as its LAST statement, before committing.
//! - *Batch member* (escape hatch): [`crate::db::zims::upsert_zim`] and
//!   [`crate::db::zims::delete_zim_row`]
//!   run as single autocommit statements inside a producer loop that fires
//!   the channel EXACTLY ONCE after the batch is durable (the
//!   once-per-batch shape documented in `crate::db::notify`:
//!   `ZimManager::resync`, and `POST /catalog/match` via
//!   [`crate::db::zims::apply_catalog_metadata`]). **Producer
//!   obligation:** a batch that
//!   adds members without adding the final
//!   [`crate::db::zims::fire_catalog_invalidation`]
//!   re-opens the M1 bug — keep the fire.
//! - *Documented exemption*: [`crate::db::zims::update_index_progress`]
//!   deliberately fires
//!   nothing (high-frequency transient display state — see its doc); the
//!   terminal flips carry the final state.
//!
//! Query layer: raw SQL via [`crate::db::raw`]. `updated_at = now()` stays
//! a *server-side* timestamp (the SQL `now()`, never a Rust-side clock).
use crate::db::{pool::Pool, raw};
use crate::error::{Error, Result};
use sqlx::postgres::PgConnection;

// ── Catalog invalidation ─────────────────────────────────────────────────

/// Fire `NOTIFY zimservice_catalog` (the statement text stays the single
/// source of truth: [`crate::db::notify::NOTIFY_CATALOG_SQL`]).
///
/// Placement rule (see [`crate::db::notify`] "Wire semantics"), both
/// shapes share this generic executor parameter:
/// - autocommit / batch producers pass `&pool` and execute it as the
///   immediate follow-up of (or after) their durable write;
/// - transaction participants pass `&mut *tx` and execute it as the LAST
///   statement of their transaction — Postgres delivers it at COMMIT and
///   drops it on ROLLBACK, so peers converge committed data only.
pub async fn fire_catalog_invalidation<'c, E>(executor: E) -> Result<u64>
where
    E: sqlx::Executor<'c, Database = sqlx::postgres::Postgres>,
{
    raw::execute(executor, crate::db::notify::NOTIFY_CATALOG_SQL, |q| q).await
}

/// Best-effort fire with the standard warn — the shape every in-crate
/// producer used; a failed notification only degrades peers to the next
/// local resync / restart.
async fn fire_best_effort(pool: &Pool) {
    if let Err(e) = fire_catalog_invalidation(pool).await {
        tracing::warn!("failed to fire catalog invalidation notification: {e}");
    }
}

// ── Index-status mutations (self-notifying) ─────────────────────────────

/// Mark a ZIM's indexing as failed (`* → error`, the reason column
/// carries `reason`). Self-notifying: the catalog fire follows the write
/// exactly as the pre-repository `zim::index::mark_index_error` did.
///
/// Best-effort end to end — both the UPDATE and the fire swallow their
/// errors (a status write must never mask the original indexing error).
/// The 2 KiB char clamp of `reason` stays with the indexing pipeline
/// caller (it is presentation of the error text, not storage).
pub async fn mark_index_error(pool: &Pool, name: &str, reason: &str) {
    let _ = raw::execute(
        pool,
        "UPDATE zims SET index_status = 'error', index_error = $2, updated_at = now() \
         WHERE name = $1",
        |q| q.bind(name).bind(reason),
    )
    .await;
    let _ = fire_catalog_invalidation(pool).await;
}

/// Run-start flip: feed metadata + `index_status = 'indexing'`, progress
/// and error reset. Self-notifying — run start is a low-frequency `zims`
/// mutation peers must converge (2026-12 themed review, Architecture H2).
#[allow(clippy::too_many_arguments)] // one parameter per SQL column
pub async fn mark_index_run_start(
    pool: &Pool,
    name: &str,
    title: &str,
    language: &str,
    description: &Option<String>,
    creator: &Option<String>,
    publisher: &Option<String>,
    date: &Option<chrono::NaiveDate>,
    article_count: u64,
) -> Result<()> {
    raw::execute(
        pool,
        "UPDATE zims SET display_title = $1, language = $2, description = $3, creator = $4, \
         publisher = $5, date = $6, article_count = $7, index_status = 'indexing', \
         index_progress = 0.0, index_error = NULL, updated_at = now() WHERE name = $8",
        |q| {
            q.bind(title)
                .bind(language)
                .bind(description.clone())
                .bind(creator.clone())
                .bind(publisher.clone())
                .bind(date.as_ref().cloned())
                .bind(article_count as i64)
                .bind(name)
        },
    )
    .await?;
    fire_best_effort(pool).await;
    Ok(())
}

/// Update indexing progress (one call per extraction batch).
///
/// **Documented exemption — deliberately fires NO catalog notification**
/// (2026-12 themed review, Architecture H2): progress ticks are
/// high-frequency transient display state, so propagating each one would
/// make every in-process progress write trigger a full listener pass
/// (resync + `refresh_from_db`) on every connected process. Peers converge
/// on the terminal states instead — run start ([`mark_index_run_start`])
/// and the ready/error flips ([`mark_index_ready_in_tx`] /
/// [`mark_index_error`]) fire the channel. The exemption lives *inside*
/// the repository (where rule P6 exempts by path) so it is the visible,
/// reviewed exception rather than raw SQL scattered at a caller.
pub async fn update_index_progress(
    pool: &Pool,
    name: &str,
    progress: f64,
    completed: u64,
) -> Result<()> {
    // `index_progress` is `REAL`: bind the Rust `f32` (the `::float8` cast is
    // a no-op widening; Postgres stores it as REAL exactly as the old raw SQL).
    raw::execute(
        pool,
        "UPDATE zims SET index_progress = $1::float8, indexed_entries = $2, updated_at = now() \
         WHERE name = $3",
        |q| q.bind(progress as f32).bind(completed as i64).bind(name),
    )
    .await?;
    Ok(())
}

/// The `indexing → ready` terminal flip — **transaction participant
/// (escape hatch)**.
///
/// Runs on the caller's connection so the flip composes into
/// `zim::index::finalize_zim`'s availability-preserving transaction — one
/// transaction that also prunes `articles` and `qid_index` (tables this
/// module does not own), so a search never observes a partial index.
///
/// **Caller obligation (the M1 contract):** execute
/// [`fire_catalog_invalidation`] on the same transaction as its LAST
/// statement before committing — the fire is delivered at commit, so
/// peers converge the committed row set only, and a rolled-back run
/// informs no one.
pub async fn mark_index_ready_in_tx(
    conn: &mut PgConnection,
    name: &str,
    indexed_entries: u64,
) -> Result<u64> {
    raw::execute(
        conn,
        "UPDATE zims SET index_status = 'ready', index_progress = 1.0, index_error = NULL, \
         indexed_entries = $1, indexed_at = now(), updated_at = now() WHERE name = $2",
        |q| q.bind(indexed_entries as i64).bind(name),
    )
    .await
}

// ── Integrity record (self-notifying) ────────────────────────────────────

/// Write the integrity record for one ZIM row: the measured SHA-256 of
/// the installed bytes, the publisher claim verified against them, and
/// the drift decision.
///
/// `publisher = None` means "this source declared nothing" — `COALESCE`
/// keeps the PREVIOUS verified claim (provenance accumulates across
/// install paths); only a fresh claim replaces it.
///
/// Self-notifying: the install finalize is a low-frequency `zims`
/// mutation (2026-12 themed review, Architecture H2).
pub async fn set_content_digest(
    pool: &Pool,
    name: &str,
    sha256: &str,
    publisher: Option<&str>,
    drift: bool,
) -> Result<()> {
    raw::execute(
        pool,
        "UPDATE zims SET content_sha256 = $1, \
         publisher_sha256 = COALESCE($2, publisher_sha256), \
         digest_drift = $3, updated_at = now() WHERE name = $4",
        |q| q.bind(sha256).bind(publisher).bind(drift).bind(name),
    )
    .await?;
    fire_best_effort(pool).await;
    Ok(())
}

// ── Membership mutations (batch members, escape hatch) ───────────────────

/// Parameters of [`upsert_zim`] — one field per `zims` column the
/// membership upsert writes, borrowed from the caller's cached metadata.
pub struct ZimUpsert<'a> {
    /// ZIM name (the conflict key / unique column).
    pub name: &'a str,
    /// UI title.
    pub display_title: &'a str,
    /// Archive description (feed/metadata value; `NULL` overwrites).
    pub description: Option<&'a str>,
    /// Content language code.
    pub language: &'a str,
    /// Feed/metadata creator.
    pub creator: Option<&'a str>,
    /// Feed/metadata publisher.
    pub publisher: Option<&'a str>,
    /// The `DATE` column — a real date, never the raw metadata string.
    pub date: Option<chrono::NaiveDate>,
    /// Total archive entries.
    pub entry_count: i64,
    /// Article count.
    pub article_count: i64,
    /// On-disk path of the `.zim` file.
    pub file_path: &'a str,
    /// File size in bytes.
    pub file_size: i64,
    /// Catalog category override.
    pub category: Option<&'a str>,
    /// Index lifecycle status (`pending`/`indexing`/`ready`/`error`).
    pub index_status: &'a str,
    /// Index progress in `0.0..=1.0`.
    pub index_progress: f64,
    /// Entries indexed so far.
    pub indexed_entries: i64,
    /// Whether embedding is enabled for this ZIM.
    pub embed_enabled: bool,
    /// Measured content SHA-256 (when known).
    pub content_sha256: Option<&'a str>,
    /// Publisher-declared SHA-256 (when claimed).
    pub publisher_sha256: Option<&'a str>,
    /// Same-identity bytes-changed-later flag.
    pub digest_drift: bool,
}

/// Catalog membership upsert (`ON CONFLICT (name) DO UPDATE`) — **batch
/// member (escape hatch)**.
///
/// The statement binds `file_mtime`/`updated_at` as server-side `now()`
/// and the DO UPDATE arm re-writes `date = $7` — an explicit `NULL`
/// overwrite that needs raw SQL. Returns the row id (`RETURNING id`).
///
/// **Batch contract:** fires NO notification itself. It runs as one
/// autocommit statement inside a producer loop (today:
/// `ZimManager::resync`) whose producer fires the channel EXACTLY ONCE
/// via [`fire_catalog_invalidation`] after the whole batch is durable —
/// the documented once-per-batch shape in `crate::db::notify` (a
/// converged peer resync early-outs and fires nothing, so a single fire
/// cannot ping-pong).
pub async fn upsert_zim(pool: &Pool, row: &ZimUpsert<'_>) -> Result<Option<i32>> {
    raw::fetch_scalar_optional(
        pool,
        "INSERT INTO zims (
                name, display_title, description, language, creator, publisher, date,
                entry_count, article_count, file_path, file_size, category,
                index_status, index_progress, indexed_entries, embed_enabled, file_mtime,
                content_sha256, publisher_sha256, digest_drift
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,now(),$17,$18,$19)
            ON CONFLICT (name) DO UPDATE SET
                display_title = $2,
                description = $3,
                language = $4,
                creator = $5,
                publisher = $6,
                date = $7,
                entry_count = $8,
                article_count = $9,
                file_path = $10,
                file_size = $11,
                category = $12,
                index_status = $13,
                index_progress = $14,
                indexed_entries = $15,
                embed_enabled = $16,
                file_mtime = now(),
                content_sha256 = $17,
                publisher_sha256 = $18,
                digest_drift = $19,
                updated_at = now()
            RETURNING id",
        |q| {
            q.bind(row.name)
                .bind(row.display_title)
                .bind(row.description)
                .bind(row.language)
                .bind(row.creator)
                .bind(row.publisher)
                .bind(row.date)
                .bind(row.entry_count)
                .bind(row.article_count)
                .bind(row.file_path)
                .bind(row.file_size)
                .bind(row.category)
                .bind(row.index_status)
                .bind(row.index_progress)
                .bind(row.indexed_entries)
                .bind(row.embed_enabled)
                .bind(row.content_sha256)
                .bind(row.publisher_sha256)
                .bind(row.digest_drift)
        },
    )
    .await
}

/// Prune one `zims` row by name — **batch member (escape hatch)**.
///
/// **Batch contract:** identical to [`upsert_zim`] — no self-fire; the
/// batch producer (today: `ZimManager::resync`'s removed loop) fires the
/// channel once via [`fire_catalog_invalidation`] after the batch is
/// durable. Returns the affected-row count (0 = the row was already
/// gone).
pub async fn delete_zim_row(pool: &Pool, name: &str) -> Result<u64> {
    raw::execute(pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name)).await
}

// ── Per-ZIM settings (repository-owned transaction, self-notifying) ─────

/// Concurrent-delete guard for [`update_zim_settings`]: the existence
/// pre-check (caller-side) and the UPDATEs are separate statements, so a
/// concurrent ZIM delete can land between them. A 0-row result means the
/// row is gone (all UPDATEs target the same row in one transaction, so
/// it cannot be a partial update) — return the same `NotFound` the fast
/// path returns, so the handler 404s instead of reporting a fake success.
/// An empty slice (no fields in the body) is trivially ok.
fn check_zim_update_affected(affected: &[u64], zim_name: &str) -> Result<()> {
    if affected.contains(&0) {
        return Err(Error::NotFound(format!("ZIM '{zim_name}' not found")));
    }
    Ok(())
}

/// Per-ZIM settings write (`embed_enabled` / `category`) as one
/// repository-owned transaction — self-notifying.
///
/// The transaction mutates only `zims`, so the whole unit (UPDATEs →
/// concurrent-delete guard → last-statement catalog NOTIFY → commit)
/// lives here; `SettingsCache::update_zim_settings` keeps the input
/// validation, the existence pre-check, and its own fast-path 404.
///
/// `category`: `None` = leave the column alone; `Some(None)` = reset the
/// override to NULL; `Some(Some(c))` = set the override.
///
/// Errors: the concurrent-delete guard's `NotFound` (the transaction
/// rolls back, and the NOTIFY is skipped — peers never learn about a row
/// that stays as it was). A committed update fires the channel as the
/// LAST statement of the transaction — delivered on commit (same
/// transactional-producer placement as the `NOTIFY_SETTINGS_SQL` fires in
/// `SettingsCache::update()`).
pub async fn update_zim_settings(
    pool: &Pool,
    zim_name: &str,
    embed_enabled: Option<bool>,
    category: Option<Option<&str>>,
) -> Result<()> {
    // Atomic: the UPDATEs run in one transaction so a partial failure
    // (e.g. embed_enabled succeeds, category fails) can't leave the ZIM
    // row in an inconsistent state.
    let mut tx = pool.begin().await.map_err(Error::Database)?;

    // Track the rows-affected of every UPDATE: a concurrent ZIM delete
    // between the caller's COUNT pre-check and these UPDATEs would
    // otherwise leave 0 rows touched while the handler still reported
    // success.
    let mut affected: Vec<u64> = Vec::new();

    if let Some(embed_enabled) = embed_enabled {
        affected.push(
            raw::execute(
                &mut *tx,
                "UPDATE zims SET embed_enabled = $2, updated_at = now() WHERE name = $1",
                |q| q.bind(zim_name).bind(embed_enabled),
            )
            .await?,
        );
    }

    match category {
        Some(Some(c)) => {
            affected.push(
                raw::execute(
                    &mut *tx,
                    "UPDATE zims SET category = $2, updated_at = now() WHERE name = $1",
                    |q| q.bind(zim_name).bind(c),
                )
                .await?,
            );
        }
        Some(None) => {
            // Explicit null resets the override to the default (NULL).
            affected.push(
                raw::execute(
                    &mut *tx,
                    "UPDATE zims SET category = NULL, updated_at = now() WHERE name = $1",
                    |q| q.bind(zim_name),
                )
                .await?,
            );
        }
        None => {}
    }

    // Concurrent-delete guard: 0-row UPDATEs mean the ZIM vanished after
    // the existence pre-check — NotFound (→ 404), not a fake success.
    // The transaction rolls back when the error drops it, skipping the
    // NOTIFY below.
    check_zim_update_affected(&affected, zim_name)?;

    // Cross-process invalidation (LISTEN/NOTIFY): last statement of the
    // transaction — delivered on commit, so a peer's listener (resync +
    // `refresh_from_db`) converges the new values only for a committed
    // update (2026-12 themed review, Architecture H2).
    fire_catalog_invalidation(&mut *tx).await?;

    tx.commit().await.map_err(Error::Database)?;
    Ok(())
}

/// Apply catalog-feed metadata to one unindexed `zims` row
/// (`POST /catalog/match`) — **batch member (escape hatch)**.
///
/// **Batch contract:** fires NO notification itself — the handler fires
/// the channel EXACTLY ONCE per applied batch via
/// `ZimManager::fire_catalog_invalidation` (once per batch, not per row
/// — `crate::db::notify`), because the handler applies the whole
/// `match_local_to_catalog` result set in one loop.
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

    // ── Per-ZIM settings transaction: concurrent-delete guard ───────────
    // (moved from `SettingsCache` with `update_zim_settings` — 2026-12
    // themed review, Architecture M1.)

    #[test]
    fn check_zim_update_affected_zero_rows_is_not_found() {
        // A 0-row UPDATE (ZIM deleted between the existence pre-check and
        // the UPDATE) yields the same NotFound the COUNT fast path returns.
        let err = check_zim_update_affected(&[0], "gone").unwrap_err();
        assert!(
            matches!(err, Error::NotFound(ref m) if m == "ZIM 'gone' not found"),
            "got: {err:?}"
        );
        // A present row is reported as 1 affected row even when the new
        // value equals the old one, so any non-zero count passes.
        assert!(check_zim_update_affected(&[1], "x").is_ok());
        assert!(check_zim_update_affected(&[1, 1], "x").is_ok());
        // An empty body runs no UPDATEs — nothing to check.
        assert!(check_zim_update_affected(&[], "x").is_ok());
    }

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
