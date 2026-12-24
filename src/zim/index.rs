//! ZIM indexing pipeline: parallel extraction → bulk insert → progress tracking.
//!
//! Pipeline:
//! 1. Open ZIM, read metadata
//! 2. Get namespace C entry range (Articles or UserContent)
//! 3. Rayon parallel: extract text, snippet, Q-ID per entry
//! 4. Bulk insert: COPY to staging → upsert to main (tsvector computed in Postgres)
//! 5. Progress tracking with checkpoint file for resumability

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use chrono::NaiveDate;

use rayon::prelude::*;
use regex::Regex;

use crate::db::{pool::Pool, raw};
use crate::error::{Error, Result};
use crate::zim::ZimManager;

/// Number of chars of article text stored as `content_preview` (B12: the
/// `/read` DB-fallback path uses this cap to decide whether a returned
/// preview was cut off and must be reported as `truncated`).
pub const PREVIEW_CHARS: usize = 2000;

/// Cap for the Q-ID scan window (P2): Wikipedia `#identifiers` / `wikidata`
/// links sit near the top of an article, so we only scan the first `512 KiB` of
/// HTML for the Q-ID instead of the whole (sometimes multi-MB) page.
const QID_SCAN_BYTES: usize = 512 * 1024;

/// A single extracted article row, ready for bulk insert.
#[derive(Debug)]
struct ArticleRow {
    path: String,
    title: String,
    content_preview: Option<String>,
    snippet: String,
    language: String,
    qid: Option<i64>,
}

/// Checkpoint for resumable indexing.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Checkpoint {
    file_mtime: u64,
    total_entries: u64,
    completed: u64,
    started_at: std::time::SystemTime,
    /// PERF 1 (availability-preserving reindex): the Postgres `now()` at the
    /// start of this (possibly multi-run, resumable) index, as a timestamptz
    /// string. `finalize_zim` prunes stale rows (`updated_at < index_started_at`)
    /// atomically with the `index_status = 'ready'` flip — replacing the old
    /// up-front `DELETE FROM articles` that left the ZIM's search index empty
    /// for the entire reindex. A resumed run reuses the value the interrupted
    /// run persisted here. `#[serde(default)]` → empty for a legacy
    /// checkpoint → the prune is skipped (safe: no data loss, only possible
    /// leftover stale rows, cleaned on the next run).
    #[serde(default)]
    index_started_at: String,
    /// R2 (2026-09 review): content identity of the first article-namespace
    /// entry — `"{url}:{content_size_bytes}"`. The (mtime, entry count)
    /// resume gate alone cannot distinguish a swapped-in file with the same
    /// mtime and count (silent mixed corpus); a first-entry mismatch forces
    /// a fresh run. `#[serde(default)]` → legacy checkpoints (no field)
    /// fail the gate and re-index fresh (safe: no data loss).
    #[serde(default)]
    content_key: String,
}

/// Q-ID extraction: matches wikidata.org/wiki/Q12345 or Q12345#identifiers
static QID_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();

// LINT-3 (2026-09 sweep): static regex pattern is valid by construction — grandfathered
// expect_used.
#[allow(clippy::expect_used)]
fn get_qid_regex() -> &'static regex::Regex {
    QID_RE.get_or_init(|| {
        Regex::new(r"wikidata\.org/wiki/(Q\d+)(#identifiers)?")
            .expect("QID_RE pattern is a valid static regex")
    })
}

/// WP5.4: bulk indexing runs at a bounded concurrency — at most this
/// many ZIMs are indexed in flight at once, sharing ONE sized rayon
/// pool (see [`IndexConcurrency`]).
const MAX_PARALLEL_ZIMS: usize = 4;

/// Bounded-concurrency bundle shared by a set of concurrently-indexed
/// ZIMs (WP5.4): at most `MAX_PARALLEL_ZIMS` runs in flight and ONE
/// sized shared rayon pool for their extractions. The bulk path of
/// [`index_zims`] builds one per run; the `POST /index` targeted form
/// (2026-12 review High 2) builds ONE for the whole request and shares
/// it across every task it spawns, so a 50-name request is bounded
/// exactly like a bulk run.
#[derive(Clone)]
pub struct IndexConcurrency {
    semaphore: Arc<tokio::sync::Semaphore>,
    rayon_pool: Option<Arc<rayon::ThreadPool>>,
}

impl IndexConcurrency {
    /// The WP5.4 bundle: `MAX_PARALLEL_ZIMS` permits + a shared rayon
    /// pool sized to (cores / MAX_PARALLEL_ZIMS). A pool build failure
    /// degrades to `None` → per-task default pool (the bulk path's
    /// existing degradation behavior).
    pub fn new() -> Self {
        let rayon_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(
                (std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
                    / MAX_PARALLEL_ZIMS)
                    .max(1),
            )
            .build()
            .ok()
            .map(Arc::new);
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(MAX_PARALLEL_ZIMS)),
            rayon_pool,
        }
    }
}

impl std::default::Default for IndexConcurrency {
    fn default() -> Self {
        Self::new()
    }
}

/// Run the full indexing pipeline for one or all ZIMs.
pub async fn index_zims(
    zims: &Arc<ZimManager>,
    pool: &Pool,
    target: Option<&str>, // None = all
    // DSN used to open the dedicated NON-POOLED connection that holds the
    // run-scoped per-ZIM advisory lock (2026-12 review High 1) — pool
    // checkouts still go to `pool`.
    database_url: &str,
    // Optional shared [`IndexConcurrency`] bundle. The `POST /index`
    // targeted form passes one request-wide bundle so its up-to-50
    // spawned tasks stay bounded (High 2); `None` keeps the single-ZIM
    // default (full-width rayon, no semaphore) for CLI / poller single
    // runs, and the bulk path builds its own.
    concurrency: Option<&IndexConcurrency>,
) -> Result<()> {
    let all = zims.list();
    let to_index: Vec<_> = match target {
        Some(name) => {
            let meta = all
                .iter()
                .find(|z| z.name == name)
                .ok_or_else(|| Error::NotFound(format!("ZIM '{name}' not found")))?
                .clone();
            vec![meta]
        }
        None => all,
    };

    // Targeted run: surface the single ZIM's result directly so the caller
    // knows it failed. Bulk run: isolate per-ZIM failures — one corrupt
    // archive must not abort the rest of the batch.
    if let Some(_name) = target {
        // A request-wide bundle (the `POST /index` targeted form, 2026-12
        // review High 2) bounds the run through the shared semaphore before
        // entering the pipeline; a direct single run (CLI / poller) keeps
        // today's single-ZIM default: rayon's full-width pool, no semaphore
        // — no oversubscription risk with one extraction (WP5.4).
        if let Some(bundle) = concurrency {
            let _permit = bundle.semaphore.clone().acquire_owned().await;
            return index_single_zim(zims, pool, &to_index[0], &bundle.rayon_pool, database_url)
                .await;
        }
        return index_single_zim(zims, pool, &to_index[0], &None, database_url).await;
    }

    // Bulk indexing runs at a bounded concurrency (MAX_PARALLEL_ZIMS) rather
    // than strictly sequential: the per-ZIM `pg_try_advisory_lock` inside
    // `index_single_zim` still serializes same-ZIM runs (e.g. `cmd index
    // --all` vs the poller's auto-index), and different ZIMs parallelize
    // safely (staging rows are independent per zim_id). Per-ZIM failures
    // stay isolated — one corrupt archive must not abort the rest of the
    // batch. A caller-supplied bundle (2026-12 review High 2) wins over
    // building a fresh one, so a caller sharing work across runs bounds it
    // together.
    let bundle = concurrency.cloned().unwrap_or_else(IndexConcurrency::new);
    // WP5.4: the bundle carries the ONE shared rayon pool sized to
    // (cores / MAX_PARALLEL_ZIMS) so the up-to-4 concurrent extractions
    // share the cores instead of each driving the full-width default pool
    // (oversubscription); a pool build failure degrades to `None` →
    // per-task default pool (see `IndexConcurrency::new`).
    let rayon_pool = bundle.rayon_pool.clone();
    // The `&str` parameter can't move into the 'static spawned tasks —
    // clone it once, then once per task.
    let database_url = database_url.to_string();
    let mut handles = Vec::new();
    for meta in &to_index {
        let permit = bundle.semaphore.clone();
        let zims = zims.clone();
        let pool = pool.clone();
        let meta = meta.clone();
        let rp = rayon_pool.clone();
        let database_url = database_url.clone();
        handles.push(tokio::spawn(async move {
            let _permit = permit.acquire_owned().await;
            tracing::info!("indexing ZIM: {} ({})", meta.name, meta.file_path);
            let res = index_single_zim(&zims, &pool, &meta, &rp, &database_url).await;
            (meta.name, res)
        }));
    }

    let mut ok = 0usize;
    let mut failed: Vec<String> = Vec::new();
    for h in handles {
        match h.await {
            Ok((_, Ok(()))) => ok += 1,
            Ok((name, Err(e))) => {
                tracing::error!("indexing ZIM '{name}' failed: {e}");
                failed.push(name);
            }
            Err(join_err) => {
                tracing::error!("index task panicked: {join_err}");
            }
        }
    }
    if !failed.is_empty() {
        tracing::warn!(
            "index run: {ok} ok, {n} failed: {names}",
            n = failed.len(),
            names = failed.join(", ")
        );
    }
    Ok(())
}

/// Index a single ZIM archive.
///
/// Cross-run safety: takes a per-ZIM Postgres advisory lock (held on a
/// dedicated non-pooled connection (opened from `database_url`) for the
/// whole run) so two processes — or the poller's auto-index racing a
/// manual `zimi index` — never index the same ZIM at once.
/// A run that cannot acquire the lock skips cleanly.
async fn index_single_zim(
    zims: &Arc<ZimManager>,
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    rayon_pool: &Option<Arc<rayon::ThreadPool>>,
    database_url: &str,
) -> Result<()> {
    // Run-scoped advisory lock on a dedicated NON-POOLED connection
    // (2026-12 review High 1): a pooled connection consumed by the lock
    // would hold one of the pool's slots for the whole run — with
    // MAX_PARALLEL_ZIMS concurrent runs the entire `db_bg` pool (4 slots)
    // would be pinned and every intra-run checkout would time out at the
    // 10 s acquire timeout. The dedicated connection is dropped at the
    // end of this function — dropping closes the socket, which releases
    // any lock the explicit unlock below missed.
    let mut lock_conn = crate::db::pool::connect_dedicated(database_url).await?;
    let acquired: bool = raw::fetch_scalar_optional(
        &mut lock_conn,
        "SELECT pg_try_advisory_lock(hashtext($1))",
        |q| q.bind(&meta.name),
    )
    .await?
    .unwrap_or(false);
    if !acquired {
        tracing::info!(
            "ZIM '{}' is being indexed by another run — skipping",
            meta.name
        );
        // pg_try_advisory_lock returned false: we don't hold the lock, so there
        // is nothing to release.
        return Ok(());
    }

    let outcome = run_index(zims, pool, meta, rayon_pool).await;

    // Record the failure (best-effort) so the UI can surface it, carrying
    // the error's Display text into `zims.index_error` (`{:#}` keeps anyhow
    // causes visible to the operator — the UI truncates for display).
    if let Err(e) = &outcome {
        mark_index_error(pool, meta, &format!("{e:#}")).await;
    }

    // Release the lock while we still hold the connection. Advisory locks are
    // connection-scoped — returning it to the pool without unlocking would
    // leave the lock on that pooled connection and block future runs.
    if let Err(e) = raw::execute(
        &mut lock_conn,
        "SELECT pg_advisory_unlock(hashtext($1))",
        |q| q.bind(&meta.name),
    )
    .await
    {
        tracing::warn!("failed to release index lock for '{}': {e}", meta.name);
    }

    outcome
}

/// Skip-if-unchanged gate in front of the indexing pipeline.
async fn run_index(
    zims: &Arc<ZimManager>,
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    rayon_pool: &Option<Arc<rayon::ThreadPool>>,
) -> Result<()> {
    let file_path = PathBuf::from(&meta.file_path);

    // Skip when already indexed and the file is unchanged. reconcile/resync
    // reset the status to 'pending' whenever the file size changes, so
    // "ready + same size" reliably means "up to date". A transient stat
    // failure is NOT "size 0": re-indexing a healthy ZIM because the stat
    // blipped would needlessly re-run the whole pipeline (and its DB
    // writes), so keep the current index and let the next run re-check.
    if meta.index_status == "ready" {
        match std::fs::metadata(&file_path).ok() {
            Some(md) if md.len() == meta.file_size => {
                tracing::info!(
                    "ZIM '{}' already indexed and unchanged — skipping",
                    meta.name
                );
                return Ok(());
            }
            Some(_) => {}
            None => {
                tracing::warn!(
                    "ZIM '{}' is ready but its file is transiently un-stat-able — \
                     keeping the current index",
                    meta.name
                );
                return Ok(());
            }
        }
    }

    index_body(zims, pool, meta, rayon_pool).await
}

/// Mark a ZIM's indexing as failed (best-effort; never masks the original
/// error). The write + the catalog-invalidation fire are one unit inside
/// the repository ([`crate::db::zims::mark_index_error`] — 2026-12 themed
/// review, Architecture H2/M1: the `error` write is a low-frequency `zims`
/// mutation peers must converge, and the fire now travels with the write).
/// `reason` is the error text shown in `/list` and the Library card under
/// the error badge; clamped to 2 KiB of chars (a driver's full request dump
/// must not bloat the row — `chars`, not bytes, so the slice is a char
/// boundary by construction).
async fn mark_index_error(pool: &Pool, meta: &crate::zim::ZimMeta, reason: &str) {
    let reason: String = reason.chars().take(2048).collect();
    crate::db::zims::mark_index_error(pool, &meta.name, &reason).await;
    // Audit the indexing failure. This is the single choke point where a
    // ZIM's `index_status` becomes `error` (the reason already carries the
    // `{:#}` anyhow chain, truncated upstream), so every failed run is
    // recorded once, with the human-readable cause.
    crate::audit::record_on(
        pool.clone(),
        crate::audit::AuditEvent::new(
            "zim",
            "zim.index-failed",
            Some(meta.name.clone()),
            "error",
            Some(serde_json::json!({ "reason": crate::audit::sanitize(&reason) })),
        ),
    );
}

/// The indexing pipeline for one ZIM. The caller holds the advisory lock.
/// Result of the blocking open pass (B11a): everything derived from the
/// freshly-opened archive before the rayon extraction loop starts.
struct OpenedZim {
    archive: zim::Zim,
    display_title: String,
    language: String,
    description: Option<String>,
    creator: Option<String>,
    publisher: Option<String>,
    date: Option<NaiveDate>,
    article_ns: zim::Namespace,
    entry_range: std::ops::Range<u32>,
    article_count: u32,
    /// R2 (2026-09 review): content key of the first article-namespace
    /// entry (`"{url}:{content_size_bytes}"`); empty when unreadable — the
    /// resume gate treats an empty key as "never resumable".
    first_entry_key: String,
}

/// Open + metadata + namespace resolution on the blocking pool (B11a).
/// The mmap open, central-directory parse, and sync metadata reads must not
/// run on an async worker — a multi-GB archive parse would stall other
/// requests. `zim::Zim` is `Send` (mmap + owned header), so the opened
/// archive comes back for the rayon extraction pass. Mirrors the
/// `ZimManager::open_zim` pattern.
fn open_zim_blocking(
    file_path: PathBuf,
    fallback_title: String,
    fallback_language: String,
) -> Result<OpenedZim> {
    let archive = zim::Zim::new(&file_path)
        .map_err(|e| Error::Zim(format!("opening {}: {e}", file_path.display())))?;

    let display_title = read_metadata(&archive, "Title").unwrap_or(fallback_title);
    let language = read_metadata(&archive, "Language").unwrap_or(fallback_language);
    let description = read_metadata(&archive, "Description");
    let creator = read_metadata(&archive, "Creator");
    let publisher = read_metadata(&archive, "Publisher");
    // Parse the ZIM "Date" metadata into a real date (formats vary). Stored
    // as a DATE (or NULL when unparseable) — never a raw-text bind into the
    // DATE column.
    let date: Option<NaiveDate> = read_metadata(&archive, "Date")
        .as_deref()
        .and_then(parse_zim_date);

    // Determine the article namespace. Old format (6.0): Namespace::Articles
    // (C); new format (6.1+): Namespace::UserContent.
    let (article_ns, entry_range) = find_article_namespace(&archive)?;

    // R2 (2026-09 review): capture the first-entry content key while the
    // archive is open (one small size-only read — negligible vs a multi-GB
    // index run). The key hardens the resume gate against a swapped-in file
    // with the same mtime and entry count (silent mixed corpus).
    let first_entry_key = first_entry_content_key(&archive, entry_range.start);

    Ok(OpenedZim {
        article_count: archive.header.article_count,
        archive,
        display_title,
        language,
        description,
        creator,
        publisher,
        date,
        article_ns,
        entry_range,
        first_entry_key,
    })
}

/// Decide whether a ZIM is a Wikipedia archive (drives Q-ID extraction).
///
/// Requires a language that starts with an ASCII letter — case-insensitive,
/// so `"en"`, `"EN"`, and `"English"` all qualify while an empty or
/// digit-leading language does not — AND at least one Wikipedia marker:
/// the description or publisher contains `"wikipedia"` (case-insensitive), or
/// the name contains `"wikipedia"` / `"wiki_"`.
pub(crate) fn is_wikipedia(
    name: &str,
    language: &str,
    description: Option<&str>,
    publisher: Option<&str>,
) -> bool {
    if !language
        .to_lowercase()
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase())
    {
        return false;
    }
    let name_lc = name.to_lowercase();
    description.is_some_and(|d| d.to_lowercase().contains("wikipedia"))
        || publisher.is_some_and(|p| p.to_lowercase().contains("wikipedia"))
        || name_lc.contains("wikipedia")
        || name_lc.contains("wiki_")
}

// LINT-3 (2026-09 sweep): `SELECT now()::text` always returns one row —
// panic = DB contract violation.
#[allow(clippy::expect_used)]
async fn index_body(
    _zims: &Arc<ZimManager>,
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    rayon_pool: &Option<Arc<rayon::ThreadPool>>,
) -> Result<()> {
    let start = Instant::now();
    let file_path = PathBuf::from(&meta.file_path);

    // Steps 1–3 on the blocking pool: open the ZIM, read metadata, resolve
    // the article namespace (B11a — the sync mmap work leaves the worker).
    let fallback_title = meta.display_title.clone();
    let fallback_language = meta.language.clone();
    // Kept for the checkpoint mtime comparison below (the original path is
    // moved into the blocking task).
    let file_path_for_mtime = file_path.clone();
    let opened = tokio::task::spawn_blocking(move || {
        open_zim_blocking(file_path, fallback_title, fallback_language)
    })
    .await
    .map_err(|e| Error::Internal(anyhow::anyhow!("zim open task: {e}")))??;
    let OpenedZim {
        archive,
        display_title,
        language,
        description,
        creator,
        publisher,
        date,
        article_ns,
        entry_range,
        article_count,
        first_entry_key,
    } = opened;
    // Record the actual article namespace in the DB: 'U' for the 6.1+
    // Namespace::UserContent, 'C' for the legacy Namespace::Articles.
    let ns_str = match article_ns {
        zim::Namespace::UserContent => "U",
        _ => "C",
    };
    let total_entries = (entry_range.end - entry_range.start) as u64;
    tracing::info!(
        "ZIM '{}': {} entries in namespace {:?} (total entries in ZIM: {})",
        meta.name,
        total_entries,
        article_ns,
        article_count
    );

    if total_entries == 0 {
        tracing::warn!("ZIM '{}' has no article entries — skipping", meta.name);
        return Ok(());
    }

    // Update ZIM row with metadata + status
    update_zim_status(
        pool,
        meta,
        &display_title,
        &language,
        &description,
        &creator,
        &publisher,
        &date,
        total_entries,
    )
    .await?;

    // Check for checkpoint (resume support)
    let checkpoint_path = checkpoint_file_path(&meta.name);
    let checkpoint = load_checkpoint(&checkpoint_path).await;

    let start_idx: u64 = if let Some(cp) = &checkpoint {
        if checkpoint_resumable(
            cp,
            file_mtime_u64(&file_path_for_mtime),
            total_entries,
            &first_entry_key,
        ) {
            tracing::info!(
                "resuming from entry {} / {} (interrupted run started {:?} ago)",
                cp.completed,
                total_entries,
                cp.started_at.elapsed().ok()
            );
            cp.completed
        } else {
            // File changed, entry count mismatch, or the first-entry content
            // key mismatched / is absent (R2, 2026-09 review) — start fresh
            // (a resumed run onto a swapped-in file would be a silent mixed
            // corpus).
            tracing::info!(
                "checkpoint for '{}' does not match (mtime / entry count / \
                 first-entry key) — starting fresh",
                meta.name
            );
            0
        }
    } else {
        0
    };

    // PERF 1: capture the Postgres `now()` at the start of this (possibly
    // resumable) index run. `finalize_zim` uses it to prune stale rows
    // (`updated_at < index_started_at`) atomically with the ready-flip, instead
    // of the old up-front `DELETE FROM articles` that left the ZIM's search
    // index empty for the whole reindex. Fresh runs capture it now; resumed
    // runs reuse the value the interrupted run persisted in the checkpoint. A
    // missing value (legacy checkpoint) degrades to "skip the prune" — safe
    // (no data loss, only possible leftover stale rows, cleaned next run).
    let index_started_at: String = if start_idx == 0 {
        raw::fetch_scalar_optional(pool, "SELECT now()::text", |q| q)
            .await?
            .expect("SELECT now()::text always returns one row")
    } else {
        checkpoint
            .as_ref()
            .map(|cp| cp.index_started_at.clone())
            .unwrap_or_default()
    };

    if start_idx >= total_entries {
        tracing::info!("ZIM '{}' already fully indexed — skipping", meta.name);
        finalize_zim(pool, meta, total_entries, &index_started_at, &start).await?;
        return Ok(());
    }

    // Clear any staging rows a previously crashed run may have left for this
    // ZIM (crash after the COPY but before the per-chunk cleanup). Scoped to
    // this zim_id so a concurrent run's staging is untouched.
    // Resolve the ZIM's numeric id once - reused for the staging cleanup
    // and every chunk's bulk inserts (avoids re-querying per 10k chunk).
    // (The old `query_one` panicked on a vanished row; the row is written
    // by `persist_to_db`/`update_zim_status` before this point, so this is
    // the same invariant, returned as an error instead of a panic.)
    let zim_id: i32 =
        raw::fetch_scalar_optional(pool, "SELECT id FROM zims WHERE name = $1", |q| {
            q.bind(&meta.name)
        })
        .await?
        .ok_or_else(|| {
            Error::Internal(anyhow::anyhow!(
                "ZIM '{}' row vanished before indexing",
                meta.name
            ))
        })?;
    // Staging cleanup is scoped to this zim_id so a concurrent run's
    // staging is untouched.
    {
        raw::execute(
            pool,
            "DELETE FROM articles_staging WHERE zim_id = $1",
            |q| q.bind(zim_id),
        )
        .await?;
    }

    // PERF 1 (availability-preserving reindex): NO up-front `DELETE FROM
    // articles` here. The old code wiped the ZIM's rows before re-staging them,
    // leaving its search index empty for the whole reindex (a user-facing
    // availability window on an updated ZIM). Instead, the per-chunk upsert
    // below updates existing rows in place and inserts new ones, so `articles`
    // always holds a *complete* row set for this ZIM during the build. Rows
    // whose path was removed from the archive are pruned once, atomically with
    // finalize, via `updated_at < index_started_at` (see `finalize_zim`). This
    // is reachable only on explicit reindex or size change; a resumed run
    // never prunes (skipped chunks are not re-staged) — the same invariant the
    // old code's fresh-only prune enforced.

    // Step 4: Parallel extraction with rayon
    // We process in chunks of 10K entries. Each chunk is extracted in parallel,
    // then bulk-inserted via COPY.
    const CHUNK_SIZE: u64 = 10_000;
    let mut completed = start_idx;
    // Shared across the per-chunk blocking tasks below (P1) — the archive is
    // only used inside the loop, so move it into an Arc once.
    let archive = Arc::new(archive);

    // Determine if this is a Wikipedia ZIM (for Q-ID extraction)
    let is_wikipedia = is_wikipedia(
        &meta.name,
        &language,
        description.as_deref(),
        publisher.as_deref(),
    );

    loop {
        let chunk_end = (completed + CHUNK_SIZE).min(total_entries);
        if completed >= total_entries {
            break;
        }

        let start_global = entry_range.start as u64;
        let zim_ref = Arc::clone(&archive);
        let is_wiki = is_wikipedia;
        let lang = language.clone();
        let range = completed..chunk_end;

        // Parallel extraction on the blocking pool (P1): a 10K-entry rayon
        // pass is synchronous, so the `collect()` below must run off a tokio
        // worker — otherwise each chunk blocks a worker thread for the whole
        // extraction and starves concurrent HTTP requests. WP5.4: when a
        // shared (sized) pool is present, run inside it so concurrent ZIMs
        // don't each drive the full-width default pool.
        let rp = rayon_pool.clone();
        let rows: Vec<Option<ArticleRow>> = tokio::task::spawn_blocking(move || {
            // Perf M1 (2026-01 review): cluster-traversal extraction. The
            // old per-entry map (`extract_entry` per url index) re-read —
            // zstd-decompressed — the entry's WHOLE 2 MiB cluster through
            // `entry_content` (zim 0.5 has no cluster cache); that was
            // 92–95 % of extraction cost. The clustered path walks the chunk,
            // groups by resolved cluster, and decompresses each cluster
            // ONCE. Output is the same url-ordered `Vec<Option<ArticleRow>>`
            // (chunk-local indices), so the chunk/progress shape, the
            // filter_map, and the COPY payload are untouched. Measurements
            // and equivalence proof: docs/perf-notes.md item 5.
            let map_all = |r: std::ops::Range<u64>| {
                extract_chunk_clustered(&zim_ref, start_global as u32, r, &lang, is_wiki)
            };
            match &rp {
                Some(p) => p.install(|| map_all(range)),
                None => map_all(range),
            }
        })
        .await
        .map_err(|e| Error::Internal(anyhow::anyhow!("zim extract task: {e}")))?;

        // Filter out None entries (errors, empty content)
        let valid_rows: Vec<&ArticleRow> = rows.iter().filter_map(|r| r.as_ref()).collect();

        if valid_rows.is_empty() {
            completed = chunk_end;
            continue;
        }

        // Step 5: Bulk insert
        bulk_insert(pool, &valid_rows, ns_str, zim_id).await?;

        completed = chunk_end;

        // Update progress
        let progress = completed as f64 / total_entries as f64;
        update_progress(pool, meta, progress, completed).await?;

        // Save checkpoint (R2, 2026-09 review: persist the first-entry
        // content key so the next run's resume gate can verify identity).
        save_checkpoint(
            &checkpoint_path,
            &Checkpoint {
                file_mtime: file_mtime_u64(&file_path_for_mtime),
                total_entries,
                completed,
                started_at: std::time::SystemTime::now(),
                index_started_at: index_started_at.clone(),
                content_key: first_entry_key.clone(),
            },
        )
        .await;

        tracing::info!(
            "ZIM '{}': {}/{} ({:.1}%) — {}s elapsed",
            meta.name,
            completed,
            total_entries,
            progress * 100.0,
            start.elapsed().as_secs()
        );
    }

    // Cleanup checkpoint on success
    let _ = fs::remove_file(&checkpoint_path);

    // Step 6: Finalize (atomic stale-row prune + ready-flip, PERF 1)
    finalize_zim(pool, meta, total_entries, &index_started_at, &start).await?;

    Ok(())
}

/// R2 (2026-09 review): content identity of the first article-namespace
/// entry — `"{url}:{content_size_bytes}"`, resolved with the same archive
/// API the extraction path uses (`get_by_url_index` → `resolve` →
/// `entry_content`). The content read is size-only (`Content::len` — no
/// copy): one small read, negligible against a multi-GB index run.
///
/// The (mtime, entry count) resume gate alone cannot distinguish a
/// swapped-in file with the same mtime and the same article-entry count:
/// resuming would stage the new file's rows on top of the old run's
/// surviving `articles` rows (the reused `index_started_at` only prunes
/// rows older than the ORIGINAL run start, so same-name rows from the
/// previous file survive) — a silent mixed corpus. A first-entry mismatch
/// forces a fresh run instead.
///
/// Returns an empty string when the first entry cannot be read (error, or a
/// redirect chain ending in no content) — the gate treats an empty key as
/// "never resumable": the fresh run still proceeds, and a key absent on
/// either side always re-indexes (conservative: no data loss, at most one
/// redundant run).
fn first_entry_content_key(archive: &zim::Zim, start_idx: u32) -> String {
    let entry = match archive.get_by_url_index(start_idx) {
        Ok(e) => e,
        Err(_) => return String::new(),
    };
    let url = entry.url.clone();
    let resolved = match archive.resolve(entry) {
        Ok(e) => e,
        Err(_) => return String::new(),
    };
    let content = match archive.entry_content(&resolved) {
        Ok(Some(c)) => c,
        // No content (a redirect chain ending in no target) or read error:
        // unreadable first entry → empty key (never resumable).
        _ => return String::new(),
    };
    match content.len() {
        Ok(size) => format!("{url}:{size}"),
        Err(_) => String::new(),
    }
}

/// R2 (2026-09 review): the checkpoint resume gate, factored out as a pure
/// predicate so the decision is unit-testable without a DB or an archive
/// (same convention as `resume_206_decision` / `seeding_row_action`): resume
/// only when the file mtime AND the entry count match AND the first-entry
/// content key matches and is non-empty. An absent/empty key (a legacy
/// checkpoint without the field, or an unreadable first entry) never
/// resumes — re-indexing fresh is the safe direction (no data loss).
fn checkpoint_resumable(cp: &Checkpoint, mtime: u64, total: u64, key: &str) -> bool {
    cp.file_mtime == mtime
        && cp.total_entries == total
        && !cp.content_key.is_empty()
        && cp.content_key == key
}

/// Find the namespace that contains articles.
fn find_article_namespace(archive: &zim::Zim) -> Result<(zim::Namespace, std::ops::Range<u32>)> {
    // Try old-format namespace C (Articles)
    if let Ok(range) = archive.namespace_range(zim::Namespace::Articles) {
        if range.end > range.start {
            return Ok((zim::Namespace::Articles, range));
        }
    }
    // Try new-format namespace (UserContent)
    if let Ok(range) = archive.namespace_range(zim::Namespace::UserContent) {
        if range.end > range.start {
            return Ok((zim::Namespace::UserContent, range));
        }
    }
    Err(Error::Zim("no article namespace found in ZIM".into()))
}

/// Head prefix of `html` for the deformat strip pass (H3, 2026-09 review):
/// the whole string when it fits, else a char-boundary-safe slice of the
/// first `STRIP_HEAD_BYTES`. Every consumer of the stripped text reads only
/// the head (PREVIEW_CHARS preview, FTS title + preview, snippet fallback),
/// so capping the input is output-equivalent for the consumed span while
/// skipping the whole-document pass on multi-MB articles.
const STRIP_HEAD_BYTES: usize = 256 * 1024;

fn strip_head(html: &str) -> &str {
    if html.len() <= STRIP_HEAD_BYTES {
        return html;
    }
    let mut end = STRIP_HEAD_BYTES;
    while !html.is_char_boundary(end) {
        end -= 1;
    }
    &html[..end]
}

// ── Cluster-traversal extraction (Perf M1, 2026-01 review) ──────────────
// The old entry-order loop spent 92–95 % of extraction time in `entry_content`:
// zim 0.5 has no cluster cache, so every entry re-decompressed its whole
// (libzim-default 2 MiB) cluster — ~100× amplification, flat-linear but with
// a huge constant — while the dirent traversal (`get_by_url_index` +
// `resolve`, measured at ~0.03%) is free. Grouping each 10k chunk by resolved
// cluster and reading every cluster once cut 1M-entry extraction from
// 114-133 s to 3.5-9.4 s (17 threads, corpus10k-shape fixture) with
// row-for-row identical output. Full method + error bars:
// docs/perf-notes.md item 5.

/// Cap for the bytes of one entry's content fed into the text pipeline
/// (B11b): snippet (≤200 chars) and preview (PREVIEW_CHARS) both come from
/// the head of the article, and FTS is built from title + preview — a 32MB
/// bound is ~10× the largest realistic head-of-article need and caps
/// worst-case per-entry memory for a pathological entry. The clustered path
/// applies it to the borrowed blob slice (the old path applied it inside
/// `content.with` before the copy — same consumed span, no copy at all).
const MAX_ENTRY_SCAN_BYTES: usize = 32 * 1024 * 1024;

/// WP5.5: bound on the extracted *text* before the O(n) post-processing
/// (collapse_newlines) and the downstream head-of-article scans. Every
/// produced output reads only from the head — the content preview is the
/// first PREVIEW_CHARS (2000) chars, FTS indexes title + that preview, and
/// the snippet uses Readability on the full (byte-capped) html or falls back
/// to the first long line near the top — so truncating here is lossless for
/// all outputs while capping worst-case per-article cost on a pathological
/// entry. `text.len()` (bytes) is O(1); a byte length at or below the cap
/// guarantees the char count is too (each char is ≥1 byte).
const MAX_TEXT_CHARS: usize = 64_000;

/// One planned article: where its bytes live (`cluster`/`blob` of the
/// RESOLVED entry) plus the path/title materialized from the ORIGINAL dirent
/// — a redirect row carries its own url and title, exactly as the old path.
struct EntryPlan {
    cluster: u32,
    blob: u32,
    path: String,
    title: String,
}

/// Traversal half of the old `extract_entry`: read the dirent, apply the mime
/// gate, follow redirects, derive the title — WITHOUT touching content. Every
/// early `None` here is a `None` the old per-entry path also produced, so
/// entries outside the cluster walk stay skipped exactly as before:
/// * unreadable dirent / redirect loop → `None` (old: `ok()?` / `Err → None`);
/// * non-`text/*` entries — images, CSS, JS, and redirect-MimeType dirents
///   — are skipped by the same gate, pre-resolve, as before;
/// * a resolved entry that stores no cluster blob (a redirect chain that
///   dead-ends in another no-content dirent, or the deprecated
///   linktarget/deleted entries) → `None`, matching the old path's
///   `entry_content` → `Ok(None)` handling.
fn plan_entry(archive: &zim::Zim, global_idx: u32) -> Option<EntryPlan> {
    let entry = archive.get_by_url_index(global_idx).ok()?;

    // Clone what we need before the entry may be moved into resolve()
    let original_path = entry.url.clone();
    let entry_title = entry.title.clone();

    // Skip non-HTML/text entries (images, CSS, JS, etc.)
    // Index all text/* content to preserve current coverage.
    let is_html = matches!(
        &entry.mime_type,
        zim::MimeType::Type(s) if s == "text/html" || s.starts_with("text/")
    );
    if !is_html {
        return None;
    }

    // Resolve redirects (bounded — the crate handles this internally)
    let resolved = archive.resolve(entry).ok()?;
    let (cluster, blob) = match resolved.target {
        Some(zim::Target::Cluster(c, b)) => (c, b),
        // No cluster target -> no content: the old path's
        // `entry_content` returned Ok(None) for exactly this set.
        _ => return None,
    };

    let title = if entry_title.is_empty() {
        // Derive title from URL path
        derive_title_from_path(&original_path)
    } else {
        entry_title
    };
    Some(EntryPlan {
        cluster,
        blob,
        path: original_path,
        title,
    })
}

/// The text pipeline half of the old `extract_entry`, applied to BORROWED
/// blob bytes (the cluster guard's decompressed buffer, or a `Content`
/// slice). Same semantics as the old content half, code moved verbatim: the
/// 32 MiB content cap, the empty-content skips, the strip-input cap (H3),
/// the text cap (WP5.5), snippet/preview/Q-ID.
fn row_from_bytes(
    path: String,
    title: String,
    language: &str,
    is_wikipedia: bool,
    html_bytes: &[u8],
) -> Option<ArticleRow> {
    if html_bytes.is_empty() {
        return None;
    }
    let html_bytes = html_bytes.get(..MAX_ENTRY_SCAN_BYTES).unwrap_or(html_bytes);

    // Extract text with deformat
    let html_str = String::from_utf8_lossy(html_bytes);

    // H3 (2026-09 review): cap the strip *input* to a head prefix. Every
    // consumer of the stripped text reads only the document head (the
    // PREVIEW_CHARS preview, FTS title + preview, the snippet fallback), so
    // stripping the head prefix is output-equivalent for the consumed span —
    // while skipping the whole-document deformat pass that dominated
    // bulk-index CPU on large Wikipedia ZIMs. The full `html_str` is retained
    // for the Q-ID windowed scan and for Readability snippets (which only run
    // when the html is ≤ 200 KB, i.e. below the cap).
    let strip_input = strip_head(&html_str);
    let text = deformat::html::strip_to_text_with_options(
        strip_input,
        &deformat::html::StripOptions::wikipedia(),
    );

    if text.trim().is_empty() {
        return None;
    }

    let text = if text.len() > MAX_TEXT_CHARS {
        text.chars().take(MAX_TEXT_CHARS).collect()
    } else {
        text
    };

    // Post-process: collapse 3+ newlines to 2
    let text = collapse_newlines(&text);

    // Generate snippet
    let snippet = generate_snippet(&text, &html_str, &path);

    // Content preview: first PREVIEW_CHARS chars
    let content_preview: String = text.chars().take(PREVIEW_CHARS).collect();

    // Extract Q-ID (Wikipedia only) — bounded scan (P2).
    let qid = if is_wikipedia {
        extract_qid_windowed(&html_str)
    } else {
        None
    };

    Some(ArticleRow {
        path,
        title,
        content_preview: Some(content_preview),
        snippet,
        language: language.to_string(),
        qid,
    })
}

/// Chunk extraction with ONE cluster read per cluster (Perf M1). `range` is
/// the chunk's global-within-namespace url-index range (as in `index_body`),
/// `start_global` the namespace's first url index; output is chunk-local
/// ordinal-ordered — the same url-ordered `Vec<Option<ArticleRow>>` the old
/// per-entry `collect::<Vec<_>>()` produced (skipped entries stay `None` at
/// their ordinal), so the downstream `filter_map` and COPY row order are
/// unchanged. There is no intra-chunk cancel in either path (progress is
/// per chunk, in `index_body`).
///
/// Decisions:
/// * Traversal is sequential (measured ~free); the content work is parallel
///   OVER CLUSTERS, so a cluster's decompression (peak ≈ one decompressed
///   cluster per worker, as before) is shared by every planned entry in it.
/// * Grouping is by the RESOLVED target cluster: a redirect (whose own mime
///   passed the gate) whose content lives in another cluster is read from
///   that target cluster — bytes identical to the old per-entry fetch; the
///   cost is one extra read of a rare cluster when it also appears as its
///   own group in the same chunk.
/// * A cluster read failure (corrupt region) yields `None` for every entry
///   in that group — the same Nones the old path produced, where each of
///   those entries' own `entry_content`/`with` call failed the same way.
/// * A cluster that spans a chunk boundary is simply read once per chunk
///   (bounded by the chunk's cluster set, as the old path was per entry).
fn extract_chunk_clustered(
    archive: &zim::Zim,
    start_global: u32,
    range: std::ops::Range<u64>,
    language: &str,
    is_wikipedia: bool,
) -> Vec<Option<ArticleRow>> {
    let mut rows: Vec<Option<ArticleRow>> = std::iter::repeat_with(|| None)
        .take((range.end - range.start) as usize)
        .collect();
    // Traversal is sequential (it is ~free); content work is parallel.
    let mut by_cluster: BTreeMap<u32, Vec<(usize, EntryPlan)>> = BTreeMap::new();
    for (ordinal, i) in range.enumerate() {
        if let Some(plan) = plan_entry(archive, start_global + i as u32) {
            by_cluster
                .entry(plan.cluster)
                .or_default()
                .push((ordinal, plan));
        }
    }
    let cluster_rows: Vec<Vec<(usize, Option<ArticleRow>)>> = by_cluster
        .into_par_iter()
        .map(|(cluster, group)| {
            let ords: Vec<usize> = group.iter().map(|(ordinal, _)| *ordinal).collect();
            let read = (|| -> zim::Result<Vec<(usize, Option<ArticleRow>)>> {
                let cluster = archive.get_cluster(cluster)?;
                let guard = cluster.read()?;
                Ok(group
                    .into_iter()
                    .map(|(ordinal, plan)| {
                        let row = guard.blob(plan.blob).ok().and_then(|bytes| {
                            row_from_bytes(plan.path, plan.title, language, is_wikipedia, bytes)
                        });
                        (ordinal, row)
                    })
                    .collect())
            })();
            read.unwrap_or_else(|_| ords.into_iter().map(|o| (o, None)).collect())
        })
        .collect();
    for group in cluster_rows {
        for (ordinal, row) in group {
            rows[ordinal] = row;
        }
    }
    rows
}

/// Derive a human-readable title from a ZIM URL path.
pub(crate) fn derive_title_from_path(url: &str) -> String {
    // "A/Water" → "Water", "A/C++" → "C++"
    let path = url.rsplit('/').next().unwrap_or(url);
    // Replace underscores with spaces (Wikipedia convention)
    path.replace('_', " ")
}

/// Collapse 3+ consecutive newlines to 2. The regex is compiled once and
/// reused (it used to be recompiled per article).
// LINT-3 (2026-09 sweep): static regex pattern is valid by construction — grandfathered
// expect_used.
#[allow(clippy::expect_used)]
fn collapse_newlines(text: &str) -> String {
    static NEWLINE_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = NEWLINE_RE
        .get_or_init(|| Regex::new(r"\n{3,}").expect("NEWLINE_RE pattern is a valid static regex"));
    re.replace_all(text, "\n\n").to_string()
}

/// Generate a snippet from extracted text.
///
/// Strategy:
/// 1. Try Readability excerpt (if available via feature)
/// 2. Fall back to first "real" paragraph (skip hatnotes, short lines)
fn generate_snippet(text: &str, html: &str, url: &str) -> String {
    // Readability is expensive; skip it for very large HTML.
    if html.len() <= 200_000 {
        if let Some((_, _, Some(excerpt))) = deformat::html::extract_with_readability(html, url) {
            if !excerpt.trim().is_empty() {
                return truncate_at_sentence(&excerpt, 300);
            }
        }
    }

    // Fall back: find first line > 50 chars that isn't a hatnote
    const HATNOTE_PREFIXES: &[&str] = &[
        "Main article",
        "Main topic",
        "For other uses",
        "Part of a series on",
        "This article is about",
        "Not to be confused",
        "This list is incomplete",
        "See also",
        "In other",
    ];

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.len() < 50 {
            continue;
        }
        // Skip hatnotes
        let is_hatnote = HATNOTE_PREFIXES
            .iter()
            .any(|prefix| trimmed.starts_with(prefix));
        if is_hatnote {
            continue;
        }
        // Take first 2-3 sentences, cap at 300 chars
        return truncate_at_sentence(trimmed, 300);
    }

    // Last resort: first 200 chars
    text.chars().take(200).collect()
}

/// Truncate text at a sentence boundary, max `max_bytes` bytes.
///
/// The limit is in **bytes** (not chars): `text.len()` is compared against
/// `max_bytes`, and the cut point is floored to a char boundary so multi-byte
/// UTF-8 sequences can't panic the slice. The result is at most `max_bytes`
/// bytes before the appended ellipsis.
fn truncate_at_sentence(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }

    // Floor to a char boundary so non-ASCII text can't panic the slice.
    let cut = text.floor_char_boundary(max_bytes);
    // Find the last sentence ending before the cut.
    let boundary = text[..cut]
        .rfind(['.', '!', '?'])
        .map(|pos| pos + 1)
        .unwrap_or(cut);

    let result: String = text[..boundary].chars().collect();
    format!("{}…", result.trim_end())
}

/// Extract Wikidata Q-ID from raw HTML bytes.
///
/// Prefers `#identifiers` match (the article's own Q-ID) over the first wikidata link.
/// Scan only the first `QID_SCAN_BYTES` bytes of `html` for a Q-ID (P2).
/// `ceil_char_boundary` floors the cut to a char boundary so a multi-byte char
/// at the cut can't panic the slice; short pages are scanned in full.
fn extract_qid_windowed(html: &str) -> Option<i64> {
    let cut = html.ceil_char_boundary(QID_SCAN_BYTES.min(html.len()));
    extract_qid(&html[..cut])
}

fn extract_qid(html: &str) -> Option<i64> {
    let re = get_qid_regex();

    let mut first_qid: Option<i64> = None;

    for caps in re.captures_iter(html) {
        let q_str = &caps[1]; // e.g., "Q1468"
        let is_identifiers = caps.get(2).is_some(); // "#identifiers" present

        // Skip a Q-number that doesn't fit in an i64 (a hostile/odd page could
        // carry one) instead of aborting the whole match with `?` — a valid
        // Q-ID later in the same page must still be found.
        let Ok(num) = q_str[1..].parse::<i64>() else {
            continue;
        };

        if is_identifiers {
            return Some(num); // Article's own Q-ID — best match
        }
        if first_qid.is_none() {
            first_qid = Some(num);
        }
    }

    first_qid
}

/// Bulk insert a batch of articles using COPY to staging → upsert to main.
///
/// Phase 2 of the reindex: upsert staged articles into the main table.
///
/// **Invariant (2026-09 review, Perf #2 regression fix):** the `DO UPDATE`
/// arm must **always** re-stamp `updated_at = now()` — even for rows whose
/// content is byte-identical. `finalize_zim` prunes stale rows by
/// `updated_at < index_started_at`, so any row the upsert skips is pruned at
/// finalize: an `IS DISTINCT FROM` guard on the content columns (the first
/// attempt) made a fresh reindex delete every unchanged article. The guard
/// is therefore not on the `WHERE` clause; instead the expensive parts are
/// skipped conditionally for unchanged rows:
///
/// - `search_vector` keeps the stored value when identical (`CASE`), so no
///   tsvector column rewrite and no GIN index churn;
/// - `title`/`content_preview`/`snippet` set to the same values leave the
///   `title_lower` btree/trgm entries untouched (Postgres skips index
///   maintenance for unchanged values);
/// - the heap version bump (the `updated_at` re-stamp) remains — it is what
///   the prune boundary reads.
///
/// `pub` so the reindex-prune integration tests run the *production*
/// statement (a copied fixture cannot drift from this one).
pub const UPSERT_ARTICLES_FROM_STAGING_SQL: &str = "\
    INSERT INTO articles (path, title, content_preview, snippet, \
    search_vector, language, namespace, zim_id)
    SELECT
        path, title, content_preview, snippet,
        setweight(to_tsvector('simple', title), 'A')
        || setweight(to_tsvector('simple', coalesce(content_preview, '')), 'B'),
        language, namespace, zim_id
    FROM articles_staging
    WHERE zim_id = $1
    ON CONFLICT (zim_id, path) DO UPDATE SET
        title = EXCLUDED.title,
        content_preview = EXCLUDED.content_preview,
        snippet = EXCLUDED.snippet,
        search_vector = CASE
            WHEN articles.search_vector IS DISTINCT FROM EXCLUDED.search_vector
            THEN EXCLUDED.search_vector
            ELSE articles.search_vector
        END,
        updated_at = now()";

/// Phase 1 stays a **COPY** (sqlx's `PgConnection::copy_in_raw`): a
/// per-row `INSERT` would round-trip the whole 10k-row chunk as individual
/// bound value sets and measurably lose the bulk-load throughput the
/// pipeline is tuned for. Phases 2–4 stay raw on the same connection: the
/// tsvector upsert (`setweight(to_tsvector(...)) || setweight(...)`)
/// and the `unnest`-zipped Q-ID insert are too exotic for the builder, and
/// keeping them on the COPY connection preserves the old single-connection
/// shape.
async fn bulk_insert(
    pool: &Pool,
    rows: &[&ArticleRow],
    namespace: &str,
    zim_id: i32,
) -> Result<()> {
    let mut client = pool.acquire().await.map_err(Error::Database)?;

    // Phase 1: COPY to staging table.
    // Build the whole chunk's payload in one buffer and send it in a single
    // `copy.send()` — one await per 10k-row chunk instead of one per row.
    let copy_sql = "COPY articles_staging (path, title, content_preview, snippet, language, \
    namespace, zim_id) FROM STDIN WITH (FORMAT text)";
    let mut copy = client
        .copy_in_raw(copy_sql)
        .await
        .map_err(Error::Database)?;

    let mut buf = String::with_capacity(rows.len() * 2304); // ~2.2 KB/row with 2000-char previews
    for row in rows {
        escape_copy_text_into(&mut buf, &row.path);
        buf.push('\t');
        escape_copy_text_into(&mut buf, &row.title);
        buf.push('\t');
        match &row.content_preview {
            Some(s) => escape_copy_text_into(&mut buf, s),
            None => buf.push_str("\\N"),
        }
        buf.push('\t');
        escape_copy_text_into(&mut buf, &row.snippet);
        buf.push('\t');
        escape_copy_text_into(&mut buf, &row.language);
        buf.push('\t');
        escape_copy_text_into(&mut buf, namespace);
        buf.push('\t');
        buf.push_str(&zim_id.to_string());
        buf.push('\n');
    }
    copy.send(buf.as_bytes()).await.map_err(Error::Database)?;

    let _rows: u64 = copy.finish().await.map_err(Error::Database)?;

    // Phase 2: Upsert from staging to main table (the SQL lives in
    // `UPSERT_ARTICLES_FROM_STAGING_SQL` so the reindex-prune integration
    // tests pin the production statement, not a copy).
    // tsvector is computed in Postgres (guaranteed correct for 'simple' config)
    raw::execute(&mut *client, UPSERT_ARTICLES_FROM_STAGING_SQL, |q| {
        q.bind(zim_id)
    })
    .await?;

    // Phase 3: Q-ID batch insert (only if we have Q-IDs)
    let qid_rows: Vec<(&str, i64)> = rows
        .iter()
        .filter_map(|r| r.qid.map(|q| (r.path.as_str(), q)))
        .collect();

    if !qid_rows.is_empty() {
        // One statement per chunk (not one per row) — the same bulk pattern as
        // the articles COPY. Data rides in bound arrays (no string
        // interpolation, so hostile ZIM paths can't inject SQL); `unnest`
        // zips path/qid pairwise. `zim_id` is bound once.
        let qid_paths: Vec<String> = qid_rows.iter().map(|(p, _)| p.to_string()).collect();
        let qid_vals: Vec<i64> = qid_rows.iter().map(|(_, q)| *q).collect();
        raw::execute(
            &mut *client,
            "INSERT INTO qid_index (zim_id, path, qid) \
             SELECT $1, v.path, v.qid \
             FROM unnest($2::text[], $3::bigint[]) AS v(path, qid) \
             ON CONFLICT (zim_id, path) DO UPDATE SET qid = EXCLUDED.qid",
            |q| q.bind(zim_id).bind(qid_paths).bind(qid_vals),
        )
        .await?;
    }

    // Phase 4: clear only THIS ZIM's staging rows. A global TRUNCATE would
    // wipe another concurrently-indexed ZIM's in-flight staging rows (staging
    // is shared); scoping to zim_id keeps parallel runs safe.
    raw::execute(
        &mut *client,
        "DELETE FROM articles_staging WHERE zim_id = $1",
        |q| q.bind(zim_id),
    )
    .await?;

    Ok(())
}

/// Append `s` to `out`, escaping backslashes and control chars for Postgres
/// COPY text format. In-place to avoid a per-line allocation in the hot path.
///
/// Every control char `< 0x20` is emitted as a **3-digit** octal escape
/// (`\000`-`\037`) — pg_dump's `\\%03o` convention. The digit count is
/// load-bearing: Postgres's COPY text parser consumes 1-3 octal digits
/// *greedily*, so a NUL written as the 1-digit `\0` immediately before a
/// data byte `0`-`7` would swallow that byte (`A\05` → `A` + 0x05) — silent
/// corruption of untrusted ZIM content (the `path` column is part of the
/// articles/qid_index PK, so a mangled path breaks lookups, not just text).
fn escape_copy_text_into(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                // 3-digit octal (`\000`-`\037`), digit by digit so the hot
                // path stays allocation-free (no `format!` per control char).
                let b = c as u8;
                out.push('\\');
                out.push((b'0' + ((b >> 6) & 0x03)) as char);
                out.push((b'0' + ((b >> 3) & 0x07)) as char);
                out.push((b'0' + (b & 0x07)) as char);
            }
            _ => out.push(c),
        }
    }
}

/// Update the ZIM row with metadata and indexing status — the pipeline's
/// wrapper over the repository's run-start flip
/// ([`crate::db::zims::mark_index_run_start`], self-notifying: run start
/// is a low-frequency `zims` mutation peers converge via resync +
/// `refresh_from_db` — 2026-12 themed review, Architecture H2/M1).
#[allow(clippy::too_many_arguments)] // one parameter per SQL column
async fn update_zim_status(
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    title: &str,
    language: &str,
    description: &Option<String>,
    creator: &Option<String>,
    publisher: &Option<String>,
    date: &Option<NaiveDate>,
    article_count: u64,
) -> Result<()> {
    crate::db::zims::mark_index_run_start(
        pool,
        &meta.name,
        title,
        language,
        description,
        creator,
        publisher,
        date,
        article_count,
    )
    .await
}

/// Update indexing progress — the pipeline's wrapper over
/// [`crate::db::zims::update_index_progress`]. Deliberately fires NO
/// catalog-invalidation notification (high-frequency transient display
/// state; the full rationale is documented on the repository function —
/// 2026-12 themed review, Architecture H2).
async fn update_progress(
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    progress: f64,
    completed: u64,
) -> Result<()> {
    crate::db::zims::update_index_progress(pool, &meta.name, progress, completed).await
}

/// Mark indexing as complete.
///
/// PERF 1 (availability-preserving reindex): the stale-row prune and the
/// `index_status = 'ready'` flip happen in **one transaction** so a search
/// never observes a partial index — it sees either the old (complete) row set
/// or the new (complete) row set, never a mix with missing rows. Rows
/// re-upserted during the build have `updated_at >= index_started_at`; stale
/// rows (paths removed from the archive, or from a prior index this reindex
/// replaced) are older and are deleted here. An empty `index_started_at`
/// (legacy checkpoint) skips the prune — safe (no data loss, only possible
/// leftover stale rows, cleaned on the next run).
async fn finalize_zim(
    pool: &Pool,
    meta: &crate::zim::ZimMeta,
    total: u64,
    index_started_at: &str,
    start: &Instant,
) -> Result<()> {
    // One transaction (as before): either the old (complete) row set or the
    // new (complete) row set is visible, never a mix. All three statements run
    // through db::raw on the same sqlx transaction (the prune DELETEs use a
    // subquery on `zims.name` + a `$2::timestamptz` text cast).
    let mut tx = pool.begin().await.map_err(Error::Database)?;

    if !index_started_at.is_empty() {
        // Prune rows whose path was removed from the archive (or belonged to a
        // prior index this run replaced). Uses the `updated_at` boundary —
        // only the indexing upsert advances `articles.updated_at` (embed writes
        // touch `embed_at` only), so this is exactly the stale set.
        raw::execute(
            &mut *tx,
            "DELETE FROM articles
             WHERE zim_id = (SELECT id FROM zims WHERE name = $1)
               AND updated_at < $2::timestamptz",
            |q| q.bind(&meta.name).bind(index_started_at),
        )
        .await?;

        // Drop Q-IDs that no longer reference a live article. `NOT EXISTS`
        // against the just-pruned `articles` is idempotent and safe on resume.
        raw::execute(
            &mut *tx,
            "DELETE FROM qid_index q
             WHERE q.zim_id = (SELECT id FROM zims WHERE name = $1)
               AND NOT EXISTS (SELECT 1 FROM articles a
                    WHERE a.zim_id = q.zim_id AND a.path = q.path)",
            |q| q.bind(&meta.name),
        )
        .await?;
    }

    // Ready-flip on the same transaction — the repository's transaction
    // participant (escape hatch: the statement lives in `db::zims`, it
    // runs here because the transaction also prunes `articles` /
    // `qid_index`). Its documented obligation is the fire below.
    crate::db::zims::mark_index_ready_in_tx(&mut tx, &meta.name, total).await?;
    // Cross-process invalidation (LISTEN/NOTIFY): last statement of the
    // transaction, delivered on commit — peers converge the `ready` state
    // only for a committed run (2026-12 themed review, Architecture H2).
    crate::db::zims::fire_catalog_invalidation(&mut *tx).await?;
    tx.commit().await.map_err(Error::Database)?;

    tracing::info!(
        "Indexed '{}' — {} articles in {:.1}s",
        meta.name,
        total,
        start.elapsed().as_secs_f64()
    );
    crate::audit::record_on(
        pool.clone(),
        crate::audit::AuditEvent::new(
            "zim",
            "zim.indexed",
            Some(meta.name.clone()),
            "ok",
            Some(serde_json::json!({
                "articles": total,
                "seconds": start.elapsed().as_secs_f64().round(),
            })),
        ),
    );
    Ok(())
}

/// Read a metadata value from the ZIM (synchronous).
fn read_metadata(archive: &zim::Zim, key: &str) -> Option<String> {
    let content = archive.metadata(key).ok()??;
    content
        .to_vec()
        .ok()
        .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
}

/// Parse the ZIM "Date" metadata. Formats vary across producers (ISO, `d/m/Y`,
/// compact, with a time part), so try a small set of common layouts. Returns
/// `None` when nothing matches (→ `NULL` in the DB).
fn parse_zim_date(s: &str) -> Option<NaiveDate> {
    let s = s.trim();
    const FMTS: &[&str] = &[
        "%Y-%m-%d",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d",
        "%d/%m/%Y",
        "%Y%m%d",
    ];
    for fmt in FMTS {
        if let Ok(d) = NaiveDate::parse_from_str(s, fmt) {
            return Some(d);
        }
    }
    // ISO datetime with a `T` separator (e.g. `2023-12-31T00:00:00`).
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S")
        .map(|dt| dt.date())
        .ok()
}

// ─── Checkpoint helpers ───────────────────────────────────────────────────────

/// Checkpoint location: per-process (pid-scoped) subdirectory under the
/// system temp dir (SEC L5).
///
/// Checkpoints are **ephemeral**: a successful index removes its checkpoint;
/// a dead process orphans one in its own pid-scoped dir — bounded (one file
/// per interrupted run per process) and reaped with the temp dir by the OS.
/// The pid scope also removes the cross-process cleanup hazard: two
/// processes can no longer share (or clobber) a checkpoint path for the same
/// ZIM name.
///
/// Pure path computation (no filesystem access): the pid-scoped dir is
/// created by `save_checkpoint` on the blocking pool instead, so this
/// stays safe to call from an async worker.
fn checkpoint_file_path(zim_name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("zimservice").join(format!(
        "pid-{}.{}",
        std::process::id(),
        run_nonce()
    ));
    dir.join(format!("{zim_name}.index-checkpoint.json"))
}

/// Per-process nonce for the checkpoint directory.
///
/// PID alone is not an identity: `docker stop && docker start` (or an
/// on-restart supervisor) reuses the same PID space, and a checkpoint left by
/// a previous incarnation of the same PID would then be loaded by the new
/// process — resuming a build at an offset into a file that may have changed
/// underneath it. A nanosecond tie-break makes a collision effectively
/// impossible while keeping the path stable for the life of the process
/// (`OnceLock`, computed on first use).
static RUN_NONCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

fn run_nonce() -> &'static str {
    RUN_NONCE.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| format!("{:x}{:x}", d.as_secs(), d.subsec_nanos()))
            .unwrap_or_else(|_| "0".to_string())
    })
}

async fn load_checkpoint(path: &Path) -> Option<Checkpoint> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let contents = fs::read_to_string(&path).ok()?;
        serde_json::from_str(&contents).ok()
    })
    .await
    .ok()
    .flatten()
}

async fn save_checkpoint(path: &Path, cp: &Checkpoint) {
    let path = path.to_path_buf();
    let json = match serde_json::to_string(cp) {
        Ok(j) => j,
        Err(_) => return,
    };
    tokio::task::spawn_blocking(move || {
        // The pid-scoped dir is created here (blocking pool) — only the
        // first checkpoint of a run actually fires the syscall.
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(&path, json);
    })
    .await
    .ok();
}

fn file_mtime_u64(path: &Path) -> u64 {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{
        checkpoint_file_path, checkpoint_resumable, escape_copy_text_into, extract_chunk_clustered,
        extract_qid, extract_qid_windowed, find_article_namespace, first_entry_content_key,
        generate_snippet, is_wikipedia, mark_index_error, open_zim_blocking, parse_zim_date,
        run_index, run_nonce, strip_head, truncate_at_sentence, Checkpoint, PREVIEW_CHARS,
        QID_SCAN_BYTES, STRIP_HEAD_BYTES,
    };
    use crate::error::Error;
    use chrono::NaiveDate;
    use rayon::prelude::*;

    // ── checkpoint path identity (2026-01 review L1) ────────────────────

    /// The checkpoint dir must be unique **per process run**, not per PID:
    /// `docker stop && docker start` reuses PID space, and a checkpoint left
    /// by a previous incarnation would otherwise resume a build into a file
    /// that may have changed underneath it. Within one process it must be
    /// stable, or resume could never find its own checkpoint.
    #[test]
    fn checkpoint_path_is_run_scoped_and_stable() {
        let a = checkpoint_file_path("wiki");
        let b = checkpoint_file_path("wiki");
        assert_eq!(a, b, "same process must resolve the same checkpoint file");
        let dir = a.parent().expect("checkpoint dir");
        let leaf = dir.file_name().and_then(|n| n.to_str()).expect("dir name");
        assert!(
            leaf.starts_with(&format!("pid-{}.", std::process::id())),
            "checkpoint dir must be pid-<pid>.<nonce>, got {leaf}"
        );
        assert!(!run_nonce().is_empty(), "the nonce must not be empty");
        // A different process id would yield a different directory; assert the
        // shape rather than spawning a process.
        assert_ne!(
            leaf,
            format!("pid-{}", std::process::id()),
            "PID alone must not be the whole directory name"
        );
    }

    // ── is_wikipedia (WP3.4) ───────────────────────────────────────────────

    #[test]
    fn is_wikipedia_requires_wikipedia_marker_and_language() {
        // Name marker + valid language.
        assert!(is_wikipedia("wikipedia", "en", Some("Wikipedia"), None));
        // Uppercase language still qualifies (lowercased before the check).
        assert!(is_wikipedia("wikipedia", "EN", Some("Wikipedia"), None));
        // Empty language fails even with a strong marker.
        assert!(!is_wikipedia("wikipedia", "", Some("Wikipedia"), None));
        // Digit-leading language fails.
        assert!(!is_wikipedia("wikipedia", "1st", Some("Wikipedia"), None));
    }

    #[test]
    fn is_wikipedia_name_markers() {
        // `wiki_` name stem with a valid language, no desc/publisher marker.
        assert!(is_wikipedia("wiki_foobar", "fr", None, None));
        // Uppercase name marker.
        assert!(is_wikipedia("WIKIPEDIA_EN", "en", None, None));
    }

    #[test]
    fn is_wikipedia_description_only_marker() {
        // No name marker, but the description mentions Wikipedia.
        assert!(is_wikipedia(
            "myarchive",
            "en",
            Some("A Wikipedia mirror"),
            None
        ));
        // Publisher marker alone also qualifies.
        assert!(is_wikipedia("myarchive", "en", None, Some("Wikipedia")));
    }

    #[test]
    fn is_wikipedia_no_marker_false() {
        // Valid language but no Wikipedia term anywhere.
        assert!(!is_wikipedia(
            "myarchive",
            "en",
            Some("A general encyclopedia"),
            Some("Acme")
        ));
        // Name has "wiki" but not the `wikipedia`/`wiki_` marker.
        assert!(!is_wikipedia("wiktionary", "en", None, None));
    }

    #[test]
    fn truncate_at_sentence_non_ascii_no_panic() {
        // Regression: byte-indexed slicing panicked on non-ASCII text and
        // killed the whole indexing run.
        // No sentence terminators, multi-byte throughout:
        let accented = "Résumé naïve façade über straße ".repeat(30);
        let out = truncate_at_sentence(&accented, 50);
        assert!(out.ends_with('…'));
        // floored cut (≤ 50 bytes) + the ellipsis (3 bytes)
        assert!(out.len() <= 53);

        // Sentence terminator inside the window → cut there (byte 40 lands
        // just after the second period):
        let mixed = "Première phrase. Seconde phrase. Troisième phrase.";
        let out = truncate_at_sentence(mixed, 40);
        assert_eq!(out, "Première phrase. Seconde phrase.…");

        // Short text passes through unchanged
        assert_eq!(truncate_at_sentence("petit", 100), "petit");
    }

    #[test]
    fn truncate_at_sentence_multibyte_terminator_before_cut() {
        // Byte cut lands inside a multi-byte char region while a sentence
        // terminator sits before it: must not panic and must stop at the
        // terminator (byte-accurate floor + rfind). "Ä." = 3 bytes; the
        // remaining window is all multi-byte.
        let text = "Ä. Über Straße, über Straße, über Straße noch mehr.";
        let out = truncate_at_sentence(text, 12);
        assert!(out.len() <= 12 + 3, "floored cut + ellipsis: {out:?}");
        assert!(out.ends_with('…'));
        assert!(
            out.starts_with("Ä."),
            "terminator before the cut wins: {out:?}"
        );
    }

    // ── generate_snippet (TEST#3) ───────────────────────────────────────────

    #[test]
    fn generate_snippet_readability_path_small_html() {
        // Small HTML (≤200KB): Readability runs and the excerpt comes from
        // the HTML paragraph. `text` has only short lines, so if Readability
        // were skipped the fallback last-resort (first 200 chars of text) would
        // yield a different string.
        let html = "<!DOCTYPE html><html><head><title>T</title></head><body><article>".to_string()
            + "<p>The quick brown fox jumps over the lazy dog, and then it jumps over the lazy \
            dog once more, and then it keeps jumping over the lazy dog until the lazy dog finally \
            asks the quick brown fox to stop jumping over it, which the quick brown fox refuses \
            to do, because the quick brown fox is simply too quick and the lazy dog is simply too \
            lazy.</p>"
            + "</article></body></html>";
        assert!(html.len() <= 200_000);
        let text = "short line\nanother short line\nlast short line";
        let snip = generate_snippet(text, &html, "https://x/a");
        assert!(
            snip.contains("quick brown fox"),
            "expected the Readability excerpt, got: {snip}"
        );
        assert!(snip.ends_with('…'));
    }

    #[test]
    fn generate_snippet_fallback_large_html_first_long_line() {
        // HTML >200KB: Readability is skipped, so the first >50-char line of
        // the stripped text wins (not the short first line, not last-resort).
        let big_html = "x".repeat(200_001);
        let line1 = "This is a long first line that comfortably exceeds fifty characters.";
        let line2 = "Second long line that also exceeds fifty characters for sure.";
        let text = format!("short\n{line1}\n{line2}");
        let snip = generate_snippet(&text, &big_html, "https://x/a");
        assert!(
            snip.starts_with("This is a long first line"),
            "first >50-char line expected, got: {snip}"
        );
    }

    #[test]
    fn generate_snippet_skips_hatnote_lines() {
        // A long hatnote must be skipped in favour of the next real line.
        let hat = "Main article: Something else entirely, long enough to count as a line.";
        let body = "The real opening paragraph that is long enough to be picked as the snippet.";
        let text = format!("{hat}\n{body}");
        let snip = generate_snippet(&text, "", "https://x/a");
        assert!(
            snip.starts_with("The real opening paragraph"),
            "hatnote must be skipped, got: {snip}"
        );
        assert!(!snip.starts_with("Main article"));
    }

    #[test]
    fn generate_snippet_last_resort_short_lines() {
        // No line reaches 50 chars and no Readability excerpt → first 200
        // chars of the text.
        let text = ("ab cd ef \n").repeat(30); // every line short
        let snip = generate_snippet(&text, "", "https://x/a");
        assert_eq!(snip, text.chars().take(200).collect::<String>());
    }

    #[test]
    fn generate_snippet_empty_input() {
        assert_eq!(generate_snippet("", "", "https://x/a"), "");
    }

    #[test]
    fn parse_zim_date_table() {
        let d = NaiveDate::from_ymd_opt(2023, 12, 31).unwrap();
        for input in [
            "2023-12-31",          // ISO (most common)
            "  2023-12-31  ",      // trimmed
            "2023-12-31 10:20:30", // with a time
            "2023/12/31",          // slashes
            "31/12/2023",          // d/m/Y (common on ZIMs)
            "20231231",            // compact
            "2023-12-31T00:00:00", // ISO datetime with T
        ] {
            assert_eq!(parse_zim_date(input), Some(d), "input: {input}");
        }
        // Unparseable / empty → None (stored as NULL, not a raw-text bind).
        assert_eq!(parse_zim_date("garbage"), None);
        assert_eq!(parse_zim_date(""), None);
        assert_eq!(parse_zim_date("12/31/23"), None); // US-style not handled
    }

    #[test]
    fn extract_qid_skips_overflowing_numbers() {
        // Regression: a single Q-number that overflows i64 used to abort the
        // whole match (via `?`), discarding the valid Q-IDs on the page.
        let html = concat!(
            "<a href=\"https://www.wikidata.org/wiki/Q99999999999999999999999\">bad</a>",
            "<a href=\"https://www.wikidata.org/wiki/Q111\">a</a>",
            "<a href=\"https://www.wikidata.org/wiki/Q222\">b</a>",
            "<a href=\"https://www.wikidata.org/wiki/Q333\">c</a>",
        );
        // The overflowing one is skipped; the first valid Q-ID is returned.
        assert_eq!(extract_qid(html), Some(111));
    }

    #[test]
    fn extract_qid_prefers_identifiers_link() {
        // The article's own Q-ID (a `#identifiers` link) beats the first
        // incidental wikidata link.
        let html = concat!(
            "<a href=\"https://www.wikidata.org/wiki/Q111\">a</a>",
            "<a href=\"https://www.wikidata.org/wiki/Q555#identifiers\">own</a>",
        );
        assert_eq!(extract_qid(html), Some(555));
    }

    #[test]
    fn extract_qid_none_when_absent() {
        assert_eq!(extract_qid("no wikidata links here"), None);
    }

    #[test]
    fn extract_qid_windowed_just_inside_scan_window() {
        // A Q-ID near the top is found.
        let html = "<a href=\"https://www.wikidata.org/wiki/Q4242#identifiers\">own</a>";
        assert_eq!(extract_qid_windowed(html), Some(4242));

        // ...and one whose link sits near (but inside) the 512 KiB window edge,
        // with the page long enough that truncation actually happens.
        let pad = "x".repeat(QID_SCAN_BYTES - 64);
        let html = format!(
            "{pad}<a href=\"https://www.wikidata.org/wiki/Q7#identifiers\">own</a>{}",
            "z".repeat(200)
        );
        assert!(
            html.len() > QID_SCAN_BYTES,
            "page must exceed the window to be truncated"
        );
        assert_eq!(extract_qid_windowed(&html), Some(7));
    }

    #[test]
    fn extract_qid_windowed_beyond_scan_window_returns_none() {
        // A Q-ID placed beyond the 512 KiB scan window is not found (P2: we do
        // not scan the whole page). The unwindowed extractor still finds it,
        // proving the window is the cause of the `None`.
        let pad = "x".repeat(QID_SCAN_BYTES);
        let html =
            format!("{pad}<a href=\"https://www.wikidata.org/wiki/Q4242#identifiers\">own</a>");
        assert_eq!(extract_qid_windowed(&html), None);
        assert_eq!(extract_qid(&html), Some(4242));
    }

    #[test]
    fn escape_copy_text_table() {
        let cases = [
            ("hello", "hello"),
            ("", ""),
            ("back\\slash", "back\\\\slash"),
            ("line\nbreak", "line\\nbreak"),
            ("carriage\rreturn", "carriage\\rreturn"),
            ("tab\there", "tab\\there"),
            ("mixed\n\t\\end", "mixed\\n\\t\\\\end"),
            ("café résumé", "café résumé"),
            // NUL is a 3-digit octal escape (`\\000`): Postgres's COPY text
            // parser consumes 1-3 octal digits greedily, so the 1-digit
            // `\\0` it used to emit would swallow a following data byte
            // `0`-`7` (`A\\05` → `A` + 0x05) — silent corruption.
            ("nul\x00byte", "nul\\000byte"),
            ("A\x005", "A\\0005"),
            ("x\x00123", "x\\000123"),
            ("\x00\x00", "\\000\\000"),
            ("\x01\x02", "\\001\\002"),
            ("\x1f", "\\037"),
        ];
        for (input, expected) in cases {
            let mut out = String::new();
            escape_copy_text_into(&mut out, input);
            assert_eq!(out, expected, "input: {input:?}");
        }
    }

    /// A miniature of Postgres's COPY text parser, scoped to the escape
    /// classes `escape_copy_text_into` emits: named escapes (`\\n`, `\\r`,
    /// `\\t`, `\\\\`) and **greedy** 1-3 digit octal escapes (after `\\`,
    /// one-to-three consecutive `0`-`7` digits decode to one byte — the
    /// exact consumption rule that made the old 1-digit `\\0` corrupt
    /// `A\05` into `A` + 0x05).
    fn parse_copy_octal_roundtrip(escaped: &str) -> Option<String> {
        let bytes = escaped.as_bytes();
        let mut out: Vec<u8> = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                match bytes[i + 1] {
                    b'n' => out.push(b'\n'),
                    b'r' => out.push(b'\r'),
                    b't' => out.push(b'\t'),
                    b'\\' => out.push(b'\\'),
                    d if d.is_ascii_digit() && d <= b'7' => {
                        let mut val = 0u32;
                        let mut j = i + 1;
                        while j < bytes.len()
                            && j - i < 4
                            && bytes[j].is_ascii_digit()
                            && bytes[j] <= b'7'
                        {
                            val = (val << 3) + u32::from(bytes[j] - b'0');
                            j += 1;
                        }
                        out.push(val as u8);
                        i = j;
                        continue;
                    }
                    _ => out.push(b'\\'),
                }
                i += 2;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).ok()
    }

    /// Regression for the greedy-octal corruption: every control char must
    /// come back byte-identical after a greedy 1-3 digit octal parse, i.e.
    /// the emitted escape is always exactly 3 digits so the parser can never
    /// swallow the following data byte. The NUL-adjacent-to-octal-digit
    /// cases (`A\05`, `x\0123`) are the corrupting inputs.
    #[test]
    fn escape_copy_text_roundtrips_through_greedy_octal_parse() {
        let inputs = [
            "nul\x00byte",
            "A\x005",
            "x\x00123",
            "\x00",
            "\x007",
            "\x00\x00",
            "\x01\x02",
            "\x1f",
            "A\nB\tC\\D\\rE",
            "/wikipedia/A\x005.html",
        ];
        for input in inputs {
            let mut out = String::new();
            escape_copy_text_into(&mut out, input);
            assert_eq!(
                parse_copy_octal_roundtrip(&out).as_deref(),
                Some(input),
                "greedy octal round-trip failed for {input:?} (escaped: {out:?})"
            );
        }
    }

    // ── H3: mark_index_error per-ZIM isolation (DB-gated) ───────────────────

    /// H3: `mark_index_error` must mark only the failed ZIM's row
    /// (`index_status` → `error`, `updated_at` bumped) and leave every other
    /// ZIM row untouched — one corrupt archive must not dirty the rest of the
    /// library. DB-gated via `crate::testing::test_pool` (counted skip,
    /// `ZIMSERVICE_REQUIRE_DB` hard-fail).
    #[tokio::test]
    async fn db_mark_index_error_only_touches_that_zim_row() {
        // DB gate (src/testing.rs): counted skip, strict-mode hard-fail.
        let Some((pool, _db_gate)) = crate::testing::test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        // Two ZIM rows in distinct states (a corrupt/in-flight one and a
        // healthy bystander) so a leaky UPDATE cannot be masked by a row
        // that happens to look unchanged. Idempotent clean slate first so a
        // rerun (or a crashed prior run) cannot collide on `name`.
        const A: &str = "h3_corrupt_zim";
        const B: &str = "h3_bystander_zim";
        {
            let mut conn = pool.acquire().await.expect("connection");
            for name in [A, B] {
                crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
                    q.bind(name)
                })
                .await
                .unwrap();
            }
            crate::db::raw::execute(
                &mut *conn,
                "INSERT INTO zims (name, display_title, file_path, file_size, \
                 file_mtime, index_status, indexed_entries, article_count)
                 VALUES ($1, $1, $1, 2048, now(), 'indexing', 1, 1)",
                |q| q.bind(A),
            )
            .await
            .unwrap();
            crate::db::raw::execute(
                &mut *conn,
                "INSERT INTO zims (name, display_title, file_path, file_size, \
                 file_mtime, index_status, indexed_entries, article_count)
                 VALUES ($1, $1, $1, 2048, now(), 'ready', 5, 5)",
                |q| q.bind(B),
            )
            .await
            .unwrap();
        }

        // The columns the assertions read back (a raw fetch of exactly those).
        #[derive(Debug, PartialEq)]
        struct ZimRow {
            name: String,
            index_status: String,
            index_progress: f32,
            indexed_entries: i64,
            indexed_at: Option<chrono::DateTime<chrono::Utc>>,
            updated_at: chrono::DateTime<chrono::Utc>,
            index_error: Option<String>,
        }
        async fn fetch_row(pool: &crate::db::pool::Pool, name: &str) -> ZimRow {
            let (
                name,
                index_status,
                index_progress,
                indexed_entries,
                indexed_at,
                updated_at,
                index_error,
            ) = crate::db::raw::fetch_optional(
                pool,
                "SELECT name, index_status, index_progress, indexed_entries, indexed_at, \
                     updated_at, index_error FROM zims WHERE name = $1",
                |q| q.bind(name),
            )
            .await
            .expect("select zims row")
            .expect("row must exist");
            ZimRow {
                name,
                index_status,
                index_progress,
                indexed_entries,
                indexed_at,
                updated_at,
                index_error,
            }
        }
        let before_a = fetch_row(&pool, A).await;
        let before_b = fetch_row(&pool, B).await;

        // The corrupt ZIM's failure is recorded against its own name only.
        let meta = crate::zim::ZimMeta::stub(A.to_string(), format!("/nonexistent/{A}.zim"), 2048);
        mark_index_error(&pool, &meta, "zim open failed: bad magic").await;

        let after_a = fetch_row(&pool, A).await;
        let after_b = fetch_row(&pool, B).await;

        // The corrupt ZIM's row is marked: status flipped to `error`, the
        // timestamp bumped (>=: Postgres `now()` may land on the same
        // microsecond), and no other column touched.
        assert_eq!(
            after_a.index_status, "error",
            "corrupt ZIM must be marked error"
        );
        assert!(
            after_a.updated_at >= before_a.updated_at,
            "updated_at must not move backwards on the marked row"
        );
        assert_eq!(after_a.name, before_a.name);
        assert_eq!(after_a.index_progress, before_a.index_progress);
        assert_eq!(after_a.indexed_entries, before_a.indexed_entries);
        assert_eq!(after_a.indexed_at, before_a.indexed_at);
        // 019: the failure reason is persisted with the flip (the UI reads
        // it from /list).
        assert_eq!(
            after_a.index_error.as_deref(),
            Some("zim open failed: bad magic"),
            "index_error must carry the reason on the marked row"
        );

        // ...and the other ZIM's row is completely untouched (no cross-ZIM
        // leak: the UPDATE is scoped by `name`, not a blanket status sweep).
        assert_eq!(after_b, before_b, "bystander ZIM row must be untouched");

        // Cleanup (best-effort; the clean-slate DELETE above handles reruns).
        let mut conn = pool.acquire().await.expect("connection");
        for name in [A, B] {
            let _ = crate::db::raw::execute(&mut *conn, "DELETE FROM zims WHERE name = $1", |q| {
                q.bind(name)
            })
            .await;
        }
    }

    // H3 (2026-09 review): the strip-input cap must be char-boundary safe
    // and must pass short documents through untouched.
    #[test]
    fn strip_head_is_char_boundary_safe() {
        assert_eq!(strip_head("abc"), "abc");
        // 3-byte chars (€) after a 3-byte prefix: boundaries sit at offsets
        // ≡ 0 (mod 3); STRIP_HEAD_BYTES is ≡ 1 (mod 3), so the cap position
        // itself is NOT a boundary and the back-off loop must run.
        let html = format!("<p>{}</p>", "€".repeat(90_000));
        assert!(html.len() > STRIP_HEAD_BYTES);
        let head = strip_head(&html);
        assert!(html.starts_with(head));
        assert!(
            head.len() < STRIP_HEAD_BYTES && STRIP_HEAD_BYTES - head.len() <= 3,
            "back-off must stop at the nearest earlier boundary, got {}",
            head.len()
        );
        // A doc exactly at the cap passes through whole.
        let at_cap = "a".repeat(STRIP_HEAD_BYTES);
        assert_eq!(strip_head(&at_cap), at_cap.as_str());
    }

    // H3 (2026-09 review): capping the strip input must be output-equivalent
    // for the consumed head span (PREVIEW_CHARS), while dropping the tail.
    #[test]
    fn strip_head_cap_is_output_equivalent_for_consumed_prefix() {
        let mut html = String::new();
        html.push_str("<html><body>");
        for i in 0..30 {
            html.push_str(&format!("<p>Head paragraph {i} with some words.</p>"));
        }
        html.push_str(&format!("<p>{}</p>", "f".repeat(400 * 1024)));
        html.push_str("<p>Tail paragraph TAILMARKER.</p></body></html>");
        assert!(html.len() > STRIP_HEAD_BYTES);
        // The tail marker sits beyond the cap by construction.
        assert!(html.find("TAILMARKER").unwrap() > STRIP_HEAD_BYTES);

        let opts = deformat::html::StripOptions::wikipedia();
        let full = deformat::html::strip_to_text_with_options(&html, &opts);
        let capped = deformat::html::strip_to_text_with_options(strip_head(&html), &opts);

        // The consumed head span (the preview length) is byte-identical.
        let n = PREVIEW_CHARS
            .min(full.chars().count())
            .min(capped.chars().count());
        let full_head: String = full.chars().take(n).collect();
        let capped_head: String = capped.chars().take(n).collect();
        assert_eq!(
            full_head, capped_head,
            "consumed head prefix must be identical"
        );
        // The tail is dropped by the cap but present in the full strip.
        assert!(!capped.contains("TAILMARKER"));
        assert!(full.contains("TAILMARKER"));
    }

    // ── TESTS-M1 × SEC M3b: malformed-archive guard at the indexing open ──

    /// The indexing pipeline's parse choke point (`open_zim_blocking` →
    /// `zim::Zim::new`) must reject malformed archives with a clean
    /// `Error::Zim` and never panic. The bulk `index_zims` pass relies on
    /// per-ZIM failure isolation ("one corrupt archive must not abort the
    /// rest of the batch"), which only holds if the parse itself cannot
    /// panic or misreport success.
    #[test]
    fn open_zim_blocking_rejects_malformed_archives_without_panic() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = std::fs::read("tests/fixtures/tiny.zim").unwrap();

        let mut bad_magic = b"XXXX".to_vec();
        bad_magic.extend(std::iter::repeat_n(0u8, 1024));
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("zero-byte", Vec::new()),
            ("bad-magic", bad_magic),
            ("truncated-10", bytes[..10].to_vec()),
            ("truncated-half", bytes[..bytes.len() / 2].to_vec()),
        ];
        for (label, data) in cases {
            let path = dir.path().join(format!("{label}.zim"));
            std::fs::write(&path, &data).unwrap();
            let res = open_zim_blocking(path, "Title".into(), "en".into());
            assert!(res.is_err(), "{label}: malformed archive must not open");
            let err = res.err().unwrap();
            assert!(
                matches!(err, Error::Zim(_)),
                "{label}: expected Error::Zim, got: {err}"
            );
        }
    }

    /// The skip-if-unchanged gate must survive a transient stat failure:
    /// "ready + stat blip" keeps the current index (Ok), never re-running
    /// the pipeline as if the file were size 0 (the old `unwrap_or(0)` did
    /// exactly that — a one-tick ENOENT re-indexed a healthy multi-GB ZIM
    /// and re-wrote its DB rows).
    #[tokio::test]
    async fn run_index_ready_gate_survives_transient_stat_failure() {
        let dir = tempfile::tempdir().unwrap();
        let zims = std::sync::Arc::new(crate::zim::ZimManager::new(
            dir.path().to_path_buf(),
            crate::testing::dead_pool(),
        ));
        let pool = zims.db.clone();

        // Seed: a reconciled "gate" entry flipped to ready (100 bytes).
        let path = dir.path().join("gate.zim");
        std::fs::write(&path, vec![b'Z'; 100]).unwrap();
        zims.reconcile(&crate::zim::discovery::scan_snapshot_blocking(dir.path()).unwrap());
        zims.cache
            .write()
            .unwrap()
            .get_mut("gate")
            .unwrap()
            .index_status = "ready".into();
        let meta = zims.get("gate").unwrap();

        // 1) ready + unchanged file: the gate skips (Ok, no DB writes — the
        // dead pool would otherwise fail any query).
        run_index(&zims, &pool, &meta, &None).await.unwrap();

        // 2) ready + transient stat failure (the file vanishes): keep the
        // current index (Ok) — the regression the gate fix addresses.
        std::fs::remove_file(&path).unwrap();
        run_index(&zims, &pool, &meta, &None)
            .await
            .expect("a stat blip must not re-index a ready ZIM");

        // 3) ready + REAL size change still proceeds: garbage bytes fail the
        // open with Error::Zim (the gate must not over-skip).
        std::fs::write(&path, vec![b'X'; 300]).unwrap();
        let err = run_index(&zims, &pool, &meta, &None)
            .await
            .expect_err("a real size change must re-index");
        assert!(matches!(err, Error::Zim(_)), "got: {err}");
    }

    // ── R2 (2026-09 review): checkpoint content-key resume gate ────────────

    fn cp_fixture(file_mtime: u64, total_entries: u64, content_key: &str) -> Checkpoint {
        Checkpoint {
            file_mtime,
            total_entries,
            completed: 123,
            started_at: std::time::SystemTime::now(),
            index_started_at: "2026-09-01 00:00:00".into(),
            content_key: content_key.into(),
        }
    }

    #[test]
    fn checkpoint_resumable_matching_identity_resumes() {
        // mtime + entry count + first-entry key all agree (key non-empty)
        // → resume from the checkpoint's progress.
        assert!(checkpoint_resumable(
            &cp_fixture(100, 10, "A/Article:512"),
            100,
            10,
            "A/Article:512"
        ));
    }

    #[test]
    fn checkpoint_resumable_identity_mismatch_does_not_resume() {
        // mtime changed → fresh.
        assert!(!checkpoint_resumable(
            &cp_fixture(101, 10, "A/Article:512"),
            100,
            10,
            "A/Article:512"
        ));
        // Entry count changed → fresh.
        assert!(!checkpoint_resumable(
            &cp_fixture(100, 11, "A/Article:512"),
            100,
            10,
            "A/Article:512"
        ));
        // THE R2 case: same mtime AND same entry count, but the file was
        // swapped (different first-entry url) → must NOT resume (a resumed
        // run would be a silent mixed corpus).
        assert!(!checkpoint_resumable(
            &cp_fixture(100, 10, "A/Other:999"),
            100,
            10,
            "A/Article:512"
        ));
        // Same first-entry url, different content size (edited in place
        // with the same mtime and count) → must NOT resume.
        assert!(!checkpoint_resumable(
            &cp_fixture(100, 10, "A/Article:999"),
            100,
            10,
            "A/Article:512"
        ));
    }

    #[test]
    fn checkpoint_resumable_empty_key_never_resumes() {
        // Legacy checkpoint (field absent → serde default "") never
        // resumes, even when mtime + count match.
        assert!(!checkpoint_resumable(
            &cp_fixture(100, 10, ""),
            100,
            10,
            "A/Article:512"
        ));
        // Both keys empty (first entry unreadable on both runs): still no
        // resume — a key we cannot verify is not trusted (conservative
        // re-index; no data loss).
        assert!(!checkpoint_resumable(&cp_fixture(100, 10, ""), 100, 10, ""));
    }

    #[test]
    fn checkpoint_legacy_json_without_content_key_deserializes_empty() {
        // Pre-R2 checkpoint JSON (no `content_key` field): the field must
        // deserialize to "" (`#[serde(default)]`) so the gate rejects the
        // checkpoint and re-indexes fresh (no data loss, no panic).
        let json = r#"{"file_mtime":100,"total_entries":10,"completed":3,
                       "started_at":[1000,0],"index_started_at":"2026-09-01 00:00:00"}"#;
        let cp: Checkpoint = serde_json::from_str(json).expect("legacy checkpoint deserializes");
        assert_eq!(cp.content_key, "");
        assert!(!checkpoint_resumable(&cp, 100, 10, "A/Article:512"));
        // Round-trip: a modern checkpoint serializes the key and reads it
        // back unchanged.
        let modern = cp_fixture(100, 10, "A/Article:512");
        let s = serde_json::to_string(&modern).expect("serialize");
        assert!(s.contains("content_key"));
        let back: Checkpoint = serde_json::from_str(&s).expect("deserialize");
        assert_eq!(back.content_key, "A/Article:512");
    }

    #[test]
    fn first_entry_content_key_fixture_shape_is_url_colon_size() {
        // The tiny.zim fixture's first article-namespace entry is readable:
        // the key is "url:size" with a non-empty url and a numeric size,
        // and is stable across reopens of the same file (the identity the
        // resume gate compares across runs).
        let path = std::path::Path::new("tests/fixtures/tiny.zim");
        let archive = zim::Zim::new(path).expect("fixture opens");
        let (_, range) = find_article_namespace(&archive).expect("article namespace present");
        let k1 = first_entry_content_key(&archive, range.start);
        assert!(!k1.is_empty(), "fixture first entry must be readable");
        let (url, size) = k1.rsplit_once(':').expect("key is url:size");
        assert!(!url.is_empty(), "the url part must be present");
        assert!(
            size.parse::<u64>().is_ok(),
            "the size part must be numeric: {k1:?}"
        );
        // Stable across a reopen of the same file.
        drop(archive);
        let archive2 = zim::Zim::new(path).expect("fixture opens (reopen)");
        let (_, range2) = find_article_namespace(&archive2).expect("article namespace present");
        assert_eq!(first_entry_content_key(&archive2, range2.start), k1);
    }

    // ── Perf M1: cluster-traversal extraction vs the entry-order reference ─
    //
    // `extract_reference` below is the OLD entry-order `extract_entry` kept
    // verbatim — pipeline duplicated on purpose, so these tests pin the
    // OLD output rather than the refactored helpers' current behavior (the
    // equivalence proof is only meaningful against a frozen reference).
    // The fixture builder (`zimfx`) is ported from
    // tmp/perf-m1/perfbench/src/zimwriter.rs — the scratch writer
    // tmp/perf-m1/REPORT.md `verify`s against this same reader stack — and
    // extended with the edge-case knobs: tunable cluster size (one-article
    // clusters or one shared cluster), non-text entries, dangling
    // (cluster, blob) targets, and redirects that target other redirects
    // (chains, cycles).

    /// The old entry-order extraction, verbatim (was the production
    /// `extract_entry`): per-entry `entry_content` (fresh cluster
    /// decompression per call), same gates, same caps, same pipeline.
    fn extract_reference(
        archive: &zim::Zim,
        idx: u32,
        language: &str,
        is_wikipedia: bool,
    ) -> Option<super::ArticleRow> {
        let entry = archive.get_by_url_index(idx).ok()?;
        let original_path = entry.url.clone();
        let entry_title = entry.title.clone();
        let is_html = matches!(
            &entry.mime_type,
            zim::MimeType::Type(s) if s == "text/html" || s.starts_with("text/")
        );
        if !is_html {
            return None;
        }
        let resolved = match archive.resolve(entry) {
            Ok(e) => e,
            Err(_) => return None,
        };
        let title = if entry_title.is_empty() {
            super::derive_title_from_path(&original_path)
        } else {
            entry_title
        };
        let content = match archive.entry_content(&resolved) {
            Ok(Some(c)) => c,
            Ok(None) => return None,
            Err(_) => return None,
        };
        let html_bytes = match content
            .with(|b: &[u8]| b.get(..super::MAX_ENTRY_SCAN_BYTES).unwrap_or(b).to_vec())
        {
            Ok(b) => b,
            Err(_) => return None,
        };
        if html_bytes.is_empty() {
            return None;
        }
        let html_str = String::from_utf8_lossy(&html_bytes);
        let strip_input = strip_head(&html_str);
        let text = deformat::html::strip_to_text_with_options(
            strip_input,
            &deformat::html::StripOptions::wikipedia(),
        );
        if text.trim().is_empty() {
            return None;
        }
        let text = if text.len() > super::MAX_TEXT_CHARS {
            text.chars().take(super::MAX_TEXT_CHARS).collect()
        } else {
            text
        };
        let text = super::collapse_newlines(&text);
        let snippet = generate_snippet(&text, &html_str, &original_path);
        let content_preview: String = text.chars().take(PREVIEW_CHARS).collect();
        let qid = if is_wikipedia {
            extract_qid_windowed(&html_str)
        } else {
            None
        };
        Some(super::ArticleRow {
            path: original_path,
            title,
            content_preview: Some(content_preview),
            snippet,
            language: language.to_string(),
            qid,
        })
    }

    /// The old `index_body` step-4 map, verbatim: rayon per-entry extraction
    /// over the chunk's range, url-ordered collect. `range` is relative to
    /// the namespace start (as in production), so the global url index is
    /// `start_global + i`.
    fn extract_reference_range(
        archive: &zim::Zim,
        start_global: u32,
        range: std::ops::Range<u64>,
        language: &str,
        is_wikipedia: bool,
    ) -> Vec<Option<super::ArticleRow>> {
        (range.start..range.end)
            .into_par_iter()
            .map(|i| {
                extract_reference(
                    archive,
                    (start_global as u64 + i) as u32,
                    language,
                    is_wikipedia,
                )
            })
            .collect()
    }

    /// Full-column row equality (the COPY consumes exactly these fields).
    fn row_eq(a: &Option<super::ArticleRow>, b: &Option<super::ArticleRow>) -> bool {
        match (a, b) {
            (None, None) => true,
            (Some(x), Some(y)) => {
                x.path == y.path
                    && x.title == y.title
                    && x.content_preview == y.content_preview
                    && x.snippet == y.snippet
                    && x.language == y.language
                    && x.qid == y.qid
            }
            _ => false,
        }
    }

    /// The load-bearing assertion: run the production clustered path and
    /// the entry-order reference chunk-by-chunk over the namespace (as
    /// `index_body` does) and require EXACT equality — same length, same
    /// url order, same `None` positions, all columns equal — at both
    /// `is_wikipedia` settings. Returns the valid-row count.
    fn assert_clustered_equals_reference(
        archive: &zim::Zim,
        ns_start: u32,
        total: u64,
        chunk: u64,
    ) -> usize {
        let mut valid = 0usize;
        let mut completed = 0u64;
        while completed < total {
            let range = completed..(completed + chunk).min(total);
            let new_rows = extract_chunk_clustered(archive, ns_start, range.clone(), "en", false);
            let old_rows = extract_reference_range(archive, ns_start, range.clone(), "en", false);
            assert_eq!(
                new_rows.len(),
                old_rows.len(),
                "chunk {range:?}: row-count mismatch"
            );
            for (i, (n, o)) in new_rows.iter().zip(old_rows.iter()).enumerate() {
                assert!(
                    row_eq(n, o),
                    "chunk {range:?} ordinal {i}: new={n:?} vs old={o:?}"
                );
            }
            let wiki_new = extract_chunk_clustered(archive, ns_start, range.clone(), "en", true);
            let wiki_old = extract_reference_range(archive, ns_start, range.clone(), "en", true);
            for (i, (n, o)) in wiki_new.iter().zip(wiki_old.iter()).enumerate() {
                assert!(
                    row_eq(n, o),
                    "chunk {range:?} ordinal {i} (wiki=true): new={n:?} vs old={o:?}"
                );
            }
            valid += new_rows.iter().filter(|r| r.is_some()).count();
            completed = range.end;
        }
        valid
    }

    /// Corpus10k-shaped article html (the perfbench fixture shape: the
    /// `zimservice::testing::trgm_corpus` word grid, a Q-ID link, ~1.4 KiB).
    fn corpus_html(i: usize) -> String {
        use crate::testing::trgm_corpus::WORDS;
        let w = |k: usize| WORDS[k % 40];
        let title = corpus_title(i);
        let mut paras = String::new();
        for p in 0..8usize {
            paras.push_str(&format!(
                "<p>{w1} {w2} {w3} entry {i} body text. The {w2} beside the {w3} repeats for \
                 full-text matching and ranking, as the {w1} through the {w3} illustrates the \
                 shape of a deterministic corpus article.</p>",
                w1 = w(i + p),
                w2 = w(i / 40 + p),
                w3 = w(i / 1600 + p * 7),
            ));
        }
        format!(
            "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>{title}</title>\n\
             <link rel=\"alternate\" href=\"https://www.wikidata.org/wiki/Q{}#identifiers\" />\n\
             </head><body><article><h1>{title}</h1>\n{paras}\n</article></body></html>",
            1_000_000 + i
        )
    }

    fn corpus_title(i: usize) -> String {
        use crate::testing::trgm_corpus::WORDS;
        format!(
            "{} {} {} entry {i}",
            WORDS[i % 40],
            WORDS[(i / 40) % 40],
            WORDS[(i / 1600) % 40]
        )
    }

    /// The fixture corpus the REPORT used: `n` articles (every 31st with an
    /// empty dirent title → path-derived), 5% redirects (i%20==0), the six
    /// metadata entries. Returns (articles, redirects) in perfbench
    /// `build_corpus` shape.
    fn corpus10k_build(n: usize) -> (Vec<zimfx::Art>, Vec<(String, String, usize)>) {
        let mut articles = Vec::with_capacity(n);
        let mut redirects = Vec::new();
        for i in 0..n {
            let title = if i % 31 == 7 {
                String::new()
            } else {
                corpus_title(i)
            };
            articles.push(zimfx::Art {
                url: format!("A/bench_{i:05}"),
                title,
                html: corpus_html(i).into_bytes(),
                target_override: None,
            });
            if i % 20 == 0 {
                redirects.push((format!("A/redir_{i:05}"), format!("Redirect {i}"), i));
            }
        }
        (articles, redirects)
    }

    fn corpus_metadata() -> Vec<(String, String)> {
        vec![
            ("Creator".into(), "zimfx scratch".into()),
            ("Date".into(), "2026-01-01".into()),
            ("Description".into(), "Perf M1 fixture archive".into()),
            ("Language".into(), "en".into()),
            ("Publisher".into(), "none".into()),
            ("Title".into(), "zimfx fixture".into()),
        ]
    }

    /// Build a fixture archive and open it through the repo's reader stack.
    fn write_and_open(spec: zimfx::Spec, name: &str) -> (tempfile::TempDir, zim::Zim) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(name);
        zimfx::write_archive(&path, spec).expect("write fixture archive");
        let archive = zim::Zim::new(&path).expect("fixture opens through the repo reader");
        (dir, archive)
    }

    /// The 10k fixture, end to end: the writer round-trips through the
    /// repo's reader (counts, metadata, byte-identical blobs) and the
    /// clustered path equals the entry-order reference row-for-row at
    /// production chunking (10k), covering multi-chunk spans and clusters
    /// that straddle a chunk boundary. wiki=true drives the Q-ID column.
    #[test]
    fn clustered_equals_reference_corpus10k() {
        let (articles, redirects) = corpus10k_build(10_000);
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles,
                redirects,
                non_html: Vec::new(),
                metadata: corpus_metadata(),
                cluster_target: zimfx::CLUSTER_TARGET,
            },
            "corpus10k.zim",
        );

        // Writer sanity (perfbench `verify` port): namespace shape and
        // byte-identical content through the repo reader.
        let (ns, range) = find_article_namespace(&archive).expect("article namespace");
        assert_eq!(
            ns,
            zim::Namespace::UserContent,
            "writer emits the C namespace"
        );
        let total = (range.end - range.start) as u64;
        assert_eq!(total, 10_000 + 500, "articles + 5% redirects");
        for &i in &[0usize, 4_999, 9_999] {
            let e = archive
                .get_by_url_index(range.start + i as u32)
                .expect("dirent");
            assert_eq!(e.url, format!("A/bench_{i:05}"));
            let resolved = archive.resolve(e).expect("resolve");
            let bytes = archive
                .entry_content(&resolved)
                .expect("content")
                .expect("has content")
                .with(|b: &[u8]| b.to_vec())
                .expect("read");
            assert_eq!(
                bytes,
                corpus_html(i).into_bytes(),
                "entry {i} byte-identical"
            );
        }
        assert!(
            archive.metadata("Title").unwrap().is_some(),
            "metadata readable"
        );
        assert!(
            !first_entry_content_key(&archive, range.start).is_empty(),
            "the resume gate's first-entry key must be readable"
        );

        let valid = assert_clustered_equals_reference(&archive, range.start, total, 10_000);
        assert_eq!(
            valid, 10_000,
            "gate-skipped redirects leave exactly the 10k articles"
        );
    }

    /// Zero articles: a namespace of nothing but redirects (Redirect
    /// MimeType → gate-skipped before resolve in both paths) — 0 rows,
    /// every ordinal None, both paths.
    #[test]
    fn clustered_equals_reference_zero_articles() {
        // A namespace of nothing but redirects: one 40-long redirect chain
        // (Redirect MimeType dirents — the gate skips them before resolve
        // in BOTH paths; zim-0.5 parses redirection from the mime id, so a
        // gated-in entry never sees a Redirect target). Zero rows, every
        // ordinal None, both paths.
        let redirects: Vec<(String, String, usize)> = (0..40)
            .map(|j| (format!("A/redir_{j:05}"), format!("R{j}"), (j + 1) % 40))
            .collect();
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles: Vec::new(),
                redirects,
                non_html: Vec::new(),
                metadata: corpus_metadata(),
                cluster_target: zimfx::CLUSTER_TARGET,
            },
            "zero.zim",
        );
        let (_ns, range) = find_article_namespace(&archive).expect("article namespace");
        let total = (range.end - range.start) as u64;
        assert_eq!(total, 40);
        let valid = assert_clustered_equals_reference(&archive, range.start, total, 7);
        assert_eq!(valid, 0, "redirects-only namespace yields zero rows");
    }

    /// One article, one cluster: the degenerate chunk.
    #[test]
    fn clustered_equals_reference_single_article() {
        let (articles, _) = corpus10k_build(1);
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles,
                redirects: Vec::new(),
                non_html: Vec::new(),
                metadata: corpus_metadata(),
                cluster_target: zimfx::CLUSTER_TARGET,
            },
            "single.zim",
        );
        let (_ns, range) = find_article_namespace(&archive).expect("article namespace");
        let valid = assert_clustered_equals_reference(&archive, range.start, 1, 10_000);
        assert_eq!(valid, 1);
    }

    /// A cluster per article (cluster_target = 1 byte forces a split after
    /// every blob): the shared-decompression grouping degenerates to
    /// one-entry groups, and the walk crosses many cluster borders.
    #[test]
    fn clustered_equals_reference_cluster_per_article() {
        let (articles, redirects) = corpus10k_build(60);
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles,
                redirects,
                non_html: Vec::new(),
                metadata: Vec::new(),
                cluster_target: 1,
            },
            "perarticle.zim",
        );
        let (_ns, range) = find_article_namespace(&archive).expect("article namespace");
        let total = (range.end - range.start) as u64;
        assert_eq!(
            archive.header.cluster_count, 60,
            "builder must emit exactly one cluster per article blob"
        );
        let valid = assert_clustered_equals_reference(&archive, range.start, total, 7);
        assert_eq!(valid, 60);
    }

    /// The decompression-shared path: every article in ONE cluster (the
    /// cluster is read once for all 200 rows — 200× amortization — while
    /// the reference decompresses it 200 times).
    #[test]
    fn clustered_equals_reference_shared_cluster() {
        let (articles, _) = corpus10k_build(200);
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles,
                redirects: Vec::new(),
                non_html: Vec::new(),
                metadata: Vec::new(),
                cluster_target: 64 * 1024 * 1024,
            },
            "shared.zim",
        );
        let (_ns, range) = find_article_namespace(&archive).expect("article namespace");
        assert_eq!(archive.header.cluster_count, 1, "all blobs in one cluster");
        let valid = assert_clustered_equals_reference(&archive, range.start, 200, 64);
        assert_eq!(valid, 200);
    }

    /// The kinds the POC skipped, in one archive — old and new must agree
    /// on every one: an image entry (mime gate), a text/plain entry
    /// (indexed by the text/* coverage rule), an empty-title article
    /// (path-derived title), an empty-content article and a
    /// whitespace-only article (the empty checks), a dangling CLUSTER
    /// target (out-of-range cluster: fetch fails in the group read, like
    /// the old `entry_content` error), a dangling BLOB target (out-of-
    /// range blob inside a valid cluster: `get_blob` fails on both paths),
    /// a redirect chain (r0 → r1 → article) and a redirect cycle
    /// (c0 → c1 → c0) — Redirect-MimeType dirents, gate-skipped before
    /// resolve in both paths (zim-0.5 parses redirection from the mime id,
    /// so a gated-in entry never sees a Redirect target — the resolve in
    /// `plan_entry` stays the same no-op it was in the old code).
    #[test]
    fn clustered_equals_reference_skipped_entry_kinds() {
        let (mut articles, _) = corpus10k_build(4);
        debug_assert_eq!(articles.len(), 4);
        // [4] empty title (path-derived), [5] empty content, [6]
        // whitespace-only, [7]/[8]: the dangling targets.
        articles.push(zimfx::Art {
            url: "A/empty_title".into(),
            title: String::new(),
            html: corpus_html(100).into_bytes(),
            target_override: None,
        });
        articles.push(zimfx::Art {
            url: "A/empty_content".into(),
            title: "Empty".into(),
            html: Vec::new(),
            target_override: None,
        });
        articles.push(zimfx::Art {
            url: "A/whitespace".into(),
            title: "Blank".into(),
            html: b"   <p></p>  \n\t ".to_vec(),
            target_override: None,
        });
        articles.push(zimfx::Art {
            url: "A/dangling_cluster".into(),
            title: "Gone cluster".into(),
            html: Vec::new(),
            // Past the last cluster index (MAX u32 is out of range for
            // sure): the group read fails, as the old entry_content did.
            target_override: Some((u32::MAX, 0)),
        });
        articles.push(zimfx::Art {
            url: "A/dangling_blob".into(),
            title: "Gone blob".into(),
            html: Vec::new(),
            // Valid cluster (0), blob index past the blob list: get_blob
            // fails on both paths.
            target_override: Some((0, u32::MAX)),
        });
        // Kind ordinals: articles [0,9), redirects [9,13) (r0=9, r1=10,
        // c0=11, c1=12), non-html [13,15). r0 → r1 → article 0 is a chain;
        // c0 → c1 → c0 is a cycle — Redirect-Mime dirents, gate-skipped
        // before resolve in both paths.
        let redirects = vec![
            ("A/r0".into(), "R0".into(), 10usize),
            ("A/r1".into(), "R1".into(), 0usize),
            ("A/c0".into(), "C0".into(), 12usize),
            ("A/c1".into(), "C1".into(), 11usize),
        ];
        let non_html = vec![
            (
                "A/image.png".into(),
                "Pic".into(),
                vec![0x89u8, b'P', b'N', b'G', 1, 2, 3],
                2u16, // image/png — gate-skipped
            ),
            (
                "A/plain.txt".into(),
                "Plain".into(),
                b"<p>plain text body, indexed by the text/* rule</p>".to_vec(),
                1u16, // text/plain — indexed by the text/* gate arm
            ),
        ];
        let (_dir, archive) = write_and_open(
            zimfx::Spec {
                articles,
                redirects,
                non_html,
                metadata: corpus_metadata(),
                cluster_target: 4096,
            },
            "kinds.zim",
        );
        let (_ns, range) = find_article_namespace(&archive).expect("article namespace");
        let total = (range.end - range.start) as u64;
        assert_eq!(total, 9 + 4 + 2, "9 articles + 4 redirects + 2 non-html");
        let valid = assert_clustered_equals_reference(&archive, range.start, total, 3);
        // 4 corpus + empty-title + text/plain body = 6; empty/whitespace/
        // dangling × 2/image drop out (the exact split matters less than
        // the per-ordinal old==new asserted inside).
        assert_eq!(valid, 6, "kinds matrix valid-row count");
    }

    /// Perf M1 re-measure on this box (production code, not the seam):
    /// 100k-entry zstd-cluster fixture, production 10k chunking, old
    /// entry-order vs clustered — interleaved warm reps (the REPORT's
    /// cold-start artifact), min-of-2. `#[ignore]`d: needs `--release`
    /// (the debug pipeline is ~10× slower than the measured regime).
    /// Run: cargo test --lib --release -- --ignored perf_m1_timed
    #[test]
    #[ignore = "Perf M1 timing battery: build + measure a 100k archive under --release"]
    fn perf_m1_timed_100k_old_vs_new() {
        let (articles, redirects) = corpus10k_build(100_000);
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("corpus100000.zim");
        zimfx::write_archive(
            &path,
            zimfx::Spec {
                articles,
                redirects,
                non_html: Vec::new(),
                metadata: corpus_metadata(),
                cluster_target: zimfx::CLUSTER_TARGET,
            },
        )
        .expect("write 100k fixture");
        let archive = zim::Zim::new(&path).expect("open");
        let (_ns, range) = find_article_namespace(&archive).expect("namespace");
        let total = (range.end - range.start) as u64;
        const CHUNK: u64 = 10_000;

        let old_pass = || -> usize {
            let mut valid = 0;
            let mut done = 0u64;
            while done < total {
                let r = done..(done + CHUNK).min(total);
                valid += extract_reference_range(&archive, range.start, r, "en", false)
                    .iter()
                    .filter(|x| x.is_some())
                    .count();
                done += CHUNK;
            }
            valid
        };
        let new_pass = || -> usize {
            let mut valid = 0;
            let mut done = 0u64;
            while done < total {
                let r = done..(done + CHUNK).min(total);
                valid += extract_chunk_clustered(&archive, range.start, r, "en", false)
                    .iter()
                    .filter(|x| x.is_some())
                    .count();
                done += CHUNK;
            }
            valid
        };

        let (mut old_best, mut new_best) = (f64::MAX, f64::MAX);
        for rep in 0..2 {
            let t = std::time::Instant::now();
            let ov = old_pass();
            let os = t.elapsed().as_secs_f64();
            let t = std::time::Instant::now();
            let nv = new_pass();
            let ns = t.elapsed().as_secs_f64();
            assert_eq!(ov, nv, "rep {rep}: old and new must emit the same rows");
            old_best = old_best.min(os);
            new_best = new_best.min(ns);
            println!(
                "PERFM1-100k rep={rep} old_s={os:.3} new_s={ns:.3} valid={ov} threads={}",
                rayon::current_num_threads()
            );
        }
        println!(
            "PERFM1-100k BEST old_s={old_best:.3} new_s={new_best:.3} speedup={:.1}x (entries={total})",
            old_best / new_best
        );
        assert!(
            old_best / new_best >= 5.0,
            "cluster traversal must deliver >=5x (old {old_best:.3}s vs new {new_best:.3}s)"
        );
    }

    // ── zimfx: the fixture writer (perfbench zimwriter port + extensions) ──

    mod zimfx {
        // Minimal libzim-v2 (format 6.1) writer with zstd clusters — ported
        // from tmp/perf-m1/perfbench/src/zimwriter.rs, the scratch writer
        // tmp/perf-m1/REPORT.md validates against the repo's own reader
        // stack (url-index → dirent → resolve → blob bytes == generator
        // bytes, all metadata listings). Extensions for the edge matrix:
        // tunable cluster target, non-text entries (mime id 2), dangling
        // (cluster, blob) dirent targets, and redirect targets that may
        // point at other redirects (chains/cycles).
        //
        // Layout (zim-0.5 treats the LAST cluster as running to the
        // checksum, so the cluster region is last, matching real libzim):
        //   header:      80 B (magic 72173914, v6.1, uuid, counts, pos)
        //   mime list:   "text/html\0text/plain\0image/png\0\0"
        //   url ptr:     entry_count × u64 (dirent offset of the
        //                url-sorted slot)
        //   cluster ptr: cluster_count × u64
        //   dirents:     (ns, url)-ordered: mime u16, parameter u8, ns u8,
        //                revision u32, target (cluster u32 + blob u32, or
        //                url-index u32 for mime-0xFFFF redirects), then
        //                url NUL, title NUL
        //   clusters:    [info u8 = 0x05][zstd(blob table ++ blob data)]
        //   checksum:    16 zero bytes (the reader never verifies)

        use rayon::prelude::*;
        use std::fs::File;
        use std::io::{BufWriter, Write};
        use std::path::Path;

        pub const HEADER_SIZE: u64 = 80;
        /// libzim's default cluster size (2 MiB uncompressed).
        pub const CLUSTER_TARGET: usize = 2 * 1024 * 1024;

        const MIME_ID_HTML: u16 = 0;
        const MIME_ID_TEXT: u16 = 1;
        #[allow(dead_code)] // documents the fixture mime list (non-html entries pass their own id)
        const MIME_ID_PNG: u16 = 2;
        const MIME_ID_REDIRECT: u16 = 0xFFFF;

        /// One article dirent. `target_override` writes the given
        /// (cluster, blob) as the dirent target instead of the assigned
        /// position — craft dangling targets both extraction paths must
        /// reject identically (the blob, if any, simply goes unread).
        pub struct Art {
            pub url: String,
            pub title: String,
            pub html: Vec<u8>,
            pub target_override: Option<(u32, u32)>,
        }

        pub struct Spec {
            pub articles: Vec<Art>,
            /// (url, title, kind ordinal) — ordinals are articles first,
            /// then redirects (then non-html); may point at a redirect
            /// (chain/cycle). The gate skips Redirect-mime dirents before
            /// resolve, so chains/cycles only exercise the writer and the
            /// gate — they are never followed into content.
            pub redirects: Vec<(String, String, usize)>,
            /// (url, title, bytes, mime id) content entries with a
            /// non-article mime: 1 = text/plain (indexed by the text/*
            /// gate arm), 2 = image/png (gate-skipped).
            pub non_html: Vec<(String, String, Vec<u8>, u16)>,
            pub metadata: Vec<(String, String)>,
            pub cluster_target: usize,
        }

        enum Kind {
            /// ns 'C' content entry; blob assigned at layout unless
            /// `target_override`.
            Article {
                url: String,
                title: String,
                html: Vec<u8>,
                target_override: Option<(u32, u32)>,
            },
            /// ns 'C' redirect (mime 0xFFFF) to a kind ordinal's url slot.
            Redirect {
                url: String,
                title: String,
                target: usize,
            },
            /// ns 'C' non-text content entry with an explicit mime id.
            NonHtml {
                url: String,
                title: String,
                bytes: Vec<u8>,
                mime: u16,
            },
            /// ns 'M' metadata entry (value in a cluster blob).
            Metadata { url: String, value: String },
        }

        pub fn write_archive(path: &Path, spec: Spec) -> std::io::Result<u64> {
            let Spec {
                articles,
                redirects,
                non_html,
                metadata,
                cluster_target,
            } = spec;
            let mut kinds: Vec<Kind> = Vec::new();
            for a in articles {
                kinds.push(Kind::Article {
                    url: a.url,
                    title: a.title,
                    html: a.html,
                    target_override: a.target_override,
                });
            }
            let c_kind_count = kinds.len() + redirects.len() + non_html.len();
            for (url, title, target) in redirects {
                assert!(
                    target < c_kind_count,
                    "redirect target ordinal {target} outside the C kinds ({c_kind_count})"
                );
                kinds.push(Kind::Redirect { url, title, target });
            }
            for (url, title, bytes, mime) in non_html {
                kinds.push(Kind::NonHtml {
                    url,
                    title,
                    bytes,
                    mime,
                });
            }

            // C entries sorted by url (unique; M entries always sort after
            // C in the global url-index order).
            let mut c_order: Vec<usize> = (0..kinds.len()).collect();
            c_order.sort_unstable_by_key(|&k| url_of(&kinds[k]).clone());

            // Cluster the CONTENT blobs (articles without an override,
            // non-html, metadata) in URL order to cluster_target.
            let mut clusters: Vec<Vec<usize>> = vec![Vec::new()];
            let mut cur_len = 0usize;
            for &k in &c_order {
                let len = blob_of(&kinds[k]).map(|b| b.len()).unwrap_or(0);
                if blob_of(&kinds[k]).is_none() {
                    continue;
                }
                if cur_len + len > cluster_target && !clusters.last().unwrap().is_empty() {
                    clusters.push(Vec::new());
                    cur_len = 0;
                }
                clusters.last_mut().unwrap().push(k);
                cur_len += len;
            }
            // Metadata rides the final cluster (tiny; never splits it).
            for (url, value) in metadata {
                kinds.push(Kind::Metadata { url, value });
                clusters.last_mut().unwrap().push(kinds.len() - 1);
            }

            let mut assign = vec![(u32::MAX, u32::MAX); kinds.len()];
            for (ci, cl) in clusters.iter().enumerate() {
                for (bi, &k) in cl.iter().enumerate() {
                    assign[k] = (ci as u32, bi as u32);
                }
            }

            // Compress clusters (rayon): blob table (N+1 u32 offsets,
            // table-relative) ++ blob data, zstd level 3, info byte 0x05
            // (non-extended, zstd).
            let compressed: Vec<Vec<u8>> = clusters
                .par_iter()
                .map(|cl| {
                    let blobs: Vec<&[u8]> = cl
                        .iter()
                        .map(|&k| blob_of(&kinds[k]).expect("clustered kinds carry a blob"))
                        .collect();
                    let n = blobs.len();
                    let table_bytes = 4 * (n + 1);
                    let body_len: usize = blobs.iter().map(|b| b.len()).sum();
                    let mut block: Vec<u8> = Vec::with_capacity(table_bytes + body_len);
                    let mut pos = table_bytes;
                    block.extend_from_slice(&(pos as u32).to_le_bytes());
                    for b in &blobs {
                        pos += b.len();
                        block.extend_from_slice(&(pos as u32).to_le_bytes());
                    }
                    for b in &blobs {
                        block.extend_from_slice(b);
                    }
                    let mut payload: Vec<u8> = Vec::with_capacity(block.len() / 3 + 8);
                    payload.push(0x05u8);
                    {
                        let mut enc =
                            zstd::stream::Encoder::new(&mut payload, 3).expect("zstd encode");
                        std::io::copy(&mut block.as_slice(), &mut enc).expect("zstd encode");
                        enc.finish().expect("zstd finish");
                    }
                    payload
                })
                .collect();

            // Dirents in final (ns, url) order: 0-based url slot of every
            // C entry (redirect targets):
            let mut c_slot = vec![0u32; kinds.len()];
            for (pos, &k) in c_order.iter().enumerate() {
                c_slot[k] = pos as u32;
            }
            let mut m_order: Vec<usize> = Vec::new();
            for (k, kind) in kinds.iter().enumerate() {
                if matches!(kind, Kind::Metadata { .. }) {
                    m_order.push(k);
                }
            }
            m_order.sort_unstable_by_key(|&k| url_of(&kinds[k]).clone());

            let entry_count = kinds.len() as u32; // C slots then M slots
            let cluster_count = clusters.len() as u32;

            let mut dirent_bytes: Vec<Vec<u8>> = Vec::with_capacity(entry_count as usize);
            for &k in c_order.iter().chain(m_order.iter()) {
                let mut d: Vec<u8> = Vec::with_capacity(64);
                let mime = match &kinds[k] {
                    Kind::Redirect { .. } => MIME_ID_REDIRECT,
                    Kind::Metadata { .. } => MIME_ID_TEXT,
                    Kind::Article { .. } => MIME_ID_HTML,
                    Kind::NonHtml { mime, .. } => *mime,
                };
                let ns = if matches!(kinds[k], Kind::Metadata { .. }) {
                    b'M'
                } else {
                    b'C'
                };
                d.extend_from_slice(&mime.to_le_bytes());
                d.push(0u8); // parameter_len
                d.push(ns);
                d.extend_from_slice(&0u32.to_le_bytes()); // revision
                match &kinds[k] {
                    Kind::Redirect { target, .. } => {
                        d.extend_from_slice(&c_slot[*target].to_le_bytes())
                    }
                    Kind::Article {
                        target_override: Some(t),
                        ..
                    } => {
                        d.extend_from_slice(&t.0.to_le_bytes());
                        d.extend_from_slice(&t.1.to_le_bytes());
                    }
                    _ => {
                        let (cluster, blob) = assign[k];
                        d.extend_from_slice(&cluster.to_le_bytes());
                        d.extend_from_slice(&blob.to_le_bytes());
                    }
                }
                d.extend_from_slice(url_of(&kinds[k]).as_bytes());
                d.push(0);
                d.extend_from_slice(title_of(&kinds[k]).as_bytes());
                d.push(0);
                dirent_bytes.push(d);
            }

            // Layout arithmetic + write (header | mime | url ptr | cluster
            // ptr | dirents | clusters | checksum).
            let mime_list = "text/html\0text/plain\0image/png\0\0";
            let url_ptr_pos = HEADER_SIZE + mime_list.len() as u64;
            let cluster_ptr_pos = url_ptr_pos + 8 * entry_count as u64;
            let dirent_pos = cluster_ptr_pos + 8 * cluster_count as u64;
            let dirent_len: u64 = dirent_bytes.iter().map(|d| d.len() as u64).sum();
            let cluster_start = dirent_pos + dirent_len;
            let clusters_len: u64 = compressed.iter().map(|c| c.len() as u64).sum();
            let checksum_pos = cluster_start + clusters_len;
            let file_len = checksum_pos + 16;

            let f = File::create(path)?;
            let mut w = BufWriter::with_capacity(4 << 20, f);

            let mut h: Vec<u8> = Vec::with_capacity(80);
            h.extend_from_slice(&72173914u32.to_le_bytes()); // magic
            h.extend_from_slice(&6u16.to_le_bytes()); // major
            h.extend_from_slice(&1u16.to_le_bytes()); // minor
            h.extend_from_slice(&[7u8; 16]); // uuid
            h.extend_from_slice(&entry_count.to_le_bytes());
            h.extend_from_slice(&cluster_count.to_le_bytes());
            h.extend_from_slice(&url_ptr_pos.to_le_bytes());
            h.extend_from_slice(&u64::MAX.to_le_bytes()); // deprecated title list
            h.extend_from_slice(&cluster_ptr_pos.to_le_bytes());
            h.extend_from_slice(&HEADER_SIZE.to_le_bytes()); // mime_list_pos
            h.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes()); // main page
            h.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes()); // layout
            h.extend_from_slice(&checksum_pos.to_le_bytes());
            debug_assert_eq!(h.len(), 80);
            w.write_all(&h)?;
            w.write_all(mime_list.as_bytes())?;

            let url_offsets: Vec<u64> = {
                let mut p = dirent_pos;
                dirent_bytes
                    .iter()
                    .map(|d| {
                        let o = p;
                        p += d.len() as u64;
                        o
                    })
                    .collect()
            };
            for o in &url_offsets {
                w.write_all(&o.to_le_bytes())?;
            }
            let mut cpos = cluster_start;
            for c in &compressed {
                w.write_all(&cpos.to_le_bytes())?;
                cpos += c.len() as u64;
            }
            debug_assert_eq!(cpos, checksum_pos);
            for d in &dirent_bytes {
                w.write_all(d)?;
            }
            for c in &compressed {
                w.write_all(c)?;
            }
            w.write_all(&[0u8; 16])?;
            w.flush()?;
            Ok(file_len)
        }

        fn url_of(k: &Kind) -> &String {
            match k {
                Kind::Article { url, .. }
                | Kind::Redirect { url, .. }
                | Kind::NonHtml { url, .. }
                | Kind::Metadata { url, .. } => url,
            }
        }

        fn title_of(k: &Kind) -> &String {
            match k {
                Kind::Article { title, .. }
                | Kind::Redirect { title, .. }
                | Kind::NonHtml { title, .. } => title,
                // libzim writes the metadata dirent's title as its url.
                Kind::Metadata { url, .. } => url,
            }
        }

        /// The bytes this kind contributes to a cluster (`None` = no blob:
        /// redirects, or an article whose target was overridden).
        fn blob_of(k: &Kind) -> Option<&[u8]> {
            match k {
                Kind::Article {
                    html,
                    target_override,
                    ..
                } => target_override
                    .as_ref()
                    .map_or(Some(html.as_slice()), |_| None),
                Kind::NonHtml { bytes, .. } => Some(bytes.as_slice()),
                Kind::Metadata { value, .. } => Some(value.as_bytes()),
                Kind::Redirect { .. } => None,
            }
        }
    }
}
