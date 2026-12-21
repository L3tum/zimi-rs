//! ZIM archive manager: on-disk discovery, index state, and DB reconciliation.
//!
//! `ZimManager` caches open archives, tracks per-file (mtime, size) snapshots
//! for a cheap resync early-out, and reconciles the `zims` table with the files
//! on disk.
pub mod discovery;
pub mod index;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::RwLock;
use std::time::SystemTime;

use crate::db::{pool::Pool, raw};
use crate::error::{Error, Result};

/// Max simultaneously-open ZIM handles. Each open ZIM holds one mmap fd, so this
/// bounds fd usage. Least-recently-used (min `last_access`) is evicted when
/// the cap is hit — a true LRU, not insertion order.
const MAX_OPEN_ZIMS: usize = 16;
/// How long a cached handle's stat (mtime/size) is trusted before
/// re-statting the file. Bounds a fresh download's visibility to this
/// window while avoiding a `stat` syscall on every open of a hot ZIM.
const STAT_TTL_MS: u64 = 30_000;

/// Manages ZIM file discovery, metadata caching, and open handles.
pub struct ZimManager {
    /// Base directory to scan for .zim files
    pub zim_dir: PathBuf,
    /// Cache of ZIM metadata keyed by name
    cache: RwLock<HashMap<String, ZimMeta>>,
    /// Postgres pool for persisting metadata
    db: Pool,
    /// Cache of open ZIM handles, invalidated when the file's mtime changes.
    /// `zim::Zim` is Send + Sync (mmap-backed), so handles are shared across requests.
    open_handles: RwLock<HashMap<String, CachedZim>>,
    /// Monotonic insertion counter for LRU-ish eviction of open handles
    next_seq: AtomicU64,
    /// Snapshot of (name -> (mtime, size, real path)) from the last scan, used
    /// for early-out in `resync` to skip the full reconcile when nothing on
    /// disk has changed. The path element makes an extension-case rename
    /// (`a.zim` → `a.ZIM`, same stem/mtime/size) reach reconcile too.
    scan_snapshot: RwLock<HashMap<String, (SystemTime, u64, String)>>,
}

/// A cached open ZIM archive with the mtime + size it was opened at, and a
/// monotonic last-access counter for LRU eviction (bumped under a read lock,
/// so the fast path never takes a write lock).
struct CachedZim {
    zim: Arc<zim::Zim>,
    mtime: Option<SystemTime>,
    size: u64,
    last_access: AtomicU64,
    /// Epoch-ms of the last `stat` for this handle. A recently-stat'd
    /// handle is trusted without re-statting (see `STAT_TTL_MS`).
    last_stat: AtomicU64,
}

/// One `zims` row as decoded by [`ZimManager::load_from_db`]. A named struct
/// (decoded by column name) rather than a tuple: the SELECT lists 20
/// columns, past sqlx's 16-tuple `FromRow` cap, and this sqlx build has the
/// `derive` feature off.
struct ZimRow {
    id: i32,
    name: String,
    display_title: String,
    description: Option<String>,
    language: String,
    creator: Option<String>,
    publisher: Option<String>,
    date: Option<chrono::NaiveDate>,
    entry_count: i64,
    article_count: i64,
    file_path: String,
    file_size: i64,
    category: Option<String>,
    index_status: String,
    index_progress: f32,
    indexed_entries: i64,
    embed_enabled: bool,
    content_sha256: Option<String>,
    publisher_sha256: Option<String>,
    digest_drift: bool,
    index_error: Option<String>,
}

impl<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> for ZimRow {
    fn from_row(row: &'r sqlx::postgres::PgRow) -> std::result::Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        Ok(Self {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            display_title: row.try_get("display_title")?,
            description: row.try_get("description")?,
            language: row.try_get("language")?,
            creator: row.try_get("creator")?,
            publisher: row.try_get("publisher")?,
            date: row.try_get("date")?,
            entry_count: row.try_get("entry_count")?,
            article_count: row.try_get("article_count")?,
            file_path: row.try_get("file_path")?,
            file_size: row.try_get("file_size")?,
            category: row.try_get("category")?,
            index_status: row.try_get("index_status")?,
            index_progress: row.try_get("index_progress")?,
            indexed_entries: row.try_get("indexed_entries")?,
            embed_enabled: row.try_get("embed_enabled")?,
            content_sha256: row.try_get("content_sha256")?,
            publisher_sha256: row.try_get("publisher_sha256")?,
            digest_drift: row.try_get("digest_drift")?,
            index_error: row.try_get("index_error")?,
        })
    }
}

/// Pure staleness predicate for a cached ZIM handle (WI-38 / PERF-6): a handle
/// is still valid iff its recorded `(mtime, size)` matches the file's current
/// `(mtime, size)`. A missing stat is normalized to `None`/`0` at the call
/// sites, so two absent stats compare equal. Extracted from the two inline
/// compares in `open_zim` so the staleness rule is unit-tested in one place.
fn handle_still_valid(
    cached_mtime: Option<SystemTime>,
    cached_size: u64,
    cur_mtime: Option<SystemTime>,
    cur_size: u64,
) -> bool {
    cached_mtime == cur_mtime && cached_size == cur_size
}

/// Evict the least-recently-used open handle when the cache is at capacity
/// (WI-38 seam). Called with the `open_handles` write guard; removes the
/// min-`last_access` key so a subsequent insert lands back at `MAX_OPEN_ZIMS`.
fn evict_lru_if_full(handles: &mut HashMap<String, CachedZim>) {
    if handles.len() >= MAX_OPEN_ZIMS {
        let oldest = handles
            .iter()
            .min_by_key(|(_, v)| v.last_access.load(Ordering::Relaxed))
            .map(|(k, _)| k.clone());
        if let Some(k) = oldest {
            handles.remove(&k);
        }
    }
}

/// Metadata for a single ZIM archive.
#[derive(Debug, Clone, serde::Serialize, utoipa::ToSchema)]
pub struct ZimMeta {
    /// DB row id (`None` for a stub not yet persisted).
    pub id: Option<i32>,
    /// ZIM name (catalog/filename name).
    pub name: String,
    /// Human-readable title shown in the UI.
    pub display_title: String,
    /// Archive description (from ZIM metadata, when present).
    pub description: Option<String>,
    /// Language code of the archive content.
    pub language: String,
    /// Creator from ZIM metadata (when present).
    pub creator: Option<String>,
    /// Publisher from ZIM metadata (when present).
    pub publisher: Option<String>,
    /// Date from ZIM metadata (when present).
    pub date: Option<String>,
    /// Total number of entries in the archive.
    pub entry_count: u64,
    /// Number of articles in the archive.
    pub article_count: u64,
    /// On-disk path of the `.zim` file.
    pub file_path: String,
    /// File size in bytes.
    pub file_size: u64,
    /// Catalog category (when set).
    pub category: Option<String>,
    /// Full-text index status (e.g. `pending` for a fresh stub).
    pub index_status: String,
    /// Full-text index progress in `0.0..=1.0`.
    pub index_progress: f64,
    /// Entries indexed so far (counts toward the aggregate index progress).
    pub indexed_entries: u64,
    /// Whether the embedding index is enabled for this ZIM.
    pub embed_enabled: bool,
    /// Measured SHA-256 (64 lowercase hex) of the installed file, when known
    /// — set by the install paths (direct finalize, torrent completion)
    /// after the bytes are in place. `None` for pre-feature installs or for a
    /// just-replaced file until it is re-hashed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<String>,
    /// Publisher-declared SHA-256 verified against the installed bytes at
    /// install time (`None` when the source declared nothing — structural
    /// check only; the current Kiwix catalog shape). Equals
    /// [`content_sha256`](Self::content_sha256) whenever present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_sha256: Option<String>,
    /// Drift flag: a later download of the SAME identity (source URL /
    /// torrent info-hash) yielded bytes differing from the identity's
    /// previously observed digest. Flag, never reject — surfaced in
    /// /diagnostic for a human judgment call.
    #[serde(default)]
    pub digest_drift: bool,
    /// Why the last indexing run failed (`Display` text of the error), set
    /// alongside `index_status = "error"` and cleared when a new run starts
    /// or one succeeds. `None` unless the row carries a failure reason —
    /// the UI shows it under the error badge (019 migration).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_error: Option<String>,
}

impl ZimMeta {
    /// Create a stub `ZimMeta` for a newly-discovered ZIM file on disk
    /// that has no DB row yet.
    pub fn stub(name: String, file_path: String, file_size: u64) -> Self {
        Self {
            id: None,
            display_title: name.replace('_', " "),
            name,
            description: None,
            language: "en".into(),
            creator: None,
            publisher: None,
            date: None,
            entry_count: 0,
            article_count: 0,
            file_path,
            file_size,
            category: None,
            index_status: "pending".into(),
            index_progress: 0.0,
            indexed_entries: 0,
            embed_enabled: true,
            content_sha256: None,
            publisher_sha256: None,
            digest_drift: false,
            index_error: None,
        }
    }
}

/// Compute a strong ETag from a file's `mtime` (ms since epoch) and `size`
/// (W6.1). Shared by the blocking raw-content read (and its 304 logic) —
/// a format drift between ETag producers would 304 a stale entry after an
/// in-place replace, so the format lives in exactly one place.
pub(crate) fn etag_from_metadata(md: &std::fs::Metadata) -> Option<String> {
    let mtime_ms = md
        .modified()
        .ok()
        .and_then(|m| m.duration_since(SystemTime::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    Some(format!("\"{}-{}\"", mtime_ms, md.len()))
}

/// Read a non-negative count column as `u64`; a negative (corrupt) value
/// clamps to 0 rather than wrapping to a huge number.
fn count_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

impl ZimManager {
    /// Create a new ZimManager and scan for ZIM files.
    ///
    /// ```no_run
    /// # async fn example(pool: sqlx::postgres::PgPool) {
    /// let mgr = zimservice::zim::ZimManager::new(
    ///     std::path::PathBuf::from("/tmp/zims"),
    ///     pool,
    /// );
    /// # }
    /// ```
    pub fn new(zim_dir: PathBuf, db: Pool) -> Arc<Self> {
        Arc::new(Self {
            zim_dir,
            cache: RwLock::new(HashMap::new()),
            db,
            open_handles: RwLock::new(HashMap::new()),
            next_seq: AtomicU64::new(0),
            scan_snapshot: RwLock::new(HashMap::new()),
        })
    }

    /// Scan the ZIM directory for .zim files and return found names.
    ///
    /// Blocking scan+stat runs off the async worker (as in `resync`); each
    /// new entry is stubbed with its **real** on-disk path, so mixed-case
    /// files (`WIKIPEDIA.ZIM`) get a usable `file_path` on case-sensitive
    /// filesystems instead of a rebuilt lowercase `name.zim`.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub async fn scan(&self) -> Result<Vec<String>> {
        let dir = self.zim_dir.clone();
        let entries = tokio::task::spawn_blocking(move || discovery::scan_snapshot_blocking(&dir))
            .await
            .map_err(|e| Error::Internal(e.into()))??;
        let found: Vec<String> = entries.iter().map(|(name, _, _)| name.clone()).collect();

        let mut cache = self.cache.write().expect("zim cache lock poisoned");
        for (name, path, meta) in &entries {
            if !cache.contains_key(name) {
                let file_size = meta.map(|(_, size)| size).unwrap_or(0);

                cache.insert(
                    name.clone(),
                    ZimMeta::stub(name.clone(), path.display().to_string(), file_size),
                );
            }
        }

        Ok(found)
    }

    /// Get all cached ZIM metadata.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn list(&self) -> Vec<ZimMeta> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// ZIM names only. Slim list variants (PERF, 2026-10 review): internal
    /// callers that need only a field subset pay for that subset, not a full
    /// `ZimMeta` clone per ZIM (each carries several `String`s +
    /// `Option<String>`s). The API list endpoint (`/api/v1/zims`) and the
    /// MCP source list keep [`list`](Self::list) — they need the full rows. Same
    /// read-lock idiom as [`list`](Self::list) / [`summary`](Self::summary).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn list_names(&self) -> Vec<String> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .values()
            .map(|z| z.name.clone())
            .collect()
    }

    /// `(db row id, name)` pairs — the shape the id-map builders need
    /// (`id` is `None` for a stub not yet persisted).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn list_id_names(&self) -> Vec<(Option<i32>, String)> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .values()
            .map(|z| (z.id, z.name.clone()))
            .collect()
    }

    /// `(name, catalog date)` pairs — the shape the OPDS update check needs.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn list_name_dates(&self) -> Vec<(String, Option<String>)> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .values()
            .map(|z| (z.name.clone(), z.date.clone()))
            .collect()
    }

    /// Names of the embed-enabled ZIMs only (the `embed` subcommand's target
    /// list when no explicit name is given).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn list_embed_enabled_names(&self) -> Vec<String> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .values()
            .filter(|z| z.embed_enabled)
            .map(|z| z.name.clone())
            .collect()
    }

    /// Count of ZIMs and total indexed articles, computed under a single read
    /// lock without cloning the metadata `Vec` (used by `/health`).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn summary(&self) -> (usize, i64) {
        let cache = self.cache.read().expect("zim cache lock poisoned");
        let count = cache.len();
        let total: i64 = cache.values().map(|z| z.indexed_entries as i64).sum();
        (count, total)
    }

    /// Get a single ZIM's metadata by name.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn get(&self, name: &str) -> Option<ZimMeta> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .get(name)
            .cloned()
    }

    /// The on-disk path of one cached ZIM file, without cloning the full
    /// [`ZimMeta`] (per-request narrow accessor: the raw-content and open
    /// paths need only the path, and a whole-metadata clone per `/w` request
    /// was measurable churn — 2026-09 review, Perf #2).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn file_path_of(&self, name: &str) -> Option<String> {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .get(name)
            .map(|z| z.file_path.clone())
    }

    /// Whether a ZIM name is present in the cache (per-request existence
    /// check without a [`ZimMeta`] clone — Perf #2).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub fn is_known(&self, name: &str) -> bool {
        self.cache
            .read()
            .expect("zim cache lock poisoned")
            .contains_key(name)
    }

    /// Persist ZIM metadata to the database (upsert).
    ///
    /// Raw SQL: the statement binds `meta.date` as a loose `Option<String>`
    /// straight into the `DATE` column, keeps `file_mtime = now()` /
    /// `updated_at = now()` server-side, and the `ON CONFLICT (name) DO
    /// UPDATE` arm re-writes `date = $7` — an explicit `NULL` overwrite that
    /// needs raw SQL (as does `col = now()` in the DO UPDATE arm).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    async fn persist_to_db(&self, meta: &ZimMeta) -> Result<()> {
        let entry_count = meta.entry_count as i64;
        let article_count = meta.article_count as i64;
        let file_size = meta.file_size as i64;
        let indexed_entries = meta.indexed_entries as i64;

        // `zims.date` is a `DATE` column; bind a real date, not the raw
        // metadata string (binding a `&str` into `DATE` is a hard 42804
        // "column is of type date but expression is of type text"). The value
        // originates from `NaiveDate::to_string()` (`YYYY-MM-DD`); parse it back,
        // degrading to NULL on any surprise so a bad date can't break indexing.
        let date: Option<chrono::NaiveDate> = meta
            .date
            .as_deref()
            .and_then(|s| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok());

        let id: Option<i32> = raw::fetch_scalar_optional(
            &self.db,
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
                q.bind(&meta.name)
                    .bind(&meta.display_title)
                    .bind(&meta.description)
                    .bind(&meta.language)
                    .bind(&meta.creator)
                    .bind(&meta.publisher)
                    .bind(date)
                    .bind(entry_count)
                    .bind(article_count)
                    .bind(&meta.file_path)
                    .bind(file_size)
                    .bind(&meta.category)
                    .bind(&meta.index_status)
                    .bind(meta.index_progress)
                    .bind(indexed_entries)
                    .bind(meta.embed_enabled)
                    .bind(&meta.content_sha256)
                    .bind(&meta.publisher_sha256)
                    .bind(meta.digest_drift)
            },
        )
        .await?;

        // Write the DB id back into the in-memory cache. New ZIMs (added via
        // resync at runtime) start with id=None; without this, id-based lookups
        // (collections, per-ZIM settings) silently miss for them.
        if let Some(id) = id {
            let mut cache = self.cache.write().expect("zim cache lock poisoned");
            if let Some(cached) = cache.get_mut(&meta.name) {
                cached.id = Some(id);
            }
        }

        Ok(())
    }

    /// Record the integrity record for this ZIM's cache entry and DB row:
    /// the measured SHA-256 of the installed bytes, the publisher claim that
    /// was verified against them, and the drift decision for this identity
    /// (see [`ZimMeta::digest_drift`]).
    ///
    /// Both install paths (direct finalize, torrent completion) call this
    /// after verify + install + resync: the digest was just measured on the
    /// installed bytes, so the library row now carries the provenance the
    /// diagnostic surface reads and the next same-identity install compares
    /// against.
    ///
    /// `publisher = None` means "this source declared nothing" — the
    /// PREVIOUS verified claim (from an earlier claimed install of the same
    /// ZIM) is kept, not clobbered: provenance accumulates. Only a fresh
    /// claim replaces it. No-op (DB row aside) when the name is unknown —
    /// a resync race that already replaced the entry.
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub async fn set_content_sha256(
        &self,
        name: &str,
        sha256: &str,
        publisher: Option<&str>,
        drift: bool,
    ) -> Result<()> {
        {
            let mut cache = self.cache.write().expect("zim cache lock poisoned");
            if let Some(m) = cache.get_mut(name) {
                m.content_sha256 = Some(sha256.to_string());
                if let Some(p) = publisher {
                    m.publisher_sha256 = Some(p.to_string());
                }
                m.digest_drift = drift;
            }
        }
        // COALESCE: a claim-less install keeps the previously verified claim
        // (provenance accumulates across install paths).
        raw::execute(
            &self.db,
            "UPDATE zims SET content_sha256 = $1, \
             publisher_sha256 = COALESCE($2, publisher_sha256), \
             digest_drift = $3, updated_at = now() WHERE name = $4",
            |q| q.bind(sha256).bind(publisher).bind(drift).bind(name),
        )
        .await?;
        // Cross-process invalidation (LISTEN/NOTIFY): the integrity write
        // above is a low-frequency `zims` mutation, so fire the catalog
        // channel — a peer's listener converges via `resync()` +
        // `refresh_from_db` (2026-12 themed review, Architecture H2). Best-
        // effort: a failed notification only degrades peers to the next
        // local resync / restart.
        self.fire_catalog_invalidation().await;
        Ok(())
    }

    /// Fire the catalog-invalidation channel (best-effort, never fails the
    /// caller). Peers' listeners converge via `resync()` +
    /// [`Self::refresh_from_db`] — see [`crate::db::notify`] for the channel
    /// contract and the producer inventory.
    ///
    /// Exists so the presentation layer (`POST /catalog/match` — the handler
    /// cannot own SQL: the raw-SQL boundary lint) can fire the channel for a
    /// `zims` write it made through `db::zims::apply_catalog_metadata`.
    pub async fn fire_catalog_invalidation(&self) {
        if let Err(e) = raw::execute(&self.db, crate::db::notify::NOTIFY_CATALOG_SQL, |q| q).await {
            tracing::warn!("failed to fire catalog invalidation notification: {e}");
        }
    }

    /// Read-side counterpart of [`Self::set_content_sha256`]: the integrity
    /// snapshot for the authenticated `/diagnostic` endpoint — every ZIM row
    /// that carries an integrity record, as
    /// `(name, content_sha256, publisher_sha256, digest_drift)`, in name
    /// order. Rows with no integrity record at all (pre-feature installs)
    /// do not appear.
    ///
    /// The SQL lives here (the ZIM data layer), not in the handler: the
    /// raw-SQL boundary lint forbids the presentation layer from owning
    /// SQL, and this is the one place the integrity columns are read back.
    pub async fn integrity_snapshot_rows(
        &self,
    ) -> Result<Vec<(String, Option<String>, Option<String>, bool)>> {
        raw::fetch_all(
            &self.db,
            "SELECT name, content_sha256, publisher_sha256, digest_drift FROM zims \
             WHERE content_sha256 IS NOT NULL OR publisher_sha256 IS NOT NULL \
               OR digest_drift ORDER BY name",
            |q| q,
        )
        .await
    }

    /// Open a ZIM file for reading, reusing a cached handle when the file is unchanged.
    ///
    /// `zim::Zim` is `Send + Sync` (mmap-backed, read-only access), so the shared
    /// handle is safe across threads and async tasks. The cache entry is invalidated
    /// when the file's mtime changes (e.g. a fresh download replaced the file).
    ///
    /// Async because the cold-path `zim::Zim::new` (multi-GB central-dir parse)
    /// runs on the blocking pool; both fast paths (stat-TTL, mtime compare)
    /// stay sync.
    pub async fn open_zim(&self, name: &str) -> Result<Arc<zim::Zim>> {
        self.open_zim_impl(name, false).await
    }

    /// [`open_zim`](Self::open_zim) for paths that emit an HTTP `ETag`
    /// computed from a FRESH file stat (the raw-content endpoint): the
    /// stat-TTL fast path is skipped, so the returned handle is always
    /// consistent with the file's current (mtime, size) — the same (mtime,
    /// size) pair the ETag is derived from. Without this, a file replaced
    /// in-place within `STAT_TTL_MS` would be served through the
    /// pre-replacement handle: the response carries the NEW file's ETag
    /// over the OLD file's body (HTTP cache poisoning — the client caches
    /// the stale body under the new tag). Fast path 2 (mtime+size compare)
    /// still applies, so an unchanged file costs one stat, not a re-parse.
    pub async fn open_zim_fresh(&self, name: &str) -> Result<Arc<zim::Zim>> {
        self.open_zim_impl(name, true).await
    }

    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    async fn open_zim_impl(&self, name: &str, skip_stat_ttl: bool) -> Result<Arc<zim::Zim>> {
        // Narrow path accessor (not a full `ZimMeta` clone) — Perf #2: this
        // runs on every raw-content request.
        let file_path = self
            .file_path_of(name)
            .ok_or_else(|| Error::NotFound(format!("ZIM '{name}' not found")))?;
        let path = Path::new(&file_path);
        let now_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        // Fast path 1: a recently-stat'd cached handle is trusted without a
        // re-stat (the 30 s stat TTL) — the common case for a hot ZIM.
        // This skips the `stat` syscall entirely on the hot path. Skipped
        // by `open_zim_fresh` (ETag-emitting paths need the handle
        // consistent with a fresh stat, see there).
        if !skip_stat_ttl {
            let handles = self
                .open_handles
                .read()
                .expect("open-handles lock poisoned");
            if let Some(cached) = handles.get(name) {
                let age_ms = now_ms.saturating_sub(cached.last_stat.load(Ordering::Relaxed));
                if age_ms < STAT_TTL_MS {
                    cached.last_access.fetch_add(1, Ordering::Relaxed);
                    return Ok(cached.zim.clone());
                }
            }
        }

        // Stat the file (cheap local syscall) and compare mtime + size.
        let md = std::fs::metadata(path).ok();
        let file_mtime = md.as_ref().and_then(|m| m.modified().ok());
        let file_size = md.as_ref().map(|m| m.len()).unwrap_or(0);

        // Fast path 2: a read lock is enough to return a cached, unchanged
        // handle, so concurrent reads don't serialize on a write lock.
        {
            let handles = self
                .open_handles
                .read()
                .expect("open-handles lock poisoned");
            if let Some(cached) = handles.get(name) {
                if handle_still_valid(cached.mtime, cached.size, file_mtime, file_size) {
                    cached.last_access.fetch_add(1, Ordering::Relaxed);
                    cached.last_stat.store(now_ms, Ordering::Relaxed);
                    return Ok(cached.zim.clone());
                }
            }
        }

        // Slow path: build the Zim handle OUTSIDE the write lock so the
        // multi-GB central-dir parse doesn't block every other ZIM's requests,
        // and a panic in Zim::new can't poison the map lock. The parse itself
        // runs on the blocking pool (H1): it must not stall an async worker.
        let path2 = path.to_path_buf();
        let zim = tokio::task::spawn_blocking(move || zim::Zim::new(path2.as_path()))
            .await
            .map_err(|e| Error::Internal(anyhow::anyhow!("zim parse task: {e}")))?
            .map_err(|e| Error::Zim(e.to_string()))?;
        let arc = Arc::new(zim);

        // Acquire the write lock and re-check (another task may have inserted
        // a handle for this ZIM while we were parsing). Two concurrent cold
        // opens of the same ZIM both parse; the second insert is discarded
        // (first-wins) — an accepted tradeoff to keep the hot-path lock short.
        let mut handles = self
            .open_handles
            .write()
            .expect("open-handles lock poisoned");
        if let Some(cached) = handles.get(name) {
            if handle_still_valid(cached.mtime, cached.size, file_mtime, file_size) {
                cached.last_access.fetch_add(1, Ordering::Relaxed);
                cached.last_stat.store(now_ms, Ordering::Relaxed);
                return Ok(cached.zim.clone());
            }
        }

        let access = self.next_seq.fetch_add(1, Ordering::Relaxed);

        // Evict the least-recently-used handle when at capacity.
        evict_lru_if_full(&mut handles);

        handles.insert(
            name.to_string(),
            CachedZim {
                zim: arc.clone(),
                mtime: file_mtime,
                size: file_size,
                last_access: AtomicU64::new(access),
                last_stat: AtomicU64::new(now_ms),
            },
        );
        Ok(arc)
    }

    /// Load persisted ZIM metadata from Postgres into the cache.
    ///
    /// Called after `scan()` at startup so indexing state (status, counts,
    /// metadata) survives server restarts. DB values take precedence over
    /// cache entries; an optional `resync()` then reconciles against the
    /// actual files (see `populate_zims` in main.rs).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub async fn load_from_db(&self) -> Result<()> {
        let rows: Vec<ZimRow> = raw::fetch_all(
            &self.db,
            "SELECT id, name, display_title, description, language, creator, publisher, date, \
             entry_count, article_count, file_path, file_size, category, index_status, \
             index_progress, indexed_entries, embed_enabled, content_sha256, \
             publisher_sha256, digest_drift, index_error \
             FROM zims ORDER BY name",
            |q| q,
        )
        .await?;

        let mut cache = self.cache.write().expect("zim cache lock poisoned");
        for m in rows {
            // `date` comes back as `Option<NaiveDate>` (`NaiveDate::to_string`
            // is the identical `YYYY-MM-DD` text) and `index_progress` as
            // `REAL`/`f32` (exact when widened to the `f64` ZimMeta carries).
            let meta = ZimMeta {
                id: Some(m.id),
                name: m.name.clone(),
                display_title: m.display_title,
                description: m.description,
                language: m.language,
                creator: m.creator,
                publisher: m.publisher,
                date: m.date.map(|d| d.to_string()),
                entry_count: count_u64(m.entry_count),
                article_count: count_u64(m.article_count),
                file_path: m.file_path,
                file_size: count_u64(m.file_size),
                category: m.category,
                index_status: m.index_status,
                index_progress: m.index_progress as f64,
                indexed_entries: count_u64(m.indexed_entries),
                embed_enabled: m.embed_enabled,
                content_sha256: m.content_sha256,
                publisher_sha256: m.publisher_sha256,
                digest_drift: m.digest_drift,
                index_error: m.index_error,
            };
            cache.insert(m.name, meta);
        }
        Ok(())
    }

    /// Refresh DB-authoritative fields for already-known names; no
    /// membership changes; disk-truth fields untouched.
    ///
    /// The in-process index / catalog-mutation paths write to the `zims`
    /// table (index status + progress, catalog-feed metadata) but never to
    /// the in-memory cache — and a pure index or metadata run changes no
    /// files, so `resync`'s (mtime, size) early-out never fires to pick the
    /// change up (it would only surface at a process restart, which is
    /// exactly how the F1/F2 staleness was observed). Call this AFTER such
    /// a write's await completes, regardless of whether the write
    /// succeeded (the index pipeline's `Err` path writes
    /// `index_status = 'error'` to the DB via `mark_index_error`, and that
    /// must be visible to `/list` too):
    ///
    /// - `SELECT`s the same 20 columns [`load_from_db`](Self::load_from_db)
    ///   reads (reusing its `ZimRow` mapper), `WHERE name = ANY($1)` — the
    ///   `&[String]` bind is the repo's array-bind idiom (same shape as the
    ///   `id = ANY($2)` in `db::downloads_lifecycle::requeue_stale_errors`).
    /// - For each returned row **already present in the cache**, updates
    ///   every DB-stored column: `id`, `display_title`, `description`,
    ///   `language`, `creator`, `publisher`, `date`, `entry_count`,
    ///   `article_count`, `category`, `index_status`, `index_progress`,
    ///   `indexed_entries`, `embed_enabled`, `content_sha256`,
    ///   `publisher_sha256`, `digest_drift`. `embed_enabled` / `category`
    ///   are included because the DB row IS where the UI's last write
    ///   lives (`PUT /settings/zim/{name}` writes the DB, not the cache),
    ///   so copying them is convergence, never clobbering — there is no
    ///   memory-only write path for either field (2026-12 themed review,
    ///   Architecture H1).
    /// - Never changes cache membership (no inserts, no evictions — a row
    ///   whose name has no cache entry is ignored; a cache entry whose row
    ///   vanished keeps its fields), and never overwrites the disk-truth
    ///   fields (`file_path` / `file_size` — the on-disk stat stays
    ///   authoritative for the indexing skip gate's size compare).
    ///
    /// Empty `names` is a no-op `Ok` (no query). The query runs FIRST and
    /// the cache write lock is taken only for the field update — never
    /// held across an await (same idiom as `load_from_db`).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub async fn refresh_from_db(&self, pool: &Pool, names: &[String]) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let rows: Vec<ZimRow> = raw::fetch_all(
            pool,
            "SELECT id, name, display_title, description, language, creator, publisher, date, \
             entry_count, article_count, file_path, file_size, category, index_status, \
             index_progress, indexed_entries, embed_enabled, content_sha256, \
             publisher_sha256, digest_drift, index_error \
             FROM zims WHERE name = ANY($1)",
            |q| q.bind(names),
        )
        .await?;

        let mut cache = self.cache.write().expect("zim cache lock poisoned");
        for m in rows {
            // Membership unchanged: only entries that already exist are
            // updated (see the contract above).
            let Some(cached) = cache.get_mut(&m.name) else {
                continue;
            };
            // `date` comes back as `Option<NaiveDate>` (`NaiveDate::to_string`
            // is the identical `YYYY-MM-DD` text) and `index_progress` as
            // `REAL`/`f32` (exact when widened to the `f64` ZimMeta carries)
            // — same notes as `load_from_db`.
            cached.id = Some(m.id);
            cached.display_title = m.display_title;
            cached.description = m.description;
            cached.language = m.language;
            cached.creator = m.creator;
            cached.publisher = m.publisher;
            cached.date = m.date.map(|d| d.to_string());
            cached.entry_count = count_u64(m.entry_count);
            cached.article_count = count_u64(m.article_count);
            cached.category = m.category;
            cached.index_status = m.index_status;
            cached.index_progress = m.index_progress as f64;
            cached.indexed_entries = count_u64(m.indexed_entries);
            cached.embed_enabled = m.embed_enabled;
            cached.content_sha256 = m.content_sha256;
            cached.publisher_sha256 = m.publisher_sha256;
            cached.digest_drift = m.digest_drift;
            cached.index_error = m.index_error;
        }
        Ok(())
    }

    /// Synchronously reconcile the in-memory cache with files found on disk.
    ///
    /// Pure cache operation (no DB access, lock not held across an await):
    /// vanished entries are dropped, new entries added, changed entries
    /// (size or path) updated. Returns the added / removed / changed names.
    /// `found` entries carry each file's real on-disk path, so the stored
    /// `file_path` is never rebuilt from the name (mixed-case files like
    /// `WIKIPEDIA.ZIM` stay openable on case-sensitive filesystems).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    fn reconcile(&self, found: &[discovery::ScanEntry]) -> (Vec<String>, Vec<String>, Vec<String>) {
        let mut cache = self.cache.write().expect("zim cache lock poisoned");
        let mut added = Vec::new();
        let mut removed = Vec::new();
        let mut changed = Vec::new();

        // Use a HashSet for O(1) lookups instead of O(n) Vec::contains
        let found_set: std::collections::HashSet<&str> =
            found.iter().map(|(name, _, _)| name.as_str()).collect();

        for name in cache.keys().cloned().collect::<Vec<_>>() {
            if !found_set.contains(name.as_str()) {
                cache.remove(&name);
                removed.push(name);
            }
        }

        for (name, path, meta) in found {
            // Prefer the snapshot's size (already stat'd during the scan);
            // fall back to a fresh stat only when the snapshot is `None`
            // (stat raced the file disappearing). If BOTH stats fail the
            // file is transiently un-stat-able — NOT "size 0": treating it
            // as 0 would reset a healthy ZIM's index to pending and persist
            // `file_size = 0` for a tick (and register a phantom size-0
            // stub for a new name). Treat it as "no change this tick"; the
            // next tick re-stats (the file is back, or the name drops out
            // of the scan and is removed then).
            let Some(file_size) = meta
                .map(|(_, size)| size)
                .or_else(|| std::fs::metadata(path).ok().map(|m| m.len()))
            else {
                continue;
            };
            let file_path = path.display().to_string();
            match cache.get(name) {
                Some(meta) if meta.file_size == file_size && meta.file_path == file_path => {}
                Some(meta) => {
                    let mut meta = meta.clone();
                    let size_changed = meta.file_size != file_size;
                    meta.file_path = file_path;
                    meta.file_size = file_size;
                    // A different-size file means different content — a
                    // previous index is stale. A pure move (same size) keeps
                    // its index valid.
                    if size_changed
                        && (meta.index_status == "ready" || meta.index_status == "indexing")
                    {
                        meta.index_status = "pending".into();
                        meta.index_progress = 0.0;
                    }
                    // A replaced file's old digest describes the old bytes —
                    // drop it until the file is re-verified (the install
                    // path re-records it as the last word; the drift flag is
                    // identity-scoped and likewise re-decided there).
                    if size_changed {
                        meta.content_sha256 = None;
                        meta.publisher_sha256 = None;
                    }
                    cache.insert(name.clone(), meta);
                    changed.push(name.clone());
                }
                None => {
                    cache.insert(
                        name.clone(),
                        ZimMeta::stub(name.clone(), file_path.clone(), file_size),
                    );
                    added.push(name.clone());
                }
            }
        }
        (added, removed, changed)
    }

    /// Re-scan the directory and reconcile the cache and DB with the filesystem.
    ///
    /// - Files that disappeared are removed from the cache and DB.
    /// - New files are added (status `pending`) and persisted.
    /// - Files whose size changed refresh metadata, drop any cached open handle,
    ///   and reset indexing state to `pending` (the old index is stale).
    /// - Cache entries that never reached the DB (`id == None` — e.g. after a
    ///   fresh or wiped `zims` table, where `scan()` pre-populated the cache
    ///   before any row existed) are persisted, so a disk-populated library
    ///   self-heals into the database instead of serving id-less stubs forever.
    ///
    /// Returns a human-readable report of what changed (empty when up to date).
    // LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom — grandfathered expect_used.
    #[allow(clippy::expect_used)]
    pub async fn resync(&self) -> Result<Vec<String>> {
        // Never reconcile against a missing directory (e.g. a volume that
        // hasn't mounted yet) — that would look like every ZIM was deleted.
        if !self.zim_dir.exists() {
            tracing::warn!(
                "zim dir {} does not exist — skipping resync",
                self.zim_dir.display()
            );
            return Ok(Vec::new());
        }

        // The directory scan + per-file stat is blocking I/O; run it off the
        // async worker (M4-perf) so a large ZIM dir never blocks the runtime.
        // Each entry is a `.zim` name + real path + `(mtime, size)`, or `None`
        // metadata when the file vanished between `read_dir` and stat (a
        // transient failure that must not look like a deletion, so the name
        // still reaches `reconcile`).
        let scan_dir = self.zim_dir.clone();
        let scan =
            tokio::task::spawn_blocking(move || discovery::scan_snapshot_blocking(&scan_dir))
                .await
                .map_err(|e| Error::Internal(e.into()))?;
        let scan = scan?;

        // Early-out: if the set of files and their (mtime, size, path) match
        // the last snapshot, skip the (potentially expensive) reconcile + DB
        // persist. Size is part of the key (B6): a same-mtime content change
        // (e.g. an rsync --size-only rewrite, or a clock-coarse re-download
        // that preserves mtime) is still detected; the path is part of the
        // key so an extension-case rename (`a.zim` → `a.ZIM`) with unchanged
        // mtime+size still reaches reconcile to refresh `file_path`.
        let current_snapshot: HashMap<String, (SystemTime, u64, String)> = scan
            .iter()
            .filter_map(|(name, path, entry)| {
                entry.map(|(mtime, size)| (name.clone(), (mtime, size, path.display().to_string())))
            })
            .collect();

        // W6.6: compare the guard directly instead of cloning the whole map
        // every tick — the O(n) compare is negligible, the per-tick full-map
        // allocation was the cost (len+spot-check is NOT equivalent: it would
        // miss same-count/size in-place replaces, exactly what resync catches).
        // Scoped block so the non-`Send` read guard is dropped before any await.
        // The snapshot itself is written only AFTER the DB writes below are
        // durable: a tick that fails mid-persist leaves the snapshot stale, so
        // the next 10 s tick retries reconcile + persist for the still-
        // unpersisted stubs instead of early-outing over them forever.
        let snapshot_changed = {
            let guard = self
                .scan_snapshot
                .read()
                .expect("scan-snapshot lock poisoned");
            *guard != current_snapshot
        };
        if !snapshot_changed {
            return Ok(Vec::new());
        }

        let (added, removed, changed) = self.reconcile(&scan);

        // The stub gap: `scan()` pre-populates the cache at startup, and
        // `persist_to_db` is the ONLY production INSERT into `zims` — so a
        // cached entry with `id == None` is a file that never reached the DB.
        // Left alone, a fresh (or wiped) `zims` table with files on disk is a
        // permanent no-op: `reconcile` sees every file matching its stub and
        // reports no added/removed/changed, the rows are never created, and
        // everything downstream of the table (search, the auto-embed worklist,
        // `zimservice index`) stays empty. Collect those names for the persist
        // pass; `persist_to_db` is an upsert and writes the returned id back
        // into the cache, so each file is persisted exactly once. Names
        // already in `added`/`changed` (fresh stubs are id-less too) are
        // excluded to keep the persist loop duplicate-free.
        let diffed: std::collections::HashSet<&str> = added
            .iter()
            .map(String::as_str)
            .chain(changed.iter().map(String::as_str))
            .collect();
        let unpersisted: Vec<String> = {
            let cache = self.cache.read().expect("zim cache lock poisoned");
            cache
                .values()
                .filter(|z| z.id.is_none() && !diffed.contains(z.name.as_str()))
                .map(|z| z.name.clone())
                .collect()
        };

        if added.is_empty() && removed.is_empty() && changed.is_empty() && unpersisted.is_empty() {
            // Fully converged tick: record the snapshot so the next tick
            // early-outs. (No DB writes occurred, so nothing can fail here.
            //)
            *self
                .scan_snapshot
                .write()
                .expect("scan-snapshot lock poisoned") = current_snapshot;
            return Ok(Vec::new());
        }

        // ── Persist to DB (no in-memory locks held across awaits) ──
        let mut report = Vec::new();

        for name in &removed {
            self.open_handles
                .write()
                .expect("open-handles lock poisoned")
                .remove(name);
            raw::execute(&self.db, "DELETE FROM zims WHERE name = $1", |q| {
                q.bind(name)
            })
            .await?;
            tracing::info!("resync: removed ZIM {name}");
            crate::audit::record_on(
                self.db.clone(),
                crate::audit::AuditEvent::new("zim", "zim.removed", Some(name.clone()), "ok", None),
            );
            report.push(format!("{name} (removed)"));
        }

        // Use a HashSet for O(1) lookups instead of O(n) Vec::contains
        let added_set: std::collections::HashSet<&str> = added.iter().map(String::as_str).collect();
        let changed_set: std::collections::HashSet<&str> =
            changed.iter().map(String::as_str).collect();
        for name in added.iter().chain(changed.iter()).chain(unpersisted.iter()) {
            let kind = if added_set.contains(name.as_str()) {
                "added"
            } else if changed_set.contains(name.as_str()) {
                "changed"
            } else {
                // An unpersisted stub: unchanged on disk, but NEW TO THE DB.
                "added"
            };
            // Force the next open to re-mmap the (new) file.
            self.open_handles
                .write()
                .expect("open-handles lock poisoned")
                .remove(name);
            if let Some(meta) = self.get(name) {
                self.persist_to_db(&meta).await?;
                tracing::info!("resync: {kind} ZIM {name}");
                crate::audit::record_on(
                    self.db.clone(),
                    crate::audit::AuditEvent::new(
                        "zim",
                        if kind == "added" {
                            "zim.added"
                        } else {
                            "zim.changed"
                        },
                        Some(name.clone()),
                        "ok",
                        None,
                    ),
                );
                report.push(format!("{name} ({kind})"));
            }
        }

        // Cross-process invalidation (LISTEN/NOTIFY): this resync persisted
        // catalog membership changes to the shared `zims` table (the DELETE /
        // upsert statements above are autocommit — all durable by now), so
        // fire the channel ONCE as a best-effort follow-up; peers rescan the
        // shared directory and converge via their own `resync()`. A converged
        // peer resync early-outs (no on-disk change) and fires nothing, so
        // the notification cannot ping-pong. A failed notification only
        // degrades peers to the next local resync / restart (see
        // `crate::db::notify`).
        if !report.is_empty() {
            if let Err(e) =
                raw::execute(&self.db, crate::db::notify::NOTIFY_CATALOG_SQL, |q| q).await
            {
                tracing::warn!("failed to fire catalog invalidation notification: {e}");
            }
        }

        // The snapshot write is deferred to here — after the DELETE / upsert
        // statements above are durable (autocommit). On success this is
        // observationally identical to writing it before reconcile (a file
        // landing on disk during the persist is picked up one tick late at
        // worst); on a failed persist it is what makes the next tick retry
        // instead of early-outing. See the comment at the snapshot compare.
        *self
            .scan_snapshot
            .write()
            .expect("scan-snapshot lock poisoned") = current_snapshot;

        Ok(report)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::path::Path;

    /// Per-test temp dir under the system temp (unique per process + tag).
    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("zimi-reconcile-{}-{}", std::process::id(), tag));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Build a ZimManager with a pool that never connects (sqlx is lazy with
    /// `connect_lazy`, and `reconcile`/`resync`-guard paths never touch the
    /// DB). The short acquire timeout keeps a hypothetical DB touch a fast
    /// failure instead of a 30 s hang.
    fn manager(dir: &Path) -> Arc<ZimManager> {
        // `dead_pool()` carries the 250 ms acquire timeout plus a runtime
        // fallback for sync `#[test]` bodies (sqlx 0.8 pool creation
        // requires a current Tokio runtime even for `connect_lazy`).
        ZimManager::new(dir.to_path_buf(), crate::testing::dead_pool())
    }

    fn write_zim(dir: &Path, name: &str, size: usize) {
        let mut buf = vec![0u8; size];
        if size > 0 {
            buf[0] = b'Z';
        }
        std::fs::write(dir.join(format!("{name}.zim")), buf).unwrap();
    }

    fn found(dir: &Path) -> Vec<discovery::ScanEntry> {
        discovery::scan_snapshot_blocking(dir).unwrap()
    }

    fn set_status(m: &ZimManager, name: &str, status: &str) {
        m.cache.write().unwrap().get_mut(name).unwrap().index_status = status.into();
    }

    #[test]
    fn reconcile_adds_new_files() {
        let dir = temp_dir("add");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        write_zim(&dir, "beta", 200);

        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert_eq!(added, vec!["alpha".to_string(), "beta".to_string()]);
        assert!(removed.is_empty());
        assert!(changed.is_empty());
        assert!(m.get("alpha").is_some());
        assert_eq!(m.get("alpha").unwrap().file_size, 100);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_removes_missing_files() {
        let dir = temp_dir("remove");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        write_zim(&dir, "beta", 200);
        m.reconcile(&found(&dir));

        std::fs::remove_file(dir.join("beta.zim")).unwrap();
        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert!(added.is_empty());
        assert_eq!(removed, vec!["beta".to_string()]);
        assert!(changed.is_empty());
        assert!(m.get("beta").is_none());
        assert!(m.get("alpha").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_size_change_resets_ready_index() {
        let dir = temp_dir("sizechange");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir));
        set_status(&m, "alpha", "ready");

        // Replace with different-sized content (simulates an updated ZIM).
        write_zim(&dir, "alpha", 300);
        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert!(added.is_empty());
        assert!(removed.is_empty());
        assert_eq!(changed, vec!["alpha".to_string()]);
        let meta = m.get("alpha").unwrap();
        assert_eq!(meta.file_size, 300);
        assert_eq!(meta.index_status, "pending");
        assert_eq!(meta.index_progress, 0.0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_same_size_no_change() {
        let dir = temp_dir("same");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir));
        set_status(&m, "alpha", "ready");

        // Rewrite with identical size and content → up to date.
        write_zim(&dir, "alpha", 100);
        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert!(added.is_empty());
        assert!(removed.is_empty());
        assert!(changed.is_empty());
        assert_eq!(m.get("alpha").unwrap().index_status, "ready");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A scan entry that is un-stat-able BOTH times — the snapshot stat
    /// raced a rename (`None`) and the fallback stat also fails because the
    /// name no longer resolves — must be treated as "no change this tick",
    /// never as "size 0": a healthy entry keeps its size, status and
    /// digest (the old `unwrap_or(0)` reset the index to pending and
    /// persisted `file_size = 0` for a tick), and no phantom size-0 stub
    /// is registered.
    #[test]
    fn reconcile_double_stat_failure_is_noop() {
        let dir = temp_dir("statfail");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir));
        set_status(&m, "alpha", "ready");
        // A digest recorded at install time must survive a stat blip.
        m.cache
            .write()
            .unwrap()
            .get_mut("alpha")
            .unwrap()
            .content_sha256 = Some("abc123".into());

        // The file vanishes between `read_dir` and stat: the second scan
        // lists "alpha" with no snapshot metadata, and the fallback stat
        // fails (the file is gone).
        std::fs::remove_file(dir.join("alpha.zim")).unwrap();
        let phantom: discovery::ScanEntry = ("alpha".to_string(), dir.join("alpha.zim"), None);
        let (added, removed, changed) = m.reconcile(&[phantom]);

        assert!(added.is_empty());
        assert!(removed.is_empty());
        assert!(changed.is_empty(), "a stat blip must not count as a change");
        let meta = m.get("alpha").unwrap();
        assert_eq!(meta.file_size, 100, "size must not be reset to 0");
        assert_eq!(
            meta.index_status, "ready",
            "status must not be reset to pending"
        );
        assert_eq!(
            meta.content_sha256.as_deref(),
            Some("abc123"),
            "the recorded digest must survive a stat blip"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_ignores_non_zim_files() {
        let dir = temp_dir("other");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        std::fs::write(dir.join("notes.txt"), b"hello").unwrap();
        std::fs::write(dir.join("partial.zimaa"), b"chunk").unwrap();

        let (added, _, _) = m.reconcile(&found(&dir));

        assert_eq!(added, vec!["alpha".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mixed-case file (`TINY.ZIM`): the stored `file_path` must be the real
    /// on-disk path — the old `format!("{name}.zim")` rebuild produced a
    /// nonexistent lowercase path on case-sensitive filesystems, leaving
    /// `file_size = 0` and an unopenable ZIM.
    #[tokio::test]
    async fn reconcile_mixed_case_real_path_and_openable() {
        let dir = temp_dir("mixedcase");
        let m = manager(&dir);
        std::fs::copy("tests/fixtures/tiny.zim", dir.join("TINY.ZIM")).unwrap();

        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert_eq!(added, vec!["TINY".to_string()]);
        assert!(removed.is_empty());
        assert!(changed.is_empty());
        let meta = m.get("TINY").unwrap();
        let real_len = std::fs::metadata(dir.join("TINY.ZIM")).unwrap().len();
        assert_eq!(meta.file_path, dir.join("TINY.ZIM").display().to_string());
        assert_eq!(meta.file_size, real_len);
        // The real on-disk path must be openable (the dead DB pool is never
        // touched by `open_zim`).
        assert!(m.open_zim("TINY").await.is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Extension-case rename (`alpha.zim` → `alpha.ZIM`): the key is the stem
    /// (unchanged), so this is a `changed` entry — `file_path` is updated to
    /// the real path and the existing index stays valid (same content).
    #[test]
    fn reconcile_extension_case_rename_updates_file_path() {
        let dir = temp_dir("extcase");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir));
        set_status(&m, "alpha", "ready");

        std::fs::rename(dir.join("alpha.zim"), dir.join("alpha.ZIM")).unwrap();
        let (added, removed, changed) = m.reconcile(&found(&dir));

        assert!(added.is_empty());
        assert!(removed.is_empty());
        assert_eq!(changed, vec!["alpha".to_string()]);
        let meta = m.get("alpha").unwrap();
        assert_eq!(meta.file_path, dir.join("alpha.ZIM").display().to_string());
        assert_eq!(meta.index_status, "ready");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn resync_skips_missing_dir() {
        let dir =
            std::env::temp_dir().join(format!("zimi-reconcile-{}-missing", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let m = manager(&dir); // dir does not exist
        let report = m.resync().await.unwrap();
        assert!(report.is_empty());
    }

    #[tokio::test]
    async fn resync_no_changes_is_noop() {
        let dir = temp_dir("noop");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir)); // populate cache only
                                   // An id-less cache entry is an UNPERSISTED stub — resync must
                                   // persist it (the stub-gap fix; see
                                   // resync_unpersisted_stub_attempts_persist). Simulate the DB
                                   // row existing (persist_to_db writes the id back) so this test
                                   // isolates the converged no-op: with nothing new on disk and
                                   // everything persisted, the resync must not touch the DB
                                   // (which would fail: the pool is unroutable) and report no
                                   // changes.
        m.cache.write().unwrap().get_mut("alpha").unwrap().id = Some(1);

        let report = m.resync().await.unwrap();
        assert!(report.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Step 5.6 (T9c): once the directory and cache are stable, repeated
    /// rescans must be cheap no-ops (snapshot early-out) and never touch the
    /// DB. The pool is unroutable, so any accidental DB write would panic.
    #[tokio::test]
    async fn resync_is_idempotent_repeated_noop() {
        let dir = temp_dir("idempotent");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir)); // seed the in-memory cache
                                   // Mark the entry persisted (id set): an id-less stub would
                                   // make the FIRST resync attempt the (failing) persist — the
                                   // stub-gap behavior pinned by
                                   // resync_unpersisted_stub_attempts_persist.
        m.cache.write().unwrap().get_mut("alpha").unwrap().id = Some(1);

        // First resync: populates the snapshot; reconcile finds no diff and
        // no unpersisted stub, so no DB writes occur.
        let r1 = m.resync().await.unwrap();
        // Second / third: snapshot matches → early-out, guaranteed no-ops.
        let r2 = m.resync().await.unwrap();
        let r3 = m.resync().await.unwrap();

        assert!(r1.is_empty(), "first resync should report nothing: {r1:?}");
        assert!(r2.is_empty(), "second resync should be a no-op: {r2:?}");
        assert!(r3.is_empty(), "third resync should be a no-op: {r3:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The stub-gap fix, observed at the resync boundary: a cache entry that
    /// never reached the DB (`id == None` — what `scan()` pre-populates at
    /// startup against a fresh or wiped `zims` table) must NOT be treated as
    /// "no change". Resync must attempt the persist; with the unroutable
    /// dead pool that attempt fails, which proves the DB path is reached
    /// (the pre-fix code returned a silent `Ok(vec![])` here). The row-level
    /// outcome (row created, id written back, second resync a no-op) is
    /// covered by the integration test
    /// `resync_persists_unpersisted_stubs_fresh_db`.
    #[tokio::test]
    async fn resync_unpersisted_stub_attempts_persist() {
        let dir = temp_dir("stubpersist");
        let m = manager(&dir);
        write_zim(&dir, "alpha", 100);
        m.reconcile(&found(&dir)); // stub with id = None (never persisted)

        let res = m.resync().await;
        assert!(
            res.is_err(),
            "an unpersisted stub must reach the persist path (dead pool ⇒ error)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── WI-38 (PERF-6): staleness predicate + LRU eviction ─────────────────

    #[test]
    fn handle_still_valid_matrix() {
        let t = SystemTime::UNIX_EPOCH;
        // Same (mtime, size) → still valid.
        assert!(handle_still_valid(Some(t), 100, Some(t), 100));
        // Size-only change → stale.
        assert!(!handle_still_valid(Some(t), 100, Some(t), 101));
        // mtime-only change → stale.
        assert!(!handle_still_valid(
            Some(t),
            100,
            Some(t + std::time::Duration::from_secs(1)),
            100
        ));
        // Both absent (None mtime, 0 size) → valid (matches the call sites
        // where a missing stat is normalized to None/0).
        assert!(handle_still_valid(None, 0, None, 0));
        // Present vs absent mtime → stale.
        assert!(!handle_still_valid(Some(t), 100, None, 100));
    }

    #[test]
    fn evict_lru_if_full_drops_min_last_access_at_capacity() {
        // Parse one real ZIM and share its Arc across every slot: the eviction
        // logic only inspects `last_access`, never the Zim itself.
        let zim =
            Arc::new(zim::Zim::new(Path::new("tests/fixtures/tiny.zim")).expect("tiny.zim parses"));
        let mut handles: HashMap<String, CachedZim> = HashMap::new();
        for i in 0..MAX_OPEN_ZIMS {
            handles.insert(
                format!("zim-{i}"),
                CachedZim {
                    zim: zim.clone(),
                    mtime: None,
                    size: 0,
                    last_access: AtomicU64::new(i as u64),
                    last_stat: AtomicU64::new(0),
                },
            );
        }
        // At capacity (== MAX_OPEN_ZIMS) → evict the min-`last_access` key.
        evict_lru_if_full(&mut handles);
        assert!(
            !handles.contains_key("zim-0"),
            "min-last_access key must be evicted at capacity"
        );
        assert_eq!(handles.len(), MAX_OPEN_ZIMS - 1);
        assert!(handles.contains_key("zim-1"));
        assert!(handles.contains_key(&format!("zim-{}", MAX_OPEN_ZIMS - 1)));

        // Below capacity → no eviction.
        evict_lru_if_full(&mut handles);
        assert_eq!(handles.len(), MAX_OPEN_ZIMS - 1);
    }

    #[tokio::test]
    async fn etag_from_metadata_reports_mtime_and_size() {
        let dir = temp_dir("etag");
        write_zim(&dir, "x", 5);
        let m = manager(&dir);
        m.scan().await.unwrap();
        let meta = m.get("x").expect("meta for a present ZIM");
        let md = std::fs::metadata(&meta.file_path).unwrap();
        let etag = etag_from_metadata(&md).expect("etag for a present ZIM");
        assert!(
            etag.ends_with("-5\""),
            "etag must carry the 5-byte size: {etag}"
        );
        assert!(etag.starts_with('"'), "strong tag is quoted: {etag}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── TESTS-M1 × SEC M3b: garbage isolation in the scan loop ─────────────

    /// A garbage `.zim` sitting in the ZIM directory must not kill the
    /// scan/reconcile loop.
    ///
    /// Observed behavior (pinned): the scan phase of resync
    /// (`discovery::scan_snapshot_blocking`, run via `spawn_blocking` by both
    /// `ZimManager::scan` and `resync`) is **stat-only** — it never parses
    /// file contents, so a garbage file is *enumerated* and stubbed (status
    /// `pending`), not skipped. The parse choke points for such a file are
    /// the open paths: `ZimManager::open_zim` (serving, tested here) and
    /// `index::open_zim_blocking` (indexing, tested in `index::tests`). Both
    /// must fail with a clean `Error::Zim` rather than panic, and the failed
    /// garbage open must not disturb the valid archive: it stays discovered
    /// and openable afterwards.
    #[tokio::test]
    async fn scan_survives_garbage_zim_keeps_valid_discovered() {
        let dir = temp_dir("garbage");
        std::fs::copy("tests/fixtures/tiny.zim", dir.join("good.zim")).unwrap();
        // Garbage: a zero-byte `.zim` (interrupted/poisoned swarm file).
        std::fs::write(dir.join("bad.zim"), b"").unwrap();

        let m = manager(&dir);
        // The scan/reconcile entry point must complete without panic...
        let names = m.scan().await.unwrap();
        // ...enumerating BOTH files (stat-only: the garbage file is stubbed
        // like any other and will be rejected later at open/index time — it
        // is not skipped by the scan itself).
        assert_eq!(
            names,
            vec!["bad".to_string(), "good".to_string()],
            "got: {names:?}"
        );
        // The valid ZIM is discovered with its real size...
        let good = m.get("good").unwrap();
        assert_eq!(
            good.file_size,
            std::fs::metadata(dir.join("good.zim")).unwrap().len(),
            "valid ZIM must be discovered with its real size"
        );

        // The parse choke point: the garbage file fails cleanly (Error::Zim),
        // never panicking...
        let res = m.open_zim("bad").await;
        assert!(res.is_err(), "garbage .zim must not open");
        let err = res.err().unwrap();
        assert!(matches!(err, Error::Zim(_)), "got: {err}");
        // ...and the valid ZIM stays openable afterwards (isolation).
        assert!(m.open_zim("good").await.is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// m4 (2026-09 review): malformed-shape coverage of the external
    /// `zim` crate's open path — the cheap stand-in for a fuzz harness.
    /// Each shape must fail with a clean `Error::Zim` (no panic/abort);
    /// a future cargo-fuzz corpus should seed from these same shapes.
    #[tokio::test]
    async fn open_zim_rejects_malformed_shapes_cleanly() {
        let full = std::fs::read("tests/fixtures/tiny.zim").unwrap();
        let shapes: Vec<(&str, Vec<u8>)> = vec![
            // 4 KiB of 0xFF: no valid header at all.
            ("ff", vec![0xffu8; 4096]),
            // A valid header + garbage body (the classic truncated/rewritten
            // swarm file: header looks right, the rest is noise).
            ("head", {
                let mut v = full[..full.len().min(64)].to_vec();
                v.extend(std::iter::repeat_n(0xa5u8, 8192));
                v
            }),
            // The valid archive cut mid-body.
            ("cut", full[..full.len() / 2].to_vec()),
            // One byte short of the valid archive (bad central-dir offset).
            ("short", full[..full.len() - 1].to_vec()),
        ];
        for (name, bytes) in shapes {
            let dir = temp_dir(&format!("malformed-{name}"));
            std::fs::write(dir.join("bad.zim"), &bytes).unwrap();
            let m = manager(&dir);
            m.scan().await.unwrap();
            let err = m
                .open_zim("bad")
                .await
                .err()
                .unwrap_or_else(|| panic!("shape {name:?} must not open"));
            assert!(
                matches!(err, Error::Zim(_)),
                "shape {name:?} must fail with Error::Zim, got: {err}"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Regression (HTTP cache poisoning): a ZIM file replaced in-place
    /// within the stat-TTL window must not be served through the
    /// pre-replacement handle by `open_zim_fresh` — the raw-content path
    /// emits a fresh-stat file ETag, so the handle must match the file's
    /// current (mtime, size) pair (a same-size rewrite keeps the size, so
    /// only the mtime catches it — pinned here with deterministic mtimes).
    /// The plain `open_zim` fast path is intentionally unchanged: its
    /// callers emit no ETag, so the TTL window there cannot poison a
    /// cache.
    #[tokio::test]
    async fn open_zim_fresh_detects_in_place_replace_within_stat_ttl() {
        let dir = temp_dir("etag-fresh");
        let m = manager(&dir);
        let path = dir.join("fresh.zim");
        let v1 = std::fs::read("tests/fixtures/tiny.zim").unwrap();

        // v1 on disk with a pinned past mtime (T1).
        std::fs::write(&path, &v1).unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(3_600))
            .unwrap();
        m.reconcile(&found(&dir));
        let h1 = m.open_zim("fresh").await.unwrap();

        // In-place replace: same bytes, same size, new mtime (T2) — the
        // rewrite-a-file scenario within the TTL window.
        std::fs::write(&path, &v1).unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(7_200))
            .unwrap();

        // `open_zim_fresh` re-stats: (mtime, size) changed → a fresh
        // handle, never the pre-replacement one.
        let h2 = m.open_zim_fresh("fresh").await.unwrap();
        assert!(
            !Arc::ptr_eq(&h2, &h1),
            "open_zim_fresh must re-open after an in-place replace (new mtime)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
