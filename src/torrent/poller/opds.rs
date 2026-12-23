//! OPDS catalog auto-update for the download poller.
//!
//! The pure OPDS parsing/fetching lives in `crate::torrent::opds`; this module
//! hosts only the poller's side of the feature — the periodic `opds_check`
//! (called from the poller's run loop every `OPDS_EVERY_N_TICKS` ticks) and
//! the DB queue insert — so the poller's method lives in the poller's own
//! directory.

use crate::db::Pool;
use crate::error::{Error, Result};
use crate::netguard::validate_download_url;
use crate::settings::SettingsCache;
use crate::torrent::opds::{
    cache_entries_from_feed, entries_to_feed, fetch_catalog, find_updates, OpdsEntry, OpdsUpdate,
    ZimDigest,
};

use super::DownloadPoller;

impl DownloadPoller {
    // ── OPDS auto-update ─────────────────────────────────────────────────────

    pub(super) async fn opds_check(&self) -> Result<()> {
        // Master switch (H2, 2026-09 review): read LIVE (a cheap RwLock read,
        // like `tick()`'s gate) so an operator toggle takes effect within
        // one check cycle. Load-bearing, not defense in depth: this method
        // runs on its own cadence (every `OPDS_EVERY_N_TICKS` ticks),
        // independently of `tick()`, so the tick gate alone would leave
        // OPDS auto-seeding running with the switch off.
        if !self.settings.torrent_enabled() {
            return Ok(());
        }
        // PERF-12: snapshot all poller settings once per opds_check.
        let p = self.settings.poller_params_snapshot();
        if !p.opds_auto_update {
            return Ok(());
        }
        let url = p.opds_url.clone();
        if url.is_empty() {
            return Ok(());
        }
        // SSRF guard: validate the OPDS URL before fetching, same rules as
        // direct downloads. Redirects are then followed manually with
        // per-hop validate + resolve + pin by `fetch_catalog` (SEC-1).
        let allow_private = p.allow_private_networks;
        validate_download_url(&url, allow_private)?;
        // Shared feed cache (2026-11 review, Arch m1 / Perf m3): the
        // `GET /catalog` browser and this auto-update check consume the
        // SAME multi-MB feed — reuse a fresh cached view (either side's
        // fetch) instead of fetching twice; publish the feed when WE are
        // the side that fetched. Worst-case feed staleness for the check
        // becomes the shared one-hour TTL when the browser populated the
        // cache just before a check cycle — accepted for a feed that
        // changes on the scale of days (2026-11 review decisions; the closed
        // plan that recorded them was removed from the tree).
        let feed: Vec<OpdsEntry> = match self.feed_cache.fresh(&url) {
            Some((cached, _)) => entries_to_feed(&cached),
            None => {
                let fetched = fetch_catalog(&self.settings, &url).await?;
                // Publish under the same `Arc` `FeedCache::fresh` hands
                // out (Perf P4, 2026-12): a warm browser hit clones the
                // pointer, not the entry list.
                self.feed_cache
                    .store(&url, std::sync::Arc::new(cache_entries_from_feed(&fetched)));
                fetched
            }
        };
        let local = self.zims.list_name_dates();
        let updates = find_updates(&feed, &local);
        // `.meta4` updates (the Kiwix v2 feed's acquisition links) are
        // resolved to direct `.zim` mirror URLs BEFORE queueing — the row
        // then carries the mirror URL (the direct-download path) plus the
        // metalink's sha-256 claim. P1 (2026-12): an update that already
        // has a live queue row is excluded BEFORE its metalink fetch —
        // the previous cycle already resolved + queued it, so re-fetching
        // the metalink every pass was pure waste (see the
        // `resolve_meta4_updates` doc). The remaining fetches run at
        // bounded concurrency (4).
        let updates = resolve_meta4_updates(&self.db, &self.settings, &updates, &[]).await;
        queue_opds_updates(&self.db, &updates).await
    }
}

/// Resolve the `.meta4` updates in `updates` to direct `.zim` mirror URLs.
///
/// **P1 (perf, 2026-12) — no re-fetch for already-queued updates.** An
/// update with a LIVE `downloads` row (queued/downloading — the shared
/// predicate [`update_has_live_row`], the SAME one `queue_opds_updates`
/// applies as its first line) is excluded BEFORE its metalink is fetched:
/// the previous cycle already resolved + queued it, and the row is keyed
/// on the RESOLVED mirror URL (the row's `url` column never carries the
/// `.meta4` URL), so a feed where several entries are metalinks used to
/// re-fetch + re-parse the same metalinks every pass for downloads that
/// were already in flight. Everything the pre-fetch filter drops would be
/// skipped by `queue_opds_updates` anyway (its first line after
/// resolution, or the `uq_downloads_active_name` 23505 path), so queueing
/// outcomes are unchanged — only the wasted fetches go away.
///
/// **Bounded concurrency.** The remaining metalink fetches run under a
/// `tokio::sync::Semaphore` (4 permits — the repo's bulk-fetch idiom,
/// `src/zim/index.rs`) instead of the old sequential await-all, so a
/// pass with several new metalinks no longer serializes their round
/// trips.
///
/// `host_pins` is the netguard test seam (see `follow_pinned_get`):
/// production passes `&[]` (real DNS); tests map a fake hostname onto a
/// local wiremock socket.
///
/// Success: the update's `download_url` becomes the mirror URL and its
/// `digest` becomes the metalink's sha-256 claim when present (the
/// metalink claim OVERRIDES any feed-declared digest — the metalink is the
/// publisher's own document for that exact file). Failure: a
/// `tracing::warn!` and the update is SKIPPED (dropped) — one broken
/// metalink must not fail the whole check.
async fn resolve_meta4_updates(
    db: &Pool,
    settings: &SettingsCache,
    updates: &[OpdsUpdate],
    host_pins: &[(String, std::net::SocketAddr)],
) -> Vec<OpdsUpdate> {
    let settings = settings.clone();
    let provider: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
        std::sync::Arc::new(move || settings.downloads_allow_private_networks());

    // P1 pre-fetch dedup: only `.meta4` updates pay a fetch cost, so only
    // they are checked (plain updates pass through untouched — no DB
    // query for them).
    let mut to_resolve: Vec<(usize, OpdsUpdate)> = Vec::new();
    for (i, u) in updates.iter().enumerate() {
        if !crate::torrent::metalink::is_meta4_url(&u.download_url) {
            continue;
        }
        match update_has_live_row(db, u).await {
            Ok(true) => {
                continue; // already queued — no metalink fetch this cycle
            }
            Ok(false) => {}
            Err(e) => {
                // The live-row check is a PERF optimization, not a safety
                // gate: on a DB failure, assume NOT queued — the fetch +
                // `queue_opds_updates`' own check still arbitrate.
                tracing::warn!(
                    "OPDS auto-update: live-row check failed for {}: {e}; \
                     assuming not queued (the fetch and queue_opds_updates' \
                     own check still arbitrate)",
                    u.download_url
                );
            }
        }
        to_resolve.push((i, u.clone()));
    }

    // Bounded-concurrency metalink fetches (see fn doc).
    const METALINK_MAX_CONCURRENCY: usize = 4;
    let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(METALINK_MAX_CONCURRENCY));
    let mut handles = Vec::with_capacity(to_resolve.len());
    for (_i, u) in to_resolve.iter() {
        let permit = semaphore.clone();
        let u = u.clone();
        let provider = provider.clone();
        let pins = host_pins.to_vec();
        handles.push(tokio::spawn(async move {
            let _permit = permit.acquire_owned().await;
            crate::torrent::metalink::resolve_metalink_pinned(&u.download_url, &provider, &pins)
                .await
        }));
    }

    // Collect into input-position slots (spawn order == `to_resolve`
    // order); a panicked fetch task drops its update the same way a
    // resolve failure does.
    let mut slots: Vec<Option<std::result::Result<crate::torrent::metalink::MetalinkInfo, Error>>> =
        (0..updates.len()).map(|_| None).collect();
    for (k, handle) in handles.into_iter().enumerate() {
        let i = to_resolve[k].0;
        match handle.await {
            Ok(res) => slots[i] = Some(res),
            Err(join_err) => {
                tracing::warn!(
                    "OPDS auto-update: metalink fetch task panicked for \
                     {}: {join_err}; skipping this update",
                    to_resolve[k].1.download_url
                );
            }
        }
    }

    let mut resolved = Vec::with_capacity(updates.len());
    for (i, u) in updates.iter().enumerate() {
        if !crate::torrent::metalink::is_meta4_url(&u.download_url) {
            resolved.push(u.clone());
            continue;
        }
        match &slots[i] {
            // P1-excluded (already queued) — dropped, same shape as a
            // resolve failure: `queue_opds_updates` would have skipped it
            // anyway.
            None => continue,
            Some(Ok(info)) => {
                let mut u = u.clone();
                u.download_url = info.best_url.clone();
                if let Some(sha256) = info.sha256.clone() {
                    u.digest = Some(ZimDigest { value: sha256 });
                }
                resolved.push(u);
            }
            Some(Err(e)) => {
                tracing::warn!(
                    "OPDS auto-update: metalink resolve failed for {} ({} → {}): {e}; \
                     skipping this update",
                    u.download_url,
                    u.local_name,
                    u.catalog_name
                );
            }
        }
    }
    resolved
}

/// The single home of the OPDS auto-update "live `downloads` row" dedup
/// predicate (P1, 2026-12): the update is already in flight iff a row
/// with status `queued` or `downloading` carries EITHER the update's
/// download URL OR its B1 row name (`{catalog_name}.zim`).
///
/// Both keys are needed because an OPDS-queued METALINK row is keyed on
/// the RESOLVED mirror URL — the row's `url` column never carries the
/// `.meta4` URL, so the URL key alone (the pre-P1 inline B10 line) could
/// not see an already-queued `.meta4` update BEFORE resolution, which is
/// exactly when `resolve_meta4_updates`' pre-fetch filter needs it. The
/// name key matches because `queue_opds_updates` writes
/// `name = {catalog_name}.zim` regardless of source shape. Terminal rows
/// are history, not dedup — the version-key doc on
/// [`queue_opds_updates`] explains why a `complete`/`error`/`cancelled`
/// row never blocks a re-queue.
///
/// Soundness: every row this predicate matches would be skipped by
/// [`queue_opds_updates`] anyway (its own first line after resolution,
/// or the `uq_downloads_active_name` 23505 path when the row is
/// name-keyed-only), so applying the predicate earlier changes no
/// queueing outcome — it only saves the metalink fetch.
async fn update_has_live_row(db: &Pool, u: &OpdsUpdate) -> Result<bool> {
    let row_name = format!("{}.zim", u.catalog_name);
    let live: Option<i32> = crate::db::raw::fetch_scalar_optional(
        db,
        "SELECT id FROM downloads \
         WHERE status IN ($2, $3) AND (url = $1 OR name = $4) \
         LIMIT 1",
        |q| {
            q.bind(&u.download_url)
                .bind(crate::torrent::DownloadStatus::Queued.as_str())
                .bind(crate::torrent::DownloadStatus::Downloading.as_str())
                .bind(&row_name)
        },
    )
    .await?;
    Ok(live.is_some())
}

/// Queue OPDS auto-updates (TEST-5 seam, extracted from
/// [`DownloadPoller::opds_check`]).
///
/// Version-key semantics (SEC content integrity): a URL is skipped only
/// while a row for it is LIVE (`queued`/`downloading`). Terminal rows
/// (`complete`/`seeding`) are history, not dedup — they skip only when they
/// MATCH the catalog's CURRENT digest claim:
/// - the catalog declares digest D: skip iff some terminal row recorded
///   `sha256 = D` (this exact version is already installed). A different
///   (or newly declared) digest is a NEW version, not a violation: the old
///   row stays as history and a fresh `queued` row is inserted carrying the
///   new claim, which the direct-download finalize path verifies against.
/// - the catalog declares nothing (the current Kiwix catalog shape): the
///   legacy status-based skip applies — any terminal row means the current
///   file is the one we installed.
///
/// Each inserted row records `sha256 = <normalized catalog claim>` (NULL
/// when the source declared nothing), so the settled row doubles as the
/// provenance/version record for that URL.
///
/// Row-name shape (B1): the `name` column carries `{catalog_name}.zim`
/// (the catalog stem documented on [`OpdsUpdate`] plus the `.zim`
/// extension). The extension is load-bearing: the poller stages
/// `zim_dir/{name}.part` and the finalize path installs
/// `zim_dir/{part.file_stem()}` — a bare-stem row would install an
/// extensionless file that the `.zim`-extension-only library scanner never
/// registers (and the auto-index's `index_zims(Some(name))` lookup would
/// miss it). The `{catalog_name}.zim` shape also makes the row's dedup key
/// identical to a plain-URL row's for the same ZIM, so `uq_downloads_active_name`
/// dedups the two sources (one live row instead of two).
///
/// Loopback URLs never reach here — the SSRF gate in `opds_check`
/// (`validate_download_url`) fires first.
async fn queue_opds_updates(db: &Pool, updates: &[OpdsUpdate]) -> Result<()> {
    if updates.is_empty() {
        return Ok(());
    }
    for u in updates {
        // First line (B10 + P1): the update is already in flight — a
        // LIVE row (queued/downloading) keyed on the update's URL OR its
        // B1 row name — means never re-queue it. The shared predicate
        // [`update_has_live_row`] is the single home of this check (P1,
        // 2026-12): the name key is what lets the pre-fetch filter in
        // `resolve_meta4_updates` see an already-queued METALINK update
        // (whose row is keyed on the resolved mirror URL), so the two
        // sites cannot diverge.
        if update_has_live_row(db, u).await? {
            continue;
        }
        // Second line (version key): does the terminal history for this URL
        // already match the catalog's CURRENT claim?
        let terminal: Vec<Option<String>> = crate::db::raw::fetch_scalar_all(
            db,
            "SELECT sha256 FROM downloads WHERE url = $1 \
             AND status IN ($2, $3)",
            |q| {
                q.bind(&u.download_url)
                    .bind(crate::torrent::DownloadStatus::Complete.as_str())
                    .bind(crate::torrent::DownloadStatus::Seeding.as_str())
            },
        )
        .await?;
        let claim: Option<String> = u.digest.as_ref().map(|d| d.value.clone());
        let matches_current = match claim.as_deref() {
            Some(c) => terminal.iter().any(|d| d.as_deref() == Some(c)),
            None => !terminal.is_empty(),
        };
        if matches_current {
            continue;
        }
        // B1: row `name` = `{catalog_name}.zim` (see the fn doc for the
        // extension-space rationale). The guards above are URL-keyed, so
        // this only changes the dedup key + the staged file name.
        let row_name = format!("{}.zim", u.catalog_name);
        match crate::db::raw::execute(
            db,
            "INSERT INTO downloads (name, url, status, sha256) VALUES ($1, $2, $3, $4)",
            |q| {
                q.bind(&row_name)
                    .bind(&u.download_url)
                    .bind(crate::torrent::DownloadStatus::Queued.as_str())
                    .bind(&claim)
            },
        )
        .await
        {
            Ok(_) => {}
            // 23505 unique_violation (concurrent insert, e.g. manual POST
            // /downloads) — safe to skip.
            Err(Error::Database(e)) if crate::db::collections::is_unique_violation(&e) => {
                continue;
            }
            Err(e) => return Err(e),
        }
        tracing::info!(
            "OPDS: queued auto-update for {} → {} ({}) digest={}",
            u.local_name,
            u.catalog_name,
            u.download_url,
            claim.as_deref().unwrap_or("<none declared>")
        );
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{queue_opds_updates, resolve_meta4_updates, DownloadPoller, OpdsUpdate};
    use crate::settings::{KEY_TORRENT_AUTO_UPDATE, KEY_TORRENT_OPDS_URL};
    use crate::torrent::opds::ZimDigest;
    use crate::torrent::poller::test_pool;

    /// A normalized 64-char lowercase hex claim for tests.
    fn digest(s: &str) -> ZimDigest {
        ZimDigest { value: s.into() }
    }

    /// Seeded-default settings over the test pool (the in-memory map is
    /// the live view; no DB writes are issued by the cache itself here).
    fn test_settings(pool: &crate::db::Pool) -> crate::settings::SettingsCache {
        crate::settings::SettingsCache::new_with_map(
            pool.clone(),
            crate::settings::default_settings(),
            std::collections::HashMap::new(),
        )
    }

    /// A minimal valid metalink XML body (one absolute mirror + the
    /// sha-256 claim) — the shape `resolve_metalink` must understand.
    fn metalink_xml(file_name: &str, claim: &str, mirror: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="{file_name}">
    <hash type="sha-256">{claim}</hash>
    <url priority="1">{mirror}</url>
  </file>
</metalink>"#
        )
    }

    /// A normalized 64-char lowercase hex claim for tests (64 × `a`).
    const DIGEST_OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    /// TEST-5: wiremock binds 127.0.0.1 and netguard hard-blocks loopback,
    /// so a loopback OPDS URL must be rejected by the SSRF gate BEFORE any
    /// HTTP I/O (DB-less: the dead pool never gets used).
    #[tokio::test]
    async fn opds_check_rejects_loopback_url_before_http() {
        use wiremock::MockServer;
        let server = MockServer::start().await;
        let pool = crate::testing::dead_pool();
        let mut map = crate::settings::default_settings();
        // The H2 opt-in default is `false` — enable the master switch so the
        // test reaches the SSRF gate under test instead of the master-switch
        // early-return.
        map.insert(
            crate::settings::KEY_TORRENT_ENABLED.into(),
            serde_json::json!(true),
        );
        map.insert(KEY_TORRENT_AUTO_UPDATE.into(), serde_json::json!(true));
        map.insert(KEY_TORRENT_OPDS_URL.into(), serde_json::json!(server.uri()));
        let settings = crate::settings::SettingsCache::new_with_map(
            pool.clone(),
            map,
            std::collections::HashMap::new(),
        );
        let tmp = tempfile::tempdir().unwrap();
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());
        let poller = DownloadPoller::new(
            pool.clone(),
            pool,
            settings,
            zims,
            std::sync::Arc::new(crate::torrent::opds::FeedCache::new()),
            crate::torrent::QbitClientCache::new(),
            crate::torrent::QbitEnv {
                url: None,
                username: String::new(),
                password: String::new(),
            },
            super::super::tests::test_dsn(),
        );
        poller
            .opds_check()
            .await
            .expect_err("loopback OPDS URL must be rejected by the SSRF gate");
        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "SSRF gate must fire before any HTTP I/O"
        );
    }

    /// T1 (2026-11 review): the warm-cache branch of `opds_check` — when
    /// the shared feed cache (`torrent::opds::FeedCache`, the same `Arc`
    /// the `GET /catalog` handler publishes into) already holds a fresh
    /// view for the configured URL, the check reuses the cached entries
    /// and performs **NO** HTTP request; only a cold cache reaches
    /// `fetch_catalog`. This branch was untested until T1.
    ///
    /// Regression proof for "warm ⇒ no fetch": the configured URL is a
    /// PUBLIC IP literal (`http://93.184.216.34/opds` — example.com's
    /// address). It passes `validate_download_url`'s SSRF gate WITHOUT any
    /// DNS lookup (IP-literal hosts are range-checked directly by
    /// `assert_host_not_blocked`) and is not loopback — so any HTTP this
    /// test could trigger would be a *real* GET at that public host on
    /// port 80. That path is not an OPDS feed (`GET http://example.com/opds`
    /// returns HTTP 404, verified from this host's network, 2026-11), and
    /// `fetch_catalog`'s non-2xx guard turns a non-2xx response into an
    /// `Error::Http` (→ 502 "upstream request failed"); on networks where
    /// the raw IP literal is unreachable at all, the reqwest connection
    /// failure surfaces the same way via `Error::Http`. Either failure
    /// mode makes `opds_check()` return `Err(...)` — so `Ok(())` below is
    /// achievable ONLY through the cache-hit branch. If a future change
    /// made the warm path refetch (or bypassed the cache), this test
    /// would fail (or at least perform real network I/O on every run) —
    /// which is why there is deliberately NO contrasting cold-cache test
    /// against this URL.
    ///
    /// Empty `ZimManager` tempdir → no local ZIMs → `find_updates`
    /// produces nothing → `queue_opds_updates` early-returns Ok without
    /// touching the DB, so the test runs DB-less (`dead_pool`).
    #[tokio::test]
    async fn opds_check_warm_feed_cache_skips_fetch() {
        const URL: &str = "http://93.184.216.34/opds";
        let pool = crate::testing::dead_pool();
        let mut map = crate::settings::default_settings();
        // Pass every early-return gate in `opds_check` (master switch,
        // auto-update opt-in, non-empty URL) so the check REACHES the
        // shared feed cache. `downloads.allow_private_networks` stays at
        // its seed default `false`.
        map.insert(
            crate::settings::KEY_TORRENT_ENABLED.into(),
            serde_json::json!(true),
        );
        map.insert(KEY_TORRENT_AUTO_UPDATE.into(), serde_json::json!(true));
        map.insert(KEY_TORRENT_OPDS_URL.into(), serde_json::json!(URL));
        let settings = crate::settings::SettingsCache::new_with_map(
            pool.clone(),
            map,
            std::collections::HashMap::new(),
        );

        // Warm the shared cache the way a just-served `GET /catalog` (or a
        // prior poller cycle) would: production shares ONE
        // `Arc<FeedCache>` between the catalog handler and the poller
        // (`AppState.feed_cache`, wired in `main.rs`).
        let feed_cache = std::sync::Arc::new(crate::torrent::opds::FeedCache::new());
        feed_cache.store(
            URL,
            std::sync::Arc::new(vec![crate::torrent::opds::CachedCatalogEntry {
                name: "wikipedia_en_all_maxi_2024-06".into(),
                title: Some("Wikipedia EN".into()),
                updated: Some("2024-07-02T10:00:00Z".into()),
                summary: None,
                language: None,
                author: None,
                publisher: None,
                issued: None,
                download_url:
                    "https://download.kiwix.org/zim/wikipedia/wikipedia_en_all_maxi_2024-06.zim"
                        .into(),
                digest: None,
            }]),
        );

        let tmp = tempfile::tempdir().unwrap();
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());
        let poller = DownloadPoller::new(
            pool.clone(),
            pool,
            settings,
            zims,
            feed_cache,
            crate::torrent::QbitClientCache::new(),
            crate::torrent::QbitEnv {
                url: None,
                username: String::new(),
                password: String::new(),
            },
            super::super::tests::test_dsn(),
        );

        // `Ok(())` is only reachable via the cache-hit branch (see the
        // regression proof above) — no HTTP, no DB.
        poller
            .opds_check()
            .await
            .expect("warm feed cache must serve the check without any HTTP");
    }

    /// TEST-5 (CI-DB): B10 guard — an update whose URL already has a queued
    /// row is skipped; a new URL is inserted as `queued`.
    #[tokio::test]
    async fn queue_opds_updates_queues_new_skips_pending() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let x = "http://it.example/x.zim";
        let y = "http://it.example/y.zim";
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url IN ($1, $2)", |q| {
            q.bind(x).bind(y)
        })
        .await
        .unwrap();
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status) VALUES ('it-x', $1, 'queued')",
            |q| q.bind(x),
        )
        .await
        .unwrap();

        let updates = vec![
            OpdsUpdate {
                local_name: "x".into(),
                catalog_name: "x2".into(),
                title: None,
                download_url: x.into(),
                digest: None,
            },
            OpdsUpdate {
                local_name: "y".into(),
                catalog_name: "y2".into(),
                title: None,
                download_url: y.into(),
                digest: None,
            },
        ];
        queue_opds_updates(&pool, &updates)
            .await
            .expect("queueing runs");

        let x_count: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM downloads WHERE url = $1",
            |q| q.bind(x),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(x_count, 1, "B10 guard: pending URL must not be re-queued");
        let y_status: Option<String> = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT status FROM downloads WHERE url = $1",
            |q| q.bind(y),
        )
        .await
        .unwrap();
        assert_eq!(
            y_status.as_deref(),
            Some("queued"),
            "new URL must be queued exactly once"
        );

        // B1: the queued row's `name` carries the `.zim` extension
        // (`{catalog_name}.zim`) — the extension space the staged
        // `.{name}.part` → installed `.{stem}.zim` file path (and the
        // library scanner) requires.
        let y_name: Option<String> = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT name FROM downloads WHERE url = $1",
            |q| q.bind(y),
        )
        .await
        .unwrap();
        assert_eq!(
            y_name.as_deref(),
            Some("y2.zim"),
            "B1: the queued row name is catalog_name + .zim"
        );

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url IN ($1, $2)", |q| {
            q.bind(x).bind(y)
        })
        .await
        .unwrap();
    }

    /// Version-key (CI-DB): a `complete` row whose recorded digest EQUALS the
    /// catalog's current claim means this exact version is already installed
    /// → the URL is skipped (no re-queue, no duplicate row).
    #[tokio::test]
    async fn queue_opds_updates_skips_complete_row_matching_claim() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let x = "http://it.example/vk-match.zim";
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status, sha256) \
             VALUES ('vk-match', $1, 'complete', $2)",
            |q| q.bind(x).bind(DIGEST_OLD),
        )
        .await
        .unwrap();

        queue_opds_updates(
            &pool,
            &[OpdsUpdate {
                local_name: "m".into(),
                catalog_name: "m2".into(),
                title: None,
                download_url: x.into(),
                digest: Some(digest(DIGEST_OLD)),
            }],
        )
        .await
        .expect("queueing runs");

        let count: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM downloads WHERE url = $1",
            |q| q.bind(x),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(count, 1, "matching digest ⇒ already installed ⇒ skip");

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
    }

    /// Version-key (CI-DB): a `complete` row with a DIFFERENT digest than the
    /// catalog's current claim is a NEW version, not a violation — a fresh
    /// `queued` row is inserted carrying the NEW claim, and the old row stays
    /// untouched as history.
    #[tokio::test]
    async fn queue_opds_updates_requeues_when_claim_changes() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let x = "http://it.example/vk-change.zim";
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status, sha256) \
             VALUES ('vk-change', $1, 'complete', $2)",
            |q| q.bind(x).bind(DIGEST_OLD),
        )
        .await
        .unwrap();

        let new_claim = digest(&"b".repeat(64));
        queue_opds_updates(
            &pool,
            &[OpdsUpdate {
                local_name: "c".into(),
                catalog_name: "c2".into(),
                title: None,
                download_url: x.into(),
                digest: Some(new_claim.clone()),
            }],
        )
        .await
        .expect("queueing runs");

        let count: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM downloads WHERE url = $1 AND status = 'queued'",
            |q| q.bind(x),
        )
        .await
        .expect("count new rows")
        .unwrap();
        let (new_status, new_sha): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, sha256 FROM downloads WHERE url = $1 AND status = 'queued'",
            |q| q.bind(x),
        )
        .await
        .expect("read new row")
        .expect("a fresh queued row must exist for the new claim");
        assert_eq!(count, 1);
        assert_eq!(new_status, "queued");
        assert_eq!(
            new_sha.as_deref(),
            Some(new_claim.value.as_str()),
            "the new row must carry the catalog's current claim"
        );
        // The old completed row is preserved as history.
        let old: Option<(String, Option<String>)> = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, sha256 FROM downloads \
             WHERE url = $1 AND status = 'complete'",
            |q| q.bind(x),
        )
        .await
        .expect("read old row");
        assert_eq!(old, Some(("complete".into(), Some(DIGEST_OLD.into()))));

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
    }

    /// Version-key (CI-DB): a `complete` row with NO recorded claim (the URL
    /// was fetched before the catalog started declaring digests) must be
    /// re-queued once the catalog declares one — the claim was never
    /// verified for that install.
    #[tokio::test]
    async fn queue_opds_updates_requeues_unclaimed_row_when_claim_appears() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let x = "http://it.example/vk-appear.zim";
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status) VALUES ('vk-appear', $1, 'complete')",
            |q| q.bind(x),
        )
        .await
        .unwrap();

        queue_opds_updates(
            &pool,
            &[OpdsUpdate {
                local_name: "a".into(),
                catalog_name: "a2".into(),
                title: None,
                download_url: x.into(),
                digest: Some(digest(DIGEST_OLD)),
            }],
        )
        .await
        .expect("queueing runs");

        let count: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM downloads WHERE url = $1 AND status = 'queued'",
            |q| q.bind(x),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(count, 1, "unclaimed history + new claim ⇒ re-queue");

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
    }

    /// Version-key (CI-DB): when the catalog declares NOTHING (the current
    /// Kiwix catalog shape), the legacy status-based dedup applies — a
    /// `complete` row (claim or not) still skips the URL, preserving the
    /// pre-digest behavior for digest-less sources.
    #[tokio::test]
    async fn queue_opds_updates_undeclared_claim_keeps_status_dedup() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let x = "http://it.example/vk-legacy.zim";
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status) VALUES ('vk-legacy', $1, 'complete')",
            |q| q.bind(x),
        )
        .await
        .unwrap();

        queue_opds_updates(
            &pool,
            &[OpdsUpdate {
                local_name: "l".into(),
                catalog_name: "l2".into(),
                title: None,
                download_url: x.into(),
                digest: None,
            }],
        )
        .await
        .expect("queueing runs");

        let count: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM downloads WHERE url = $1",
            |q| q.bind(x),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(count, 1, "digest-less catalog + complete row ⇒ legacy skip");

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(x))
            .await
            .unwrap();
    }

    /// P1 (2026-12) + Y2: an `.meta4` update whose ZIM already has a LIVE
    /// `downloads` row is excluded BEFORE its metalink fetch — wiremock
    /// receives ZERO requests for it. Both dedup keys of
    /// [`super::update_has_live_row`] are exercised:
    /// - `a` (production shape): the row's `url` column carries the
    ///   RESOLVED mirror URL and `name` the B1 row name — the `.meta4`
    ///   URL never appears in the row, so only the NAME key can match
    ///   pre-resolution;
    /// - `b` (URL key): the `.meta4` URL itself in `downloads.url` (a row
    ///   keyed on the `.meta4` URL — e.g. from before the mirror-URL
    ///   convention).
    /// The un-queued control update in the same call IS fetched +
    /// resolved — the filter is dedup, not a blanket skip.
    #[tokio::test]
    async fn resolve_meta4_updates_excludes_already_queued_updates_without_fetch() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let claim_c = "c".repeat(64);
        Mock::given(method("GET"))
            .and(path("/c.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metalink_xml(
                "c.zim",
                &claim_c,
                "http://mirror.example/c.zim",
            )))
            .mount(&server)
            .await;
        // No mock for /a.zim.meta4 or /b.zim.meta4 — any request to them
        // would be a P1 regression (fetching an already-queued update).

        let port = server.address().port();
        let a_meta4 = format!("http://testhost:{port}/a.zim.meta4");
        let b_meta4 = format!("http://testhost:{port}/b.zim.meta4");
        let c_meta4 = format!("http://testhost:{port}/c.zim.meta4");

        // Clean slate + the two already-queued rows (one per dedup key).
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE name IN ($1, $2) OR url IN ($3, $4)",
            |q| {
                q.bind("a.zim")
                    .bind("b-urlkey-row")
                    .bind("http://mirror.example/a.zim")
                    .bind(&b_meta4)
            },
        )
        .await
        .unwrap();
        // `a`: production shape — url = the resolved mirror URL, name =
        // the B1 row name (the `.meta4` URL never appears in the row).
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status) \
             VALUES ('a.zim', 'http://mirror.example/a.zim', 'queued')",
            |q| q,
        )
        .await
        .unwrap();
        // `b`: the `.meta4` URL itself in `downloads.url` (the URL-key
        // branch — the row's name deliberately does NOT match
        // `{catalog_name}.zim`, so only the URL key can match).
        crate::db::raw::execute(
            &pool,
            "INSERT INTO downloads (name, url, status) \
             VALUES ('b-urlkey-row', $1, 'queued')",
            |q| q.bind(&b_meta4),
        )
        .await
        .unwrap();

        let updates = vec![
            OpdsUpdate {
                local_name: "a".into(),
                catalog_name: "a".into(),
                title: None,
                download_url: a_meta4,
                digest: None,
            },
            OpdsUpdate {
                local_name: "b".into(),
                catalog_name: "b".into(),
                title: None,
                download_url: b_meta4.clone(),
                digest: None,
            },
            OpdsUpdate {
                local_name: "c".into(),
                catalog_name: "c".into(),
                title: None,
                download_url: c_meta4,
                digest: None,
            },
        ];

        let pins = [("testhost".to_string(), *server.address())];
        let resolved = resolve_meta4_updates(&pool, &test_settings(&pool), &updates, &pins).await;

        // Only the control update survives, resolved to its mirror with
        // the metalink's claim.
        assert_eq!(resolved.len(), 1, "only the un-queued update may remain");
        assert_eq!(resolved[0].download_url, "http://mirror.example/c.zim");
        assert_eq!(
            resolved[0].digest.as_ref().map(|d| d.value.as_str()),
            Some(claim_c.as_str())
        );
        // The settled P1 proof: exactly ONE request, for the control
        // update's metalink — the already-queued ones were never fetched.
        let reqs = server.received_requests().await.unwrap_or_default();
        assert_eq!(reqs.len(), 1, "already-queued updates must not be fetched");
        assert_eq!(reqs[0].url.path(), "/c.zim.meta4");

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE name IN ($1, $2) OR url = $3",
            |q| q.bind("a.zim").bind("b-urlkey-row").bind(&b_meta4),
        )
        .await
        .unwrap();
    }

    /// Y2 (2026-12): a BROKEN metalink (the fetch 404s) is dropped with a
    /// warn — it must NOT fail the whole pass: the valid updates around
    /// it are still resolved (in input order) and `queue_opds_updates`
    /// queues them (row claim = the metalink's sha-256, row name = the B1
    /// shape, row url = the direct mirror).
    ///
    /// Y2(a) claim-override pinned here too: update "one" carries a
    /// feed-declared digest that DIFFERS from its metalink's sha-256
    /// claim — the metalink claim WINS in the resolved update and in the
    /// queued row (`downloads.sha256`) (settled production semantics:
    /// `resolve_meta4_updates` overwrites `u.digest` whenever the
    /// resolved metalink carries a sha-256).
    #[tokio::test]
    async fn resolve_meta4_updates_broken_metalink_does_not_poison_the_pass() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let claim_one = "1".repeat(64);
        let claim_two = "2".repeat(64);
        // The broken update's metalink gets NO mock → wiremock's default
        // 404 response (the "broken metalink" scenario).
        Mock::given(method("GET"))
            .and(path("/one.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metalink_xml(
                "one.zim",
                &claim_one,
                "http://mirror.example/one.zim",
            )))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/two.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metalink_xml(
                "two.zim",
                &claim_two,
                "http://mirror.example/two.zim",
            )))
            .mount(&server)
            .await;

        let port = server.address().port();
        let plain_url = "http://it.example/plain.zim";
        let one_url = "http://mirror.example/one.zim";
        let two_url = "http://mirror.example/two.zim";
        let updates = vec![
            // Plain (non-`.meta4`) update — passes through untouched
            // (no fetch, no live-row DB check).
            OpdsUpdate {
                local_name: "plain".into(),
                catalog_name: "plain".into(),
                title: None,
                download_url: plain_url.into(),
                digest: None,
            },
            OpdsUpdate {
                local_name: "bad".into(),
                catalog_name: "bad".into(),
                title: None,
                download_url: format!("http://testhost:{port}/bad.zim.meta4"),
                digest: None,
            },
            OpdsUpdate {
                local_name: "one".into(),
                catalog_name: "one".into(),
                title: None,
                download_url: format!("http://testhost:{port}/one.zim.meta4"),
                // Y2(a) claim-override input: the feed declares its OWN
                // digest (all-"f"), which DIFFERS from the metalink's
                // sha-256 claim (`claim_one`). SETTLED BEHAVIOR pinned
                // below: when the metalink carries a sha-256 claim it
                // OVERRIDES the feed digest (the queued row's claim is the
                // metalink's, not the feed's); a metalink WITHOUT a claim
                // would leave the feed digest in place.
                digest: Some(digest(&"f".repeat(64))),
            },
            OpdsUpdate {
                local_name: "two".into(),
                catalog_name: "two".into(),
                title: None,
                download_url: format!("http://testhost:{port}/two.zim.meta4"),
                digest: None,
            },
        ];

        // Clean slate for the queueing assertions below.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url IN ($1, $2, $3)",
            |q| q.bind(plain_url).bind(one_url).bind(two_url),
        )
        .await
        .unwrap();

        let pins = [("testhost".to_string(), *server.address())];
        let resolved = resolve_meta4_updates(&pool, &test_settings(&pool), &updates, &pins).await;

        // The broken update is dropped; the other three survive IN INPUT
        // ORDER (the positional merge under concurrency).
        assert_eq!(
            resolved.len(),
            3,
            "the broken update is dropped, the rest survive"
        );
        assert_eq!(resolved[0].download_url, plain_url);
        assert_eq!(resolved[1].download_url, one_url);
        assert_eq!(
            resolved[1].digest.as_ref().map(|d| d.value.as_str()),
            Some(claim_one.as_str())
        );
        assert_eq!(resolved[2].download_url, two_url);

        // ...and `queue_opds_updates` queues the survivors — one row
        // each, carrying the metalink's claim + the B1 row name.
        queue_opds_updates(&pool, &resolved)
            .await
            .expect("queueing runs");
        for (url, name, claim) in [
            (plain_url, "plain.zim", None::<&str>),
            (one_url, "one.zim", Some(claim_one.as_str())),
            (two_url, "two.zim", Some(claim_two.as_str())),
        ] {
            let (row_name, row_claim): (String, Option<String>) = crate::db::raw::fetch_optional(
                &pool,
                "SELECT name, sha256 FROM downloads \
                     WHERE url = $1 AND status = 'queued'",
                |q| q.bind(url),
            )
            .await
            .expect("read row")
            .unwrap_or_else(|| panic!("a queued row for {url}"));
            assert_eq!(row_name, name, "B1 row name for {url}");
            assert_eq!(row_claim.as_deref(), claim, "claim for {url}");
        }

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url IN ($1, $2, $3)",
            |q| q.bind(plain_url).bind(one_url).bind(two_url),
        )
        .await
        .unwrap();
    }

    /// The bounded-concurrency path resolves several `.meta4` updates at
    /// once (6 > the 4 permits — the excess waits on the semaphore) and
    /// preserves input order in the output.
    #[tokio::test]
    async fn resolve_meta4_updates_resolves_many_updates_in_order() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let mut updates = Vec::new();
        for i in 1u64..=6 {
            let claim = format!("{i:064x}");
            Mock::given(method("GET"))
                .and(path(format!("/m{i}.zim.meta4")))
                .respond_with(ResponseTemplate::new(200).set_body_string(metalink_xml(
                    &format!("m{i}.zim"),
                    &claim,
                    &format!("http://mirror.example/m{i}.zim"),
                )))
                .mount(&server)
                .await;
            updates.push(OpdsUpdate {
                local_name: format!("m{i}"),
                catalog_name: format!("m{i}"),
                title: None,
                download_url: format!("http://testhost:{}/m{i}.zim.meta4", server.address().port()),
                digest: None,
            });
        }

        let pins = [("testhost".to_string(), *server.address())];
        let resolved = resolve_meta4_updates(&pool, &test_settings(&pool), &updates, &pins).await;

        assert_eq!(resolved.len(), 6, "all six resolve");
        for (i, u) in resolved.iter().enumerate() {
            let n = (i + 1) as u64;
            assert_eq!(
                u.download_url,
                format!("http://mirror.example/m{n}.zim"),
                "input order preserved at position {i}"
            );
            assert_eq!(
                u.digest.as_ref().map(|d| d.value.as_str()),
                Some(format!("{n:064x}").as_str())
            );
        }
    }
}
