//! The OPDS (Kiwix) catalog browser endpoint — `GET /catalog`.
//!
//! Serves the configured catalog feed (`torrent.opds_url`): entries
//! annotated with a `downloaded` flag against the local ZIM library, so
//! the UI can distinguish "already have it" from "gettable".
//!
//! Feed policy: the parsed feed lives in the SHARED in-process feed
//! cache (owned by [`crate::AppState::feed_cache`]) for
//! [`crate::torrent::opds::CATALOG_CACHE_TTL`] (one hour) — repeated
//! page loads never hit the network. The cache is shared with the
//! poller's auto-update check (`torrent::poller::opds_check`): one
//! fetch serves both consumers (2026-11 review, Arch m1 / Perf m3).
//! The `downloaded` flag is ALWAYS computed against the live local
//! library on every request: it is a cheap in-memory name lookup, and
//! caching it would let it go stale the moment a download finishes.
//!
//! The feed URL is re-read from settings on every request. Because the
//! URL is part of the cache key (the single staleness-predicate site is
//! [`crate::torrent::opds::FeedCache::fresh`]), a runtime change of
//! `torrent.opds_url` takes effect immediately for BOTH consumers
//! (cache miss → refetch); an unchanged feed refetches after the TTL
//! expires.
//!
//! Browser cache: responses carry `Cache-Control: max-age=60` so
//! revisiting the page within a minute does not re-issue the request —
//! the feed content is server-side at most an hour stale anyway, and a
//! 60 s staleness of the `downloaded` flag in a cached copy is
//! acceptable (queue state refreshes via the `/downloads` poll).
//!
//! Security: the configured URL passes the same SSRF guard as direct
//! download URLs (`netguard::validate_download_url`) before any fetch —
//! the feed is user-influenced configuration. The rejection detail is
//! topology (LAN mirror hostnames) and goes to the log only; the client
//! gets a generic message (mirrors the SEC-L2 upstream-text policy in
//! `downloads.rs`).
//!
//! Deliberate omissions (ponytail-level, 2026-11 review):
//! - No single-flight: two concurrent cold-cache requests may each
//!   fetch. The feed is small and the cold window is once an hour —
//!   not worth a `tokio::sync::watch`/`notify` dance.
//! - No failure backoff: a persistently failing feed re-fetches on every
//!   request. Acceptable while the UI's fetch cadence is user-driven; if
//!   the feed starts failing and the UI auto-refreshes, add a short
//!   negative TTL then (one `Option<Instant>` field, not a framework).
//!
//! Redaction note (accepted trade-off, 2026-11 review — see README
//! "Threat model"): `GET /catalog` intentionally does NOT redact
//! `download_url` for unauthenticated callers, unlike `/downloads`
//! (SEC-L1). The catalog page exists to hand users their acquisition
//! URLs — redacting them for unauthenticated callers would be a dead
//! feature in open mode (the default deployment, where the auth
//! extractor is always false by design, WP3.7). The feed URL itself
//! (`torrent.opds_url`) stays redacted from unauthenticated
//! `GET /settings`; queued downloads still pass the SSRF validation in
//! `POST /downloads`.

use std::collections::HashSet;

use axum::{
    extract::State,
    http::{header, HeaderMap, HeaderValue},
    response::Json,
};
use utoipa::ToSchema;

use crate::db;
use crate::error::{Error, Result};
use crate::serve::openapi::ErrorResponse;
use crate::state::AppState;
use crate::torrent::opds::{self, CachedCatalogEntry};

/// One row of the `GET /catalog` response — a feed entry annotated with
/// its local-library state.
#[derive(Debug, serde::Serialize, ToSchema)]
pub struct CatalogEntryResponse {
    /// The ZIM name derived from the download URL's filename stem (e.g.
    /// `wikipedia_en_all_maxi_2024-06`).
    pub name: String,
    /// The feed's human-readable title, if present.
    pub title: Option<String>,
    /// The feed's RFC 3339 `updated` timestamp, if present.
    pub updated: Option<String>,
    /// The acquisition (download) URL — what the UI's button posts to
    /// `POST /downloads`.
    pub download_url: String,
    /// `true` when a ZIM with this name already exists in the local
    /// library (case-insensitive match).
    pub downloaded: bool,
}

/// The `GET /catalog` response: the configured feed annotated against the
/// local library.
#[derive(Debug, serde::Serialize, ToSchema)]
pub struct CatalogResponse {
    /// `false` when `torrent.opds_url` is unset — the UI renders its
    /// not-configured state from this (200, not an error).
    pub configured: bool,
    /// When the served feed was fetched, as RFC 3339 (`None` when
    /// `configured` is false).
    pub fetched_at: Option<String>,
    /// The feed entries (feed order), annotated.
    pub entries: Vec<CatalogEntryResponse>,
}

/// Map feed entries to the response DTOs, computing the `downloaded`
/// flag against the live local library. `local_names` must be
/// lowercased (feed names are lowercase filename stems; on-disk names
/// keep their case), and the comparison lowercases the feed name too so
/// mixed-case feeds match as well.
fn map_entries(
    entries: &[CachedCatalogEntry],
    local_names: &HashSet<String>,
) -> Vec<CatalogEntryResponse> {
    entries
        .iter()
        .map(|e| CatalogEntryResponse {
            name: e.name.clone(),
            title: e.title.clone(),
            updated: e.updated.clone(),
            download_url: e.download_url.clone(),
            downloaded: local_names.contains(&e.name.to_lowercase()),
        })
        .collect()
}

/// Feed acquisition shared by `GET /catalog` and `POST /catalog/match`
/// (dedup, 2026-12 cleanup wave) — the previously duplicated sequence:
/// the SSRF guard on the configured URL (user-influenced — validated on
/// every request; the URL is security-sensitive topology, so the
/// rejection detail goes to the log and the client gets a generic
/// message, mirroring the SEC-L2 upstream-text policy in `downloads.rs`),
/// then the shared feed cache — [`crate::torrent::opds::FeedCache::fresh`]
/// is the single staleness-predicate site, and a `torrent.opds_url`
/// change is a miss by construction (the key IS the URL itself). On a
/// miss the feed is fetched, reduced to cache entries, and stored under
/// the URL key. Returns the entries (an `Arc` shared with the cache —
/// `fresh()` is an O(1) `Arc::clone`, Perf P4) and when the served
/// entries were fetched.
async fn fetch_feed_entries(
    state: &AppState,
    url: &str,
    allow_private_networks: bool,
) -> Result<(
    std::sync::Arc<Vec<CachedCatalogEntry>>,
    chrono::DateTime<chrono::Utc>,
)> {
    if let Err(e) = crate::netguard::validate_download_url(url, allow_private_networks) {
        tracing::warn!("catalog URL rejected by the SSRF guard: {e}");
        return Err(Error::InvalidInput(
            "catalog URL rejected by the SSRF guard".into(),
        ));
    }
    match state.feed_cache.fresh(url) {
        Some((entries, fetched_at)) => Ok((entries, fetched_at)),
        None => {
            let feed = crate::torrent::opds::fetch_catalog(&state.settings, url).await?;
            let entries = std::sync::Arc::new(opds::cache_entries_from_feed(&feed));
            let fetched_at = chrono::Utc::now();
            state.feed_cache.store(url, entries.clone());
            Ok((entries, fetched_at))
        }
    }
}

/// `GET /catalog` — the configured OPDS (Kiwix) feed, annotated with
/// `downloaded` flags against the local ZIM library.
///
/// `configured: false` (with `entries: []`) when `torrent.opds_url` is
/// empty — the UI renders its "not configured" state from this, not an
/// error.
#[utoipa::path(
    get,
    path = "/catalog",
    responses(
        (status = 200, description = "Catalog entries (Cache-Control: \
         max-age=60)", body = CatalogResponse),
        (status = 400, description = "Catalog URL rejected by the SSRF guard \
        (detail logged, not returned)", body = ErrorResponse),
        (status = 502, description = "Feed fetch failed, or the upstream feed \
        returned a non-2xx status (DNS resolution, connect/TLS/timeout, \
        upstream error status, or response over the 10 MiB byte budget; \
        detail redacted — SEC-L2)", body = ErrorResponse)
    )
)]
pub async fn catalog_list(
    State(state): State<AppState>,
) -> Result<(HeaderMap, Json<CatalogResponse>)> {
    let p = state.settings.poller_params_snapshot();

    // `max-age=60`: the browser may hold this response for up to a
    // minute — the feed is server-side at most an hour stale (shared
    // TTL), and the `downloaded` flag's 60 s staleness in a cached copy
    // is acceptable (queue state refreshes via the `/downloads` poll).
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("max-age=60"),
    );

    // Unconfigured feed → tell the UI to show its not-configured state
    // (200, not an error).
    if p.opds_url.is_empty() {
        return Ok((
            headers,
            Json(CatalogResponse {
                configured: false,
                fetched_at: None,
                entries: vec![],
            }),
        ));
    }

    // SSRF guard + shared feed cache (URL key + TTL) — the shared
    // feed-acquisition path (see `fetch_feed_entries`).
    let (entries, fetched_at) =
        fetch_feed_entries(&state, &p.opds_url, p.allow_private_networks).await?;
    let fetched_at = fetched_at.format("%Y-%m-%dT%H:%M:%SZ").to_string();

    // `downloaded` flag: always computed against the LIVE local library
    // (never cached) — case-insensitive (see `map_entries`).
    let local: HashSet<String> = state
        .zims
        .list_names()
        .into_iter()
        .map(|n| n.to_lowercase())
        .collect();
    let mapped = map_entries(&entries, &local);

    Ok((
        headers,
        Json(CatalogResponse {
            configured: true,
            fetched_at: Some(fetched_at),
            entries: mapped,
        }),
    ))
}

/// `POST /catalog/match` response: which local unindexed rows were updated
/// from the feed, plus the candidate/feed counts so the operator sees the
/// shape of the match.
#[derive(Debug, serde::Serialize, ToSchema)]
pub struct CatalogMatchResponse {
    /// Names of the local unindexed rows updated from the feed (library
    /// order).
    pub matched: Vec<String>,
    /// How many local ZIM rows have `index_status` `'pending'` or
    /// `'error'` (the candidate set the match ran over).
    pub unindexed: i64,
    /// How many feed entries were examined.
    pub feed_entries: usize,
}

/// `POST /catalog/match` — match unindexed local ZIMs against the catalog
/// feed and apply their metadata (admin-gated mutation).
///
/// Enriches `pending` / `error` rows (manually placed ZIMs registered as
/// stubs) with the feed's title / description / language / publisher /
/// author / date so the Library page is useful BEFORE indexing runs.
/// Indexed rows are never touched — archive-derived metadata is
/// authoritative once indexed (see
/// [`crate::torrent::opds::match_local_to_catalog`]).
///
/// The feed is read through the SAME shared cache as `GET /catalog` (one
/// fetch serves both), and the configured URL passes the same SSRF guard
/// on every request.
#[utoipa::path(
    post,
    path = "/catalog/match",
    responses(
        (status = 200, description = "Catalog metadata applied to unindexed \
         local rows", body = CatalogMatchResponse),
        (status = 400, description = "No catalog URL configured, or the \
         configured URL was rejected by the SSRF guard (detail logged, not \
         returned)", body = ErrorResponse),
        (status = 502, description = "Feed fetch failed, or the upstream \
         feed returned a non-2xx status (detail redacted — SEC-L2)", body = ErrorResponse),
        (status = 503, description = "Database unavailable (pool checkout \
         timeout)", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn catalog_match(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
) -> Result<Json<CatalogMatchResponse>> {
    let p = state.settings.poller_params_snapshot();

    // Unconfigured feed → a 400 telling the operator where to fix it
    // (unlike `GET /catalog`, which serves a not-configured state — this
    // endpoint cannot do its job without a feed).
    if p.opds_url.is_empty() {
        return Err(Error::InvalidInput(
            "no catalog URL configured (set torrent.opds_url in Settings)".into(),
        ));
    }

    // SSRF guard + shared feed cache — the same shared path as
    // `catalog_list` (see `fetch_feed_entries`).
    let (entries, _fetched_at) =
        fetch_feed_entries(&state, &p.opds_url, p.allow_private_networks).await?;

    // Local candidate rows: name + index_status for the live library.
    let local: Vec<opds::LocalZimRow> = state
        .zims
        .list()
        .into_iter()
        .map(|m| opds::LocalZimRow {
            name: m.name,
            index_status: m.index_status,
        })
        .collect();
    let unindexed = local
        .iter()
        .filter(|r| r.index_status == "pending" || r.index_status == "error")
        .count() as i64;

    // Pure match → one UPDATE per matched row. The SQL lives in
    // `db::zims::apply_catalog_metadata` (the presentation layer must not
    // own SQL text — `make boundary-lint`); its WHERE predicate re-guards
    // eligibility server-side: a row that was indexed between the read
    // and the write simply does not match.
    let updates = opds::match_local_to_catalog(&entries, &local);
    let mut matched: Vec<String> = Vec::with_capacity(updates.len());
    for u in &updates {
        // Present-only via COALESCE inside the named helper: a `None`
        // field binds NULL → the column is left at its current value.
        let applied = db::zims::apply_catalog_metadata(
            &state.db,
            &u.name,
            u.display_title.as_deref(),
            u.description.as_deref(),
            u.language.as_deref(),
            u.publisher.as_deref(),
            u.creator.as_deref(),
            u.date.as_deref(),
        )
        .await?;
        if !applied {
            // The row flipped out of ('pending','error') between the read
            // and the write (indexed concurrently) — nothing was applied.
            tracing::debug!("catalog match: no row for '{}' (status changed?)", u.name);
        } else {
            matched.push(u.name.clone());
        }
    }
    if !matched.is_empty() {
        tracing::info!(
            "POST /catalog/match: updated {} of {} unindexed row(s) from a feed of {feed} entries",
            matched.len(),
            unindexed,
            feed = entries.len()
        );
        // F2: the UPDATEs above landed on the DB rows only. Refresh the
        // in-memory library for the rows the update actually applied to, so
        // `/list` shows the feed-enriched metadata immediately (a pure
        // metadata update changes no files, so `resync`'s (mtime, size)
        // early-out would never pick it up — only a process restart would).
        if let Err(e) = state.zims.refresh_from_db(&state.db, &matched).await {
            tracing::warn!("POST /catalog/match: in-memory refresh failed: {e}");
        }
        // H2 (2026-12 themed review): fire the catalog channel for the
        // applied writes — peers converge via their listener (resync +
        // `refresh_from_db`). One NOTIFY for the whole batch, not one per
        // matched row.
        //
        // REQUIRED, not redundant: `db::zims::apply_catalog_metadata` is a
        // documented SILENT batch member (its doc comment states the
        // contract) — it deliberately fires nothing, so this call is the
        // only invalidation for the whole loop. Deleting it as a duplicate
        // re-opens Architecture M1: every peer keeps serving stale catalog
        // metadata while all in-process tests stay green.
        state.zims.fire_catalog_invalidation().await;
    }
    crate::audit::request(
        &state,
        &meta,
        "catalog",
        "catalog.matched",
        None,
        "ok",
        Some(serde_json::json!({
            "matched": matched.len(),
            "unindexed": unindexed,
            "feed_entries": entries.len(),
        })),
    );

    Ok(Json(CatalogMatchResponse {
        matched,
        unindexed,
        feed_entries: entries.len(),
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn entry(name: &str, downloaded_url: &str) -> CachedCatalogEntry {
        CachedCatalogEntry {
            name: name.to_string(),
            title: Some("Title".into()),
            download_url: downloaded_url.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn maps_entries_with_downloaded_flags() {
        let entries = vec![
            entry(
                "wikipedia_en_all_maxi_2024-06",
                "https://x/wikipedia_en_all_maxi_2024-06.zim",
            ),
            entry(
                "ted2024_multimaxi_2024-04",
                "https://x/ted2024_multimaxi_2024-04.zim",
            ),
        ];
        // The contract: the caller (the handler) lowercases the local set.
        let local: HashSet<String> = ["Wikipedia_EN_All_Maxi_2024-06".to_string()]
            .into_iter()
            .map(|n| n.to_lowercase())
            .collect();
        let mapped = map_entries(&entries, &local);
        assert_eq!(mapped.len(), 2);
        assert!(
            mapped[0].downloaded,
            "lowercased local set matches the feed stem"
        );
        assert!(!mapped[1].downloaded);
        assert_eq!(mapped[0].name, "wikipedia_en_all_maxi_2024-06");
        assert_eq!(
            mapped[0].download_url,
            "https://x/wikipedia_en_all_maxi_2024-06.zim"
        );
    }

    #[test]
    fn mixed_case_feed_name_matches_lowercased_local_set() {
        let entries = vec![entry("WikiPedia_EN_All_Maxi", "https://x/a.zim")];
        let local: HashSet<String> = ["wikipedia_en_all_maxi".to_string()].into_iter().collect();
        let mapped = map_entries(&entries, &local);
        assert!(
            mapped[0].downloaded,
            "feed-side lowercasing covers mixed-case feeds"
        );
    }
}
