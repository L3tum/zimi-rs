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

use crate::error::{Error, Result};
use crate::serve::openapi::ErrorResponse;
use crate::state::AppState;
use crate::torrent::opds::{self, CachedCatalogEntry};

/// One row of the `GET /catalog` response — a feed entry annotated with
/// its local-library state.
#[derive(Debug, serde::Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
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
#[serde(rename_all = "snake_case")]
pub struct CatalogResponse {
    /// `false` when `torrent.opds_url` is unset — the UI renders its
    /// not-configured state from this (200, not an error).
    pub configured: bool,
    /// When the served feed was fetched, as RFC 3339 (`None` when
    /// `configured` is false).
    pub fetched_at: Option<String>,
    /// The feed entries (feed order), annotated.
    pub entries: Vec<CatalogEntryResponse>,
    /// `entries.len()` — a convenience for clients.
    pub count: usize,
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
        (status = 200, description = "Catalog entries (Cache-Control: max-age=60)", body = CatalogResponse),
        (status = 400, description = "Catalog URL rejected by the SSRF guard \
        (detail logged, not returned)", body = ErrorResponse),
        (status = 502, description = "Upstream feed rejected the request \
        (detail redacted — SEC-L2)", body = ErrorResponse),
        (status = 500, description = "Feed fetch failed (DNS / connect / size budget; \
        detail redacted)", body = ErrorResponse)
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
                count: 0,
            }),
        ));
    }

    // SSRF guard: the configured URL is user-influenced — validated on
    // every request (the value is re-read live from settings). The URL is
    // security-sensitive topology (LAN mirror hostnames): log the
    // rejection detail, give the client a generic message (SEC-L2-style).
    if let Err(e) = crate::netguard::validate_download_url(&p.opds_url, p.allow_private_networks) {
        tracing::warn!("catalog URL rejected by the SSRF guard: {e}");
        return Err(Error::InvalidInput(
            "catalog URL rejected by the SSRF guard".into(),
        ));
    }

    // Cache lookup (URL key + TTL) via the shared feed cache — the
    // single staleness-predicate site (`FeedCache::fresh`). A
    // `torrent.opds_url` change is a miss by construction (the key IS
    // the URL itself).
    let (entries, fetched_at) = match state.feed_cache.fresh(&p.opds_url) {
        Some((entries, fetched_at)) => {
            (entries, fetched_at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        }
        None => {
            let feed = crate::torrent::opds::fetch_catalog(&state.settings, &p.opds_url).await?;
            let entries = opds::cache_entries_from_feed(&feed);
            let fetched_at = chrono::Utc::now();
            state.feed_cache.store(&p.opds_url, entries.clone());
            (entries, fetched_at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        }
    };

    // `downloaded` flag: always computed against the LIVE local library
    // (never cached) — case-insensitive (see `map_entries`).
    let local: HashSet<String> = state
        .zims
        .list_names()
        .into_iter()
        .map(|n| n.to_lowercase())
        .collect();
    let mapped = map_entries(&entries, &local);
    let count = mapped.len();

    Ok((
        headers,
        Json(CatalogResponse {
            configured: true,
            fetched_at: Some(fetched_at),
            entries: mapped,
            count,
        }),
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn entry(name: &str, downloaded_url: &str) -> CachedCatalogEntry {
        CachedCatalogEntry {
            name: name.to_string(),
            title: Some("Title".into()),
            updated: None,
            download_url: downloaded_url.to_string(),
            digest: None,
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
