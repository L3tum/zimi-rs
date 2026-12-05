//! Kiwix OPDS catalog polling for ZIM auto-update detection.
//!
//! The shipped default is the Kiwix OPDS v2 entries feed
//! (`https://opds.library.kiwix.org/v2/entries?count=5000`, see
//! `src/settings/defs.rs` for the shipped-default contract), an Atom feed
//! whose entries carry `id`, `title`, `updated`, rich metadata
//! (`summary`, `language`, `author`, `publisher`, `dc:issued`,
//! `articleCount`) and acquisition links
//! (`<link rel="http://opds-spec.org/acquisition..." href="...zim.meta4">`).
//! The v2 feed's acquisition links point at `.zim.meta4` metalinks, not
//! plain `.zim` files — see [`super::metalink`] for how those are
//! resolved before a download is queued.
//!
//! Update detection compares each entry's ZIM name (base + trailing date
//! segment, e.g. `wikipedia_en_all_maxi_2024-06`) against the local
//! library; a newer date wins.

use base64::Engine;
use std::collections::HashMap;

use quick_xml::events::Event;
use quick_xml::Reader;

use crate::error::{Error, Result, TorrentKind};
use crate::netguard::{follow_pinned_get, PinnedResponse};
use crate::settings::SettingsCache;
use crate::torrent::client::{build_download_client, ClientProfile};

use super::strip_query_fragment;

/// One `<entry>` in the OPDS feed.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct OpdsEntry {
    /// The entry's unique ID (e.g. `zim:wikipedia_en_all_maxi_2024-06`).
    pub id: Option<String>,
    /// Human-readable title of the entry.
    pub title: Option<String>,
    /// RFC 3339 timestamp from the feed, if present.
    pub updated: Option<String>,
    /// The entry's `<summary>` text (Kiwix v2 feed), if present.
    pub summary: Option<String>,
    /// The entry's `<language>` code (Kiwix v2 feed), if present.
    pub language: Option<String>,
    /// The `<author><name>` party name (Kiwix v2 feed), if present.
    pub author: Option<String>,
    /// The `<publisher><name>` party name (Kiwix v2 feed), if present.
    pub publisher: Option<String>,
    /// The `<dc:issued>` publication timestamp (Kiwix v2 feed), if present.
    /// quick-xml strips the `dc:` prefix from `local_name()`, so the
    /// parser matches the local name `issued`.
    pub issued: Option<String>,
    /// All `<link>` elements in the entry (acquisition, thumbnail, etc.).
    pub links: Vec<OpdsLink>,
}

/// A single `<link>` element from an OPDS Atom feed entry.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct OpdsLink {
    /// The `rel` attribute (e.g. `http://opds-spec.org/acquisition/open-access`).
    pub rel: Option<String>,
    /// The `href` attribute (the URL the link points to).
    pub href: Option<String>,
    /// The `type` attribute (e.g. `application/x-zim`).
    pub media_type: Option<String>,
    /// The `hash` attribute (a hex SHA-256 of the resource, when the catalog
    /// declares one). Kiwix's current catalog does not declare it; it is
    /// parsed so catalogs that DO declare digests are honored, not dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    /// The `digest` attribute (a base64 SHA-256 of the resource, OPDS 1.2
    /// style, when the catalog declares one).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl OpdsEntry {
    /// The acquisition (download) link, if any — the first link whose `rel`
    /// names acquisition, or whose href/media type identifies a ZIM. Both
    /// the URL and the declared digest are read from this one link so the
    /// pair can never drift.
    pub fn download_link(&self) -> Option<&OpdsLink> {
        self.links.iter().find(|l| {
            let Some(href) = l.href.as_deref() else {
                return false;
            };
            let is_acq = l
                .rel
                .as_deref()
                .map(|r| r.contains("acquisition"))
                .unwrap_or(false);
            let is_zim = href.ends_with(".zim")
                || l.media_type
                    .as_deref()
                    .map(|t| t.contains("zim"))
                    .unwrap_or(false);
            is_acq || is_zim
        })
    }

    /// The acquisition URL for the ZIM file, if any.
    pub fn download_url(&self) -> Option<String> {
        self.download_link().and_then(|l| l.href.clone())
    }

    /// The publisher-declared SHA-256 digest for the download, if the catalog
    /// declared one (see [`ZimDigest::parse`]).
    pub fn download_digest(&self) -> Option<ZimDigest> {
        self.download_link()
            .and_then(|l| parse_link_digest(l.hash.as_deref(), l.digest.as_deref()))
    }
}

/// A publisher-declared SHA-256 digest for a ZIM, normalized to 64 lowercase
/// hex characters. SEC: this is the content-integrity version-key — the claim
/// the queue guard re-queues on change and the direct-download finalize path
/// verifies the installed bytes against. Torrent installs are pinned by the
/// BitTorrent info-hash instead and carry no such claim.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ZimDigest {
    /// 64 lowercase hex characters (always — malformed input parses to
    /// `None`, never to a partial/garbage value).
    pub value: String,
}

impl ZimDigest {
    /// Parse a declared digest attribute pair into a normalized
    /// [`ZimDigest`].
    ///
    /// `hash` (hex) takes precedence over `digest` (base64) when both are
    /// present; if both are readable they must agree, else `None` — a
    /// self-contradicting catalog entry must not become a verified claim.
    /// Malformed values return `None`: a digest we cannot normalize is a
    /// digest we cannot verify against, so it degrades to "not declared"
    /// (structural check only) rather than being treated as a mismatch.
    pub fn parse(hash: Option<&str>, digest: Option<&str>) -> Option<Self> {
        let hex_val = hash
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(hex_sha256);
        let b64_val = digest
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(b64_decode_32)
            .map(|b| hex_bytes(&b));
        match (hex_val, b64_val) {
            (Some(a), Some(b)) => (a == b).then_some(a),
            (a, b) => a.or(b),
        }
        .map(|value| Self { value })
    }
}

/// Entry point used by [`OpdsEntry::download_digest`]: normalize the
/// `hash`/`digest` attribute pair of an acquisition link.
pub fn parse_link_digest(hash: Option<&str>, digest: Option<&str>) -> Option<ZimDigest> {
    ZimDigest::parse(hash, digest)
}

/// Normalize a SHA-256 hex string to 64 lowercase hex characters —
/// `None` for anything else (wrong length or non-hex input). Shared by
/// [`ZimDigest::parse`] (feed-declared digests) and the `.meta4` metalink
/// module (`super::metalink`, `<hash type="sha-256">` values).
pub(crate) fn hex_sha256(s: &str) -> Option<String> {
    let lower = s.to_ascii_lowercase();
    if lower.len() != 64 || !lower.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    Some(lower)
}

/// Standard-alphabet (RFC 4648) base64 decode. Malformed input (bad
/// characters, padding mid-string, length not a multiple of 4) → `None`.
fn b64_decode(s: &str) -> Option<Vec<u8>> {
    // Tolerate stray whitespace (parity with the old hand-rolled decoder,
    // which filtered it before validating).
    let clean: String = s.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    base64::engine::general_purpose::STANDARD
        .decode(&clean)
        .ok()
}

/// Standard-alphabet base64 → exactly 32 bytes (a SHA-256). Malformed input
/// or wrong length → `None`.
fn b64_decode_32(s: &str) -> Option<[u8; 32]> {
    let bytes = b64_decode(s)?;
    if bytes.len() != 32 {
        return None;
    }
    bytes.try_into().ok()
}

/// Bytes → 64 lowercase hex characters (the crate formats hex with local
/// helpers; no hex dependency).
fn hex_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// An available update for a locally-installed ZIM.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OpdsUpdate {
    /// The local ZIM file name (without `.zim` extension).
    pub local_name: String,
    /// The catalog ZIM file name (without `.zim` extension).
    pub catalog_name: String,
    /// The catalog entry's title, if present in the feed.
    pub title: Option<String>,
    /// The direct download URL for the new ZIM file.
    pub download_url: String,
    /// The SHA-256 the catalog declared for the download (its `hash`/`digest`
    /// attributes), when present. This is the publisher's claim the queue
    /// guard version-keys on and the direct-download finalize path verifies
    /// against; `None` means the source declared nothing (structural check
    /// only — the current Kiwix catalog case).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<ZimDigest>,
}

/// Parse an OPDS Atom feed. Tolerant: malformed entries/fragments are
/// skipped, valid ones are kept.
pub fn parse_catalog(xml: &str) -> Vec<OpdsEntry> {
    let mut reader = Reader::from_str(xml);
    let mut buf = Vec::new();
    let mut entries = Vec::new();
    let mut cur: Option<OpdsEntry> = None;
    // Which text element we're accumulating into.
    let mut text_target: Option<&'static str> = None;
    // Whether we're inside an `<author>` / `<publisher>` element — the
    // Kiwix v2 feed nests the party name one level deep
    // (`<author><name>…</name></author>`), so a bare `<name>` is only
    // captured while one of those parents is open.
    let mut in_author = false;
    let mut in_publisher = false;

    'outer: loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = std::str::from_utf8(e.local_name().into_inner()).unwrap_or("");
                match name {
                    "entry" => cur = Some(OpdsEntry::default()),
                    // Top-level entry metadata. quick-xml strips the
                    // namespace prefix in `local_name()`: the feed's
                    // `<dc:issued>` arrives as `issued` (a bare
                    // `<issued>` would too).
                    "id" | "title" | "updated" | "summary" | "language" | "issued"
                        if cur.is_some() =>
                    {
                        text_target = Some(match name {
                            "id" => "id",
                            "title" => "title",
                            "updated" => "updated",
                            "summary" => "summary",
                            "language" => "language",
                            _ => "issued",
                        });
                    }
                    "author" => in_author = true,
                    "publisher" => in_publisher = true,
                    "name" if cur.is_some() && (in_author || in_publisher) => {
                        text_target = Some(if in_author { "author" } else { "publisher" });
                    }
                    _ => {}
                }
            }
            // Self-closing elements (e.g. `<link .../>`).
            Ok(Event::Empty(e)) => {
                let name = std::str::from_utf8(e.local_name().into_inner()).unwrap_or("");
                if name == "link" {
                    if let Some(entry) = cur.as_mut() {
                        let mut rel = None;
                        let mut href = None;
                        let mut media_type = None;
                        let mut hash = None;
                        let mut digest = None;
                        for attr in e.attributes().flatten() {
                            let key = std::str::from_utf8(attr.key.local_name().into_inner())
                                .unwrap_or("");
                            let val = String::from_utf8_lossy(&attr.value).into_owned();
                            match key {
                                "rel" => rel = Some(val),
                                "href" => href = Some(val),
                                "type" => media_type = Some(val),
                                "hash" => hash = Some(val),
                                "digest" => digest = Some(val),
                                _ => {}
                            }
                        }
                        if rel.is_some() || href.is_some() {
                            entry.links.push(OpdsLink {
                                rel,
                                href,
                                media_type,
                                hash,
                                digest,
                            });
                        }
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = std::str::from_utf8(e.local_name().into_inner()).unwrap_or("");
                match name {
                    "entry" => {
                        if let Some(entry) = cur.take() {
                            if entry.id.is_some() || entry.title.is_some() {
                                entries.push(entry);
                            }
                        }
                        text_target = None;
                    }
                    "author" => {
                        in_author = false;
                        text_target = None;
                    }
                    "publisher" => {
                        in_publisher = false;
                        text_target = None;
                    }
                    "name" => text_target = None,
                    "id" | "title" | "updated" | "summary" | "language" | "issued" => {
                        text_target = None;
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(target) = text_target {
                    if let Some(entry) = cur.as_mut() {
                        let s = quick_xml::escape::unescape(&String::from_utf8_lossy(&e))
                            .map(|u| u.into_owned())
                            .unwrap_or_else(|_| String::from_utf8_lossy(&e).into_owned());
                        if !s.trim().is_empty() {
                            match target {
                                "id" => entry.id = Some(s),
                                "title" => entry.title = Some(s),
                                "updated" => entry.updated = Some(s),
                                "summary" => entry.summary = Some(s),
                                "language" => entry.language = Some(s),
                                "publisher" => entry.publisher = Some(s),
                                "author" => entry.author = Some(s),
                                "issued" => entry.issued = Some(s),
                                _ => {}
                            }
                        }
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => break 'outer, // malformed tail — keep what we have
            _ => {}
        }
        buf.clear();
    }

    entries
}

/// OPDS catalog response byte budget (L1): this was the one uncapped
/// external read in a crate whose invariant is that every external read is
/// size-capped (16 MiB embed responses, 64 MB direct downloads, …). The
/// catalog URL is admin-gated / operator-settable, and the 30 s Control
/// timeout bounds the DURATION, not the byte count, so the bytes are capped
/// here. The honest Kiwix catalog is well under 1 MiB, so 10 MiB bounds the
/// honest case by ~10× while still catching a rogue or mis-pointed catalog.
const MAX_OPDS_BYTES: u64 = 10 * 1024 * 1024;

/// Budget decision for the OPDS catalog response (L1) — pure, so it is
/// unit-testable without the pinned-GET path (netguard's DNS pinning +
/// loopback ban make a raw-socket harness infeasible for `fetch_catalog`).
/// `declared` is the response's `Content-Length` (when the server sent one);
/// `actual` is the body length already read (0 on the pre-read check).
fn check_opds_budget(declared: Option<u64>, actual: usize) -> Result<()> {
    if let Some(cl) = declared {
        if cl > MAX_OPDS_BYTES {
            return Err(Error::Torrent {
                kind: TorrentKind::Other,
                msg: format!(
                    "OPDS catalog response exceeds the {MAX_OPDS_BYTES}-byte budget \
                     (Content-Length: {cl})"
                ),
            });
        }
    }
    if (actual as u64) > MAX_OPDS_BYTES {
        return Err(Error::Torrent {
            kind: TorrentKind::Other,
            msg: format!("OPDS catalog response is {actual} bytes (budget {MAX_OPDS_BYTES})"),
        });
    }
    Ok(())
}

/// Fetch and parse the OPDS catalog at `url`.
///
/// SEC-1: the catalog URL is user-influenced (like direct download URLs), so
/// redirects are followed **manually** by `follow_pinned_get`: every hop
/// — including hop 0 — is validated, re-resolved, and pinned to the exact
/// address(es) that passed the check. The initial-URL gate
/// (`validate_download_url`) is applied by the caller (`opds_check`) before
/// any HTTP I/O.
///
/// L1: the response body is byte-budgeted (`MAX_OPDS_BYTES`) — pre-read on
/// `Content-Length` when present, post-read on the actual bytes.
pub async fn fetch_catalog(settings: &SettingsCache, url: &str) -> Result<Vec<OpdsEntry>> {
    let settings = settings.clone();
    let provider: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
        std::sync::Arc::new(move || settings.downloads_allow_private_networks());
    let PinnedResponse { response, .. } = follow_pinned_get(
        url,
        provider,
        &[],
        &|pin| build_download_client(ClientProfile::Control, pin),
        &|c, u| c.get(u).header("Accept", "application/atom+xml"),
    )
    .await?;
    // Non-2xx = an error, not a fresh empty feed (the repo-standard guard
    // idiom, same as the embed client and the qBittorrent auth path):
    // without it, a failure response whose body is not valid OPDS XML (an
    // HTML error page, an empty body, ...) would be parsed as a feed with
    // 0 entries and then cached by the caller — `GET /catalog` stores
    // whatever `fetch_catalog` returns — as a *fresh* empty feed for up
    // to an hour (`CATALOG_CACHE_TTL`), masking the upstream failure. A
    // non-2xx status is instead an `Error::Http`, which maps to a 502
    // "upstream request failed" (`status_and_message` in `error.rs`).
    let response = response.error_for_status().map_err(Error::Http)?;
    // Size budget (L1): a `Content-Length` over the cap is rejected BEFORE
    // reading (the common case — the catalog server sends it); the post-
    // read check covers chunked / lying bodies (mirrors the embed client's
    // cap idiom).
    let declared = response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    check_opds_budget(declared, 0)?;
    let body = response.bytes().await.map_err(Error::Http)?;
    check_opds_budget(declared, body.len())?;
    Ok(parse_catalog(&String::from_utf8_lossy(&body)))
}

// ── Feed cache for `GET /catalog` (served by `serve::handlers::catalog`) ──

/// How long a parsed feed is served from the in-process cache before it is
/// refetched. One hour: feed entry lists change on the scale of days, so
/// repeated page loads stay cheap while a meaningful catalog update is
/// still noticed within a session.
pub const CATALOG_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

/// One feed entry in its raw shape, before the local-library comparison
/// (feed fields only — no server-local data).
#[derive(Debug, Clone, Default)]
pub struct CachedCatalogEntry {
    /// ZIM name derived from the download URL's filename stem
    /// (`catalog_name_from_url`). Compared case-insensitively against the
    /// local library names (feed stems are lowercase; on-disk names keep
    /// their case).
    pub name: String,
    /// The feed's human-readable title, if present.
    pub title: Option<String>,
    /// RFC 3339 update timestamp from the feed, if present.
    pub updated: Option<String>,
    /// The feed's `<summary>` text (Kiwix v2 feed), if present.
    pub summary: Option<String>,
    /// The feed's `<language>` code (Kiwix v2 feed), if present.
    pub language: Option<String>,
    /// The feed's `<author><name>` party name (Kiwix v2 feed), if present.
    pub author: Option<String>,
    /// The feed's `<publisher><name>` party name (Kiwix v2 feed), if
    /// present.
    pub publisher: Option<String>,
    /// The feed's `<dc:issued>` publication timestamp (Kiwix v2 feed), if
    /// present.
    pub issued: Option<String>,
    /// The acquisition (download) URL — the UI's button payload.
    pub download_url: String,
    /// The publisher-declared SHA-256 claim for the download (normalized;
    /// `None` when the feed declares nothing). Carried so the shared cache
    /// can also serve the poller's version-key update check (`find_updates`
    /// consumes it via [`entries_to_feed`]) — the catalog endpoint's
    /// response DTO does not expose it.
    pub digest: Option<ZimDigest>,
}

/// In-process cache of the parsed OPDS feed, stored by
/// [`FeedCache`] (owned by [`crate::AppState`], shared by the
/// `serve::handlers::catalog` browser AND the poller's auto-update check).
/// The feed URL is part of the key: the setting is re-read on every
/// request, so a runtime change of `torrent.opds_url` invalidates the
/// cache — serving feed A's entries under feed B's configuration would be
/// plainly wrong. `fetched_at` is a [`chrono::DateTime<Utc>`] (chrono is a
/// direct dependency) so the response's `fetched_at` field is formatted
/// straight from it — no `Instant`-to-wall-clock conversion.
#[derive(Debug, Clone)]
pub struct CatalogCache {
    /// The `torrent.opds_url` this cache was fetched from (the cache key).
    pub url: String,
    /// When this feed was fetched.
    pub fetched_at: chrono::DateTime<chrono::Utc>,
    /// The parsed feed entries (feed order), shared by reference:
    /// [`FeedCache::fresh`] hands out an O(1) `Arc::clone` instead of a
    /// deep copy of the whole entry list (Perf P4, 2026-12).
    pub entries: std::sync::Arc<Vec<CachedCatalogEntry>>,
}

/// In-process OPDS feed cache SHARED by both consumers of the configured
/// feed (`torrent.opds_url`): the `GET /catalog` browser (serve layer) and
/// the poller's auto-update check (`torrent::poller::opds_check`). One
/// fetch serves both: before this, the poller fetched uncached on its own
/// ~15-min cadence while the browser kept its own cache, so the same
/// multi-MB feed could be fetched up to ~9×/hour when both were active
/// (2026-11 review, Arch m1 / Perf m3).
///
/// The feed URL is part of the key ([`CatalogCache::url`] — see
/// [`FeedCache::fresh`]): a runtime change of `torrent.opds_url`
/// invalidates the view for BOTH consumers. When the browser populated
/// the cache just before a poller check, the update check's worst-case
/// feed staleness is the shared [`CATALOG_CACHE_TTL`] (one hour) instead
/// of its own cadence — accepted for a feed that changes on the scale of
/// days (documented trade-off, PLAN.md review decisions).
#[derive(Debug, Default)]
pub struct FeedCache(std::sync::Mutex<Option<CatalogCache>>);

// LINT-3 (2026-09 sweep): intentional panic-on-poisoned-lock idiom —
// grandfathered expect_used (two sites in this impl).
#[allow(clippy::expect_used)]
impl FeedCache {
    /// An empty cache ("feed never fetched").
    pub fn new() -> Self {
        Self(std::sync::Mutex::new(None))
    }

    /// The cached feed view when it was fetched from `url` AND is still
    /// within [`CATALOG_CACHE_TTL`] — `None` when a fetch is required.
    /// The single site for the staleness predicate (URL key + TTL):
    /// [`crate::serve::handlers::catalog`] and the poller's `opds_check`
    /// both route through here, so a regression in the predicate
    /// (inverted comparison, wrong field) can't split the two consumers.
    /// The entries come back `Arc`-shared with the cache (Perf P4, 2026-12):
    /// a warm hit clones the pointer, not the entry list.
    pub fn fresh(
        &self,
        url: &str,
    ) -> Option<(
        std::sync::Arc<Vec<CachedCatalogEntry>>,
        chrono::DateTime<chrono::Utc>,
    )> {
        let cache = self.0.lock().expect("feed cache lock poisoned");
        let c = cache.as_ref()?;
        // A different feed is a miss by construction (the key IS the URL).
        if c.url != url {
            return None;
        }
        let age_secs = chrono::Utc::now()
            .timestamp()
            .saturating_sub(c.fetched_at.timestamp());
        (age_secs < CATALOG_CACHE_TTL.as_secs() as i64).then(|| (c.entries.clone(), c.fetched_at))
    }

    /// Publish a freshly fetched feed view (replaces any previous one).
    /// `entries` is wrapped in the same `Arc` that [`FeedCache::fresh`]
    /// hands out, so publishing costs the allocation, not a copy.
    pub fn store(&self, url: &str, entries: std::sync::Arc<Vec<CachedCatalogEntry>>) {
        *self.0.lock().expect("feed cache lock poisoned") = Some(CatalogCache {
            url: url.into(),
            fetched_at: chrono::Utc::now(),
            entries,
        });
    }
}

/// Rebuild the [`OpdsEntry`] view the poller's update check
/// (`find_updates`) needs from cached entries — the cache shape carries
/// exactly what the check consumes (download URL → name, title,
/// `updated`, the publisher digest claim), so one shared fetch serves
/// both feed consumers.
pub fn entries_to_feed(entries: &[CachedCatalogEntry]) -> Vec<OpdsEntry> {
    entries
        .iter()
        .map(|e| OpdsEntry {
            id: None,
            title: e.title.clone(),
            updated: e.updated.clone(),
            summary: e.summary.clone(),
            language: e.language.clone(),
            publisher: e.publisher.clone(),
            author: e.author.clone(),
            issued: e.issued.clone(),
            links: vec![OpdsLink {
                rel: Some("http://opds-spec.org/acquisition/open-access".into()),
                href: Some(e.download_url.clone()),
                media_type: Some("application/x-zim".into()),
                hash: e.digest.as_ref().map(|d| d.value.clone()),
                digest: None,
            }],
        })
        .collect()
}

/// Reduce parsed feed entries to the raw shape the catalog endpoint
/// serves. Entries without an acquisition link are skipped (nothing to
/// download). The publisher digest claim is carried for the poller's
/// version-key check (see [`CachedCatalogEntry::digest`]).
pub fn cache_entries_from_feed(feed: &[OpdsEntry]) -> Vec<CachedCatalogEntry> {
    feed.iter()
        .filter_map(|e| {
            let url = e.download_url()?;
            // No `.zim` filename in the URL → no comparable ZIM name; skip
            // the entry (nothing to mark downloaded/available by name).
            let name = catalog_name_from_url(&url)?;
            Some(CachedCatalogEntry {
                name,
                title: e.title.clone(),
                updated: e.updated.clone(),
                summary: e.summary.clone(),
                language: e.language.clone(),
                publisher: e.publisher.clone(),
                author: e.author.clone(),
                issued: e.issued.clone(),
                download_url: url.to_string(),
                digest: e.download_digest(),
            })
        })
        .collect()
}

/// Split a ZIM file name (without extension) into `(base, version)`, where
/// the version is the trailing date segment Kiwix appends, e.g.
/// `wikipedia_en_all_maxi_2024-06` → `("wikipedia_en_all_maxi", Some((2024, 6)))`.
/// Accepted date forms: `_YYYY-MM`, `_YYYY-MM-DD`, `_YYYYMM`.
pub fn base_and_version(name: &str) -> (String, Option<(u32, u32)>) {
    if let Some(pos) = name.rfind('_') {
        let tail = &name[pos + 1..];
        if let Some(v) = parse_date_tag(tail) {
            return (name[..pos].to_string(), Some(v));
        }
    }
    (name.to_string(), None)
}

fn parse_date_tag(s: &str) -> Option<(u32, u32)> {
    let parts: Vec<&str> = s.split('-').collect();
    match parts.as_slice() {
        [y, m] if y.len() == 4 && m.len() == 2 => Some((y.parse().ok()?, m.parse().ok()?)),
        [y, m, d] if y.len() == 4 && m.len() == 2 && d.len() == 2 => {
            Some((y.parse().ok()?, m.parse().ok()?))
        }
        // H1 (2026-10 review): the byte slices below are only safe on
        // ASCII — a 6-BYTE multi-byte tail (e.g. `é中a` = 2+3+1 bytes)
        // puts byte 4 mid-character, and `y[..4]` would panic the OPDS
        // poller → fail-closed supervisor → recurring whole-process DoS.
        // The guard makes the arm ASCII-digit-only; the other arms use
        // `.parse()`, which is safe on any `&str`.
        [y] if y.len() == 6 && y.bytes().all(|b| b.is_ascii_digit()) => {
            Some((y[..4].parse().ok()?, y[4..].parse().ok()?))
        }
        _ => None,
    }
}

/// A B10 update candidate: one catalog entry precomputed once per feed
/// (M1) — the per-pair derivations the old O(L×E) loop repeated for every
/// (local, entry) pair happen here, once per entry. `rank` is the (date-tag
/// or feed-updated) prefix (see `candidate_rank`); `entry` is the borrow the
/// undated `newer` fallback and the `title` field read. Grouped by the
/// lowercased ZIM base (the index key, see `candidate_index`).
struct UpdateCandidate<'a> {
    rank: (u32, u32),
    entry: &'a OpdsEntry,
    cat_version: Option<(u32, u32)>,
    name: String,
    url: String,
    digest: Option<ZimDigest>,
}

/// M1 (perf): index the feed ONCE by lowercased ZIM base so `find_updates`
/// is O(E + L×C) instead of O(L×E) with ~6 short-lived Strings per pair
/// (100 local × 5,000 entries ≈ 3M allocations per poll): entries without a
/// resolvable download URL / catalog name are dropped here, and every
/// per-entry derivation (name, base/version split, digest, rank) happens
/// once per entry, not once per (local × entry) pair. C = same-base
/// candidates (typically a handful at Kiwix scale).
fn candidate_index<'a>(entries: &'a [OpdsEntry]) -> HashMap<String, Vec<UpdateCandidate<'a>>> {
    let mut by_base: HashMap<String, Vec<UpdateCandidate<'a>>> = HashMap::new();
    for entry in entries {
        let Some(url) = entry.download_url() else {
            continue;
        };
        // Derive the catalog ZIM name from the download URL's file name.
        let Some(name) = catalog_name_from_url(&url) else {
            continue;
        };
        let (base, cat_version) = base_and_version(&name);
        let base_lc = base.to_ascii_lowercase();
        let rank = candidate_rank(cat_version, entry.updated.as_deref());
        by_base.entry(base_lc).or_default().push(UpdateCandidate {
            rank,
            entry,
            cat_version,
            name,
            url,
            digest: entry.download_digest(),
        });
    }
    by_base
}

/// Compare catalog entries against the local library and return available
/// updates (catalog version strictly newer than local).
///
/// `local` is a list of `(zim_name, publication_date)` pairs — the name
/// without `.zim`, and the `zims.date` value when known.
///
/// B10: a single local ZIM can match several catalog entries sharing its base
/// (e.g. both `wiki_2024-06` **and** `wiki_2025-01` are newer than a local
/// `wiki_2023-05`). We return exactly **one** update for that local ZIM — the
/// newest matching entry — instead of one per entry. `candidate_rank` orders
/// the candidates (date tag preferred, then the feed `<updated>`); exact ties
/// keep the first in feed order. `OpdsUpdate`'s shape is unchanged.
///
/// M1 (perf): the feed is indexed once up front (`candidate_index`); each
/// local ZIM does a single `base_lc` map lookup plus a scan of the same-base
/// candidates only. The `newer` rule (version compare when both dated, else
/// feed-`<updated>` vs local publication-date 7-char prefix compare, with
/// the char-boundary floor guards) is unchanged, so the behavior is
/// identical to the old per-pair loop.
pub fn find_updates(entries: &[OpdsEntry], local: &[(String, Option<String>)]) -> Vec<OpdsUpdate> {
    let by_base = candidate_index(entries);
    let mut updates = Vec::new();
    for (local_name, local_date) in local {
        let (local_base, local_version) = base_and_version(local_name);
        let local_base_lc = local_base.to_ascii_lowercase();

        // Best (newest) candidate for this local ZIM: one map lookup, then a
        // scan of the same-base candidates only (M1).
        let mut best: Option<&UpdateCandidate<'_>> = None;

        for c in by_base.get(&local_base_lc).into_iter().flatten() {
            let newer = match (c.cat_version, local_version) {
                (Some(cv), Some(lv)) => cv > lv,
                // One side undated: fall back to the feed's <updated> vs the
                // local publication date (both compared as YYYY-MM prefixes).
                _ => match (c.entry.updated.as_deref(), local_date.as_deref()) {
                    (Some(u), Some(d)) => {
                        // ISO-8601 date prefix compare; floor to char
                        // boundaries so a hostile feed with non-ASCII date
                        // fields can't panic the poller.
                        let u7 = u.floor_char_boundary(u.len().min(7));
                        let d7 = d.floor_char_boundary(d.len().min(7));
                        u[..u7].cmp(&d[..d7]) == std::cmp::Ordering::Greater
                    }
                    _ => false,
                },
            };
            if !newer {
                continue;
            }

            // B10: among the newer same-base entries, keep only the newest.
            // Strict `>` means an exact rank tie keeps the first in feed order.
            if best.is_none_or(|b| c.rank > b.rank) {
                best = Some(c);
            }
        }

        if let Some(c) = best {
            updates.push(OpdsUpdate {
                local_name: local_name.clone(),
                catalog_name: c.name.clone(),
                title: c.entry.title.clone(),
                download_url: c.url.clone(),
                digest: c.digest.clone(),
            });
        }
    }
    updates
}

/// "Newest wins" rank (B10) for multiple catalog entries matching one local
/// ZIM: the ZIM's date tag when present, else the feed `<updated>` YYYY-MM
/// prefix, else (0, 0). Tuple order means a dated entry beats an undated one,
/// and a later (year, month) beats an earlier one.
fn candidate_rank(cat_version: Option<(u32, u32)>, updated: Option<&str>) -> (u32, u32) {
    if let Some(v) = cat_version {
        return v;
    }
    let Some(u) = updated else {
        return (0, 0);
    };
    // Floor to a char boundary so a hostile non-ASCII `<updated>` can't panic
    // the slice (mirrors the `newer` fallback above).
    let u7 = u.floor_char_boundary(u.len().min(7));
    let p: Vec<&str> = u[..u7].split('-').collect();
    match p.as_slice() {
        [y, m] if y.len() == 4 && m.len() == 2 => (y.parse().unwrap_or(0), m.parse().unwrap_or(0)),
        _ => (0, 0),
    }
}

// ── `POST /catalog/match`: metadata enrichment for unindexed local rows ──

/// One local `zims` row considered for catalog-metadata matching
/// (`POST /catalog/match`): the name (canonical on-disk case) and the
/// current `index_status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalZimRow {
    /// `zims.name` (filename stem without `.zim`).
    pub name: String,
    /// `zims.index_status` (`"pending" | "indexing" | "ready" | "error"`).
    pub index_status: String,
}

/// Metadata to apply from one feed entry to one unindexed local row.
/// `None` fields are absent from the feed and stay untouched by the
/// update (present-only semantics — see [`match_local_to_catalog`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogMetadataUpdate {
    /// The local `zims.name` (canonical on-disk case) to update.
    pub name: String,
    /// Feed `<title>` → `display_title` (overwrites the pre-index stub title).
    pub display_title: Option<String>,
    /// Feed `<summary>` → `description`.
    pub description: Option<String>,
    /// Feed `<language>` → `language`.
    pub language: Option<String>,
    /// Feed `<publisher><name>` → `publisher`.
    pub publisher: Option<String>,
    /// Feed `<author><name>` → `creator`.
    pub creator: Option<String>,
    /// Feed `<dc:issued>` → `date` (the leading `YYYY-MM-DD`; `None` when
    /// the timestamp is absent or unparseable).
    pub date: Option<String>,
}

/// Match unindexed local ZIM rows against feed entries and produce the
/// metadata updates to apply (`POST /catalog/match`).
///
/// Eligibility: `index_status IN ('pending', 'error')` **and** the row's
/// name equals a feed entry's name case-insensitively — an EXACT stem
/// match only (Kiwix files keep their canonical naming; no fuzzy / base
/// matching, unlike [`find_updates`]). Indexed rows (`ready`, `indexing`)
/// are never touched: archive-derived metadata is authoritative once
/// indexed. When several feed entries share a stem, the first in feed
/// order wins (deterministic).
///
/// Present-only semantics: each field is set only when the feed entry
/// actually carries it (the parser never stores empty text — see
/// [`parse_catalog`]), so a sparse feed entry enriches without
/// clobbering.
pub fn match_local_to_catalog(
    entries: &[CachedCatalogEntry],
    local: &[LocalZimRow],
) -> Vec<CatalogMetadataUpdate> {
    let mut out = Vec::new();
    for row in local {
        if row.index_status != "pending" && row.index_status != "error" {
            continue;
        }
        let Some(entry) = entries
            .iter()
            .find(|e| e.name.eq_ignore_ascii_case(&row.name))
        else {
            continue;
        };
        out.push(CatalogMetadataUpdate {
            name: row.name.clone(),
            display_title: entry.title.clone(),
            description: entry.summary.clone(),
            language: entry.language.clone(),
            publisher: entry.publisher.clone(),
            creator: entry.author.clone(),
            date: issued_date_prefix(entry.issued.as_deref()),
        });
    }
    out
}

/// The leading `YYYY-MM-DD` of an RFC 3339 timestamp, when it parses as
/// a calendar date — `None` when the timestamp is absent or unparseable
/// (a bad `<dc:issued>` is skipped, never guessed at).
fn issued_date_prefix(issued: Option<&str>) -> Option<String> {
    let issued = issued?;
    // Floor to a char boundary so a hostile non-ASCII `<dc:issued>` can't
    // panic the byte slice (same idiom as `candidate_rank`).
    let end = issued.floor_char_boundary(10);
    if end < 10 {
        return None;
    }
    let prefix = &issued[..end];
    match chrono::NaiveDate::parse_from_str(prefix, "%Y-%m-%d") {
        Ok(d) => Some(d.format("%Y-%m-%d").to_string()),
        Err(_) => None,
    }
}

/// Extract the ZIM file name (without `.zim`) from a download URL.
///
/// Accepts both plain `.zim` URLs and the Kiwix v2 feed's `.zim.meta4`
/// metalink URLs (strip a trailing `.meta4` first, then the `.zim`
/// suffix — case-insensitive throughout). So
/// `.../devdocs_en_influxdata_2026-10.zim.meta4` →
/// `devdocs_en_influxdata_2026-10`.
pub fn catalog_name_from_url(url: &str) -> Option<String> {
    let file = url.rsplit('/').next()?.to_string();
    // Drop any query/fragment first, then the extension (case-insensitive).
    let file = strip_query_fragment(&file);
    let lower = file.to_ascii_lowercase();
    let name = lower
        .strip_suffix(".zim.meta4")
        .or_else(|| lower.strip_suffix(".zim"))?;
    (!name.is_empty()).then_some(name.to_string())
}

// ── Unit tests for the `POST /catalog/match` pure function ──────────────

#[cfg(test)]
fn feed_entry_for_match(name: &str) -> CachedCatalogEntry {
    CachedCatalogEntry {
        name: name.to_string(),
        title: Some(format!("Title {name}")),
        summary: Some(format!("Summary {name}")),
        language: Some("en".into()),
        author: Some("Author".into()),
        publisher: Some("Publisher".into()),
        issued: Some("2024-06-15T12:30:00Z".into()),
        download_url: format!("https://x/{name}.zim"),
        ..Default::default()
    }
}

#[cfg(test)]
fn local_row(name: &str, status: &str) -> LocalZimRow {
    LocalZimRow {
        name: name.to_string(),
        index_status: status.to_string(),
    }
}

#[cfg(test)]
mod match_local_to_catalog_tests {
    use super::*;

    #[test]
    fn matches_pending_row_by_exact_name_case_insensitively() {
        let entries = vec![feed_entry_for_match("wikipedia_en_all_maxi_2024-06")];
        // On-disk names keep their case; feed stems are lowercase.
        let local = vec![local_row("Wikipedia_EN_All_Maxi_2024-06", "pending")];
        let updates = match_local_to_catalog(&entries, &local);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].name, "Wikipedia_EN_All_Maxi_2024-06");
        assert_eq!(
            updates[0].display_title.as_deref(),
            Some("Title wikipedia_en_all_maxi_2024-06")
        );
        assert_eq!(
            updates[0].description.as_deref(),
            Some("Summary wikipedia_en_all_maxi_2024-06")
        );
        assert_eq!(updates[0].language.as_deref(), Some("en"));
        assert_eq!(updates[0].publisher.as_deref(), Some("Publisher"));
        assert_eq!(updates[0].creator.as_deref(), Some("Author"));
        assert_eq!(updates[0].date.as_deref(), Some("2024-06-15"));
    }

    #[test]
    fn no_match_for_unrelated_names() {
        let entries = vec![feed_entry_for_match("ted2024_multimaxi_2024-04")];
        let local = vec![local_row("wikipedia_en_all_maxi_2024-06", "pending")];
        assert!(match_local_to_catalog(&entries, &local).is_empty());
    }

    #[test]
    fn base_matching_is_not_done() {
        // The local row shares the feed entry's BASE but has a different
        // date tag → EXACT stem match only: no update.
        let entries = vec![feed_entry_for_match("wikipedia_en_all_maxi_2024-06")];
        let local = vec![local_row("wikipedia_en_all_maxi_2025-01", "pending")];
        assert!(match_local_to_catalog(&entries, &local).is_empty());
    }

    #[test]
    fn indexed_rows_are_never_touched() {
        let entries = vec![feed_entry_for_match("wiki_en_2024-06")];
        let local = vec![
            local_row("wiki_en_2024-06", "ready"),
            local_row("wiki_en_2024-06", "indexing"),
        ];
        assert!(match_local_to_catalog(&entries, &local).is_empty());
    }

    #[test]
    fn error_rows_are_eligible() {
        let entries = vec![feed_entry_for_match("wiki_en_2024-06")];
        let local = vec![local_row("wiki_en_2024-06", "error")];
        assert_eq!(match_local_to_catalog(&entries, &local).len(), 1);
    }

    #[test]
    fn present_only_semantics_for_sparse_entries() {
        // A feed entry that carries only a title: the other fields must
        // stay `None` (the UPDATE leaves those columns untouched).
        let entry = CachedCatalogEntry {
            name: "sparse_zim_2024-01".into(),
            title: Some("Only a title".into()),
            download_url: "https://x/sparse_zim_2024-01.zim".into(),
            ..Default::default()
        };
        let local = vec![local_row("sparse_zim_2024-01", "pending")];
        let updates = match_local_to_catalog(&[entry], &local);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].display_title.as_deref(), Some("Only a title"));
        assert!(updates[0].description.is_none());
        assert!(updates[0].language.is_none());
        assert!(updates[0].publisher.is_none());
        assert!(updates[0].creator.is_none());
        assert!(updates[0].date.is_none());
    }

    #[test]
    fn issued_date_parsing() {
        // Valid RFC 3339 → the leading YYYY-MM-DD.
        let d = issued_date_prefix(Some("2024-06-15T12:30:00Z"));
        assert_eq!(d.as_deref(), Some("2024-06-15"));
        // A bare date also works (no time component).
        assert_eq!(
            issued_date_prefix(Some("2024-06-15")).as_deref(),
            Some("2024-06-15")
        );
        // Unparseable / invalid calendar dates are skipped.
        assert_eq!(issued_date_prefix(Some("garbage")), None);
        assert_eq!(issued_date_prefix(Some("2024-13-45T00:00:00Z")), None);
        assert_eq!(issued_date_prefix(Some("2024-06")), None);
        assert_eq!(issued_date_prefix(None), None);
        // Hostile non-ASCII prefix must not panic the byte slice.
        assert_eq!(issued_date_prefix(Some("é日é日é日é日é日")), None);
    }

    #[test]
    fn first_feed_entry_wins_on_duplicate_stems() {
        let mut first = feed_entry_for_match("wiki_en_2024-06");
        first.title = Some("FIRST".into());
        let mut second = feed_entry_for_match("wiki_en_2024-06");
        second.title = Some("SECOND".into());
        let local = vec![local_row("wiki_en_2024-06", "pending")];
        let updates = match_local_to_catalog(&[first, second], &local);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].display_title.as_deref(), Some("FIRST"));
    }
}

/// Convenience: fetch the configured catalog and compare against `zims`.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{
        b64_decode, base_and_version, cache_entries_from_feed, catalog_name_from_url,
        check_opds_budget, entries_to_feed, find_updates, parse_catalog, parse_link_digest,
        CachedCatalogEntry, CatalogCache, FeedCache, OpdsEntry, OpdsLink, ZimDigest,
        CATALOG_CACHE_TTL, MAX_OPDS_BYTES,
    };

    const FEED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:opds="http://opds-spec.org/2010/catalog">
  <title>Kiwix catalog</title>
  <id>opds-catalog</id>
  <updated>2024-07-01T00:00:00Z</updated>
  <entry>
    <id>zim:wikipedia_en_all_maxi_2024-06</id>
    <title type="html">Wikipedia (en) — Maximum (2024-06)</title>
    <updated>2024-07-02T10:00:00Z</updated>
    <summary>Full Wikipedia in English.</summary>
    <link rel="http://opds-spec.org/acquisition/open-access"
          href="https://download.kiwix.org/zim/wikipedia/wikipedia_en_all_maxi_2024-06.zim"
          type="application/x-zim" length="1000000000"/>
    <link rel="http://opds-spec.org/image/thumbnail" href="https://example.com/thumb.png"/>
  </entry>
  <entry>
    <id>zim:wiktionary_simple_en_2023-12</id>
    <title>Wiktionary (simple en) (2023-12)</title>
    <updated>2024-01-05T00:00:00Z</updated>
    <link rel="http://opds-spec.org/acquisition/open-access"
          href="https://download.kiwix.org/zim/wiktionary/wiktionary_simple_en_2023-12.zim"
          type="application/x-zim"/>
  </entry>
</feed>"#;

    #[test]
    fn parse_catalog_entries() {
        let entries = parse_catalog(FEED);
        assert_eq!(entries.len(), 2);

        let e0 = &entries[0];
        assert_eq!(e0.id.as_deref(), Some("zim:wikipedia_en_all_maxi_2024-06"));
        assert!(e0.title.as_deref().unwrap().contains("Wikipedia"));
        assert_eq!(e0.updated.as_deref(), Some("2024-07-02T10:00:00Z"));
        // Only the acquisition link is selected as download URL; the
        // thumbnail link is present but ignored.
        assert_eq!(e0.links.len(), 2);
        assert_eq!(
            e0.download_url().as_deref(),
            Some("https://download.kiwix.org/zim/wikipedia/wikipedia_en_all_maxi_2024-06.zim")
        );

        let e1 = &entries[1];
        assert_eq!(
            e1.download_url().as_deref(),
            Some("https://download.kiwix.org/zim/wiktionary/wiktionary_simple_en_2023-12.zim")
        );
    }

    #[test]
    fn parse_catalog_tolerates_garbage() {
        // Truncated feed: the first entry is complete, the second is cut off.
        let truncated = &FEED[..FEED.find("</entry>").unwrap() + 8];
        let entries = parse_catalog(truncated);
        assert_eq!(entries.len(), 1);
        assert!(entries[0].download_url().is_some());
    }

    #[test]
    fn parse_catalog_empty() {
        assert!(parse_catalog("").is_empty());
        assert!(parse_catalog("<feed></feed>").is_empty());
    }

    #[test]
    fn base_and_version_parsing() {
        assert_eq!(
            base_and_version("wikipedia_en_all_maxi_2024-06"),
            ("wikipedia_en_all_maxi".to_string(), Some((2024, 6)))
        );
        assert_eq!(
            base_and_version("books_fr_all_2024-01-15"),
            ("books_fr_all".to_string(), Some((2024, 1)))
        );
        assert_eq!(
            base_and_version("stellarium_en_202311"),
            ("stellarium_en".to_string(), Some((2023, 11)))
        );
        // No date tail → base = full name.
        assert_eq!(
            base_and_version("wikipedia_en_all"),
            ("wikipedia_en_all".to_string(), None)
        );
        // A numeric-looking tail that isn't a date stays part of the base.
        assert_eq!(
            base_and_version("openstreetmap_us_2024x"),
            ("openstreetmap_us_2024x".to_string(), None)
        );
    }

    /// H1 (2026-10 review): a 6-BYTE multi-byte tail (e.g. `é中a` = 2+3+1
    /// bytes) used to hit the `y[..4]` / `y[4..]` byte slices mid-character
    /// and panic the OPDS poller. The arm is now ASCII-digit-only, so the
    /// tail is not a date tag: no panic, `None` version, name unchanged.
    #[test]
    fn base_and_version_multibyte_six_byte_tail_does_not_panic() {
        // 6 bytes, 3 chars — byte 4 is mid-`中`.
        assert_eq!(base_and_version("foo_é中a"), ("foo_é中a".to_string(), None));
        // The valid forms must still parse (regression guard on the guard).
        assert_eq!(
            base_and_version("foo_202406"),
            ("foo".to_string(), Some((2024, 6)))
        );
        assert_eq!(
            base_and_version("foo_2024-06"),
            ("foo".to_string(), Some((2024, 6)))
        );
        assert_eq!(
            base_and_version("foo_2024-06-01"),
            ("foo".to_string(), Some((2024, 6)))
        );
    }

    #[test]
    fn find_updates_detects_newer_version() {
        let entries = parse_catalog(FEED);
        // Local is the previous month's wikipedia, plus an unrelated ZIM.
        let local = vec![
            (
                "wikipedia_en_all_maxi_2024-05".to_string(),
                Some("2024-05-31".into()),
            ),
            ("wiktionary_simple_en_2023-12".to_string(), None), // already current
            ("other_zim".to_string(), None),
        ];
        let updates = find_updates(&entries, &local);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].local_name, "wikipedia_en_all_maxi_2024-05");
        assert_eq!(updates[0].catalog_name, "wikipedia_en_all_maxi_2024-06");
        assert!(updates[0].download_url.ends_with(".zim"));
    }

    #[test]
    fn find_updates_none_when_current() {
        let entries = parse_catalog(FEED);
        let local = vec![(
            "wikipedia_en_all_maxi_2024-06".to_string(),
            Some("2024-06-30".into()),
        )];
        assert!(find_updates(&entries, &local).is_empty());
    }

    #[test]
    fn catalog_name_from_url_variants() {
        assert_eq!(
            catalog_name_from_url("https://x/zim/wikipedia/a.zim").as_deref(),
            Some("a")
        );
        assert_eq!(
            catalog_name_from_url("https://x/a.zim?token=1").as_deref(),
            Some("a")
        );
        assert_eq!(catalog_name_from_url("https://x/nope.txt"), None);
        assert_eq!(catalog_name_from_url("https://x/"), None);
        // Kiwix v2 feed: acquisition links end in `.zim.meta4` (metalink).
        assert_eq!(
            catalog_name_from_url(
                "https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4"
            )
            .as_deref(),
            Some("devdocs_en_influxdata_2026-10")
        );
        // Case-insensitive suffix handling for the metalink form too.
        assert_eq!(
            catalog_name_from_url("https://x/A.B.ZIM.META4").as_deref(),
            Some("a.b")
        );
    }

    /// The Kiwix v2 feed shape (the shipped default endpoint): rich fields
    /// (`summary`, `language`, `<author><name>`, `<publisher><name>`,
    /// `<dc:issued>`, `<articleCount>`) and a `.zim.meta4` acquisition link.
    /// `dc:issued` arrives via quick-xml's `local_name()` as `issued`
    /// (prefix stripped), so the parser matches `issued`.
    #[test]
    fn parse_catalog_reads_kiwix_v2_rich_fields() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:dc="http://purl.org/dc/elements/1.1/">
  <title>Kiwix catalog</title>
  <id>opds-catalog</id>
  <entry>
    <id>devdocs_en_influxdata_2026-10</id>
    <title>Devdocs (en)</title>
    <updated>2026-12-02T23:37:14Z</updated>
    <summary>Description of the InfluxData Devdocs</summary>
    <language>en</language>
    <name>devdocs_en_influxdata_2026-10</name>
    <flavour>nopic</flavour>
    <category>Reference</category>
    <articleCount>53</articleCount>
    <mediaCount>0</mediaCount>
    <link rel="http://opds-spec.org/image/thumbnail" type="image/png"
          href="https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.png"/>
    <link rel="http://opds-spec.org/browse" type="text/html"
          href="https://devdocs.io/"/>
    <author><name>influxdata</name></author>
    <publisher><name>influxdata</name></publisher>
    <dc:issued>2026-10-07T10:23:40Z</dc:issued>
    <link rel="http://opds-spec.org/acquisition/open-access" type="application/x-zim"
          href="https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4"
          length="1873255"/>
  </entry>
</feed>"#;
        let entries = parse_catalog(xml);
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.id.as_deref(), Some("devdocs_en_influxdata_2026-10"));
        assert_eq!(e.title.as_deref(), Some("Devdocs (en)"));
        assert_eq!(e.updated.as_deref(), Some("2026-12-02T23:37:14Z"));
        assert_eq!(
            e.summary.as_deref(),
            Some("Description of the InfluxData Devdocs")
        );
        assert_eq!(e.language.as_deref(), Some("en"));
        assert_eq!(e.author.as_deref(), Some("influxdata"));
        assert_eq!(e.publisher.as_deref(), Some("influxdata"));
        assert_eq!(e.issued.as_deref(), Some("2026-10-07T10:23:40Z"));
        // The acquisition link is the `.meta4` metalink (rel contains
        // "acquisition") — the thumbnail/browse links are ignored.
        assert_eq!(
            e.download_url().as_deref(),
            Some(
                "https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4"
            )
        );
        // The `.meta4` URL yields a ZIM name, so the entry survives the
        // reduction to the cache shape (with today's old
        // `catalog_name_from_url` this feed produced ZERO entries).
        let cached = cache_entries_from_feed(&entries);
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].name, "devdocs_en_influxdata_2026-10");
        assert_eq!(
            cached[0].summary.as_deref(),
            Some("Description of the InfluxData Devdocs")
        );
        assert_eq!(cached[0].language.as_deref(), Some("en"));
        assert_eq!(cached[0].author.as_deref(), Some("influxdata"));
        assert_eq!(cached[0].publisher.as_deref(), Some("influxdata"));
        assert_eq!(cached[0].issued.as_deref(), Some("2026-10-07T10:23:40Z"));
        assert_eq!(
            cached[0].download_url,
            "https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4"
        );
        // Round-trip back to the feed shape (the poller's cache-hit path):
        // every rich field survives `entries_to_feed`.
        let feed = entries_to_feed(&cached);
        assert_eq!(
            feed[0].summary.as_deref(),
            Some("Description of the InfluxData Devdocs")
        );
        assert_eq!(feed[0].language.as_deref(), Some("en"));
        assert_eq!(feed[0].author.as_deref(), Some("influxdata"));
        assert_eq!(feed[0].publisher.as_deref(), Some("influxdata"));
        assert_eq!(feed[0].issued.as_deref(), Some("2026-10-07T10:23:40Z"));
    }

    // Build an acquisition entry for a given catalog ZIM name + optional feed
    // <updated>, bypassing XML parsing so the dedup tests stay focused.
    fn entry(name: &str, updated: Option<&str>) -> OpdsEntry {
        OpdsEntry {
            id: Some(format!("zim:{name}")),
            title: None,
            updated: updated.map(|s| s.to_string()),
            links: vec![OpdsLink {
                rel: Some("http://opds-spec.org/acquisition/open-access".into()),
                href: Some(format!("https://x/{name}.zim")),
                media_type: Some("application/x-zim".into()),
                hash: None,
                digest: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn find_updates_dedups_to_newest_per_base() {
        // B10: both wiki_2024-06 and wiki_2025-01 are newer than a local
        // wiki_2023-05 → exactly one update, the newest catalog entry.
        let entries = vec![
            entry("wiki_2024-06", Some("2024-07-01T00:00:00Z")),
            entry("wiki_2025-01", Some("2025-02-01T00:00:00Z")),
        ];
        let local = vec![("wiki_2023-05".to_string(), Some("2023-05-31".into()))];
        let updates = find_updates(&entries, &local);
        assert_eq!(updates.len(), 1, "one update per local ZIM (B10)");
        assert_eq!(updates[0].local_name, "wiki_2023-05");
        assert_eq!(updates[0].catalog_name, "wiki_2025-01");

        // Local already the newest → zero updates.
        let local_newest = vec![("wiki_2025-01".to_string(), Some("2025-01-31".into()))];
        assert!(find_updates(&entries, &local_newest).is_empty());
    }

    #[test]
    fn find_updates_undated_keeps_first_in_feed_order() {
        // Two undated same-base entries tie on rank (<updated> y,m) → the
        // first in feed order is kept (deterministic).
        let mut a = entry("wiki", Some("2024-03-01T00:00:00Z"));
        a.title = Some("first".into());
        let mut b = entry("wiki", Some("2024-03-01T00:00:00Z"));
        b.title = Some("second".into());
        let entries = vec![a, b];
        let local = vec![("wiki".to_string(), Some("2024-01-01".into()))];
        let updates = find_updates(&entries, &local);
        assert_eq!(updates.len(), 1, "one update for undated same-base (B10)");
        assert_eq!(
            updates[0].title.as_deref(),
            Some("first"),
            "first in feed order wins on a rank tie"
        );
    }

    // ── Publisher-digest parsing (SEC content-integrity version-key) ────────

    /// The SHA-256 of `"abc"` (NIST vector) in the two forms a catalog may
    /// declare — hex (`hash`) and base64 (`digest`).
    const SHA256_ABC_HEX: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const SHA256_ABC_B64: &str = "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=";

    #[test]
    fn digest_hex_normalized_to_lowercase() {
        let upper = SHA256_ABC_HEX.to_uppercase();
        let Some(d) = ZimDigest::parse(Some(upper.as_str()), None) else {
            panic!("uppercase hex must parse");
        };
        assert_eq!(
            d.value, SHA256_ABC_HEX,
            "hex claims are normalized to lowercase"
        );
    }

    #[test]
    fn digest_b64_normalizes_to_the_same_hex_claim() {
        let Some(d) = ZimDigest::parse(None, Some(SHA256_ABC_B64)) else {
            panic!("base64 digest must parse");
        };
        assert_eq!(d.value, SHA256_ABC_HEX, "b64 and hex forms must agree");
    }

    #[test]
    fn digest_both_attributes_present_must_agree() {
        assert_eq!(
            ZimDigest::parse(Some(SHA256_ABC_HEX), Some(SHA256_ABC_B64)).map(|d| d.value),
            Some(SHA256_ABC_HEX.to_string())
        );
        // A 32-byte base64 that CONTRADICTS the hex claim (not merely
        // malformed — a readable-but-different digest is the contradiction
        // the rejection rule exists for).
        let other = format!("{}=", "A".repeat(43)); // 32 zero bytes
        assert!(
            ZimDigest::parse(Some(SHA256_ABC_HEX), Some(other.as_str())).is_none(),
            "hash/digest disagreement must reject the whole claim"
        );
    }

    #[test]
    fn digest_malformed_degrades_to_not_declared() {
        assert!(ZimDigest::parse(Some("xyz"), None).is_none());
        assert!(ZimDigest::parse(Some(&"a".repeat(63)), None).is_none());
        assert!(ZimDigest::parse(Some(&"a".repeat(65)), None).is_none());
        assert!(ZimDigest::parse(
            Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015g"),
            None
        )
        .is_none());
        assert!(ZimDigest::parse(Some(""), None).is_none());
        assert!(ZimDigest::parse(None, Some("!!not-base64!!")).is_none());
        // 6 bytes, not 32.
        assert!(ZimDigest::parse(None, Some("Zm9vYmFy")).is_none());
        // 43 chars: a 32-byte encoding is 44 chars with `==` — the truncated
        // form must be rejected, not leniently decoded.
        assert!(ZimDigest::parse(None, Some(SHA256_ABC_B64.strip_suffix('=').unwrap())).is_none());
    }

    #[test]
    fn b64_decode_rfc4648_vectors() {
        // RFC 4648 §A.1.
        assert_eq!(b64_decode(""), Some(Vec::new()));
        assert_eq!(b64_decode("Zg=="), Some(b"f".to_vec()));
        assert_eq!(b64_decode("Zm8="), Some(b"fo".to_vec()));
        assert_eq!(b64_decode("Zm9v"), Some(b"foo".to_vec()));
        assert_eq!(b64_decode("Zm9vYg=="), Some(b"foob".to_vec()));
        assert_eq!(b64_decode("Zm9vYmE="), Some(b"fooba".to_vec()));
        assert_eq!(b64_decode("Zm9vYmFy"), Some(b"foobar".to_vec()));
        // Non-canonical inputs are rejected.
        assert!(b64_decode("Zm9=vYmFy").is_none(), "mid-string padding");
        assert!(b64_decode("Zm9vYmFy====").is_none(), "4+ pad chars");
        assert!(
            b64_decode("Zm9vYmF").is_none(),
            "length not a multiple of 4"
        );
        assert!(b64_decode("Zm9vYmF$").is_none(), "bad character");
    }

    // ── OPDS response byte budget (L1) ────────────────────────────────────

    /// L1: a declared `Content-Length` over the budget is rejected before
    /// the body is read.
    #[test]
    fn opds_budget_rejects_oversized_content_length() {
        let err = check_opds_budget(Some(MAX_OPDS_BYTES + 1), 0)
            .expect_err("oversized Content-Length must be rejected");
        assert!(
            err.to_string().contains("budget"),
            "oversized Content-Length must be a size-budget error: {err}"
        );
    }

    /// L1: a body over the budget (chunked, or a lying `Content-Length`) is
    /// rejected by the post-read check.
    #[test]
    fn opds_budget_rejects_oversized_body() {
        let err = check_opds_budget(Some(0), (MAX_OPDS_BYTES + 1) as usize)
            .expect_err("oversized body must be rejected");
        assert!(
            err.to_string().contains("budget"),
            "oversized body must be a size-budget error: {err}"
        );
    }

    /// L1: absent `Content-Length` and a body within budget pass (the
    /// post-read check is the only gate for chunked bodies); a declared
    /// `Content-Length` at the cap is the honest-catalog boundary case.
    #[test]
    fn opds_budget_allows_within_budget() {
        assert!(check_opds_budget(None, 1024).is_ok());
        assert!(check_opds_budget(Some(MAX_OPDS_BYTES), MAX_OPDS_BYTES as usize).is_ok());
    }

    #[test]
    fn parse_catalog_reads_digest_attributes_from_acquisition_link() {
        let hex = SHA256_ABC_HEX;
        let feed = format!(
            r#"<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <id>zim:wiki_2024-06</id>
    <title>Wiki</title>
    <link rel="http://opds-spec.org/acquisition/open-access"
          href="https://x/wiki_2024-06.zim" type="application/x-zim"
          hash="{hex}"/>
  </entry>
</feed>"#
        );
        let entries = parse_catalog(&feed);
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.links[0].hash.as_deref(), Some(hex));
        assert_eq!(
            e.download_digest().map(|d| d.value),
            Some(hex.to_string()),
            "the claim must come from the same link the URL does"
        );

        // The live Kiwix feed shape (type + length only) declares nothing.
        let live = parse_catalog(FEED);
        assert!(live.iter().all(|e| e.download_digest().is_none()));
    }

    #[test]
    fn parse_link_digest_takes_hash_over_digest() {
        // Both present and equal → the normalized claim (hash is the primary
        // form; the result is the same either way).
        let d = parse_link_digest(Some(SHA256_ABC_HEX), Some(SHA256_ABC_B64))
            .expect("agreement must parse");
        assert_eq!(d.value, SHA256_ABC_HEX);
    }

    #[test]
    fn find_updates_propagates_the_declared_digest() {
        let hex = SHA256_ABC_HEX;
        let feed = format!(
            r#"<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <id>zim:wiki_2024-06</id>
    <title>Wiki</title>
    <link rel="http://opds-spec.org/acquisition/open-access"
          href="https://x/wiki_2024-06.zim" type="application/x-zim" hash="{hex}"/>
  </entry>
</feed>"#
        );
        let entries = parse_catalog(&feed);
        let local = vec![("wiki_2024-01".to_string(), Some("2024-01-31".into()))];
        let updates = find_updates(&entries, &local);
        assert_eq!(updates.len(), 1);
        assert_eq!(
            updates[0].digest.as_ref().map(|d| d.value.as_str()),
            Some(hex),
            "the update must carry the publisher's claim for the queue guard"
        );
    }

    #[test]
    fn find_updates_keeps_distinct_bases_sharing_prefix() {
        // Risk guard: `wikipedia_en_all` vs `wikipedia_en_all_maxi` are
        // different bases even though one is a prefix of the other → each
        // local ZIM must still get its own update (dedup must not merge them).
        let entries = vec![
            entry("wikipedia_en_all_2024-06", Some("2024-07-01T00:00:00Z")),
            entry(
                "wikipedia_en_all_maxi_2024-06",
                Some("2024-07-01T00:00:00Z"),
            ),
        ];
        let local = vec![
            (
                "wikipedia_en_all_2024-01".to_string(),
                Some("2024-01-31".into()),
            ),
            (
                "wikipedia_en_all_maxi_2024-01".to_string(),
                Some("2024-01-31".into()),
            ),
        ];
        let updates = find_updates(&entries, &local);
        assert_eq!(updates.len(), 2, "distinct bases must not be merged");
        let names: Vec<&str> = updates.iter().map(|u| u.catalog_name.as_str()).collect();
        assert!(names.contains(&"wikipedia_en_all_2024-06"));
        assert!(names.contains(&"wikipedia_en_all_maxi_2024-06"));
    }

    // ── cache_entries_from_feed ───────────────────────────────────────────

    #[test]
    fn cache_entries_keeps_entries_with_acquisition_links() {
        let feed = vec![OpdsEntry {
            title: Some("Wikipedia EN".into()),
            updated: Some("2024-06-01T00:00:00Z".into()),
            id: Some("zim:wikipedia_en".into()),
            links: vec![OpdsLink {
                rel: Some("http://opds-spec.org/acquisition/open-access".into()),
                href: Some("https://example.org/zim/wikipedia_en_all_maxi_2024-06.zim".into()),
                media_type: Some("application/x-zim".into()),
                hash: None,
                digest: None,
            }],
            ..Default::default()
        }];
        let cached = cache_entries_from_feed(&feed);
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].name, "wikipedia_en_all_maxi_2024-06");
        assert_eq!(cached[0].title.as_deref(), Some("Wikipedia EN"));
        assert_eq!(cached[0].updated.as_deref(), Some("2024-06-01T00:00:00Z"),);
        assert_eq!(
            cached[0].download_url,
            "https://example.org/zim/wikipedia_en_all_maxi_2024-06.zim",
        );
    }

    #[test]
    fn cache_entries_skips_entries_without_links() {
        let feed = vec![OpdsEntry {
            title: Some("Broken entry".into()),
            updated: None,
            id: None,
            links: vec![],
            ..Default::default()
        }];
        assert!(cache_entries_from_feed(&feed).is_empty());
    }

    /// The cache shape carries the publisher digest claim: an entry parsed
    /// from a feed that declares a `hash` attribute keeps it through the
    /// reduction to `CachedCatalogEntry` (the poller's version-key check
    /// depends on it via `entries_to_feed`).
    #[test]
    fn cache_entries_carry_the_publisher_digest_claim() {
        let claim = "a".repeat(64);
        let feed = vec![OpdsEntry {
            id: None,
            title: Some("Wikipedia EN".into()),
            updated: None,
            links: vec![OpdsLink {
                rel: Some("http://opds-spec.org/acquisition/open-access".into()),
                href: Some("https://x/wikipedia_en_all_maxi_2024-06.zim".to_string()),
                media_type: Some("application/x-zim".into()),
                hash: Some(claim.clone()),
                digest: None,
            }],
            ..Default::default()
        }];
        let cached = cache_entries_from_feed(&feed);
        assert_eq!(
            cached[0].digest.as_ref().map(|d| d.value.as_str()),
            Some(claim.as_str()),
            "the normalized claim survives the reduction"
        );
    }

    /// Round-trip: `entries_to_feed` reconstructs an `OpdsEntry` view whose
    /// download URL, digest claim, title, and `updated` match the cached
    /// entry — i.e. the poller's update check can run on a cache-hit feed.
    #[test]
    fn entries_to_feed_round_trips_url_title_updated_and_digest() {
        let digest = ZimDigest::parse(Some(&"b".repeat(64)), None).unwrap();
        let cached = vec![CachedCatalogEntry {
            name: "wikipedia_en_all_maxi_2024-06".into(),
            title: Some("Wikipedia EN".into()),
            updated: Some("2024-07-02T10:00:00Z".into()),
            download_url: "https://x/wikipedia_en_all_maxi_2024-06.zim".into(),
            digest: Some(digest.clone()),
            ..Default::default()
        }];
        let feed = entries_to_feed(&cached);
        assert_eq!(feed.len(), 1);
        assert_eq!(
            feed[0].download_url().as_deref(),
            Some("https://x/wikipedia_en_all_maxi_2024-06.zim"),
        );
        assert_eq!(
            feed[0].download_digest().as_ref(),
            Some(&digest),
            "the digest claim survives the reconstruction"
        );
        assert_eq!(feed[0].updated.as_deref(), Some("2024-07-02T10:00:00Z"));
        assert_eq!(feed[0].title.as_deref(), Some("Wikipedia EN"));
    }

    /// The shared-cache contract the two consumers rely on: empty cache is
    /// a miss; a just-stored view is fresh FOR ITS URL only (a URL change
    /// is a miss by construction); a view older than `CATALOG_CACHE_TTL`
    /// is a miss (the single staleness predicate site).
    #[test]
    fn feed_cache_url_key_and_ttl_govern_hits() {
        let cache = FeedCache::new();
        let entries = std::sync::Arc::new(vec![CachedCatalogEntry {
            name: "wikipedia_en_all_maxi_2024-06".into(),
            download_url: "https://x/wikipedia_en_all_maxi_2024-06.zim".into(),
            ..Default::default()
        }]);
        assert!(
            cache.fresh("http://a.example/opds").is_none(),
            "empty cache"
        );
        cache.store("http://a.example/opds", entries.clone());
        assert!(
            cache.fresh("http://a.example/opds").is_some(),
            "just-stored view is fresh"
        );
        assert!(
            cache.fresh("http://b.example/opds").is_none(),
            "a different feed URL is a miss by construction"
        );
        // Age the stored view past the TTL (test-only direct access to the
        // private Mutex — same-module test).
        *cache.0.lock().unwrap() = Some(CatalogCache {
            url: "http://a.example/opds".into(),
            fetched_at: chrono::Utc::now()
                - chrono::Duration::seconds(CATALOG_CACHE_TTL.as_secs() as i64 + 1),
            entries,
        });
        assert!(
            cache.fresh("http://a.example/opds").is_none(),
            "a view older than the TTL is a miss"
        );
    }

    /// End-to-end over the cached shape (the poller's cache-hit path):
    /// `find_updates` on a cache-reconstructed feed detects the newer
    /// catalog version for a local ZIM.
    #[test]
    fn find_updates_runs_on_cache_reconstructed_feed() {
        let cached = vec![CachedCatalogEntry {
            name: "wikipedia_en_all_maxi_2024-06".into(),
            title: Some("Wikipedia EN".into()),
            download_url: "https://x/wikipedia_en_all_maxi_2024-06.zim".into(),
            ..Default::default()
        }];
        let feed = entries_to_feed(&cached);
        let local = vec![("wikipedia_en_all_maxi_2023-05".to_string(), None)];
        let updates = find_updates(&feed, &local);
        assert_eq!(updates.len(), 1, "the newer catalog version is an update");
        assert_eq!(
            updates[0].download_url,
            "https://x/wikipedia_en_all_maxi_2024-06.zim"
        );
    }
}
