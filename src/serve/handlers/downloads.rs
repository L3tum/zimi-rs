//! Download-queue handlers: list, enqueue (with SSRF guard and URL-dedup),
//! and cancel.
use axum::extract::{Path as AxumPath, State};
use axum::response::Json;
use serde::Deserialize;

use crate::serve::openapi::ErrorResponse;
use crate::AppState;

use super::OkIdResponse;

/// BUG-4: application-level cap for `POST /downloads` URLs (`downloads.url` is
/// TEXT). Longer URLs are rejected pre-DB — they are not a realistic download
/// target and would bloat the queue table + log lines.
const MAX_DOWNLOAD_URL_BYTES: usize = 2048;

// ─── Downloads: response/request DTOs (OpenAPI schemas) ──────────────────────

/// A single entry in the download queue (one `downloads` table row).
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct Download {
    /// Download id.
    pub id: i32,
    /// Display name (also the `.part` file basename).
    pub name: String,
    /// Download URL (redacted for unauthenticated callers — SEC-L1).
    pub url: String,
    /// One of: queued, downloading, complete, seeding, error, cancelled.
    pub status: String,
    /// 0.0–1.0 (fraction of the download complete).
    pub progress: f64,
    /// Download speed in bytes/sec, when known.
    pub speed_bps: Option<i64>,
    /// Estimated time remaining in seconds, when known.
    pub eta_secs: Option<i64>,
    /// Current share ratio (torrents; null for direct downloads).
    pub ratio: Option<f64>,
    /// Upload speed in bytes/sec (torrents).
    pub up_speed_bps: Option<i64>,
    /// Number of seeding peers (torrents).
    pub num_seeds: Option<i64>,
    /// Failure message for `error`-status rows (redacted for unauthenticated callers).
    pub error: Option<String>,
    /// RFC3339 timestamp.
    pub created_at: String,
}

/// `GET /downloads` response: the download queue.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct ListDownloadsResponse {
    /// Queue entries (latest 500, newest first).
    pub downloads: Vec<Download>,
}

/// `POST /downloads` response: the newly queued download.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct DownloadQueuedResponse {
    /// New download id.
    pub id: i32,
    /// Always `"queued"`.
    pub status: String,
}

// ─── Downloads ────────────────────────────────────────────────────────────────

/// `GET /downloads` — list the download queue; URLs, names, and error text
/// are redacted for unauthenticated callers (SEC-L1/SEC-L1b).
#[utoipa::path(
    get,
    path = "/downloads",
    responses(
        (status = 200, description = "Download queue", body = ListDownloadsResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    )
)]
pub async fn list_downloads(
    State(state): State<AppState>,
    auth: crate::serve::middleware::AuthContext,
) -> Result<Json<ListDownloadsResponse>, crate::error::Error> {
    let rows = crate::db::downloads::list_downloads(&state.db).await?;

    // SEC-L1: a full download URL is topology (LAN mirrors, internal hosts
    // when `downloads.allow_private_networks` is on). Redact it for
    // unauthenticated callers, mirroring `get_settings` (S6) and
    // `list_zims` (WP3.7); authenticated callers get the userinfo-stripped
    // URL (`redact_url`) as before. SEC-L1b: `name` (often the mirror
    // filename / internal host) and `error` (upstream failures can embed
    // internal hosts/ports) are topology too, so redact those as well for
    // unauthenticated callers.
    let downloads: Vec<Download> = rows
        .iter()
        .map(|r| {
            let url = if auth.authenticated {
                crate::redact_url(&r.url)
            } else {
                "[redacted]".to_string()
            };
            let name = if auth.authenticated {
                r.name.clone()
            } else {
                "[redacted]".to_string()
            };
            let error = if auth.authenticated {
                r.error.clone()
            } else {
                r.error.as_ref().map(|_| "[redacted]".to_string())
            };
            Download {
                id: r.id,
                name,
                url,
                status: r.status.clone(),
                progress: r.progress as f64,
                speed_bps: r.speed_bps,
                eta_secs: r.eta_secs,
                ratio: r.ratio.map(|v| v as f64),
                up_speed_bps: r.up_speed_bps,
                num_seeds: r.num_seeds,
                error,
                created_at: r.created_at.to_rfc3339(),
            }
        })
        .collect();

    Ok(Json(ListDownloadsResponse { downloads }))
}

/// `POST /downloads` request body.
#[derive(Deserialize, utoipa::ToSchema)]
pub struct AddDownloadBody {
    /// Direct `.zim` URL, `.zim.meta4` metalink URL (resolved to a direct
    /// mirror before enqueue), or torrent URL (torrents require
    /// qBittorrent).
    pub url: String,
    /// Display name; derived from the URL when omitted (for metalinks,
    /// from the metalink's file name).
    pub name: Option<String>,
}

/// `POST /downloads` — enqueue a direct `.zim` URL, a `.zim.meta4`
/// metalink (resolved to a direct mirror URL + sha-256 claim before
/// enqueue), or a torrent (torrents require qBittorrent). Runs the SSRF
/// guard and rejects duplicate URL/name pairs already in the queue.
#[utoipa::path(
    post,
    path = "/downloads",
    request_body = AddDownloadBody,
    responses(
        (status = 200, description = "Download queued", body = DownloadQueuedResponse),
        (status = 400, description = "Invalid URL", body = ErrorResponse),
        (status = 409, description = "A download for this URL is already queued or in \
        progress", body = ErrorResponse),
        (status = 502, description = "Upstream request failed (metalink resolution)", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn add_download(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    Json(body): Json<AddDownloadBody>,
) -> Result<Json<DownloadQueuedResponse>, crate::error::Error> {
    let url = body.url.trim().to_string();
    if url.is_empty() {
        return Err(crate::error::Error::InvalidInput("url is required".into()));
    }
    // BUG-4: reject oversized URLs before any DB touch (pre-DB guard).
    if url.len() > MAX_DOWNLOAD_URL_BYTES {
        return Err(crate::error::Error::InvalidInput(format!(
            "url is too long ({} bytes, max {})",
            url.len(),
            MAX_DOWNLOAD_URL_BYTES
        )));
    }

    // `.meta4` metalink URLs (the Kiwix v2 catalog's acquisition links) are
    // resolved to a direct `.zim` mirror URL BEFORE the direct/torrent
    // classification: the queue row then carries the mirror URL (a plain
    // direct download — no qBittorrent needed) plus the metalink's
    // publisher-declared sha-256 claim (the finalize path verifies the
    // fetched bytes against it).
    let (final_url, meta4_name, sha256_claim) = if crate::torrent::metalink::is_meta4_url(&url) {
        let settings = state.settings.clone();
        let provider: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
            std::sync::Arc::new(move || settings.downloads_allow_private_networks());
        let info = match crate::torrent::metalink::resolve_metalink(&url, &provider).await {
            Ok(info) => info,
            // Transport / non-2xx failures pass through unchanged:
            // `Error::Http` → 502 "upstream request failed" (the
            // operator log carries the detail at the response
            // boundary).
            Err(crate::error::Error::Http(e)) => return Err(crate::error::Error::Http(e)),
            // Content-level rejections (oversized body, no `<file>`
            // element, no `.zim` mirror, SSRF-blocked mirror host)
            // keep their detail in the log (warned at the rejection
            // site inside `resolve_metalink`); SEC-L2 — the client
            // gets a generic message.
            Err(e) => {
                // S2: `url` is request-body text and `e` can echo
                // document/URL-sourced strings; route both through the
                // shared sanitizer (control chars stripped, 512-char
                // clamp) so a logged value cannot forge extra journald
                // lines — util::sanitize is the repo's generic string
                // sanitizer (audit::sanitize re-exports it).
                tracing::warn!(
                    "metalink resolve failed for {}: {}",
                    crate::util::sanitize(&url),
                    crate::util::sanitize(&e.to_string())
                );
                return Err(crate::error::Error::InvalidInput(
                    "the metalink could not be resolved to a ZIM download".into(),
                ));
            }
        };
        // Name = `{stem}.zim` (B1): the stem is the metalink `<file name>`
        // attribute (case-insensitive `.zim` stripped) or the mirror URL's
        // filename stem when the document omits the attribute. Carrying the
        // `.zim` keeps the staged `.part` file and the installed file in the
        // extension space the library scanner requires (an extensionless
        // install is never registered — the B1 symptom), and makes this
        // row's dedup key identical to a plain-URL row's for the same ZIM
        // (one live row instead of two — the double download is gone).
        let name =
            metalink_row_name(info.filename.as_deref(), &info.best_url).ok_or_else(|| {
                crate::error::Error::InvalidInput(
                    "the metalink could not be resolved to a ZIM download".into(),
                )
            })?;
        (info.best_url, Some(name), info.sha256)
    } else {
        (url.clone(), None, None)
    };

    // Torrent URLs (non-.zim) need qBittorrent; reject early for clear feedback.
    let is_direct = crate::torrent::is_direct_zim_url(&final_url);
    if !is_direct && state.torrent.current().is_none() {
        return Err(crate::error::Error::InvalidInput(
            "qBittorrent is not configured — only direct .zim URLs are supported".into(),
        ));
    }
    // SSRF guard at the API boundary for immediate feedback (the poller
    // re-validates at enqueue time as defense in depth).
    {
        let allow_private = state.settings.downloads_allow_private_networks();
        let check = if is_direct {
            crate::netguard::validate_download_url(&final_url, allow_private)
        } else {
            crate::netguard::assert_host_not_blocked(&final_url, allow_private, false)
        };
        check?;
    }

    let name = body
        .name
        .clone()
        .or(meta4_name)
        .unwrap_or_else(|| default_download_name(&final_url));
    // The name is spliced into a file path under the ZIM dir — reject
    // traversal attempts before anything touches the database.
    crate::torrent::files::validate_download_name(&name)?;

    // Dedup + insert (BUG-3: one live download per URL **and** per name — the
    // `.part` file is named `{name}.part`). The 003/011 partial unique indexes
    // are the authority; the repo's `23505` path closes the concurrent-POST race.
    match crate::db::downloads::insert_download(
        &state.db,
        &name,
        &final_url,
        sha256_claim.as_deref(),
    )
    .await?
    {
        crate::db::downloads::InsertOutcome::Inserted(id) => {
            // The queue event is the audit anchor for "what did the service
            // start downloading for me"; the URL is recorded userinfo-
            // stripped (OWASP: no credentials in logs) and only the row
            // name + id land in `target`.
            crate::audit::request(
                &state,
                &meta,
                "download",
                "download.queued",
                Some(name.clone()),
                "started",
                Some(serde_json::json!({
                    "id": id,
                    "url": crate::util::redact_url(&final_url),
                })),
            );
            Ok(Json(DownloadQueuedResponse {
                id,
                status: "queued".into(),
            }))
        }
        crate::db::downloads::InsertOutcome::Duplicate => Err(crate::error::Error::Conflict(
            "a download for this URL or name is already in progress".into(),
        )),
    }
}

/// The stem (no `.zim` suffix, case-insensitive) of a ZIM file name —
/// `None` when the name is empty after stripping. Used to derive the
/// download-row name from a metalink's `<file name>` attribute.
fn zim_file_stem(filename: &str) -> Option<String> {
    let lower = filename.to_ascii_lowercase();
    lower
        .strip_suffix(".zim")
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// The download-row name for a resolved `.meta4` metalink: `{stem}.zim`,
/// where the stem comes from the metalink's `<file name>` attribute or,
/// when the document omits it, from the mirror URL's filename
/// (`catalog_name_from_url` strips `.zim`/`.zim.meta4`). `None` when
/// neither source yields a stem. See the `add_download` call site for the
/// B1 rationale (extension space + dedup key).
fn metalink_row_name(filename: Option<&str>, mirror_url: &str) -> Option<String> {
    let stem = filename
        .and_then(zim_file_stem)
        .or_else(|| crate::torrent::opds::catalog_name_from_url(mirror_url))?;
    Some(format!("{stem}.zim"))
}

/// Derive a default download name from a URL: last path segment with the
/// query string **and** the fragment stripped (B9: a URL with `#frag` would
/// otherwise produce a name containing `#`, illegal in the part file name).
/// Same strip order as `is_direct_zim_url`.
pub(crate) fn default_download_name(url: &str) -> String {
    let seg = url.rsplit('/').next().unwrap_or("unknown");
    crate::torrent::strip_query_fragment(seg).to_string()
}

/// `DELETE /downloads/{id}` — cancel a download (409 if it exists but is not
/// cancellable in its current state, 404 if it does not exist).
#[utoipa::path(
    delete,
    path = "/downloads/{id}",
    params(
        ("id" = i32, Path, description = "Download id")
    ),
    responses(
        (status = 200, description = "Download cancelled", body = OkIdResponse),
        (status = 404, description = "Download not found", body = ErrorResponse),
        (status = 409, description = "Download is not cancellable in its current \
        state", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn cancel_download(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    AxumPath(id): AxumPath<i32>,
) -> Result<Json<OkIdResponse>, crate::error::Error> {
    match crate::db::downloads::cancel_download(&state.db, id).await? {
        crate::db::downloads::CancelOutcome::Cancelled(id) => {
            crate::audit::request(
                &state,
                &meta,
                "download",
                "download.cancelled",
                Some(id.to_string()),
                "ok",
                None,
            );
            Ok(Json(OkIdResponse { ok: true, id }))
        }
        // BUG-16c: distinguish "row exists but is not cancellable" (a
        // complete/cancelled/… row) from "row does not exist". The former is a
        // conflict (409) — the caller already holds the id — the latter is 404.
        crate::db::downloads::CancelOutcome::NotCancellable { status } => {
            Err(crate::error::Error::Conflict(format!(
                "download {id} is not cancellable (status: {status})"
            )))
        }
        crate::db::downloads::CancelOutcome::NotFound => Err(crate::error::Error::NotFound(
            format!("download {id} not found"),
        )),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{default_download_name, metalink_row_name, zim_file_stem};

    /// `strip_query_fragment` keeps the piece before the **first** `?` or `#`
    /// (single `split(['?', '#'])` pass), so whichever delimiter appears first
    /// wins — a fragment before a query still strips at the `#`.
    #[test]
    fn plain_url_takes_last_path_segment() {
        assert_eq!(default_download_name("http://x.com/foo/bar.zim"), "bar.zim");
    }

    #[test]
    fn strips_query_and_fragment_from_last_segment() {
        assert_eq!(
            default_download_name("http://x.com/a/b.zim?sig=1#f"),
            "b.zim"
        );
        assert_eq!(default_download_name("http://x.com/a/b.zim?sig=1"), "b.zim");
        assert_eq!(default_download_name("http://x.com/a/b.zim#f"), "b.zim");
        // Fragment before query: still stripped at the first delimiter.
        assert_eq!(default_download_name("http://x.com/a/b.zim#f?q=1"), "b.zim");
    }

    #[test]
    fn empty_string_yields_empty_name_not_unknown() {
        // `"".rsplit('/')` yields one empty segment, so the
        // `unwrap_or("unknown")` fallback is unreachable for every input —
        // pinning the real behavior: empty input maps to `""`.
        assert_eq!(default_download_name(""), "");
    }

    #[test]
    fn trailing_slash_yields_empty_name() {
        // Regression pin: `rsplit('/')` on a trailing-slash URL yields an
        // empty last segment, so the name is `""` (empty names are rejected
        // later by `validate_download_name` in `queue_download`).
        assert_eq!(default_download_name("http://x.com/a/"), "");
    }

    #[test]
    fn url_without_slash_uses_whole_input_stripped() {
        assert_eq!(default_download_name("bare.zim"), "bare.zim");
        assert_eq!(default_download_name("bare.zim?sig=1"), "bare.zim");
    }

    /// B1: the metalink row name is `{stem}.zim` — the `<file name>` stem
    /// (case-insensitive `.zim` stripped) plus the extension the library
    /// scanner requires.
    #[test]
    fn metalink_row_name_is_stem_plus_zim() {
        assert_eq!(
            metalink_row_name(Some("devdocs_en_influxdata_2026-10.zim"), "http://m/x.zim")
                .as_deref(),
            Some("devdocs_en_influxdata_2026-10.zim")
        );
        // An attribute WITHOUT the `.zim` extension is not a stem source
        // (`zim_file_stem` requires the extension — pre-existing stem-source
        // semantics, unchanged by the fix): the mirror URL's filename stem
        // is used instead.
        assert_eq!(
            metalink_row_name(Some("devdocs_en_influxdata_2026-10"), "http://m/x.zim").as_deref(),
            Some("x.zim")
        );
        // Case-insensitive extension strip; the stem is lowercased by
        // `zim_file_stem`, so the row name is lowercase stem + `.zim`.
        assert_eq!(
            metalink_row_name(Some("Devdocs_En_2026-10.ZIM"), "http://m/x.zim").as_deref(),
            Some("devdocs_en_2026-10.zim")
        );
    }

    /// B1: without the `<file name>` attribute the mirror URL's filename
    /// stem is used (`.meta4` URLs work too — `catalog_name_from_url`
    /// strips the extension).
    #[test]
    fn metalink_row_name_falls_back_to_mirror_url() {
        assert_eq!(
            metalink_row_name(
                None,
                "https://mirror.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim",
            )
            .as_deref(),
            Some("devdocs_en_influxdata_2026-10.zim")
        );
        assert_eq!(
            metalink_row_name(
                None,
                "https://mirror.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4",
            )
            .as_deref(),
            Some("devdocs_en_influxdata_2026-10.zim")
        );
    }

    /// B1: `None` when neither source yields a stem — the handler maps
    /// this to the generic "could not be resolved" 400.
    #[test]
    fn metalink_row_name_none_without_any_stem_source() {
        assert_eq!(metalink_row_name(None, "http://mirror.example/"), None);
        // An attribute that is ONLY the extension strips to an empty stem.
        assert_eq!(
            metalink_row_name(Some(".zim"), "http://mirror.example/"),
            None
        );
    }

    /// `zim_file_stem` table test (fast-follow from the 2026-12 themed
    /// review): the stem source for metalink row names lowercases the
    /// whole name and strips a trailing `.zim` (case-insensitive); `None`
    /// when the name is empty, has no `.zim` suffix, or is only the
    /// extension.
    #[test]
    fn zim_file_stem_table() {
        assert_eq!(zim_file_stem("wikipedia.zim").as_deref(), Some("wikipedia"));
        assert_eq!(
            zim_file_stem("devdocs_en_influxdata_2026-10.zim").as_deref(),
            Some("devdocs_en_influxdata_2026-10")
        );
        assert_eq!(zim_file_stem("a.b.zim").as_deref(), Some("a.b"));
        // Whole name lowercased (not just suffix-stripped from original
        // case).
        assert_eq!(
            zim_file_stem("Wiki_Pedia.ZIM").as_deref(),
            Some("wiki_pedia")
        );
        // Extension-only name strips to an empty stem.
        assert_eq!(zim_file_stem(".zim"), None);
        // No `.zim` suffix is not a stem source.
        assert_eq!(zim_file_stem("zim"), None);
        assert_eq!(zim_file_stem("archive.tar"), None);
        assert_eq!(zim_file_stem(""), None);
    }

    /// B1 dedup-key proof: for the same ZIM, the metalink row name equals
    /// the plain-URL row name — the `uq_downloads_active_name` partial
    /// unique index (same-name active rows → `InsertOutcome::Duplicate`
    /// → 409, covered by `enqueue_rejects_same_name_active_row` in
    /// `tests/integration/zims.rs`) then sees ONE dedup key, so a
    /// plain-URL queue and a metalink queue of the same ZIM cannot both
    /// be live. The pre-fix bare-stem name was a different key — two
    /// live rows, one downloading the same file twice.
    #[test]
    fn metalink_and_plain_url_rows_share_the_dedup_key() {
        let plain = default_download_name(
            "https://mirror.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim",
        );
        let via_attribute =
            metalink_row_name(Some("devdocs_en_influxdata_2026-10.zim"), "unused").unwrap();
        let via_mirror = metalink_row_name(
            None,
            "https://mirror.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim",
        )
        .unwrap();
        assert_eq!(plain, "devdocs_en_influxdata_2026-10.zim");
        assert_eq!(via_attribute, plain);
        assert_eq!(via_mirror, plain);
    }

    // ── Y1 (2026-12): the handler's `.meta4` branch semantics ─────────────
    //
    // The settled handler resolves through `resolve_metalink` with
    // `host_pins = &[]` (real DNS) and netguard hard-blocks loopback for
    // downloads — a wiremock 127.0.0.1 socket is therefore unreachable by
    // the handler's production fetch path by construction (the same
    // reason `opds_check_rejects_loopback_url_before_http` pins). Y1
    // pins what the branch CAN be observed for end-to-end: the settled
    // error remap (SSRF → generic 400; DNS/Upstream → generic 400, NOT
    // the 502 path) plus the success-path data contract at the branch's
    // own primitives (resolve → row name → row insert).

    /// Y1 — handler `.meta4` branch, SSRF case: a loopback `.meta4` URL
    /// (wiremock's own URI) is rejected with the settled GENERIC client
    /// message — every non-`Error::Http` resolve failure is remapped to
    /// the SEC-L2 generic ("the metalink could not be resolved to a ZIM
    /// download" → HTTP 400), and the rejection happens BEFORE any HTTP
    /// I/O (wiremock receives zero requests). DB-less (dead pool): the
    /// failure path touches no database.
    #[tokio::test]
    async fn add_download_meta4_loopback_url_rejects_with_generic_message_and_no_http() {
        use wiremock::MockServer;
        let server = MockServer::start().await;
        let pool = crate::testing::dead_pool();
        let settings = crate::settings::SettingsCache::new_with_map(
            pool.clone(),
            crate::settings::default_settings(),
            std::collections::HashMap::new(),
        );
        let state = crate::testing::state_from_parts(pool, settings);
        let body = super::AddDownloadBody {
            url: format!("{}/x.zim.meta4", server.uri()),
            name: None,
        };
        let err = super::add_download(
            axum::extract::State(state),
            crate::serve::middleware::AuditMeta::synthetic("unit"),
            axum::extract::Json(body),
        )
        .await
        .expect_err("loopback metalink URL must be rejected");
        match err {
            crate::error::Error::InvalidInput(msg) => assert_eq!(
                msg, "the metalink could not be resolved to a ZIM download",
                "the settled SEC-L2 generic message"
            ),
            other => panic!("expected the generic InvalidInput remap, got {other:?}"),
        }
        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "the SSRF gate must fire before any HTTP I/O"
        );
    }

    /// Y1 — handler `.meta4` branch, upstream-failure remap: a named-host
    /// `.meta4` URL that fails DNS (`*.invalid` — the RFC 6761 reserved
    /// TLD, guaranteed unresolvable) is settled as `Error::Upstream` (F8's
    /// DNS-failure classification) and the handler's `.meta4` remap
    /// generalizes every NON-`Error::Http` failure to the SEC-L2 generic
    /// 400 message — the 502 "upstream request failed" path is reserved
    /// for `Error::Http` (transport / non-2xx). DB-less (dead pool): the
    /// failure precedes any DB touch.
    #[tokio::test]
    async fn add_download_meta4_dns_failure_is_remapped_to_the_generic_400_message() {
        let pool = crate::testing::dead_pool();
        let settings = crate::settings::SettingsCache::new_with_map(
            pool.clone(),
            crate::settings::default_settings(),
            std::collections::HashMap::new(),
        );
        let state = crate::testing::state_from_parts(pool, settings);
        let body = super::AddDownloadBody {
            url: "http://metalink-nope.invalid/x.zim.meta4".into(),
            name: None,
        };
        let err = super::add_download(
            axum::extract::State(state),
            crate::serve::middleware::AuditMeta::synthetic("unit"),
            axum::extract::Json(body),
        )
        .await
        .expect_err("an unresolvable host must fail");
        match err {
            crate::error::Error::InvalidInput(msg) => assert_eq!(
                msg, "the metalink could not be resolved to a ZIM download",
                "Upstream (DNS) is a non-Http failure ⇒ generic remap, not the 502 path"
            ),
            other => panic!("expected the generic InvalidInput remap, got {other:?}"),
        }
    }

    /// Y1 — the handler `.meta4` SUCCESS path's data contract, pinned at
    /// the branch's own primitives (wiremock + the netguard test-pin
    /// seam): `resolve_metalink_pinned` → `metalink_row_name` (B1) →
    /// `insert_download` (the handler's row writer). The settled handler
    /// computes exactly these three steps for a `.meta4` URL and then
    /// hands them to `insert_download`, so this pins "row claim bound to
    /// the metalink's sha-256" and "row name = `{stem}.zim` (B1)" — the
    /// queue row carries the direct mirror URL (a plain direct
    /// download). Row-level read-back goes through named `src/db/`
    /// helpers only (`list_downloads` + `downloads_lifecycle::
    /// claim_digest`) — the presentation layer owns no SQL (M2 boundary
    /// lints), including in tests.
    ///
    /// DB-gated: the row insert needs a real database.
    #[tokio::test]
    async fn meta4_branch_row_contract_claim_and_b1_name() {
        let Some((pool, _db_gate)) = crate::testing::test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        const CLAIM: &str = "2741f286cb41e1fb135490d152f20399c3597d4cd2d2d65a1dcb4f94c8784728";
        let server = MockServer::start().await;
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="y1contract.zim">
    <size>12345</size>
    <hash type="sha-256">{CLAIM}</hash>
    <url priority="1">http://mirror.example/y1contract.zim</url>
  </file>
</metalink>"#
        );
        Mock::given(method("GET"))
            .and(path("/y1contract.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(xml))
            .mount(&server)
            .await;

        let provider: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
            std::sync::Arc::new(|| false);
        let pins = [("testhost".to_string(), *server.address())];
        let info = crate::torrent::metalink::resolve_metalink_pinned(
            &format!(
                "http://testhost:{}/y1contract.zim.meta4",
                server.address().port()
            ),
            &provider,
            &pins,
        )
        .await
        .expect("the metalink resolves");
        assert_eq!(info.best_url, "http://mirror.example/y1contract.zim");

        // The branch's own two steps: B1 row name + row insert.
        let name = super::metalink_row_name(info.filename.as_deref(), &info.best_url)
            .expect("the fixture yields a stem");
        let id = match crate::db::downloads::insert_download(
            &pool,
            &name,
            &info.best_url,
            info.sha256.as_deref(),
        )
        .await
        .expect("insert")
        {
            crate::db::downloads::InsertOutcome::Inserted(id) => id,
            crate::db::downloads::InsertOutcome::Duplicate => {
                panic!("a stray live row for the fixture URL/name — clean the dev DB")
            }
        };

        // Row-level contract through named db helpers only (no SQL in
        // this file — presentation layer owns no SQL, M2): the row claim
        // is the metalink's sha-256, the row name is the B1 `{stem}.zim`,
        // the row url is the direct mirror.
        let row = crate::db::downloads::list_downloads(&pool)
            .await
            .expect("list rows")
            .into_iter()
            .find(|r| r.id == id)
            .expect("the freshly inserted row is listed");
        assert_eq!(row.url, "http://mirror.example/y1contract.zim");
        assert_eq!(row.name, "y1contract.zim");
        let claim = crate::db::downloads_lifecycle::claim_digest(&pool, id)
            .await
            .expect("read the claim");
        assert_eq!(claim.as_deref(), Some(CLAIM));

        // Cleanup (shared single-DB suite) — the named cancel helper (a
        // `cancelled` row no longer matches the insert dedup predicate,
        // so reruns re-insert cleanly).
        match crate::db::downloads::cancel_download(&pool, id)
            .await
            .expect("cancel")
        {
            crate::db::downloads::CancelOutcome::Cancelled(_c_id) => {}
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }
}
