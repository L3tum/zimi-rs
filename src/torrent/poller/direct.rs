//! Direct-HTTP download path: Range-resume streaming, finalize.

use super::{
    follow_pinned_get, index, mark_error, status_checked, status_if_changed, validate_download_url,
    verify_zim, Arc, Duration, Error, Instant, Path, PinnedResponse, Pool, Result, SettingsCache,
    TorrentKind, ZimManager,
};
use crate::torrent::client::{build_download_client, ClientProfile};

/// Resume decision from an existing `.part`: `Some(s)` for a non-empty
/// file (resume from byte `s`), `None` for a fresh download. Bytes on
/// disk are always a true prefix of the source stream (sequential
/// `write_all`, offset advances only after successful writes), so
/// resuming is byte-safe when the source file is unchanged; a changed
/// source is caught by the 416/200 fallback in `stream_part`, and final
/// corruption by `verify_zim` before publish.
fn resume_plan(part: &Path) -> Option<u64> {
    let len = std::fs::metadata(part).ok()?.len();
    (len > 0).then_some(len)
}

/// How [`open_part`] should position the staged `.part` file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartOpen {
    /// Create-or-truncate — mirrors the old `File::create`
    /// (O_WRONLY|O_CREAT|O_TRUNC): the fresh / 416-fallback paths.
    Create,
    /// Create-or-append — mirrors the old create+append opens: the
    /// 206-resume and 416-byte-complete paths.
    Append,
}

/// Open the staged `.part` file for writing, **refusing to follow a
/// symlink** at the final path component.
///
/// `File::create` (O_CREAT|O_TRUNC) and plain append opens follow
/// symlinks, so a symlink pre-planted at `<name>.part` would be
/// truncated/written *through* — and the `remove_file` → create sequence
/// in [`fresh_fallback`] has a TOCTOU window for a re-plant between the
/// two calls. On unix, `O_NOFOLLOW` closes both: the open fails with
/// ELOOP and the error takes the existing per-attempt error path (the
/// row is marked retryable/error), never silently writing through the
/// link. The install `rename` was already symlink-safe; this makes
/// staging match. Non-unix targets keep the previous behavior behind
/// `cfg` (the service ships Linux containers).
pub(crate) async fn open_part(part: &Path, mode: PartOpen) -> std::io::Result<tokio::fs::File> {
    let mut opts = tokio::fs::OpenOptions::new();
    opts.write(true).create(true);
    match mode {
        PartOpen::Create => opts.truncate(true),
        PartOpen::Append => opts.append(true),
    };
    #[cfg(unix)]
    {
        // `custom_flags` is an inherent method of std's OpenOptions on
        // unix (tokio::fs::OpenOptions is a re-export), so no
        // `OpenOptionsExt` import is needed here.
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    opts.open(part).await
}

/// Outcome of a single `stream_part` call.
#[derive(Debug)]
struct StreamOutcome {
    /// Final on-disk size of `part` after the stream.
    size: u64,
    /// Declared total size (Content-Length, or the FULL of
    /// Content-Range on 206), if the server gave one.
    total: Option<u64>,
    /// A mid-stream cancel was observed: the row is `cancelled`, the staged
    /// `.part` has already been removed (see [`observe_cancel`]), and the
    /// caller must leave the row alone — no error mark, no finalize (the
    /// same route as the [`finalize_direct_download`] cancel sites).
    cancelled: bool,
}

/// Instantaneous speed from a byte window over its *actual* elapsed time
/// (BUG-19: the old `window_bytes / 2` assumed the 2 s check fired on time;
/// under load a late check understates elapsed time and overstates speed).
pub(crate) fn window_speed(window_bytes: u64, elapsed: std::time::Duration) -> i64 {
    let secs = elapsed.as_secs_f64().max(0.001); // floor: avoid div-by-zero
    (window_bytes as f64 / secs).round() as i64
}

/// Parse `Content-Range: bytes S-T/FULL` (or `bytes */FULL`) into
/// `(S, FULL)`; `S` is `None` for the `*` form (the reply does not say
/// where its range starts). `None` when the unit is not `bytes` (e.g.
/// `items 0-9/100` — a non-byte range set must not be mistaken for one)
/// or the header is malformed.
fn content_range_parts(val: &str) -> Option<(Option<u64>, u64)> {
    let (range, full) = val.split_once('/')?;
    let full = full.trim().parse().ok()?;
    let (unit, spec) = range.split_once(' ')?;
    if unit != "bytes" {
        return None;
    }
    let start = if spec == "*" {
        None
    } else {
        let (s, t) = spec.split_once('-')?;
        let s: u64 = s.parse().ok()?;
        let _t: u64 = t.parse().ok()?;
        Some(s)
    };
    Some((start, full))
}

/// Parse the `FULL` part of `Content-Range: bytes S-T/FULL` (or
/// `bytes */FULL`); `None` when the header is absent, is not a `bytes`
/// range, or the total is unparseable.
fn content_range_total(headers: &axum::http::HeaderMap) -> Option<u64> {
    let val = headers
        .get(axum::http::header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    content_range_parts(val).map(|(_, full)| full)
}

/// Parse the `S` (first byte) part of `Content-Range: bytes S-T/FULL`;
/// `None` when the header is absent, is not a `bytes` range, S is `*` (the
/// reply does not say where its range starts), or the header is malformed.
fn content_range_start(headers: &axum::http::HeaderMap) -> Option<u64> {
    let val = headers
        .get(axum::http::header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    content_range_parts(val)?.0
}

/// How to handle a `206 Partial Content` reply to a resume Range request
/// whose `.part` holds `from` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Resume206Decision {
    /// The reply's `Content-Range` starts exactly at the resumed offset
    /// (S == `from`): append to the existing `.part`.
    Append,
    /// S != `from`, or S is unknowable (`bytes */FULL`, missing/malformed
    /// header): a redirected mirror serving a *different* revision also
    /// answers `bytes=from-` with a 206 on its own file, and appending
    /// would splice the old prefix onto the new suffix. Take the 416
    /// route: discard the stale partial, reissue fresh.
    FallbackFresh,
}

/// The 206 dispatch decision (factored out so the check is unit-testable
/// without a server): append only when the server confirms the range
/// starts exactly where the `.part` ends.
fn resume_206_decision(headers: &axum::http::HeaderMap, from: u64) -> Resume206Decision {
    match content_range_start(headers) {
        Some(s) if s == from => Resume206Decision::Append,
        _ => Resume206Decision::FallbackFresh,
    }
}

/// The in-loop cancel observation (the ~5 s check), factored out so the
/// branch is testable without a multi-second stream: re-read the row's
/// status; `None` while it is still `downloading` (keep streaming; fails
/// open on a DB blip like [`status_if_changed`]). Once it has left
/// `downloading`, a CANCEL removes the staged `.part` right here — a
/// CANCEL always removes the staged file, at every cancel-observation
/// site — because a plain `break` would leave it on disk: the partial file
/// is intentionally kept on drop for resume (PERF-11), and the post-loop truncation guard
/// would return `Err` (typical mid-stream cancel: `received < total`) before
/// the `finalize_direct_download` cancel sites — which DO remove the file —
/// are ever reached, so a multi-GB `.part` would linger until the next
/// startup reconcile sweep. Returns the new status.
async fn observe_cancel(db: &Pool, id: i32, part: &Path) -> Option<String> {
    let status = status_if_changed(db, id, "downloading").await?;
    if status == crate::torrent::DownloadStatus::Cancelled.as_str() {
        let _ = std::fs::remove_file(part);
    }
    Some(status)
}

/// File stream + bookkeeping for [`stream_part`]'s body loop.
enum FileStream {
    /// 206 append: file opened in append mode, `from` = resumed offset.
    Append(tokio::fs::File, u64, Option<u64>, reqwest::Response),
    /// Fresh/416-fallback: file opened in create/truncate mode.
    Fresh(tokio::fs::File, Option<u64>, reqwest::Response),
}

/// Reissue a fresh GET (no Range) to the pinned final `url` and stream its
/// body into a re-created `part`. Reached on a 416 (source changed, or the
/// `.part` is NOT byte-complete — a 416 whose `Content-Range` FULL matches
/// the resumed offset takes the R4 complete-part fast path instead of the
/// re-download) and on a 206 whose `Content-Range` start does not match the
/// resumed offset (a mirror serving a different revision answered our Range
/// — see [`resume_206_decision`]).
///
/// The stale `.part` is removed only **after** the reissue is confirmed a
/// success status within the byte cap: a transient `send()` failure must
/// not throw away resume progress (PERF-11). If the reissue answers
/// non-success, the `.part` is removed and the row error-marked (the
/// fallback has already proven the resume unusable).
// request context (url/client/part) + per-row state (cap/db/row id)
#[allow(clippy::too_many_arguments)]
async fn fresh_fallback(
    url: &str,
    client: &reqwest::Client,
    part: &Path,
    max_bytes: u64,
    db: &Pool,
    id: i32,
) -> Result<FileStream> {
    let resp2 = client.get(url).send().await?;
    if !resp2.status().is_success() {
        let _ = std::fs::remove_file(part);
        let msg = format!("HTTP {}", resp2.status());
        mark_error(db, id, &msg).await;
        return Err(Error::Torrent {
            kind: TorrentKind::Other,
            msg,
        });
    }
    // Same up-front cap check as the 200 branch: reject before touching the
    // file (a declared size over the cap must not stream to the cap).
    if let Some(t) = resp2.content_length() {
        if t > max_bytes {
            let msg = format!("file is {t} bytes, exceeds the {max_bytes}-byte limit");
            mark_error(db, id, &msg).await;
            return Err(Error::Torrent {
                kind: TorrentKind::Other,
                msg,
            });
        }
    }
    // Confirmed success — only now discard the stale partial. The
    // `remove_file` can stay: `open_part`'s O_NOFOLLOW turns a re-planted
    // symlink in the gap into a hard ELOOP error (S1).
    let _ = std::fs::remove_file(part);
    let f = open_part(part, PartOpen::Create).await?;
    Ok(FileStream::Fresh(f, resp2.content_length(), resp2))
}

/// In-loop progress-update window: a `downloads` row gets its
/// `progress`/`download_speed` refreshed at most once per this interval
/// (less DB churn, the speed sample covers this window).
const PROGRESS_WINDOW: Duration = Duration::from_secs(2);

/// In-loop cancel-check window: `stream_part` re-reads the `downloads`
/// row at most once per this interval to detect a mid-stream CANCEL / error
/// (the test `stream_part_cancel_mid_stream_removes_part_no_error` derives
/// its body-hold delay from this — keep them coupled).
const CANCEL_CHECK_WINDOW: Duration = Duration::from_secs(5);

/// Stream an in-flight HTTP body into `part`, with Range resume support
/// (PERF-11). `resp` is the terminal (non-redirect) response of the manual
/// redirect chain and `url`/`client` the pinned final hop that produced it
/// (see [`direct_download`] / `netguard::follow_pinned_get`), so the 416
/// fallback re-issues to the FINAL redirected URL with the pinned client.
///
/// Response-shape dispatch:
/// - **206 + Range sent** → append to the existing `.part`, but only when
///   `Content-Range` confirms the range starts exactly at the resumed
///   offset (S == `from`); a mismatch or an unknowable S takes the 416
///   route instead. `total` from `Content-Range` (or
///   `from + Content-Length` fallback).
/// - **416 + Range sent** → source changed (or the `.part` was already
///   complete). When the 416's `Content-Range` declares `FULL == from`
///   (R4, 2026-09 review: the crash window between the final byte write and
///   finalize — the `.part` is byte-complete), reopen the untouched `.part`
///   in append mode and let the empty 416 body stream to completion (no
///   re-download). Otherwise (no `Content-Range`, or a genuinely changed /
///   smaller source) the 206 mismatch above takes the same route: reissue
///   once, fresh, without Range. The stale partial is removed only after the
///   reissue is confirmed (a transient `send()` failure keeps it for
///   resume), and the reissue gets the same up-front `max_bytes` check as a
///   200.
/// - **200** → fresh download (also covers servers that ignore Range);
///   truncates any existing partial.
/// - Anything else → `mark_error` + `Err`.
///
/// In-loop: over-cap check (against `received`, which includes the resumed
/// prefix), `PROGRESS_WINDOW` progress updates, `CANCEL_CHECK_WINDOW` cancel
/// check — a CANCEL removes the staged `.part` there (see [`observe_cancel`])
/// so the post-loop guard can not strand it.
/// Post-loop: declared-total mismatch guard, both directions — if
/// `received` does not match the declared total the `.part` is corrupt:
/// fewer bytes means the body was cut short, more means a non-conformant
/// body (e.g. a 416 served with an error page — on the R4 byte-complete
/// fast path those bytes are APPENDED to the `.part` and would be
/// installed as ZIM content). Skipped for a row observed `cancelled`
/// mid-stream: the file is already gone and the row must not be
/// error-marked.
// request context (url/client/resp/part) + per-row state (resume/cap/db/row id)
#[allow(clippy::too_many_arguments)]
async fn stream_part(
    url: &str,
    client: &reqwest::Client,
    resp: reqwest::Response,
    part: &Path,
    resume_from: Option<u64>,
    max_bytes: u64,
    db: &Pool,
    id: i32,
) -> Result<StreamOutcome> {
    use tokio::io::AsyncWriteExt;
    use tokio_stream::StreamExt;

    // Determine the file open mode, the starting `received` offset, the
    // declared `total`, and the bytes stream to consume.
    let fs = match (resp.status(), resume_from) {
        (s, Some(from)) if s == axum::http::StatusCode::PARTIAL_CONTENT => {
            if resume_206_decision(resp.headers(), from) != Resume206Decision::Append {
                // S != from (or S unknowable): a mirror serving a different
                // revision answered our `bytes=from-` — appending would
                // splice the old prefix onto the new suffix. Same route as
                // a 416: discard the stale partial, reissue fresh.
                fresh_fallback(url, client, part, max_bytes, db, id).await?
            } else {
                let total = content_range_total(resp.headers())
                    .or_else(|| resp.content_length().map(|l| from.saturating_add(l)));
                if let Some(t) = total {
                    if t > max_bytes {
                        let msg = format!("file is {t} bytes, exceeds the {max_bytes}-byte limit");
                        mark_error(db, id, &msg).await;
                        return Err(Error::Torrent {
                            kind: TorrentKind::Other,
                            msg,
                        });
                    }
                }
                let f = open_part(part, PartOpen::Append).await?;
                FileStream::Append(f, from, total, resp)
            }
        }
        (s, Some(from)) if s.as_u16() == 416 => {
            // R4 (2026-09 review): a crash between the final byte write and
            // finalize leaves a byte-complete `.part`; the resume re-issues
            // `Range: bytes={size}-` with size == total, and the server
            // answers 416 (`Content-Range: bytes */FULL`) even though there
            // is nothing left to download. `full == from` is the server's
            // confirmation that our last byte is the file's last byte — the
            // same trust model as the fresh path's Content-Length check (no
            // stronger guarantee is available without hashing, and the
            // direct path measures content_sha256 at finalize as a flag).
            // Close that window instead of re-downloading multi-GB: reopen
            // the UNTOUCHED `.part` in append mode (create/append — no
            // truncate) and let the empty 416 body stream to completion —
            // zero chunks, the post-loop truncation guard passes (received
            // == from == total), and finalize proceeds on the existing
            // bytes.
            match content_range_total(resp.headers()) {
                Some(full) if full == from => {
                    // Same up-front cap check as the 206-append branch: a
                    // declared size over the cap is rejected before the
                    // untouched `.part` is treated as complete.
                    if full > max_bytes {
                        let msg =
                            format!("file is {full} bytes, exceeds the {max_bytes}-byte limit");
                        mark_error(db, id, &msg).await;
                        return Err(Error::Torrent {
                            kind: TorrentKind::Other,
                            msg,
                        });
                    }
                    let f = open_part(part, PartOpen::Append).await?;
                    FileStream::Append(f, from, Some(full), resp)
                }
                // No `Content-Range`, or full != from (a genuinely changed
                // or smaller source): the stale partial cannot be trusted —
                // discard it (once the reissue is confirmed) and reissue
                // once, fresh, without a Range (PERF-11).
                _ => fresh_fallback(url, client, part, max_bytes, db, id).await?,
            }
        }
        (s, _) if s.is_success() => {
            // 200: fresh download — also covers servers that ignore Range.
            if let Some(t) = resp.content_length() {
                if t > max_bytes {
                    let msg = format!("file is {t} bytes, exceeds the {max_bytes}-byte limit");
                    mark_error(db, id, &msg).await;
                    return Err(Error::Torrent {
                        kind: TorrentKind::Other,
                        msg,
                    });
                }
            }
            let f = open_part(part, PartOpen::Create).await?;
            FileStream::Fresh(f, resp.content_length(), resp)
        }
        (s, _) => {
            let msg = format!("HTTP {s}");
            mark_error(db, id, &msg).await;
            return Err(Error::Torrent {
                kind: TorrentKind::Other,
                msg,
            });
        }
    };

    let (file, mut received, total, resp) = match fs {
        FileStream::Append(f, from, total, resp) => (f, from, total, resp),
        FileStream::Fresh(f, total, resp) => (f, 0u64, total, resp),
    };
    // Batch the per-chunk writes into syscalls (1 MiB buffer — a multi-GB
    // ZIM through the default 8 KiB buffer would be one write syscall per
    // 8 KiB; ~100–500× fewer on a LAN); flushed on completion below.
    let mut file = tokio::io::BufWriter::with_capacity(1 << 20, file);

    let mut stream = resp.bytes_stream();
    let mut window_bytes: u64 = 0;
    let mut window_start = Instant::now();
    let mut last_cancel_check = Instant::now();
    let mut cancelled_observed = false;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        // Enforce the cap even when the server omitted Content-Length.
        // usize → u64 is lossless on every supported platform but has no
        // `From` impl — `as` (hoisted: each conversion happens once).
        let chunk_bytes = chunk.len() as u64;
        if received.saturating_add(chunk_bytes) > max_bytes {
            let msg = format!("download exceeds the {max_bytes}-byte limit");
            mark_error(db, id, &msg).await;
            return Err(Error::Torrent {
                kind: TorrentKind::Other,
                msg,
            });
        }
        file.write_all(&chunk).await?;
        received += chunk_bytes;
        window_bytes += chunk_bytes;

        if window_start.elapsed() >= PROGRESS_WINDOW {
            let pct = match total {
                // u64 → f64 has no `From` impl (lossless widening; `as`).
                Some(t) if t > 0 => (received as f64 / t as f64).min(1.0) as f32,
                _ => 0.0,
            };
            let now = Instant::now();
            let speed = window_speed(window_bytes, now - window_start);
            window_bytes = 0;
            window_start = now;
            crate::db::downloads_lifecycle::refresh_progress(db, id, pct, speed).await?;
        }

        // Periodic cancel check (every `CANCEL_CHECK_WINDOW`): if the row is
        // no longer
        // 'downloading' (cancelled, errored, etc.), abort the stream. A
        // CANCEL removes the staged `.part` inside `observe_cancel` (a plain
        // break would leave it behind — see that fn).
        if last_cancel_check.elapsed() >= CANCEL_CHECK_WINDOW {
            last_cancel_check = Instant::now();
            if let Some(status) = observe_cancel(db, id, part).await {
                tracing::info!("direct download {id} aborted: status changed to '{status}'");
                if status == crate::torrent::DownloadStatus::Cancelled.as_str() {
                    cancelled_observed = true;
                }
                break;
            }
        }
    }
    file.flush().await?;
    drop(file);

    // Declared-total mismatch, both directions: `received < t` is a
    // truncated stream (server lied / connection dropped mid-body);
    // `received > t` is a non-conformant body — a server that sends bytes
    // past the declared Content-Range/Content-Length (nginx and S3 answer
    // an unsatisfiable Range with 416 plus an error page; on the R4
    // byte-complete fast path above that page would be APPENDED to the
    // untouched `.part` and installed as part of the ZIM). Both corrupt
    // the `.part`; neither may reach finalize.
    // Skipped for a mid-stream cancel: the `.part` is already removed and
    // the row must stay `cancelled` with no error mark — the same route as
    // the `finalize_direct_download` cancel sites.
    if let Some(t) = total {
        if received != t && !cancelled_observed {
            let msg = if received < t {
                format!("stream ended at {received} of {t} bytes (truncated)")
            } else {
                format!("stream delivered {received} of {t} declared bytes (oversized body)")
            };
            mark_error(db, id, &msg).await;
            return Err(Error::Torrent {
                kind: TorrentKind::Other,
                msg,
            });
        }
    }
    Ok(StreamOutcome {
        size: received,
        total,
        cancelled: cancelled_observed,
    })
}

/// Stream a `.zim` file straight into `zim_dir` (as a `.part` file), then
/// hand off to [`finalize_direct_download`] (verify, atomic rename, resync,
/// index).
///
/// Cancel-coverage note: the in-loop cancel observation
/// ([`observe_cancel`]) is covered directly by the `observe_cancel_*` tests
/// and end-to-end by `stream_part_cancel_mid_stream_removes_part` (a raw-TCP
/// server holding the body back — wiremock's delay covers the whole
/// response, which would move the in-loop clock with it).
// download context (http/db/db_bg) + per-row state (zims/settings/id/url/part)
#[allow(clippy::too_many_arguments)]
pub(super) async fn direct_download(
    http: &reqwest::Client,
    db: &Pool,
    db_bg: &Pool,
    zims: &Arc<ZimManager>,
    settings: &SettingsCache,
    id: i32,
    url: &str,
    part: &Path,
    database_url: &str,
) -> Result<()> {
    // PERF-12: snapshot the two download settings we read up front.
    let dp = settings.poller_params_snapshot();
    // SSRF guard before any network I/O (the manual redirect chain below
    // re-validates this URL as hop 0, and every later hop, the same way).
    let allow_private = dp.allow_private_networks;
    validate_download_url(url, allow_private)?;

    // SEC-1: redirects are followed manually (netguard::follow_pinned_get)
    // instead of by a built-in reqwest policy: every hop — initial included
    // — is validated, re-resolved, and the request goes out through a
    // client pinned to the exact address(es) that passed the check, so a
    // sub-second TTL flip between check and CONNECT can no longer steer
    // the fetch at a blocked host. The shared unpinned client `http` is
    // used only for IP-literal hosts (no DNS → nothing to pin).
    // (Per-download clients: downloads are infrequent, so building one per
    // hop is cheap.)
    let settings = settings.clone();
    let provider: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
        std::sync::Arc::new(move || settings.downloads_allow_private_networks());
    let shared = http.clone();

    let resume_from = resume_plan(part);
    if let Some(s) = resume_from {
        tracing::info!("direct download {id}: resuming from {s} bytes");
    }

    let PinnedResponse {
        url: final_url,
        client,
        response,
    } = follow_pinned_get(
        url,
        provider,
        &[],
        &|pin| match pin {
            Some((host, ip)) => {
                tracing::debug!("pinned {host} -> {ip} for download");
                build_download_client(ClientProfile::Transfer, Some((host, ip)))
            }
            // IP-literal host: reuse the shared Transfer client (built with
            // the same profile and no pin).
            None => Ok(shared.clone()),
        },
        &|c, u| {
            let mut req = c.get(u);
            if let Some(s) = resume_from {
                req = req.header(axum::http::header::RANGE, format!("bytes={s}-"));
            }
            req
        },
    )
    .await?;

    // On a transient failure the `.part` file is intentionally left in place
    // for resume (PERF-11); it is removed only on the explicit cancel/finalize
    // paths (see [`finalize_direct_download`]).
    let max_bytes = dp.max_bytes;
    let outcome = stream_part(
        &final_url,
        &client,
        response,
        part,
        resume_from,
        max_bytes,
        db,
        id,
    )
    .await?;
    if outcome.cancelled {
        // Mid-stream cancel: the staged `.part` was already removed by the
        // in-loop cancel observation ([`observe_cancel`]). Same route as the
        // [`finalize_direct_download`] cancel sites: leave the `cancelled`
        // row alone (no error mark, no verify/rename/index) — the file is
        // gone, so nothing is left to keep for resume.
        tracing::info!(
            "direct download {id} cancelled during transfer — staged part removed, leaving row \
            cancelled"
        );
        return Ok(());
    }
    tracing::debug!(
        "direct download {id}: {} bytes (total: {:?})",
        outcome.size,
        outcome.total
    );

    // Post-stream finalize (TEST-5 seam): cancel re-checks, verify, rename,
    // resync, guarded row update, auto-index.
    finalize_direct_download(db, db_bg, zims, id, part, database_url).await
}

/// Discard `dst` — the install destination a just-finalized download wrote
/// — UNLESS another *live* row owns it (BUGS-1/BUGS-2). The cancel-race
/// discard arms used to `remove_file` the destination unconditionally, but
/// it can be the installed file of ANOTHER live row (a same-named
/// re-download on the direct path, or a differently-named torrent whose
/// content file collides on the torrent path) — deleting it destroys that
/// row's file, and the trailing resync cascade-deletes its `zims` row +
/// articles. `id` (this row) is excluded from the ownership check; a failed
/// ownership check KEEPS the file (fail closed — a swallowed DB blip could
/// delete the other row's file). The trailing resync reconciles cache + DB
/// with whatever survived on disk (error ignored, as at the existing call
/// sites).
pub(super) async fn discard_if_unowned(db: &Pool, zims: &Arc<ZimManager>, id: i32, dst: &Path) {
    match crate::db::downloads::find_live_row_owns_path(db, &dst.display().to_string(), id).await {
        Ok(Some(other)) => {
            tracing::warn!(
                "download {id}: destination {} owned by live row {other}; keeping file",
                dst.display()
            );
        }
        Ok(None) => {
            let _ = std::fs::remove_file(dst);
        }
        Err(e) => {
            tracing::warn!(
                "download {id}: ownership check for {} failed: {e}; keeping file (fail closed)",
                dst.display()
            );
        }
    }
    let _ = zims.resync().await;
}

/// Streaming SHA-256 of a file → 64 lowercase hex characters. Streaming is
/// the whole point (versus `std::fs::read`): a multi-GB ZIM must not be
/// buffered to hash it. `pub(super)` so the torrent completion path (sibling
/// module) records its observed digest with the identical primitive.
pub(super) fn sha256_file(path: &Path) -> Result<String> {
    use sha2::Digest;
    use std::io::Read;
    let mut h = sha2::Sha256::new();
    let mut f = std::fs::File::open(path)?;
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    // Same single hex helper as the rest of the crate (2026-12 review:
    // bytes→hex was open-coded in three places).
    Ok(crate::util::hex_encode(&h.finalize()))
}

/// Post-stream finalize for a direct download (TEST-5 seam, extracted from
/// [`direct_download`]): the cancel re-check before verify, the libzim
/// verify, the cancel check before rename, the atomic rename + resync, the
/// guarded `status = 'downloading'` row update, and the auto-index (which
/// runs on the capped background pool `db_bg` — see the call below;
/// 2026-09-26 review fix).
///
/// Content integrity (SEC): when the row carries a catalog digest claim
/// (set by the OPDS queue from the feed's `hash`/`digest` attributes), the
/// staged bytes' measured SHA-256 must equal it before anything is
/// published — a mismatch (a mirror serving another revision, a truncated
/// or corrupted body) marks the row `error` and discards the staged file.
/// The measured digest is stored on the settled row either way (provenance;
/// for claim-less rows it becomes the version-key the queue guard later
/// compares a newly declared claim against).
///
/// Cancel policy (RECONCILE with PERF-11 resume): a CANCEL always removes the
/// staged file — at all four cancel-observation sites (the in-stream loop —
/// [`observe_cancel`], and here: pre-verify, pre-rename, post-rename
/// `updated == 0`). Only transient network failures in the stream loop keep
/// the `.part` for resume.
async fn finalize_direct_download(
    db: &Pool,
    db_bg: &Pool,
    zims: &Arc<ZimManager>,
    id: i32,
    part: &Path,
    database_url: &str,
) -> Result<()> {
    // Cancel re-check BEFORE the expensive verify: a cancelled partial file
    // must never be fed to verify_zim (a multi-GB central-dir parse of a
    // truncated file is wasted work and can fail spuriously). The in-loop
    // check runs every ~5 s; this closes the window between the last loop
    // iteration and verify. The post-verify cancelled check below stays as a
    // harmless second guard.
    {
        if let Some(status) = status_if_changed(db, id, "downloading").await {
            tracing::info!(
                "direct download {id} cancelled/changed ('{status}') before verify — discarding {}",
                part.display()
            );
            let _ = std::fs::remove_file(part);
            return Ok(());
        }
    }

    // The row's publisher-digest claim (set when the OPDS queue enqueued
    // it; None for sources that declared nothing — the current Kiwix
    // catalog shape). Read here, at finalize, so the check keys off the
    // row's own claim.
    let claim = crate::db::downloads_lifecycle::claim_digest(db, id).await?;

    // Verify before publishing — a corrupt file must not clobber the
    // library. Both the SHA-256 stream and the central-dir parse are
    // blocking (multi-GB) — keep them off the single poller task so all
    // download polling stays responsive.
    let part_owned = part.to_path_buf();
    // Clone for the closure — the outer scope keeps `claim` for the
    // provenance record after the check.
    let claim_check = claim.clone();
    let check_res = tokio::task::spawn_blocking(move || -> Result<(String, Option<String>)> {
        let digest = sha256_file(&part_owned)?;
        // The publisher's claim, when present, is the content-integrity
        // check: a mismatch means the bytes are not what the catalog says
        // they are — refuse without the expensive central-dir parse.
        if let Some(c) = &claim_check {
            if !digest.eq_ignore_ascii_case(c) {
                return Ok((digest, Some(c.clone())));
            }
        }
        verify_zim(&part_owned)?;
        Ok((digest, None))
    })
    .await
    .map_err(|e| Error::Internal(anyhow::anyhow!("verify task failed: {e}")))?;
    let (digest, mismatch) = check_res?;
    if let Some(c) = mismatch {
        let err = Error::ZimDigestMismatch(format!("file is {digest}, catalog declared {c}"));
        // mark_error's terminal-state guard means a concurrent cancel still
        // wins (same route as the destination-ownership refusal above).
        mark_error(db, id, &err.to_string()).await;
        let _ = std::fs::remove_file(part);
        // warn! (not info!): an integrity failure is the security-relevant
        // event of the download path — a mirror serving wrong bytes for the
        // claimed digest deserves operator attention.
        tracing::warn!(
            "direct download {id}: {} — discarding {}",
            err,
            part.display()
        );
        return Ok(());
    }

    // Re-read the row BEFORE publishing: if the download was cancelled while
    // in flight, don't install it — discard the staged file and leave the DB
    // row alone (cancel wins over the in-flight task finishing). Checking
    // before the rename avoids briefly registering the ZIM in cache + DB.
    {
        if status_checked(db, id).await? == crate::torrent::DownloadStatus::Cancelled.as_str() {
            tracing::info!(
                "direct download {id} was cancelled during transfer — discarding {}",
                part.display()
            );
            let _ = std::fs::remove_file(part);
            return Ok(());
        }
    }

    // Atomic rename into place (same directory).
    let dst =
        zims.zim_dir.join(part.file_stem().ok_or_else(|| {
            Error::InvalidInput(format!("bad part file name: {}", part.display()))
        })?);
    // BUGS-1: destination-ownership guard before the rename: `dst` can be
    // the installed file of ANOTHER live row (a same-named re-download —
    // the 003/011 partial unique indexes only cover live rows, so a
    // `complete` row can already own `dst`), and the `updated == 0` discard
    // below would then have deleted it. In the direct path the dst stem is
    // the row name, so this file_path-based check subsumes same-name
    // collisions (no second guard needed). A query failure propagates (fail
    // closed — a swallowed blip could rename over the other row's file).
    if let Some(other) =
        crate::db::downloads::find_live_row_owns_path(db, &dst.display().to_string(), id).await?
    {
        // mark_error's terminal-state guard means a concurrent cancel still wins.
        let msg = format!("install skipped: destination already owned by live row {other}");
        mark_error(db, id, &msg).await;
        // Remove only our own staged file — never `dst`.
        let _ = std::fs::remove_file(part);
        tracing::info!("direct download {id}: {msg}");
        return Ok(());
    }
    std::fs::rename(part, &dst)?;

    zims.resync().await?;

    // `AND status = 'downloading'`: a cancel landing between the pre-rename
    // check and this UPDATE must still win — never clobber a terminal state
    // (the guard lives in `finalize_direct`). `digest` is the measured
    // SHA-256 of the installed bytes — equal to the claim when one was
    // present, provenance for the rest.
    let updated = crate::db::downloads_lifecycle::finalize_direct(
        db,
        id,
        &dst.display().to_string(),
        Some(&digest),
    )
    .await?;
    if updated == 0 {
        tracing::info!(
            "direct download {id} was cancelled during finalization — discarding {}",
            dst.display()
        );
        discard_if_unowned(db, zims, id, &dst).await;
        return Ok(());
    }

    tracing::info!("direct download {id} complete: {}", dst.display());

    // B1: library name = installed file name minus the trailing `.zim`
    // (see `library_name_from_installed`) — the stem key the `zims` row
    // (and `index_zims(Some(name))`) is looked up by.
    if let Some(name) = super::complete::library_name_from_installed(&dst) {
        // Drift detection (SEC): a NEW download of the SAME identity (the
        // row's source URL) whose measured bytes differ from what that URL
        // previously served is flagged, not rejected — a publisher
        // republishing the same URL is a human judgment call (the fetch-time
        // claim mismatch is what auto-rejects). First observation (or a NULL
        // legacy record) is never drift; a new URL is a new identity.
        let url: Option<String> = match crate::db::raw::fetch_scalar_optional(
            db,
            "SELECT url FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        {
            Ok(u) => u,
            // Fail-open: a blip degrades to "no drift flagged", the
            // same state as missing history.
            Err(e) => {
                tracing::warn!("drift check for download {id} failed: {e}");
                None
            }
        };
        let drift = match url.as_deref() {
            Some(url) => {
                match crate::db::downloads_lifecycle::prior_observed_digest_by_url(db, id, url)
                    .await
                {
                    Ok(Some(prev))
                        if crate::db::downloads_lifecycle::drift_decision(Some(&prev), &digest) =>
                    {
                        tracing::warn!(
                            "ZIM {name} digest DRIFT: source {url} previously served {prev}, \
                             now serves {digest} — flagged (not rejected)"
                        );
                        true
                    }
                    Ok(_) => false,
                    Err(e) => {
                        // Best-effort: a blip degrades to "no drift flagged",
                        // the same state as missing history.
                        tracing::warn!("drift check for download {id} failed: {e}");
                        false
                    }
                }
            }
            None => false,
        };
        // Provenance: record the integrity record on the library row (best
        // effort — the install itself is already settled; a failure here
        // degrades to "digest unknown", it never un-installs the file).
        if let Err(e) = zims
            .set_content_sha256(&name, &digest, claim.as_deref(), drift)
            .await
        {
            tracing::error!("recording content digest for {name} failed: {e}");
        }
        // Capped background pool: the reindex's long COPY must not starve
        // foreground `db` checkouts (2026-09-26 review fix).
        if let Err(e) = index::index_zims(zims, db_bg, Some(&name), database_url, None).await {
            tracing::error!("auto-index of {name} failed: {e}");
        }
        // F1 (themed review 2026-12): a pure index run changes no on-disk
        // files, so `resync`'s (mtime, size) early-out never fires and the
        // in-memory library would keep showing `pending` until a file
        // change or restart — refresh the DB-authoritative fields now
        // (regardless of the run's Result: the error path's `error` state
        // must become visible too). Warn-only: never fails the settled
        // install.
        if let Err(e) = zims
            .refresh_from_db(db_bg, std::slice::from_ref(&name))
            .await
        {
            tracing::warn!("post-index refresh of {name} failed: {e}");
        }
    }

    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::super::tests::download::test_pool;
    use crate::db::pool::Pool;
    use crate::netguard::{follow_pinned_get, PinnedResponse};
    use crate::testing::dead_pool;
    use crate::torrent::client::{build_download_client, ClientProfile};

    // ── S1: symlink-safe `.part` staging ─────────────────────────────────────

    /// A symlink pre-planted at the `.part` path must NOT be opened
    /// through: `open_part` fails with ELOOP (both modes), the canary
    /// target OUTSIDE the zim dir keeps its sentinel content, and a
    /// fresh regular path still opens and writes.
    #[cfg(unix)]
    #[tokio::test]
    async fn open_part_refuses_symlink_and_writes_regular_file() {
        use super::{open_part, PartOpen};
        use tokio::io::AsyncWriteExt;
        let tmp = tempfile::tempdir().expect("tempdir");
        let zim_dir = tmp.path().join("zims");
        std::fs::create_dir_all(&zim_dir).unwrap();
        // Canary file OUTSIDE the zim dir — if the open followed the
        // symlink, this content would be truncated/overwritten.
        let canary = tmp.path().join("canary.bin");
        std::fs::write(&canary, b"sentinel").unwrap();
        let link = zim_dir.join("evil.zim.part");
        std::os::unix::fs::symlink(&canary, &link).expect("symlink");

        for mode in [PartOpen::Create, PartOpen::Append] {
            let err = open_part(&link, mode)
                .await
                .expect_err(&format!("{mode:?} on a symlink must fail"));
            assert_eq!(
                err.raw_os_error(),
                Some(libc::ELOOP),
                "{mode:?} on a symlink must fail with ELOOP, got {err:?}"
            );
        }
        assert_eq!(
            std::fs::read(&canary).unwrap(),
            b"sentinel",
            "the symlink target must be untouched"
        );

        // A fresh regular path still opens and writes.
        let fresh = zim_dir.join("good.zim.part");
        let mut f = open_part(&fresh, PartOpen::Create)
            .await
            .expect("fresh regular open must succeed");
        f.write_all(b"payload").await.unwrap();
        f.flush().await.unwrap();
        assert_eq!(std::fs::read(&fresh).unwrap(), b"payload");

        // Append mode on the now-regular file appends.
        let mut f = open_part(&fresh, PartOpen::Append)
            .await
            .expect("append on a regular file must succeed");
        f.write_all(b"!").await.unwrap();
        f.flush().await.unwrap();
        assert_eq!(std::fs::read(&fresh).unwrap(), b"payload!");
    }

    // ── B5.4: download-client SSRF / redirect / pinning (wiremock) ───────────
    // The builder-failure path is covered by the
    // `client_from_option` unit test (propagation instead of the old silent
    // `unwrap_or_default()`).

    /// Drive the SEC-1 manual chain (netguard::follow_pinned_get) with a
    /// Transfer-profile pinned client. `testhost` is mapped onto the local
    /// mock socket via `host_pins` (the test seam for `pin_for_hop` —
    /// production passes no pins and resolves real DNS).
    async fn pinned_chain(
        url: &str,
        pins: &[(String, std::net::SocketAddr)],
        allow_private: bool,
        request: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder + Sync + 'static,
    ) -> PinnedResponse {
        follow_pinned_get(
            url,
            std::sync::Arc::new(move || allow_private),
            pins,
            &|pin| build_download_client(ClientProfile::Transfer, pin),
            &request,
        )
        .await
        .expect("chain must succeed")
    }

    #[tokio::test]
    async fn download_client_happy_path_pinned() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(ResponseTemplate::new(200).set_body_string("zimblob"))
            .mount(&server)
            .await;
        // Pin `testhost` (no real DNS) at the MockServer socket: the fetch of
        // `http://testhost:{port}` succeeds only if the client carries the pin.
        let client = build_download_client(
            ClientProfile::Transfer,
            Some(("testhost".into(), *server.address())),
        )
        .expect("client builds");
        let body = client
            .get(format!("http://testhost:{}/x.zim", server.address().port()))
            .send()
            .await
            .expect("fetch through pin")
            .text()
            .await
            .unwrap();
        assert_eq!(body, "zimblob");
    }

    /// SEC-1: a 3xx whose `Location` points at a blocked address is rejected
    /// by the manual chain with the existing SSRF error class — before any
    /// connection to the blocked target. (Pre-SEC-1 this was the built-in
    /// policy test; the download clients no longer follow redirects at all,
    /// so the chain — not the client — owns the refusal.)
    #[tokio::test]
    async fn follow_pinned_get_redirect_to_blocked_address() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        // Redirect hops are re-validated with allow_loopback=false for
        // downloads, so both the link-local metadata IP and loopback are
        // refused even though the initial hop is a pinned local socket.
        for (location, why) in [
            ("http://169.254.169.254/", "link-local metadata"),
            (
                "http://127.0.0.1:9/x",
                "loopback (downloads never allow it)",
            ),
            ("http://10.0.0.5/x", "private (allow_private=false)"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/hop"))
                .respond_with(ResponseTemplate::new(302).append_header("Location", location))
                .mount(&server)
                .await;
            let pins = [("testhost".to_string(), *server.address())];
            let err = follow_pinned_get(
                &format!("http://testhost:{}/hop", server.address().port()),
                std::sync::Arc::new(|| false),
                &pins,
                &|pin| build_download_client(ClientProfile::Transfer, pin),
                &|c, u| c.get(u),
            )
            .await
            .expect_err("redirect target must be refused");
            // The existing SSRF error class: validate_download_url →
            // assert_host_not_blocked → InvalidInput.
            match err {
                crate::error::Error::InvalidInput(msg) => assert!(
                    msg.contains("blocked"),
                    "{why}: expected a blocked-range message, got: {msg}"
                ),
                other => panic!("{why}: expected InvalidInput (SSRF class), got {other:?}"),
            }
            // The chain stopped at the redirect: the only request the mock
            // ever saw was the initial /hop (no connection to the target).
            let got = server.received_requests().await.unwrap_or_default();
            assert_eq!(
                got.len(),
                1,
                "{why}: no request may leave for the blocked target"
            );
            assert_eq!(got[0].url.path(), "/hop");
        }
    }

    /// SEC-1: a direct download from URL A that 302-redirects to URL B
    /// succeeds end-to-end at the chain level: the chain lands on the FINAL
    /// URL with a pinned client, and `stream_part` writes B's body.
    #[tokio::test]
    async fn follow_pinned_get_redirect_302_downloads_final_body() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // /a 302 → /b (same host, different path — the common mirror case).
        Mock::given(method("GET"))
            .and(path("/a.zim"))
            .respond_with(ResponseTemplate::new(302).append_header("Location", "/b.zim"))
            .mount(&server)
            .await;
        let body: &[u8] = b"hello world!"; // 12 bytes
        Mock::given(method("GET"))
            .and(path("/b.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let pr = pinned_chain(
            &format!("http://testhost:{}/a.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u),
        )
        .await;
        assert!(
            pr.url.ends_with("/b.zim"),
            "the chain must land on the final redirected URL, got {}",
            pr.url
        );

        // Feed the terminal response into the streamer (dead pool: a 12-byte
        // body never touches the DB).
        let dir = std::env::temp_dir().join(format!("zimi-sec1-302-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("a.zim.part");
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            None,
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(
            std::fs::read(&part).unwrap(),
            body,
            "B's body must be written"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// SEC-1: a redirect loop / chain longer than the hop cap must error out
    /// cleanly — no hang, no infinite follow.
    #[tokio::test]
    async fn follow_pinned_get_redirect_loop_hits_cap() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // /a → /b → /a → … forever.
        Mock::given(method("GET"))
            .and(path("/a"))
            .respond_with(ResponseTemplate::new(302).append_header("Location", "/b"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/b"))
            .respond_with(ResponseTemplate::new(302).append_header("Location", "/a"))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let err = follow_pinned_get(
            &format!("http://testhost:{}/a", server.address().port()),
            std::sync::Arc::new(|| false),
            &pins,
            &|pin| build_download_client(ClientProfile::Transfer, pin),
            &|c, u| c.get(u),
        )
        .await
        .expect_err("a redirect loop must hit the hop cap");
        match err {
            crate::error::Error::InvalidInput(msg) => assert!(
                msg.contains("too many redirects"),
                "expected the hop-cap error, got: {msg}"
            ),
            other => panic!("expected InvalidInput (hop cap), got {other:?}"),
        }
        // Bounded: exactly 1 initial + MAX_REDIRECT_HOPS follows were sent.
        let got = server.received_requests().await.unwrap_or_default();
        assert_eq!(
            got.len(),
            crate::netguard::MAX_REDIRECT_HOPS + 1,
            "the chain must stop at the cap"
        );
    }

    /// SEC-1 + PERF-11: the 416 fresh-start fallback still works AFTER a
    /// redirect — the fallback re-issues to the FINAL redirected URL with the
    /// pinned client (not a re-fetch of hop 1).
    #[tokio::test]
    async fn stream_part_416_fallback_after_redirect() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let body: &[u8] = b"hello world!"; // 12 bytes
        let server = MockServer::start().await;
        // /a 302 → /b.
        Mock::given(method("GET"))
            .and(path("/a.zim"))
            .respond_with(ResponseTemplate::new(302).append_header("Location", "/b.zim"))
            .mount(&server)
            .await;
        // /b with Range → 416 (stale .part / changed source).
        Mock::given(method("GET"))
            .and(path("/b.zim"))
            .and(header("range", "bytes=6-"))
            .respond_with(ResponseTemplate::new(416).append_header("Content-Range", "bytes */12"))
            .mount(&server)
            .await;
        // /b without Range → 200 full body.
        Mock::given(method("GET"))
            .and(path("/b.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out WITH the Range header (resume_from = 6); the server
        // answers 416, which is the terminal response of the chain.
        let pr = pinned_chain(
            &format!("http://testhost:{}/a.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        assert!(pr.url.ends_with("/b.zim"));
        assert_eq!(pr.response.status(), 416);

        let dir = std::env::temp_dir().join(format!("zimi-sec1-416-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("a.zim.part");
        std::fs::write(&part, b"stale!").unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(outcome.total, Some(12));
        assert_eq!(
            std::fs::read(&part).unwrap(),
            body,
            "file must be fresh after 416 fallback"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// TEST-5 (CI-DB): the post-stream finalize seam installs a valid part
    /// when the row is still `downloading` — rename into zim_dir, row
    /// `complete` + `file_path`, resynced `zims` row, articles indexed.
    #[tokio::test]
    async fn finalize_direct_download_installs_when_row_still_downloading() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url = 'http://example.net/utiny.zim'",
            |q| q,
        )
        .await
        .unwrap();
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status)
                 VALUES ('utiny', 'http://example.net/utiny.zim', 'downloading') RETURNING id",
            |q| q,
        )
        .await
        .expect("insert downloading row")
        .unwrap();
        let part = tmp.path().join("utiny.zim.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage utiny.zim as .part");

        // Tests share the one pool for db and db_bg (production wires the
        // capped background pool — src/startup/mod.rs).
        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("finalize must succeed");

        let dst = zims.zim_dir.join("utiny.zim");
        assert!(dst.exists(), "part renamed into zim_dir");
        let status: String = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT status FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .unwrap();
        let file_path: Option<String> = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT file_path FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .flatten();
        assert_eq!(status, "complete");
        assert_eq!(file_path, Some(dst.display().to_string()));
        let zims_rows: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM zims WHERE name = 'utiny'",
            |q| q,
        )
        .await
        .expect("zims count")
        .unwrap();
        assert_eq!(
            zims_rows, 1,
            "resync must have registered the installed ZIM"
        );
        let articles: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM articles
                 WHERE zim_id = (SELECT id FROM zims WHERE name = 'utiny')",
            |q| q,
        )
        .await
        .expect("article count")
        .unwrap();
        assert!(
            articles > 0,
            "auto-index must have indexed the fixture's articles"
        );

        // Cleanup (shared single-DB suite; articles cascade off zims).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
        crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind("utiny")
        })
        .await
        .unwrap();
    }

    /// B1 (the review-demanded regression test): trace staging → finalize
    /// for the row-name shape every enqueue site now produces — `stem.zim`
    /// (plain URL via `default_download_name`, metalink via
    /// `metalink_row_name`, OPDS auto-update via `queue_opds_updates`).
    /// Staging (`zim_dir/{name}.part`, the poller tick) + finalize (rename
    /// to `zim_dir/{part.file_stem()}`, this module) then install a file
    /// that ENDS in `.zim`, which the `.zim`-extension-only library scanner
    /// registers (stem key) — and the stem key is exactly what
    /// `library_name_from_installed` (Fix 3) derives from the installed
    /// file for `set_content_sha256` / `index_zims(Some(name))`.
    #[tokio::test]
    async fn b1_stem_zim_row_name_installs_a_registered_zim() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let zim_dir = tmp.path().to_path_buf();

        // The row name every fixed enqueue site now produces for this ZIM.
        let name = "devdocs_en_influxdata_2026-10.zim";
        // Staging (poller tick, src/torrent/poller/mod.rs): `zim_dir/{name}.part`.
        let part = zim_dir.join(format!("{name}.part"));
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage .part");
        // Finalize (this module): rename to `zim_dir/{part.file_stem()}`.
        let dst = zim_dir.join(part.file_stem().expect("part has a stem"));
        assert_eq!(
            dst.file_name().and_then(|n| n.to_str()),
            Some("devdocs_en_influxdata_2026-10.zim"),
            "the installed file must end in .zim"
        );
        std::fs::rename(&part, &dst).expect("rename into place");

        // The library scanner (the production predicate) registers the
        // installed file by its stem — the space `index_zims(Some(name))`
        // and `set_content_sha256` key on.
        let pool = dead_pool();
        let zims = crate::zim::ZimManager::new(zim_dir.clone(), pool);
        let found = zims.scan().await.expect("scan");
        assert!(
            found.contains(&"devdocs_en_influxdata_2026-10".to_string()),
            "the installed .zim must be registered by the scanner (stem key), got {found:?}"
        );
        // Fix 3: the library name derived from the installed file is that
        // same stem — the auto-index / digest lookup key.
        assert_eq!(
            super::super::complete::library_name_from_installed(&dst).as_deref(),
            Some("devdocs_en_influxdata_2026-10")
        );
    }

    /// B1 counter-example (documents the pre-fix failure): the bare-stem
    /// row name the metalink/OPDS sites used before the fix stages
    /// `zim_dir/{stem}.part` and installs `zim_dir/{stem}` — extensionless,
    /// which the `.zim`-extension-only scanner never registers. The file
    /// sits on disk, the library never sees it, and the auto-index's
    /// `index_zims(Some(stem))` lookup finds no `ZimManager` cache entry.
    #[tokio::test]
    async fn b1_bare_stem_row_name_installs_an_unregistered_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let zim_dir = tmp.path().to_path_buf();

        let name = "devdocs_en_influxdata_2026-10"; // pre-fix metalink/OPDS row shape
        let part = zim_dir.join(format!("{name}.part"));
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage .part");
        let dst = zim_dir.join(part.file_stem().expect("part has a stem"));
        std::fs::rename(&part, &dst).expect("rename into place");
        assert_eq!(
            dst.extension(),
            None,
            "the pre-fix shape installs extensionless"
        );

        let pool = dead_pool();
        let zims = crate::zim::ZimManager::new(zim_dir, pool);
        let found = zims.scan().await.expect("scan");
        assert!(
            found.is_empty(),
            "an extensionless file must NOT be registered by the scanner, got {found:?}"
        );
    }

    /// SEC (CI-DB): a row carrying a catalog digest claim that MATCHES the
    /// staged bytes installs normally, and the settled row records the
    /// measured digest (= the claim).
    #[tokio::test]
    async fn finalize_direct_download_verifies_matching_claim() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        let claim = super::sha256_file(std::path::Path::new("tests/fixtures/tiny.zim"))
            .expect("hash fixture");
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url = 'http://example.net/udigest.zim'",
            |q| q,
        )
        .await
        .unwrap();
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status, sha256)
                 VALUES ('udigest', 'http://example.net/udigest.zim',
                     'downloading', $1) RETURNING id",
            |q| q.bind(&claim),
        )
        .await
        .expect("insert downloading row with claim")
        .unwrap();
        let part = tmp.path().join("udigest.zim.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage part");

        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("finalize must succeed");

        let (status, sha): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, sha256 FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .expect("row exists");
        assert_eq!(status, "complete");
        assert_eq!(
            sha,
            Some(claim),
            "settled row must carry the measured digest (== claim)"
        );
        assert!(
            zims.zim_dir.join("udigest.zim").exists(),
            "must be installed"
        );

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
        crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind("udigest")
        })
        .await
        .unwrap();
    }

    /// SEC (CI-DB): a row whose catalog digest claim MISMATCHES the staged
    /// bytes must be refused — `error` row naming the mismatch WITH BOTH
    /// DIGESTS (the measured file hash and the catalog claim), staged part
    /// removed, the pre-existing destination file byte-identical (quarantine
    /// never touches it), `Ok(())` (the row carries the reason; the poller
    /// moves on).
    #[tokio::test]
    async fn finalize_direct_download_refuses_claim_mismatch() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        let bad_claim = "0".repeat(64);
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url = 'http://example.net/ubad.zim'",
            |q| q,
        )
        .await
        .unwrap();
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status, sha256)
                 VALUES ('ubad', 'http://example.net/ubad.zim', 'downloading', $1) RETURNING id",
            |q| q.bind(&bad_claim),
        )
        .await
        .expect("insert downloading row with bad claim")
        .unwrap();
        let part = tmp.path().join("ubad.zim.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage part");
        // Sentinel pre-placed at the install destination: the refusal path
        // must not touch it (a regression that renamed over it — or the
        // `updated == 0`-style discard that deleted it — is the exact bug
        // class this guard exists for).
        let dst = zims.zim_dir.join("ubad.zim");
        std::fs::write(&dst, b"sentinel").expect("pre-place sentinel at dst");
        let sentinel = std::fs::read(&dst).expect("read sentinel");
        let measured = super::sha256_file(&part).expect("hash staged part");

        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("refusal is Ok (the row carries the reason)");

        let (status, err): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, error FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .expect("row exists");
        assert_eq!(status, "error", "mismatch must error the row");
        let err = err.expect("error message must be recorded");
        assert!(
            err.contains("digest mismatch"),
            "error message must name the digest mismatch, got: {err}"
        );
        assert!(
            err.contains(&measured),
            "error message must carry the MEASURED digest, got: {err}"
        );
        assert!(
            err.contains(&bad_claim),
            "error message must carry the DECLARED claim, got: {err}"
        );
        assert!(!part.exists(), "staged part must be removed (quarantined)");
        assert_eq!(
            std::fs::read(&dst).expect("read sentinel after"),
            sentinel,
            "refusal must leave the pre-existing destination byte-identical"
        );

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
        let _ = std::fs::remove_file(dst);
    }

    /// SEC (CI-DB): a claim-less row (the current Kiwix catalog shape — the
    /// source declared nothing) still installs, and the settled row records
    /// the MEASURED digest — the provenance the queue guard's version-key
    /// compares a later-declared claim against.
    #[tokio::test]
    async fn finalize_direct_download_stores_measured_digest_when_undeclared() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        let measured = super::sha256_file(std::path::Path::new("tests/fixtures/tiny.zim"))
            .expect("hash fixture");
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url = 'http://example.net/uclaimless.zim'",
            |q| q,
        )
        .await
        .unwrap();
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status)
                 VALUES ('uclaimless', 'http://example.net/uclaimless.zim',
                     'downloading') RETURNING id",
            |q| q,
        )
        .await
        .expect("insert downloading row without claim")
        .unwrap();
        let part = tmp.path().join("uclaimless.zim.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage part");

        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("finalize must succeed");

        let (status, sha): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, sha256 FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .expect("row exists");
        assert_eq!(status, "complete");
        assert_eq!(
            sha,
            Some(measured),
            "a claim-less install must still record the measured digest"
        );

        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
        crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind("uclaimless")
        })
        .await
        .unwrap();
    }

    /// Test helper (drift truth table): seed a settled downloads row — an
    /// earlier published version of `url` (`sha` = its observed digest,
    /// `None` for a NULL-legacy pre-feature row).
    async fn seed_settled_row(pool: &Pool, name: &str, url: &str, sha: Option<&str>) -> i32 {
        crate::db::raw::fetch_scalar_optional(
            pool,
            "INSERT INTO downloads (name, url, status, sha256)
                 VALUES ($1, $2, 'complete', $3) RETURNING id",
            |q| q.bind(name).bind(url).bind(sha),
        )
        .await
        .expect("seed settled row")
        .unwrap()
    }

    /// Test helper (drift truth table): insert a `downloading` row for
    /// `name` with claim `claim` (its url is derived from the name), stage
    /// the fixture as its `.part`, run the real finalize, and return the id.
    async fn finalize_fixture_case(
        pool: &Pool,
        zims: &std::sync::Arc<crate::zim::ZimManager>,
        dir: &std::path::Path,
        name: &str,
        claim: &str,
    ) -> i32 {
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            pool,
            "INSERT INTO downloads (name, url, status, sha256)
                 VALUES ($1, $2, 'downloading', $3) RETURNING id",
            |q| {
                q.bind(name)
                    .bind(format!("http://example.net/{name}.zim"))
                    .bind(claim)
            },
        )
        .await
        .expect("insert downloading row")
        .unwrap();
        let part = dir.join(format!("{name}.zim.part"));
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage part");
        super::finalize_direct_download(
            pool,
            pool,
            zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("finalize must succeed");
        id
    }

    /// Test helper (drift truth table): read a ZIM's integrity record.
    async fn zims_integrity(pool: &Pool, name: &str) -> (Option<String>, Option<String>, bool) {
        crate::db::raw::fetch_optional(
            pool,
            "SELECT content_sha256, publisher_sha256, digest_drift FROM zims WHERE name = $1",
            |q| q.bind(name),
        )
        .await
        .expect("read zims row")
        .expect("zims row must exist")
    }

    /// SEC (CI-DB): the drift truth table end-to-end through the real
    /// finalize path — same identity (source URL) with a new digest is
    /// FLAGGED (never rejected); a new identity is not; a NULL legacy
    /// record is not; a first observation is not.
    #[tokio::test]
    async fn finalize_direct_download_drift_truth_table() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        let d1 = super::sha256_file(std::path::Path::new("tests/fixtures/tiny.zim"))
            .expect("hash fixture");
        let old = "2".repeat(64); // the identity's previously published digest

        // Seed the identity's previous settled row (an earlier version of
        // the same URL) + a NULL-legacy settled row (pre-feature history).
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE name IN
                 ('udrift', 'udrift2', 'udrift3', 'udrift4', 'udrift-old',
                     'udrift-legacy')",
            |q| q,
        )
        .await
        .unwrap();
        let seed_u = seed_settled_row(
            &pool,
            "udrift-old",
            "http://example.net/udrift.zim",
            Some(&old),
        )
        .await;
        let seed_x = seed_settled_row(
            &pool,
            "udrift-legacy",
            "http://example.net/udrift3.zim",
            None,
        )
        .await;

        // One finalize per scenario (same bytes throughout — the identity,
        // not the bytes, is what the table varies):
        // same URL as the seeded old row:
        let case_a = finalize_fixture_case(&pool, &zims, tmp.path(), "udrift", &d1).await;
        // new identity:
        let case_b = finalize_fixture_case(&pool, &zims, tmp.path(), "udrift2", &d1).await;
        // same URL as the NULL-legacy row:
        let case_c = finalize_fixture_case(&pool, &zims, tmp.path(), "udrift3", &d1).await;
        // first observation:
        let case_d = finalize_fixture_case(&pool, &zims, tmp.path(), "udrift4", &d1).await;

        // Same identity, new digest → FLAGGED (not rejected: the row is
        // complete, the file installed, the verified publisher recorded).
        let (content, publisher, drift) = zims_integrity(&pool, "udrift").await;
        assert!(
            drift,
            "same URL, different digest than the previous version → drift"
        );
        assert_eq!(content.as_deref(), Some(d1.as_str()));
        assert_eq!(
            publisher.as_deref(),
            Some(d1.as_str()),
            "claim verified → recorded"
        );
        let sha: Option<String> = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT sha256 FROM downloads WHERE id = $1",
            |q| q.bind(case_a),
        )
        .await
        .expect("read row")
        .unwrap();
        assert_eq!(
            sha.as_deref(),
            Some(d1.as_str()),
            "settled row carries the measured digest"
        );

        // New identity → no drift (even though the digest differs from
        // another identity's observation).
        let (_, _, drift) = zims_integrity(&pool, "udrift2").await;
        assert!(!drift, "a new URL is a new identity — never drift");

        // NULL legacy record → no drift (nothing comparable).
        let (_, _, drift) = zims_integrity(&pool, "udrift3").await;
        assert!(!drift, "a NULL legacy record is never drift");

        // First observation for the identity → no drift.
        let (_, _, drift) = zims_integrity(&pool, "udrift4").await;
        assert!(!drift, "first observation is never drift");

        // Cleanup (shared single-DB suite; articles cascade off zims).
        for id in [seed_u, seed_x, case_a, case_b, case_c, case_d] {
            crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
                .await
                .unwrap();
        }
        for name in ["udrift", "udrift2", "udrift3", "udrift4"] {
            crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
                .await
                .unwrap();
        }
    }

    /// TEST-5 (CI-DB): the cancel-race proof — the row flipped to `cancelled`
    /// before finalize must discard the staged part: nothing installed, row
    /// stays `cancelled` with no `file_path`, `Ok(())`.
    #[tokio::test]
    async fn finalize_direct_download_discards_when_cancelled() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE url = 'http://example.net/utiny.zim'",
            |q| q,
        )
        .await
        .unwrap();
        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status)
                 VALUES ('utiny', 'http://example.net/utiny.zim', 'downloading') RETURNING id",
            |q| q,
        )
        .await
        .expect("insert downloading row")
        .unwrap();
        let part = tmp.path().join("utiny.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage utiny.zim as .part");
        // Cancel lands before finalize (the in-loop race, made deterministic).
        crate::db::raw::execute(
            &pool,
            "UPDATE downloads SET status = 'cancelled' WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .unwrap();

        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("cancelled finalize still returns Ok");

        assert!(!part.exists(), "cancelled part must be removed");
        assert!(
            !zims.zim_dir.join("utiny.zim").exists(),
            "cancelled download must not be installed"
        );
        let status: String = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT status FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .unwrap();
        let file_path: Option<String> = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT file_path FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .flatten();
        assert_eq!(status, "cancelled");
        assert_eq!(file_path, None, "cancelled row keeps no file_path");

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
    }

    /// BUGS-1 (CI-DB): the destination-ownership guard before the rename —
    /// row A is `complete` and owns `<zim_dir>/x.zim` (the file is present);
    /// row B (same name, different URL — allowed: the 003/011 partial unique
    /// indexes only cover live rows) finalizes a staged part whose
    /// destination is A's file. B must be refused (`error`, message names
    /// the owning row): A's file untouched (inode/mtime/size), B's staged
    /// part removed, `Ok(())`.
    #[tokio::test]
    async fn finalize_direct_download_refuses_install_when_destination_owned_by_other_live_row() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        // Row A: `complete`, owns <zim_dir>/x.zim (the fixture is there).
        let a_file = zims.zim_dir.join("x.zim");
        std::fs::copy("tests/fixtures/tiny.zim", &a_file).expect("place A's file");
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE name = 'x'", |q| q)
            .await
            .unwrap();
        let a_id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status, file_path)
                 VALUES ('x', 'http://example.net/x.zim', 'complete', $1) RETURNING id",
            |q| q.bind(a_file.display().to_string()),
        )
        .await
        .expect("insert complete row A")
        .unwrap();

        // Row B: same name, different URL (allowed — the partial unique
        // indexes only cover live rows), `downloading`.
        let b_id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status)
                 VALUES ('x', 'http://example.net/x-mirror.zim', 'downloading') RETURNING id",
            |q| q,
        )
        .await
        .expect("insert downloading row B")
        .unwrap();

        // B's staged part; its destination (the part's file stem) is x.zim
        // — A's installed file. (Same naming shape as the installs test:
        // row name `x`, part `x.zim.part`, dst `x.zim`.)
        let part = zims.zim_dir.join("x.zim.part");
        std::fs::copy("tests/fixtures/tiny.zim", &part).expect("stage x.zim.part");

        fn fingerprint(path: &std::path::Path) -> (u64, std::time::SystemTime, u64) {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(path).expect("stat A's file");
            (m.ino(), m.modified().expect("mtime"), m.len())
        }
        let before = fingerprint(&a_file);

        super::finalize_direct_download(
            &pool,
            &pool,
            &zims,
            b_id,
            &part,
            &super::super::tests::test_dsn(),
        )
        .await
        .expect("finalize must succeed (a refusal is Ok)");

        // B refused: `error` with the ownership message; its staged part is
        // gone; A's file and row are untouched.
        let (status, error): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, error FROM downloads WHERE id = $1",
            |q| q.bind(b_id),
        )
        .await
        .expect("read B")
        .expect("row B present");
        assert_eq!(status, "error", "B must be refused, not installed");
        let msg = error.expect("B must carry the refusal message");
        assert!(
            msg.contains("owned by live row"),
            "refusal must name the ownership guard: {msg}"
        );
        assert!(
            msg.contains(&a_id.to_string()),
            "refusal must name the owning row: {msg}"
        );
        assert!(!part.exists(), "B's staged part must be removed");
        assert_eq!(
            before,
            fingerprint(&a_file),
            "A's file must be untouched (inode/mtime/size)"
        );
        let (a_status, a_fp): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, file_path FROM downloads WHERE id = $1",
            |q| q.bind(a_id),
        )
        .await
        .expect("read A")
        .expect("row A present");
        assert_eq!(a_status, "complete", "row A must stay complete");
        assert_eq!(
            a_fp,
            Some(a_file.display().to_string()),
            "row A's file_path must be intact"
        );

        // Cleanup (shared single-DB suite; articles cascade off zims).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id IN ($1, $2)", |q| {
            q.bind(a_id).bind(b_id)
        })
        .await
        .unwrap();
        crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind("x"))
            .await
            .unwrap();
    }

    /// BUGS-1/2 (CI-DB): `discard_if_unowned` with no other owner — the
    /// file is removed, and the trailing resync reconciles the `zims`
    /// table (the row for the removed file is dropped). The file is
    /// pre-registered by an initial resync so the trailing resync has
    /// something observable to reconcile away.
    #[tokio::test]
    async fn discard_if_unowned_removes_file_and_resyncs_when_unowned() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        // An unowned file, registered in `zims` (as a resync would have).
        let file = zims.zim_dir.join("orphan.zim");
        std::fs::copy("tests/fixtures/tiny.zim", &file).expect("place orphan file");
        zims.resync().await.expect("initial resync");
        let zims_rows: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM zims WHERE name = $1",
            |q| q.bind("orphan"),
        )
        .await
        .expect("zims count")
        .unwrap();
        assert_eq!(zims_rows, 1, "initial resync must register orphan.zim");

        // No downloads rows at all — nothing owns the file (999_999 is a
        // nonexistent id; exclude_id only ever excludes the caller).
        super::discard_if_unowned(&pool, &zims, 999_999, &file).await;

        assert!(!file.exists(), "unowned file must be removed");
        let zims_rows: i64 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM zims WHERE name = $1",
            |q| q.bind("orphan"),
        )
        .await
        .expect("zims count")
        .unwrap();
        assert_eq!(
            zims_rows, 0,
            "the trailing resync must drop the zims row of the removed file"
        );
    }

    /// BUGS-1/2 (CI-DB): `discard_if_unowned` with an owner — row A is
    /// `complete` with `file_path = dst`: the file survives (inode/mtime/
    /// size + bytes) and A's row stays intact.
    #[tokio::test]
    async fn discard_if_unowned_keeps_file_owned_by_other_live_row() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let tmp = tempfile::tempdir().expect("tempdir");
        let zims = crate::zim::ZimManager::new(tmp.path().to_path_buf(), pool.clone());

        let file = zims.zim_dir.join("owned.zim");
        std::fs::copy("tests/fixtures/tiny.zim", &file).expect("place owned file");
        // Pre-clean (re-runnability): a failed run leaves a live row on the
        // shared suite DB that would hit the partial unique index.
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE name = 'owned'", |q| q)
            .await
            .unwrap();
        let a_id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status, file_path)
                 VALUES ('owned', 'http://example.net/owned.zim', 'complete', $1) RETURNING id",
            |q| q.bind(file.display().to_string()),
        )
        .await
        .expect("insert complete row A")
        .unwrap();

        fn fingerprint(path: &std::path::Path) -> (u64, std::time::SystemTime, u64) {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(path).expect("stat owned file");
            (m.ino(), m.modified().expect("mtime"), m.len())
        }
        let before = fingerprint(&file);
        let before_bytes = std::fs::read(&file).expect("read owned file");

        super::discard_if_unowned(&pool, &zims, 999_999, &file).await;

        assert_eq!(
            before,
            fingerprint(&file),
            "owned file must survive (inode/mtime/size)"
        );
        assert_eq!(
            std::fs::read(&file).expect("read owned file"),
            before_bytes,
            "owned bytes must survive"
        );
        let (a_status, a_fp): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, file_path FROM downloads WHERE id = $1",
            |q| q.bind(a_id),
        )
        .await
        .expect("read A")
        .expect("row A present");
        assert_eq!(a_status, "complete", "row A must stay complete");
        assert_eq!(
            a_fp,
            Some(file.display().to_string()),
            "row A's file_path must be intact"
        );

        // Cleanup (shared single-DB suite; articles cascade off zims).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| {
            q.bind(a_id)
        })
        .await
        .unwrap();
        crate::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| {
            q.bind("owned")
        })
        .await
        .unwrap();
    }

    // ── PERF-11: stream_part + resume_plan + content_range_total ─────────────

    #[test]
    fn resume_plan_unit() {
        let dir = std::env::temp_dir().join(format!("zimi-resume-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        // No file → None.
        let missing = dir.join("missing.part");
        assert_eq!(super::resume_plan(&missing), None);

        // Empty file → None.
        let empty = dir.join("empty.part");
        std::fs::write(&empty, b"").unwrap();
        assert_eq!(super::resume_plan(&empty), None);

        // 7 bytes → Some(7).
        let seven = dir.join("seven.part");
        std::fs::write(&seven, b"1234567").unwrap();
        assert_eq!(super::resume_plan(&seven), Some(7));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn content_range_total_unit() {
        use axum::http::{HeaderMap, HeaderValue};
        let mut h = HeaderMap::new();
        h.insert("Content-Range", HeaderValue::from_static("bytes 6-11/12"));
        assert_eq!(super::content_range_total(&h), Some(12));

        let mut h2 = HeaderMap::new();
        h2.insert("Content-Range", HeaderValue::from_static("bytes */12"));
        assert_eq!(super::content_range_total(&h2), Some(12));

        // Absent → None.
        assert_eq!(super::content_range_total(&HeaderMap::new()), None);

        // Malformed → None.
        let mut h3 = HeaderMap::new();
        h3.insert("Content-Range", HeaderValue::from_static("bytes 6-11/x"));
        assert_eq!(super::content_range_total(&h3), None);

        // A non-`bytes` range unit is not a byte range → None.
        let mut h4 = HeaderMap::new();
        h4.insert("Content-Range", HeaderValue::from_static("items 0-9/100"));
        assert_eq!(super::content_range_total(&h4), None);
    }

    #[test]
    fn content_range_start_unit() {
        use axum::http::{HeaderMap, HeaderValue};
        let with_header = |val: &str| {
            let mut h = HeaderMap::new();
            h.insert("Content-Range", HeaderValue::from_str(val).unwrap());
            h
        };

        assert_eq!(
            super::content_range_start(&with_header("bytes 100-199/1000")),
            Some(100)
        );
        assert_eq!(
            super::content_range_start(&with_header("bytes 6-11/12")),
            Some(6)
        );
        // `*` form: S is unknowable → None.
        assert_eq!(super::content_range_start(&with_header("bytes */12")), None);
        // Absent → None.
        assert_eq!(super::content_range_start(&HeaderMap::new()), None);
        // Non-`bytes` unit → None (not a byte range).
        assert_eq!(
            super::content_range_start(&with_header("items 0-9/100")),
            None
        );
        // Malformed → None.
        assert_eq!(
            super::content_range_start(&with_header("bytes 6-11/x")),
            None
        );
        assert_eq!(super::content_range_start(&with_header("bytes 6/12")), None);
    }

    #[test]
    fn resume_206_decision_unit() {
        use axum::http::{HeaderMap, HeaderValue};
        let with_header = |val: &str| {
            let mut h = HeaderMap::new();
            h.insert("Content-Range", HeaderValue::from_str(val).unwrap());
            h
        };

        // S == from → append.
        assert_eq!(
            super::resume_206_decision(&with_header("bytes 6-11/12"), 6),
            super::Resume206Decision::Append
        );
        // S != from (a mirror serving a different revision) → fresh fallback.
        assert_eq!(
            super::resume_206_decision(&with_header("bytes 0-11/12"), 6),
            super::Resume206Decision::FallbackFresh
        );
        assert_eq!(
            super::resume_206_decision(&with_header("bytes 7-11/12"), 6),
            super::Resume206Decision::FallbackFresh
        );
        // `*` → S unknowable → treat as mismatch.
        assert_eq!(
            super::resume_206_decision(&with_header("bytes */12"), 6),
            super::Resume206Decision::FallbackFresh
        );
        // Absent header → S unknowable → treat as mismatch.
        assert_eq!(
            super::resume_206_decision(&HeaderMap::new(), 6),
            super::Resume206Decision::FallbackFresh
        );
        // Non-`bytes` unit → not a byte range → mismatch.
        assert_eq!(
            super::resume_206_decision(&with_header("items 6-11/12"), 6),
            super::Resume206Decision::FallbackFresh
        );
    }

    #[tokio::test]
    async fn stream_part_fresh_200_writes_full_body() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let body: &[u8] = b"hello world!"; // 12 bytes
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u),
        )
        .await;
        let dir = std::env::temp_dir().join(format!("zimi-sp-fresh-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            None,
            1024,
            &pool,
            999_999, // fake id, dead pool never touched for 12-byte body
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(outcome.total, Some(12));
        let on_disk = std::fs::read(&part).unwrap();
        assert_eq!(on_disk, body);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stream_part_resume_206_appends() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // First request (with Range: bytes=6-) → 206.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(wiremock::matchers::header("range", "bytes=6-"))
            .respond_with(
                ResponseTemplate::new(206)
                    .set_body_bytes(b"world!".to_vec())
                    .append_header("Content-Range", "bytes 6-11/12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out with the Range header (resume_from = 6).
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        let dir = std::env::temp_dir().join(format!("zimi-sp-resume-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // Pre-write 6 bytes.
        std::fs::write(&part, b"hello ").unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(outcome.total, Some(12));
        let on_disk = std::fs::read(&part).unwrap();
        assert_eq!(on_disk, b"hello world!");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stream_part_range_ignored_200_truncates() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let body: &[u8] = b"hello world!";
        let server = MockServer::start().await;
        // Server ignores Range and returns 200 with full body.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out with the Range header; the mock ignores it (200).
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        let dir = std::env::temp_dir().join(format!("zimi-sp-ignored-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // Pre-write 6 junk bytes.
        std::fs::write(&part, b"junkxx").unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(outcome.total, Some(12));
        let on_disk = std::fs::read(&part).unwrap();
        assert_eq!(on_disk, body, "file must be rewritten from 0, not appended");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stream_part_416_falls_back_fresh() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let body: &[u8] = b"hello world!";
        let server = MockServer::start().await;
        // Range request → 416.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(header("range", format!("bytes={}-", 6)))
            .respond_with(ResponseTemplate::new(416).append_header("Content-Range", "bytes */12"))
            .mount(&server)
            .await;
        // Plain GET (no range) → 200 full body.
        // Mounted after the 416 mock; the 416 mock requires the range header,
        // so only un-ranged requests fall through to this one.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out with the Range header; the mock answers 416 (the
        // terminal response of the chain).
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        let dir = std::env::temp_dir().join(format!("zimi-sp-416-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // Pre-write 6 stale bytes.
        std::fs::write(&part, b"stale!").unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(outcome.total, Some(12));
        let on_disk = std::fs::read(&part).unwrap();
        assert_eq!(on_disk, body, "file must be fresh after 416 fallback");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R4 (2026-09 review): a crash between the final byte write and
    /// finalize re-issues `Range: bytes={size}-` with size == total; the
    /// server answers 416 with `Content-Range: bytes */FULL` (FULL == size)
    /// — the local `.part` is byte-complete. The fast path must NOT
    /// re-download: it reopens the untouched `.part` in append mode,
    /// consumes the empty 416 body, and reports complete — exactly one
    /// request ever leaves, the file stays byte-identical.
    #[tokio::test]
    async fn stream_part_416_complete_part_no_redownload() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        const N: usize = 12;
        let part_bytes: &[u8] = b"hello world!"; // N bytes
        let server = MockServer::start().await;
        // Range request (bytes=N-) → 416, FULL == N: the .part is complete.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(header("range", format!("bytes={N}-")))
            .respond_with(
                ResponseTemplate::new(416).append_header("Content-Range", format!("bytes */{N}")),
            )
            .mount(&server)
            .await;
        // Plain GET (no range) → 200 full body: if the fast path regressed
        // to `fresh_fallback`, this mock would be hit and the file rewritten
        // (different bytes/length — caught by the assertions below).
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(b"REWRITTEN  BODY".to_vec())
                    .append_header("Content-Length", "15"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out with the Range header; the mock answers 416 (the
        // terminal response of the chain).
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", format!("bytes={N}-")),
        )
        .await;
        assert_eq!(pr.response.status(), 416);

        let dir = std::env::temp_dir().join(format!("zimi-sp-416complete-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // The crash window: all N bytes already on disk, finalize never ran.
        std::fs::write(&part, part_bytes).unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(N as u64),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(
            outcome.size, N as u64,
            "complete: the on-disk size is the final size (no download)"
        );
        assert_eq!(
            outcome.total,
            Some(N as u64),
            "complete: the total comes from the 416's Content-Range FULL"
        );
        assert_eq!(
            std::fs::read(&part).unwrap(),
            part_bytes,
            "the .part must be byte-identical (untouched)"
        );
        // No second request: the fresh_fallback reissue never went out.
        let got = server.received_requests().await.unwrap_or_default();
        assert_eq!(
            got.len(),
            1,
            "exactly the initial ranged request, no reissue"
        );
        assert!(
            got[0].headers.contains_key("range"),
            "the single request carries the Range header"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// F3 (2026-09 review): a NON-conformant 416 — the byte-complete fast
    /// path is confirmed (`Content-Range: bytes */N`, FULL == N) yet the
    /// server sends a body anyway (nginx/S3 answer an unsatisfiable Range
    /// with an error page). Those bytes must not be appended to the
    /// untouched `.part` and installed as ZIM content: the post-loop guard
    /// errors on `received > total` (the pre-fix one-sided guard silently
    /// accepted the oversized body and let finalize run on the corrupted
    /// file).
    #[tokio::test]
    async fn stream_part_416_body_after_complete_part_is_error() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        const N: usize = 12;
        let part_bytes: &[u8] = b"hello world!";
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(header("range", format!("bytes={N}-")))
            .respond_with(
                ResponseTemplate::new(416)
                    .append_header("Content-Range", format!("bytes */{N}"))
                    .set_body_bytes(b"ERROR PAGE".to_vec()),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", format!("bytes={N}-")),
        )
        .await;
        assert_eq!(pr.response.status(), 416);
        let dir = std::env::temp_dir().join(format!("zimi-sp-416body-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // The crash window: all N bytes already on disk, finalize never ran.
        std::fs::write(&part, part_bytes).unwrap();
        let pool = dead_pool();
        let err = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(N as u64),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect_err("a 416 body after a complete part must be an error");
        assert!(
            err.to_string().contains("oversized body"),
            "expected the oversized-body guard, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A body that delivers fewer bytes than the declared Content-Length
    /// must never finalize — pinned with a raw-TCP server that closes
    /// mid-body (wiremock always sends a complete body, so a short stream
    /// needs a real socket). Note on mechanism: hyper surfaces a short
    /// Content-Length body as a body-decode error at the in-loop `chunk?`
    /// BEFORE the post-loop truncation guard can run — both routes end in
    /// `Err`, and this test pins the property (never `Ok`), not which one
    /// fires. The post-loop guard remains the backstop for a clean EOF
    /// below the declared total (a shape hyper does not currently produce
    /// for Content-Length bodies). `mark_error` is best-effort (a pool
    /// blip is swallowed), so the dead pool is fine.
    #[tokio::test]
    async fn stream_part_short_body_is_error() {
        const DECLARED: u64 = 20;
        const SENT: &[u8] = b"hello world!"; // 12 < 20
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            // Read the request head (everything up to the blank line).
            let mut head = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = sock.read(&mut buf).await.expect("read head");
                if n == 0 {
                    return;
                }
                head.extend_from_slice(&buf[..n]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let _ = sock
                .write_all(
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {DECLARED}\r\n\r\n").as_bytes(),
                )
                .await;
            let _ = sock.write_all(SENT).await;
            let _ = sock.shutdown().await;
        });
        let pins = [("testhost".to_string(), addr)];
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", addr.port()),
            &pins,
            false,
            |c, u| c.get(u),
        )
        .await;
        assert_eq!(pr.response.status(), 200);
        let dir = std::env::temp_dir().join(format!("zimi-sp-short-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        let pool = dead_pool();
        super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            None,
            1024,
            &pool,
            999_999,
        )
        .await
        .expect_err(
            "a short body must be an error (decode error or the post-loop truncation guard)",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A 206 whose `Content-Range` does NOT start at the resumed offset
    /// (a mirror serving a different revision answered `bytes=6-` with the
    /// start of ITS file) must take the 416 route: discard the stale
    /// partial, reissue fresh without a Range — never append (which would
    /// splice the old prefix onto the new suffix).
    #[tokio::test]
    async fn stream_part_206_start_mismatch_falls_back_fresh() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let body: &[u8] = b"hello world!"; // 12 bytes
        let server = MockServer::start().await;
        // Range request → 206 with S=0 (a different revision answered our
        // `bytes=6-` with the start of its own file).
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(header("range", "bytes=6-"))
            .respond_with(
                ResponseTemplate::new(206)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Range", "bytes 0-11/12"),
            )
            .mount(&server)
            .await;
        // Plain GET (no range) → 200 full body.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body.to_vec())
                    .append_header("Content-Length", "12"),
            )
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        // Hop 0 goes out with the Range header; the mock answers 206 with a
        // mismatched start offset (the terminal response of the chain).
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        assert_eq!(pr.response.status(), 206);

        let dir = std::env::temp_dir().join(format!("zimi-sp-206mm-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        // Pre-write 6 stale bytes.
        std::fs::write(&part, b"stale!").unwrap();
        let pool = dead_pool();
        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect("stream_part ok");
        assert_eq!(outcome.size, 12);
        assert_eq!(
            std::fs::read(&part).unwrap(),
            body,
            "file must be rewritten fresh, not appended onto the stale prefix"
        );
        // The fallback reissue went out WITHOUT a Range header.
        let got = server.received_requests().await.unwrap_or_default();
        assert_eq!(got.len(), 2, "initial ranged GET + one fresh reissue");
        assert!(
            got[0].headers.contains_key("range"),
            "hop 0 carries the Range header"
        );
        assert!(
            !got[1].headers.contains_key("range"),
            "the reissue must be fresh (no Range)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The 416 fallback must run the same up-front `max_bytes` check as the
    /// 200 branch: a declared size over the cap is rejected immediately —
    /// not streamed to the cap — and the stale `.part` is kept (rejection
    /// happens before the partial is discarded).
    #[tokio::test]
    async fn stream_part_416_fallback_respects_max_bytes() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // Range request → 416.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .and(header("range", "bytes=6-"))
            .respond_with(ResponseTemplate::new(416).append_header("Content-Range", "bytes */4096"))
            .mount(&server)
            .await;
        // Plain GET (no range) → 200 with a 4096-byte body (over the 1024
        // cap); the declared Content-Length triggers the up-front check.
        Mock::given(method("GET"))
            .and(path("/x.zim"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![0u8; 4096]))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", server.address().port()),
            &pins,
            false,
            |c, u| c.get(u).header("Range", "bytes=6-"),
        )
        .await;
        assert_eq!(pr.response.status(), 416);

        let dir = std::env::temp_dir().join(format!("zimi-sp-416cap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        std::fs::write(&part, b"stale!").unwrap();
        let pool = dead_pool();
        let err = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            Some(6),
            1024,
            &pool,
            999_999,
        )
        .await
        .expect_err("an over-cap fallback must be rejected up front");
        assert!(
            err.to_string().contains("exceeds"),
            "expected the cap message, got: {err}"
        );
        assert_eq!(
            std::fs::read(&part).unwrap(),
            b"stale!",
            "a cap rejection must not discard the partial"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A transient `send()` failure of the 416 fallback reissue must NOT
    /// discard the resumable `.part` — the deletion is deferred until the
    /// reissue is confirmed a success. (Raw-TCP server: conn 1 answers the
    /// ranged GET with 416; conn 2 — the reissue — is closed before any
    /// response, i.e. a connection-level failure.)
    #[tokio::test]
    async fn stream_part_416_fallback_send_failure_keeps_part() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            // Conn 1 (the ranged GET): read the head, answer 416, close.
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut head = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = sock.read(&mut buf).await.expect("read head");
                if n == 0 {
                    return;
                }
                head.extend_from_slice(&buf[..n]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let _ = sock
                .write_all(
                    b"HTTP/1.1 416 Range Not Satisfiable\r\n\
                      Content-Range: bytes */12\r\n\
                      Content-Length: 0\r\n\
                      Connection: close\r\n\r\n",
                )
                .await;
            let _ = sock.shutdown().await;
            // Conn 2 (the fallback reissue): close before responding.
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let _ = sock.shutdown().await;
        });

        let url = format!("http://127.0.0.1:{}/x.zim", addr.port());
        let client = build_download_client(ClientProfile::Transfer, None).expect("client builds");
        // Hop 0 (ranged) → 416, the terminal response we feed to stream_part.
        let resp = client
            .get(&url)
            .header("Range", "bytes=6-")
            .send()
            .await
            .expect("initial 416 response");
        assert_eq!(resp.status(), 416);

        let dir = std::env::temp_dir().join(format!("zimi-sp-416fail-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        std::fs::write(&part, b"stale!").unwrap();
        let pool = dead_pool();
        let _ = super::stream_part(&url, &client, resp, &part, Some(6), 1024, &pool, 999_999)
            .await
            .expect_err("a failed reissue must error");
        assert!(
            part.exists(),
            "a transient fallback failure must keep the .part for resume"
        );
        assert_eq!(
            std::fs::read(&part).unwrap(),
            b"stale!",
            "the partial must be byte-identical (untouched)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Mid-stream cancel: the in-loop cancel observation ────────────────

    /// `observe_cancel` with a DB blip must fail open like
    /// `status_if_changed`: no change reported, the `.part` untouched
    /// (kept for resume). Runs without a database (dead pool).
    #[tokio::test]
    async fn observe_cancel_db_blip_fails_open() {
        let dir = std::env::temp_dir().join(format!("zimi-obs-blip-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.zim.part");
        std::fs::write(&part, b"partial bytes").unwrap();
        let pool = dead_pool();
        assert!(
            super::observe_cancel(&pool, 999_999, &part).await.is_none(),
            "a DB blip must not read as a status change (fail-open)"
        );
        assert!(part.exists(), "fail-open must keep the .part for resume");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// CI-DB: the cancel-observation branch, driven directly. A CANCEL
    /// removes the staged `.part` and leaves the row `cancelled` with no
    /// error mark; a NON-cancelled status change (`error`) aborts the stream
    /// but KEEPS the `.part` for resume (PERF-11); a row still `downloading`
    /// reads `None` (keep streaming).
    #[tokio::test]
    async fn observe_cancel_removes_part_only_for_cancelled_rows() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");
        let dir = tempfile::tempdir().expect("tempdir");

        let insert = |name: &'static str, status: &'static str| {
            let pool = pool.clone();
            async move {
                crate::db::raw::fetch_scalar_optional(
                    &pool,
                    "INSERT INTO downloads (name, url, status) \
                     VALUES ($1, 'http://example.net/x.zim', $2) RETURNING id",
                    |q| q.bind(name).bind(status),
                )
                .await
                .expect("insert row")
                .unwrap()
            }
        };
        let flip = |id: i32, status: &'static str| {
            let pool = pool.clone();
            async move {
                crate::db::raw::execute(
                    &pool,
                    "UPDATE downloads SET status = $1 WHERE id = $2",
                    |q| q.bind(status).bind(id),
                )
                .await
                .expect("flip status")
            }
        };
        let read = |id: i32| {
            let pool = pool.clone();
            async move {
                crate::db::raw::fetch_optional(
                    &pool,
                    "SELECT status, error FROM downloads WHERE id = $1",
                    |q| q.bind(id),
                )
                .await
                .expect("read row")
                .expect("row present")
            }
        };

        let mut ids = Vec::new();

        // 1) CANCEL: the staged `.part` is removed by the observation itself.
        let id_c = insert("oc-cancelled", "downloading").await;
        ids.push(id_c);
        let part_c = dir.path().join("oc-cancelled.zim.part");
        std::fs::write(&part_c, b"partial bytes").unwrap();
        flip(id_c, "cancelled").await;
        let status = super::observe_cancel(&pool, id_c, &part_c)
            .await
            .expect("cancelled row leaves 'downloading'");
        assert_eq!(status, "cancelled");
        assert!(
            !part_c.exists(),
            "cancelled .part must be removed in the loop"
        );
        let (st, err): (String, Option<String>) = read(id_c).await;
        assert_eq!(st, "cancelled", "the row must stay cancelled");
        assert_eq!(err, None, "a cancel must not be error-marked");

        // 2) Non-cancelled change (error): the `.part` is KEPT for resume.
        let id_e = insert("oc-errored", "downloading").await;
        ids.push(id_e);
        let part_e = dir.path().join("oc-errored.zim.part");
        std::fs::write(&part_e, b"partial bytes").unwrap();
        flip(id_e, "error").await;
        let status = super::observe_cancel(&pool, id_e, &part_e)
            .await
            .expect("errored row leaves 'downloading'");
        assert_eq!(status, "error");
        assert!(
            part_e.exists(),
            "a non-cancelled status change must keep the .part for resume"
        );

        // 3) Still downloading: no change observed, nothing removed.
        let id_d = insert("oc-downloading", "downloading").await;
        ids.push(id_d);
        let part_d = dir.path().join("oc-downloading.zim.part");
        std::fs::write(&part_d, b"partial bytes").unwrap();
        assert!(
            super::observe_cancel(&pool, id_d, &part_d).await.is_none(),
            "a row still downloading must not abort the stream"
        );
        assert!(part_d.exists());

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(
            &pool,
            "DELETE FROM downloads WHERE id IN ($1, $2, $3)",
            |q| q.bind(id_c).bind(id_e).bind(id_d),
        )
        .await
        .unwrap();
    }

    /// CI-DB: mid-stream cancel, end-to-end. The row is `downloading` and
    /// flips to `cancelled` 2 s after the request is in flight; the raw-TCP
    /// server sends the headers immediately but holds the body back 7 s
    /// (wiremock's delay covers the whole response, which would move the
    /// in-loop clock with it), so the ~5 s in-loop cancel check fires on the
    /// first chunk. The declared total (1000) exceeds the bytes received
    /// (64) — the truncation guard must be SKIPPED for the cancelled row:
    /// `stream_part` returns `Ok` with `cancelled = true`, the `.part` is
    /// removed, and the row stays `cancelled` with `error` NULL. (Pre-fix:
    /// the in-loop `break` hit the truncation guard's `Err` and the `.part`
    /// lingered until the next startup reconcile sweep.)
    #[tokio::test]
    async fn stream_part_cancel_mid_stream_removes_part_no_error() {
        let Some((pool, _db_gate)) = test_pool().await else {
            return;
        };
        crate::db::migrate::run_migrations(&pool)
            .await
            .expect("migrations");

        // Headers now, `SENT` body bytes after `BODY_DELAY_SECS`, then close.
        // Derived from `CANCEL_CHECK_WINDOW`: the first chunk must arrive
        // AFTER the in-loop cancel check has run (the row flips 2 s in), so
        // the delay is window + 2 s — a production window change moves the
        // test with it instead of silently passing.
        const BODY_DELAY_SECS: u64 = super::CANCEL_CHECK_WINDOW.as_secs() + 2;
        const DECLARED: u64 = 1000;
        const SENT: usize = 64;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            // Read the request head (everything up to the blank line).
            let mut head = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = sock.read(&mut buf).await.expect("read head");
                if n == 0 {
                    return;
                }
                head.extend_from_slice(&buf[..n]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let _ = sock
                .write_all(
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {DECLARED}\r\n\r\n").as_bytes(),
                )
                .await;
            tokio::time::sleep(std::time::Duration::from_secs(BODY_DELAY_SECS)).await;
            let _ = sock.write_all(&[0u8; SENT]).await;
            let _ = sock.shutdown().await;
        });

        let id: i32 = crate::db::raw::fetch_scalar_optional(
            &pool,
            "INSERT INTO downloads (name, url, status) \
             VALUES ('oc-midstream', 'http://example.net/x.zim', 'downloading') RETURNING id",
            |q| q,
        )
        .await
        .expect("insert downloading row")
        .unwrap();

        let tmp = tempfile::tempdir().expect("tempdir");
        let part = tmp.path().join("x.zim.part");

        // The cancel lands 2 s in: the request has been in flight since
        // t≈0, the first chunk (hence the in-loop cancel check) arrives at
        // t≈`BODY_DELAY_SECS` — past `CANCEL_CHECK_WINDOW` and after the flip.
        let flip_pool = pool.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            crate::db::raw::execute(
                &flip_pool,
                "UPDATE downloads SET status = 'cancelled' WHERE id = $1",
                |q| q.bind(id),
            )
            .await
            .expect("flip to cancelled");
        });

        // SEC-1 chain (no redirects here — the raw TCP server answers the
        // single request directly): the pinned client lands on the same
        // final URL and carries the terminal 200 response.
        let pins = [("testhost".to_string(), addr)];
        let pr = pinned_chain(
            &format!("http://testhost:{}/x.zim", addr.port()),
            &pins,
            false,
            |c, u| c.get(u),
        )
        .await;

        let outcome = super::stream_part(
            &pr.url,
            &pr.client,
            pr.response,
            &part,
            None,
            10_000,
            &pool,
            id,
        )
        .await
        .expect("a mid-stream cancel is Ok (no error mark), not an Err");
        assert!(
            outcome.cancelled,
            "the in-loop cancel check must observe the cancelled row"
        );
        assert_eq!(outcome.size, SENT as u64);
        assert_eq!(outcome.total, Some(DECLARED));
        assert!(
            !part.exists(),
            "the cancelled .part must be removed mid-stream (no startup-sweep wait)"
        );

        let (status, error): (String, Option<String>) = crate::db::raw::fetch_optional(
            &pool,
            "SELECT status, error FROM downloads WHERE id = $1",
            |q| q.bind(id),
        )
        .await
        .expect("read row")
        .expect("row present");
        assert_eq!(status, "cancelled", "the row must stay cancelled");
        assert_eq!(error, None, "a mid-stream cancel must not be error-marked");

        // Cleanup (shared single-DB suite).
        crate::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
            .await
            .unwrap();
    }
}
