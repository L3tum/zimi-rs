//! Top-level application error type and its HTTP mapping.
//!
//! `Error` is the crate-wide error enum; `status_and_message()` maps each
//! variant to an HTTP status + user-safe message — client errors keep their
//! text, while internal/DB errors are redacted so details never leak.
//! Operator logging happens exactly once per surfaced response, at the
//! `IntoResponse` boundary (`Error::log`) — including `Database` errors,
//! which log their full sqlx error at `debug!` there — so an error
//! inspected elsewhere (pool error mapping, tests) is never double-logged.
use thiserror::Error;

/// Classification of a [`Error::Torrent`]: `SessionExpired` marks a 401/403
/// (stale session — a re-login would help) so the poller clears the cached
/// client; `Other` is any other qBittorrent / upload / download failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentKind {
    /// Stale qBittorrent session (401/403) — the poller clears the cached client.
    SessionExpired,
    /// Any other qBittorrent / upload / download failure.
    Other,
}

/// Top-level application error type.
#[derive(Error, Debug)]
pub enum Error {
    /// Postgres/SQLx failure. Pool-checkout timeout and connection-level
    /// faults map to 503; a server-returned SQLSTATE maps to an honest 4xx/503.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    /// ZIM archive handling error with a human-readable detail (500, redacted).
    #[error("ZIM error: {0}")]
    Zim(String),

    /// Content-integrity failure (SEC): the fetched bytes' measured SHA-256
    /// does not match the publisher's declared digest (the catalog claim
    /// recorded on the `downloads` row at enqueue). The staged file is
    /// quarantined (removed) and the row marked `error` BEFORE this variant
    /// surfaces, so it maps to a redacted 500 — both digests stay in the
    /// row's `error` text and the operator log, never in the client reply.
    #[error("content digest mismatch: {0}")]
    ZimDigestMismatch(String),

    /// Configuration error with a human-readable detail (500, redacted).
    #[error("config error: {0}")]
    Config(String),

    /// SEC-L5: a settings row stored at-rest-encrypted cannot be
    /// decrypted — the `SECURITY_KEY` changed (or was lost), or the row
    /// is corrupted/tampered. The message names the failing `key` and
    /// deliberately never the value (it is a secret; echoing it into an
    /// error would put it in logs). A startup `SettingsCache::load`
    /// failure aborts the process (fail-closed); a mid-run
    /// NOTIFY-driven reload failure is swallowed by the composition-root
    /// invalidation closure in `startup::` into an error-level log and the
    /// instance keeps serving its current in-memory values until restarted
    /// (no exit, no 500). If it ever surfaced to a
    /// client instead, the catch-all in `status_and_message` would
    /// redact it to a 500 like the other internal variants, and
    /// `Self::log` records it at error level (key only).
    #[error(
        "settings key {key}: stored value is encrypted with a different \
         SECURITY_KEY (or is corrupted) — restore the original \
         SECURITY_KEY, or clear the stored value and re-provide it \
         (env var, or authenticated PUT /settings for keys that are not \
         API-immutable — access.read_only_token is env-only)"
    )]
    SettingsDecrypt {
        /// The settings key whose stored value failed to decrypt.
        key: String,
    },

    /// Error from an upstream HTTP request (downloads, API calls to external
    /// services). Distinct from [`Error::Torrent`] which is specific to the
    /// qBittorrent backend. Both map to HTTP 502 to the client.
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// Upstream-network failure that does not carry a `reqwest::Error`: a
    /// DNS resolution in the pinned-GET machinery (`netguard::
    /// resolve_download_host`) failed, so the request never reached the
    /// upstream. Like [`Error::Http`], this is an upstream failure →
    /// HTTP 502 "upstream request failed" (F8: a DNS failure used to land
    /// in [`Error::Io`] → 500 "internal server error", mislabeling a dead
    /// upstream host as a local fault).
    #[error("upstream network error: {0}")]
    Upstream(String),

    /// Filesystem/IO failure (500, redacted).
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON (de)serialization failure (500, redacted).
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Error from the qBittorrent backend (login failures, API errors, etc.).
    /// Maps to HTTP 502 Bad Gateway since it represents a failure of the
    /// upstream torrent-management service.
    #[error("torrent error: {msg}")]
    Torrent {
        /// Whether the failure is a session expiry (401/403) or any other error.
        kind: TorrentKind,
        /// The upstream error message (logged, not returned to clients).
        msg: String,
    },

    /// Embedding pipeline failure (OpenAI-compatible endpoint) with a detail (500, redacted).
    #[error("embedding error: {0}")]
    Embedding(String),

    /// MCP (Model Context Protocol) server failure with a detail (500, redacted).
    #[error("MCP error: {0}")]
    Mcp(String),

    /// Resource not found; the message is returned to the client (404).
    #[error("not found: {0}")]
    NotFound(String),

    /// Caller must authenticate to read this; the message is returned to the
    /// client (401). Distinct from [`Error::Forbidden`] (403 = identity is
    /// known and not permitted): an operator read rejected in password mode
    /// is fixable by presenting the credential.
    #[error("authentication required: {0}")]
    Unauthorized(String),

    /// Caller not authorized for the action; the message is returned to the client (403).
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// State conflict, e.g. a unique-constraint duplicate; the message is
    /// returned to the client (409).
    #[error("conflict: {0}")]
    Conflict(String),

    /// Invalid request input; the message is returned to the client (400).
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// Catch-all for failures that fit no more specific variant.
    ///
    /// **Containment contract (2026-09-04, ARCH minor #2):** construct via
    /// `Error::Internal(anyhow::anyhow!(...))` directly, never via `?` — this
    /// variant deliberately has *no* `From<anyhow::Error>` impl, so an
    /// anyhow error from CLI/startup code cannot silently leak into the
    /// HTTP error path.
    ///
    /// Allowed: blocking-task joins (`tokio::task::JoinError`), pool
    /// configuration failures (building the pool from options), and genuinely
    /// unclassifiable I/O.
    /// Not allowed: anything mappable to a specific variant (DB →
    /// `Database` — including pool checkout timeouts, HTTP → `Http`, I/O →
    /// `Io`, …), and anything carrying client-facing text (this variant
    /// always maps to a redacted 500 — raw text stays in the log).
    #[error("internal error: {0}")]
    Internal(anyhow::Error),
}

/// Result alias used throughout the application.
pub type Result<T> = std::result::Result<T, Error>;

/// Map our errors to axum HTTP responses.
impl axum::response::IntoResponse for Error {
    fn into_response(self) -> axum::response::Response {
        // The one and only operator log for this error: `status_and_message`
        // is pure, so the same error surfaced twice is not logged twice.
        self.log();
        let (status, message) = self.status_and_message();
        let body = serde_json::json!({ "error": message });
        (status, axum::Json(body)).into_response()
    }
}

impl Error {
    /// Operator log for a surfaced HTTP error, emitted exactly once at the
    /// [`IntoResponse`] boundary. Level/field mapping per variant:
    /// `Torrent` to warn (`kind` + upstream `msg`, SEC-L2); `Http`,
    /// `Upstream`, `Zim`, `Config`, `Io`, `Json`, `Embedding`, `Mcp`,
    /// `Internal` to error (full `{self:?}`); `Database` to debug (full
    /// `{e:?}` — the sqlx `Debug` impl carries the SQLSTATE, so no
    /// fault-site logging is required); the client-error variants (their
    /// text goes to the response) log nothing.
    fn log(&self) {
        match self {
            Error::Torrent { kind, msg } => {
                // SEC-L2: raw upstream text (qBittorrent API bodies, HTTP failure
                // strings) is logged for the operator but never returned to clients.
                tracing::warn!("torrent error ({kind:?}): {msg}");
            }
            Error::Database(e) => {
                // DEBUG, not error: surfaced DB errors are mostly expected
                // (23505 duplicates, pool timeout under load) and the client
                // already saw a redacted message; the full sqlx error (with
                // SQLSTATE in the Debug output) is for operators digging in.
                tracing::debug!("database error surfaced to client: {e:?}");
            }
            Error::NotFound(_)
            | Error::Unauthorized(_)
            | Error::Forbidden(_)
            | Error::InvalidInput(_)
            | Error::Conflict(_) => {}
            _ => tracing::error!("internal error: {self:?}"),
        }
    }
}

/// Map a Postgres SQLSTATE to an HTTP status (ARCH m2). Pure so it can be
/// unit-tested without constructing a `sqlx::Error` (whose `DatabaseError`
/// builder is fiddly). SQLSTATEs arrive as strings (`"23505"`) via
/// `sqlx::Error::as_database_error().code()`.
///
/// - 23505 unique_violation / 23503 foreign_key_violation → 409
/// - 23502 not_null_violation / 23514 check_violation → 400
/// - anything else (a genuine DB fault) → 503
pub(crate) fn sqlstate_status(code: Option<&str>) -> u16 {
    match code {
        Some("23505" | "23503") => 409,
        Some("23502" | "23514") => 400,
        _ => 503,
    }
}

/// Client-safe message for the non-23505 SQLSTATEs handled by
/// [`sqlstate_status`] (the 23505 message is derived from the constraint name
/// and is handled at the call site).
pub(crate) fn sqlstate_message(code: Option<&str>) -> &'static str {
    match code {
        Some("23502") => "missing required value",
        Some("23503") => "referenced row does not exist",
        Some("23514") => "value violates a constraint",
        // BUG-14: an unknown SQLSTATE is a database fault, not a down pool
        // (the down-pool case is `PoolTimedOut` → "database unavailable").
        _ => "database error",
    }
}

/// Explicit registry of every unique constraint / unique index defined in
/// `migrations/*.sql`, mapping the full constraint name to the human field
/// label a 409 `"duplicate value for '…'"` message should name. Postgres
/// reports the constraint name on 23505; auto-generated unique-constraint
/// names use the `<table>_<column(s)>_key` convention, while pkeys and the
/// hand-named partial uniques keep their declared names.
///
/// `pub` (not `pub(crate)`) because the integration suite is a separate
/// crate and pins this registry bidirectionally against the live database
/// (`tests/integration/constraints.rs`): every registry name must exist in
/// the DB, and every unique constraint/index in the DB must be registered.
/// That machine check is what keeps the hand-maintained list from drifting
/// — stale entries (dropped tables) and unregistered constraints both fail
/// the test.
///
/// Add an entry here when a migration introduces a new unique constraint or
/// index — without one, `duplicate_field` falls back to prefix-stripping and
/// the client sees a raw constraint fragment instead of a field name.
pub const CONSTRAINT_FIELDS: &[(&str, &str)] = &[
    // zims (001)
    ("zims_pkey", "id"),
    ("zims_name_key", "name"),
    // articles (001)
    ("articles_pkey", "id"),
    ("articles_zim_id_path_key", "zim_id_path"),
    // collections (001)
    ("collections_pkey", "id"),
    ("collections_name_key", "name"),
    // qid_index (001) — composite pkey on (zim_id, path)
    ("qid_index_pkey", "zim_id_path"),
    // settings (001)
    ("settings_pkey", "key"),
    // downloads (001, 003, 011)
    ("downloads_pkey", "id"),
    ("idx_downloads_active_url", "url"),
    ("uq_downloads_active_name", "name"),
    // audit_log (020)
    ("audit_log_pkey", "id"),
];

/// Table prefixes a 23505 constraint may carry, in first-match order.
/// Fallback only — the [`CONSTRAINT_FIELDS`] registry is the primary mapping;
/// this keeps NEW, unregistered constraint names from degrading to raw text.
const TABLE_PREFIXES: &[&str] = &["zims_", "collections_", "articles_"];

/// Field name for a 23505 message from a Postgres constraint name (BUG-14):
/// exact lookup in [`CONSTRAINT_FIELDS`] first (so every migrated constraint
/// names its field, partial uniques included), then a fallback that strips
/// `_key` and a known table prefix so unknown NEW constraints degrade
/// gracefully — `collections_name_key` → "name", `widgets_name_key` →
/// "widgets_name".
pub(crate) fn duplicate_field(constraint: &str) -> String {
    if let Some((_, field)) = CONSTRAINT_FIELDS
        .iter()
        .find(|(name, _)| *name == constraint)
    {
        return (*field).into();
    }
    let s = constraint.strip_suffix("_key").unwrap_or(constraint);
    let f = TABLE_PREFIXES
        .iter()
        .find_map(|p| s.strip_prefix(p))
        .unwrap_or(s);
    if f.is_empty() {
        "value".into()
    } else {
        f.into()
    }
}

impl Error {
    /// HTTP status + client-safe message for this error.
    ///
    /// Pure (no side effects): operator logging lives in [`Self::log`],
    /// called once at the `IntoResponse` boundary. Internal errors (database,
    /// upstream HTTP, pool, anything else) never leak their raw text to the
    /// client — that goes to the log instead, so constraint names, SQL state
    /// and driver internals stay server-side.
    fn status_and_message(&self) -> (axum::http::StatusCode, String) {
        use axum::http::StatusCode;

        match self {
            Error::NotFound(msg) => (StatusCode::NOT_FOUND, msg.clone()),
            Error::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, msg.clone()),
            Error::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.clone()),
            Error::InvalidInput(msg) => (StatusCode::BAD_REQUEST, msg.clone()),
            Error::Conflict(msg) => (StatusCode::CONFLICT, msg.clone()),
            // Database errors: a pool checkout timeout is a down pool (503,
            // "database unavailable"); otherwise a server-returned SQLSTATE
            // maps to an honest client status (ARCH m2), and connection-level
            // failures (IO/TLS/protocol) are a 503 closed connection.
            // 23505 keeps its constraint-derived field message (no raw DB text).
            Error::Database(e) => sqlx_error_status_message(e),
            // Decision 2026-08-27 (B6.9): keep 502 — upstream qBittorrent /
            // download failures dominate; client-data validation via torrent
            // is the rare case, so 502 is the more honest status.
            Error::Torrent { .. } => (
                StatusCode::BAD_GATEWAY,
                "upstream torrent service failed".into(),
            ),
            _ => {
                let (status, msg) = match self {
                    // `Http` and `Upstream` are both upstream failures (an
                    // HTTP fault vs. a DNS-resolution fault that happened
                    // before any HTTP) — same 502 semantics (F8).
                    Error::Http(_) | Error::Upstream(_) => {
                        (StatusCode::BAD_GATEWAY, "upstream request failed")
                    }
                    _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal server error"),
                };
                (status, msg.into())
            }
        }
    }
}

/// HTTP status + client-safe message for a raw sqlx error. A pool checkout
/// timeout is a down pool (503, "database unavailable"); a server-returned
/// SQLSTATE maps to an honest client status (ARCH m2) with 23505 keeping its
/// constraint-derived field message (no raw DB text); connection-level
/// failures (IO/TLS/protocol) are a 503 closed connection.
fn sqlx_error_status_message(e: &sqlx::Error) -> (axum::http::StatusCode, String) {
    use axum::http::StatusCode;

    if matches!(e, sqlx::Error::PoolTimedOut) {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "database unavailable".into(),
        )
    } else if let Some(db) = e.as_database_error() {
        // This sqlx build's `DatabaseError::code()` yields `Option<Cow<str>>`
        // that does not outlive the call — own it before the `&str` comparisons.
        let code: Option<String> = db.code().map(|c| c.into_owned());
        if code.as_deref() == Some("23505") {
            let field = db
                .constraint()
                .map(duplicate_field)
                .unwrap_or_else(|| "value".into());
            (
                StatusCode::CONFLICT,
                format!("duplicate value for '{field}'"),
            )
        } else {
            (
                StatusCode::from_u16(sqlstate_status(code.as_deref()))
                    .unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                sqlstate_message(code.as_deref()).to_string(),
            )
        }
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "database connection closed".into(),
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn internal_errors_do_not_leak_text() {
        // Pool checkout timeout (sqlx has no separate pool error type — a
        // timed-out acquire is a `sqlx::Error::PoolTimedOut`):
        let pool = Error::Database(sqlx::Error::PoolTimedOut);
        let (status, msg) = pool.status_and_message();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(msg, "database unavailable");
        assert!(!msg.contains("postgres://"));
        assert!(!msg.contains("://"));

        let internal = Error::Internal(anyhow::anyhow!("boom: secret-detail"));
        let (status, msg) = internal.status_and_message();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(msg, "internal server error");
        assert!(!msg.contains("secret-detail"));

        let io = Error::Io(std::io::Error::other("disk: /dev/sda1 is on fire"));
        let (status, msg) = io.status_and_message();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!msg.contains("sda1"));
    }

    #[test]
    fn torrent_error_maps_to_502_generic_and_does_not_leak() {
        let err = Error::Torrent {
            kind: TorrentKind::Other,
            msg: "add_torrent failed: HTTP 500 boom".into(),
        };
        let (status, msg) = err.status_and_message();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(msg, "upstream torrent service failed");
        assert!(!msg.contains("boom"));
    }

    #[tokio::test]
    async fn http_error_maps_to_502() {
        // loopback RST is instant — no real network involved
        let err = reqwest::Client::new()
            .get("http://127.0.0.1:1/x")
            .send()
            .await
            .expect_err("connection refused on closed loopback port");
        let (status, msg) = Error::Http(err).status_and_message();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(msg, "upstream request failed");
    }

    #[test]
    fn upstream_dns_error_maps_to_502_not_500() {
        // F8: a DNS-resolution failure at the netguard boundary is an
        // upstream fault (502 "upstream request failed"), not a local
        // internal error (500 "internal server error"). The client-safe
        // message is fixed, so the hostname/detail can't leak either way.
        let err = Error::Upstream(
            "DNS resolution failed for 'feed.example': Name or service not known".into(),
        );
        let (status, msg) = err.status_and_message();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(msg, "upstream request failed");
        assert!(!msg.contains("feed.example"));
    }

    #[test]
    fn client_errors_keep_their_message() {
        assert_eq!(
            Error::NotFound("ZIM 'x' not found".into()).status_and_message(),
            (StatusCode::NOT_FOUND, "ZIM 'x' not found".into()),
        );
        assert_eq!(
            Error::Forbidden("security-sensitive key".into()).status_and_message(),
            (StatusCode::FORBIDDEN, "security-sensitive key".into()),
        );
        assert_eq!(
            Error::Unauthorized("admin credential required".into()).status_and_message(),
            (StatusCode::UNAUTHORIZED, "admin credential required".into()),
        );
        assert_eq!(
            Error::InvalidInput("bad".into()).status_and_message().0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            Error::Conflict("dup".into()).status_and_message().0,
            StatusCode::CONFLICT
        );
    }

    #[test]
    fn sqlstate_status_matrix() {
        // 409 conflicts.
        assert_eq!(sqlstate_status(Some("23505")), 409);
        assert_eq!(sqlstate_status(Some("23503")), 409);
        // 400 client-data violations.
        assert_eq!(sqlstate_status(Some("23502")), 400);
        assert_eq!(sqlstate_status(Some("23514")), 400);
        // No code / unknown code → server-side DB fault.
        assert_eq!(sqlstate_status(None), 503);
        assert_eq!(sqlstate_status(Some("42601")), 503);
    }

    #[test]
    fn sqlstate_message_matrix() {
        assert_eq!(sqlstate_message(Some("23502")), "missing required value");
        assert_eq!(
            sqlstate_message(Some("23503")),
            "referenced row does not exist"
        );
        assert_eq!(
            sqlstate_message(Some("23514")),
            "value violates a constraint"
        );
        assert_eq!(sqlstate_message(None), "database error");
        assert_eq!(sqlstate_message(Some("42601")), "database error");
    }

    #[test]
    fn duplicate_field_matrix() {
        // Every registry entry maps to its human field label.
        for (name, field) in CONSTRAINT_FIELDS {
            assert_eq!(duplicate_field(name), *field);
        }
        // Fallback path for names that are NOT registry entries (old
        // strip-`_key`-then-prefix behavior, unchanged for unknown names).
        assert_eq!(duplicate_field("collections_name"), "name");
        assert_eq!(duplicate_field("widgets_name_key"), "widgets_name");
        assert_eq!(duplicate_field("_key"), "value");
    }

    #[test]
    fn pool_timeout_never_leaks_url() {
        let pool = Error::Database(sqlx::Error::PoolTimedOut);
        let (status, msg) = pool.status_and_message();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(msg, "database unavailable");
        assert!(!msg.contains("postgres://"));
        assert!(!msg.contains("://"));
    }
}
