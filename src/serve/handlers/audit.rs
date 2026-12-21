//! `GET /audit` — the Activity tab's event page.
//!
//! Presentation only: the operator-read gate plus a pass-through to
//! [`crate::db::audit_log::query`]. The SQL lives in `src/db/`, the event
//! shape and write path in [`crate::audit`] (boundary lints P2/P4 — this
//! file must never contain a SQL literal or a `db::raw` call).
//!
//! Status vocabulary recorded by the write path (the `status` filter's
//! domain; documented here because this is where UI authors look):
//! `started` | `ok` | `error` | `cancelled`, plus `denied` and
//! `denied-lockout` on the access path.

use axum::extract::{Query, State};
use axum::Json;

use crate::db::audit_log::{AuditPage, AuditQuery};
use crate::error::Result;
use crate::serve::middleware::AuthContext;
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/audit",
    params(
        ("limit" = Option<i64>, Query, description = "Rows to return (default 50, max 500)"),
        ("offset" = Option<i64>, Query, description = "Skip N newest rows (paging mode)"),
        ("category" = Option<String>, Query, description = "Filter: system|task|zim|download|catalog|settings|collection|access"),
        ("status" = Option<String>, Query, description = "Filter: started|ok|error|cancelled"),
        ("q" = Option<String>, Query, description = "Substring match on action/target/actor"),
        ("min_id" = Option<i64>, Query, description = "Follow mode: rows with id greater, ascending"),
    ),
    responses(
        (status = 200, description = "Audit event page", body = AuditPage),
        (status = 401, description = "Password mode, no valid admin token", body = crate::serve::openapi::ErrorResponse),
        (status = 503, description = "Database unreachable", body = crate::serve::openapi::ErrorResponse)
    )
)]
/// Read the audit trail.
///
/// Gated by [`AuthContext::require_operator_read`]: the admin credential in
/// password mode, open in open mode (where the caller can already mutate
/// everything — see that method for the reasoning). OWASP: access controls
/// apply to event-log data.
pub async fn get_audit(
    State(state): State<AppState>,
    auth: AuthContext,
    Query(q): Query<AuditQuery>,
) -> Result<Json<AuditPage>> {
    auth.require_operator_read()?;
    Ok(Json(
        crate::db::audit_log::query(state.db_read_or_primary(), &q).await?,
    ))
}
