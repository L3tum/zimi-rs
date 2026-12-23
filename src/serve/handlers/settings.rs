//! Settings and collections handlers: global settings (with auth-aware
//! redaction of topology values), per-ZIM settings, and user-defined
//! ZIM collections.
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::Json;
use serde::Deserialize;
use std::collections::HashMap;

use crate::serve::openapi::ErrorResponse;
use crate::AppState;

use super::{CreatedIdResponse, OkResponse};

// ─── Settings: response DTOs (OpenAPI schemas) ───────────────────────────────

/// `PUT /settings` response: the applied count and any per-key errors.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct SettingsUpdateResponse {
    /// Number of settings updated. Invariant: equals the applied count since
    /// `update()` returns `Err` on commit failure.
    pub updated: usize,
    /// Per-key errors (empty array when none).
    pub errors: serde_json::Value,
    /// Updated settings grouped by category.
    pub settings: serde_json::Value,
}

/// `PUT /settings/zim/{name}` response.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct PutZimSettingsResponse {
    /// Always true.
    pub ok: bool,
    /// ZIM name.
    pub name: String,
}

// ─── Collections: response/request DTOs (OpenAPI schemas) ────────────────────

/// A user-defined collection of ZIMs, serialized with ZIM names (not ids).
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct ListCollectionsResponse {
    /// All collections.
    pub collections: Vec<Collection>,
}

/// One user-defined collection (member ZIM ids resolved to names).
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct Collection {
    /// Collection id.
    pub id: i32,
    /// URL-safe unique slug.
    pub name: String,
    /// Human-readable display name.
    pub label: String,
    /// Names of the member ZIM archives.
    pub zim_names: Vec<String>,
    /// Whether the collection is marked as a favorite.
    pub is_favorite: bool,
    /// RFC3339 creation timestamp.
    pub created_at: String,
    /// RFC3339 last-update timestamp.
    pub updated_at: String,
}

/// `POST /collections` request body.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct CreateCollectionBody {
    /// URL-safe unique slug (e.g. `science-en`).
    pub name: String,
    /// Human-readable display name.
    pub label: String,
    /// Names of the member ZIM archives.
    #[serde(default)]
    pub zim_names: Vec<String>,
    #[serde(default)]
    /// Mark as a favorite (default `false`).
    pub is_favorite: bool,
}

/// `PUT /collections/{id}` request body; omitted fields keep their current values.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct UpdateCollectionBody {
    /// New slug; omitted to keep the current one.
    pub name: Option<String>,
    /// New display name; omitted to keep the current one.
    pub label: Option<String>,
    /// Replace the member set; omitted to keep the current one.
    pub zim_names: Option<Vec<String>>,
    /// Replace the favorite flag; omitted to keep the current one.
    pub is_favorite: Option<bool>,
}

// ─── Settings ─────────────────────────────────────────────────────────────────

/// `GET /settings` — all settings grouped by category; topology values are
/// redacted for unauthenticated callers (S6).
#[utoipa::path(
    get,
    path = "/settings",
    responses(
        (status = 200, description = "All settings grouped by category", body = serde_json::Value),
        (status = 500, description = "Internal error", body = ErrorResponse)
    )
)]
pub async fn get_settings(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    raw_query: axum::extract::RawQuery,
) -> Json<serde_json::Value> {
    // S6: redact topology for unauthenticated callers. `settings_authed`
    // returns false in open mode (mode != "password"), so EVERY open-mode
    // caller is treated as unauthenticated → topology redacted (BUG-10).
    // The old `if mode == "open" { true }` override forced open mode to skip
    // redaction, leaking torrent.url / embedding.endpoint / torrent.username.
    let authorization = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let authenticated = crate::serve::middleware::settings_authed(
        &state,
        "GET",
        authorization,
        raw_query.0.as_deref(),
    )
    .await;
    Json(state.settings.all_grouped_for(authenticated))
}

/// `PUT /settings` — bulk-update settings by key; unauthenticated writes to
/// security-sensitive keys are rejected with 403 before any DB round-trip.
#[utoipa::path(
    put,
    path = "/settings",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Update result", body = SettingsUpdateResponse),
        (status = 400, description = "Invalid input", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn put_settings(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    headers: axum::http::HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<SettingsUpdateResponse>, crate::error::Error> {
    let obj = body
        .as_object()
        .ok_or_else(|| crate::error::Error::InvalidInput("expected a JSON object".into()))?;
    let updates: HashMap<String, serde_json::Value> =
        obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    // Real auth for the write path: unlike get_settings (public read by
    // design), an open-mode caller is **unauthenticated** here, so writes to
    // security-sensitive keys are rejected rather than redacted. The auth
    // middleware is the authoritative gate for this route; this re-check
    // exists for direct-call robustness and the 403 fast-path below, and
    // shares the settings token cache (M3) so it costs at most one 100k-iter
    // hash per 60s per token.
    let authorization = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let authenticated =
        crate::serve::middleware::settings_authed(&state, "PUT", authorization, None).await;
    // 403 fast path: unauthenticated writes to security-sensitive keys are
    // rejected up front (before any DB round-trip — a DB error would surface
    // as 503, masking the auth decision). SettingsCache::update keeps its own
    // per-key check as a backstop for other callers.
    if !authenticated {
        let rejected: Vec<&String> = updates
            .keys()
            .filter(|k| crate::settings::is_security_sensitive(k.as_str()))
            .collect();
        if !rejected.is_empty() {
            let names = rejected
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(crate::error::Error::Forbidden(format!(
                "{names}: security-sensitive — requires authentication"
            )));
        }
    }
    let errors = state.settings.update(&updates, authenticated).await?;
    // Invariant: SettingsCache::update pushes exactly one error per rejected
    // key (and continues), so updates.len() - errors.len() is the exact
    // applied count.
    let count = updates.len().saturating_sub(errors.len());
    // Audit: the requested key NAMES only (never their values — settings
    // values are secret material; OWASP: no secrets in logs). Key names are
    // already-validated config identifiers, so they are safe to record.
    let mut changed_keys: Vec<&str> = updates.keys().map(String::as_str).collect();
    changed_keys.sort_unstable();
    // Honest outcome: this used to record `ok` even when every key was
    // rejected, so an operator filtering the Activity trail on `error` never
    // saw a rejected write attempt (the unauthenticated attempt on a
    // security-sensitive key is the one they most want to see).
    let status = if errors.is_empty() {
        "ok"
    } else if count == 0 {
        "error"
    } else {
        "partial"
    };
    crate::audit::request(
        &state,
        &meta,
        "settings",
        "settings.updated",
        // Requested keys — `detail.applied`/`rejected` say how many landed
        // (`update` pushes exactly one error per rejected key).
        Some(changed_keys.join(", ")),
        status,
        Some(serde_json::json!({
            "applied": count,
            "rejected": updates.len().saturating_sub(count),
            "authenticated": authenticated,
            // Reasons (key names + why), same strings the response returns.
            // Capped and sanitized: a 200-key request must not turn one audit
            // row into a payload.
            "rejected_reasons": errors
                .iter()
                .take(5)
                .map(|e| crate::audit::sanitize(e))
                .collect::<Vec<_>>(),
        })),
    );
    Ok(Json(SettingsUpdateResponse {
        updated: count,
        errors: errors.into(),
        settings: state.settings.all_grouped_for(authenticated),
    }))
}

/// `GET /settings/zim/{name}` — per-ZIM settings (404 if the ZIM is unknown).
#[utoipa::path(
    get,
    path = "/settings/zim/{name}",
    params(
        ("name" = String, Path, description = "ZIM name")
    ),
    responses(
        (status = 200, description = "Per-ZIM settings", body = serde_json::Value),
        (status = 404, description = "ZIM not found", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    )
)]
pub async fn get_zim_settings(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<serde_json::Value>, crate::error::Error> {
    match state.settings.get_zim_settings(&name).await? {
        Some(settings) => Ok(Json(settings)),
        None => Err(crate::error::Error::NotFound(format!(
            "ZIM '{name}' not found"
        ))),
    }
}

/// `PUT /settings/zim/{name}` — update per-ZIM settings (404 if the ZIM is unknown).
#[utoipa::path(
    put,
    path = "/settings/zim/{name}",
    params(
        ("name" = String, Path, description = "ZIM name")
    ),
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Updated", body = PutZimSettingsResponse),
        (status = 400, description = "Invalid input", body = ErrorResponse),
        (status = 404, description = "ZIM not found", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn put_zim_settings(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    AxumPath(name): AxumPath<String>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<PutZimSettingsResponse>, crate::error::Error> {
    // A non-object body (array/scalar/null) is not a settings update —
    // `update_zim_settings` would skip validation and return a fake
    // `ok:true` no-op, so 400 it up front (same style as `put_settings`).
    if body.as_object().is_none() {
        return Err(crate::error::Error::InvalidInput(
            "expected a JSON object".into(),
        ));
    }
    state.settings.update_zim_settings(&name, &body).await?;
    // H1 (2026-12 themed review): the update above wrote the `zims` row
    // only — converge the in-memory library for this name so `GET /list`
    // (memory-backed) shows the new `category` / `embed_enabled`
    // immediately instead of at the next file-change resync or restart.
    // `refresh_from_db` copies every DB-stored column for known entries —
    // including the two UI-written fields, because the DB row IS the UI's
    // last write — so one call covers both possible fields. Best-effort
    // shape (same as `catalog_match`'s post-update refresh): the DB write
    // is durable; a failed refresh degrades to the next resync / restart.
    if let Err(e) = state
        .zims
        .refresh_from_db(&state.db, std::slice::from_ref(&name))
        .await
    {
        tracing::warn!("PUT /settings/zim/{name}: in-memory refresh failed: {e}");
    }
    // Field names only (category / embed_enabled), never values.
    let fields: Vec<&String> = body
        .as_object()
        .map(|o| o.keys().collect())
        .unwrap_or_default();
    crate::audit::request(
        &state,
        &meta,
        "zim",
        "zim.settings-updated",
        Some(name.clone()),
        "ok",
        Some(serde_json::json!({ "fields": fields })),
    );
    Ok(Json(PutZimSettingsResponse { ok: true, name }))
}

// ─── Collections ────────────────────────────────────────────────────────────

/// Map ZIM names to their DB ids, validating that every name exists.
fn zim_names_to_ids(state: &AppState, names: &[String]) -> crate::error::Result<Vec<i32>> {
    let id_names = state.zims.list_id_names();
    let by_name: HashMap<&str, i32> = id_names
        .iter()
        .filter_map(|(id, name)| id.map(|id| (name.as_str(), id)))
        .collect();
    names
        .iter()
        .map(|n| {
            by_name
                .get(n.as_str())
                .copied()
                .ok_or_else(|| crate::error::Error::InvalidInput(format!("ZIM '{n}' not found")))
        })
        .collect()
}

/// Build the ZIM id → name map once per request (the ZIM list is read a
/// single time instead of once per collection row; the slim
/// `list_id_names` variant keeps it from cloning full rows).
fn zim_id_to_name_map(state: &AppState) -> HashMap<i32, String> {
    state
        .zims
        .list_id_names()
        .into_iter()
        .filter_map(|(id, name)| id.map(|id| (id, name)))
        .collect()
}

/// Shape a `collections` row into a `Collection` DTO (resolving ids → names).
/// `id_to_name` is built once by the caller (see `zim_id_to_name_map`).
fn collection_from_row(
    id_to_name: &HashMap<i32, String>,
    r: &crate::db::collections::CollectionRow,
) -> Collection {
    Collection {
        id: r.id,
        name: r.name.clone(),
        label: r.label.clone(),
        zim_names: r
            .zim_ids
            .iter()
            .filter_map(|id| id_to_name.get(id).cloned())
            .collect(),
        is_favorite: r.is_favorite,
        created_at: r.created_at.to_rfc3339(),
        updated_at: r.updated_at.to_rfc3339(),
    }
}

/// `GET /collections` — user collections with ZIM ids resolved to names.
#[utoipa::path(
    get,
    path = "/collections",
    responses(
        (status = 200, description = "User collections with resolved ZIM \
        names", body = ListCollectionsResponse),
        (status = 500, description = "Internal error", body = ErrorResponse)
    )
)]
pub async fn list_collections(
    State(state): State<AppState>,
) -> Result<Json<ListCollectionsResponse>, crate::error::Error> {
    let rows = crate::db::collections::list_collections(&state.db).await?;
    // Build the id → name map once, not once per row.
    let id_to_name = zim_id_to_name_map(&state);
    let collections: Vec<Collection> = rows
        .iter()
        .map(|r| collection_from_row(&id_to_name, r))
        .collect();
    Ok(Json(ListCollectionsResponse { collections }))
}

/// `POST /collections` — create a collection (409 if the slug already exists).
#[utoipa::path(
    post,
    path = "/collections",
    request_body = CreateCollectionBody,
    responses(
        (status = 201, description = "Collection created", body = CreatedIdResponse),
        (status = 400, description = "Unknown ZIM name", body = ErrorResponse),
        (status = 409, description = "Collection name already exists", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn create_collection(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    Json(body): Json<CreateCollectionBody>,
) -> Result<(StatusCode, Json<CreatedIdResponse>), crate::error::Error> {
    let name = body.name.trim().to_string();
    if name.is_empty() || body.label.trim().is_empty() {
        return Err(crate::error::Error::InvalidInput(
            "name and label are required".into(),
        ));
    }
    let zim_ids = zim_names_to_ids(&state, &body.zim_names)?;

    // BUG-9: a duplicate `name` hits the UNIQUE constraint — surfaced as
    // `InsertOutcome::Duplicate` and mapped to a domain-specific 409 instead
    // of the generic constraint-derived message.
    match crate::db::collections::insert_collection(
        &state.db,
        &name,
        &body.label,
        &zim_ids,
        body.is_favorite,
    )
    .await?
    {
        crate::db::collections::InsertOutcome::Inserted(id) => {
            crate::audit::request(
                &state,
                &meta,
                "collection",
                "collection.created",
                Some(name.clone()),
                "ok",
                Some(serde_json::json!({ "id": id, "members": zim_ids.len() })),
            );
            Ok((StatusCode::CREATED, Json(CreatedIdResponse { id })))
        }
        crate::db::collections::InsertOutcome::Duplicate => Err(crate::error::Error::Conflict(
            format!("collection '{name}' already exists"),
        )),
    }
}

/// `PUT /collections/{id}` — partial update of a collection (404 if it does not exist).
#[utoipa::path(
    put,
    path = "/collections/{id}",
    params(
        ("id" = i32, Path, description = "Collection id")
    ),
    request_body = UpdateCollectionBody,
    responses(
        (status = 200, description = "Collection updated", body = OkResponse),
        (status = 400, description = "Unknown ZIM name", body = ErrorResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse),
        (status = 409, description = "Name already in use", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn update_collection(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    AxumPath(id): AxumPath<i32>,
    Json(body): Json<UpdateCollectionBody>,
) -> Result<Json<OkResponse>, crate::error::Error> {
    let name = match body.name.as_deref().map(str::trim) {
        Some(n) if !n.is_empty() => Some(n.to_string()),
        Some(_) => {
            return Err(crate::error::Error::InvalidInput(
                "name cannot be empty".into(),
            ))
        }
        None => None,
    };
    // BUG-16a: mirror create's rejection — an empty (whitespace-only) label is
    // invalid; check pre-DB so the bad input 400s without touching the pool.
    if body.label.as_deref().is_some_and(|l| l.trim().is_empty()) {
        return Err(crate::error::Error::InvalidInput(
            "label cannot be empty".into(),
        ));
    }
    let zim_ids = match body.zim_names.as_deref() {
        Some(names) => Some(zim_names_to_ids(&state, names)?),
        None => None,
    };
    let has_changes =
        name.is_some() || body.label.is_some() || zim_ids.is_some() || body.is_favorite.is_some();
    if !has_changes {
        return Err(crate::error::Error::InvalidInput(
            "nothing to update".into(),
        ));
    }

    let fields = crate::db::collections::UpdateFields {
        name,
        label: body.label.clone(),
        zim_ids,
        is_favorite: body.is_favorite,
    };
    match crate::db::collections::update_collection(&state.db, id, &fields).await? {
        crate::db::collections::UpdateOutcome::Updated => {
            crate::audit::request(
                &state,
                &meta,
                "collection",
                "collection.updated",
                Some(id.to_string()),
                "ok",
                None,
            );
            Ok(Json(OkResponse { ok: true }))
        }
        crate::db::collections::UpdateOutcome::NotFound => Err(crate::error::Error::NotFound(
            format!("collection {id} not found"),
        )),
    }
}

/// `DELETE /collections/{id}` — delete a collection (404 if it does not exist).
#[utoipa::path(
    delete,
    path = "/collections/{id}",
    params(
        ("id" = i32, Path, description = "Collection id")
    ),
    responses(
        (status = 200, description = "Collection deleted", body = OkResponse),
        (status = 404, description = "Collection not found", body = ErrorResponse)
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn delete_collection(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    AxumPath(id): AxumPath<i32>,
) -> Result<Json<OkResponse>, crate::error::Error> {
    match crate::db::collections::delete_collection(&state.db, id).await? {
        crate::db::collections::DeleteOutcome::Deleted => {
            crate::audit::request(
                &state,
                &meta,
                "collection",
                "collection.deleted",
                Some(id.to_string()),
                "ok",
                None,
            );
            Ok(Json(OkResponse { ok: true }))
        }
        crate::db::collections::DeleteOutcome::NotFound => Err(crate::error::Error::NotFound(
            format!("collection {id} not found"),
        )),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::db::collections::CollectionRow;

    /// A row with fixed passthrough fields so each test pins one aspect.
    fn row(zim_ids: Vec<i32>) -> CollectionRow {
        CollectionRow {
            id: 7,
            name: "science".into(),
            label: "Science".into(),
            zim_ids,
            is_favorite: true,
            created_at: chrono::DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
            updated_at: chrono::DateTime::parse_from_rfc3339("2024-06-07T08:09:10Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
        }
    }

    #[test]
    fn collection_from_row_resolves_ids_in_row_order_and_passes_fields_through() {
        let map: HashMap<i32, String> = [(10, "a".into()), (20, "b".into()), (30, "c".into())]
            .into_iter()
            .collect();
        // Ids are resolved in the row's `zim_ids` order, not sorted by id.
        let c = collection_from_row(&map, &row(vec![30, 10, 20]));
        assert_eq!(
            c.zim_names,
            vec!["c".to_string(), "a".to_string(), "b".to_string()]
        );
        assert_eq!(c.id, 7);
        assert_eq!(c.name, "science");
        assert_eq!(c.label, "Science");
        assert!(c.is_favorite);
        // RFC3339 rendering of the Utc timestamps (zero sub-seconds → no
        // fractional part).
        assert_eq!(c.created_at, "2024-01-02T03:04:05+00:00");
        assert_eq!(c.updated_at, "2024-06-07T08:09:10+00:00");
    }

    #[test]
    fn collection_from_row_drops_unknown_ids_silently() {
        // Documented behavior: ids missing from the map are dropped (no error,
        // no placeholder) — a collection row can outlive deleted ZIMs.
        let map: HashMap<i32, String> = [(10, "a".into())].into_iter().collect();
        let c = collection_from_row(&map, &row(vec![10, 99, 20]));
        assert_eq!(c.zim_names, vec!["a".to_string()]);
    }

    #[test]
    fn collection_from_row_empty_zim_ids_gives_empty_names() {
        let map: HashMap<i32, String> = [(10, "a".into())].into_iter().collect();
        let c = collection_from_row(&map, &row(Vec::new()));
        assert!(c.zim_names.is_empty());
    }

    #[test]
    fn zim_id_to_name_map_is_empty_when_registry_is_empty() {
        // `test_state_with_settings` builds the in-memory state with a
        // non-existent ZIM dir, so `state.zims.list()` is empty → empty map.
        let state = crate::testing::test_state_with_settings(crate::settings::default_settings());
        assert!(zim_id_to_name_map(&state).is_empty());
        // The populated case is not testable without a live DB: `ZimMeta.id`
        // is only assigned by `persist_to_db` (src/zim/mod.rs) after a
        // successful upsert, so a DB-less `scan()` leaves every ZIM with
        // `id: None`, which `zim_id_to_name_map` filters out.
    }

    /// The `CorsLayer` is built only at startup (`build_router` reads
    /// `general.cors_origins` once), yet PUT /settings accepts the key in its
    /// body — a stored write would be the silent lie it is famous for. The
    /// guard against that is NOT a warn in this handler: the def carries
    /// `config_only: true` and `SettingsCache::update` rejects such keys
    /// before any DB write, so no value ever changes at runtime. This test
    /// pins that end-to-end through the handler; if the def is ever flipped
    /// to runtime-writable, this test breaks FIRST and the author must wire
    /// restart semantics (or a warn) deliberately rather than shipping a
    /// silently inert setting.
    #[tokio::test]
    async fn put_settings_rejects_general_cors_origins_and_keeps_stored_value() {
        use crate::settings::KEY_GENERAL_CORS_ORIGINS;
        // Default access mode is `open` → `settings_authed` returns false
        // without touching the (dead) pool; `general.cors_origins` is not
        // security-sensitive, so it passes the 403 fast path and reaches
        // `update`, where the `config_only` rejection happens. Rejections
        // never touch the DB (`to_update` stays empty), so the dead pool is
        // never dialed.
        let state = crate::testing::test_state_with_settings(crate::settings::default_settings());
        let stored_before = state.settings.get(KEY_GENERAL_CORS_ORIGINS);
        let body = serde_json::json!({ KEY_GENERAL_CORS_ORIGINS: "https://evil.example" });
        let resp = put_settings(
            State(state.clone()),
            crate::audit::AuditMeta::synthetic("unit-test"),
            axum::http::HeaderMap::new(),
            Json(body),
        )
        .await
        .expect("rejection is reported in-body (errors array), not as an HTTP error");
        assert_eq!(
            resp.0.updated, 0,
            "cors_origins must never count as applied"
        );
        let errors: Vec<String> =
            serde_json::from_value(resp.0.errors.clone()).expect("errors is a JSON array");
        assert_eq!(errors.len(), 1, "one rejection: {errors:?}");
        assert!(
            errors[0].starts_with("general.cors_origins:")
                && errors[0].contains("environment at startup"),
            "expected the config_only rejection message, got {errors:?}"
        );
        // The stored value is untouched: the running CORS layer and the
        // stored value cannot desync, because the write never happened.
        assert_eq!(state.settings.get(KEY_GENERAL_CORS_ORIGINS), stored_before);
    }
}
