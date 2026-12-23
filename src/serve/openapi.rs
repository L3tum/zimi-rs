//! OpenAPI 3.1 document, generated at compile time by utoipa from the
//! `#[utoipa::path]` attributes on the axum handlers in `serve/handlers/`.
//!
//! Served at `GET /openapi.json`.

use axum::response::Response;
use utoipa::OpenApi;

use crate::search::SearchResult;
use crate::zim::ZimMeta;

/// Standard error body returned by every failing endpoint.
#[derive(utoipa::ToSchema)]
pub struct ErrorResponse {
    /// Human-readable, client-safe error message.
    pub error: String,
}

/// Adds the shared-password bearer scheme used by mutating endpoints.
///
/// Auth is only enforced at runtime when `access.mode == "password"`, but the
/// scheme is documented unconditionally so clients know what to send.
struct AddSecuritySchemes;

impl utoipa::Modify for AddSecuritySchemes {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};

        openapi
            .components
            .get_or_insert_with(utoipa::openapi::Components::default)
            .add_security_scheme(
                "bearer_auth",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .description(Some(
                            "Only active when access.mode=password. Send `Authorization: Bearer \
                            <password>` on mutating requests (POST/PUT/DELETE). On read-only \
                            requests (GET/HEAD/OPTIONS) `?access_token=<password>` is also \
                            accepted; it is ignored on mutating requests (query-string tokens \
                            leak via logs and Referer headers — prefer Bearer).",
                        ))
                        .build(),
                ),
            );
    }
}

#[derive(utoipa::OpenApi)]
#[openapi(
    info(
        title = "zimservice API",
        version = crate::version::version(),
        description = "Cross-ZIM search and serve platform: full-text, fuzzy and semantic \
                       search over ZIM archives, with download management and content serving."
    ),
    paths(
        crate::serve::handlers::health,
        crate::serve::handlers::diagnostic,
        crate::serve::handlers::list_zims,
        crate::serve::handlers::search,
        crate::serve::handlers::suggest,
        crate::serve::handlers::read_article,
        crate::serve::handlers::raw_content,
        crate::serve::handlers::get_chunks,
        crate::serve::handlers::get_snippet,
        crate::serve::handlers::random_article,
        crate::serve::handlers::interlanguage,
        crate::serve::handlers::get_settings,
        crate::serve::handlers::put_settings,
        crate::serve::handlers::get_zim_settings,
        crate::serve::handlers::put_zim_settings,
        crate::serve::handlers::list_downloads,
        crate::serve::handlers::add_download,
        crate::serve::handlers::cancel_download,
        crate::serve::handlers::catalog_list,
        crate::serve::handlers::catalog_match,
        crate::serve::handlers::start_indexing,
        crate::serve::handlers::list_collections,
        crate::serve::handlers::create_collection,
        crate::serve::handlers::update_collection,
        crate::serve::handlers::delete_collection,
        crate::serve::db_stats::get_db_stats,
        crate::serve::handlers::audit::get_audit,
        crate::serve::handlers::embedding_models,
        crate::serve::handlers::embedding_test,
        crate::serve::handlers::torrent_test,
        crate::serve::handlers::opds_test,
    ),
    components(schemas(
        ErrorResponse,
        ZimMeta,
        SearchResult,
        crate::serve::handlers::Collection,
        crate::serve::handlers::ListCollectionsResponse,
        crate::serve::handlers::CreateCollectionBody,
        crate::serve::handlers::UpdateCollectionBody,
        crate::serve::handlers::AddDownloadBody,
        crate::serve::handlers::DiagnosticResponse,
        crate::serve::handlers::PoolHealth,
        crate::serve::handlers::VectorIndexDiagnostic,
        crate::serve::handlers::ContentIntegrityDiagnostic,
        crate::serve::handlers::ZimIntegrityRow,
        crate::serve::handlers::CheckoutWait,
        crate::embed::VectorIndexState,
        crate::serve::handlers::HealthResponse,
        crate::serve::handlers::IndexHealth,
        crate::serve::handlers::ListZimsResponse,
        crate::serve::handlers::SearchResponse,
        crate::serve::handlers::SuggestResponse,
        crate::content::ReadResponse,
        crate::content::TextChunk,
        crate::content::ChunksResponse,
        crate::serve::handlers::SnippetResponse,
        crate::serve::handlers::RandomArticleResponse,
        crate::serve::handlers::InterlanguageLink,
        crate::serve::handlers::InterlanguageResponse,
        crate::serve::handlers::Download,
        crate::serve::handlers::ListDownloadsResponse,
        crate::serve::handlers::DownloadQueuedResponse,
        crate::serve::handlers::CatalogResponse,
        crate::serve::handlers::CatalogEntryResponse,
        crate::serve::handlers::CatalogMatchResponse,
        crate::serve::handlers::IndexRequest,
        crate::serve::handlers::IndexStartedResponse,
        crate::serve::handlers::SettingsUpdateResponse,
        crate::serve::handlers::PutZimSettingsResponse,
        crate::serve::handlers::OkResponse,
        crate::serve::handlers::OkIdResponse,
        crate::serve::handlers::CreatedIdResponse,
        crate::db::audit_log::AuditPage,
        crate::db::audit_log::AuditEntry,
        crate::serve::db_stats::DbStatsResponse,
        crate::db::stats::ArticleStats,
        crate::serve::db_stats::ZimStatusCounts,
        crate::serve::handlers::ProbeResponse,
        crate::serve::handlers::EmbedProbeBody,
        crate::serve::handlers::QbitProbeBody,
        crate::serve::handlers::OpdsProbeBody,
    )),
    modifiers(&AddSecuritySchemes),
)]
/// utoipa `OpenApi` root: the compile-time-generated OpenAPI 3.1 spec
/// (served at `GET /openapi.json`).
pub struct ApiDoc;

/// `GET /openapi.json` — the generated spec.
///
/// The spec is built once and cached: it is static for the life of the
/// process (the utoipa macro expands at compile time), so rebuilding it on
/// every request was pure waste (PERF-L2). The JSON body is pre-serialized
/// once too (`SPEC_JSON`); each request returns a cheap byte-clone of it
/// instead of deep-cloning and re-serializing the whole spec.
// LINT-3 (2026-09 sweep): checked invariants — static utoipa spec and axum response builder cannot
// fail.
#[allow(clippy::expect_used)]
pub async fn openapi_json() -> Response {
    static SPEC: std::sync::LazyLock<utoipa::openapi::OpenApi> =
        std::sync::LazyLock::new(ApiDoc::openapi);
    static SPEC_JSON: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        serde_json::to_string(&*SPEC).expect("OpenApi spec serializes to JSON")
    });
    Response::builder()
        .status(200)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(SPEC_JSON.clone()))
        .expect("static response builder never fails")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn openapi_paths_match_route_table() {
        // Two-sided pinning, side 1 (ARCH-4): the utoipa `paths(...)` macro
        // must stay in sync with the axum route table in
        // `serve::build_router`. The
        // routes intentionally absent from `paths(...)` are the web-UI
        // pages (/, /search.html, /settings.html, /catalog.html), the
        // static-asset routes (/style.css + the page scripts), and
        // `/openapi.json` itself.
        // Mechanical twin (both sides derived from code): scripts/check-openapi-drift.sh.
        use std::collections::BTreeSet;
        let doc = ApiDoc::openapi();
        let actual: BTreeSet<String> = doc.paths.paths.keys().cloned().collect();
        let expected: BTreeSet<String> = [
            "/health",
            "/diagnostic",
            "/list",
            "/search",
            "/suggest",
            "/random",
            "/interlanguage",
            "/read",
            "/w/{zim}/{path}",
            "/chunks",
            "/snippet",
            "/settings",
            "/settings/zim/{name}",
            "/downloads",
            "/downloads/{id}",
            "/collections",
            "/collections/{id}",
            "/catalog",
            "/catalog/match",
            "/index",
            "/db-stats",
            "/audit",
            "/settings/embedding/models",
            "/settings/embedding/test",
            "/settings/torrent/test",
            "/settings/opds/test",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        assert_eq!(
            actual, expected,
            "OpenAPI path set drifted from the route table"
        );
    }

    #[test]
    fn spec_builds_and_contains_key_paths() {
        let doc = ApiDoc::openapi();
        for path in [
            "/health",
            "/diagnostic",
            "/list",
            "/search",
            "/read",
            "/chunks",
            "/settings",
            "/collections",
            "/collections/{id}",
            "/downloads",
        ] {
            assert!(doc.paths.paths.contains_key(path), "missing path {path}");
        }
        // Security scheme registered by the modifier.
        let components = doc.components.as_ref().expect("components present");
        assert!(components.security_schemes.contains_key("bearer_auth"));
        // Architecture M1: the /diagnostic `pool` snapshot is a registered
        // nested schema (a dangling reference would serialize but never resolve).
        assert!(
            components.schemas.contains_key("PoolHealth"),
            "the /diagnostic pool snapshot must be a registered schema"
        );
        // Architecture M1 (vector index + checkout wait): the nested
        // /diagnostic schemas — including the re-exported embed enum that
        // `VectorIndexDiagnostic.index` references — must all resolve.
        for schema in [
            "VectorIndexDiagnostic",
            "CheckoutWait",
            "VectorIndexState",
            "ContentIntegrityDiagnostic",
            "ZimIntegrityRow",
        ] {
            assert!(
                components.schemas.contains_key(schema),
                "the /diagnostic {schema} schema must be registered"
            );
        }
        // The schema's enum values must match the serde runtime names
        // (`#[serde(rename_all = "snake_case")]` on `VectorIndexState`) —
        // a drift would document one wire format and emit another.
        let doc2 = serde_json::to_value(ApiDoc::openapi()).expect("spec serializes");
        let state_schema = &doc2["components"]["schemas"]["VectorIndexState"]["enum"];
        assert_eq!(
            state_schema,
            &serde_json::json!(["absent", "present", "present_invalid"]),
            "schema enum drifted from the serde wire format"
        );
        // And the serde runtime actually emits those names.
        assert_eq!(
            serde_json::to_value(crate::embed::VectorIndexState::PresentInvalid)
                .expect("enum serializes"),
            serde_json::json!("present_invalid")
        );
        // The spec must serialize to valid JSON.
        let json = serde_json::to_value(&doc).expect("spec serializes");
        assert_eq!(json["openapi"], "3.1.0");
        assert_eq!(json["info"]["title"], "zimservice API");
    }

    #[test]
    fn spec_lists_search_params_and_modes() {
        let json = serde_json::to_value(ApiDoc::openapi()).expect("spec serializes");
        let params = json["paths"]["/search"]["get"]["parameters"]
            .as_array()
            .expect("search has parameters");
        let names: Vec<&str> = params.iter().filter_map(|p| p["name"].as_str()).collect();
        for expected in [
            "q",
            "query",
            "zim",
            "language",
            "mode",
            "highlight",
            "limit",
            "offset",
        ] {
            assert!(names.contains(&expected), "missing param {expected}");
        }
        // Mutating endpoints carry the bearer security requirement.
        let mut_req = &json["paths"]["/collections"]["post"]["security"][0]["bearer_auth"];
        assert!(mut_req.is_array());
        // The connection probes too: they are POSTs that can put a stored
        // credential on the wire, so the published spec must not describe
        // them as anonymous (2026-01 review, Security H1/H3).
        for path in [
            "/settings/embedding/test",
            "/settings/embedding/models",
            "/settings/torrent/test",
            "/settings/opds/test",
        ] {
            assert!(
                json["paths"][path]["post"]["security"][0]["bearer_auth"].is_array(),
                "{path} must document the bearer requirement"
            );
        }
    }

    /// Cross-surface pin, HTTP side (the MCP side is
    /// `mcp::mcp_tool_schema_matches_http_handler_constants`): the OpenAPI
    /// `GET /read` `max_length` description must advertise the same default
    /// the handler is bounded by — `content::DEFAULT_READ_MAX_LENGTH` (the
    /// description literal in `handlers::content::read_article` is a
    /// hardcoded `8000`; this pin is what keeps it tracking the constant).
    /// Both surfaces are pinned against the shared leaf constant from their
    /// own layer because the boundary lint forbids `src/mcp` →
    /// `crate::serve` references, test code included (2026-10 review fix).
    #[test]
    fn read_max_length_param_advertises_shared_default() {
        let json = serde_json::to_value(ApiDoc::openapi()).expect("spec serializes");
        let params = json["paths"]["/read"]["get"]["parameters"]
            .as_array()
            .expect("read has parameters");
        let desc = params
            .iter()
            .find(|p| p["name"] == "max_length")
            .and_then(|p| p["description"].as_str())
            .expect("HTTP /read max_length parameter present");
        assert!(
            desc.contains(&format!(
                "default {}",
                crate::content::DEFAULT_READ_MAX_LENGTH
            )),
            "HTTP /read max_length description drifted: {desc}"
        );
    }

    /// Mirrors `examples/dump_spec.rs` (the `cargo run --example dump_spec >
    /// openapi.json` path) so that exact code path is exercised in the suite,
    /// not only compile-checked: build the doc, pretty-serialize it, and
    /// confirm the output is valid, non-empty JSON (Tests Minor #9).
    #[test]
    fn dump_spec_example_path_serializes_to_valid_json() {
        let doc = ApiDoc::openapi();
        let pretty = serde_json::to_string_pretty(&doc).expect("OpenAPI doc serializes");
        assert!(
            !pretty.trim().is_empty(),
            "spec must not serialize to an empty string"
        );
        // Re-parse to prove the pretty output is well-formed JSON (what a
        // `> openapi.json` redirect would persist).
        let reparsed: serde_json::Value =
            serde_json::from_str(&pretty).expect("pretty output is valid JSON");
        assert_eq!(reparsed["openapi"], "3.1.0");
    }
}
