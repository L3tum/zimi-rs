//! External-connection test endpoints: the Settings page's "Load models",
//! "Test", and "Test feed" buttons.
//!
//! Each handler probes the *effective* configuration — a field supplied in
//! the request body overrides the stored setting (so an operator can test
//! unsaved edits); blank/absent body fields fall back to the stored value.
//! Connection/protocol failures answer **200 `{ "ok": false, "error": … }`**
//! — a failed probe is the expected outcome of a test, not an API error, and
//! the specific reason (HTTP status, dimension mismatch, auth failure) is
//! exactly what the UI must show; the crate's redacting `Error` mapping
//! would genericize it. Only malformed input (no endpoint to test) is a
//! 4xx. Full details also go to the server log.
//!
//! Security: these are mutating verbs (POST), so password mode gates them
//! behind the admin token. In open mode everything is writable anyway —
//! the real boundary is `netguard`: every request here goes through the
//! same SSRF-guarded clients the production paths use (embedding: private
//! ranges blocked, loopback admitted for local Ollama, redirects
//! re-validated; qBittorrent: `torrent.allow_private_networks` respected;
//! OPDS: guarded inside `fetch_catalog`). Secrets are write-only as always:
//! a test body may *carry* a key, no response ever echoes one, and URLs in
//! error strings pass through `redact_url`.

use std::time::{Duration, Instant};

use axum::extract::State;
use axum::response::Json;
use serde::{Deserialize, Serialize};

use crate::embed::{EmbedClient, EmbedConfig};
use crate::error::{Error, Result};
use crate::netguard;
use crate::redact_url;
use crate::serve::openapi::ErrorResponse;
use crate::settings::{
    EMBED_DEFAULT_DIMENSION, EMBED_DEFAULT_MODEL, KEY_TORRENT_ALLOW_PRIVATE_NETWORKS,
    KEY_TORRENT_OPDS_URL, KEY_TORRENT_PASSWORD, KEY_TORRENT_URL, KEY_TORRENT_USERNAME,
};
use crate::AppState;

/// A probe result: `ok` plus either the probe's payload fields or, on
/// failure, the reason (`error`).
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct ProbeResponse {
    /// Whether the connection (and model, where applicable) worked.
    pub ok: bool,
    /// What was tested (the effective endpoint/URL used).
    pub target: String,
    /// Model ids from `GET {endpoint}/models` (embedding models probe only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<String>>,
    /// Dimension of the vector the embedding endpoint actually returned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dimension: Option<i64>,
    /// The configured `embedding.dimension` the test compares against.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_dimension: Option<i64>,
    /// qBittorrent version string (torrent probe only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Entry count of the parsed OPDS feed (OPDS probe only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entries: Option<i64>,
    /// Whole-probe latency in milliseconds (0 on input-rejection paths).
    pub latency_ms: u64,
    /// Failure reason, present when `ok` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A failed probe → `ProbeResponse` with the reason (also logged).
fn probe_fail(target: &str, started: Instant, reason: String) -> Json<ProbeResponse> {
    tracing::warn!("connection test failed for {target}: {reason}");
    Json(ProbeResponse {
        ok: false,
        target: target.to_string(),
        models: None,
        dimension: None,
        expected_dimension: None,
        version: None,
        entries: None,
        latency_ms: started.elapsed().as_millis() as u64,
        error: Some(reason),
    })
}

/// Probe wall-clock cap. The configured `embedding.timeout_secs` (default
/// 60 s) is sized for real batch embedding; a UI test button must not sit
/// on a dead endpoint for a minute.
const PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// Cap on models returned by a models probe (defensive against a rogue
/// endpoint; honest catalogs are dozens of entries).
const MAX_MODELS: usize = 200;

/// Body for the embedding probes. All fields optional: present + non-empty
/// overrides the stored setting, absent/blank uses what is stored (so the
/// stored API key can be tested without the browser ever resending it).
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct EmbedProbeBody {
    /// Base URL of the OpenAI-compatible endpoint (e.g. `http://ollama:11434/v1`).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// API key override (never echoed back; omitted → stored key).
    #[serde(default)]
    pub api_key: Option<String>,
    /// Model override (omitted → stored `embedding.model`).
    #[serde(default)]
    pub model: Option<String>,
}

/// Body for the qBittorrent probe (same override semantics).
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct QbitProbeBody {
    /// Web API base URL (omitted/blank → stored `torrent.url`).
    #[serde(default)]
    pub url: Option<String>,
    /// Username override.
    #[serde(default)]
    pub username: Option<String>,
    /// Password override (never echoed back; omitted → stored password).
    #[serde(default)]
    pub password: Option<String>,
}

/// Body for the OPDS feed probe.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct OpdsProbeBody {
    /// Feed URL (omitted/blank → stored `torrent.opds_url`).
    #[serde(default)]
    pub url: Option<String>,
}

/// Non-empty-cow, or the stored setting, or empty.
fn effective(override_val: Option<&String>, stored: Option<String>) -> String {
    override_val
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or(stored)
        .unwrap_or_default()
}

/// The embedding config to probe: stored config, with body overrides
/// applied. `Err` (a 400, not a probe result) when there is no endpoint at
/// all — there is nothing to point a probe at.
fn effective_embed_config(
    state: &AppState,
    body: &EmbedProbeBody,
) -> std::result::Result<EmbedConfig, Error> {
    let stored = EmbedConfig::from_settings(&state.settings);
    let endpoint = effective(
        body.endpoint.as_ref(),
        stored.as_ref().map(|c| c.endpoint.clone()),
    );
    if endpoint.is_empty() {
        return Err(Error::InvalidInput(
            "no embedding endpoint — fill the Endpoint field or set embedding.endpoint".into(),
        ));
    }
    let mut cfg = stored.unwrap_or_else(|| EmbedConfig {
        endpoint: String::new(),
        api_key: String::new(),
        model: EMBED_DEFAULT_MODEL.into(),
        dimension: EMBED_DEFAULT_DIMENSION,
        batch_size: 1,
        max_concurrency: 1,
        timeout_secs: 60,
    });
    cfg.endpoint = endpoint;
    if let Some(k) = body
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.api_key = k.to_string();
    }
    if let Some(m) = body
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.model = m.to_string();
    }
    // Probe-shaped client: one text, no pipeline concurrency, short timeout.
    cfg.batch_size = cfg.batch_size.max(1);
    cfg.max_concurrency = 1;
    cfg.timeout_secs = cfg.timeout_secs.min(PROBE_TIMEOUT.as_secs()).max(1);
    Ok(cfg)
}

/// Normalize a `/models` response: OpenAI-compatible `{data:[{id}]}`,
/// Ollama-native `{models:[{name}]}`, or a bare `["id"]` array. Tolerant by
/// design — the whole point of the button is that hand-typed endpoint
/// shapes vary; an unparseable body is reported as one.
fn parse_model_ids(body: &serde_json::Value) -> Vec<String> {
    let mut out = Vec::new();
    let mut push = |v: &serde_json::Value| {
        for k in ["id", "name", "model"] {
            if let Some(s) = v.get(k).and_then(|x| x.as_str()) {
                if !out.iter().any(|e: &String| e == s) {
                    out.push(s.to_string());
                }
                return;
            }
        }
        if let Some(s) = v.as_str() {
            out.push(s.to_string());
        }
    };
    if let Some(arr) = body.get("data").and_then(|d| d.as_array()) {
        arr.iter().for_each(&mut push);
    } else if let Some(arr) = body.get("models").and_then(|d| d.as_array()) {
        arr.iter().for_each(&mut push);
    } else if let Some(arr) = body.as_array() {
        arr.iter().for_each(&mut push);
    }
    out.truncate(MAX_MODELS);
    out
}

/// `POST /settings/embedding/models`: list the models the embedding
/// endpoint serves (`GET {endpoint}/models`). Body fields override stored
/// settings (see [`EmbedProbeBody`]).
#[utoipa::path(
    post,
    path = "/settings/embedding/models",
    request_body = EmbedProbeBody,
    responses(
        (status = 200, description = "Probe result (ok=false carries the failure reason)", body = ProbeResponse),
        (status = 400, description = "No endpoint to test", body = ErrorResponse)
    )
)]
pub async fn embedding_models(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<EmbedProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let cfg = effective_embed_config(&state, &body)?;
    let target = redact_url(&cfg.endpoint);
    // Same guard + DNS-pin posture as the production embed client.
    let pin = netguard::resolve_download_host(&cfg.endpoint, false, true).await?;
    let client = netguard::build_guarded_client(&cfg.endpoint, false, true, pin)?
        .timeout(PROBE_TIMEOUT)
        .build()
        .map_err(|e| Error::Embedding(format!("failed to build HTTP client: {e}")))?;
    let url = format!("{}/models", cfg.endpoint.trim_end_matches('/'));
    let mut req = client.get(&url);
    if !cfg.api_key.is_empty() {
        req = req.bearer_auth(&cfg.api_key);
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => return Ok(probe_fail(&target, started, redact_url(&e.to_string()))),
    };
    let status = resp.status();
    if !status.is_success() {
        return Ok(probe_fail(
            &target,
            started,
            format!("GET /models returned HTTP {}", status.as_u16()),
        ));
    }
    let body = match resp.json::<serde_json::Value>().await {
        Ok(b) => b,
        Err(e) => {
            return Ok(probe_fail(
                &target,
                started,
                format!("models response was not JSON: {e}"),
            ))
        }
    };
    let models = parse_model_ids(&body);
    Ok(Json(ProbeResponse {
        ok: true,
        target,
        models: Some(models),
        dimension: None,
        expected_dimension: None,
        version: None,
        entries: None,
        latency_ms: started.elapsed().as_millis() as u64,
        error: None,
    }))
}

/// `POST /settings/embedding/test`: embed a probe string against the
/// effective endpoint+model and verify the returned vector's dimension
/// matches the configured `embedding.dimension`.
#[utoipa::path(
    post,
    path = "/settings/embedding/test",
    request_body = EmbedProbeBody,
    responses(
        (status = 200, description = "Probe result (ok=false carries the failure reason)", body = ProbeResponse),
        (status = 400, description = "No endpoint to test", body = ErrorResponse)
    )
)]
pub async fn embedding_test(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<EmbedProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let cfg = effective_embed_config(&state, &body)?;
    let target = redact_url(&format!("{} (model {})", cfg.endpoint, cfg.model));
    let expected_dimension = cfg.dimension as i64;
    let pin = netguard::resolve_download_host(&cfg.endpoint, false, true).await?;
    let client = match EmbedClient::new(cfg.clone(), pin) {
        Ok(c) => c,
        Err(e) => return Ok(probe_fail(&target, started, e.to_string())),
    };
    match client.embed(&["ping".to_string()]).await {
        Ok(vectors) => {
            let dimension = vectors.first().map(|v| v.len() as i64).unwrap_or(0);
            Ok(Json(ProbeResponse {
                ok: true,
                target,
                models: None,
                dimension: Some(dimension),
                expected_dimension: Some(expected_dimension),
                version: None,
                entries: None,
                latency_ms: started.elapsed().as_millis() as u64,
                error: None,
            }))
        }
        // EmbedClient validates the returned dimension against the config,
        // so a wrong-dimension model lands here with a specific message.
        Err(e) => Ok(probe_fail(&target, started, e.to_string())),
    }
}

/// `POST /settings/torrent/test`: log in to qBittorrent with the effective
/// settings and read back its version (the same connect+auth path
/// `connect_qbit` uses, so auth failures here mean auth failures there).
#[utoipa::path(
    post,
    path = "/settings/torrent/test",
    request_body = QbitProbeBody,
    responses(
        (status = 200, description = "Probe result (ok=false carries the failure reason)", body = ProbeResponse),
        (status = 400, description = "No URL to test", body = ErrorResponse)
    )
)]
pub async fn torrent_test(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<QbitProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let url = effective(
        body.url.as_ref(),
        state.settings.get_typed::<String>(KEY_TORRENT_URL),
    );
    if url.is_empty() {
        return Err(Error::InvalidInput(
            "no qBittorrent URL — fill the URL field or set torrent.url".into(),
        ));
    }
    let target = redact_url(&url);
    let username = effective(
        body.username.as_ref(),
        state.settings.get_typed::<String>(KEY_TORRENT_USERNAME),
    );
    let password = effective(
        body.password.as_ref(),
        state.settings.get_typed::<String>(KEY_TORRENT_PASSWORD),
    );
    let allow_private = state
        .settings
        .get_typed(KEY_TORRENT_ALLOW_PRIVATE_NETWORKS)
        .unwrap_or(false);
    // connect_qbit fail-softs to None with the reason in the warn log; the
    // probe surfaces the operator-facing summary.
    let client =
        match crate::torrent::connect_qbit(&url, &username, &password, allow_private).await {
            Some(c) => c,
            None => return Ok(probe_fail(
                &target,
                started,
                "connect/login failed — check the URL and credentials (reason in the server log)"
                    .into(),
            )),
        };
    match client.version().await {
        Ok(version) => Ok(Json(ProbeResponse {
            ok: true,
            target,
            models: None,
            dimension: None,
            expected_dimension: None,
            version: Some(version),
            entries: None,
            latency_ms: started.elapsed().as_millis() as u64,
            error: None,
        })),
        Err(e) => Ok(probe_fail(&target, started, redact_url(&e.to_string()))),
    }
}

/// `POST /settings/opds/test`: fetch + parse the effective OPDS feed URL
/// (same guarded `fetch_catalog` the catalog browser uses) and report the
/// entry count.
#[utoipa::path(
    post,
    path = "/settings/opds/test",
    request_body = OpdsProbeBody,
    responses(
        (status = 200, description = "Probe result (ok=false carries the failure reason)", body = ProbeResponse),
        (status = 400, description = "No feed URL to test", body = ErrorResponse)
    )
)]
pub async fn opds_test(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<OpdsProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let url = effective(
        body.url.as_ref(),
        state.settings.get_typed::<String>(KEY_TORRENT_OPDS_URL),
    );
    if url.is_empty() {
        return Err(Error::InvalidInput(
            "no OPDS URL — fill the OPDS feed URL field or set torrent.opds_url".into(),
        ));
    }
    let target = redact_url(&url);
    match crate::torrent::opds::fetch_catalog(&state.settings, &url).await {
        Ok(entries) => Ok(Json(ProbeResponse {
            ok: true,
            target,
            models: None,
            dimension: None,
            expected_dimension: None,
            version: None,
            entries: Some(entries.len() as i64),
            latency_ms: started.elapsed().as_millis() as u64,
            error: None,
        })),
        Err(e) => Ok(probe_fail(&target, started, redact_url(&e.to_string()))),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn effective_prefers_override_then_stored() {
        assert_eq!(
            effective(Some(&"http://a".to_string()), Some("http://b".into())),
            "http://a"
        );
        assert_eq!(
            effective(Some(&"  ".to_string()), Some("http://b".into())),
            "http://b"
        );
        assert_eq!(effective(None, Some("http://b".into())), "http://b");
        assert_eq!(effective(None, None), "");
    }

    #[test]
    fn parse_models_handles_all_wire_shapes() {
        let openai: serde_json::Value =
            serde_json::from_str(r#"{"data":[{"id":"a"},{"id":"b"}]}"#).unwrap();
        assert_eq!(parse_model_ids(&openai), vec!["a", "b"]);
        let ollama: serde_json::Value =
            serde_json::from_str(r#"{"models":[{"name":"llama3-embed"}]}"#).unwrap();
        assert_eq!(parse_model_ids(&ollama), vec!["llama3-embed"]);
        let bare: serde_json::Value = serde_json::from_str(r#"["x","y"]"#).unwrap();
        assert_eq!(parse_model_ids(&bare), vec!["x", "y"]);
        let junk: serde_json::Value = serde_json::json!({ "not": "a model list" });
        assert!(parse_model_ids(&junk).is_empty());
        // Dedupe: a shape carrying both keys per entry lists it once.
        let dupe: serde_json::Value =
            serde_json::from_str(r#"{"data":[{"id":"a","name":"a"}]}"#).unwrap();
        assert_eq!(parse_model_ids(&dupe), vec!["a"]);
    }

    #[test]
    fn probe_fail_shape() {
        let Json(p) = probe_fail("http://x", Instant::now(), "boom".into());
        assert!(!p.ok);
        assert_eq!(p.error.as_deref(), Some("boom"));
        assert!(p.models.is_none());
    }
}
