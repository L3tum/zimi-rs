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
//! # Credentials and destinations (SEC H1, 2026-01 review)
//!
//! "Body overrides stored" is right for a *destination* and dangerous for a
//! *secret*: a probe that took a caller-chosen URL and silently attached the
//! stored credential was a forwarding primitive for exactly the secrets the
//! redaction invariant keeps out of every response (`settings/defs.rs`: a
//! secret never leaves over HTTP — even to admins). So a destination override
//! that is not the stored origin (`same_destination`) may bring its own
//! credential but never takes the stored one; the probe is refused with an
//! explanatory `ok:false` instead of firing off an unauthenticated (or
//! attacker-credentialed) request. Same rule for the embedding key and the
//! qBittorrent login, and the qBittorrent side now resolves its stored half
//! through `torrent::effective_qbit_inputs` — the exact precedence startup
//! and the poller use, so a probe can no longer pass while the runtime is
//! broken (H1's other half: env-supplied credentials used to be invisible
//! here).
//!
//! # Auth, SSRF, audit
//!
//! These are mutating verbs (POST), so password mode gates them behind the
//! admin token. In open mode everything is writable anyway — the real
//! boundary is `netguard`: every request here goes through the same
//! SSRF-guarded clients the production paths use (embedding: private ranges
//! blocked, loopback admitted for local Ollama, redirects re-validated;
//! qBittorrent: `torrent.allow_private_networks` respected; OPDS: guarded
//! inside `fetch_catalog`). Secrets are write-only as always: a test body may
//! *carry* a key, no response ever echoes one, and URLs in error strings pass
//! through `redact_url`. Every probe — sent or refused, passed or failed —
//! writes one `audit_log` row via `audit_probe`, with the destination
//! reduced to its origin by `probe_target` (`CredentialSource` records
//! whether a stored secret went out; its value never does).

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
    KEY_TORRENT_OPDS_URL,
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

/// A failed probe → `ProbeResponse` with the reason (also logged). The
/// handler wraps it in `Json` at the boundary.
fn probe_fail(target: &str, started: Instant, reason: String) -> ProbeResponse {
    tracing::warn!("connection test failed for {target}: {reason}");
    ProbeResponse {
        ok: false,
        target: target.to_string(),
        models: None,
        dimension: None,
        expected_dimension: None,
        version: None,
        entries: None,
        latency_ms: started.elapsed().as_millis() as u64,
        error: Some(reason),
    }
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

/// Whether `candidate` is the destination the service is actually configured
/// for — the only place a **stored** credential may be sent (SEC H1, 2026-01
/// review).
///
/// `stored` is the configured endpoint/URL; `None`/blank means nothing is
/// configured, so *any* body destination is a new one. Comparison is by
/// **origin** (scheme + host + port): a trailing slash, a different path, or
/// a query string is not a different destination — a credential already
/// travels to that host on every normal request. An unparseable value only
/// ever matches itself verbatim, and opaque (`scheme:rest`) URLs have no
/// origin to compare, so they fall back to that same fail-closed string
/// equality.
fn same_destination(candidate: &str, stored: Option<&str>) -> bool {
    let Some(stored) = stored.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let candidate = candidate.trim();
    match (url::Url::parse(candidate), url::Url::parse(stored)) {
        // `is_tuple` is true only for scheme+host+port origins, so an opaque
        // (`scheme:rest`) URL never matches another by a shared opaque digest.
        (Ok(a), Ok(b)) if a.origin().is_tuple() && b.origin().is_tuple() => {
            a.origin() == b.origin()
        }
        _ => candidate == stored,
    }
}

/// What to record as an audit row's `target`: origin only (scheme + host +
/// port) when parseable — path, query, and any userinfo in the URL never
/// reach `audit_log`.
fn probe_target(url: &str) -> String {
    match url::Url::parse(url.trim()) {
        Ok(u) if u.origin().is_tuple() => u.origin().ascii_serialization(),
        _ => redact_url(url.trim()),
    }
}

/// Where the credential a probe actually sent came from (audit `detail`).
/// `"withheld"` is the security-relevant case: the request pointed at a
/// different destination and the stored secret stayed home.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CredentialSource {
    /// Supplied in this request body — the caller demonstrably has it.
    Body,
    /// Stored (settings table, or env folded into it) and sent to the stored
    /// destination.
    Stored,
    /// Stored, but NOT sent: the destination override did not match the
    /// stored one.
    Withheld,
    /// Nothing to send.
    None,
}

impl CredentialSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Body => "body",
            Self::Stored => "stored",
            Self::Withheld => "withheld",
            Self::None => "none",
        }
    }
}

/// Refusal reason shared by the four probes (worded for the UI toast).
const CRED_DESTINATION_MISMATCH: &str = "stored credential withheld: this request \
    tests a destination other than the configured one, so the stored secret was not \
    sent — type the credential into the form to test a different host";

/// One `audit_log` row for a completed connection probe.
///
/// A probe is the only place the service puts a **stored** credential on the
/// wire to a destination a request body chose, and until the 2026-01 review's
/// H3 fix it was the only handler category that wrote no audit row at all:
/// `audit_log` is the only operator-visible record of what the Settings UI
/// did (in open mode there is no auth layer to inspect). Recorded on both
/// outcomes and on refusals: `status` is `ok`/`error` and the detail carries
/// the non-secret facts (destination origin, latency, and where the
/// credential came from). The actor comes from the handler's `AuditMeta`:
/// `admin` in password mode, `anonymous` in open mode.
fn audit_probe(
    state: &AppState,
    meta: &crate::serve::middleware::AuditMeta,
    action: &'static str,
    target: &str,
    latency_ms: u64,
    ok: bool,
    detail: serde_json::Value,
) {
    crate::audit::request(
        state,
        meta,
        "settings",
        action,
        Some(target.to_string()),
        if ok { "ok" } else { "error" },
        Some(serde_json::json!({
            "target": target,
            "latency_ms": latency_ms,
            "ok": ok,
            "detail": detail,
        })),
    );
}

/// The embedding config to probe: stored config, with body overrides
/// applied, plus what the probe may do with the stored API key.
/// `Err` (a 400, not a probe result) when there is no endpoint at
/// all — there is nothing to point a probe at.
///
/// SEC H1 (2026-01 review): a body `endpoint` that is **not** the stored one
/// must bring its own key. Without that rule the probe was a
/// stored-secret-to-attacker-host forwarding primitive for anyone holding the
/// admin credential (and for any local process in open mode), which is what
/// the redaction invariant exists to prevent (`settings/defs.rs`: a secret
/// "never leaves over HTTP — even to admins"). The refusal is returned as an
/// ordinary failed probe (`ok:false` + this reason) rather than a confusing
/// upstream 401.
struct EmbedProbeDecision {
    /// Config to probe with (credential already resolved per the rule above).
    cfg: EmbedConfig,
    /// Where the key that goes out came from.
    credential: CredentialSource,
    /// `Some(reason)` → do not send the probe at all.
    refusal: Option<&'static str>,
}

/// The qBittorrent inputs to probe, same rule as [`EmbedProbeDecision`] for
/// the stored login.
struct QbitProbeDecision {
    /// Effective Web API base URL to probe.
    url: String,
    /// Login to probe with (possibly empty).
    username: String,
    /// Password to probe with (never logged nor echoed).
    password: String,
    /// `torrent.allow_private_networks`, resolved once for both the connect
    /// and the audit row.
    allow_private: bool,
    /// Where the login that goes out came from.
    credential: CredentialSource,
    /// `Some(reason)` → do not send the probe at all.
    refusal: Option<&'static str>,
}

/// Resolve the qBittorrent probe inputs (SEC H1).
///
/// The *stored* half is `effective_qbit_inputs(env, table)` — exactly what
/// startup and the poller authenticate with, so a passing probe now means the
/// runtime works (the 2026-01 review H1 split, where the probe read the
/// settings table while the runtime read env, is gone by construction).
///
/// A body `url` that is not the stored destination may bring its own login
/// but never takes the stored one with it. `credential` records what actually
/// happened for the audit row.
fn qbit_probe_decision(state: &AppState, body: &QbitProbeBody) -> QbitProbeDecision {
    use crate::torrent::{effective_qbit_inputs, QbitTable};
    let settings = &state.settings;
    let (stored_url, stored_user, stored_pass) =
        effective_qbit_inputs(&state.qbit_env, &QbitTable::from_settings(settings))
            .unwrap_or_default();
    let url_override = body.url.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let user_override = body
        .username
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let pass_override = body
        .password
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let url = effective(body.url.as_ref(), Some(stored_url.clone()));
    let crosses = url_override.is_some() && !same_destination(&url, Some(&stored_url));
    let has_stored_cred = !stored_user.is_empty() || !stored_pass.is_empty();
    let refusal = if crosses && pass_override.is_none() && has_stored_cred {
        Some(CRED_DESTINATION_MISMATCH)
    } else {
        None
    };
    let (username, password, credential) = if crosses {
        // Body-only credentials; the stored login stays home.
        (
            user_override.unwrap_or_default().to_string(),
            pass_override.unwrap_or_default().to_string(),
            match (pass_override, has_stored_cred) {
                (Some(_), _) => CredentialSource::Body,
                (None, true) => CredentialSource::Withheld,
                (None, false) => CredentialSource::None,
            },
        )
    } else {
        (
            user_override.unwrap_or(stored_user.as_str()).to_string(),
            pass_override.unwrap_or(stored_pass.as_str()).to_string(),
            match pass_override {
                Some(_) => CredentialSource::Body,
                None if !stored_pass.is_empty() => CredentialSource::Stored,
                None => CredentialSource::None,
            },
        )
    };
    QbitProbeDecision {
        url,
        username,
        password,
        allow_private: settings
            .get_typed::<bool>(KEY_TORRENT_ALLOW_PRIVATE_NETWORKS)
            .unwrap_or(false),
        credential,
        refusal,
    }
}

/// The embedding config to probe: stored config, with body overrides applied
/// and the SEC H1 credential-destination rule applied.
/// `Err` (a 400, not a probe result) when there is no endpoint at
/// all — there is nothing to point a probe at.
fn effective_embed_config(
    state: &AppState,
    body: &EmbedProbeBody,
) -> std::result::Result<EmbedProbeDecision, Error> {
    let stored = EmbedConfig::from_settings(&state.settings);
    let stored_endpoint = stored.as_ref().map(|c| c.endpoint.clone());
    let stored_key = stored
        .as_ref()
        .map(|c| c.api_key.clone())
        .filter(|k| !k.trim().is_empty());
    let endpoint_override = body
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let endpoint = effective(body.endpoint.as_ref(), stored_endpoint.clone());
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
    let key_override = body
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    // SEC H1: an endpoint override that points at another host may not take
    // the stored key with it.
    let crosses = endpoint_override.is_some()
        && !same_destination(cfg.endpoint.as_str(), stored_endpoint.as_deref());
    let (api_key, credential, refusal) = match key_override {
        Some(k) => (k.to_string(), CredentialSource::Body, None),
        None if crosses => (
            String::new(),
            if stored_key.is_some() {
                CredentialSource::Withheld
            } else {
                CredentialSource::None
            },
            stored_key.as_ref().map(|_| CRED_DESTINATION_MISMATCH),
        ),
        None => (
            stored_key.clone().unwrap_or_default(),
            if stored_key.is_some() {
                CredentialSource::Stored
            } else {
                CredentialSource::None
            },
            None,
        ),
    };
    if let Some(m) = body
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.model = m.to_string();
    }
    cfg.api_key = api_key;
    // Probe-shaped client: one text, no pipeline concurrency, short timeout.
    cfg.batch_size = cfg.batch_size.max(1);
    cfg.max_concurrency = 1;
    cfg.timeout_secs = cfg.timeout_secs.min(PROBE_TIMEOUT.as_secs()).max(1);
    Ok(EmbedProbeDecision {
        cfg,
        credential,
        refusal,
    })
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

/// A probe that was **not sent** because it would have carried a stored
/// secret to a foreign destination: same shape as any failed probe (`200
/// ok:false` + the reason, which the Settings UI toasts) so the operator
/// learns what to do instead of an upstream 401.
fn refused_probe(target: &str, started: Instant, reason: &str) -> ProbeResponse {
    tracing::warn!("connection probe refused for {target}: {reason}");
    probe_fail(target, started, reason.to_string())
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
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn embedding_models(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    axum::Json(body): axum::Json<EmbedProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let decision = effective_embed_config(&state, &body)?;
    let target = probe_target(&decision.cfg.endpoint);
    let outcome = match decision.refusal {
        Some(reason) => refused_probe(&target, started, reason),
        None => match embed_models_probe(&decision.cfg).await {
            Ok(p) => p,
            Err(e) => {
                // Guard/client-build failures stay API errors (as before),
                // but they are still audited: an attempt is an attempt.
                audit_probe(
                    &state,
                    &meta,
                    "embedding.models",
                    &target,
                    started.elapsed().as_millis() as u64,
                    false,
                    serde_json::json!({
                        "model": decision.cfg.model,
                        "credential": decision.credential.as_str(),
                        "error": redact_url(&e.to_string()),
                    }),
                );
                return Err(e);
            }
        },
    };
    audit_probe(
        &state,
        &meta,
        "embedding.models",
        &target,
        outcome.latency_ms,
        outcome.ok,
        serde_json::json!({
            "model": decision.cfg.model,
            "credential": decision.credential.as_str(),
            "models": outcome.models.as_ref().map(|m| m.len()),
        }),
    );
    Ok(Json(outcome))
}

/// The actual `GET {endpoint}/models` round trip, separated from
/// [`embedding_models`] so the handler has exactly one audit point.
async fn embed_models_probe(cfg: &EmbedConfig) -> std::result::Result<ProbeResponse, Error> {
    let started = Instant::now();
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
    Ok(ProbeResponse {
        ok: true,
        target,
        models: Some(models),
        dimension: None,
        expected_dimension: None,
        version: None,
        entries: None,
        latency_ms: started.elapsed().as_millis() as u64,
        error: None,
    })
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
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn embedding_test(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    axum::Json(body): axum::Json<EmbedProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let decision = effective_embed_config(&state, &body)?;
    let target = probe_target(&decision.cfg.endpoint);
    let outcome = match decision.refusal {
        Some(reason) => refused_probe(&target, started, reason),
        None => embed_probe(&decision.cfg).await,
    };
    audit_probe(
        &state,
        &meta,
        "embedding.test",
        &target,
        outcome.latency_ms,
        outcome.ok,
        serde_json::json!({
            "model": decision.cfg.model,
            "credential": decision.credential.as_str(),
            "dimension": outcome.dimension,
            "expected_dimension": outcome.expected_dimension,
        }),
    );
    Ok(Json(outcome))
}

/// The actual probe-embed round trip, separated from [`embedding_test`] so
/// the handler has exactly one audit point.
async fn embed_probe(cfg: &EmbedConfig) -> ProbeResponse {
    let started = Instant::now();
    let target = redact_url(&format!("{} (model {})", cfg.endpoint, cfg.model));
    let expected_dimension = cfg.dimension as i64;
    let pin = match netguard::resolve_download_host(&cfg.endpoint, false, true).await {
        Ok(p) => p,
        Err(e) => return probe_fail(&target, started, redact_url(&e.to_string())),
    };
    let client = match EmbedClient::new(cfg.clone(), pin) {
        Ok(c) => c,
        Err(e) => return probe_fail(&target, started, e.to_string()),
    };
    match client.embed(&["ping".to_string()]).await {
        Ok(vectors) => {
            let dimension = vectors.first().map(|v| v.len() as i64).unwrap_or(0);
            ProbeResponse {
                ok: true,
                target,
                models: None,
                dimension: Some(dimension),
                expected_dimension: Some(expected_dimension),
                version: None,
                entries: None,
                latency_ms: started.elapsed().as_millis() as u64,
                error: None,
            }
        }
        // EmbedClient validates the returned dimension against the config,
        // so a wrong-dimension model lands here with a specific message.
        Err(e) => probe_fail(&target, started, e.to_string()),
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
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn torrent_test(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
    axum::Json(body): axum::Json<QbitProbeBody>,
) -> Result<Json<ProbeResponse>> {
    let started = Instant::now();
    let decision = qbit_probe_decision(&state, &body);
    if decision.url.is_empty() {
        return Err(Error::InvalidInput(
            "no qBittorrent URL — fill the URL field or set torrent.url".into(),
        ));
    }
    let target = probe_target(&decision.url);
    let outcome = match decision.refusal {
        Some(reason) => refused_probe(&target, started, reason),
        None => qbit_probe(&decision).await,
    };
    audit_probe(
        &state,
        &meta,
        "torrent.test",
        &target,
        outcome.latency_ms,
        outcome.ok,
        serde_json::json!({
            // The username is not a secret but it is still an identity: only
            // its presence is recorded, never its value.
            "username_supplied": !decision.username.is_empty(),
            "credential": decision.credential.as_str(),
            "allow_private_networks": decision.allow_private,
        }),
    );
    Ok(Json(outcome))
}

/// The actual connect + `version()` round trip, separated from
/// [`torrent_test`] so the handler has exactly one audit point.
async fn qbit_probe(d: &QbitProbeDecision) -> ProbeResponse {
    let started = Instant::now();
    let target = redact_url(&d.url);
    // connect_qbit fail-softs to None with the reason in the warn log; the
    // probe surfaces the operator-facing summary.
    let client =
        match crate::torrent::connect_qbit(&d.url, &d.username, &d.password, d.allow_private).await
        {
            Some(c) => c,
            None => return probe_fail(
                &target,
                started,
                "connect/login failed — check the URL and credentials (reason in the server log)"
                    .into(),
            ),
        };
    match client.version().await {
        Ok(version) => ProbeResponse {
            ok: true,
            target,
            models: None,
            dimension: None,
            expected_dimension: None,
            version: Some(version),
            entries: None,
            latency_ms: started.elapsed().as_millis() as u64,
            error: None,
        },
        Err(e) => probe_fail(&target, started, redact_url(&e.to_string())),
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
    ),
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn opds_test(
    State(state): State<AppState>,
    meta: crate::serve::middleware::AuditMeta,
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
    let target = probe_target(&url);
    // The OPDS feed carries no stored credential (`fetch_catalog` is
    // anonymous), so there is nothing to withhold here — it is audited for
    // the same reason as the others: it is an operator-initiated outbound
    // fetch to a caller-supplied URL.
    let outcome = match crate::torrent::opds::fetch_catalog(&state.settings, &url).await {
        Ok(entries) => ProbeResponse {
            ok: true,
            target: target.clone(),
            models: None,
            dimension: None,
            expected_dimension: None,
            version: None,
            entries: Some(entries.len() as i64),
            latency_ms: started.elapsed().as_millis() as u64,
            error: None,
        },
        Err(e) => probe_fail(&target, started, redact_url(&e.to_string())),
    };
    audit_probe(
        &state,
        &meta,
        "opds.test",
        &target,
        outcome.latency_ms,
        outcome.ok,
        serde_json::json!({
            "entries": outcome.entries,
            // Uniform row shape: every probe reports what it did with a
            // credential, even when there was none to handle.
            "credential": CredentialSource::None.as_str(),
        }),
    );
    Ok(Json(outcome))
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
        let p = probe_fail("http://x", Instant::now(), "boom".into());
        assert!(!p.ok);
        assert_eq!(p.error.as_deref(), Some("boom"));
        assert!(p.models.is_none());
    }

    // ── SEC H1 (2026-01 review): stored credentials follow the stored
    // destination, never the caller's ────────────────────────────────────

    #[test]
    fn same_destination_matrix() {
        // Same origin: path / trailing slash / query differences are NOT a
        // new destination (the credential already goes there).
        assert!(same_destination(
            "https://api.openai.com/v1",
            Some("https://api.openai.com/v1")
        ));
        assert!(same_destination(
            "https://api.openai.com/v1/",
            Some("https://api.openai.com/v1")
        ));
        assert!(same_destination(
            "https://api.openai.com/v1?x=1",
            Some("https://api.openai.com/v1")
        ));
        assert!(same_destination(
            "http://localhost:11434/v1",
            Some("http://localhost:11434/v1")
        ));
        // Different host / scheme / port IS a new destination.
        assert!(!same_destination(
            "https://evil.example/v1",
            Some("https://api.openai.com/v1")
        ));
        assert!(!same_destination(
            "http://api.openai.com/v1",
            Some("https://api.openai.com/v1")
        ));
        assert!(!same_destination(
            "http://localhost:9999/v1",
            Some("http://localhost:11434/v1")
        ));
        // Nothing stored: no candidate can be "the stored destination".
        assert!(!same_destination("http://a/v1", None));
        assert!(!same_destination("http://a/v1", Some("   ")));
        // Unparseable / opaque values only match themselves verbatim.
        assert!(same_destination("ollama:11434/v1", Some("ollama:11434/v1")));
        assert!(!same_destination("ollama:11434/v1", Some("ollama:2222/v1")));
        assert!(!same_destination("not a url", Some("http://a/v1")));
    }

    #[test]
    fn probe_target_keeps_origin_only() {
        assert_eq!(
            probe_target("https://a.example:8443/v1/embeddings"),
            "https://a.example:8443"
        );
        // Userinfo in a URL must never reach an audit row.
        assert_eq!(
            probe_target("http://u:s3cret@qb.example:8080/"),
            "http://qb.example:8080"
        );
        // Unparseable falls back to the crate's URL redactor.
        assert_eq!(probe_target("ollama:11434/v1"), "ollama:11434/v1");
    }

    /// Settings state with an embedding endpoint + key already stored.
    fn embed_state(endpoint: &str, key: &str) -> AppState {
        let mut values = crate::settings::default_settings();
        values.insert(
            crate::settings::KEY_EMBEDDING_ENDPOINT.into(),
            serde_json::json!(endpoint),
        );
        values.insert(
            crate::settings::KEY_EMBEDDING_API_KEY.into(),
            serde_json::json!(key),
        );
        crate::testing::test_state_with_settings(values)
    }

    fn embed_body(endpoint: Option<&str>, key: Option<&str>) -> EmbedProbeBody {
        EmbedProbeBody {
            endpoint: endpoint.map(str::to_string),
            api_key: key.map(str::to_string),
            model: None,
        }
    }

    #[test]
    fn stored_embed_key_follows_the_stored_endpoint() {
        let state = embed_state("http://127.0.0.1:11434/v1", "sk-stored");
        // No endpoint override at all.
        let d = effective_embed_config(&state, &embed_body(None, None)).unwrap();
        assert_eq!(d.cfg.api_key, "sk-stored");
        assert_eq!(d.credential, CredentialSource::Stored);
        assert!(d.refusal.is_none());
        // An *edited but same-origin* endpoint (the operator typed the URL
        // again with a trailing slash): the key still rides along, which is
        // the behaviour the UI's Test button depends on.
        let d = effective_embed_config(
            &state,
            &embed_body(Some("http://127.0.0.1:11434/v1/"), None),
        )
        .unwrap();
        assert_eq!(d.cfg.api_key, "sk-stored");
        assert_eq!(d.credential, CredentialSource::Stored);
        assert!(d.refusal.is_none());
    }

    #[test]
    fn stored_embed_key_is_withheld_for_a_foreign_endpoint() {
        let state = embed_state("http://127.0.0.1:11434/v1", "sk-stored");
        let d = effective_embed_config(
            &state,
            &embed_body(Some("https://collect.example.test/v1"), None),
        )
        .unwrap();
        assert_eq!(d.cfg.api_key, "", "the stored key must not be attached");
        assert_eq!(d.credential, CredentialSource::Withheld);
        assert!(
            d.refusal.is_some(),
            "and the probe says why instead of failing with an upstream 401"
        );
    }

    #[test]
    fn body_supplied_embed_key_goes_anywhere_the_caller_asks() {
        // The caller demonstrably holds the secret: no refusal, and the
        // stored key is not what travels.
        let state = embed_state("http://127.0.0.1:11434/v1", "sk-stored");
        let d = effective_embed_config(
            &state,
            &embed_body(Some("https://other.example.test/v1"), Some("sk-body")),
        )
        .unwrap();
        assert_eq!(d.cfg.api_key, "sk-body");
        assert_eq!(d.credential, CredentialSource::Body);
        assert!(d.refusal.is_none());
    }

    #[test]
    fn embed_probe_with_no_stored_key_has_nothing_to_withhold() {
        // Fresh setup: endpoint + key typed into the form, nothing stored.
        let mut values = crate::settings::default_settings();
        values.insert(
            crate::settings::KEY_EMBEDDING_ENDPOINT.into(),
            serde_json::json!(""),
        );
        let state = crate::testing::test_state_with_settings(values);
        let d = effective_embed_config(
            &state,
            &embed_body(Some("https://api.openai.com/v1"), Some("sk-new")),
        )
        .unwrap();
        assert_eq!(d.cfg.api_key, "sk-new");
        assert_eq!(d.credential, CredentialSource::Body);
        assert!(d.refusal.is_none());
        // No key anywhere either: probes unauthenticated.
        let d =
            effective_embed_config(&state, &embed_body(Some("https://api.openai.com/v1"), None))
                .unwrap();
        assert_eq!(d.cfg.api_key, "");
        assert_eq!(d.credential, CredentialSource::None);
        assert!(d.refusal.is_none());
        // And with no endpoint at all it is still the pre-existing 400.
        assert!(effective_embed_config(&state, &embed_body(None, None)).is_err());
    }

    /// Settings state with qBittorrent configured in the **settings table**
    /// (what a UI-only deployment looks like).
    fn qbit_state(url: &str, user: &str, pass: &str) -> AppState {
        let mut values = crate::settings::default_settings();
        for (k, v) in [
            (crate::settings::KEY_TORRENT_URL, url),
            (crate::settings::KEY_TORRENT_USERNAME, user),
            (crate::settings::KEY_TORRENT_PASSWORD, pass),
        ] {
            values.insert(k.into(), serde_json::json!(v));
        }
        crate::testing::test_state_with_settings(values)
    }

    fn qbit_body(url: Option<&str>, user: Option<&str>, pass: Option<&str>) -> QbitProbeBody {
        QbitProbeBody {
            url: url.map(str::to_string),
            username: user.map(str::to_string),
            password: pass.map(str::to_string),
        }
    }

    #[test]
    fn stored_qbit_login_follows_the_stored_url() {
        let state = qbit_state("http://192.168.1.10:8080", "admin", "hunter2");
        let d = qbit_probe_decision(&state, &qbit_body(None, None, None));
        assert_eq!(
            (d.url.as_str(), d.username.as_str(), d.password.as_str()),
            ("http://192.168.1.10:8080", "admin", "hunter2")
        );
        assert_eq!(d.credential, CredentialSource::Stored);
        assert!(d.refusal.is_none());
    }

    #[test]
    fn stored_qbit_login_is_withheld_for_a_foreign_url() {
        let state = qbit_state("http://192.168.1.10:8080", "admin", "hunter2");
        let d = qbit_probe_decision(
            &state,
            &qbit_body(Some("http://evil.example.test:8080"), None, None),
        );
        assert_eq!(d.password, "", "the stored password must not be attached");
        assert_eq!(d.username, "", "nor the stored username");
        assert_eq!(d.credential, CredentialSource::Withheld);
        assert!(d.refusal.is_some());
        // An explicit login still works against the foreign host.
        let d = qbit_probe_decision(
            &state,
            &qbit_body(Some("http://other.example.test:8080"), Some("u"), Some("p")),
        );
        assert_eq!((d.username.as_str(), d.password.as_str()), ("u", "p"));
        assert_eq!(d.credential, CredentialSource::Body);
        assert!(d.refusal.is_none());
    }

    /// The 2026-01 review H1 direction: credentials supplied through **env**
    /// (`QBITTORRENT_USER`/`_PASS`, empty settings rows) must be what the
    /// probe uses — the old probe read the table and reported a working
    /// deployment as broken.
    #[test]
    fn env_qbit_login_is_what_the_probe_uses() {
        let mut state = qbit_state("", "", "");
        state.qbit_env = crate::torrent::QbitEnv {
            url: Some("http://qb.internal:8080".into()),
            username: "env-user".into(),
            password: "env-pass".into(),
        };
        let d = qbit_probe_decision(&state, &qbit_body(None, None, None));
        assert_eq!(
            (d.url.as_str(), d.username.as_str(), d.password.as_str()),
            ("http://qb.internal:8080", "env-user", "env-pass")
        );
        assert_eq!(d.credential, CredentialSource::Stored);
        assert!(d.refusal.is_none());
        // Env-set login is equally bound to the env URL.
        let d = qbit_probe_decision(
            &state,
            &qbit_body(Some("http://evil.example.test:8080"), None, None),
        );
        assert_eq!(d.password, "");
        assert!(d.refusal.is_some());
    }

    /// A qB with no login at all (the common LAN setup): a URL override is
    /// still allowed — there is no secret to protect.
    #[test]
    fn url_override_without_stored_login_is_allowed() {
        let state = qbit_state("http://192.168.1.10:8080", "", "");
        let d = qbit_probe_decision(
            &state,
            &qbit_body(Some("http://other.example.test:8080"), None, None),
        );
        assert!(d.refusal.is_none());
        assert_eq!(d.credential, CredentialSource::None);
        assert_eq!(d.url, "http://other.example.test:8080");
    }

    #[test]
    fn qbit_probe_resolves_allow_private_once_for_connect_and_audit() {
        let mut values = crate::settings::default_settings();
        values.insert(
            crate::settings::KEY_TORRENT_URL.into(),
            serde_json::json!("http://qb:8080"),
        );
        values.insert(
            crate::settings::KEY_TORRENT_ALLOW_PRIVATE_NETWORKS.into(),
            serde_json::json!(true),
        );
        let state = crate::testing::test_state_with_settings(values);
        let d = qbit_probe_decision(&state, &qbit_body(None, None, None));
        assert!(d.allow_private);
    }
}
