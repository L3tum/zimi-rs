//! Embedding endpoint configuration + OpenAI-compatible HTTP client.
//!
//! Owns the `/v1/embeddings` wire format (request/response types), the
//! SSRF-guarded `reqwest` client, and pgvector literal formatting.

use std::fmt::Write as _;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::settings::{
    SettingsCache, EMBED_DEFAULT_DIMENSION, EMBED_DEFAULT_MODEL, KEY_EMBEDDING_API_KEY,
    KEY_EMBEDDING_BATCH_SIZE, KEY_EMBEDDING_DIMENSION, KEY_EMBEDDING_ENDPOINT,
    KEY_EMBEDDING_MAX_CONCURRENCY, KEY_EMBEDDING_MODEL, KEY_EMBEDDING_TIMEOUT_SECS,
};

/// Configuration for the embedding client.
#[derive(Clone)]
pub struct EmbedConfig {
    /// Base URL of the OpenAI-compatible `/v1/embeddings` endpoint.
    pub endpoint: String,
    /// API key, sent as `Authorization: Bearer` when non-empty.
    pub api_key: String,
    /// Model name to request in each embeddings call.
    pub model: String,
    /// Expected vector dimension; must match the pgvector column.
    pub dimension: u32,
    /// Number of texts per request batch.
    pub batch_size: usize,
    /// Max batches in flight at once (HTTP + write, held under a semaphore).
    pub max_concurrency: usize,
    /// Per-request HTTP timeout, in seconds.
    pub timeout_secs: u64,
}

/// Manual `Debug` (SEC-L1+L2): the derived impl would let any `{:?}` or
/// `tracing::debug!(?config)` print the embedding API key — `api_key`
/// renders as `"***"` when non-empty instead. An empty `api_key` is a
/// legitimate state (the client only sends Bearer auth when non-empty,
/// see `embed_chunk`) and renders as the empty string (nothing to
/// leak); every other field renders as-is. `Clone` stays derived.
impl std::fmt::Debug for EmbedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbedConfig")
            .field("endpoint", &self.endpoint)
            .field("api_key", &if self.api_key.is_empty() { "" } else { "***" })
            .field("model", &self.model)
            .field("dimension", &self.dimension)
            .field("batch_size", &self.batch_size)
            .field("max_concurrency", &self.max_concurrency)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

impl EmbedConfig {
    /// Build the config from the runtime settings table.
    ///
    /// Returns `None` only when `embedding.endpoint` is unset/empty — the
    /// other fields fall back to the canonical defaults (see
    /// `EMBED_DEFAULT_*`). Values are floored at 1 for the numeric fields.
    pub fn from_settings(settings: &SettingsCache) -> Option<Self> {
        let endpoint = settings.get_typed::<String>(KEY_EMBEDDING_ENDPOINT)?;
        if endpoint.is_empty() {
            return None;
        }
        Some(Self {
            endpoint,
            api_key: settings
                .get_typed(KEY_EMBEDDING_API_KEY)
                .unwrap_or_default(),
            model: settings
                .get_typed(KEY_EMBEDDING_MODEL)
                .unwrap_or_else(|| EMBED_DEFAULT_MODEL.into()),
            dimension: settings
                .get_typed(KEY_EMBEDDING_DIMENSION)
                .unwrap_or(EMBED_DEFAULT_DIMENSION),
            batch_size: settings
                .get_typed(KEY_EMBEDDING_BATCH_SIZE)
                .unwrap_or(64)
                .max(1),
            max_concurrency: settings
                .get_typed(KEY_EMBEDDING_MAX_CONCURRENCY)
                .unwrap_or(4)
                .max(1),
            timeout_secs: settings
                .get_typed(KEY_EMBEDDING_TIMEOUT_SECS)
                .unwrap_or(60)
                .max(1),
        })
    }
}

/// Max bytes of a single embeddings response body (the wire budget for
/// `resp` in `EmbedClient::embed`). Every other external read in this crate
/// is size-capped (256 KB article reads, 64 MB downloads, 10 MiB OPDS —
/// `src/torrent/opds.rs::MAX_OPDS_BYTES`, 1 MB MCP); the embeddings response
/// was the one unbounded `.json()`. A
/// well-formed response is `batch_size × dimension × ~12` JSON bytes
/// (default 64 × 768 ≈ 600 KB; the max dimension 4096 × max batch 64 ≈ 3.2
/// MiB), so 16 MiB bounds the honest case by ~5× while still catching a
/// rogue endpoint (the operator-configured, DNS-pinned target of this
/// client) serving a pathological payload.
const MAX_EMBED_RESPONSE_BYTES: u64 = 16 * 1024 * 1024;

/// Bounded in-request chunk concurrency (PERF, 2026-10 review): the chunk
/// HTTP requests of one `embed()` call used to be awaited sequentially; they
/// now run concurrently under this cap, with results reassembled in chunk
/// order. A documented const, not a setting: the operator-facing
/// `embedding.max_concurrency` bounds pipeline-level batch fan-out; this
/// bounds the *intra-request* chunk fan-out at a fixed modest level.
const EMBED_CHUNK_CONCURRENCY: usize = 4;

/// OpenAI-compatible embeddings client.
#[derive(Clone)]
pub struct EmbedClient {
    http: reqwest::Client,
    config: EmbedConfig,
}

#[derive(Debug, Serialize, Deserialize)]
struct EmbedRequest {
    model: String,
    input: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct EmbedResponse {
    data: Vec<EmbedData>,
}

#[derive(Debug, Deserialize)]
struct EmbedData {
    index: usize,
    embedding: Vec<f32>,
}

impl EmbedClient {
    /// `pin` (host, addr) fixes the resolved address of the endpoint's
    /// initial host (DNS-rebinding guard); redirect hops are re-resolved and
    /// re-validated by the client's policy. Operator-configured endpoint:
    /// this built-in re-validation is accepted with its residual sub-second
    /// rebinding window on a redirect to a *different* host — user-influenced
    /// URLs (direct downloads, OPDS) instead follow redirects manually with
    /// per-hop resolve + pin (`netguard::follow_pinned_get`).
    pub fn new(config: EmbedConfig, pin: Option<(String, std::net::SocketAddr)>) -> Result<Self> {
        // SSRF guard: block metadata IPs and private ranges (loopback is
        // admitted for local Ollama). Every redirect hop is re-validated.
        let http = crate::netguard::build_guarded_client(
            &config.endpoint,
            /* allow_private */ false,
            /* allow_loopback */ true,
            pin,
        )?
        .timeout(Duration::from_secs(config.timeout_secs))
        .build()
        .map_err(|e| Error::Embedding(format!("failed to build HTTP client: {e}")))?;
        Ok(Self { http, config })
    }

    /// Generate embeddings for a batch of texts.
    ///
    /// The texts are split into `batch_size` chunks and the chunk requests
    /// are issued concurrently under `EMBED_CHUNK_CONCURRENCY` (PERF,
    /// 2026-10 review); results are reassembled by chunk index, so the
    /// `i`-th returned vector is the embedding of `texts[i]` — the same
    /// order guarantee the old sequential loop had. Every size-budget /
    /// index-validation / error semantic is unchanged (per-chunk, in
    /// `embed_chunk`); the first failing chunk aborts the rest.
    pub async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let n_chunks = texts.chunks(self.config.batch_size).count();
        if n_chunks == 0 {
            return Ok(Vec::new());
        }
        let mut slots: Vec<Option<Vec<Vec<f32>>>> = vec![None; n_chunks];
        let mut set = tokio::task::JoinSet::new();
        for (i, chunk) in texts.chunks(self.config.batch_size).enumerate() {
            if set.len() >= EMBED_CHUNK_CONCURRENCY {
                // Drain the oldest in-flight chunk before starting the next
                // (bounded fan-out, FIFO-ish) — same shape as the auto-embed
                // pipeline fan-out.
                let (idx, res) = match set.join_next().await {
                    Some(Ok(x)) => x,
                    Some(Err(e)) => {
                        set.abort_all();
                        return Err(Error::Embedding(format!("embed chunk task panicked: {e}")));
                    }
                    None => unreachable!("set is non-empty under the len() guard"),
                };
                match res {
                    Ok(v) => slots[idx] = Some(v),
                    Err(e) => {
                        set.abort_all();
                        return Err(e);
                    }
                }
            }
            let client = self.clone();
            let input = chunk.to_vec();
            set.spawn(async move { (i, client.embed_chunk(&input).await) });
        }
        while let Some(item) = set.join_next().await {
            let (idx, res) = match item {
                Ok(x) => x,
                Err(e) => {
                    set.abort_all();
                    return Err(Error::Embedding(format!("embed chunk task panicked: {e}")));
                }
            };
            match res {
                Ok(v) => slots[idx] = Some(v),
                Err(e) => {
                    set.abort_all();
                    return Err(e);
                }
            }
        }
        let mut all_embeddings = Vec::new();
        for s in slots {
            // Every chunk was spawned exactly once and stored on completion,
            // so no slot is None here.
            // LINT-3 (2026-10 review): documented invariant — each chunk is
            // spawned exactly once and its slot is filled on completion
            // (errors abort the whole `embed` before this loop).
            #[allow(clippy::expect_used)]
            let v = s.expect("chunk slot filled");
            all_embeddings.extend(v);
        }
        Ok(all_embeddings)
    }

    /// One chunk request (extracted for the bounded concurrent chunk
    /// fan-out in [`embed`]): POST the chunk's texts, enforce the
    /// response-size budget, and validate the echoed index set. Returns the
    /// vectors in input order (sorted by the provider's `index` field).
    async fn embed_chunk(&self, chunk: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut req = self
            .http
            .post(format!(
                "{}/embeddings",
                self.config.endpoint.trim_end_matches('/')
            ))
            .json(&EmbedRequest {
                model: self.config.model.clone(),
                input: chunk.to_vec(),
            });

        if !self.config.api_key.is_empty() {
            req = req.bearer_auth(&self.config.api_key);
        }

        let resp: EmbedResponse = {
            let resp = req.send().await.map_err(Error::Http)?;
            // Non-2xx → `Error::Http` carrying the status (the pre-cap
            // `.json()` behaved this way via reqwest's decode path).
            let resp = resp.error_for_status().map_err(Error::Http)?;
            // Size budget: a `Content-Length` over the cap is rejected
            // before reading (the common case — providers send it);
            // the post-read check below covers chunked/lying bodies.
            let over_cl = resp
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|cl| cl > MAX_EMBED_RESPONSE_BYTES);
            if over_cl {
                return Err(Error::Embedding(format!(
                    "embedding endpoint response exceeds the {MAX_EMBED_RESPONSE_BYTES}-byte \
                     body budget (Content-Length)"
                )));
            }
            let body = resp.bytes().await.map_err(Error::Http)?;
            if (body.len() as u64) > MAX_EMBED_RESPONSE_BYTES {
                return Err(Error::Embedding(format!(
                    "embedding endpoint response is {} bytes \
                     (budget {MAX_EMBED_RESPONSE_BYTES})",
                    body.len()
                )));
            }
            serde_json::from_slice(&body)?
        };

        // Sort by index to maintain order
        let mut data = resp.data;
        data.sort_by_key(|d| d.index);
        // Reject duplicate/gap/out-of-range indices before extending — a
        // misaligned batch would attach the wrong vector to an article.
        check_embed_indices(&data)?;
        Ok(data.into_iter().map(|d| d.embedding).collect())
    }
}

/// Format an embedding as a Postgres vector literal: `[0.1,0.2,...]`.
pub fn format_vector(v: &[f32]) -> String {
    let mut s = String::with_capacity(v.len() * 12 + 2);
    s.push('[');
    for (i, f) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = write!(s, "{f:.7}");
    }
    s.push(']');
    s
}

/// Verify a **sorted** batch of embed results has exactly the contiguous
/// index set `0..data.len()` — i.e. `data[i].index == i` for all `i`.
///
/// The API is expected to echo back one entry per input text, in order. A
/// well-formed response (even when the provider returns entries out of
/// order) sorts to `0,1,2,…`. A duplicate (`[0,1,1]`), a gap (`[0,2]`), or a
/// shifted range (`[1,2,3]`) means the provider dropped or duplicated an
/// entry: extending `all_embeddings` from such a batch would silently attach
/// the wrong vector to the wrong article. Rejecting the whole batch is safer
/// than writing a misaligned vector.
///
/// Module-private (not `pub(crate)`) because it takes the private
/// [`EmbedData`] type; a `pub(crate)` signature would trip `private_interfaces`.
fn check_embed_indices(sorted: &[EmbedData]) -> Result<()> {
    for (i, d) in sorted.iter().enumerate() {
        if d.index != i {
            return Err(Error::Embedding(format!(
                "embedding API returned misaligned indices: position {i} has index {} (expected \
                exactly 0..{})",
                d.index,
                sorted.len()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::testing::dead_pool;

    #[test]
    fn format_vector_produces_pgvector_literal() {
        assert_eq!(
            format_vector(&[0.5, -1.0, 2.25]),
            "[0.5000000,-1.0000000,2.2500000]"
        );
    }

    #[test]
    fn format_vector_empty() {
        assert_eq!(format_vector(&[]), "[]");
    }

    #[test]
    fn format_vector_single() {
        assert_eq!(format_vector(&[0.0]), "[0.0000000]");
    }

    #[test]
    fn embed_config_empty_endpoint_returns_none() {
        let values = vec![(KEY_EMBEDDING_ENDPOINT.into(), serde_json::json!(""))]
            .into_iter()
            .collect();
        let settings = crate::settings::SettingsCache::new_with_map(
            dead_pool(),
            values,
            std::collections::HashMap::new(),
        );
        assert!(EmbedConfig::from_settings(&settings).is_none());
    }

    #[test]
    fn embed_config_missing_endpoint_returns_none() {
        let values: std::collections::HashMap<_, _> = vec![].into_iter().collect();
        let settings = crate::settings::SettingsCache::new_with_map(
            dead_pool(),
            values,
            std::collections::HashMap::new(),
        );
        assert!(EmbedConfig::from_settings(&settings).is_none());
    }

    #[test]
    fn embed_config_defaults_applied() {
        let values = vec![(
            KEY_EMBEDDING_ENDPOINT.into(),
            serde_json::json!("http://localhost:11434/api/embed"),
        )]
        .into_iter()
        .collect();
        let settings = crate::settings::SettingsCache::new_with_map(
            dead_pool(),
            values,
            std::collections::HashMap::new(),
        );
        let cfg = EmbedConfig::from_settings(&settings).unwrap();
        assert_eq!(cfg.endpoint, "http://localhost:11434/api/embed");
        assert_eq!(cfg.api_key, "");
        assert_eq!(cfg.model, EMBED_DEFAULT_MODEL);
        assert_eq!(cfg.dimension, EMBED_DEFAULT_DIMENSION);
        assert_eq!(cfg.batch_size, 64);
        assert_eq!(cfg.max_concurrency, 4);
        assert_eq!(cfg.timeout_secs, 60);
    }

    #[test]
    fn embed_config_explicit_overrides() {
        let values = vec![
            (KEY_EMBEDDING_ENDPOINT.into(), serde_json::json!("http://x")),
            (KEY_EMBEDDING_API_KEY.into(), serde_json::json!("sk-123")),
            (KEY_EMBEDDING_MODEL.into(), serde_json::json!("bge-m3")),
            (KEY_EMBEDDING_DIMENSION.into(), serde_json::json!(1024)),
            (KEY_EMBEDDING_BATCH_SIZE.into(), serde_json::json!(32)),
            (KEY_EMBEDDING_MAX_CONCURRENCY.into(), serde_json::json!(8)),
            (KEY_EMBEDDING_TIMEOUT_SECS.into(), serde_json::json!(120)),
        ]
        .into_iter()
        .collect();
        let settings = crate::settings::SettingsCache::new_with_map(
            dead_pool(),
            values,
            std::collections::HashMap::new(),
        );
        let cfg = EmbedConfig::from_settings(&settings).unwrap();
        assert_eq!(cfg.endpoint, "http://x");
        assert_eq!(cfg.api_key, "sk-123");
        assert_eq!(cfg.model, "bge-m3");
        assert_eq!(cfg.dimension, 1024);
        assert_eq!(cfg.batch_size, 32);
        assert_eq!(cfg.max_concurrency, 8);
        assert_eq!(cfg.timeout_secs, 120);
    }

    #[test]
    fn embed_config_debug_masks_api_key() {
        // SEC-L1+L2: `{:?}` must never print the key material.
        let cfg = EmbedConfig {
            endpoint: "http://x".into(),
            api_key: "sk-test-secret-123".into(),
            model: EMBED_DEFAULT_MODEL.into(),
            dimension: 2,
            batch_size: 1,
            max_concurrency: 1,
            timeout_secs: 5,
        };
        let rendered = format!("{cfg:?}");
        assert!(
            rendered.contains("***"),
            "non-empty api_key must render as ***: {rendered}"
        );
        assert!(
            !rendered.contains("sk-test-secret-123"),
            "the key must not appear in Debug output: {rendered}"
        );
    }

    #[test]
    fn embed_config_debug_empty_api_key_renders_empty_string() {
        // An empty key is a legitimate state (no Bearer auth sent):
        // it renders as `""`, not `***`.
        let cfg = budget_config("http://localhost:11434");
        let rendered = format!("{cfg:?}");
        assert!(rendered.contains(r#"api_key: """#));
        assert!(!rendered.contains("***"));
    }

    // ── check_embed_indices ─────────────────────────────────────────────────

    /// A config pointed at a local (loopback-allowed) endpoint with the
    /// smallest honest shape.
    fn budget_config(endpoint: &str) -> EmbedConfig {
        EmbedConfig {
            endpoint: endpoint.into(),
            api_key: String::new(),
            model: EMBED_DEFAULT_MODEL.into(),
            dimension: 2,
            batch_size: 1,
            max_concurrency: 1,
            timeout_secs: 5,
        }
    }

    // ── response-size budget (P1: the one unbounded `.json()`) ────────

    #[tokio::test]
    async fn embed_rejects_oversized_response_body() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // Just over the 16 MiB budget (560k entries × ~30 JSON bytes).
        let big = format!(
            "{{\"data\":[{}]}}",
            vec!["{\"index\":0,\"embedding\":[0.0]}"; 560_000].join(",")
        );
        assert!((big.len() as u64) > MAX_EMBED_RESPONSE_BYTES);
        Mock::given(method("POST"))
            .and(path("/embeddings"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(big, "application/json"))
            .mount(&server)
            .await;
        let client = EmbedClient::new(budget_config(&server.uri()), None).unwrap();
        let err = client.embed(&["x".into()]).await.unwrap_err();
        assert!(
            err.to_string().contains("budget"),
            "oversized body must be rejected as a size-budget error: {err}"
        );
    }

    #[tokio::test]
    async fn embed_rejects_oversized_chunked_response() {
        // Chunked (no `Content-Length`): the pre-read gate cannot see the
        // size, so the post-read byte check is the only gate. wiremock 0.6
        // always serves a `Full` body with `Content-Length`, so this speaks
        // hand-rolled chunked HTTP over raw TCP (the idiom
        // `stream_part_cancel_mid_stream_removes_part_no_error` uses for
        // wiremock-inexpressible behavior).
        let body = format!(
            "{{\"data\":[{}]}}",
            vec!["{\"index\":0,\"embedding\":[0.0]}"; 560_000].join(",")
        );
        assert!((body.len() as u64) > MAX_EMBED_RESPONSE_BYTES);
        // One chunk frame: `<hex len>\r\n<body>\r\n0\r\n\r\n`.
        let frame = format!("{:x}\r\n{body}\r\n0\r\n\r\n", body.len());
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
                    // Byte-exact response head (single literal: the `\`
                    // continuation skips the newline + indent, so the wire
                    // bytes are exactly the un-split head).
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Transfer-Encoding: chunked\r\n\r\n",
                )
                .await;
            let _ = sock.write_all(frame.as_bytes()).await;
            let _ = sock.shutdown().await;
        });
        let client = EmbedClient::new(budget_config(&format!("http://{addr}/v1")), None).unwrap();
        let err = client.embed(&["x".into()]).await.unwrap_err();
        assert!(
            err.to_string().contains("budget"),
            "oversized chunked body must be rejected by the post-read check: {err}"
        );
    }

    #[tokio::test]
    async fn embed_accepts_sized_response() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/embeddings"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": [{ "index": 0, "embedding": [0.1, 0.2] }]
            })))
            .mount(&server)
            .await;
        let client = EmbedClient::new(budget_config(&server.uri()), None).unwrap();
        let vecs = client.embed(&["x".into()]).await.unwrap();
        assert_eq!(vecs, vec![vec![0.1, 0.2]]);
    }

    fn embed_data(indices: &[usize]) -> Vec<EmbedData> {
        indices
            .iter()
            .map(|i| EmbedData {
                index: *i,
                embedding: vec![0.0],
            })
            .collect()
    }

    #[test]
    fn check_embed_indices_sorted_ok() {
        // A well-formed batch returned out of order sorts to a contiguous
        // 0..n and passes.
        let mut v = embed_data(&[2, 0, 1]);
        v.sort_by_key(|d| d.index);
        assert!(check_embed_indices(&v).is_ok());
    }

    #[test]
    fn check_embed_indices_duplicate_err() {
        // [0,1,1]: index 2 missing, 1 duplicated.
        assert!(check_embed_indices(&embed_data(&[0, 1, 1])).is_err());
    }

    #[test]
    fn check_embed_indices_gap_err() {
        // [0,2]: index 1 missing.
        assert!(check_embed_indices(&embed_data(&[0, 2])).is_err());
    }

    #[test]
    fn check_embed_indices_shifted_err() {
        // [1,2,3]: starts at 1, not 0 — position 0 has index 1.
        assert!(check_embed_indices(&embed_data(&[1, 2, 3])).is_err());
    }

    #[test]
    fn check_embed_indices_empty_ok() {
        assert!(check_embed_indices(&[]).is_ok());
    }
}
