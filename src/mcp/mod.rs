//! MCP (Model Context Protocol) server over stdio.
//!
//! Hand-rolled JSON-RPC 2.0 with newline-delimited JSON messages.
//! No external MCP crate needed — the protocol is simple.
//!
//! **Conformance surface (pinned, protocol version "2025-03-26").** The
//! pinned request/response vectors live in the `spec conformance` test
//! section (`initialize_response_is_exactly_pinned`,
//! `tools_list_pins_exact_tool_set_and_shape`,
//! `tools_call_transcript_pins_success_and_error_shapes`,
//! `unsupported_notification_is_ignored_and_loop_continues`,
//! `oversized_line_gets_pinned_parse_error_and_closes_session`).
//!
//! **Spec-drift check (dated).** Last checked against the JSON-RPC 2.0
//! specification and the Model Context Protocol spec (protocol version
//! "2025-03-26") on 2026-09-24. Re-check cadence: on each MCP spec release,
//! at most quarterly — the pinned conformance vectors above are the
//! artifact that gets updated on a re-check.
//!
//! **Deliberately unsupported** (silent spec-drift is the realistic failure
//! mode of a hand-rolled server, so this list is the contract):
//!
//! | Capability / request shape | Behavior |
//! - Transport other than stdio (HTTP+SSE, Streamable HTTP): not
//!   implemented — stdio only, one client per process.
//! - `resources`, `prompts`, `logging`, `completion` capabilities: not
//!   advertised, not implemented — `capabilities` advertises `tools` only.
//! - JSON-RPC batch requests (a JSON array line): rejected with `-32600`
//!   Invalid Request (single messages only).
//! - `notifications/cancelled` (in-flight cancellation): ignored (no
//!   response — it is a notification); no cancellation is implemented.
//! - Any other unknown notification (e.g. `notifications/foo`): ignored
//!   (no response); the serve loop continues.
//! - Unknown *method* on a request (with `id`): `-32601` Method not
//!   found.
//! - Line longer than 1 MiB (`MCP_MAX_LINE_BYTES`): `-32700` Parse
//!   error, then the serve loop **stops** (untrusted peer — no further
//!   draining).
//! - `Mcp-Session-Id` / session management: not supported — stateless
//!   per connection.
//! - `ping`: supported (returns `{}`).

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

use crate::search::SearchParams;
use crate::settings::KEY_SEARCH_DEFAULT_LIMIT;
use crate::AppState;

const PROTOCOL_VERSION: &str = "2025-03-26";

/// Maximum length of a single MCP stdio line (bytes). `AsyncBufRead::read_line`
/// grows its buffer without bound, so a malformed or malicious local peer
/// could send one huge newline-less line and exhaust memory. A line longer
/// than this cap gets a JSON-RPC parse error (`-32700`) and the serve loop
/// stops — the peer's input is untrusted anyway, so there is no point
/// draining it.
const MCP_MAX_LINE_BYTES: usize = 1024 * 1024;

/// Run the MCP server on stdio. Blocks until stdin is closed.
pub async fn run(state: Arc<AppState>) -> crate::error::Result<()> {
    run_io(state, tokio::io::stdin(), tokio::io::stdout()).await
}

/// Check whether MCP access is authorized. In "open" mode, no password is
/// required. In "password" mode, the `MCP_AUTH_PASSWORD` env var must be set
/// and must match the configured password (constant-time compare).
/// Fail-closed: missing or mismatched credentials result in an error, as does
/// an empty configured password (which the plaintext fallback would otherwise
/// match against an empty provided value, authenticating nothing).
pub fn mcp_auth_ok(
    mode: &str,
    configured: &str,
    provided: Option<&str>,
) -> crate::error::Result<()> {
    if mode == crate::settings::ACCESS_MODE_OPEN {
        return Ok(());
    }
    // Fail closed on an empty stored password: verify_admin_password falls
    // back to a plaintext compare, so "" would match a provided "".
    if configured.is_empty() {
        return Err(crate::error::Error::Mcp(
            "configured admin password is empty; MCP password auth cannot succeed \
            — set the admin password or use access.mode=open"
                .into(),
        ));
    }
    // Password mode: require the env var and a constant-time match.
    let provided = provided.ok_or_else(|| {
        crate::error::Error::Mcp(
            "MCP_AUTH_PASSWORD environment variable is required when access.mode=\"password\""
                .into(),
        )
    })?;
    if !crate::settings::verify_admin_password(configured, provided) {
        return Err(crate::error::Error::Mcp(
            "MCP_AUTH_PASSWORD does not match the configured password".into(),
        ));
    }
    Ok(())
}

/// The stdio message loop, generic over the input/output streams so tests
/// can drive it with in-memory pipes.
async fn run_io<R, W>(state: Arc<AppState>, reader: R, writer: W) -> crate::error::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut writer = writer;

    loop {
        let line = match read_capped_line(&mut reader, MCP_MAX_LINE_BYTES).await {
            Ok(Some(line)) => line,
            // EOF — client disconnected
            Ok(None) => break,
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                // Oversized line (malformed/malicious local peer): reply with
                // a parse error, then stop the serve loop — do not keep
                // draining input from a compromised peer.
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": format!("Parse error: line exceeds \
                    {MCP_MAX_LINE_BYTES} bytes") }
                });
                if let Err(e) = writer.write_all(format!("{err}\n").as_bytes()).await {
                    tracing::debug!("MCP stdio: failed to send parse-error reply: {e}");
                }
                break;
            }
            Err(e) => return Err(crate::error::Error::Mcp(format!("stdin read: {e}"))),
        };

        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let msg: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                if let Err(e) = writer.write_all(format!("{err}\n").as_bytes()).await {
                    tracing::debug!("MCP stdio: failed to send parse-error reply: {e}");
                }
                continue;
            }
        };

        let response = match msg.get("method").and_then(|m| m.as_str()) {
            Some(method) => {
                let id = msg.get("id").cloned();
                // (R3, 2026-09 review): JSON-RPC 2.0 requires the `id`
                // member to be a String, Number, or Null (absent =
                // notification, no response). A boolean/object/array id is
                // an invalid request — reply `-32600` with `id` null and do
                // NOT dispatch (the spec answers an invalid id with `id`
                // null).
                if matches!(
                    id,
                    Some(Value::Bool(_)) | Some(Value::Object(_)) | Some(Value::Array(_))
                ) {
                    Some(json!({
                        "jsonrpc": "2.0",
                        "id": null,
                        "error": { "code": -32600, "message": "Invalid Request: id must be a \
                        String, Number, or Null (JSON-RPC 2.0)" },
                    }))
                } else {
                    let params = msg.get("params").cloned().unwrap_or(json!({}));
                    let result = dispatch(&state, method, &params).await;
                    // Notifications (no id) don't get a response
                    if id.is_none() {
                        None
                    } else {
                        Some(match result {
                            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                            Err((code, message)) => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": code, "message": message },
                            }),
                        })
                    }
                }
            }
            // Not a request or notification (e.g. a JSON-RPC batch — which we
            // do not support): reply with a single error object.
            None => Some(json!({
                "jsonrpc": "2.0",
                "id": msg.get("id").cloned(),
                "error": { "code": -32600, "message": "Invalid Request: expected a JSON-RPC 2.0 \
                request or notification" },
            })),
        };

        if let Some(resp) = response {
            if let Err(e) = writer.write_all(format!("{resp}\n").as_bytes()).await {
                tracing::debug!("MCP stdio: failed to send response: {e}");
            }
        }
    }

    Ok(())
}

/// Read one newline-terminated line from `reader`, bounding the buffered
/// length at `max_bytes`.
///
/// `AsyncBufRead::read_line`/`read_until` grow the buffer as needed, so a
/// single huge line would be buffered in full (unbounded memory). This
/// helper instead steps through the reader's internal chunks
/// (`fill_buf`/`consume`) and returns `Err(InvalidData)` as soon as the
/// accumulated length crosses `max_bytes` — memory stays bounded at
/// `max_bytes` plus one reader chunk. Returns `Ok(None)` at clean EOF,
/// `Ok(Some(line))` for a line (with the trailing newline when present).
async fn read_capped_line<R>(reader: &mut R, max_bytes: usize) -> std::io::Result<Option<String>>
where
    R: AsyncBufRead + Unpin,
{
    let mut buf: Vec<u8> = Vec::with_capacity(256);
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            // EOF: return the partial line (no trailing newline) if any.
            return if buf.is_empty() {
                Ok(None)
            } else {
                Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
            };
        }
        // Consume up to and including the next newline (or the whole chunk
        // when the line continues past it). A newline at the *end* of the
        // chunk still completes the line.
        let (end, complete) = match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => (i + 1, true),
            None => (chunk.len(), false),
        };
        buf.extend_from_slice(&chunk[..end]);
        reader.consume(end);
        if buf.len() > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("line exceeds {max_bytes} bytes"),
            ));
        }
        if complete {
            // Newline reached: line complete.
            return Ok(Some(String::from_utf8_lossy(&buf).into_owned()));
        }
    }
}

/// Dispatch a JSON-RPC method to its handler.
async fn dispatch(state: &AppState, method: &str, params: &Value) -> Result<Value, (i32, String)> {
    match method {
        // MCP handshake
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {
                "tools": {}
            },
            "serverInfo": {
                "name": "zimservice",
                "version": crate::version::version()
            }
        })),

        "notifications/initialized" => Ok(Value::Null),

        // MCP methods
        "tools/list" => Ok(json!({
            "tools": tool_definitions()
        })),

        "tools/call" => {
            let tool_name = params.get("name").and_then(|n| n.as_str()).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            call_tool(state, tool_name, &args).await
        }

        "ping" => Ok(json!({})),

        _ => Err((-32601, format!("Method not found: {method}"))),
    }
}

/// Get the list of available tools.
///
/// The advertised parameter defaults are formatted from the same constants
/// / settings seed the HTTP front end is bounded by (`content::
/// DEFAULT_READ_MAX_LENGTH`, `search::SUGGEST_*`, the `search.default_limit`
/// seed) — the MCP↔HTTP contract test
/// (`mcp_tool_schema_matches_http_handler_constants`) pins them so the two
/// surfaces can't drift in parameter caps/defaults (2026-10 review, Arch).
fn tool_definitions() -> Value {
    let search_default_limit = crate::settings::default_value(KEY_SEARCH_DEFAULT_LIMIT)
        .as_u64()
        .unwrap_or(10);
    json!([
        {
            "name": "search",
            "description": "Search across all ZIM archives. Hybrid by default (full-text + \
            fuzzy); set mode to use one engine only.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": format!(
                            "Search query (max {} chars)",
                            crate::search::MAX_QUERY_CHARS
                        )
                    },
                    "zim": { "type": "string", "description": "Filter to specific ZIM" },
                    "language": { "type": "string", "description": "Filter by language" },
                    "mode": {
                        "type": "string",
                        "description": "Engine: fts (full-text), trgm (fuzzy/prefix), vector \
                        (semantic), or hybrid (default)"
                    },
                    "limit": {
                        "type": "integer",
                        "description": format!("Max results (default {search_default_limit})")
                    }
                },
                "required": ["query"]
            }
        },
        {
            "name": "read",
            "description": "Read an article as plain text",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "zim": { "type": "string", "description": "ZIM name" },
                    "path": { "type": "string", "description": "Article path" },
                    "max_length": {
                        "type": "integer",
                        "description": format!(
                            "Max characters (default {})",
                            crate::content::DEFAULT_READ_MAX_LENGTH
                        )
                    }
                },
                "required": ["zim", "path"]
            }
        },
        {
            "name": "suggest",
            "description": "Title autocomplete",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "zim": { "type": "string" },
                    "limit": {
                        "type": "integer",
                        "description": format!(
                            "Max suggestions (default {} max {})",
                            crate::search::SUGGEST_DEFAULT_LIMIT,
                            crate::search::SUGGEST_MAX_LIMIT
                        )
                    }
                },
                "required": ["query"]
            }
        },
        {
            "name": "list_sources",
            "description": "List all available ZIM sources",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "random",
            "description": "Get a random article",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "zim": { "type": "string" }
                }
            }
        },
        {
            "name": "get_chunks",
            "description": "Get RAG-ready text chunks from an article",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "zim": { "type": "string" },
                    "path": { "type": "string" },
                    "size": { "type": "integer" },
                    "overlap": { "type": "integer" }
                },
                "required": ["zim", "path"]
            }
        },
        {
            "name": "deep_search",
            "description": "Search and auto-read top results for full context",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "zim": { "type": "string" },
                    "language": { "type": "string" },
                    "max_results": { "type": "integer" }
                },
                "required": ["query"]
            }
        },
        {
            "name": "article_languages",
            "description": "Find translations of an article via Q-ID index",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "zim": { "type": "string" },
                    "path": { "type": "string" }
                },
                "required": ["zim", "path"]
            }
        },
        {
            "name": "list_collections",
            // Note (B6.9): unlike the HTTP GET /collections endpoint (which
            // returns a structured `{ "collections": [...] }` body), the MCP
            // envelope serializes that same payload as a JSON string in
            // `content[0].text` — parse it as JSON before use.
            "description": "List user collections. Returns the collection list as a JSON string \
            in content[0].text.",
            "inputSchema": { "type": "object", "properties": {} }
        }
    ])
}

// ─── Tool result helpers ─────────────────────────────────────────────────────

/// Wrap a payload in the MCP tool-result envelope (`content` is a list of
/// `type: "text"` blocks per the spec).
fn tool_result(value: &Value) -> Value {
    json!({
        "content": [ { "type": "text", "text": value.to_string() } ],
        "isError": false,
    })
}

/// Wrap a runtime failure in the tool-result envelope with `isError: true` so
/// the calling model can read the message and adapt (vs. a JSON-RPC error,
/// which is reserved for protocol-level problems).
fn tool_error(message: String) -> Value {
    json!({
        "content": [ { "type": "text", "text": format!("error: {message}") } ],
        "isError": true,
    })
}

/// Extract a required string argument from tool arguments.
fn req_str(args: &Value, key: &str) -> Result<String, (i32, String)> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or((-32602, format!("missing required argument '{key}'")))
}

/// Extract a required, length-capped query argument. The cap is the shared
/// `search::MAX_QUERY_CHARS` constant — the same cap the HTTP search/suggest
/// endpoints enforce (SEC-L5 parity: without it, the MCP tools would accept
/// an uncapped `query` that the HTTP API rejects — a DoS asymmetry between
/// the two front-ends).
fn req_query_str(args: &Value) -> Result<String, (i32, String)> {
    let max = crate::search::MAX_QUERY_CHARS;
    let q = req_str(args, "query")?;
    if q.chars().count() > max {
        return Err((-32602, format!("query exceeds {max} characters")));
    }
    Ok(q)
}

// ─── Tool implementations ────────────────────────────────────────────────────

/// Execute a tool call. `Err` is a protocol error (unknown tool, bad args);
/// runtime failures are encoded as `isError: true` results.
///
/// Crate-internal by design: the public MCP surface is `run` (the stdio
/// server) and `mcp_auth_ok`. Integration tests exercise this pipeline via
/// the `#[doc(hidden)]` `testing::mcp_call_tool` seam rather than a public
/// tool-dispatch entry point.
pub(crate) async fn call_tool(
    state: &AppState,
    name: &str,
    args: &Value,
) -> Result<Value, (i32, String)> {
    match name {
        "search" => tool_search(state, args).await,
        "read" => tool_read(state, args).await,
        "suggest" => tool_suggest(state, args).await,
        "list_sources" => Ok(tool_list_sources(state)),
        "random" => tool_random(state, args).await,
        "get_chunks" => tool_get_chunks(state, args).await,
        "deep_search" => tool_deep_search(state, args).await,
        "article_languages" => tool_article_languages(state, args).await,
        "list_collections" => Ok(tool_list_collections(state).await),
        _ => Err((-32601, format!("Unknown tool: {name}"))),
    }
}

async fn tool_search(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let query = req_query_str(args)?;
    let results = match state
        .search
        .search(
            &query,
            &SearchParams {
                zim: args.get("zim").and_then(|z| z.as_str()),
                language: args.get("language").and_then(|l| l.as_str()),
                mode: args.get("mode").and_then(|m| m.as_str()),
                limit: args
                    .get("limit")
                    .and_then(|l| l.as_u64())
                    .map(|l| l as usize),
                ..Default::default()
            },
        )
        .await
    {
        Ok(r) => r,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    Ok(tool_result(
        &json!({ "results": results, "total": results.len() }),
    ))
}

async fn tool_read(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let zim = req_str(args, "zim")?;
    let path = req_str(args, "path")?;
    // `read_article_payload` clamps `max_length` at `content::MAX_READ_BYTES`
    // (shared cap — the HTTP `GET /read` handler is bounded by the same
    // constant, so the two front ends stay in parity). The default is the
    // shared `content::DEFAULT_READ_MAX_LENGTH` constant (not a local
    // literal) so the MCP↔HTTP contract test can pin it.
    let max_len = args
        .get("max_length")
        .and_then(|l| l.as_u64())
        .unwrap_or(crate::content::DEFAULT_READ_MAX_LENGTH as u64) as usize;
    match crate::content::read_article_payload(state, &zim, &path, max_len).await {
        Ok(payload) => Ok(tool_result(&json!({
            "title": payload.title,
            "zim": payload.zim,
            "path": payload.path,
            "content": payload.content,
            "truncated": payload.truncated,
            "full_length": payload.full_length,
            "source": payload.source,
        }))),
        Err(e) => Ok(tool_error(e.to_string())),
    }
}

async fn tool_suggest(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let query = req_query_str(args)?;
    let limit = args
        .get("limit")
        .and_then(|l| l.as_u64())
        .map(|l| l as usize);
    let results = match state
        .search
        .suggest(&query, args.get("zim").and_then(|z| z.as_str()), limit)
        .await
    {
        Ok(r) => r,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    Ok(tool_result(&json!({
        "suggestions": results.iter().map(|r| &r.title).collect::<Vec<_>>(),
    })))
}

fn tool_list_sources(state: &AppState) -> Value {
    let zims = state.zims.list();
    // Envelope like every other tool (MCP 2025-03-26 `CallToolResult`):
    // a bare payload here would break spec-conformant clients.
    tool_result(&json!({
        "sources": zims.iter().map(|z| json!({
            "name": z.name,
            "title": z.display_title,
            "language": z.language,
            "category": z.category,
            "entries": z.entry_count,
            "indexed": z.indexed_entries,
            "index_status": z.index_status,
        })).collect::<Vec<_>>(),
    }))
}

async fn tool_random(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let zim = args.get("zim").and_then(|z| z.as_str()).map(str::to_string);
    let article = match crate::db::random_article::fetch_random_article(
        // Foreground READ: routes to the read replica when
        // `DATABASE_URL_READ` is set (PERF-10 / read-replica finding),
        // else the primary pool.
        state.db_read_or_primary(),
        zim.as_deref(),
    )
    .await
    {
        Ok(a) => a,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    Ok(tool_result(&json!({
        "path": article.path,
        "title": article.title,
        "snippet": article.snippet,
        "zim": article.zim,
    })))
}

async fn tool_get_chunks(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let zim = req_str(args, "zim")?;
    let path = req_str(args, "path")?;
    let size = args.get("size").and_then(|s| s.as_u64()).unwrap_or(1000) as usize;
    let overlap = args.get("overlap").and_then(|s| s.as_u64()).unwrap_or(200) as usize;
    // Same clamp as the HTTP /chunks handler (B8): bounds size to [10, 100k]
    // and overlap to size-1 and size/2 (bounded chunk count).
    let (size, overlap) = crate::content::clamp_chunk_params(size, overlap);
    let text = match crate::content::read_zim_text(state, &zim, &path).await {
        Ok(t) => t,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    // Front-end parity with the HTTP /chunks handler: pure-CPU chunking off the async worker.
    let chunks =
        match tokio::task::spawn_blocking(move || crate::content::chunk_text(&text, size, overlap))
            .await
        {
            Ok(c) => c,
            Err(e) => return Ok(tool_error(format!("chunk task: {e}"))),
        };
    Ok(tool_result(&json!({
        "zim": zim,
        "path": path,
        "chunk_count": chunks.len(),
        "chunks": chunks,
    })))
}

// LINT-3 (2026-09 sweep): propagate a worker-task panic (JoinError) — grandfathered expect_used.
#[allow(clippy::expect_used)]
async fn tool_deep_search(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let query = req_query_str(args)?;
    let max_results = args
        .get("max_results")
        .and_then(|v| v.as_u64())
        .unwrap_or(5)
        .min(10) as usize;
    let results = match state
        .search
        .search(
            &query,
            &SearchParams {
                zim: args.get("zim").and_then(|z| z.as_str()),
                language: args.get("language").and_then(|l| l.as_str()),
                limit: Some(max_results),
                ..Default::default()
            },
        )
        .await
    {
        Ok(r) => r,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    let mut join_set = tokio::task::JoinSet::new();
    for r in results {
        let state = state.clone();
        join_set.spawn(async move {
            let full = crate::content::read_article_payload(&state, &r.zim_name, &r.path, 4000)
                .await
                .ok();
            json!({
                "title": r.title,
                "path": r.path,
                "zim": r.zim_name,
                "score": r.score,
                "snippet": r.snippet,
                "content": full
                    .as_ref()
                    .map(|v| Value::String(v.content.clone()))
                    .unwrap_or(Value::Null),
                "truncated": full.as_ref().map(|v| v.truncated),
            })
        });
    }
    let mut articles: Vec<serde_json::Value> = Vec::new();
    while let Some(result) = join_set.join_next().await {
        articles.push(result.expect("read_article_payload task panicked"));
    }
    Ok(tool_result(
        &json!({ "query": query, "count": articles.len(), "articles": articles }),
    ))
}

async fn tool_article_languages(state: &AppState, args: &Value) -> Result<Value, (i32, String)> {
    let zim = req_str(args, "zim")?;
    let path = req_str(args, "path")?;
    let body = match crate::db::qid::interlanguage_json(&state.db, &zim, &path).await {
        Ok(v) => v,
        Err(e) => return Ok(tool_error(e.to_string())),
    };
    Ok(tool_result(&body))
}

async fn tool_list_collections(state: &AppState) -> Value {
    let rows = match crate::db::collections::list_collections(&state.db).await {
        Ok(r) => r,
        Err(e) => return tool_error(e.to_string()),
    };
    // Resolve ZIM ids → names via the in-memory registry (same pattern as
    // the HTTP handler `zim_id_to_name_map` in serve/handlers/settings.rs;
    // the slim `list_id_names` variant keeps this from cloning full rows).
    let id_to_name: HashMap<i32, String> = state
        .zims
        .list_id_names()
        .into_iter()
        .filter_map(|(id, name)| id.map(|id| (id, name)))
        .collect();
    let collections: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "name": r.name,
                "label": r.label,
                "is_favorite": r.is_favorite,
                "zims": r.zim_ids.iter()
                    .filter_map(|id| id_to_name.get(id).cloned())
                    .collect::<Vec<_>>(),
                "created_at": r.created_at.to_rfc3339(),
            })
        })
        .collect();
    tool_result(&json!({ "collections": collections }))
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    // ── MCP↔HTTP contract (2026-10 review, Architecture) ────────────────

    /// The MCP tool schema's advertised parameter defaults must equal the
    /// constants / settings seed the HTTP front end is bounded by. The
    /// boundary lint stops structural drift between the two surfaces; this
    /// pure-data test stops SEMANTIC drift (a parameter cap/default that
    /// agrees structurally but diverges in value) — e.g. the MCP `read`
    /// tool used to hardcode `8000` while the HTTP `GET /read` handler is
    /// bounded by `content::DEFAULT_READ_MAX_LENGTH`. The HTTP OpenAPI
    /// description side of the cross-surface invariant is pinned in
    /// `serve::openapi` (`read_max_length_param_advertises_shared_default`) —
    /// the boundary lint forbids `src/mcp` → `crate::serve` references, test
    /// code included, so both surfaces are pinned against the shared leaf
    /// constant from their own layer.
    #[test]
    fn mcp_tool_schema_matches_http_handler_constants() {
        let tools = tool_definitions();
        let by_name: HashMap<String, Value> = tools
            .as_array()
            .unwrap()
            .iter()
            .map(|t| (t["name"].as_str().unwrap().to_string(), t.clone()))
            .collect();

        // read.max_length ↔ `content::DEFAULT_READ_MAX_LENGTH` (the shared
        // constant the HTTP `GET /read` handler defaults to).
        let mcp_read = by_name["read"]["inputSchema"]["properties"]["max_length"]["description"]
            .as_str()
            .unwrap();
        assert_eq!(
            mcp_read,
            format!(
                "Max characters (default {})",
                crate::content::DEFAULT_READ_MAX_LENGTH
            ),
            "MCP read.max_length default drifted from content::DEFAULT_READ_MAX_LENGTH"
        );

        // suggest.limit ↔ `search::SUGGEST_*` (the constants the shared
        // `suggest()` clamps with — the HTTP `GET /suggest` is the same path).
        let mcp_suggest = by_name["suggest"]["inputSchema"]["properties"]["limit"]["description"]
            .as_str()
            .unwrap();
        assert_eq!(
            mcp_suggest,
            format!(
                "Max suggestions (default {} max {})",
                crate::search::SUGGEST_DEFAULT_LIMIT,
                crate::search::SUGGEST_MAX_LIMIT
            ),
            "MCP suggest.limit drifted from search::SUGGEST_*"
        );

        // search.limit ↔ the `search.default_limit` settings seed (the HTTP
        // `GET /search` default — same seed value).
        let mcp_search = by_name["search"]["inputSchema"]["properties"]["limit"]["description"]
            .as_str()
            .unwrap();
        let seed_default = crate::settings::default_value(KEY_SEARCH_DEFAULT_LIMIT)
            .as_u64()
            .unwrap_or(10);
        assert_eq!(
            mcp_search,
            format!("Max results (default {seed_default})"),
            "MCP search.limit drifted from the search.default_limit seed"
        );

        // search.query ↔ `search::MAX_QUERY_CHARS` (the shared cap the HTTP
        // `GET /search` + `GET /suggest` handlers enforce via
        // `serve::handlers::search::resolve_query` — this layer enforces the
        // same constant in `req_query_str`, so the advertised cap can't
        // drift from the enforced one).
        let mcp_search_query = by_name["search"]["inputSchema"]["properties"]["query"]
            ["description"]
            .as_str()
            .unwrap();
        assert_eq!(
            mcp_search_query,
            format!(
                "Search query (max {} chars)",
                crate::search::MAX_QUERY_CHARS
            ),
            "MCP search.query cap drifted from search::MAX_QUERY_CHARS"
        );
    }

    fn test_state() -> Arc<AppState> {
        Arc::new(crate::testing::test_state())
    }

    async fn run_session(state: &Arc<AppState>, requests: &[&str]) -> Vec<Value> {
        let (server_in, mut client_out) = tokio::io::duplex(64 * 1024);
        let (server_out, client_in) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(run_io(state.clone(), server_in, server_out));

        for req in requests {
            client_out.write_all(req.as_bytes()).await.unwrap();
            client_out.write_all(b"\n").await.unwrap();
        }
        drop(client_out); // close write side → EOF for server
        task.await.unwrap().unwrap();

        let mut input = BufReader::new(client_in);
        let mut line = String::new();
        let mut responses = Vec::new();
        loop {
            line.clear();
            let n = input.read_line(&mut line).await.unwrap();
            if n == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            responses.push(serde_json::from_str(trimmed).unwrap());
        }
        responses
    }

    #[tokio::test]
    async fn handshake_and_tools_list() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVe\
                rsion\":\"2025-03-26\",\"clientInfo\":{\"name\":\"test\",\"version\":\"0\"}}}",
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
                r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#,
            ],
        )
        .await;

        assert_eq!(responses.len(), 3);

        let init = &responses[0];
        assert_eq!(init["id"], 1);
        assert_eq!(init["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(init["result"]["serverInfo"]["name"], "zimservice");
        assert!(init["result"]["capabilities"].get("tools").is_some());

        let tools = &responses[1];
        assert_eq!(tools["id"], 2);
        let tool_list = tools["result"]["tools"].as_array().unwrap();
        assert_eq!(tool_list.len(), 9);
        let names: Vec<&str> = tool_list
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        for expected in [
            "search",
            "read",
            "suggest",
            "list_sources",
            "random",
            "get_chunks",
            "deep_search",
            "article_languages",
            "list_collections",
        ] {
            assert!(names.contains(&expected), "missing tool {expected}");
        }
        for t in tool_list {
            assert!(
                t["description"].is_string(),
                "tool {} has no description",
                t["name"]
            );
            assert_eq!(t["inputSchema"]["type"], "object");
        }

        assert_eq!(responses[2]["id"], 3);
        assert_eq!(responses[2]["result"], json!({}));
    }

    #[tokio::test]
    async fn parse_error_and_unknown_method() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "this is not json",
                r#"{"jsonrpc":"2.0","id":9,"method":"bogus/method"}"#,
            ],
        )
        .await;
        assert_eq!(responses.len(), 2);
        assert_eq!(responses[0]["error"]["code"], -32700);
        assert!(responses[0]["id"].is_null());
        assert_eq!(responses[1]["error"]["code"], -32601);
        assert_eq!(responses[1]["id"], 9);
    }

    #[tokio::test]
    async fn invalid_request_gets_error_response() {
        let state = test_state();
        let responses =
            run_session(&state, &[r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#]).await;
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0]["error"]["code"], -32600);
    }

    /// (R3, 2026-09 review): JSON-RPC 2.0 restricts `id` to String | Number
    /// | Null (absent = notification, no response). A boolean or object
    /// `id` is an invalid request — each must get exactly one `-32600`
    /// response with `id` null (the spec answers an invalid id with `id`
    /// null; the non-conformant id is never echoed back), and the method
    /// must not be dispatched. An explicit conformant `"id": null` is a
    /// *request* (not a notification) — it still gets a response, carrying
    /// `id` null.
    #[tokio::test]
    async fn nonconformant_id_gets_invalid_request_with_null_id() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                r#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#,
                r#"{"jsonrpc":"2.0","id":{"a":1},"method":"ping"}"#,
                r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            ],
        )
        .await;
        // One response per request — including the `"id": null` one.
        assert_eq!(responses.len(), 3);
        // Boolean id: the exact pinned `-32600` reply, `id` null.
        assert_eq!(
            responses[0],
            json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {
                    "code": -32600,
                    "message": "Invalid Request: id must be a String, Number, or Null (JSON-RPC \
                    2.0)"
                }
            })
        );
        // Object id: the identical reply (the object is not echoed back).
        assert_eq!(responses[1], responses[0]);
        // Conformant explicit null id: a request, so a response IS produced.
        assert_eq!(
            responses[2],
            json!({ "jsonrpc": "2.0", "id": null, "result": {} })
        );
    }

    #[tokio::test]
    async fn unknown_tool_and_missing_args() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"name\":\
                \"nope\",\"arguments\":{}}}",
                "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"tools/call\",\"params\":{\"name\":\
                \"search\",\"arguments\":{}}}",
                "{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"tools/call\",\"params\":{\"name\":\
                \"read\",\"arguments\":{\"zim\":\"x\"}}}",
            ],
        )
        .await;
        assert_eq!(responses.len(), 3);
        assert_eq!(responses[0]["error"]["code"], -32601);
        assert_eq!(responses[1]["error"]["code"], -32602);
        assert!(responses[1]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("query"));
        assert_eq!(responses[2]["error"]["code"], -32602);
        assert!(responses[2]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("path"));
    }

    // ── Spec conformance (MCP 2025-03-26) ────────────────────────────────

    /// A FIXED `initialize` request (with the `clientInfo` and
    /// `capabilities` fields a real client sends) must get back the exact
    /// pinned handshake response: jsonrpc "2.0", the matching `id`,
    /// `protocolVersion` "2025-03-26", `serverInfo` (name + the crate
    /// version — both deterministic, so the whole object is compared), and
    /// a `capabilities` object advertising `tools`. Full-object comparison
    /// keeps any future shape drift a visible diff.
    #[tokio::test]
    async fn initialize_response_is_exactly_pinned() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVe\
                rsion\":\"2025-03-26\",\"capabilities\":{\"tools\":{\"listChanged\":false}},\"cli\
                entInfo\":{\"name\":\"spec-pinner\",\"version\":\"1.0.0\"}}}",
            ],
        )
        .await;
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "zimservice",
                        "version": crate::version::version()
                    }
                }
            })
        );
    }

    /// `tools/list` must advertise exactly the pinned 9-tool set — both
    /// directions, so a rename, addition, or removal is a visible diff — and
    /// every tool must carry a non-empty `name`, a non-empty `description`,
    /// and an `object` `inputSchema`.
    #[tokio::test]
    async fn tools_list_pins_exact_tool_set_and_shape() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#],
        )
        .await;
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0]["id"], 2);
        let tool_list = responses[0]["result"]["tools"].as_array().unwrap();
        assert_eq!(tool_list.len(), 9);
        let names: std::collections::BTreeSet<&str> = tool_list
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        let expected = std::collections::BTreeSet::from([
            "search",
            "read",
            "suggest",
            "list_sources",
            "random",
            "get_chunks",
            "deep_search",
            "article_languages",
            "list_collections",
        ]);
        assert_eq!(names, expected);
        for t in tool_list {
            let name = t["name"].as_str().unwrap();
            assert!(!name.is_empty(), "empty tool name");
            let desc = t["description"].as_str().unwrap();
            assert!(!desc.is_empty(), "tool {name} has no non-empty description");
            assert_eq!(t["inputSchema"]["type"], "object");
        }
    }

    /// A `tools/call` transcript pinned against the MCP 2025-03-26 shapes.
    /// `list_sources` is hermetic (no DB — it only reads the in-memory ZIM
    /// registry, which is empty in `test_state()`), so the success path is
    /// pinned end-to-end: the result is the standard `content`/`isError`
    /// tool-result envelope (the 2026-09 conformance sweep fixed the bare
    /// payload `list_sources` used to return) with the `sources` object as
    /// the text-block JSON.
    /// The same session pins the JSON-layer error shapes: unknown tool → the
    /// exact `-32601` error `call_tool` produces, a wrong-typed `method`
    /// (must be a string) → the exact `-32600` Invalid Request `run_io`
    /// produces, and an `id`-less `tools/call` (a JSON-RPC notification) →
    /// no response at all.
    #[tokio::test]
    async fn tools_call_transcript_pins_success_and_error_shapes() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVe\
                rsion\":\"2025-03-26\",\"clientInfo\":{\"name\":\"spec-pinner\",\"version\":\"1.0\
                .0\"}}}",
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"l\
                ist_sources\",\"arguments\":{}}}",
                "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"n\
                ope\",\"arguments\":{}}}",
                r#"{"jsonrpc":"2.0","id":5,"method":123,"params":{}}"#,
                "{\"jsonrpc\":\"2.0\",\"method\":\"tools/call\",\"params\":{\"name\":\"list_sourc\
                es\",\"arguments\":{}}}",
            ],
        )
        .await;
        // The `id`-less `tools/call` (a notification) yields no response.
        assert_eq!(responses.len(), 4);

        // 1. initialize (id 1) — handshake pins.
        assert_eq!(responses[0]["id"], 1);
        assert_eq!(responses[0]["result"]["protocolVersion"], "2025-03-26");

        // 2. tools/call list_sources (id 3) — hermetic success transcript:
        //    standard tool-result envelope, `sources` object as text JSON.
        let call = &responses[1];
        assert_eq!(call["id"], 3);
        assert_eq!(call["result"]["isError"], false);
        assert_eq!(call["result"]["content"].as_array().unwrap().len(), 1);
        assert_eq!(call["result"]["content"][0]["type"], "text");
        let payload: serde_json::Value =
            serde_json::from_str(call["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(payload, json!({ "sources": [] }));

        // 3. Unknown tool (id 4) — the exact `-32601` JSON-RPC error.
        assert_eq!(
            responses[2],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "error": { "code": -32601, "message": "Unknown tool: nope" }
            })
        );

        // 4. Non-string `method` (id 5) — the exact `-32600` Invalid Request.
        assert_eq!(
            responses[3],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "error": {
                    "code": -32600,
                    "message": "Invalid Request: expected a JSON-RPC 2.0 request or notification"
                }
            })
        );
    }

    /// Unsupported notification: `notifications/cancelled` (in-flight
    /// cancellation is deliberately not implemented — see the module docs
    /// "deliberately unsupported" table) must be silently ignored (no
    /// response — it is a notification) and the serve loop must keep serving
    /// subsequent requests on the same connection.
    #[tokio::test]
    async fn unsupported_notification_is_ignored_and_loop_continues() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\
                 \"params\":{\"requestId\":7,\"reason\":\"user aborted\"}}",
                r#"{"jsonrpc":"2.0","id":30,"method":"ping"}"#,
            ],
        )
        .await;
        // The notification gets no response; only the ping reply arrives.
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0],
            json!({ "jsonrpc": "2.0", "id": 30, "result": {} })
        );
    }

    /// Session-level vector for the 1 MiB line cap: an oversized line gets
    /// the exact pinned `-32700` parse error, and the serve loop stops — a
    /// request on the same connection after it gets no response.
    #[tokio::test]
    async fn oversized_line_gets_pinned_parse_error_and_closes_session() {
        let state = test_state();
        let big = "x".repeat(MCP_MAX_LINE_BYTES + 1);
        let oversized = format!("{{\"a\":\"{big}\"}}");
        let responses = run_session(
            &state,
            &[&oversized, r#"{"jsonrpc":"2.0","id":41,"method":"ping"}"#],
        )
        .await;
        // Only the parse error — the session is dead after the oversized line.
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0],
            json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {
                    "code": -32700,
                    "message": "Parse error: line exceeds 1048576 bytes"
                }
            })
        );
    }

    #[tokio::test]
    async fn tool_runtime_failure_uses_is_error_envelope() {
        let state = test_state();
        let responses = run_session(
            &state,
            &[
                "{\"jsonrpc\":\"2.0\",\"id\":20,\"method\":\"tools/call\",\"params\":{\"name\":\
                \"random\",\"arguments\":{}}}",
            ],
        )
        .await;
        assert_eq!(responses.len(), 1);
        let result = &responses[0]["result"];
        assert_eq!(result["isError"], true);
        assert_eq!(result["content"][0]["type"], "text");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("error:"), "got: {text}");
    }

    // ── mcp_auth_ok (Step 3.4 / DEC-2) ────────────────────────────────────

    #[test]
    fn mcp_auth_ok_open_mode_needs_no_password() {
        assert!(mcp_auth_ok("open", "secret", None).is_ok());
        assert!(mcp_auth_ok("open", "secret", Some("whatever")).is_ok());
    }

    #[test]
    fn mcp_auth_ok_password_mode_missing_env_fails() {
        let err = mcp_auth_ok("password", "secret", None).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("MCP_AUTH_PASSWORD"), "got: {msg}");
    }

    #[test]
    fn mcp_auth_ok_password_mode_wrong_password_fails() {
        let err = mcp_auth_ok("password", "secret", Some("wrong")).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("does not match"), "got: {msg}");
    }

    #[test]
    fn mcp_auth_ok_password_mode_empty_configured_fails_closed() {
        // An empty stored password must never authenticate: the plaintext
        // fallback in verify_admin_password would match a provided "".
        let err = mcp_auth_ok("password", "", Some("")).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("empty"), "got: {msg}");
        assert!(mcp_auth_ok("password", "", Some("x")).is_err());
    }

    #[test]
    fn mcp_auth_ok_password_mode_correct_password_passes() {
        assert!(mcp_auth_ok("password", "secret", Some("secret")).is_ok());
    }

    #[test]
    fn mcp_auth_ok_password_mode_hashed_configured_passes() {
        // A `sha2:`-hashed stored value must still verify against the plaintext
        // provided password — otherwise, after one successful HTTP auth
        // transparently upgrades the stored value, MCP auth could never match
        // again (silent runtime regression).
        let hashed = crate::settings::hash_admin_password("secret");
        assert!(crate::settings::is_legacy_password("secret"));
        assert!(!crate::settings::is_legacy_password(&hashed));
        assert!(mcp_auth_ok("password", &hashed, Some("secret")).is_ok());
        // Wrong password against the hashed value still fails.
        assert!(mcp_auth_ok("password", &hashed, Some("wrong")).is_err());
    }

    // ── read_capped_line (MCP_MAX_LINE_BYTES) ─────────────────────────────

    #[tokio::test]
    async fn read_capped_line_short_lines_then_eof() {
        let (a, mut b) = tokio::io::duplex(1024);
        let mut reader = tokio::io::BufReader::new(a);
        tokio::join!(
            async {
                b.write_all(b"hello\nworld\n").await.unwrap();
                // `join!` keeps a completed arm's captures alive until the
                // whole join resolves, so the write side must be dropped
                // explicitly to signal EOF to the reader.
                drop(b);
            },
            async {
                let first = read_capped_line(&mut reader, 1024).await.unwrap().unwrap();
                assert_eq!(first, "hello\n");
                let second = read_capped_line(&mut reader, 1024).await.unwrap().unwrap();
                assert_eq!(second, "world\n");
                assert!(
                    read_capped_line(&mut reader, 1024).await.unwrap().is_none(),
                    "clean EOF must yield None"
                );
            }
        );
    }

    #[tokio::test]
    async fn read_capped_line_partial_line_at_eof() {
        let (a, mut b) = tokio::io::duplex(1024);
        let mut reader = tokio::io::BufReader::new(a);
        tokio::join!(
            async {
                b.write_all(b"no newline").await.unwrap();
                drop(b);
            },
            async {
                let line = read_capped_line(&mut reader, 1024).await.unwrap();
                assert_eq!(line.as_deref(), Some("no newline"));
                assert!(read_capped_line(&mut reader, 1024).await.unwrap().is_none());
            }
        );
    }

    #[tokio::test]
    async fn read_capped_line_rejects_oversized_line() {
        // cap = 16; the peer sends a 40-byte newline-less line — the helper
        // must stop at the cap (InvalidData) instead of buffering the line.
        let (a, mut b) = tokio::io::duplex(64);
        let mut reader = tokio::io::BufReader::new(a);
        b.write_all(&[b'x'; 40]).await.unwrap();
        drop(b);
        let err = read_capped_line(&mut reader, 16).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("16"), "got: {err}");
    }

    #[tokio::test]
    async fn read_capped_line_exact_cap_ok_over_by_one_errs() {
        // Exactly `cap` bytes (ending in a newline) is within the cap…
        let (a, mut b) = tokio::io::duplex(64);
        let mut reader = tokio::io::BufReader::new(a);
        let mut payload = vec![b'y'; 15];
        payload.push(b'\n');
        b.write_all(&payload).await.unwrap();
        drop(b);
        let line = read_capped_line(&mut reader, 16).await.unwrap().unwrap();
        assert_eq!(line.len(), 16);

        // …but `cap + 1` bytes crosses it.
        let (a, mut b) = tokio::io::duplex(64);
        let mut reader = tokio::io::BufReader::new(a);
        b.write_all(&[b'z'; 17]).await.unwrap();
        drop(b);
        let err = read_capped_line(&mut reader, 16).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}
