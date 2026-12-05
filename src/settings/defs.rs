//! Setting definitions: the single source of truth for setting keys, seed
//! defaults, expected JSON types, and policy flags.
//!
//! [`SETTING_DEFS`] is the policy table (seeded by [`default_settings`]);
//! the pure map helpers (redaction, type-checking, env/config sync) are
//! shared by the cache, and [`default_value`] backs the typed accessors.
//!
//! ## Settings precedence & policy
//!
//! A setting's effective value comes from three layers, highest first:
//!
//! 1. **Env var at startup** — for env-backed keys (a row of
//!    `config::ENV_SETTING_KEYS`), a non-empty value is captured once into
//!    the startup env snapshot and re-applied over the DB on every
//!    `reload()` via [`apply_env_snapshot`] (a mid-process env mutation has
//!    no effect). When a key's env var is set, the key enters the cache's
//!    `env_locked` map and its DB value is locked — API writes are rejected
//!    and the env value wins.
//! 2. **DB-stored value** — the row in Postgres, mutable via the API for
//!    keys with no lock. Seeded on first load from layer 3.
//! 3. **Seed default** — the `default` column of this table
//!    ([`SETTING_DEFS`], exposed by [`default_settings`]). It is only the
//!    initial DB value, never a runtime fallback that hides a stored row.
//!
//! The per-key policy flags (columns of [`SETTING_DEFS`], see
//! [`SettingPolicy`]) control how each key behaves in the above flow:
//!
//! | Policy flag          | Meaning                            | Enforcement                   |
//! | -------------------- | ---------------------------------- | ----------------------------- |
//! | `env_locked`         | Env-backed key; env set at startup | API writes locked; env wins   |
//! | `api_immutable`      | Seeded from env; locked in UI      | Never changeable via the API  |
//! | `config_only`        | Fixed by env; no runtime effect    | Reference only; no updates    |
//! | `security_sensitive` | Auth / SSRF / secret-bearing keys  | Unauth writes rejected (403)  |
//! | `secret`             | Real value never in API output     | Set values become "***"       |
//! | `topology`           | Redacted for unauth callers (S6)   | Unauth reads see "[redacted]" |
//! | `url`                | URL-typed setting (M-3, 2026-10)  | SSRF validation via [`UrlPolicy`] |
//!
//! The `url` column (M-3, 2026-10 review) is the write-time SSRF policy for
//! URL-typed settings: `Some(UrlPolicy { private_network_flag, allow_loopback })`
//! marks the key as a URL that `SettingsCache::update` validates through
//! `netguard::assert_host_not_blocked` before storing — `private_network_flag`
//! names the paired opt-in setting (`None` = the integration pins private
//! networks off at runtime, so the check runs with the flag off). The three
//! URL rows (`embedding.endpoint`, `torrent.url`, `torrent.opds_url`) are the
//! only `Some` entries; the policy used to be a hand-maintained `matches!`
//! on those key strings inside `update`.

use std::collections::HashMap;

/// Canonical embedding defaults shared across settings, embed, and search modules.
pub const EMBED_DEFAULT_MODEL: &str = "nomic-embed-text";
/// Default embedding vector dimension for the canonical model (nomic-embed-text).
pub const EMBED_DEFAULT_DIMENSION: u32 = 768;
/// Vector-index strategy threshold (article count): HNSW below, IVFFlat at/above.
pub const EMBED_DEFAULT_HNSW_THRESHOLD: i64 = 1_000_000;

/// Default `downloads.max_bytes` — 512 GiB.
///
/// Full ZIMs can be huge (the English Wikipedia is ~120 GB ≈ 111 GiB), so
/// the old 20 GiB / 100 GiB defaults would have blocked legitimate archives
/// (WP3.11 raised the default to 1 EiB = effectively unbounded). The
/// 2026-09-18 security review flagged an effectively-unbounded download cap
/// as a disk-exhaustion DoS vector: a misconfigured (or malicious, with an
/// admin token) single download could fill the volume. 512 GiB is far above
/// any real ZIM while capping the blast radius; the operator can still raise
/// it via `PUT /settings` (admin token) if a future archive ever needs it.
/// Only a floor of 1 is enforced so a stored `0` can't disable the cap
/// entirely.
pub const DEFAULT_MAX_BYTES: u64 = 512 * 1024 * 1024 * 1024; // 512 GiB

/// Canonical `access.mode` values — compare against these, not string literals.
pub const ACCESS_MODE_OPEN: &str = "open";
/// `password` — requests are gated by the admin password (which must be set).
pub const ACCESS_MODE_PASSWORD: &str = "password";

/// The JSON type a setting value must have (write-time type-checking).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum JsonType {
    /// The stored value must be a JSON string.
    Str,
    /// The stored value must be a JSON integer (`i64` or `u64`).
    Int,
    /// The stored value must be a JSON number (integers accepted too).
    Num,
    /// The stored value must be a JSON boolean.
    Bool,
}

/// Per-integration write-time SSRF policy for URL-typed settings (M-3,
/// 2026-10 review): how `SettingsCache::update` validates a URL value
/// before it is stored — the private-network opt-in flag key that gates it
/// (if any), and whether loopback addresses are admitted. Lives on the
/// [`SETTING_DEFS`] row (via [`SettingPolicy::url`]) so the validation
/// policy is declared once per setting, next to every other policy flag,
/// instead of a hand-maintained `matches!` on key strings in `update`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UrlPolicy {
    /// The settings key whose value gates private-network access for this
    /// URL (e.g. `torrent.allow_private_networks`), or `None` when the
    /// integration pins private networks OFF at runtime (the embed client)
    /// — write time must agree, so `None` validates with the flag off.
    pub private_network_flag: Option<&'static str>,
    /// Loopback addresses are admitted (local Ollama / qBittorrent on
    /// 127.0.0.1). The OPDS catalog fetch paths never admit loopback, so
    /// `torrent.opds_url` sets this to `false`.
    pub allow_loopback: bool,
}

/// Per-setting policy flags. Every policy a setting can carry is a flag on the
/// [`SETTING_DEFS`] row — the single source of truth for settings policy
/// (previously scattered across 8 hand-maintained lists).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SettingPolicy {
    /// Gating auth / SSRF policy / secret-bearing integrations — unauthenticated
    /// writes are rejected (rejected up front as 403 in `put_settings`).
    pub security_sensitive: bool,
    /// The key is env-backed (a row of `config::ENV_SETTING_KEYS`): if its env
    /// var is set, the runtime `env_locked` map locks it against API writes.
    /// Static eligibility only — the actual lock state is dynamic.
    pub env_locked: bool,
    /// Never returned with its real value in API responses (set values become
    /// `"***"`; unset values pass through as-is).
    pub secret: bool,
    /// Redacted to `"[redacted]"` for unauthenticated `all_grouped_for` callers
    /// (S6 topology leak guard).
    pub topology: bool,
    /// Cannot be changed via the API (seeded from the environment at startup,
    /// shown as locked in the UI).
    pub api_immutable: bool,
    /// Fixed by the environment at startup with no runtime effect
    /// if changed (server already bound, ZIM dir already opened, logger already
    /// configured). Stored for reference but rejected on API update (D1b).
    pub config_only: bool,
    /// Write-time SSRF policy for URL-typed settings (M-3, 2026-10 review):
    /// `Some` marks the setting as a URL that `update` validates against
    /// the network guards before storing; `None` (the default) means the
    /// value is not a URL. See [`UrlPolicy`].
    pub url: Option<UrlPolicy>,
}

/// One row of [`SETTING_DEFS`]: key, seed default, expected JSON type,
/// optional `Int` range, policy.
#[derive(Clone, Debug)]
pub struct SettingDef {
    /// The settings key string (one of the `KEY_` constants).
    pub key: &'static str,
    /// Seed default value (kept in sync with `default_settings()` by test).
    pub default: serde_json::Value,
    /// Expected JSON type for the stored value (write-time type-checking).
    pub json_type: JsonType,
    /// Optional closed range a stored `Int` value must fall in — enforced at
    /// write time by `type_mismatch` (2026-10 review fix: the embedding
    /// pipeline's `batch_size × max_concurrency` product overflowed `i64`
    /// on an out-of-range `embedding.max_concurrency`; a value outside its
    /// downstream bounds must be rejected at the write, not wrapped by an
    /// `as` narrowing or clamped silently at the use site). `None` = no
    /// range beyond the type check.
    pub int_range: Option<std::ops::RangeInclusive<i64>>,
    /// Policy flags for this setting.
    pub policy: SettingPolicy,
}

// ── Setting key constants (single source of truth for key strings) ──
//
// One `pub const` per settings-table key. Every read/write of a setting key
// must use one of these — never a raw `"prefix.name"` string literal — so a
// key typo can't survive. The values are the exact key strings used in
// `SETTING_DEFS` below (resolved by key via `def` / `default_value`).
//
// Naming: `KEY_` + the key uppercased with `.` → `_`.

// general.* — process/topology config (host, port, storage, logging, CORS).
/// `general.zim_dir` — directory scanned for ZIM archives.
pub const KEY_GENERAL_ZIM_DIR: &str = "general.zim_dir";
/// `general.host` — HTTP server bind host.
pub const KEY_GENERAL_HOST: &str = "general.host";
/// `general.port` — HTTP server bind port.
pub const KEY_GENERAL_PORT: &str = "general.port";
/// `general.log_level` — log verbosity.
pub const KEY_GENERAL_LOG_LEVEL: &str = "general.log_level";
/// `general.cors_origins` — allowed CORS origins.
pub const KEY_GENERAL_CORS_ORIGINS: &str = "general.cors_origins";
/// `general.trusted_proxy_cidrs` — CIDRs of trusted reverse proxies for client-IP resolution.
pub const KEY_GENERAL_TRUSTED_PROXY_CIDRS: &str = "general.trusted_proxy_cidrs";

// search.* — FTS / trigram / vector weighting, threshold, and result limits.
/// `search.fts_weight` — FTS component weight in the hybrid score.
pub const KEY_SEARCH_FTS_WEIGHT: &str = "search.fts_weight";
/// `search.trgm_weight` — trigram-similarity component weight in the hybrid score.
pub const KEY_SEARCH_TRGM_WEIGHT: &str = "search.trgm_weight";
/// `search.vector_weight` — vector-similarity component weight in the hybrid score.
pub const KEY_SEARCH_VECTOR_WEIGHT: &str = "search.vector_weight";
/// `search.trgm_threshold` — minimum trigram similarity for a match (floored at 0.3).
pub const KEY_SEARCH_TRGM_THRESHOLD: &str = "search.trgm_threshold";
/// `search.default_limit` — default number of results per query.
pub const KEY_SEARCH_DEFAULT_LIMIT: &str = "search.default_limit";
/// `search.max_limit` — maximum number of results per query.
pub const KEY_SEARCH_MAX_LIMIT: &str = "search.max_limit";

// downloads.* — direct-download size cap and private-network policy.
/// `downloads.max_bytes` — direct-download size cap in bytes.
pub const KEY_DOWNLOADS_MAX_BYTES: &str = "downloads.max_bytes";
/// `downloads.allow_private_networks` — allow direct downloads from private-network addresses.
pub const KEY_DOWNLOADS_ALLOW_PRIVATE_NETWORKS: &str = "downloads.allow_private_networks";

// torrent.* — qBittorrent client + OPDS auto-update integration.
/// `torrent.enabled` — master switch for torrent-based ZIM acquisition.
/// Opt-in: default `false` (H2, 2026-09 review) — untrusted-content
/// ingestion (OPDS auto-seed, digest-less direct downloads) stays off
/// until the operator enables it. Existing deployments are flipped from
/// the seed-era `true` by migration 018.
pub const KEY_TORRENT_ENABLED: &str = "torrent.enabled";
/// `torrent.url` — qBittorrent Web API base URL.
pub const KEY_TORRENT_URL: &str = "torrent.url";
/// `torrent.username` — qBittorrent Web API username.
pub const KEY_TORRENT_USERNAME: &str = "torrent.username";
/// `torrent.password` — qBittorrent Web API password (secret, redacted in responses).
pub const KEY_TORRENT_PASSWORD: &str = "torrent.password";
/// `torrent.allow_private_networks` — opt in to a qBittorrent Web API on a private address.
pub const KEY_TORRENT_ALLOW_PRIVATE_NETWORKS: &str = "torrent.allow_private_networks";
/// `torrent.save_path` — qBittorrent download save path.
pub const KEY_TORRENT_SAVE_PATH: &str = "torrent.save_path";
/// `torrent.category` — qBittorrent category for ZIM downloads.
pub const KEY_TORRENT_CATEGORY: &str = "torrent.category";
/// `torrent.max_active` — max concurrent ZIM torrents.
pub const KEY_TORRENT_MAX_ACTIVE: &str = "torrent.max_active";
/// `torrent.poll_secs` — poller loop interval in seconds.
pub const KEY_TORRENT_POLL_SECS: &str = "torrent.poll_secs";
/// `torrent.file_strategy` — how completed files are moved into the ZIM dir (e.g. hardlink).
pub const KEY_TORRENT_FILE_STRATEGY: &str = "torrent.file_strategy";
/// `torrent.seed_ratio` — share ratio reached before a completed torrent stops seeding.
pub const KEY_TORRENT_SEED_RATIO: &str = "torrent.seed_ratio";
/// `torrent.keep_completed` — keep completed torrents in qBittorrent.
pub const KEY_TORRENT_KEEP_COMPLETED: &str = "torrent.keep_completed";
/// `torrent.opds_url` — OPDS catalog URL for new-ZIM discovery.
pub const KEY_TORRENT_OPDS_URL: &str = "torrent.opds_url";
/// `torrent.auto_update` — auto-download new ZIMs from the OPDS catalog.
pub const KEY_TORRENT_AUTO_UPDATE: &str = "torrent.auto_update";

// embedding.* — vector-embedding client + index strategy.
/// `embedding.enabled` — master switch for vector-embedding search.
pub const KEY_EMBEDDING_ENABLED: &str = "embedding.enabled";
/// `embedding.endpoint` — embedding API base URL (`/embeddings` suffix normalised away).
pub const KEY_EMBEDDING_ENDPOINT: &str = "embedding.endpoint";
/// `embedding.api_key` — API key for the embedding endpoint (secret, redacted in responses).
pub const KEY_EMBEDDING_API_KEY: &str = "embedding.api_key";
/// `embedding.model` — embedding model name.
pub const KEY_EMBEDDING_MODEL: &str = "embedding.model";
/// `embedding.dimension` — embedding vector dimensionality.
pub const KEY_EMBEDDING_DIMENSION: &str = "embedding.dimension";
/// `embedding.batch_size` — texts per embedding request.
pub const KEY_EMBEDDING_BATCH_SIZE: &str = "embedding.batch_size";
/// `embedding.max_concurrency` — max concurrent embedding requests.
pub const KEY_EMBEDDING_MAX_CONCURRENCY: &str = "embedding.max_concurrency";
/// `embedding.timeout_secs` — per-request embedding timeout in seconds.
pub const KEY_EMBEDDING_TIMEOUT_SECS: &str = "embedding.timeout_secs";
/// `embedding.hnsw_threshold` — article count at/below which an HNSW index is
/// used (IVFFlat is built at/above it — the single strategy threshold).
pub const KEY_EMBEDDING_HNSW_THRESHOLD: &str = "embedding.hnsw_threshold";

// access.* — auth mode, rate limits, admin password, and read-gating.
/// `access.mode` — auth mode (`open` or `password`; see `ACCESS_MODE_*`).
pub const KEY_ACCESS_MODE: &str = "access.mode";
/// `access.rate_limit_rps` — sustained request rate limit (requests/second).
pub const KEY_ACCESS_RATE_LIMIT_RPS: &str = "access.rate_limit_rps";
/// `access.rate_limit_burst` — burst allowance for the request rate limiter.
pub const KEY_ACCESS_RATE_LIMIT_BURST: &str = "access.rate_limit_burst";
/// `access.admin_password` — admin password (secret, redacted in responses).
pub const KEY_ACCESS_ADMIN_PASSWORD: &str = "access.admin_password";
/// `access.read_only_token` — optional read-only API token (secret, redacted
/// in responses). When set, it authenticates a restricted caller that can hit
/// only the RAG-read allowlist (search/suggest/content/health); everything
/// else — settings, diagnostics, MCP, all mutating verbs — is 403/401 for it.
/// Mirrors `access.admin_password` in policy: env-seeded
/// (`READ_ONLY_TOKEN`), env-locked, API-immutable, and transparently
/// upgraded to a salted hash on first successful use (2026-09-18 review,
/// "read-only API tokens" operator decision).
pub const KEY_ACCESS_READ_ONLY_TOKEN: &str = "access.read_only_token";
/// `access.require_auth_for_reads` — require auth for read endpoints too.
pub const KEY_ACCESS_REQUIRE_AUTH_FOR_READS: &str = "access.require_auth_for_reads";

/// The single source of truth for settings policy: every known setting, its
/// seed default (same constants as [`default_settings`]), its expected JSON
/// type, and its full policy flag set. Add a setting here — and nowhere else
/// (the bidirectional test `setting_defs_bidirectional_seed_coverage` pins the
/// seed agreement).
/// `LazyLock` (not `const`) because float defaults (`0.6`, `2.0`, …) can't be
/// built by the `json!` macro in const context; the table is still built once
/// and shared by reference — the single source of truth for settings policy.
pub static SETTING_DEFS: std::sync::LazyLock<[SettingDef; 43]> = std::sync::LazyLock::new(|| {
    [
        SettingDef {
            key: KEY_GENERAL_ZIM_DIR,
            default: serde_json::json!("/zims"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                env_locked: true,
                // S6: an absolute server path — leak topology to
                // unauthenticated `GET /settings` callers no more than the
                // internal URLs.
                topology: true,
                config_only: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_GENERAL_HOST,
            default: serde_json::json!("127.0.0.1"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                env_locked: true,
                config_only: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_GENERAL_PORT,
            default: serde_json::json!(8899),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy {
                env_locked: true,
                config_only: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_GENERAL_LOG_LEVEL,
            default: serde_json::json!("info"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                config_only: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_GENERAL_CORS_ORIGINS,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                config_only: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_SEARCH_FTS_WEIGHT,
            default: serde_json::json!(0.6),
            json_type: JsonType::Num,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_SEARCH_TRGM_WEIGHT,
            default: serde_json::json!(0.4),
            json_type: JsonType::Num,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_SEARCH_VECTOR_WEIGHT,
            default: serde_json::json!(0.5),
            json_type: JsonType::Num,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_SEARCH_TRGM_THRESHOLD,
            default: serde_json::json!(0.3),
            json_type: JsonType::Num,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_SEARCH_DEFAULT_LIMIT,
            default: serde_json::json!(10),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_SEARCH_MAX_LIMIT,
            default: serde_json::json!(50),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        // SEC M2: the download size cap is a resource-control knob — a
        // misconfiguration (or an unauthenticated write) to 0 can disable the
        // cap. Gate like the other SSRF/resource keys. The default is
        // effectively unbounded (1 EiB) and there is no upper ceiling (WP3.11
        // removed the old 100 GiB clamp that blocked ~120 GB ZIMs).
        SettingDef {
            key: KEY_DOWNLOADS_MAX_BYTES,
            default: serde_json::json!(DEFAULT_MAX_BYTES),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_DOWNLOADS_ALLOW_PRIVATE_NETWORKS,
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_ENABLED,
            // H2 (2026-09 review): opt-in default — default-on auto-ingestion
            // from any configured OPDS feed was the untrusted-content
            // cluster; upgraded deployments are flipped by migration 018.
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_URL,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                topology: true,
                // `connect_qbit` (SEC M-1) gates the qB endpoint on
                // `torrent.allow_private_networks`.
                url: Some(UrlPolicy {
                    private_network_flag: Some(KEY_TORRENT_ALLOW_PRIVATE_NETWORKS),
                    allow_loopback: true,
                }),
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_USERNAME,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                topology: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_PASSWORD,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                secret: true,
                ..Default::default()
            },
        },
        SettingDef {
            // SEC M-1: opt-in to point the qBittorrent Web API at a private
            // (RFC1918/ULA/CGNAT) address. Default false — the netguard blocks
            // such IPs so a misconfigured/reused `torrent.url` can't reach an
            // internal service. Loopback is always admitted (local qB); the
            // always-blocked ranges (metadata/link-local/IETF-doc/NAT64) stay
            // blocked even with this on. Runtime-reflective: flipping it
            // changes the connection fingerprint, so the cached client
            // reconnects within one poll tick (like `torrent.url`).
            key: KEY_TORRENT_ALLOW_PRIVATE_NETWORKS,
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_SAVE_PATH,
            default: serde_json::json!("/downloads"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_CATEGORY,
            default: serde_json::json!("zimservice"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_MAX_ACTIVE,
            default: serde_json::json!(4),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_POLL_SECS,
            default: serde_json::json!(5),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_FILE_STRATEGY,
            default: serde_json::json!("hardlink"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_SEED_RATIO,
            default: serde_json::json!(2.0),
            json_type: JsonType::Num,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_TORRENT_KEEP_COMPLETED,
            default: serde_json::json!(true),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        // Shipped-default contract (2026-12-02): the default points at the
        // Kiwix OPDS v2 entries endpoint — the same feed the original Zimi
        // project (epheterson/Zimi) used (`OPDS = "https://opds.library.kiwix.org/v2/entries"`).
        // Verified working 2026-12-02: the `?count=5000` form serves 3693
        // entries in ONE ~4.5 MB response (a single GET — no pagination,
        // deliberate), under the 10 MiB `MAX_OPDS_BYTES` budget. The old
        // default `https://opds.kiwix.com/opds_catalog` is NXDOMAIN (dead
        // host — it made the shipped Catalog page 500 and auto-update
        // impossible). As of the 2026-12 review Kiwix 301-redirects
        // `/v2/entries` → `/catalog/v2/entries`; the app follows the
        // redirect per hop (verified live), so the default keeps working —
        // the default VALUE stays unchanged. Caveat: if the feed ever grows beyond
        // `count=5000` entries it truncates at 5000 — operators can set
        // any URL (incl. LAN mirror feeds) via this setting.
        SettingDef {
            key: KEY_TORRENT_OPDS_URL,
            default: serde_json::json!("https://opds.library.kiwix.org/v2/entries?count=5000"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                // S6: an operator-configurable URL that may point at a
                // private LAN mirror (hostname = topology) — redacted from
                // unauthenticated `GET /settings` callers, like
                // `torrent.url`. (The feed's *contents* — the acquisition
                // URLs themselves — are intentionally NOT redacted from
                // unauthenticated `GET /catalog`; see that handler's
                // module docs.)
                topology: true,
                // `validate_download_url` gates the catalog on
                // `downloads.allow_private_networks`. `allow_loopback`
                // stays `false` to match the fetch-time validation: BOTH
                // catalog fetch paths (`GET /catalog` and
                // `DownloadPoller::opds_check`) route through
                // `netguard::validate_download_url`, which hard-codes
                // loopback OFF — write-time acceptance would persist a
                // value no fetch path can ever use (a permanently broken
                // `http://127.0.0.1:8080/opds`). Loopback OPDS servers
                // are not a supported target.
                url: Some(UrlPolicy {
                    private_network_flag: Some(KEY_DOWNLOADS_ALLOW_PRIVATE_NETWORKS),
                    allow_loopback: false,
                }),
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_TORRENT_AUTO_UPDATE,
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_ENABLED,
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_ENDPOINT,
            default: serde_json::json!("http://localhost:11434/v1"),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                topology: true,
                // The embed client pins allow_private=false at runtime
                // (src/embed/client.rs), so write time must agree: the
                // flag key is `None` = validate with private networks off.
                url: Some(UrlPolicy {
                    private_network_flag: None,
                    allow_loopback: true,
                }),
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_API_KEY,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                secret: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_MODEL,
            default: serde_json::json!(EMBED_DEFAULT_MODEL),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_DIMENSION,
            default: serde_json::json!(EMBED_DEFAULT_DIMENSION),
            json_type: JsonType::Int,
            // 2026-10 review fix: same no-range-check gap as the pipeline
            // factors — a poisoned dimension would only be rejected by
            // pgvector at write time, so bound it at the write (pgvector's
            // own hard max is 16 000 dimensions).
            int_range: Some(1..=16_000),
            policy: SettingPolicy {
                security_sensitive: true,
                env_locked: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_BATCH_SIZE,
            default: serde_json::json!(64),
            json_type: JsonType::Int,
            // 2026-10 review fix: write-time range for the pipeline's
            // `batch_size × max_concurrency` claim product (see
            // `EMBED_CLAIM_LIMIT_CAP` in `src/embed/pipeline.rs`).
            int_range: Some(1..=10_000),
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_MAX_CONCURRENCY,
            default: serde_json::json!(4),
            json_type: JsonType::Int,
            // 2026-10 review fix: the open-mode-writable factor of the
            // pipeline's claim product — an unauthenticated write of a
            // huge value wrapped `claim_limit` into a Postgres-rejected
            // negative `LIMIT` (embedding-pipeline DoS). Bounded here at
            // the write, checked + capped again at the use site.
            int_range: Some(1..=10_000),
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_EMBEDDING_TIMEOUT_SECS,
            default: serde_json::json!(60),
            json_type: JsonType::Int,
            // 2026-10 review fix: same no-range-check gap — bound the
            // per-request timeout at a sensible operator ceiling.
            int_range: Some(1..=3_600),
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_EMBEDDING_HNSW_THRESHOLD,
            default: serde_json::json!(EMBED_DEFAULT_HNSW_THRESHOLD),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy::default(),
        },
        SettingDef {
            key: KEY_ACCESS_MODE,
            default: serde_json::json!(ACCESS_MODE_OPEN),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                env_locked: true,
                api_immutable: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_ACCESS_RATE_LIMIT_RPS,
            default: serde_json::json!(100),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_ACCESS_RATE_LIMIT_BURST,
            default: serde_json::json!(200),
            json_type: JsonType::Int,
            int_range: None,
            policy: SettingPolicy {
                security_sensitive: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_ACCESS_ADMIN_PASSWORD,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                env_locked: true,
                secret: true,
                api_immutable: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_ACCESS_READ_ONLY_TOKEN,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            // Mirrors `access.admin_password` exactly: env-seeded + env-
            // locked + secret + API-immutable. (No `security_sensitive` —
            // like admin_password, the `api_immutable` arm rejects writes
            // first, and the update-path test pins that invariant for every
            // sensitive key.)
            policy: SettingPolicy {
                env_locked: true,
                secret: true,
                api_immutable: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_ACCESS_REQUIRE_AUTH_FOR_READS,
            default: serde_json::json!(false),
            json_type: JsonType::Bool,
            int_range: None,
            policy: SettingPolicy {
                // M-1: env-backed (`REQUIRE_AUTH_FOR_READS`) so an explicit
                // operator value is re-applied on every reload and locks the
                // UI key; the *bind-based startup default* (non-loopback ⇒
                // true) is injected into the env snapshot by
                // `config::Config::apply_require_reads_default` — the seed
                // default above stays `false` (loopback ergonomics).
                env_locked: true,
                ..Default::default()
            },
        },
        SettingDef {
            key: KEY_GENERAL_TRUSTED_PROXY_CIDRS,
            default: serde_json::json!(""),
            json_type: JsonType::Str,
            int_range: None,
            policy: SettingPolicy {
                config_only: true,
                ..Default::default()
            },
        },
    ]
});

/// Look up a setting's policy row by key (`None` = unknown key).
pub fn def(key: &str) -> Option<&SettingDef> {
    SETTING_DEFS.iter().find(|d| d.key == key)
}

/// M-1: whether reads should be gated by default when the operator did not
/// set `REQUIRE_AUTH_FOR_READS` explicitly: a non-loopback bind gates reads
/// by default (an open network-facing read exposes full article content plus
/// unauthenticated expensive work — a DoS vector), while a loopback bind
/// leaves the historical open-reads seed default (`false`) standing so
/// local-dev ergonomics are unchanged.
pub fn require_reads_startup_default(host: &str) -> bool {
    !matches!(host, "127.0.0.1" | "localhost" | "::1")
}

/// The set of all known setting keys (identical to the `default_settings()`
/// key set — the bidirectional test pins that).
pub fn known_keys() -> std::collections::HashSet<&'static str> {
    SETTING_DEFS.iter().map(|d| d.key).collect()
}

/// Whether mutating `key` requires authentication (rejected in open mode).
pub fn is_security_sensitive(key: &str) -> bool {
    def(key).is_some_and(|d| d.policy.security_sensitive)
}

/// Default settings seeded on first run.
///
/// ```
/// let s = zimservice::settings::default_settings();
/// assert!(s.get(zimservice::settings::KEY_ACCESS_MODE).is_some());
/// assert!(s.get(zimservice::settings::KEY_GENERAL_ZIM_DIR).is_some());
/// assert!(s.len() >= 41);
/// ```
pub fn default_settings() -> HashMap<String, serde_json::Value> {
    SETTING_DEFS
        .iter()
        .map(|d| (d.key.to_string(), d.default.clone()))
        .collect()
}

/// Whether a key holds a secret that must be redacted from responses.
pub(crate) fn is_secret_key(key: &str) -> bool {
    def(key).is_some_and(|d| d.policy.secret)
}

/// Redact a secret value for API responses: non-empty string → `"***"`.
pub(crate) fn redact(key: &str, value: &serde_json::Value) -> serde_json::Value {
    if is_secret_key(key) && value.as_str().is_some_and(|s| !s.is_empty()) {
        serde_json::json!("***")
    } else {
        value.clone()
    }
}

/// B4: normalize an `embedding.endpoint` value before storing — strip a
/// case-insensitive trailing `/embeddings`, then trailing `/` (the embed client
/// always re-appends `/embeddings`, so a user-supplied suffix would double it).
/// `http://h/v1/embeddings/` → `http://h/v1`; `http://h/v1` is unchanged.
pub(crate) fn normalize_embedding_endpoint(value: &str) -> String {
    const SUFFIX: &str = "/embeddings";
    let n = SUFFIX.len();
    let v = value.trim_end_matches('/');
    // Boundary-safe case-insensitive suffix test: `get(..)` returns `None` at a
    // non-char-boundary (no panic); a match on the ASCII suffix is always at a
    // boundary. `saturating_sub` guards the shorter-than-suffix case (compares
    // the whole string → no false positive).
    let tail = v.get(v.len().saturating_sub(n)..);
    let stripped = if tail.is_some_and(|t| t.eq_ignore_ascii_case(SUFFIX)) {
        &v[..v.len() - n]
    } else {
        v
    };
    stripped.trim_end_matches('/').to_string()
}

/// Check a setting value against its expected JSON type (the `json_type`
/// column of [`SETTING_DEFS`]; `None` = unknown key or no mismatch) and,
/// for `Int` rows with a declared `int_range`, against that range (the
/// 2026-10 review fix: out-of-range values must be rejected at the write,
/// before they can reach a downstream `as` narrowing or a checked
/// arithmetic cap).
pub(crate) fn type_mismatch(key: &str, value: &serde_json::Value) -> Option<String> {
    let def = def(key)?;
    let expected = def.json_type;
    let ok = match expected {
        JsonType::Str => value.is_string(),
        JsonType::Int => value.is_i64() || value.is_u64(),
        JsonType::Num => value.is_number(),
        JsonType::Bool => value.is_boolean(),
    };
    if !ok {
        let want = match expected {
            JsonType::Str => "a string",
            JsonType::Int => "an integer",
            JsonType::Num => "a number",
            JsonType::Bool => "a boolean",
        };
        return Some(format!(
            "{key}: expected {want}, got {}",
            value_type_name(value)
        ));
    }
    // Range gate (declared rows only): a `u64` beyond `i64::MAX` passed the
    // type check above but has no `i64` form — it is outside every declared
    // range (all of which end far below `i64::MAX`), so reject it too.
    if let Some(range) = &def.int_range {
        let in_range = value.as_i64().is_some_and(|n| range.contains(&n));
        if !in_range {
            return Some(format!("{key}: out of range — must be in {range:?}"));
        }
    }
    None
}

fn value_type_name(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "a boolean",
        serde_json::Value::Number(_) => "a number",
        serde_json::Value::String(_) => "a string",
        serde_json::Value::Array(_) => "an array",
        serde_json::Value::Object(_) => "an object",
    }
}

/// Apply the startup env snapshot to a settings map (non-empty wins).
/// Snapshot values are parsed per the setting's `json_type` ([`def`]):
/// `Bool`/`Int`/`Num` keys get a typed `Value` (so `get_typed` and the
/// `json_type` check both see a well-formed value), unparseable values are
/// ignored (same as the pre-snapshot code), and `Str` keys — or keys with no
/// table row — stay raw strings. Pure and DB-free so the override semantics
/// are unit-testable.
pub(crate) fn apply_env_snapshot(
    map: &mut HashMap<String, serde_json::Value>,
    snapshot: &HashMap<String, String>,
) {
    for (key, raw) in snapshot {
        if raw.is_empty() {
            continue;
        }
        if let Some(value) = parse_snapshot_value(key, raw) {
            map.insert(key.clone(), value);
        }
    }
}

/// Parse one raw env-snapshot string into the `Value` the setting's
/// `json_type` expects (`Str` → string; `Bool` → `true`/`false`, case-
/// insensitive; `Int` → `i64`; `Num` → `f64`). `None` = unparseable or no
/// table row → the caller leaves the previous value in place. Dispatching on
/// the def (rather than a per-key special case) means a future
/// `Bool`/`Int`/`Num` key added to the snapshot parses correctly without a
/// second code change — the class of bug this replaced: `access.
/// require_auth_for_reads` was stored as the string `"true"`, which
/// `get_typed::<bool>` cannot deserialize, so read-gating silently fell back
/// to its seed default in every non-loopback deployment.
fn parse_snapshot_value(key: &str, raw: &str) -> Option<serde_json::Value> {
    match def(key)?.json_type {
        JsonType::Str => Some(serde_json::Value::String(raw.to_string())),
        JsonType::Bool => {
            if raw.eq_ignore_ascii_case("true") {
                Some(serde_json::json!(true))
            } else if raw.eq_ignore_ascii_case("false") {
                Some(serde_json::json!(false))
            } else {
                None
            }
        }
        JsonType::Int => raw.parse::<i64>().ok().map(|n| serde_json::json!(n)),
        JsonType::Num => raw.parse::<f64>().ok().map(|n| serde_json::json!(n)),
    }
}

/// Overwrite the `general.*` display keys from the process `Config`, the
/// authoritative source (the settings table is a stale second copy). Typed
/// JSON: `general.port` is written as a number so it passes [`type_mismatch`]
/// and the UI renders a number. Pure + DB-free, like [`apply_env_snapshot`].
pub(crate) fn sync_config_values(
    map: &mut HashMap<String, serde_json::Value>,
    config: &crate::config::Config,
) {
    map.insert(
        KEY_GENERAL_ZIM_DIR.into(),
        serde_json::json!(config.zim_dir.to_string_lossy()),
    );
    map.insert(
        KEY_GENERAL_HOST.into(),
        serde_json::json!(config.host.as_str()),
    );
    map.insert(
        KEY_GENERAL_PORT.into(),
        serde_json::json!(config.port as i64),
    );
    map.insert(
        KEY_GENERAL_LOG_LEVEL.into(),
        serde_json::json!(config.log_level.as_str()),
    );
}

/// The seed default for `key` from `default_settings()` — the single source
/// of truth for the typed accessors' fallbacks (previously each literal had
/// to be kept in sync with the seed by hand — D1c). Backed by a `LazyLock`
/// so the seed map is built once.
pub(crate) fn default_value(key: &str) -> serde_json::Value {
    static DEFAULTS: std::sync::LazyLock<HashMap<String, serde_json::Value>> =
        std::sync::LazyLock::new(default_settings);
    DEFAULTS
        .get(key)
        .cloned()
        .unwrap_or(serde_json::Value::Null)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    /// The 8 typed-accessor keys (5 plain `get_typed` accessors + the 3
    /// hand-written clamped/Option accessors) with the `JsonType` family their
    /// Rust return type requires: usize/i32/u64 → Int (a Num row also admits
    /// integers), f64 → Num, bool → Bool, String → Str.
    const ACCESSOR_KEYS: &[(&str, JsonType)] = &[
        (KEY_SEARCH_TRGM_THRESHOLD, JsonType::Num),
        (KEY_DOWNLOADS_ALLOW_PRIVATE_NETWORKS, JsonType::Bool),
        (KEY_TORRENT_ENABLED, JsonType::Bool),
        (KEY_TORRENT_MAX_ACTIVE, JsonType::Int),
        (KEY_TORRENT_POLL_SECS, JsonType::Int),
        (KEY_EMBEDDING_ENABLED, JsonType::Bool),
        (KEY_ACCESS_MODE, JsonType::Str),
        (KEY_ACCESS_REQUIRE_AUTH_FOR_READS, JsonType::Bool),
    ];

    #[test]
    fn default_settings_seeds_all_typed_accessor_keys() {
        // Pins the seed set the typed accessors' `unwrap_or` fallbacks rely
        // on + table↔accessor agreement: every typed-accessor key must exist
        // in `SETTING_DEFS` and its row's `json_type` must be able to serve
        // the accessor's Rust type (int-typed accessors accept Int or Num;
        // the exact `JsonType` expected per Rust type is pinned by the pairs
        // list above). Add a pair whenever a new typed accessor is
        // introduced.
        for (key, want) in ACCESSOR_KEYS {
            let d = def(key)
                .unwrap_or_else(|| panic!("missing SETTING_DEFS row for accessor key {key:?}"));
            let got = d.json_type;
            assert!(
                got == *want || (matches!(want, JsonType::Int) && got == JsonType::Num),
                "accessor {key:?} wants {want:?}, SETTING_DEFS row says {got:?}"
            );
        }
    }

    #[test]
    fn torrent_opds_url_seed_default_points_at_working_feed() {
        // Recurrence-prevention pin (themed review 2026-12): the shipped
        // default must stay on the working Kiwix OPDS v2 entries endpoint —
        // a revert to the NXDOMAIN-dead `opds.kiwix.com/opds_catalog`
        // silently breaks the Catalog page (500) and OPDS auto-update for
        // every fresh install, and no other test would catch it.
        assert_eq!(
            default_settings().get(KEY_TORRENT_OPDS_URL),
            Some(&serde_json::json!(
                "https://opds.library.kiwix.org/v2/entries?count=5000"
            ))
        );
    }

    #[test]
    fn torrent_enabled_seed_default_is_opt_in_false() {
        // H2 (2026-09 review): a fresh install must NOT auto-ingest from a
        // configured OPDS feed until the operator enables acquisition —
        // the seed default is the fresh-install half of that (the
        // upgraded-deployment half is migration 018, pinned by
        // tests/integration/migrations.rs).
        assert_eq!(
            default_settings().get(KEY_TORRENT_ENABLED),
            Some(&serde_json::json!(false))
        );
    }

    #[test]
    fn setting_defs_bidirectional_seed_coverage() {
        // (a) Every `SETTING_DEFS` key appears in `default_settings()` with an
        // equal `Value` and a `default` whose JSON type matches `json_type`.
        // (b) Every `default_settings()` key appears in `SETTING_DEFS`.
        // Drift between the table and the DB seed fails CI here.
        let seeds = default_settings();
        let keys: std::collections::HashSet<&'static str> =
            SETTING_DEFS.iter().map(|d| d.key).collect();
        for d in SETTING_DEFS.iter() {
            let key = d.key;
            let v = seeds
                .get(key)
                .unwrap_or_else(|| panic!("missing seed for {key:?}"));
            assert_eq!(v, &d.default, "seed default drifted for {key:?}");
            let ok = match d.json_type {
                JsonType::Str => d.default.is_string(),
                JsonType::Int => d.default.is_i64() || d.default.is_u64(),
                JsonType::Num => d.default.is_number(),
                JsonType::Bool => d.default.is_boolean(),
            };
            assert!(
                ok,
                "default for {key:?} does not match json_type {:?}",
                d.json_type
            );
        }
        for key in seeds.keys() {
            assert!(keys.contains(key.as_str()), "un-tabled seed key {key:?}");
        }
    }

    /// 2026-09-18 review (open mode): pin the EXACT set of settings keys an
    /// unauthenticated (open-mode) caller may write. `SettingsCache::update`
    /// rejects, in order: `api_immutable`, `config_only`, unknown keys, type
    /// mismatches, then `!authenticated && is_security_sensitive` — so the
    /// open-mode-writable surface is precisely the keys that are none of the
    /// first, last, or both. This test makes that surface explicit: a future
    /// key added without a conscious decision (sensitive or not) fails here.
    #[test]
    fn open_mode_writable_surface_is_pinned() {
        // The intended open-mode-writable surface as of 2026-09-18: search
        // tuning, torrent behaviour, embedding tuning, and read-gating.
        // Deliberately excluded: every `general.*` key (`config_only` — env
        // at startup, restart required), `access.mode` (api_immutable), and
        // every `security_sensitive` key (credentials, SSRF policy, secret-
        // bearing integrations).
        const EXPECTED_OPEN_WRITABLE: &[&str] = &[
            "access.require_auth_for_reads",
            "embedding.hnsw_threshold",
            "embedding.max_concurrency",
            "search.default_limit",
            "search.fts_weight",
            "search.max_limit",
            "search.trgm_threshold",
            "search.trgm_weight",
            "search.vector_weight",
            "torrent.category",
            "torrent.enabled",
            "torrent.file_strategy",
            "torrent.keep_completed",
            "torrent.max_active",
            "torrent.poll_secs",
            "torrent.seed_ratio",
        ];
        let mut open_writable: Vec<&str> = Vec::new();
        for d in SETTING_DEFS.iter() {
            if !d.policy.api_immutable && !d.policy.config_only && !d.policy.security_sensitive {
                open_writable.push(d.key);
            }
        }
        open_writable.sort_unstable();
        let mut expected: Vec<&str> = EXPECTED_OPEN_WRITABLE.to_vec();
        expected.sort_unstable();
        assert_eq!(
            open_writable, expected,
            "open-mode-writable settings surface drifted — extend the \"
             \"expected list deliberately (and document the risk) if this is intended"
        );
        // Defense in depth: the open-writable surface must never contain a
        // secret key or a key whose name reads like a credential.
        for key in &open_writable {
            let d = def(key).expect("tabled key");
            assert!(!d.policy.secret, "{key} is secret yet open-writable");
            assert!(
                !key.contains("password") && !key.contains("token") && !key.contains("api_key"),
                "{key} reads like a credential yet is open-writable"
            );
        }
    }

    /// 2026-09-18 review (unbounded `downloads.max_bytes` DoS vector): the
    /// effectively-unbounded 1 EiB default is now capped at 512 GiB — far
    /// above any real ZIM (English Wikipedia ≈ 111 GiB) while bounding a
    /// single download's disk blast radius. Raising it further remains an
    /// explicit, authenticated operator decision via `PUT /settings`.
    #[test]
    fn downloads_max_bytes_default_is_bounded() {
        assert_eq!(DEFAULT_MAX_BYTES, 512 * 1024 * 1024 * 1024);
        let d = def(KEY_DOWNLOADS_MAX_BYTES).expect("key tabled");
        assert_eq!(d.default, serde_json::json!(DEFAULT_MAX_BYTES));
    }

    /// FIELDS drift guard (Ponytail SIMPLIFY #2 / ARCH #2): the web UI's
    /// `web/settings.js` FIELDS map and `SETTING_DEFS` must agree in both
    /// directions — a FIELDS key missing from the table would render an
    /// orphan row, and a table key missing from FIELDS would render without
    /// label/description. The `config_only` guidance is conveyed by the
    /// server's `locked: true` ("environment (not runtime)") rendering, so
    /// no FIELDS entry may carry a `restart` flag (the former tag was
    /// redundant: those fields render disabled and can never be edited).
    #[test]
    fn web_settings_fields_match_setting_defs() {
        let js = include_str!("../../web/settings.js");
        let body = js
            .get(
                js.find("const FIELDS = {").expect("FIELDS map")
                    ..js.find("const CAT_ORDER").expect("CAT_ORDER"),
            )
            .expect("FIELDS body");

        // A 2-space-indented, single-quoted line starts a FIELDS entry; the
        // entry's text runs to the next such line.
        let mut entries: Vec<(String, String)> = Vec::new();
        let mut cur: Option<(String, Vec<&str>)> = None;
        for line in body.lines() {
            if line.starts_with("  '") {
                if let Some((k, lns)) = cur.take() {
                    entries.push((k, lns.join("\n")));
                }
                let key = line
                    .trim_start()
                    .split('\'')
                    .nth(1)
                    .unwrap_or("")
                    .to_string();
                cur = Some((key, vec![line]));
            } else if let Some((_, lns)) = cur.as_mut() {
                lns.push(line);
            }
        }
        if let Some((k, lns)) = cur.take() {
            entries.push((k, lns.join("\n")));
        }
        assert!(
            !entries.is_empty(),
            "no FIELDS entries parsed — guard is vacuous"
        );

        let known = known_keys();
        let js_keys: std::collections::HashSet<&str> =
            entries.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            js_keys.len(),
            entries.len(),
            "duplicate FIELDS entries: {js_keys:?}"
        );

        // JS → Rust: every FIELDS key is a known setting, and no entry
        // carries the (removed) `restart` flag.
        for (key, text) in &entries {
            def(key).unwrap_or_else(|| panic!("FIELDS key {key:?} is not a known setting"));
            assert!(
                !text.contains("restart: true"),
                "restart flag for {key:?} is vestigial — config_only keys render \
                 disabled with the server's 🔒 env-lock tag; drop the flag"
            );
        }

        // Rust → JS: every known setting has a FIELDS entry (a new setting
        // added to the table must be added to the UI at the same time).
        for key in known.iter() {
            assert!(
                js_keys.contains(key),
                "known setting {key:?} is missing from web/settings.js FIELDS"
            );
        }
    }

    #[test]
    fn web_settings_categories_match_setting_defs() {
        // CAT_ORDER + CAT_NAMES wiring guard (TESTS F2): the settings page
        // renders one section per category, keyed by each setting's category
        // (the prefix before the first `.`). A category missing from
        // CAT_ORDER falls back to "unknown category last" and one missing
        // from CAT_NAMES renders its raw key as the heading. Both directions
        // pinned, so a new category added to the table must be added to the
        // UI at the same time (the new `downloads` category is this case).
        let js = include_str!("../../web/settings.js");

        let mut known_cats = std::collections::BTreeSet::new();
        for key in known_keys().iter() {
            known_cats.insert(key.split('.').next().unwrap_or("general").to_string());
        }

        // CAT_ORDER: a single-line single-quoted JS array.
        let order_line = js
            .lines()
            .find(|l| l.starts_with("const CAT_ORDER ="))
            .expect("CAT_ORDER line");
        let inner = order_line
            .split_once("[")
            .expect("CAT_ORDER array")
            .1
            .trim_end_matches("];")
            .trim();
        let order: Vec<String> = inner
            .split(',')
            .filter_map(|s| {
                s.trim()
                    .strip_prefix("'")
                    .and_then(|s| s.split_once("'").map(|(a, _)| a))
            })
            .map(ToString::to_string)
            .collect();
        assert!(
            !order.is_empty(),
            "no CAT_ORDER entries parsed — guard is vacuous"
        );
        let order_set: std::collections::BTreeSet<&str> =
            order.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            order_set.len(),
            order.len(),
            "duplicate CAT_ORDER entries: {order:?}"
        );

        // CAT_NAMES: a 2-space-indented `key: 'Name',` block.
        let names_start = js.find("const CAT_NAMES = {").expect("CAT_NAMES map");
        let names_close = js[names_start..].find("};").expect("CAT_NAMES close") + names_start;
        let names_block = js.get(names_start..names_close).expect("CAT_NAMES body");
        let mut names = std::collections::BTreeSet::new();
        for line in names_block.lines() {
            let line = line.trim();
            if line.starts_with("const") {
                continue;
            }
            if let Some(key) = line.split(':').next() {
                let key = key.trim();
                if !key.is_empty() {
                    names.insert(key.to_string());
                }
            }
        }

        // Rust -> JS: every in-use category is ordered and named.
        for cat in &known_cats {
            assert!(
                order_set.contains(cat.as_str()),
                "in-use category {cat:?} is missing from web/settings.js CAT_ORDER"
            );
            assert!(
                names.contains(cat),
                "in-use category {cat:?} is missing from web/settings.js CAT_NAMES"
            );
        }

        // JS -> Rust: no dead categories (order/name with no setting behind it).
        for cat in &order_set {
            assert!(
                known_cats.contains(*cat),
                "CAT_ORDER category {cat:?} has no matching setting key"
            );
        }
        for cat in &names {
            assert!(
                order_set.contains(cat.as_str()),
                "CAT_NAMES category {cat:?} is not in CAT_ORDER"
            );
        }
    }

    #[test]
    fn parse_snapshot_value_dispatches_on_json_type() {
        // Str → raw string; Bool → real boolean (case-insensitive),
        // unparseable → None; Int → i64; Num → f64; unknown key → None
        // (the caller leaves the previous value in place).
        assert_eq!(
            parse_snapshot_value(KEY_ACCESS_MODE, "password"),
            Some(serde_json::json!("password"))
        );
        assert_eq!(
            parse_snapshot_value(KEY_ACCESS_REQUIRE_AUTH_FOR_READS, "true"),
            Some(serde_json::json!(true))
        );
        assert_eq!(
            parse_snapshot_value(KEY_ACCESS_REQUIRE_AUTH_FOR_READS, "FALSE"),
            Some(serde_json::json!(false))
        );
        assert_eq!(
            parse_snapshot_value(KEY_ACCESS_REQUIRE_AUTH_FOR_READS, "maybe"),
            None
        );
        assert_eq!(
            parse_snapshot_value(KEY_TORRENT_MAX_ACTIVE, "5"),
            Some(serde_json::json!(5))
        );
        assert_eq!(parse_snapshot_value(KEY_TORRENT_MAX_ACTIVE, "5.5"), None);
        assert_eq!(
            parse_snapshot_value(KEY_SEARCH_FTS_WEIGHT, "0.6"),
            Some(serde_json::json!(0.6))
        );
        assert_eq!(
            parse_snapshot_value("not.a.real.key", "x"),
            None,
            "unknown key must not be force-parsed"
        );
    }

    // ── 2026-10 review fix: write-time `Int` range validation ──────────────

    #[test]
    fn int_range_rejects_out_of_range_embedding_values() {
        // In-range values pass (including the corners).
        assert!(type_mismatch(KEY_EMBEDDING_BATCH_SIZE, &serde_json::json!(1)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_BATCH_SIZE, &serde_json::json!(10_000)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(4)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(10_000)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_DIMENSION, &serde_json::json!(768)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_DIMENSION, &serde_json::json!(16_000)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_TIMEOUT_SECS, &serde_json::json!(60)).is_none());
        assert!(type_mismatch(KEY_EMBEDDING_TIMEOUT_SECS, &serde_json::json!(3_600)).is_none());
        // Out of range: below the floor.
        assert!(type_mismatch(KEY_EMBEDDING_BATCH_SIZE, &serde_json::json!(0)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(0)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_DIMENSION, &serde_json::json!(0)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_TIMEOUT_SECS, &serde_json::json!(0)).is_some());
        // Out of range: above the ceiling (the overflow trigger).
        assert!(type_mismatch(KEY_EMBEDDING_BATCH_SIZE, &serde_json::json!(10_001)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(10_001)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_DIMENSION, &serde_json::json!(16_001)).is_some());
        assert!(type_mismatch(KEY_EMBEDDING_TIMEOUT_SECS, &serde_json::json!(3_601)).is_some());
    }

    #[test]
    fn int_range_rejects_u64_beyond_i64_max() {
        // A `u64` beyond `i64::MAX` passes the `Int` type check but has no
        // `i64` form — it must be rejected by the range gate, not smuggled
        // through to a downstream `as i64` narrowing (the original overflow).
        assert!(
            type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(u64::MAX)).is_some()
        );
        assert!(type_mismatch(
            KEY_EMBEDDING_BATCH_SIZE,
            &serde_json::json!(i64::MAX as u64 + 1)
        )
        .is_some());
    }

    #[test]
    fn int_range_message_names_the_key_and_range() {
        let msg = type_mismatch(KEY_EMBEDDING_MAX_CONCURRENCY, &serde_json::json!(i64::MAX))
            .expect("out of range");
        assert!(
            msg.starts_with("embedding.max_concurrency: out of range"),
            "msg: {msg}"
        );
        assert!(msg.contains("1..=10000"), "msg: {msg}");
    }

    #[test]
    fn int_range_does_not_affect_unranged_int_keys() {
        // `None` rows keep accepting any `i64`/`u64` (no behavior change for
        // the many `Int` settings with no downstream arithmetic).
        assert!(
            type_mismatch(KEY_EMBEDDING_HNSW_THRESHOLD, &serde_json::json!(i64::MAX)).is_none()
        );
        assert!(type_mismatch(KEY_GENERAL_PORT, &serde_json::json!(i64::MIN)).is_none());
        assert!(type_mismatch(KEY_TORRENT_MAX_ACTIVE, &serde_json::json!(u64::MAX)).is_none());
    }

    #[test]
    fn int_range_defaults_are_within_their_ranges() {
        // The seed defaults must pass their own range gate — a default
        // outside its range would reject the seed on first load.
        for key in [
            KEY_EMBEDDING_BATCH_SIZE,
            KEY_EMBEDDING_MAX_CONCURRENCY,
            KEY_EMBEDDING_DIMENSION,
            KEY_EMBEDDING_TIMEOUT_SECS,
        ] {
            let d = def(key).expect("tabled key");
            let Some(range) = &d.int_range else {
                panic!("range declared");
            };
            let v = default_value(key);
            let in_range = v.as_i64().is_some_and(|n| range.contains(&n));
            assert!(in_range, "default {v} for {key} outside {range:?}");
        }
    }
}
