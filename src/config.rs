//! Process configuration: environment overrides + validation.
//!
//! `Config::load()` merges compiled-in defaults with env overrides and
//! validates ranges; it also owns the env→settings lock/snapshot helpers
//! used at startup to lock env-provided settings and to seed defaults.
use std::collections::HashMap;
use std::path::PathBuf;

use crate::error::{Error, Result};
use crate::settings::{
    KEY_ACCESS_ADMIN_PASSWORD, KEY_ACCESS_MODE, KEY_ACCESS_READ_ONLY_TOKEN,
    KEY_ACCESS_REQUIRE_AUTH_FOR_READS, KEY_EMBEDDING_API_KEY, KEY_EMBEDDING_DIMENSION,
    KEY_EMBEDDING_ENDPOINT, KEY_EMBEDDING_MODEL, KEY_GENERAL_CORS_ORIGINS, KEY_GENERAL_HOST,
    KEY_GENERAL_PORT, KEY_GENERAL_TRUSTED_PROXY_CIDRS, KEY_GENERAL_ZIM_DIR, KEY_TORRENT_PASSWORD,
    KEY_TORRENT_URL, KEY_TORRENT_USERNAME,
};

/// Application configuration, loaded from env + compiled-in defaults.
///
/// Precedence: env var > compiled-in default.
///
/// This only holds startup/process concerns. Per-instance tunables (search
/// weights, embedding endpoint/model, torrent save path / category / max
/// active, etc.) live in the `settings` table (`SettingsCache`), not here —
/// they are runtime-editable and seed from env where applicable.
#[derive(Clone)]
pub struct Config {
    /// Directory scanned for `.zim` archives (`ZIM_DIR`, default `/zims`).
    pub zim_dir: PathBuf,
    /// Postgres connection string (`DATABASE_URL`). All writes and DDL
    /// always go to this pool, regardless of
    /// [`Config::read_database_url`].
    pub database_url: String,
    /// Optional read-replica Postgres connection string
    /// (`DATABASE_URL_READ`); `None` when the env var is absent, which is
    /// the documented single-pool default (current behavior). Same
    /// scheme/`sslmode` validation as `DATABASE_URL` (both are parsed by
    /// the same `PgConnectOptions` path in [`crate::db::pool`], so a
    /// malformed read URL fails startup exactly like a malformed primary
    /// URL). When set, foreground READ checkouts — search arms, `suggest`,
    /// the `ensure_trgm` slow path, `/snippet`, `/random`, the article-read
    /// DB fallback, and the `/health` db probe — route to the pool built
    /// from this URL; the primary pool stays authoritative for all writes.
    /// When the replica is unreachable the read paths fail (503) rather
    /// than failing over silently — `/diagnostic` (`pool_read`) is the
    /// operator's pre-503 signal, and unsetting the var reverts to
    /// single-pool.
    pub read_database_url: Option<String>,
    /// Postgres connection pool size (`DB_POOL_SIZE`, default 20).
    pub db_pool_size: u32,
    /// HTTP bind address (`HOST`, default `127.0.0.1`).
    pub host: String,
    /// HTTP port (`PORT`, default 8899).
    pub port: u16,
    /// Tracing log level (`LOG_LEVEL`, default `info`).
    pub log_level: String,

    // Torrent (qBittorrent Web API endpoint only — category / save path /
    // max-active are settings-table keys, not process config).
    /// qBittorrent Web API endpoint (`QBITTORRENT_URL`); its presence enables
    /// torrent support — the `torrent.enabled` setting gates the poller.
    pub torrent_url: Option<String>,
    /// qBittorrent Web API username (`QBITTORRENT_USER`, default empty).
    pub torrent_user: String,
    /// qBittorrent Web API password (`QBITTORRENT_PASS`, default empty).
    pub torrent_pass: String,

    // Single-instance opt-outs (read by `cmd_serve` / `cmd_mcp`, not by the
    // runtime settings table): m-7 partial opt-out (`ZIMSERVICE_ALLOW_MULTI_DB`
    // = exact "1") and the stdio MCP auth password (DEC-2, `MCP_AUTH_PASSWORD`).
    /// Set only when `ZIMSERVICE_ALLOW_MULTI_DB` is exactly `"1"` — any other
    /// value keeps the full single-instance guard enforced.
    pub allow_multi_db: bool,
    /// stdio MCP session password (`MCP_AUTH_PASSWORD`); `None` when unset.
    pub mcp_auth_password: Option<String>,
    /// Master key for encrypting the secret settings at rest in the
    /// `settings` table (`SECURITY_KEY`; SEC-L5). `None` keeps the legacy
    /// plaintext behavior (+ the startup plaintext warning); `Some(key)`
    /// stores the three at-rest-encrypted settings
    /// (`settings::encrypt::ENCRYPTED_AT_REST_KEYS`) AES-256-GCM-encrypted
    /// — the KEK is HKDF-SHA256-derived per `SettingsCache`, the raw key
    /// is never stored, and a set-but-empty value is treated as unset.
    pub security_key: Option<String>,
}

/// Manual `Debug` (SEC-L3): the derived impl would let any `{:?}` or
/// `tracing::debug!(?config)` print the key material — `security_key`,
/// `torrent_pass`, `mcp_auth_password` render as `"***"`/`None`, and
/// `database_url` / `read_database_url` render as `"***"`/`None` too —
/// the Postgres DSNs embed their credentials
/// (`postgres://user:password@host/db`). An empty `torrent_pass` or
/// `database_url` renders as the empty string (nothing to leak); every
/// other field renders as-is. `Clone` stays derived.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("zim_dir", &self.zim_dir)
            .field(
                "database_url",
                &if self.database_url.is_empty() {
                    ""
                } else {
                    "***"
                },
            )
            .field(
                "read_database_url",
                &self.read_database_url.as_ref().map(|_| "***"),
            )
            .field("db_pool_size", &self.db_pool_size)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("log_level", &self.log_level)
            .field("torrent_url", &self.torrent_url)
            .field("torrent_user", &self.torrent_user)
            .field(
                "torrent_pass",
                &if self.torrent_pass.is_empty() {
                    ""
                } else {
                    "***"
                },
            )
            .field("allow_multi_db", &self.allow_multi_db)
            .field(
                "mcp_auth_password",
                &self.mcp_auth_password.as_ref().map(|_| "***"),
            )
            .field("security_key", &self.security_key.as_ref().map(|_| "***"))
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            zim_dir: PathBuf::from("/zims"),
            database_url: "postgres://localhost:5432/zimservice".into(),
            read_database_url: None,
            db_pool_size: 20,
            host: "127.0.0.1".into(),
            port: 8899,
            log_level: "info".into(),
            torrent_url: None,
            torrent_user: String::new(),
            torrent_pass: String::new(),
            allow_multi_db: false,
            mcp_auth_password: None,
            security_key: None,
        }
    }
}

/// All env-backed settings: `(settings_key, env_var, in_snapshot)`.
/// `in_snapshot` marks the subset `SettingsCache::reload()` re-applies on every
/// reload. Both `locked_env_settings` (every key whose env var is set) and
/// `env_settings_snapshot` (the in-snapshot keys with non-empty values) derive
/// from this single table (L5), so the two can't drift.
///
/// The 14 settings-table rows set `policy.env_locked = true` in
/// `settings::SETTING_DEFS` (static eligibility only); `database.url` is the
/// documented 1-entry exception — it is process config, not a settings-table
/// row, so it has no `SETTING_DEFS` row and stays here.
const ENV_SETTING_KEYS: [(&str, &str, bool); 17] = [
    (KEY_GENERAL_ZIM_DIR, "ZIM_DIR", false),
    (KEY_GENERAL_PORT, "PORT", false),
    (KEY_GENERAL_HOST, "HOST", false),
    (KEY_GENERAL_TRUSTED_PROXY_CIDRS, "TRUSTED_PROXY_CIDRS", true),
    (KEY_GENERAL_CORS_ORIGINS, "CORS_ORIGINS", true),
    ("database.url", "DATABASE_URL", false),
    (KEY_TORRENT_URL, "QBITTORRENT_URL", false),
    (KEY_TORRENT_USERNAME, "QBITTORRENT_USER", false),
    (KEY_TORRENT_PASSWORD, "QBITTORRENT_PASS", false),
    (KEY_EMBEDDING_ENDPOINT, "EMBEDDING_ENDPOINT", true),
    (KEY_EMBEDDING_API_KEY, "EMBEDDING_API_KEY", true),
    (KEY_EMBEDDING_MODEL, "EMBEDDING_MODEL", true),
    (KEY_EMBEDDING_DIMENSION, "EMBEDDING_DIM", true),
    (KEY_ACCESS_MODE, "ACCESS_MODE", true),
    (KEY_ACCESS_ADMIN_PASSWORD, "AUTH_PASSWORD", true),
    (KEY_ACCESS_READ_ONLY_TOKEN, "READ_ONLY_TOKEN", true),
    (
        KEY_ACCESS_REQUIRE_AUTH_FOR_READS,
        "REQUIRE_AUTH_FOR_READS",
        true,
    ),
];

impl Config {
    /// Load config from compiled-in defaults + environment variables.
    ///
    /// The service is configured exclusively by environment variables (see
    /// the README) and the runtime-editable `settings` table; there is no
    /// config file.
    pub fn load() -> Result<Self> {
        let mut config = Self::default();
        config.apply_env(&|key| std::env::var(key).ok())?;
        Ok(config)
    }

    /// Apply environment-variable overrides on top of a base config.
    ///
    /// `get` is an injected env-var lookup so callers (and unit tests) can
    /// supply values without mutating the process-global environment — which
    /// would race with parallel tests. Precedence is env > default.
    pub(crate) fn apply_env(&mut self, get: &dyn Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = get("ZIM_DIR") {
            self.zim_dir = PathBuf::from(v);
        }
        if let Some(v) = get("DATABASE_URL") {
            self.database_url = v;
        }
        // Optional read replica: absent = `None` = current single-pool
        // behavior. No validation here — the read pool builder in
        // `db::pool` runs the same scheme/sslmode checks as `DATABASE_URL`
        // at startup (both go through `PgConnectOptions::from_str`).
        if let Some(v) = get("DATABASE_URL_READ") {
            self.read_database_url = Some(v);
        }
        if let Some(v) = get("DB_POOL_SIZE") {
            self.db_pool_size = v
                .parse()
                .map_err(|e| Error::Config(format!("DB_POOL_SIZE: {e}")))?;
        }
        if let Some(v) = get("PORT") {
            self.port = v.parse().map_err(|e| Error::Config(format!("PORT: {e}")))?;
        }
        if let Some(v) = get("HOST") {
            self.host = v;
        }
        if let Some(v) = get("LOG_LEVEL") {
            self.log_level = v;
        }

        // Torrent (qBittorrent endpoint). The endpoint's presence is what
        // enables torrent support; the `torrent.enabled` setting gates the
        // poller independently (settings table).
        if let Some(v) = get("QBITTORRENT_URL") {
            self.torrent_url = Some(v);
        }
        if let Some(v) = get("QBITTORRENT_USER") {
            self.torrent_user = v;
        }
        if let Some(v) = get("QBITTORRENT_PASS") {
            self.torrent_pass = v;
        }

        // m-7: the per-DB advisory lock is best-effort only when the env var
        // is exactly "1" (any other value — incl. "0"/"true"/"" — leaves the
        // full guard enforced). Mirrors the `matches!` the guard site used
        // before this was routed through `Config`.
        self.allow_multi_db = matches!(get("ZIMSERVICE_ALLOW_MULTI_DB"), Some(v) if v == "1");
        // DEC-2: stdio MCP session password, verified against the configured
        // admin password in `cmd_mcp` (fail-closed in password mode).
        if let Some(v) = get("MCP_AUTH_PASSWORD") {
            self.mcp_auth_password = Some(v);
        }
        // SEC-L5: at-rest encryption master key for the secret settings.
        // A set-but-empty value is treated as unset — an empty key would
        // derive a real (but meaningless) KEK and silently enable
        // encryption nobody asked for; the env convention (set-but-empty
        // = unset, see `locked_env_settings`) applies here too.
        if let Some(v) = get("SECURITY_KEY").filter(|v| !v.is_empty()) {
            self.security_key = Some(v);
        }
        Ok(())
    }

    /// List of (key, env_var) pairs that lock settings in the UI.
    ///
    /// `get` is the env getter (injected for testability — L14); a variable
    /// set to a non-empty value locks the key. A set-but-empty var is
    /// treated as unset — consistent with [`Config::env_settings_snapshot`], which
    /// also skips empty values: the snapshot never re-applies an empty var,
    /// so locking the UI key for it would be misleading. The rule applies
    /// uniformly to every key in `ENV_SETTING_KEYS`. Derived from that
    /// table (L5).
    pub fn locked_env_settings(
        &self,
        get: &dyn Fn(&str) -> Option<String>,
    ) -> HashMap<String, String> {
        let mut locked = HashMap::new();
        for (key, var, _in_snapshot) in ENV_SETTING_KEYS {
            if get(var).is_some_and(|v| !v.is_empty()) {
                locked.insert(key.to_string(), var.to_string());
            }
        }
        locked
    }

    /// Snapshot of the env vars that `SettingsCache::reload()` re-applies on
    /// every reload, as **settings-key → raw value** (non-empty only).
    ///
    /// Captured once at startup so a later `reload()` sees the same overrides
    /// the process started with, instead of re-reading the process env (which
    /// can drift if the env is mutated). Values stay raw strings; the typed
    /// parse happens in `settings::apply_env_snapshot` per each key's
    /// `json_type`.
    pub fn env_settings_snapshot(
        &self,
        get: &dyn Fn(&str) -> Option<String>,
    ) -> HashMap<String, String> {
        let mut snap = HashMap::new();
        for (key, var, in_snapshot) in ENV_SETTING_KEYS {
            if in_snapshot {
                if let Some(v) = get(var) {
                    if !v.is_empty() {
                        snap.insert(key.to_string(), v);
                    }
                }
            }
        }
        snap
    }

    /// M-1: apply the startup default for `access.require_auth_for_reads` to
    /// a reload snapshot: when the operator did **not** set
    /// `REQUIRE_AUTH_FOR_READS` (key absent) and the bind is non-loopback,
    /// inject `"true"` so reads are gated by default on network-facing
    /// deployments; a loopback bind injects nothing (the open-reads seed
    /// default stands). An explicit value (key present) always overrides the
    /// bind-based default in both directions. Pure and DB-free, like the
    /// other snapshot helpers.
    pub(crate) fn apply_require_reads_default(&self, snapshot: &mut HashMap<String, String>) {
        if !snapshot.contains_key(KEY_ACCESS_REQUIRE_AUTH_FOR_READS)
            && crate::settings::require_reads_startup_default(&self.host)
        {
            snapshot.insert(KEY_ACCESS_REQUIRE_AUTH_FOR_READS.into(), "true".to_string());
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn env_setting_keys_agree_with_setting_defs() {
        use crate::settings::{def, SETTING_DEFS};

        // (a) Every env-backed settings-table key is a row whose policy marks
        //     it environment-fixed: `env_locked` OR `config_only`. The one
        //     env-backed-but-not-`env_locked` table key is
        //     `general.trusted_proxy_cidrs` (config_only). `database.url` is
        //     the documented process-config exception with no table row.
        for (key, _var, _in_snapshot) in ENV_SETTING_KEYS {
            if key == "database.url" {
                assert!(
                    def(key).is_none(),
                    "database.url is process config and must have no SETTING_DEFS row"
                );
                continue;
            }
            let row = def(key)
                .unwrap_or_else(|| panic!("missing SETTING_DEFS row for env-backed key {key}"));
            assert!(
                row.policy.env_locked || row.policy.config_only,
                "env-backed key {key} must be environment-fixed (env_locked or config_only)"
            );
        }

        // (b) Every `env_locked` settings-table row has a corresponding
        //     ENV_SETTING_KEYS entry — a missing one would mean the env var
        //     silently stops re-applying on reload.
        for row in SETTING_DEFS.iter() {
            if row.policy.env_locked {
                assert!(
                    ENV_SETTING_KEYS.iter().any(|(k, _, _)| *k == row.key),
                    "env_locked key {} has no ENV_SETTING_KEYS entry",
                    row.key
                );
            }
        }
    }

    #[test]
    fn locked_env_settings_injected() {
        // The env getter is injected (L14): only the vars the getter reports
        // as set to a non-empty value lock their keys. A set-but-empty var
        // does NOT lock (treated as unset — the snapshot skips it too).
        let c = Config::default();
        let get = |k: &str| match k {
            "ZIM_DIR" => Some("/custom".to_string()),
            "PORT" => Some(String::new()),
            "EMBEDDING_DIM" => Some("768".to_string()),
            _ => None,
        };
        let locked = c.locked_env_settings(&get);
        assert!(locked.contains_key(KEY_GENERAL_ZIM_DIR));
        assert!(
            !locked.contains_key(KEY_GENERAL_PORT),
            "set-but-empty PORT must not lock (treated as unset)"
        );
        assert!(locked.contains_key(KEY_EMBEDDING_DIMENSION));
        assert!(!locked.contains_key(KEY_GENERAL_HOST));
        assert!(!locked.contains_key("database.url"));
        // The getter, not the process env, drives the result.
        assert_eq!(locked.len(), 2);

        // env_settings_snapshot returns only the ten reload keys, non-empty only.
        let snap = c.env_settings_snapshot(&get);
        assert!(!snap.contains_key(KEY_ACCESS_MODE));
        assert!(!snap.contains_key(KEY_ACCESS_ADMIN_PASSWORD));
        // PORT is not a snapshot key; EMBEDDING_DIM is (raw string).
        assert_eq!(snap.get(KEY_EMBEDDING_DIMENSION), Some(&"768".to_string()));
        assert_eq!(snap.len(), 1);
    }

    #[test]
    fn allow_multi_db_env_parses_only_literal_one() {
        // Absent → false; the exact value "1" → true; any other value →
        // false (mirrors the `matches!` semantics `cmd_serve` used to have).
        let mut c = Config::default();
        c.apply_env(&env_from(&[]))
            .expect("apply_env should succeed");
        assert!(!c.allow_multi_db, "absent env must default to false");
        let mut c1 = Config::default();
        c1.apply_env(&env_from(&[("ZIMSERVICE_ALLOW_MULTI_DB", "1")]))
            .expect("apply_env should succeed");
        assert!(c1.allow_multi_db, "exact \"1\" must enable allow_multi_db");
        for v in ["0", "true", "yes", "", "2"] {
            let mut c2 = Config::default();
            c2.apply_env(&env_from(&[("ZIMSERVICE_ALLOW_MULTI_DB", v)]))
                .expect("apply_env should succeed");
            assert!(
                !c2.allow_multi_db,
                "value {v:?} must not enable allow_multi_db"
            );
        }
    }

    #[test]
    fn mcp_auth_password_env_present_and_absent() {
        let mut c = Config::default();
        c.apply_env(&env_from(&[("MCP_AUTH_PASSWORD", "s3cret")]))
            .expect("apply_env should succeed");
        assert_eq!(c.mcp_auth_password.as_deref(), Some("s3cret"));
        let mut c2 = Config::default();
        c2.apply_env(&env_from(&[]))
            .expect("apply_env should succeed");
        assert!(c2.mcp_auth_password.is_none(), "absent env must stay None");
    }

    #[test]
    fn read_database_url_env_present_and_absent() {
        let mut c = Config::default();
        c.apply_env(&env_from(&[(
            "DATABASE_URL_READ",
            "postgres://replica:5432/zimservice",
        )]))
        .expect("apply_env should succeed");
        assert_eq!(
            c.read_database_url.as_deref(),
            Some("postgres://replica:5432/zimservice"),
            "set DATABASE_URL_READ must select the read replica"
        );
        let mut c2 = Config::default();
        c2.apply_env(&env_from(&[]))
            .expect("apply_env should succeed");
        assert!(
            c2.read_database_url.is_none(),
            "absent env must stay None (single-pool default)"
        );
    }

    #[test]
    fn security_key_env_present_absent_and_empty() {
        let mut c = Config::default();
        c.apply_env(&env_from(&[(
            "SECURITY_KEY",
            "0123456789abcdef0123456789abcdef",
        )]))
        .expect("apply_env should succeed");
        assert_eq!(
            c.security_key.as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        let mut c2 = Config::default();
        c2.apply_env(&env_from(&[]))
            .expect("apply_env should succeed");
        assert!(c2.security_key.is_none(), "absent env must stay None");
        // Set-but-empty is treated as unset (an empty key must not
        // silently enable encryption with a meaningless KEK).
        let mut c3 = Config::default();
        c3.apply_env(&env_from(&[("SECURITY_KEY", "")]))
            .expect("apply_env should succeed");
        assert!(
            c3.security_key.is_none(),
            "set-but-empty SECURITY_KEY must stay None"
        );
    }

    #[test]
    fn debug_output_masks_secrets_and_dsns() {
        // SEC-L3: `{:?}` must never print key material — the three
        // secrets and both Postgres DSNs (which embed user:password@).
        let mut c = Config::default();
        c.apply_env(&env_from(&[
            ("DATABASE_URL", "postgres://user:password@host/db"),
            ("DATABASE_URL_READ", "postgres://replica:secret@replica/db"),
            ("QBITTORRENT_PASS", "qb-password"),
            ("MCP_AUTH_PASSWORD", "mcp-password"),
            ("SECURITY_KEY", "0123456789abcdef0123456789abcdef"),
        ]))
        .expect("apply_env should succeed");
        let rendered = format!("{c:?}");
        assert!(
            rendered.contains("***"),
            "secrets/DSNs must render as ***: {rendered}"
        );
        for secret in [
            "user:password@",
            "replica:secret@",
            "qb-password",
            "mcp-password",
            "0123456789abcdef0123456789abcdef",
        ] {
            assert!(
                !rendered.contains(secret),
                "secret material must not appear in Debug output: {secret} in {rendered}"
            );
        }
    }

    #[test]
    fn debug_output_empty_and_none_secret_fields() {
        // An empty `database_url` renders as `""` (nothing to leak);
        // the `Option` secrets stay `None` in the output.
        let c = Config {
            database_url: String::new(),
            ..Config::default()
        };
        let rendered = format!("{c:?}");
        assert!(rendered.contains(r#"database_url: """#));
        assert!(rendered.contains("read_database_url: None"));
        assert!(rendered.contains(r#"torrent_pass: """#));
        assert!(rendered.contains("mcp_auth_password: None"));
        assert!(rendered.contains("security_key: None"));
    }

    #[test]
    fn default_torrent_creds_are_empty() {
        let c = Config::default();
        assert_eq!(c.torrent_user, "");
        assert_eq!(c.torrent_pass, "");
        assert!(c.torrent_url.is_none());
    }

    #[test]
    fn default_host_is_loopback() {
        let c = Config::default();
        assert_eq!(c.host, "127.0.0.1");
    }

    #[test]
    fn db_pool_size_env_applies_and_malformed_is_err() {
        let mut c = Config::default();
        let env = env_from(&[("DB_POOL_SIZE", "5")]);
        c.apply_env(&env).expect("apply_env should succeed");
        assert_eq!(c.db_pool_size, 5);
        let mut c2 = Config::default();
        let env2 = env_from(&[("DB_POOL_SIZE", "not-a-number")]);
        assert!(c2.apply_env(&env2).is_err());
    }

    #[test]
    fn default_pool_size_is_20() {
        let c = Config::default();
        assert_eq!(c.db_pool_size, 20);
    }

    /// Helper: build a closure over a map to inject env values without touching
    /// the process-global environment (avoids racing with parallel tests).
    fn env_from(map: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = map
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k: &str| m.get(k).cloned()
    }

    #[test]
    fn env_overrides_base_for_port_and_host() {
        let mut c = Config {
            port: 9999,
            host: "0.0.0.0".into(),
            ..Config::default()
        };
        let env = env_from(&[("PORT", "8080"), ("HOST", "127.0.0.1")]);
        c.apply_env(&env).expect("apply_env should succeed");
        assert_eq!(c.port, 8080, "env PORT must override the base value");
        assert_eq!(c.host, "127.0.0.1", "env HOST must override the base value");
    }

    #[test]
    fn env_absent_preserves_base_values() {
        let mut c = Config {
            port: 7777,
            host: "10.0.0.1".into(),
            ..Config::default()
        };
        let env = env_from(&[("LOG_LEVEL", "debug")]); // no PORT or HOST
        c.apply_env(&env).expect("apply_env should succeed");
        assert_eq!(c.port, 7777, "base port must be preserved when env absent");
        assert_eq!(
            c.host, "10.0.0.1",
            "base host must be preserved when env absent"
        );
    }

    #[test]
    fn malformed_port_env_is_err() {
        let mut c = Config::default();
        let env = env_from(&[("PORT", "not-a-number")]);
        let result = c.apply_env(&env);
        assert!(result.is_err(), "malformed PORT must produce an error");
    }

    #[test]
    fn port_out_of_range_is_err() {
        let mut c = Config::default();
        let env = env_from(&[("PORT", "99999")]); // > 65535
        let result = c.apply_env(&env);
        assert!(result.is_err(), "PORT > 65535 must produce an error");
    }

    // ── M-1: bind-based startup default for access.require_auth_for_reads ──

    #[test]
    fn require_reads_default_loopback_keeps_reads_open() {
        // loopback bind ⇒ no injection; the seed default (false, open reads)
        // stands and local-dev ergonomics are unchanged.
        for host in ["127.0.0.1", "localhost", "::1"] {
            let c = Config {
                host: host.into(),
                ..Config::default()
            };
            let mut snap = HashMap::new();
            c.apply_require_reads_default(&mut snap);
            assert!(
                !snap.contains_key(KEY_ACCESS_REQUIRE_AUTH_FOR_READS),
                "{host}: loopback must not inject a read-gating default"
            );
        }
    }

    #[test]
    fn require_reads_default_non_loopback_gates_reads() {
        for host in ["0.0.0.0", "::", "10.0.0.5"] {
            let c = Config {
                host: host.into(),
                ..Config::default()
            };
            let mut snap = HashMap::new();
            c.apply_require_reads_default(&mut snap);
            assert_eq!(
                snap.get(KEY_ACCESS_REQUIRE_AUTH_FOR_READS),
                Some(&"true".to_string()),
                "{host}: non-loopback must default reads to gated"
            );
        }
    }

    #[test]
    fn require_reads_default_explicit_value_overrides_both_ways() {
        // Explicit false on a non-loopback bind: honored (reads stay open).
        let c = Config {
            host: "0.0.0.0".into(),
            ..Config::default()
        };
        let mut snap = HashMap::new();
        snap.insert(
            KEY_ACCESS_REQUIRE_AUTH_FOR_READS.into(),
            "false".to_string(),
        );
        c.apply_require_reads_default(&mut snap);
        assert_eq!(
            snap.get(KEY_ACCESS_REQUIRE_AUTH_FOR_READS),
            Some(&"false".to_string())
        );
        // Explicit true on a loopback bind: honored (reads gated).
        let c2 = Config::default(); // 127.0.0.1
        let mut snap2 = HashMap::new();
        snap2.insert(KEY_ACCESS_REQUIRE_AUTH_FOR_READS.into(), "true".to_string());
        c2.apply_require_reads_default(&mut snap2);
        assert_eq!(
            snap2.get(KEY_ACCESS_REQUIRE_AUTH_FOR_READS),
            Some(&"true".to_string())
        );
    }
}
