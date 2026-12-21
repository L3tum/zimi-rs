//! The service's reported version — the single source behind `/health`,
//! `/openapi.json`, `/diagnostic`, the MCP server info, and the CLI banner.
//!
//! `build.rs` stamps `ZIMSERVICE_VERSION` from the CI release tag (Docker
//! `VERSION` build arg) or `git describe` in a tagged checkout; when neither
//! is available (a tarball build, a repo without tags), the crate's
//! `Cargo.toml` version is the fallback. Use this instead of
//! `env!("CARGO_PKG_VERSION")` anywhere the *deployed* version is reported.

/// The build-stamped version, or the `Cargo.toml` version when unstamped.
pub fn version() -> &'static str {
    match option_env!("ZIMSERVICE_VERSION") {
        Some(v) if !v.is_empty() => v,
        _ => env!("CARGO_PKG_VERSION"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The unstamped fallback is the crate version (tests run with
    /// `ZIMSERVICE_VERSION` unset in the common case; a stamped tree may
    /// legitimately differ, so pin the fallback logic, not the value).
    #[test]
    fn version_is_never_empty() {
        assert!(!version().is_empty());
    }

    /// The `option_env!` fallback arm resolves to `CARGO_PKG_VERSION`
    /// exactly when the build script stamped nothing (the same expression
    /// the `match` compiles to).
    #[test]
    fn fallback_is_crate_version() {
        let stamped = option_env!("ZIMSERVICE_VERSION").filter(|v| !v.is_empty());
        if stamped.is_none() {
            assert_eq!(version(), env!("CARGO_PKG_VERSION"));
        }
    }
}
