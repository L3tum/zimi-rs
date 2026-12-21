//! Build-time version stamping.
//!
//! Resolution order for `ZIMSERVICE_VERSION` (read at compile time by
//! `crate::version`):
//! 1. the `ZIMSERVICE_VERSION` env var (CI passes the release tag through
//!    the Dockerfile's `VERSION` build arg — the published artifacts get the
//!    exact tag);
//! 2. `git describe --tags --dirty --abbrev=0` when the checkout has `.git`
//!    (a local dev build reports the nearest tag cleanly, e.g. `0.2.0` — no
//!    commit distance, because the value is shown in the UI and compared as a
//!    version, not used as a build identity);
//! 3. nothing — `crate::version` falls back to `CARGO_PKG_VERSION`.
//!
//! A `v` prefix is stripped so the value renders the same in every consumer
//! (the UI prefixes its own `v`).
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=ZIMSERVICE_VERSION");
    let explicit = std::env::var("ZIMSERVICE_VERSION")
        .unwrap_or_default()
        .trim()
        .to_string();
    if !explicit.is_empty() {
        emit(&explicit);
        return;
    }
    // git fallback: only meaningful (and only re-tracked) in a git checkout.
    if std::path::Path::new(".git").exists() {
        println!("cargo:rerun-if-changed=.git/HEAD");
        println!("cargo:rerun-if-changed=.git/refs");
        if let Some(desc) = git_describe() {
            emit(&desc);
        }
    }
}

fn emit(version: &str) {
    let version = version.strip_prefix('v').unwrap_or(version);
    println!("cargo:rustc-env=ZIMSERVICE_VERSION={version}");
}

/// `git describe --tags --abbrev=0 --dirty` — the nearest tag; `None` when
/// git is unavailable, the repo has no tags, or describe fails. Never fatal:
/// a versionless binary is acceptable, a broken build is not.
///
/// `--abbrev=0` yields a clean tag (`0.2.0`) rather than `0.2.0-3-gabc1234`:
/// the distance-suffixed form breaks strict semver consumers and the UI's
/// "v{version}" rendering is no more informative. Commit provenance belongs
/// in the image tag, not the health payload.
fn git_describe() -> Option<String> {
    let out = Command::new("git")
        .args(["describe", "--tags", "--abbrev=0", "--dirty"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?;
    let s = s.trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}
