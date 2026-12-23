//! Small pure text helpers with no domain dependencies (ARCH-7: moved out of
//! `lib.rs`; the URL one is re-exported at the crate root so
//! `zimservice::redact_url` stays stable).
//!
//! This is the neutral leaf for helpers that more than one layer needs, so
//! the layers never have to reach *sideways or upward* for them: `sanitize`
//! (logging layer, and the audit reader's filter values) and `escape_like`
//! (the search SQL builder and the audit page query). Both are `pub`/`pub(crate)`
//! here and re-exported at their historical paths.

/// Longest sanitized value kept (a ZIM name, a download id, a key list —
/// anything longer is truncated with an ellipsis; 512 chars is far past any
/// real value and keeps rows small).
const SANITIZE_MAX_CHARS: usize = 512;

/// Strip control characters (CR/LF/NUL — the log-injection surface when the
/// value is later mirrored to text logs or terminals) and clamp length.
///
/// Used for every field written to the audit log (and for the filter values
/// read back out of it), so neither the DB rows, the mirrored `tracing`
/// lines, nor the UI can be forged with embedded newlines.
///
/// ```
/// assert_eq!(zimservice::sanitize("a\nb\r\u{0}c"), "abc");
/// ```
pub fn sanitize(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .filter(|c| !c.is_control())
        .take(SANITIZE_MAX_CHARS)
        .collect();
    if s.chars().count() > SANITIZE_MAX_CHARS {
        format!("{cleaned}…")
    } else {
        cleaned
    }
}

/// Escape LIKE wildcards so a user-supplied query matches literally (pair
/// with `ESCAPE '\'` in the SQL).
///
/// Table-tested in `crate::search` (`escape_like_table`, plus a
/// round-trip/identity property test) — both `search::sql` and the audit
/// page query go through this one implementation.
pub(crate) fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// Replace `user:pass@` in a URL's **authority** with `***@` so credentials
/// never reach logs. Only the userinfo before the host is redacted — an `@` in
/// the path/query/fragment is left alone (and the host is preserved).
/// URLs without userinfo are returned unchanged.
///
/// The 2026-12 review closed two gaps in this one redactor (every caller —
/// startup DSN logs, the Settings connection-probe echoes, redacted error
/// strings, audit targets — funnels through here):
///
/// * The `://` authority ends at `/`, `?`, **or** `#` — a query/fragment `@`
///   used to be mistaken for userinfo (`http://host?q=@v` → `http://***@v`).
/// * Forms **without** `//` are covered: libpq-style DSNs
///   (`postgres:user@host/db`) and bare `user@host` reach the same log lines,
///   and a `@` before any path/query delimiter in such a token has no
///   legitimate reading other than userinfo. Bare `user@host` is therefore
///   redacted too — for a log redactor, over-redaction is the safe
///   direction; a leaked credential is not. The scheme-like prefix of a
///   no-`//` token is redacted WITH the userinfo (`postgres:user@host/db` →
///   `***@host/db`): `postgres:` (scheme) cannot be told apart from
///   `user:` (the credential head of `user:pa@ss@host`) by syntax alone,
///   and guessing wrong would leak.
///
/// ```
/// assert_eq!(
///     zimservice::redact_url("http://user:pass@example.com/qb"),
///     "http://***@example.com/qb"
/// );
/// assert_eq!(zimservice::redact_url("https://example.com/"), "https://example.com/");
/// assert_eq!(zimservice::redact_url("postgres:user@host/db"), "***@host/db");
/// assert_eq!(zimservice::redact_url("http://host/x?a=@b"), "http://host/x?a=@b");
/// ```
pub fn redact_url(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://") {
        // Restrict the `@` search to the authority (before the first `/`,
        // `?`, or `#`): an `@` later in the path/query is not userinfo.
        // `authority` is a prefix of `rest`, so `at` indexes validly into
        // `rest`.
        let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
        if let Some(at) = authority.rfind('@') {
            return format!("{scheme}://***@{}", &rest[at + 1..]);
        }
        return url.to_string();
    }
    // No `://`: the userinfo region of a scheme-less token (`user@host`,
    // `postgres:user@host/db`) is everything before the first `/`, `?`, or
    // `#`; a `@` anywhere else in such a token is path/query data.
    let region_end = url.find(['/', '?', '#']).unwrap_or(url.len());
    if let Some(at) = url[..region_end].rfind('@') {
        return format!("***@{}", &url[at + 1..]);
    }
    url.to_string()
}

/// Bytes → lowercase hex (digests, fingerprints — no `hex` dependency).
/// The crate's single bytes→hex implementation; the `sha2:` legacy hash
/// format and the qBittorrent fingerprint go through here.
pub(crate) fn hex_encode(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        use std::fmt::Write as _;
        let _ = write!(s, "{byte:02x}");
    }
    s
}

/// Current unix seconds (0 when the system clock is pre-epoch — never in
/// practice). The crate's single wall-clock `now()` in seconds; backoff
/// windows and snapshot TTLs stamp through here.
pub(crate) fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{escape_like, hex_encode, now_unix_secs, redact_url, sanitize, SANITIZE_MAX_CHARS};

    #[test]
    fn hex_encode_is_lowercase_padded() {
        assert_eq!(hex_encode(&[]), "");
        assert_eq!(hex_encode(&[0x00, 0x0a, 0xff]), "000aff");
        assert_eq!(hex_encode(b"abc"), "616263");
    }

    #[test]
    fn now_unix_secs_is_epoch() {
        // Must be a plausible unix clock (well past 2020), not a monotonic
        // counter — the backoff windows compare it against DB timestamps.
        assert!(now_unix_secs() > 1_577_836_800);
    }

    #[test]
    fn sanitize_strips_control_chars_and_clamps() {
        assert_eq!(sanitize("a\nb\r\x00c"), "abc");
        let long = "x".repeat(SANITIZE_MAX_CHARS + 50);
        let s = sanitize(&long);
        assert_eq!(
            s.chars().count(),
            SANITIZE_MAX_CHARS + 1,
            "clamped + ellipsis"
        );
        assert!(s.ends_with('…'));
        // Multi-byte input is clamped by CHARACTERS, not bytes (a slice at a
        // non-boundary would panic).
        let wide = "é".repeat(SANITIZE_MAX_CHARS + 10);
        assert_eq!(sanitize(&wide).chars().count(), SANITIZE_MAX_CHARS + 1);
    }

    #[test]
    fn escape_like_escapes_only_the_three_wildcards() {
        assert_eq!(escape_like("a%b_c\\d"), "a\\%b\\_c\\\\d");
        assert_eq!(escape_like("plain"), "plain");
        assert_eq!(escape_like(""), "");
    }

    #[test]
    fn redact_url_strips_userinfo() {
        assert_eq!(
            redact_url("http://admin:adminadmin@localhost:8080"),
            "http://***@localhost:8080"
        );
        assert_eq!(
            redact_url("https://u:p@host/x?a=1"),
            "https://***@host/x?a=1"
        );
        // no userinfo → unchanged
        assert_eq!(redact_url("http://localhost:8080"), "http://localhost:8080");
        assert_eq!(redact_url("not-a-url"), "not-a-url");
        assert_eq!(redact_url("http://@host"), "http://***@host");
        // M-redact: an `@` in the path/query is **not** userinfo — the host is
        // preserved and nothing is redacted (previously `rfind('@')` scanned the
        // whole URL and mangled host-less-looking authorities).
        assert_eq!(redact_url("http://host/x?a=@b"), "http://host/x?a=@b");
        assert_eq!(
            redact_url("http://u:p@host/path@x"),
            "http://***@host/path@x"
        );
        // 2026-12 review: bare `user@host` reached the log lines that call
        // this redactor (probe echoes, redacted error strings) as a real
        // leak vector — conservatively redacted now (see the doc comment:
        // over-redaction is the safe direction for a log redactor).
        assert_eq!(redact_url("weird@thing"), "***@thing");
    }

    /// 2026-12 review: forms **without** `//` — libpq-style DSNs and bare
    /// `user@host` — plus the requirement that a `@` at or after the first
    /// path/query delimiter must NOT be touched (legitimate URLs with `@`
    /// in path or query keep surviving).
    #[test]
    fn redact_url_covers_schemeless_forms() {
        // Bare `user@host`: the whole pre-delimiter region is userinfo.
        assert_eq!(redact_url("user@host"), "***@host");
        // libpq-style DSN (scheme + colon, no `//`): the whole region up to
        // the last `@` is redacted WITH any scheme-like prefix — `postgres:`
        // is indistinguishable from the `user:` head of `user:pa@ss@host`,
        // and guessing wrong leaks (see the doc comment).
        assert_eq!(redact_url("postgres:user@host/db"), "***@host/db");
        // Password containing `@` (no-`//` form): redact up to the LAST `@`
        // of the userinfo region.
        assert_eq!(redact_url("user:pa@ss@host"), "***@host");
        // `@` at or after the first delimiter is path/query data → untouched.
        assert_eq!(redact_url("/search/tag@v2"), "/search/tag@v2");
        assert_eq!(redact_url("example.com/path@x"), "example.com/path@x");
        assert_eq!(redact_url("?a=@b"), "?a=@b");
        // No userinfo, no `@` → unchanged (host:port tokens included).
        assert_eq!(redact_url("localhost:8080"), "localhost:8080");
        assert_eq!(redact_url(""), "");
    }

    /// 2026-12 review: the `://` authority ends at `?`/`#` as well as `/` —
    /// a query/fragment `@` must not be mistaken for userinfo (previously
    /// the authority split on `/` only, so `http://host?q=@v` was mangled
    /// into `http://***@v`).
    #[test]
    fn redact_url_authority_stops_at_query_and_fragment() {
        assert_eq!(redact_url("http://host?q=@v"), "http://host?q=@v");
        assert_eq!(redact_url("http://host#frag@x"), "http://host#frag@x");
        assert_eq!(
            redact_url("http://u:p@host/path?x=y@z#f@g"),
            "http://***@host/path?x=y@z#f@g"
        );
    }
}
