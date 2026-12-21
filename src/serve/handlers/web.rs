//! Embedded Web UI handlers: the five `include_str!` HTML pages plus the
//! embedded JS files (`common.js` + one per page), each carrying the SEC L3
//! security headers.
use axum::http::header;
use axum::response::Response;

/// Baseline CSP for the embedded Web UI pages (SEC L3). All scripts are
/// external embedded files (`script-src 'self'`) — the pages carry no inline
/// `<script>` blocks, so `'unsafe-inline'` and per-script `sha256-` hashes
/// are unnecessary (the `pages_have_no_inline_scripts` test guards that).
/// Inline *styles* keep `'unsafe-inline'` (no script-execution surface).
/// `img-src 'self' data:` admits the pages' inline SVG favicons — each page
/// uses a data-URI `<link rel="icon">` (a compile-time constant); without an
/// explicit `img-src` the favicon would fall back to `default-src 'self'` and
/// be blocked with a CSP violation on every page load.
const WEB_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
    img-src 'self' data:; connect-src 'self'";

/// Shared security headers for the embedded Web UI (SEC L3): refuse framing
/// (`X-Frame-Options: DENY`), referrer leakage (`Referrer-Policy:
/// no-referrer`), MIME sniffing (`X-Content-Type-Options: nosniff`, Sec
/// L2/L3 2026-09), and the baseline CSP (see [`WEB_CSP`]).
fn web_security_headers() -> Vec<(header::HeaderName, header::HeaderValue)> {
    vec![
        (
            header::CONTENT_SECURITY_POLICY,
            header::HeaderValue::from_static(WEB_CSP),
        ),
        (
            header::X_FRAME_OPTIONS,
            header::HeaderValue::from_static("DENY"),
        ),
        (
            header::REFERRER_POLICY,
            header::HeaderValue::from_static("no-referrer"),
        ),
        (
            header::X_CONTENT_TYPE_OPTIONS,
            header::HeaderValue::from_static("nosniff"),
        ),
    ]
}

/// CSP for served ZIM content (SEC-M2): blocks all subresources by default,
/// kills script execution and framing; keeps inline styles + data-URI
/// images/fonts so article rendering survives.
pub const RAW_CONTENT_CSP: &str =
    "default-src 'none'; script-src 'none'; style-src 'unsafe-inline'; img-src data: blob:; \
    font-src data:; frame-ancestors 'none'";

/// MIME types that browsers render as HTML documents (i.e. can execute
/// scripts). Used to decide whether the `X-Frame-Options: DENY` backstop
/// (for browsers without `frame-ancestors` CSP support) must be applied to a
/// `/w` response. The ZIM's central directory is attacker-controlled for
/// downloaded archives, so gating on the broader "browser-rendered-as-HTML"
/// set (not just the `text/html` prefix) closes the
/// `application/xhtml+xml` / `image/svg+xml` sandbox bypass (SEC-M1).
///
/// Deliberately not in this set: the XSLT types (`application/xslt+xml`,
/// `text/xsl`) — they are covered by the *other* control instead: the ZIM
/// content rewrite serves script-executing MIMEs, XSLT included (F4, 2026-10
/// review), as `text/plain`, so a directly-navigated XSL document never
/// reaches the browser as XSL. The framing set above therefore stays
/// HTML-only; the XSLT hazard is neutralized at the content layer.
fn is_browser_html(content_type: &str) -> bool {
    let ct = content_type.split(';').next().unwrap_or("").trim();
    ct == "text/html" || ct == "application/xhtml+xml" || ct == "image/svg+xml"
}

/// Sandbox headers for `/w` responses (SEC-M2 + H1, 2026-09 review): the
/// CSP attaches to **every** raw response, not just the browser-HTML set —
/// a directly-navigated script document (e.g. a ZIM entry whose MIME is
/// `text/javascript`) must still carry `script-src 'none'` and
/// `default-src 'none'`, so it can neither execute nor exfiltrate even if a
/// script-executing MIME ever slipped past the `content_type_for` rewrite.
/// For subresources (images, CSS, …) the response's own CSP is ignored by
/// browsers — harmless. `X-Frame-Options: DENY` is only meaningful for the
/// types browsers render as HTML documents (see `is_browser_html`).
pub fn raw_content_security_headers(content_type: &str) -> Vec<(header::HeaderName, String)> {
    let mut headers = vec![(header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())];
    if is_browser_html(content_type) {
        headers.push((header::X_FRAME_OPTIONS, "DENY".to_string()));
    }
    headers
}

/// Version stamp appended to the embedded asset URLs in the served pages
/// (`?v=<crate version>`). The asset files are served from their own routes
/// with `Cache-Control: public, max-age=31536000, immutable`, so stamping
/// them with the crate version busts stale browser caches across deploys: a
/// new version is a new URL, and per URL the content is immutable.
///
/// **Release rule:** bump `version` in `Cargo.toml` on every release that
/// changes anything in `web/` — this stamp is the only cache-buster, so a
/// deploy that ships new JS/CSS under an unchanged version serves the stale
/// immutable-cached assets to every returning browser.
const ASSET_STAMP: &str = concat!("?v=", env!("CARGO_PKG_VERSION"));

/// Rewrite the known embedded asset URLs in a page to carry [`ASSET_STAMP`]
/// (see cache-busting above). The five `src="…"` script references and the
/// shared stylesheet's `href="/style.css"` are touched; everything else passes
/// through untouched. The raw `web/*.html` files stay unstamped — the stamping
/// happens only at serve time.
///
/// Caching: both the page body (`include_str!` constant) and the stamp are
/// compile-time constants, so each page's stamped body is memoized in a
/// module-level [`std::sync::LazyLock`] (`INDEX_STAMPED` et al.),
/// force-initialized at serve startup by [`prime_stamped_pages`]; this
/// rewrite runs exactly once per page for the life of the process.
fn stamp_assets(page: &str) -> String {
    const ASSETS: [&str; 6] = [
        "/common.js",
        "/index.js",
        "/search.js",
        "/settings.js",
        "/catalog.js",
        "/activity.js",
    ];
    let mut out = page.to_string();
    let mut stamped = 0usize;
    for asset in ASSETS {
        let from = format!("src=\"{asset}\"");
        let to = format!("src=\"{asset}{ASSET_STAMP}\"");
        if out.contains(&from) {
            out = out.replace(&from, &to);
            stamped += 1;
        }
    }
    // The shared stylesheet is linked via `href=` (not `src=`); stamp it the
    // same way so cache-busting covers the CSS, not just the JS.
    let css_from = "href=\"/style.css\"";
    let css_to = format!("href=\"/style.css{ASSET_STAMP}\"");
    if out.contains(css_from) {
        out = out.replace(css_from, &css_to);
        stamped += 1;
    }
    // (m2, 2026-09 review): the exact-string replace above is format-fragile
    // — a renamed/reformatted asset reference would silently disable
    // cache-busting. Every page embeds the stylesheet + common.js, so a
    // page matching nothing has regressed; the per-page counts are pinned
    // by the unit test below.
    assert!(
        stamped >= 2,
        "stamp_assets: page matched no asset references — cache-busting silently disabled"
    );
    out
}

// The three page sources plus their stamped bodies, hoisted to module
// level (2026-10 review) so the initialization can be forced at serve
// startup (see [`prime_stamped_pages`]) instead of happening — and, on a
// malformed page, panicking — on the first request to each page.
const INDEX_PAGE: &str = include_str!("../../../web/index.html");
const SEARCH_PAGE: &str = include_str!("../../../web/search.html");
const SETTINGS_PAGE: &str = include_str!("../../../web/settings.html");
const CATALOG_PAGE: &str = include_str!("../../../web/catalog.html");
const ACTIVITY_PAGE: &str = include_str!("../../../web/activity.html");

/// Stamped body of the index page (see [`prime_stamped_pages`]).
static INDEX_STAMPED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| stamp_assets(INDEX_PAGE));

/// Stamped body of the search page (see [`prime_stamped_pages`]).
static SEARCH_STAMPED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| stamp_assets(SEARCH_PAGE));

/// Stamped body of the settings page (see [`prime_stamped_pages`]).
static SETTINGS_STAMPED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| stamp_assets(SETTINGS_PAGE));

/// Stamped body of the catalog page (see [`prime_stamped_pages`]).
static CATALOG_STAMPED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| stamp_assets(CATALOG_PAGE));

/// Stamped body of the activity page (see [`prime_stamped_pages`]).
static ACTIVITY_STAMPED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| stamp_assets(ACTIVITY_PAGE));

/// Force-initialize the four stamped-page statics above (each a
/// [`std::sync::LazyLock`] over [`stamp_assets`]). Called once at router
/// build (serve startup) so a malformed asset page trips the `stamp_assets`
/// assert AT BOOT (fail-fast, loud) instead of panicking in the LazyLock
/// initializer on the first real request to that page — the panic would
/// reset the connection, and Rust's poison semantics would make every
/// later request to that page fail too. Idempotent: LazyLock's
/// `get_or_init` is safe to call repeatedly.
pub(crate) fn prime_stamped_pages() {
    let _ = (
        &*INDEX_STAMPED,
        &*SEARCH_STAMPED,
        &*SETTINGS_STAMPED,
        &*CATALOG_STAMPED,
        &*ACTIVITY_STAMPED,
    );
}

/// Build a `text/html` response for an embedded page carrying the SEC L3
/// security headers. The body must be the version-stamped page body
/// (see [`stamp_assets`]).
fn web_html_response(body: &'static str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(body));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("text/html; charset=utf-8"),
    );
    for (name, value) in web_security_headers() {
        resp.headers_mut().insert(name, value);
    }
    resp
}

/// Build an immutable-cached response for a version-stamped embedded asset
/// (JS or CSS) carrying the SEC L3 security headers. One-line-per-asset
/// wrappers around this keep the header policy (content type + caching) in a
/// single place.
///
/// `immutable`: the URLs are version-stamped by [`stamp_assets`], so a given
/// URL's content never changes — the browser may cache it indefinitely.
fn web_asset_response(content_type: &'static str, body: &'static str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(body));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(content_type),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    for (name, value) in web_security_headers() {
        resp.headers_mut().insert(name, value);
    }
    resp
}

/// Serve the embedded web UI index page (`web/index.html`).
///
/// Body: the module-level `INDEX_STAMPED` static (the embedded page run
/// through `stamp_assets`), force-initialized at serve startup by
/// `prime_stamped_pages` so a malformed page trips the `stamp_assets`
/// assert at boot instead of panicking — and poisoning the static — on
/// the first request.
pub async fn web_index() -> Response {
    web_html_response(&INDEX_STAMPED)
}

/// Serve the embedded web UI search page (`web/search.html`).
///
/// Body: the module-level `SEARCH_STAMPED` static (see
/// `prime_stamped_pages` for the boot-time initialization rationale).
pub async fn web_search() -> Response {
    web_html_response(&SEARCH_STAMPED)
}

/// Serve the embedded web UI settings page (`web/settings.html`).
///
/// Body: the module-level `SETTINGS_STAMPED` static (see
/// `prime_stamped_pages` for the boot-time initialization rationale).
pub async fn web_settings() -> Response {
    web_html_response(&SETTINGS_STAMPED)
}

/// Serve the embedded web UI catalog page (`web/catalog.html`).
///
/// Body: the module-level `CATALOG_STAMPED` static (see
/// `prime_stamped_pages` for the boot-time initialization rationale).
pub async fn web_catalog() -> Response {
    web_html_response(&CATALOG_STAMPED)
}

/// Serve the embedded web UI activity page (`web/activity.html`).
///
/// Body: the module-level `ACTIVITY_STAMPED` static (see
/// `prime_stamped_pages` for the boot-time initialization rationale).
pub async fn web_activity() -> Response {
    web_html_response(&ACTIVITY_STAMPED)
}

/// Serve the embedded shared UI stylesheet (`web/style.css`). Mirrors the
/// embedded JS files: SEC L3 security headers + immutable caching (the
/// `?v=` stamp applied by `stamp_assets` to each page's `<link>` busts
/// stale caches across deploys).
///
/// Content type is `text/css` (with an explicit UTF-8 charset, per the IANA
/// registration): it is the registered CSS media type, and browsers with
/// strict MIME checking refuse to apply stylesheets served as unregistered
/// types like `application/css` (console error + an unstyled UI).
pub async fn web_style_css() -> Response {
    web_asset_response(
        "text/css; charset=utf-8",
        include_str!("../../../web/style.css"),
    )
}

/// Serve the embedded shared UI script (`web/common.js`).
pub async fn web_common_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/common.js"),
    )
}

/// Serve the embedded web UI index script (`web/index.js`).
pub async fn web_index_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/index.js"),
    )
}

/// Serve the embedded web UI search script (`web/search.js`).
pub async fn web_search_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/search.js"),
    )
}

/// Serve the embedded web UI settings script (`web/settings.js`).
pub async fn web_settings_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/settings.js"),
    )
}

/// Serve the embedded web UI catalog script (`web/catalog.js`).
pub async fn web_catalog_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/catalog.js"),
    )
}

/// Serve the embedded web UI activity script (`web/activity.js`).
pub async fn web_activity_js() -> Response {
    web_asset_response(
        "application/javascript",
        include_str!("../../../web/activity.js"),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    // ── stamp_assets cache-busting (m2, 2026-09 review) ────────────────────

    /// Pin the exact per-page reference set: if an asset reference is
    /// renamed or reformatted in the HTML, stamping must break loudly here
    /// instead of silently serving un-versioned URLs (the exact-string
    /// replace in `stamp_assets` is format-fragile).
    #[test]
    fn stamp_assets_stamps_every_page_asset_exactly_once() {
        let cases = [
            (include_str!("../../../web/index.html"), 3), // style.css, common.js, index.js
            (include_str!("../../../web/search.html"), 3), // style.css, common.js, search.js
            (include_str!("../../../web/settings.html"), 3), // style.css, common.js, settings.js
            (include_str!("../../../web/catalog.html"), 3), // style.css, common.js, catalog.js
        ];
        for (page, expected_refs) in cases {
            let stamped = stamp_assets(page);
            // No plain (unstamped) reference may survive stamping.
            for asset in [
                "/common.js",
                "/index.js",
                "/search.js",
                "/settings.js",
                "/catalog.js",
            ] {
                assert!(
                    !stamped.contains(&format!("src=\"{asset}\"")),
                    "page still contains unstamped reference {asset:?}"
                );
            }
            assert!(
                !stamped.contains("href=\"/style.css\""),
                "page still contains unstamped style.css reference"
            );
            // Each expected reference must be stamped exactly once.
            let stamped_refs = stamped.matches(ASSET_STAMP).count();
            assert_eq!(
                stamped_refs, expected_refs,
                "expected {expected_refs} stamped asset references, found {stamped_refs}"
            );
        }
    }

    // ── Web security headers (SEC L3) ─────────────────────────────────────────

    fn assert_web_security_headers(resp: &axum::response::Response) {
        let headers = resp.headers();
        assert_eq!(
            headers
                .get(header::CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_CSP),
            "CSP must be set"
        );
        assert_eq!(
            headers
                .get(header::X_FRAME_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("DENY"),
            "X-Frame-Options must be DENY"
        );
        assert_eq!(
            headers
                .get(header::REFERRER_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some("no-referrer"),
            "Referrer-Policy must be no-referrer"
        );
        assert_eq!(
            headers
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff"),
            "X-Content-Type-Options must be nosniff"
        );
    }

    #[tokio::test]
    async fn web_index_has_security_headers() {
        let resp = web_index().await;
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );
        assert_web_security_headers(&resp);
    }

    #[tokio::test]
    async fn web_js_files_have_security_headers() {
        // Every embedded asset file keeps its own content-type + immutable
        // caching, but also gets the shared security headers.
        let resp = web_common_js().await;
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/javascript")
        );
        assert_eq!(
            resp.headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("public, max-age=31536000, immutable")
        );
        assert_web_security_headers(&resp);
        for resp in [
            web_index_js().await,
            web_search_js().await,
            web_settings_js().await,
            web_catalog_js().await,
        ] {
            assert_web_security_headers(&resp);
        }
    }

    #[tokio::test]
    async fn web_style_css_has_content_type_cache_and_security_headers() {
        // The shared stylesheet mirrors the JS files: its own content-type +
        // immutable caching, plus the shared security headers. The type must
        // be the registered CSS type `text/css` (strict-MIME-checking
        // browsers reject `application/css` stylesheets outright).
        let resp = web_style_css().await;
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/css; charset=utf-8")
        );
        assert_eq!(
            resp.headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("public, max-age=31536000, immutable")
        );
        assert_web_security_headers(&resp);
    }

    // ── CSP inline-script hashes (SEC L-2) ───────────────────────────────

    /// Extract the body of every inline `<script>` block — the exact text
    /// `include_str!` serves. A `<script` tag counts as inline when its
    /// attribute list (up to the closing `>`) contains no `src=` attribute —
    /// so `<script>`, `<script type="module">`, `<script defer>` all count,
    /// while the shared JS tags (`<script src=…>`) are excluded.
    fn inline_scripts(html: &str) -> Vec<&str> {
        let mut out = Vec::new();
        let mut rest = html;
        while let Some(start) = rest.find("<script") {
            let tag_start = start + "<script".len();
            let tag_end = match rest[tag_start..].find('>') {
                Some(e) => tag_start + e,
                None => break, // unterminated tag — nothing to hash
            };
            if attrs_contains_src(&rest[tag_start..tag_end]) {
                // External script — skip past the tag (its body is empty).
                rest = &rest[tag_end + 1..];
                continue;
            }
            let after = &rest[tag_end + 1..];
            match after.find("</script>") {
                Some(end) => {
                    out.push(&after[..end]);
                    rest = &after[end..];
                }
                None => break,
            }
        }
        out
    }

    /// True when the tag's attribute text carries a `src=` attribute —
    /// `src=` at the start of the text, or preceded by a non-word (i.e. not
    /// `[A-Za-z0-9_]`) character (the `\bsrc=` half of the regex the old
    /// node-side gates used).
    fn attrs_contains_src(attrs: &str) -> bool {
        let b = attrs.as_bytes();
        let mut i = 0;
        while i + 4 <= b.len() {
            if &b[i..i + 4] == b"src="
                && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
            {
                return true;
            }
            i += 1;
        }
        false
    }

    // SEC L-2: the pages carry no inline <script> blocks — all scripts are
    // external embedded files allowed by `script-src 'self'`. This is the
    // Rust-level guard (runs without node) that keeps the CSP hash-free.
    #[test]
    fn pages_have_no_inline_scripts() {
        let pages = [
            (include_str!("../../../web/index.html"), "/index.js"),
            (include_str!("../../../web/search.html"), "/search.js"),
            (include_str!("../../../web/settings.html"), "/settings.js"),
            (include_str!("../../../web/catalog.html"), "/catalog.js"),
            (include_str!("../../../web/activity.html"), "/activity.js"),
        ];
        for (page, page_js) in pages {
            assert!(
                inline_scripts(page).is_empty(),
                "page has an inline <script> block — extract it to a web/*.js file"
            );
            assert!(
                page.contains("<link rel=\"stylesheet\" href=\"/style.css\">"),
                "page lost its shared stylesheet link"
            );
            assert!(
                page.contains("<script src=\"/common.js\"></script>"),
                "page lost its common.js tag"
            );
            assert!(
                page.contains(&format!("<script src=\"{page_js}\"></script>")),
                "page lost its {page_js} tag"
            );
        }
    }

    #[test]
    fn inline_scripts_matches_attributed_tags() {
        // Any `<script …>` tag whose attribute list has no src= counts —
        // including attributed ones (`type=`, `defer=`); a `src=` excludes it.
        // Quirk shared with the old node regex: `data-src=` contains a
        // `\bsrc=` match (the `-` is a word boundary), so it is excluded too.
        let html = "<script>one</script>\
                    <script type=\"module\">two</script>\
                    <script src=\"/common.js\"></script>\
                    <script data-src=\"/x.js\">three</script>\
                    <script defer>four</script>";
        assert_eq!(inline_scripts(html), vec!["one", "two", "four"]);
    }

    #[tokio::test]
    async fn web_pages_stamp_asset_urls_with_version() {
        // Cache-busting: every embedded script URL in the served pages must
        // carry the crate-version stamp (and no unstamped `src="…js"` may
        // remain). Reads the response body, not the raw file, so it proves
        // what actually ships to the browser.
        for (resp, page_js) in [
            (web_index().await, "/index.js"),
            (web_search().await, "/search.js"),
            (web_settings().await, "/settings.js"),
            (web_catalog().await, "/catalog.js"),
        ] {
            let (_, body) = resp.into_parts();
            let bytes = http_body_util::BodyExt::collect(body)
                .await
                .unwrap()
                .to_bytes();
            let html = String::from_utf8(bytes.to_vec()).unwrap();
            let v = env!("CARGO_PKG_VERSION");
            assert!(
                html.contains(&format!("<script src=\"/common.js?v={v}\"></script>")),
                "common.js tag lost its version stamp"
            );
            assert!(
                html.contains(&format!("<script src=\"{page_js}?v={v}\"></script>")),
                "{page_js} tag lost its version stamp"
            );
            assert!(
                html.contains(&format!(
                    "<link rel=\"stylesheet\" href=\"/style.css?v={v}\">"
                )),
                "stylesheet link lost its version stamp"
            );
            assert!(
                !html.contains("src=\"/common.js\">"),
                "unstamped common.js reference remains"
            );
            assert!(
                !html.contains("href=\"/style.css\">"),
                "unstamped stylesheet reference remains"
            );
        }
    }

    #[test]
    fn web_csp_has_no_unsafe_inline_for_scripts() {
        // The point of fully external scripts: script-src must not fall back
        // to 'unsafe-inline' and needs no sha256- hashes (style-src may keep
        // it — styles can't execute).
        let script_src = WEB_CSP
            .split(';')
            .find(|d| d.trim_start().starts_with("script-src"))
            .expect("script-src directive");
        assert!(!script_src.contains("'unsafe-inline'"));
        assert!(!script_src.contains("sha256-"));
        assert!(script_src.contains("'self'"));
    }

    // ── :root token drift guard ───────────────────────────────────────────

    /// Extract the `:root { … }` block from a page — from the `:root {` marker
    /// up to and including its matching closing `}` (brace-counted, so nested
    /// braces can't truncate it). Returns `None` when the page has no `:root`
    /// rule.
    fn root_block(html: &str) -> Option<&str> {
        let start = html.find(":root {")?;
        let rest = &html[start..];
        let mut depth = 0;
        for (i, ch) in rest.char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(&rest[..=i]);
                    }
                }
                _ => {}
            }
        }
        None
    }

    // Drift guard: the `:root` design-token block now lives in the shared
    // `web/style.css` (extracted from the per-page `<style>` blocks). Guard
    // that the shared block exists and is non-trivial, and that no page still
    // carries its own (now redundant) `:root` — so a token added to one page
    // is instead added to the one shared source and every page sees it.
    #[test]
    fn shared_root_lives_only_in_style_css() {
        let shared = root_block(include_str!("../../../web/style.css"))
            .expect("shared style.css lost its :root block");
        // Non-trivial: carries the core palette tokens the pages reference.
        assert!(
            shared.contains("--accent") && shared.contains("--muted") && shared.contains("--green"),
            ":root token block is non-trivial (has the shared design tokens)"
        );
        // No page may keep a private :root — that is the drift this shared
        // stylesheet is meant to eliminate.
        for (page, name) in [
            (include_str!("../../../web/index.html"), "index.html"),
            (include_str!("../../../web/search.html"), "search.html"),
            (include_str!("../../../web/settings.html"), "settings.html"),
            (include_str!("../../../web/catalog.html"), "catalog.html"),
        ] {
            assert!(
                root_block(page).is_none(),
                "{name} still carries a per-page :root block — it should live in web/style.css"
            );
        }
    }

    // ── Raw-content sandbox headers (SEC-M2) ──────────────────────────────────

    #[test]
    fn raw_content_security_headers_html() {
        let h = raw_content_security_headers("text/html; charset=utf-8");
        assert_eq!(h.len(), 2);
        assert_eq!(
            h[0],
            (header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())
        );
        assert_eq!(h[1], (header::X_FRAME_OPTIONS, "DENY".to_string()));
    }

    #[test]
    fn raw_content_security_headers_non_html() {
        // H1 (2026-09 review): the sandbox CSP now attaches to EVERY /w
        // response (script documents must be fenced even if a script MIME
        // slips past the content_type rewrite); only X-Frame-Options stays
        // gated on the browser-HTML set, so non-HTML types carry exactly the
        // CSP, and nothing else.
        for ct in [
            "text/plain; charset=utf-8",
            "application/octet-stream",
            "image/png",
        ] {
            let h = raw_content_security_headers(ct);
            assert_eq!(
                h,
                vec![(header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())],
                "{ct} must carry exactly the sandbox CSP"
            );
        }
    }

    // H1 (2026-09 review): a directly-navigated script document must carry
    // the sandbox CSP (defense-in-depth behind the content_type rewrite).
    #[test]
    fn raw_content_security_headers_script_mime() {
        let h = raw_content_security_headers("text/javascript");
        assert_eq!(
            h,
            vec![(header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())]
        );
    }

    // SEC-M1: non-`text/html` MIME types that browsers render as HTML must
    // also carry the sandbox CSP + X-Frame-Options.
    #[test]
    fn raw_content_security_headers_xhtml() {
        let h = raw_content_security_headers("application/xhtml+xml");
        assert_eq!(h.len(), 2);
        assert_eq!(
            h[0],
            (header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())
        );
        assert_eq!(h[1], (header::X_FRAME_OPTIONS, "DENY".to_string()));
    }

    #[test]
    fn raw_content_security_headers_svg() {
        let h = raw_content_security_headers("image/svg+xml");
        assert_eq!(h.len(), 2);
        assert_eq!(
            h[0],
            (header::CONTENT_SECURITY_POLICY, RAW_CONTENT_CSP.to_string())
        );
        assert_eq!(h[1], (header::X_FRAME_OPTIONS, "DENY".to_string()));
    }

    #[test]
    fn raw_content_security_headers_xhtml_with_charset() {
        let h = raw_content_security_headers("application/xhtml+xml; charset=utf-8");
        assert_eq!(h.len(), 2);
    }
}
