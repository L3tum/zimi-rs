#![no_main]
//! Fuzz the `.meta4` metalink parser — `zimservice::torrent::metalink`'s
//! `parse_metalink` (quick-xml 0.41 `Reader::from_str` + `read_event_into`
//! loop plus the mirror-selection tail).
//!
//! Sibling of `fuzz_opds`, and the reason it exists: a metalink body is
//! attacker-influenced in a way the operator's catalog feed is not. The
//! download queue will fetch ANY `.meta4` URL — a catalog acquisition link, a
//! magnet-adjacent paste, a redirect the upstream chooses — and
//! `resolve_metalink_pinned` parses the response body before the chosen mirror
//! URL is ever handed to the download path. The only budget on the body is the
//! 256 KiB size check; everything the parser does with the bytes inside that
//! budget is pinned by a dozen hand-written documents and nothing else.
//!
//! The loop is tolerant by design (`Err(_) => break` on a malformed tail,
//! non-UTF-8 attribute values read as absent), which makes a panic the
//! interesting failure: a panic here is a remote crash of the download path
//! driven by a hostile mirror. The post-conditions asserted below are the
//! parser's own documented guarantees, so the target also fails when
//! "tolerant" turns into "confidently wrong".
//!
//! Corpus notes (entity documents, UTF-8 splitting, nesting depth): see
//! `fuzz/README.md`.

use libfuzzer_sys::fuzz_target;
use zimservice::error::Result;
use zimservice::torrent::metalink::{parse_metalink, MetalinkInfo};

/// `metalink::strip_query_fragment`'s rule, restated so the target does not
/// have to reach into the module for a private helper.
fn strip_query_fragment(url: &str) -> &str {
    match url.find(['?', '#']) {
        Some(i) => &url[..i],
        None => url,
    }
}

fuzz_target!(|data: &[u8]| {
    // Production decode, restated: `resolve_metalink_pinned` does
    // `String::from_utf8_lossy(&bytes)` and hands the result to the parser.
    let xml = String::from_utf8_lossy(data);
    let first = parse_metalink(&xml);

    // No hidden state: the same bytes must yield the same verdict. A
    // difference here means the parser grew iteration-order or accumulator
    // state that varies between runs.
    let again = parse_metalink(&xml);
    let facts = |r: &Result<MetalinkInfo>| -> Option<(Option<String>, Option<String>, String)> {
        r.as_ref()
            .map(|i| (i.filename.clone(), i.sha256.clone(), i.best_url.clone()))
            .ok()
    };
    assert_eq!(
        facts(&first),
        facts(&again),
        "parse_metalink is not deterministic over identical input"
    );

    if let Ok(info) = &first {
        // Accepted only when a `<file name="…">` carried a non-blank name —
        // the download path keys its stub row on it.
        assert!(
            info.filename
                .as_deref()
                .is_some_and(|f| !f.trim().is_empty()),
            "an accepted metalink carries no filename: {:?}",
            info.filename
        );
        // The mirror is chosen from candidates `is_fetchable_mirror_url`
        // filtered to absolute http(s) (F3, 2026-12) that name a `.zim`
        // object. Assert it the way the download path reads it — through
        // `url::Url::parse`, the same parse `netguard::validate_download_url`
        // performs — not by a textual prefix test.
        //
        // That distinction is this harness's first real finding. `best_url`
        // carries the document's RAW text, and the `url` crate recovers the
        // WHATWG "missing authority slashes" spelling: `https:/evil.com/a.zim`
        // (one slash) and even `https:evil.com/a.zim` (none) parse as
        // `https://evil.com/a.zim`, so a hostile mirror can put a URL in the
        // queue whose *text* is not what the gate's prose describes while its
        // parsed host is a real host. SSRF enforcement is unaffected (netguard
        // re-parses the same string with the same crate and checks the host the
        // client would dial) but the row's stored URL/dedup key is the raw
        // spelling, so one object can occupy two live rows. Pinning the parsed
        // form keeps that behavior visible instead of pretending the text is
        // always canonical. (A `000000000000` host literal is the extreme case:
        // it parses to `0.0.0.0`, which the SSRF gate then judges on its own
        // terms.)
        let mirror = info.best_url.as_str();
        let parsed = url::Url::parse(mirror)
            .unwrap_or_else(|e| panic!("the download path cannot parse best_url {mirror:?}: {e}"));
        assert!(
            matches!(parsed.scheme(), "http" | "https"),
            "mirror URL is not http(s): {mirror:?} -> {:?}",
            parsed.scheme()
        );
        assert!(
            !parsed.host_str().unwrap_or("").is_empty(),
            "mirror URL has no host for netguard to check: {mirror:?}"
        );
        assert!(
            strip_query_fragment(mirror)
                .to_ascii_lowercase()
                .ends_with(".zim"),
            "mirror URL does not name a .zim object: {mirror:?}"
        );
        // A captured checksum is always the normalized 64-char lowercase form
        // (`hex_sha256`), never the raw element text.
        if let Some(h) = &info.sha256 {
            assert!(
                h.len() == 64
                    && h.chars()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
                "sha256 escaped normalization: {h:?}"
            );
        }
    }
});
