//! `.meta4` metalink resolution for the Kiwix OPDS v2 acquisition links.
//!
//! The Kiwix v2 feed's acquisition links point at `…zim.meta4` metalinks —
//! small XML documents that list mirror URLs plus the publisher-declared
//! file hashes. [`resolve_metalink`] fetches one and reduces it to a direct
//! `.zim` mirror URL (plus the metadata the download path needs).
//!
//! SEC: metalink content is **UNTRUSTED feed data**. Only three things are
//! ever extracted from a metalink body — the `<file name>` attribute, the
//! `<hash type="sha-256">` value (normalized to lowercase hex), and the
//! chosen mirror URL — and even that mirror URL is re-validated through
//! `crate::netguard::validate_download_url` (the same SSRF rules as direct
//! downloads) before it is returned. Everything else in the document (the
//! `<publisher>` block, the `<origin>` URL, the other hash types,
//! `<pieces>`, …) is ignored.

use std::sync::Arc;

use quick_xml::events::Event;
use quick_xml::Reader;

use crate::error::{Error, Result};
use crate::netguard::{follow_pinned_get, validate_download_url, PinnedResponse};
use crate::torrent::client::{build_download_client, ClientProfile};

use super::opds::hex_sha256;
use super::strip_query_fragment;

/// Byte budget for a `.meta4` response (L1, mirroring
/// [`super::opds::MAX_OPDS_BYTES`]): real Kiwix metalinks are a few KB, so
/// anything bigger is not a metalink — a mis-pointed catalog or a lying
/// `Content-Length` is rejected before it can grow into a multi-GB body
/// stream.
const MAX_METALINK_BYTES: u64 = 256 * 1024;

/// Parsed result of a `.meta4` metalink.
#[derive(Debug, Clone)]
pub struct MetalinkInfo {
    /// The `<file name="…">` value (e.g.
    /// `devdocs_en_influxdata_2026-10.zim`), when present.
    pub filename: Option<String>,
    /// The `<hash type="sha-256">` value, normalized to 64 lowercase hex
    /// characters (`None` when absent or malformed). This is the
    /// publisher's claim the download path records on the `downloads`
    /// row and verifies the fetched bytes against.
    pub sha256: Option<String>,
    /// The chosen mirror URL — a direct `.zim` URL, re-validated by the
    /// SSRF guard before return.
    pub best_url: String,
}

/// True when `url` names a `.meta4` metalink (trim + case-insensitive
/// suffix check after query/fragment strip — the same convention as
/// [`super::is_direct_zim_url`]).
pub fn is_meta4_url(url: &str) -> bool {
    let trimmed = url.trim().to_lowercase();
    strip_query_fragment(&trimmed).ends_with(".meta4")
}

/// Resolve a `.meta4` metalink URL to a direct `.zim` mirror URL.
///
/// Production entry: real DNS, no test pins (`resolve_metalink_pinned`
/// with `host_pins = &[]`).
///
/// `provider` is the `downloads.allow_private_networks` setting provider —
/// the same idiom [`super::opds::fetch_catalog`] uses: the SSRF policy is
/// re-read live (the input URL up front, each redirect hop inside
/// `follow_pinned_get`, and the chosen mirror URL before return).
///
/// Errors: transport and non-2xx failures surface as [`Error::Http`]
/// (→ 502 "upstream request failed"); content-level rejections (oversized
/// body, no `<file>` element, no fetchable `.zim` mirror, SSRF-blocked
/// mirror host) surface as [`Error::InvalidInput`] with the detail — the
/// call sites log it and generalize the client message per the SEC-L2
/// convention.
pub async fn resolve_metalink(
    url: &str,
    provider: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<MetalinkInfo> {
    resolve_metalink_pinned(url, provider, &[]).await
}

/// [`resolve_metalink`] with the netguard `host_pins` test seam:
/// `host_pins` (the same idiom [`super::opds::fetch_catalog`] passes to
/// `follow_pinned_get`) maps fake hostnames onto fixed local sockets
/// (wiremock), so the resolution can be driven against a local mock
/// server without real DNS. Production callers use [`resolve_metalink`]
/// (`host_pins = &[]`).
pub(crate) async fn resolve_metalink_pinned(
    url: &str,
    provider: &Arc<dyn Fn() -> bool + Send + Sync>,
    host_pins: &[(String, std::net::SocketAddr)],
) -> Result<MetalinkInfo> {
    // Feed-provided data → the same SSRF rules as downloads, applied
    // BEFORE any I/O (the input URL was chosen by the catalog feed, not
    // by the operator).
    validate_download_url(url, provider())?;

    // SEC-1: user-influenced URL — redirects are followed manually by
    // `follow_pinned_get` (per-hop validate + resolve + pin), exactly like
    // `fetch_catalog`; `host_pins` is its test seam (see
    // `netguard::pin_for_hop` — a pinned host is never DNS-looked-up,
    // but the per-hop `validate_download_url` string gate still runs).
    let PinnedResponse { response, .. } = follow_pinned_get(
        url,
        provider.clone(),
        host_pins,
        &|pin| build_download_client(ClientProfile::Control, pin),
        &|c, u| c.get(u),
    )
    .await?;
    // Non-2xx = an error, not a metalink body (repo-standard guard idiom).
    let response = response.error_for_status().map_err(Error::Http)?;
    // Size budget (L1): `Content-Length` over the cap is rejected BEFORE
    // reading; the post-read check covers chunked / lying bodies.
    let declared = response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    check_metalink_budget(declared, 0)?;
    let body = response.bytes().await.map_err(Error::Http)?;
    check_metalink_budget(declared, body.len())?;

    let info = parse_metalink(&String::from_utf8_lossy(&body))?;

    // Mirror hosts are feed data too — re-validate the chosen URL with the
    // LIVE setting (the policy may have changed since the input-URL check).
    if let Err(e) = validate_download_url(&info.best_url, provider()) {
        tracing::warn!("metalink mirror URL rejected by the SSRF guard: {e}");
        return Err(Error::InvalidInput(
            "the metalink's mirror URL is not allowed by the SSRF guard".into(),
        ));
    }
    Ok(info)
}

/// Budget decision for a `.meta4` response (L1) — pure, so it is
/// unit-testable without the pinned-GET path (mirrors `check_opds_budget`).
/// `declared` is the response's `Content-Length` (when the server sent
/// one); `actual` is the body length already read (0 on the pre-read
/// check).
fn check_metalink_budget(declared: Option<u64>, actual: usize) -> Result<()> {
    if let Some(cl) = declared {
        if cl > MAX_METALINK_BYTES {
            tracing::warn!(
                "metalink response exceeds the {MAX_METALINK_BYTES}-byte \
                 budget (Content-Length: {cl})"
            );
            return Err(Error::InvalidInput(format!(
                "metalink response exceeds the {MAX_METALINK_BYTES}-byte budget \
                 (Content-Length: {cl})"
            )));
        }
    }
    if (actual as u64) > MAX_METALINK_BYTES {
        tracing::warn!("metalink response is {actual} bytes (budget {MAX_METALINK_BYTES})");
        return Err(Error::InvalidInput(format!(
            "metalink response is {actual} bytes (budget {MAX_METALINK_BYTES})"
        )));
    }
    Ok(())
}

/// Parse a metalink document (pure — the network path's test seam, and the
/// fuzz target's entry point (`fuzz/fuzz_targets/fuzz_metalink.rs`): `pub` for
/// the same reason [`super::opds::parse_catalog`] is `pub` — the bytes come
/// from an attacker-influenced mirror, and the fuzz target must reach the
/// parser without a network).
///
/// Returns `Err` when the document has no `<file>` element or no `<url>`
/// whose text ends in `.zim` (case-insensitive) — such a document is not
/// a usable ZIM metalink. The chosen mirror is the `.zim` URL with the
/// **lowest numeric `priority`** attribute; ties keep document order, and
/// a missing/unparseable `priority` is treated as `i64::MAX` (lowest
/// precedence, so mirrors that declare a priority always win).
pub fn parse_metalink(xml: &str) -> Result<MetalinkInfo> {
    let mut reader = Reader::from_str(xml);
    let mut buf = Vec::new();
    let mut filename: Option<String> = None;
    let mut sha256: Option<String> = None;
    // `(priority, url text)` for every `<url>` element INSIDE the
    // `<file>` element, in document order (the metalink's own
    // `<publisher><url>` etc. are feed metadata, not mirrors).
    let mut mirrors: Vec<(i64, String)> = Vec::new();
    // Whether we're inside the `<file>` element (mirror scope).
    let mut in_file = false;
    // Which text element we're accumulating into: "sha256" | "url".
    let mut text_target: Option<&'static str> = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = std::str::from_utf8(e.local_name().into_inner()).unwrap_or("");
                match name {
                    "file" => {
                        in_file = true;
                        if let Some(v) = attr_value(&e, "name") {
                            let v = v.trim().to_string();
                            if !v.is_empty() {
                                filename = Some(v);
                            }
                        }
                    }
                    "hash" if attr_value(&e, "type").as_deref() == Some("sha-256") => {
                        text_target = Some("sha256");
                    }
                    "url" if in_file => {
                        let priority = attr_value(&e, "priority")
                            .and_then(|p| p.parse::<i64>().ok())
                            .unwrap_or(i64::MAX);
                        mirrors.push((priority, String::new()));
                        text_target = Some("url");
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(target) = text_target {
                    let s = String::from_utf8_lossy(&e).trim().to_string();
                    if !s.is_empty() {
                        match target {
                            "url" => {
                                if let Some(m) = mirrors.last_mut() {
                                    m.1.push_str(&s);
                                }
                            }
                            // First-valid-wins (2026-12 review, Bugs F2): a
                            // later malformed element (or a second valid
                            // one) must not erase an already-captured hash
                            // — the old unconditional assignment was
                            // last-wins, so `valid, invalid` dropped the
                            // checksum entirely.
                            "sha256" => sha256 = sha256.or_else(|| hex_sha256(&s)),
                            _ => {}
                        }
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = std::str::from_utf8(e.local_name().into_inner()).unwrap_or("");
                match name {
                    "file" => in_file = false,
                    "hash" | "url" => text_target = None,
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => break, // malformed tail — keep what we have
            _ => {}
        }
        buf.clear();
    }

    // A document with no `<file>` element is not a usable ZIM metalink.
    if filename.is_none() {
        tracing::warn!("metalink document has no <file> element");
        return Err(Error::InvalidInput(
            "metalink document has no <file> element".into(),
        ));
    }
    // Choose the `.zim` mirror with the lowest priority; ties keep
    // document order (the strict-less-than comparison keeps the earlier
    // entry on a tie).
    let mut best: Option<(i64, String)> = None;
    for (priority, text) in mirrors {
        let clean = strip_query_fragment(text.trim()).to_string();
        if clean.is_empty() || !clean.to_ascii_lowercase().ends_with(".zim") {
            continue;
        }
        // F3 (2026-12): only absolute http(s) URLs are fetchable mirrors.
        // A schemeless value (`ftp.fau.de/x/a.zim` — relative to the
        // feed's base URL) or a non-http scheme (`ftp://…`) cannot be
        // fetched by the pinned-GET machinery: letting such a candidate
        // WIN the selection used to make `validate_download_url` reject
        // the WHOLE document ("invalid download URL") even when valid
        // absolute mirrors were listed. Such candidates are skipped here
        // instead — the "no `.zim` mirror" error below remains the
        // document-level verdict when nothing fetchable survives.
        if !is_fetchable_mirror_url(&clean) {
            continue;
        }
        let take = match best.as_ref() {
            None => true,
            Some((best_p, _)) => priority < *best_p,
        };
        if take {
            best = Some((priority, clean));
        }
    }
    let Some((_, best_url)) = best else {
        tracing::warn!("metalink document declares no .zim mirror URL");
        return Err(Error::InvalidInput(
            "metalink document declares no .zim mirror URL".into(),
        ));
    };
    Ok(MetalinkInfo {
        filename,
        sha256,
        best_url,
    })
}

/// True when `s` is an absolute `http:`/`https:` URL — the only mirror
/// candidate shape the download path can fetch (F3, 2026-12). A
/// schemeless value is a relative URL (`url::Url::parse` rejects it
/// without a base) and a non-http scheme (`ftp:`, `file:`, …) is outside
/// the pinned-GET machinery's scheme gate. (Whether the host is
/// *allowed* is netguard's job, not this predicate's.)
fn is_fetchable_mirror_url(s: &str) -> bool {
    url::Url::parse(s)
        .ok()
        .is_some_and(|u| u.scheme() == "http" || u.scheme() == "https")
}

/// The value of attribute `key` on start event `e` as a UTF-8 string —
/// quick-xml 0.41's `try_get_attribute` yields
/// `Result<Option<Attribute>, _>` whose `value` is a raw `Cow<[u8]>`, so
/// this helper flattens both layers and reads the bytes as UTF-8 (the
/// three attributes we read — `file@name`, `hash@type`, `url@priority` —
/// are plain ASCII; non-UTF-8 values are treated as absent).
fn attr_value(e: &quick_xml::events::BytesStart<'_>, key: &str) -> Option<String> {
    match e.try_get_attribute(key) {
        Ok(Some(attr)) => std::str::from_utf8(&attr.value).ok().map(|v| v.to_string()),
        Ok(None) | Err(_) => None,
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::{
        check_metalink_budget, is_fetchable_mirror_url, is_meta4_url, parse_metalink,
        resolve_metalink_pinned, MAX_METALINK_BYTES,
    };

    /// `downloads.allow_private_networks = false` provider (the seeded
    /// default) for the fetch-path tests below.
    fn provider_off() -> std::sync::Arc<dyn Fn() -> bool + Send + Sync> {
        std::sync::Arc::new(|| false)
    }

    /// The real sample metalink (Kiwix, `devdocs_en_influxdata_2026-10`) —
    /// the shape `resolve_metalink` must understand.
    const SAMPLE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <generator>MirrorBrain/2.19.0</generator>
  <origin dynamic="true">https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4</origin>
  <published>2026-12-02T23:37:13Z</published>
  <publisher><name>Kiwix project</name><url>https://kiwix.org</url></publisher>
  <file name="devdocs_en_influxdata_2026-10.zim">
    <size>1873255</size>
    <hash type="md5">4340b9fa4765e09d34b16a597d03b255</hash>
    <hash type="sha-1">4fa2af2e57599f4d52ab9a7aeccd9094135c6bb0</hash>
    <hash type="sha-256">41a94445e1d3665e02afd86d82bb91d432b041a1fe0c01df4b3ad9dce0ef7ba4</hash>
    <pieces length="4194304" type="sha-1"><hash>4fa2af2e57599f4d52ab9a7aeccd9094135c6bb0</hash></pieces>
    <url location="de" priority="1">https://ftp.fau.de/kiwix/zim/devdocs/devdocs_en_influxdata_2026-10.zim</url>
    <url location="nl" priority="2">https://ftp.nluug.nl/pub/kiwix/zim/devdocs/devdocs_en_influxdata_2026-10.zim</url>
    <url location="dk" priority="3">https://mirrors.dotsrc.org/kiwix/zim/devdocs/devdocs_en_influxdata_2026-10.zim</url>
    <url location="us" priority="7">https://wi.mirror.driftle.ss/kiwix/zim/devdocs/devdocs_en_influxdata_2026-10.zim</url>
  </file>
</metalink>"#;

    #[test]
    fn parse_metalink_reads_the_sample_fixture() {
        let info = parse_metalink(SAMPLE).expect("the sample is a valid metalink");
        assert_eq!(
            info.filename.as_deref(),
            Some("devdocs_en_influxdata_2026-10.zim")
        );
        assert_eq!(
            info.sha256.as_deref(),
            Some("41a94445e1d3665e02afd86d82bb91d432b041a1fe0c01df4b3ad9dce0ef7ba4")
        );
        // The lowest-priority (best) mirror wins — priority 1 in the sample.
        assert_eq!(
            info.best_url,
            "https://ftp.fau.de/kiwix/zim/devdocs/devdocs_en_influxdata_2026-10.zim"
        );
    }

    /// A mixed-case `sha-256` value is normalized to lowercase hex;
    /// non-`sha-256` hash elements (md5, sha-1) are ignored.
    #[test]
    fn parse_metalink_normalizes_the_sha256_and_ignores_other_hash_types() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <hash type="md5">deadbeef</hash>
    <hash type="sha-256">A1B2C3D4E5F60718293A4B5C6D7E8F90A1B2C3D4E5F60718293A4B5C6D7E8F90</hash>
    <url priority="1">https://x/a.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(
            info.sha256.as_deref(),
            Some("a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90")
        );
    }

    /// Bugs F2 (2026-12): a SECOND malformed `<hash type="sha-256">`
    /// element must not erase the first valid one — first-valid-wins,
    /// not last-wins (the old unconditional assignment dropped the
    /// checksum entirely on `valid, invalid`).
    #[test]
    fn parse_metalink_sha256_second_malformed_element_keeps_first_valid() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <hash type="sha-256">a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90</hash>
    <hash type="sha-256">xyz</hash>
    <url priority="1">https://x/a.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(
            info.sha256.as_deref(),
            Some("a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90")
        );
    }

    /// Bugs F2 (2026-12): with TWO valid `<hash type="sha-256">` elements
    /// the FIRST one wins (first-valid-wins, not last-wins).
    #[test]
    fn parse_metalink_sha256_two_valid_elements_first_wins() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <hash type="sha-256">a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90</hash>
    <hash type="sha-256">f0e1d2c3b4a5968778695a4b3c2d1e0ff0e1d2c3b4a5968778695a4b3c2d1e0f</hash>
    <url priority="1">https://x/a.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(
            info.sha256.as_deref(),
            Some("a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90")
        );
    }

    /// Lowest NUMERIC priority wins regardless of document order.
    #[test]
    fn parse_metalink_picks_the_lowest_numeric_priority() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="5">https://x/p5.zim</url>
    <url priority="2">https://x/p2.zim</url>
    <url priority="9">https://x/p9.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(info.best_url, "https://x/p2.zim");
    }

    /// Ties on priority keep document order (the first one wins).
    #[test]
    fn parse_metalink_priority_tie_keeps_document_order() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="3">https://x/first.zim</url>
    <url priority="3">https://x/second.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(info.best_url, "https://x/first.zim");
    }

    /// A missing/unparseable `priority` is the lowest precedence: a mirror
    /// that declares a priority always beats one that does not.
    #[test]
    fn parse_metalink_missing_priority_is_lowest_precedence() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url>https://x/no-priority.zim</url>
    <url priority="7">https://x/p7.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("valid");
        assert_eq!(info.best_url, "https://x/p7.zim");
    }

    /// Rejection: no `<url>` whose text ends in `.zim` (the mirror set only
    /// names `.meta4`/`.txt` files) → `Err`.
    #[test]
    fn parse_metalink_rejects_when_no_zim_mirror() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="1">https://x/a.zim.meta4</url>
    <url priority="2">https://x/a.txt</url>
  </file>
</metalink>"#;
        assert!(parse_metalink(xml).is_err());
    }

    /// Rejection: no `<file>` element at all → `Err`.
    #[test]
    fn parse_metalink_rejects_when_missing_file_element() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <origin>https://x/a.zim.meta4</origin>
  <url priority="1">https://x/a.zim</url>
</metalink>"#;
        assert!(parse_metalink(xml).is_err());
    }

    /// Rejection: a `<url>` element OUTSIDE the `<file>` element is not a
    /// mirror candidate (the metalink's own `<publisher><url>` is feed
    /// metadata, not a download location).
    #[test]
    fn parse_metalink_ignores_urls_outside_the_file_element() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <publisher><name>K</name><url>https://publisher.example/a.zim</url></publisher>
  <file name="a.zim">
    <url priority="1">https://x/inside.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("the file's own url is usable");
        assert_eq!(info.best_url, "https://x/inside.zim");
    }

    /// Entity declarations and references must not change what the parser
    /// accepts or the values it extracts — the fuzz corpus carries an
    /// `entity-bomb.meta4` seed for the same reason, and this is its
    /// non-hermetic twin (see `fuzz/README.md`).
    ///
    /// The property that makes the metalink path safe against the classic XML
    /// attacks is that **general entities are never resolved**: quick-xml's
    /// event reader (`Reader::from_str` + `read_event_into`) reports entity
    /// references without substituting anything, and this parser only
    /// accumulates `Event::Text`. A billion-laughs document therefore cannot
    /// expand into the allocation that kills a download worker, and a `SYSTEM`
    /// `file:///etc/passwd` entity cannot exfiltrate a file into
    /// `filename`/`best_url` — the reference stays literal text. The
    /// assertions pin exactly that: the parse terminates, nothing was
    /// expanded, and the chosen mirror is the real http(s) candidate rather
    /// than anything entity-derived.
    ///
    /// If a future change resolves entities here, the `!contains("AAAA")` and
    /// "no checksum" assertions fail — and the fuzz target's post-conditions
    /// start firing on its previously inert seed.
    #[test]
    fn parse_metalink_never_resolves_entities() {
        // `&a;` self-nests (the billion-laughs shape), `&sys;` names an
        // external file, `&amp;` is the predefined entity. All three must stay
        // literal.
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE metalink [
  <!ENTITY a "AAAA&a;AAAA">
  <!ENTITY sys SYSTEM "file:///etc/passwd">
]>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="&a;&sys;&amp;.zim">
    <hash type="sha-256">&a;</hash>
    <url priority="9">https://mirror.example.net/bomb.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("entities must not break the parse");

        let name = info.filename.expect("the <file> name is present");
        assert!(
            !name.contains("AAAA"),
            "an internal entity was expanded into the filename: {name:?}"
        );
        assert!(
            !name.contains("root:") && !name.contains("/etc/passwd"),
            "an external entity was resolved into the filename: {name:?}"
        );
        // The hash slot holds raw reference text, which is not hex → no
        // checksum, rather than an expanded/absurd one.
        assert_eq!(
            info.sha256, None,
            "entity text must not normalize into a checksum"
        );
        assert_eq!(info.best_url, "https://mirror.example.net/bomb.zim");
    }

    /// Malformed and truncated documents are the fuzz target's bread and
    /// butter; this is the unit twin of the two documented tolerances: a
    /// truncated tail keeps what parsed (`Err(_) => break`), and a document
    /// with no usable `<file>`/`.zim` mirror is a rejection rather than a
    /// success with a garbage URL.
    #[test]
    fn parse_metalink_tolerant_of_truncated_and_incomplete_documents() {
        // Truncated mid-document: the `<file>` and its mirror already parsed.
        let truncated = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="half.zim">
    <url priority="1">https://mirror.example.net/half.zim"#;
        let info = parse_metalink(truncated).expect("a truncated tail keeps what it read");
        assert_eq!(info.filename.as_deref(), Some("half.zim"));
        assert_eq!(info.best_url, "https://mirror.example.net/half.zim");

        // No `<file>` at all; a `<file>` whose only mirror is un-fetchable
        // (F3: `ftp:` is outside the pinned-GET scheme gate); an attribute-only
        // name. All rejections, none a panic.
        assert!(parse_metalink("<metalink></metalink>").is_err());
        assert!(parse_metalink(
            "<metalink><file name=\"a.zim\"><url>ftp://x/a.zim</url></file></metalink>"
        )
        .is_err());
        assert!(
            parse_metalink("<metalink><file><url>https://x/a.zim</url></file></metalink>").is_err()
        );
    }

    /// The production decode is `String::from_utf8_lossy` (in
    /// `resolve_metalink_pinned`), so a hostile mirror's invalid bytes reach
    /// the parser as U+FFFD rather than as raw bytes — the shape the fuzz
    /// target generates and the shape this pins: the parse still terminates and
    /// the mirror selection is unaffected, while the garbage `name` survives as
    /// replacement characters.
    ///
    /// Pinned because it is the load-bearing detail two layers away: the
    /// replacement-char name is NOT what reaches the filesystem — `add_download`
    /// rejects any name with separators/`..`/leading dot via
    /// `files::validate_download_name` (`meta4_name` flows through the same
    /// check), so a metalink cannot steer the `.part` path. If a future change
    /// ever drops that check, this test is the record that the metalink
    /// document — not the operator — supplied the name.
    #[test]
    fn parse_metalink_survives_the_lossy_decode_of_binary_bodies() {
        let binary = b"<?xml version=\"1.0\"?>\n<metalink>\n  <file name=\"\xff\xfe\">\n    <url priority=\"1\">https://mirror.example.net/x.zim</url>\n  </file>\n</metalink>";
        let xml = String::from_utf8_lossy(binary);
        let info = parse_metalink(&xml).expect("binary bytes are tolerated, not fatal");
        assert_eq!(
            info.filename.as_deref(),
            Some("\u{fffd}\u{fffd}"),
            "the lossy decode must reach the parser as replacement chars"
        );
        assert_eq!(info.best_url, "https://mirror.example.net/x.zim");
    }

    #[test]
    fn metalink_budget_rejects_oversized_bodies() {
        // Pre-read check on a lying Content-Length.
        assert!(check_metalink_budget(Some(MAX_METALINK_BYTES + 1), 0).is_err());
        // Post-read check on an actually-large body (chunked / lying CL).
        assert!(check_metalink_budget(None, MAX_METALINK_BYTES as usize + 1).is_err());
        assert!(check_metalink_budget(Some(MAX_METALINK_BYTES + 1), 0).is_err());
        // Within budget: declared and actual both pass.
        assert!(check_metalink_budget(Some(2048), 2048).is_ok());
        assert!(check_metalink_budget(None, 2048).is_ok());
    }

    #[test]
    fn is_meta4_url_recognizes_the_suffix() {
        assert!(is_meta4_url(
            "https://lb.download.kiwix.org/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4"
        ));
        assert!(is_meta4_url("https://x/a.ZIM.META4"));
        assert!(is_meta4_url("https://x/a.zim.meta4?token=1#frag"));
        assert!(!is_meta4_url("https://x/a.zim"));
        assert!(!is_meta4_url("https://x/a.meta4.txt"));
        assert!(!is_meta4_url("https://x/a.meta41"));
    }

    // ── F3 (2026-12): relative / non-http mirror candidates ──────────────

    /// F3 predicate: absolute http(s) URLs only — schemeless values are
    /// relative (unparseable without a base), non-http schemes are outside
    /// the pinned-GET machinery's scheme gate.
    #[test]
    fn is_fetchable_mirror_url_accepts_only_absolute_http_urls() {
        assert!(is_fetchable_mirror_url("https://x/a.zim"));
        assert!(is_fetchable_mirror_url("http://10.0.0.5/a.zim"));
        assert!(!is_fetchable_mirror_url("ftp.fau.de/x/a.zim")); // schemeless
        assert!(!is_fetchable_mirror_url("ftp://ftp.fau.de/x/a.zim"));
        assert!(!is_fetchable_mirror_url("file:///var/a.zim"));
        assert!(!is_fetchable_mirror_url("not a url at all.zim"));
    }

    /// F3's gate is `url::Url::parse` + a scheme test, and the `url` crate
    /// implements the WHATWG recovery for a special scheme whose `//` is
    /// missing: `https:/evil.com/a.zim` (one slash) and `https:evil.com/a.zim`
    /// (none) both parse as `https://evil.com/a.zim`. So both survive F3 —
    /// pinned here because the consequence is visible two layers up:
    ///
    /// - `best_url` carries the document's RAW spelling, not the normalized
    ///   form, so the download row's URL/dedup key is what the mirror wrote.
    ///   The same object can therefore hold two live rows
    ///   (`https://host/a.zim` and `https:host/a.zim`) — the BUG-3 dedup
    ///   invariant is per-text, not per-parsed-URL.
    /// - What the download path enforces on is the parse, not the text: the
    ///   host `netguard` checks is the host reqwest dials (same crate), so
    ///   this recovery cannot smuggle a host past the SSRF gate. A
    ///   `000000000000` host literal is the sharp edge — it parses to
    ///   `0.0.0.0`, which the gate then judges like any other address.
    ///
    /// If the F3 gate ever becomes a textual prefix test, the first assertion
    /// fails and the second documents what the replacement must preserve.
    #[test]
    fn parse_metalink_f3_accepts_url_crate_recovered_scheme_spellings() {
        let xml = |u: &str| {
            format!(
                "<metalink><file name=\"a.zim\"><url priority=\"1\">{u}</url></file></metalink>"
            )
        };
        for raw in ["https:/evil.com/a.zim", "https:evil.com/a.zim"] {
            let info = parse_metalink(&xml(raw))
                .unwrap_or_else(|_| panic!("{raw:?} must survive F3 (it parses as https)"));
            assert_eq!(info.best_url, raw, "best_url keeps the raw spelling");
            let parsed = url::Url::parse(&info.best_url).expect("the download path can parse it");
            assert_eq!(parsed.scheme(), "https");
            assert_eq!(
                parsed.host_str(),
                Some("evil.com"),
                "the host netguard checks is the host the client dials"
            );
        }
        // The recovered shape is still a *documented* rejection when it is not
        // http(s) at all.
        assert!(parse_metalink(&xml("ftp:/evil.com/a.zim")).is_err());
    }

    /// F3: a schemeless (relative) mirror candidate at the BEST priority
    /// is skipped in selection — the next absolute mirror wins, instead of
    /// the whole document being rejected after selection.
    #[test]
    fn parse_metalink_f3_skips_schemeless_mirror_candidates() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="1">ftp.fau.de/x/a.zim</url>
    <url priority="2">https://x/a.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("the absolute mirror is usable");
        assert_eq!(info.best_url, "https://x/a.zim");
    }

    /// F3: a non-http scheme (`ftp://`) is not fetchable either.
    #[test]
    fn parse_metalink_f3_skips_non_http_scheme_mirrors() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="1">ftp://ftp.fau.de/x/a.zim</url>
    <url priority="2">https://x/a.zim</url>
  </file>
</metalink>"#;
        let info = parse_metalink(xml).expect("the absolute mirror is usable");
        assert_eq!(info.best_url, "https://x/a.zim");
    }

    /// F3: when NO candidate is an absolute http(s) URL, the document is
    /// rejected with the settled "no `.zim` mirror" verdict — the same
    /// error class as before F3 (`Error::InvalidInput`), only now the
    /// rejection happens at selection time instead of at
    /// `validate_download_url` after selection.
    #[test]
    fn parse_metalink_f3_all_unfetchable_mirrors_reject_the_document() {
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="a.zim">
    <url priority="1">ftp.fau.de/x/a.zim</url>
    <url priority="2">ftp://ftp.fau.de/x/a.zim</url>
  </file>
</metalink>"#;
        let err = parse_metalink(xml).expect_err("no fetchable mirror");
        assert!(
            matches!(
                err,
                crate::error::Error::InvalidInput(ref m) if m.contains("no .zim mirror")
            ),
            "the settled document-level verdict, got: {err:?}"
        );
    }

    // ── Y4 (2026-12): `resolve_metalink` itself, driven at wiremock via   ──
    // ── the netguard `host_pins` test seam (`resolve_metalink_pinned`).   ──

    /// Y4: an SSRF-blocked METALINK URL is rejected by the URL gate
    /// BEFORE any HTTP I/O (wiremock receives zero requests). Covers the
    /// loopback literal (downloads never allow loopback), the link-local
    /// metadata address (blocked unconditionally), and a private range
    /// under `allow_private_networks = false`.
    #[tokio::test]
    async fn resolve_metalink_rejects_ssrf_blocked_url_before_http() {
        use wiremock::MockServer;
        let server = MockServer::start().await;
        let provider = provider_off();
        for (blocked, why) in [
            ("http://127.0.0.1:9/x.zim.meta4", "loopback"),
            (
                "http://169.254.169.254/latest/x.zim.meta4",
                "link-local metadata",
            ),
            (
                "http://10.0.0.5/x.zim.meta4",
                "private (allow_private=false)",
            ),
        ] {
            let err = resolve_metalink_pinned(blocked, &provider, &[])
                .await
                .expect_err("SSRF-blocked metalink URL must be rejected");
            match err {
                crate::error::Error::InvalidInput(msg) => assert!(
                    msg.contains("blocked"),
                    "{why}: expected a blocked-range message, got: {msg}"
                ),
                other => panic!("{why}: expected InvalidInput (SSRF class), got {other:?}"),
            }
        }
        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "the SSRF gate must fire before any HTTP I/O"
        );
    }

    /// Y4: a `.meta4` URL that 302-redirects to a blocked target is
    /// refused by the manual redirect chain BEFORE connecting to the
    /// target — the settled `Error::InvalidInput` SSRF class, and the
    /// mock sees only the initial hop.
    #[tokio::test]
    async fn resolve_metalink_refuses_redirect_to_blocked_target() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        for (location, why) in [
            ("http://10.0.0.5/x.zim", "private (allow_private=false)"),
            (
                "http://127.0.0.1:9/x.zim",
                "loopback (downloads never allow it)",
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/hop.meta4"))
                .respond_with(ResponseTemplate::new(302).append_header("Location", location))
                .mount(&server)
                .await;
            let pins = [("testhost".to_string(), *server.address())];
            let err = resolve_metalink_pinned(
                &format!("http://testhost:{}/hop.meta4", server.address().port()),
                &provider_off(),
                &pins,
            )
            .await
            .expect_err("redirect target must be refused");
            match err {
                crate::error::Error::InvalidInput(msg) => assert!(
                    msg.contains("blocked"),
                    "{why}: expected a blocked-range message, got: {msg}"
                ),
                other => panic!("{why}: expected InvalidInput (SSRF class), got {other:?}"),
            }
            let got = server.received_requests().await.unwrap_or_default();
            assert_eq!(
                got.len(),
                1,
                "{why}: no request may leave for the blocked target"
            );
            assert_eq!(got[0].url.path(), "/hop.meta4");
        }
    }

    /// Y4: a `.meta4` response over the 256 KiB budget is rejected.
    /// SETTLED SEMANTICS (pinned against the shipped code): the rejection
    /// is `Error::InvalidInput` with the "budget" detail — NOT
    /// `Error::Torrent` — so at the handler boundary it lands on the
    /// generic 400 "could not be resolved" remap, not the 502 reserved
    /// for transport / non-2xx failures.
    ///
    /// Y4(a): wiremock/hyper sends `Content-Length` for a known-length
    /// body, so the DECLARED-length pre-check is what fires on the wire:
    /// the message carries the `(Content-Length: …)` marker, proving the
    /// rejection happened BEFORE the body was read (`check_metalink_budget`
    /// runs with `actual = 0`, before `response.bytes()`).
    #[tokio::test]
    async fn resolve_metalink_oversized_body_is_a_budget_invalid_input() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/big.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![
                b'x';
                MAX_METALINK_BYTES
                    as usize
                    + 1
            ]))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let err = resolve_metalink_pinned(
            &format!("http://testhost:{}/big.zim.meta4", server.address().port()),
            &provider_off(),
            &pins,
        )
        .await
        .expect_err("oversized metalink must be rejected");
        match err {
            crate::error::Error::InvalidInput(msg) => {
                assert!(
                    msg.contains("budget"),
                    "expected the budget message, got: {msg}"
                );
                assert!(
                    msg.contains("Content-Length"),
                    "expected the pre-read (declared-length) rejection, got: {msg}"
                );
            }
            other => panic!("expected InvalidInput (budget class), got {other:?}"),
        }
    }

    /// Y1(c): an upstream HTTP failure (wiremock returns 500 for the
    /// `.meta4` document) surfaces as `Error::Http` — the class the
    /// settled handler branch passes through UNCHANGED (no generic-400
    /// remap). At the app boundary `Error::Http` maps to 502 "upstream
    /// request failed" (`src/error.rs::status_and_message`), so the
    /// settled semantics pinned here are: metalink server 500 → 502
    /// (unlike DNS failures, which the handler remaps to the generic
    /// 400 — see `serve::handlers::downloads::tests`).
    #[tokio::test]
    async fn resolve_metalink_upstream_500_surfaces_as_the_http_error_class() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/err.zim.meta4"))
            .respond_with(ResponseTemplate::new(500).set_body_string("oops"))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let err = resolve_metalink_pinned(
            &format!("http://testhost:{}/err.zim.meta4", server.address().port()),
            &provider_off(),
            &pins,
        )
        .await
        .expect_err("a 500 response must not be parsed as a metalink");
        match err {
            crate::error::Error::Http(_e) => {}
            other => {
                panic!("expected the Http error class (handler pass-through → 502), got {other:?}")
            }
        }
    }

    /// Y4(b): a sub-budget body that is NOT a metalink document. This
    /// pins the CONSEQUENCE of the lying-`Content-Length` / chunked
    /// gap documented by the budget design (`check_metalink_budget`):
    ///
    /// - **lying-large CL** (declared over budget): rejected by the
    ///   pre-read check before any body bytes are read (pinned by the
    ///   declared-length unit tests and by the wire test above, whose
    ///   message carries the `(Content-Length: …)` marker);
    /// - **lying-small CL** (declared under budget, actual body huge):
    ///   HTTP content-length framing means the client reads exactly the
    ///   declared bytes, so both budget checks see only the declared
    ///   size and pass — the guard TRUSTS `Content-Length`; the
    ///   truncated body is caught by the PARSER instead (this test);
    /// - **chunked / no CL** (the known gap): the pre-check sees no
    ///   length, the body is read in full, and the POST-read check
    ///   rejects it — detection after the read, not before (`check_
    ///   metalink_budget(None, over)` is unit-pinned).
    ///
    /// The read semantics are a pre-existing idiom shared with
    /// `fetch_catalog` — pinned, deliberately not changed.
    ///
    /// Note on mockability: wiremock's hyper server ENFORCES CL/body
    /// consistency (serving a body that contradicts a custom
    /// `Content-Length` header panics the encoder: "payload claims
    /// content-length of N, custom content-length header claims M"),
    /// so a truly lying server response cannot be faithfully mocked;
    /// the client-side consequence of a lying-small CL — a sub-budget
    /// body reaching the parser — is what this test expresses.
    #[tokio::test]
    async fn resolve_metalink_sub_budget_body_that_is_not_a_metalink_is_a_parse_rejection() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // 10 bytes of garbage: within budget at every check, not a
        // metalink document at all.
        Mock::given(method("GET"))
            .and(path("/garbage.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 10]))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let err = resolve_metalink_pinned(
            &format!(
                "http://testhost:{}/garbage.zim.meta4",
                server.address().port()
            ),
            &provider_off(),
            &pins,
        )
        .await
        .expect_err("a non-metalink body must not resolve");
        match err {
            // The budget checks pass (10 bytes ≤ budget); the document is
            // rejected by the parser ("no `<file>` element"), not by the
            // budget — the lying-small-CL end state.
            crate::error::Error::InvalidInput(msg) => assert!(
                !msg.contains("budget"),
                "expected a parse rejection, not a budget rejection: {msg}"
            ),
            other => panic!("expected the InvalidInput class (parse rejection), got {other:?}"),
        }
    }

    /// Y4: mirror selection through the full fetch → parse → select path —
    /// ties on `priority` keep document order (the first listed wins),
    /// and the sha-256 claim comes back normalized.
    #[tokio::test]
    async fn resolve_metalink_priority_tie_keeps_document_order_end_to_end() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="tie.zim">
    <hash type="sha-256">A1B2C3D4E5F60718293A4B5C6D7E8F90A1B2C3D4E5F60718293A4B5C6D7E8F90</hash>
    <url priority="3">https://x/first.zim</url>
    <url priority="3">https://x/second.zim</url>
  </file>
</metalink>"#;
        Mock::given(method("GET"))
            .and(path("/tie.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(xml))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let info = resolve_metalink_pinned(
            &format!("http://testhost:{}/tie.zim.meta4", server.address().port()),
            &provider_off(),
            &pins,
        )
        .await
        .expect("valid metalink");
        assert_eq!(info.best_url, "https://x/first.zim");
        assert_eq!(
            info.sha256.as_deref(),
            Some("a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90")
        );
    }

    /// Y4 (F3 end-to-end): a metalink whose BEST-priority mirror is
    /// schemeless/relative still resolves — the unfetchable candidate is
    /// skipped and the next absolute mirror wins, instead of the whole
    /// document being rejected.
    #[tokio::test]
    async fn resolve_metalink_f3_relative_best_mirror_is_skipped_not_fatal() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="f3.zim">
    <url priority="1">ftp.fau.de/x/rel.zim</url>
    <url priority="2">https://x/abs.zim</url>
  </file>
</metalink>"#;
        Mock::given(method("GET"))
            .and(path("/f3.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(xml))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let info = resolve_metalink_pinned(
            &format!("http://testhost:{}/f3.zim.meta4", server.address().port()),
            &provider_off(),
            &pins,
        )
        .await
        .expect("the absolute mirror is usable");
        assert_eq!(info.best_url, "https://x/abs.zim");
    }

    /// Y4 (F3 end-to-end): when NO candidate is an absolute http(s) URL,
    /// the document is rejected with the settled "no `.zim` mirror"
    /// `Error::InvalidInput` — after the fetch (wiremock sees exactly one
    /// request), which is the correct cost for a content-level verdict.
    #[tokio::test]
    async fn resolve_metalink_f3_all_relative_mirrors_reject_the_document() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let xml = r#"<?xml version="1.0"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="f3.zim">
    <url priority="1">ftp.fau.de/x/rel.zim</url>
    <url priority="2">ftp://ftp.fau.de/x/rel2.zim</url>
  </file>
</metalink>"#;
        Mock::given(method("GET"))
            .and(path("/f3.zim.meta4"))
            .respond_with(ResponseTemplate::new(200).set_body_string(xml))
            .mount(&server)
            .await;
        let pins = [("testhost".to_string(), *server.address())];
        let err = resolve_metalink_pinned(
            &format!("http://testhost:{}/f3.zim.meta4", server.address().port()),
            &provider_off(),
            &pins,
        )
        .await
        .expect_err("no fetchable mirror");
        match err {
            crate::error::Error::InvalidInput(msg) => assert!(
                msg.contains("no .zim mirror"),
                "the settled document-level verdict, got: {msg}"
            ),
            other => panic!("expected InvalidInput, got {other:?}"),
        }
        let reqs = server.received_requests().await.unwrap_or_default();
        assert_eq!(reqs.len(), 1, "the fetch itself did happen");
    }
}
