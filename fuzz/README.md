# Fuzz workspace (cargo-fuzz)

Attacker-influenced parsers — `.zim` archives (torrent/OPDS-sourced), OPDS
Atom feed XML, and `.meta4` metalink bodies — are parsed by third-party crates
(`zim` 0.5, `quick-xml` 0.41) that RUSTSEC's advisory DB cannot see; this
standalone cargo-fuzz workspace is the tracking mechanism for their robustness
(see the `audit` job note in `.github/workflows/ci.yml`). It is a separate
workspace (the empty `[workspace]` table in `Cargo.toml` keeps the repo-root
build unaffected) and is wired into CI as a low-frequency gate
(`.github/workflows/fuzz.yml` — paths + schedule; that file's notes
explain why). Run it locally with a nightly toolchain for fast iteration:
`cargo +nightly fuzz run fuzz_zim`, `cargo +nightly fuzz run fuzz_opds` or
`cargo +nightly fuzz run fuzz_metalink`
(first run builds the harnesses;
each target's corpus is seeded under `fuzz/corpus/<target>/` with the
`tests/fixtures/tiny.zim` fixture / a minimal Kiwix-style feed / the Kiwix
`.meta4` shape from `src/torrent/metalink.rs`'s unit tests, and new
interesting inputs accumulate there plus in `fuzz/artifacts/` on a crash).

## Why `fuzz_metalink` is not covered by `fuzz_opds`

Both parsers are quick-xml loops over bytes fetched from a URL, but they share
no code and their trust boundaries differ. An OPDS feed comes from the
operator's configured catalog URL; a metalink is fetched from wherever a feed
entry's acquisition link points, and `resolve_metalink` parses the body before
the chosen mirror URL is handed to the download path — so the metalink parser
runs on input chosen by the *upstream*, with only the 256 KiB size budget in
front of it (`MAX_METALINK_BYTES`). Its loop also has work the OPDS loop has no
equivalent of: mirror `priority` selection with a document-order tie-break, and
the F3 filter that skips relative / non-http candidates. The harness asserts
that loop's own post-conditions (absolute http(s) `.zim` mirror, non-empty
`<file>` name, 64-char lowercase `sha256`, determinism across identical input),
so "tolerant of junk" can never silently become "confidently wrong".

Its four seeds are the shapes that history suggests: `seed.meta4` (a valid
Kiwix document, reaching the priority tail), `entity-bomb.meta4` (a nested
`&a;` self-reference plus a `SYSTEM "file:///etc/passwd"` entity, alongside a
relative URL, an `ftp:` URL and a priority tie), `truncated.meta4` (an
unclosed document, the `Err(_) => break` path), and `recovered-scheme.meta4`
(a mirror whose scheme lost its `//`).

The last one is the harness's first find, and it is a behavior note rather than
a crash: the `url` crate recovers `https:/host/path` and `https:host/path` into
`https://host/path` (WHATWG's missing-authority-slashes rule), so such a mirror
passes the F3 http(s) gate — and because `best_url` carries the document's raw
text, the queue can hold a URL whose spelling differs from the object it names
(two live rows for one ZIM). SSRF enforcement is not affected: `netguard` parses
the same string with the same crate, so the host it screens is the host the
client dials. That is why the harness asserts the **parsed** URL (scheme +
non-empty host + `.zim` path), not a textual `https://` prefix — a prefix
assertion would report this as a crash and hide what actually matters.

The entity seed is a regression tripwire, not a live defense: quick-xml's event
reader never resolves general entities, which is *why* the metalink path is
immune to billion-laughs expansion and `SYSTEM` exfiltration — `parse_metalink`
accumulates only `Event::Text`, so `&a;` stays literal text. The day someone
makes this parser entity-aware, `parse_metalink_never_resolves_entities` (in
`src/torrent/metalink.rs`) fails and this seed stops being inert.
