# RustSec accepted-risk memo

Date: 2026-12-22 (2026-12 themed dependency review). This records which
RUSTSEC findings in `Cargo.lock` were fixed by in-range bumps, which are
accepted with explicit revisit triggers, and corrects two claims the review
report made about the audit gate. Every `cargo`/`grep` claim below was run
against this tree on 2026-12-22; the advisory DB was a fresh clone of
RustSec/advisory-db at `29d9e4e` (2026-12-22, 1683 advisories).

## The audit gate — and a correction to the 2026-12 review's record

The `audit` job (`.github/workflows/ci.yml`) runs
`cargo audit --db <advisory-db clone> --ignore RUSTSEC-2026-0459`. The review
report claimed this gate is "permanently red on a non-exploitable stale lock
entry" and prescribed "`cargo update`-prune the lock". Both claims are false:

- **The gate is green.** With the documented ignore it exits 0 on the current
  tree (warnings — `unmaintained`/`unsound`/`yanked` — are allowed by
  `cargo audit`'s default threshold; only the one `error`-severity advisory,
  RUSTSEC-2026-0459, would fail it, and the `--ignore` carries the inline
  rationale). Without the ignore it fails with exactly that one vulnerability,
  which is what the ignore + this memo exist for.
- **The entry cannot be pruned by any lock operation.** `sqlx` 0.9.0 (the only
  0.9.x release; our requirement is `sqlx = "0.9"`) pins `sqlx-sqlite =0.9.0`,
  and `sqlx-sqlite` 0.9.0 requires `libsqlite3-sys >=0.30.1, <0.38.0`
  (`cargo metadata`) — the patched 0.39.0 is out of range and
  `cargo update -p libsqlite3-sys --precise 0.39.0` is rejected. A full
  `cargo generate-lockfile` re-resolution keeps the entry too (verified in a
  scratch dir): Cargo locks unselected optional dependencies of in-range
  packages by design.
- **Why it is safe to carry.** The `sqlite` feature is off (our sqlx features
  are `["postgres", "runtime-tokio", "tls-rustls-ring-native-roots", "chrono",
  "json"]`), no SQLite code is compiled for any target
  (`cargo tree --target all -i libsqlite3-sys` prints nothing), and the CVE
  (a crafted SQLite db+`-wal` pair read by a process that opens it) has no
  code path here. The advisory itself notes only builds that open such a
  pair are exposed.

**Revisit trigger:** the sqlx 1.x bump. That migration moves
`sqlx-sqlite`/`libsqlite3-sys` out of the lock (or to ≥0.39.0), and then the
CI `--ignore RUSTSEC-2026-0459` flag must be deleted in the same change.

## In-range bumps landed 2026-12-22

Targeted `cargo update -p <crate>` bumps only (no blanket update; the lock
diff is 7 packages). `Cargo.toml` is unchanged — every move is inside the
existing semver requirements.

| Crate | Before → after | Advisory | Outcome |
| --- | --- | --- | --- |
| tokio | 1.53.1 → 1.54.2 | RUSTSEC-2026-0386 (`AsyncFd` I/O-safety, unsound) | patched line is `>= 1.53.3`; advisory's affected functions are `AsyncFd::new`/`with_interest`/`try_new`/`try_with_interest` — **zero occurrences of `AsyncFd` in `src/`, `tests/`, `benches/`, `fuzz/`** (grep), so the advisory was already unreachable from our code; the bump is insurance. (The resolver selected 1.54.2; 1.55.0 also exists and is also patched.) |
| rustix | 1.1.4 → 1.1.7 | RUSTSEC-2026-0486 (xattr getters, unsound) | patched line is `>= 1.1.6`. Reachability: **dev-graph only** — rustix enters the tree solely via `tempfile` (dev-dependency; `cargo tree -i rustix -e normal` is empty), so it never appears in a release binary, and none of the six affected `fs` xattr functions are callable from `src/` at all. |
| serde, serde_core, serde_derive | 1.0.229 → 1.0.230 | yanked (all three) | non-yanked version exists in-range; cleared. |
| pin-project-lite | 0.2.17 → 0.2.19 | yanked | cleared. |
| libc | 0.2.189 → 0.2.192 | — | incidental to the rustix update. |

MSRV: the updated crates declare ≤ 1.85 (tokio the highest; rustix 1.65,
serde 1.71) against our `rust-version = 1.94`, and
`cargo +1.94.0 check --all-targets` passed, so the `msrv` CI jobs are
expected to stay green.

After these bumps `cargo audit --db /tmp/advisory-db --ignore
RUSTSEC-2026-0459` reports exactly 3 warnings — chrono, memmap,
rustc-serialize — all in the accepted-with-trigger category below.

## Accepted: the `zim` parser stack — `memmap` and `rustc-serialize`

**Advisories:** RUSTSEC-2020-0077 (memmap 0.7.0, unmaintained since 2020) and
RUSTSEC-2025-0025 (rustc-serialize 0.3.25, archived), both `patched = []` —
no fixed version exists anywhere, so no bump can clear them. Graph shape
(`cargo tree -i`): `zim` 0.5.0 → `memmap` 0.7.0 (direct), and
`zim` → `stopwatch` → `num` → `num-bigint` 0.1 → `rustc-serialize` (a
transitive curiosity of `zim`'s dependency chain).

**Trust boundary.** `.zim` archives reach the box from OPDS feeds, metalinks
and torrents — third-party bytes by design — and are then parsed
**in-process** by the `zim` crate: at ingest (`verify_zim` opens the archive,
`src/torrent/files.rs:270`, called on every completed download from both
download paths, e.g. `src/torrent/poller/complete.rs:129`) and on every index
run and content read (`zim::Zim::new`, `src/zim/index.rs`; the mmap-backed
reader is the architecture's own description, `docs/ARCHITECTURE.md` module
map). A parse memory-safety bug is code-execution-adjacent. This is the
risk RUSTSEC cannot see (the advisories here are `unmaintained`, not
exploits); the ci.yml `audit` job's note says the same.

**Mitigations that already exist** (each verified on 2026-12-22):

1. **Publisher-digest gate before the parse.** The direct download path
   hashes the `.part` file (`sha256_file`, `src/torrent/poller/direct.rs`)
   and compares it against the catalog's sha256 claim (parsed from the
   metalink/OPDS entry, `src/torrent/metalink.rs`) — on mismatch the file is
   refused "without the expensive central-dir parse", the row is marked
   error (`Error::ZimDigestMismatch`) and the bytes are deleted. Scope note,
   honestly: the digest is only compared when the catalog declares one; an
   absent claim falls through to the structural check (2).
2. **Structural validation at ingest.** `verify_zim`
   (`src/torrent/files.rs:270`) opens every completed archive through the
   same `zim` parser and rejects garbage/truncation/bad magic before the
   file is ever indexed or served (its tests cover those cases).
3. **Sandbox CSP on served ZIM content.** `RAW_CONTENT_CSP`
   (`src/serve/handlers/web.rs:46`): `default-src 'none'; script-src 'none';
   style-src 'unsafe-inline'; img-src data: blob:; font-src data:;
   frame-ancestors 'none'`, plus `X-Content-Type-Options: nosniff` and
   `X-Frame-Options: DENY` for browser-rendered HTML (the SEC-M1/M2 comments
   there spell out the attacker-controlled-central-directory assumption).
4. **Serving caps.** A single served raw entry is capped at 64 MiB
   (`MAX_RAW_BYTES`, `src/serve/handlers/content.rs:266` — "a hostile
   multi-GB entry must not spike memory per request"), and open mmap handles
   are LRU-capped at 16 (`MAX_OPEN_ZIMS`, `src/zim/mod.rs`), bounding fd and
   mapping usage.
5. **Fuzzing the exact production parse entry.** `fuzz/fuzz_targets/fuzz_zim.rs`
   drives `zim::Zim::new` on arbitrary bytes ("the exact call the production
   indexing pipeline uses"), run under ASan nightly by
   `.github/workflows/fuzz.yml` on a daily schedule (`17 6 * * *`) plus
   path triggers that include `Cargo.lock` — so every dependency change in
   this repo re-runs the fuzz gate. `fuzz/README.md` states the purpose in
   the same terms.

**Options considered (2026-12-22, crates.io API + `cargo search`):**

- **In-range `zim` bump: does not exist.** `zim`'s whole version list is
  0.2.0…0.5.0; 0.5.0 (2026-07-20) is the latest and still depends on
  `memmap` 0.7. There is no 0.5.1/0.6 drop-in that clears the advisories, so
  the "bump if it clears both with zero API change" condition fails.
  Encouragingly, 0.5.0 is recent — an upstream `memmap2` migration (the
  alternative RUSTSEC-2020-0077 itself names; `memmap2` is at 0.9.12 with
  ~500M downloads) is a plausible future release.
- **`libzim-rs` 0.1.1** (2026-12-13, active): GPL-3.0, ~86 total downloads,
  reads ZIM 6.3+ only.
- **`zim-rs` 0.1.1 / `zim-sys` 0.1.0** (last released 2024-05-17): safe/FFI
  bindings to C++ libzim — GPL-2.0-or-later, dormant for 2.5 years, and adds
  a C++ library build-dependency to the Docker image.
- **`zimfile` 0.1.0** (2026-11-16, pure Rust, Xapian indexes included):
  GPL-3.0-or-later, ~76 downloads, a spin-off of one MCP tool.

All three replacements are 0.1.x crates with negligible adoption and GPL
licenses against this project's MIT (`license = "MIT"`), and the swap touches
the archive-reader surface — `zim::Zim`/`Zim::new`, `Namespace`, `MimeType`,
`DirectoryEntry`, namespace ranges and directory iteration — at ~40 call
sites across 7 files (`src/content.rs`, `src/zim/mod.rs`, `src/zim/index.rs`,
`src/serve/handlers/content.rs`, `src/torrent/files.rs`,
`tests/integration/serve.rs`, plus doc refs). The fuzz corpus and
`verify_zim` semantics would be rebuilt against the new parser.

**Decision: keep `zim` 0.5 and accept the two advisories.** Swapping would
trade a parser whose exact behavior we have fuzz-gated, digest-gated and
sandboxed downstream, for a younger, less adopted, differently-licensed one
whose robustness against attacker archives is unknown — a risk regression,
not a fix. This is explicitly an owner decision (2026-12 review Security M2),
not an implementation detail; this memo is the place it is recorded.

**Revisit triggers** (any one):

- **A maintainer-free crash reproduced against a real archive** — a fuzz
  artifact from `fuzz.yml` that minimizes to bytes plausibly produced by a
  catalog-sourced `.zim`, or any crash in `verify_zim`/indexing in the field.
  Today's mitigation stack assumes the parser fails cleanly on malformed
  input; a reproduction breaks that assumption.
- **A maintained replacement ships** that clears both advisories with a
  compatible license — including upstream `zim` moving off `memmap`
  (`memmap2`) in a future release. Then re-evaluate the ~40-site migration
  against the (then-current) candidate.
- The trust boundary widening: archives sourced from anywhere other than the
  operator-configured catalogs, or serving ZIM content outside the
  sandbox-CSP path.

## Accepted: `chrono` (RUSTSEC-2026-0543, unmaintained)

`patched = []` — the advisory says all versions are affected, so there is no
in-range fix. `chrono` is pinned in by more than our own `chrono = "0.4"`:
the `chrono` features of both `sqlx` and `utoipa` are on (`Cargo.toml`), and
it types the timestamps through the DB layer and the OpenAPI schema. The
advisory's suggested successors (`jiff`, `time`) are a cross-crate refactor of
every timestamp in `src/db/`, `src/settings/`, the OPDS/audit paths and the
schema — a project, not a lockfile edit, and the whole ecosystem (sqlx,
utoipa, reqwest-adjacent stacks) carries the same unmaintained-chrono flag.

**Revisit trigger:** the first *vulnerability*-severity advisory against
chrono (not another `unmaintained` notice), or a sqlx/utoipa release that
drops or replaces chrono — at which point the migration is forced anyway and
should target the successor then.

## Verification log (2026-12-22)

- `cargo audit --db /tmp/advisory-db --ignore RUSTSEC-2026-0459` → exit 0,
  3 allowed warnings (chrono, memmap, rustc-serialize); without `--ignore` →
  exit 1 with the single documented libsqlite3-sys error.
- `cargo tree --target all -i libsqlite3-sys` → empty.
- `cargo tree -i rustix -e normal` → empty; `grep -rn "AsyncFd" src tests
  benches fuzz` → no matches.
- `cargo update -p libsqlite3-sys --precise 0.39.0` → rejected (out of
  `>=0.30.1, <0.38.0`); fresh `cargo generate-lockfile` in a scratch copy →
  keeps `sqlx-sqlite` 0.9.0 + `libsqlite3-sys` 0.37.0.
- `cargo check --all-targets` (1.96.0) → green; `cargo +1.94.0 check
  --all-targets` → green.
- Full suite on the strict DB gate (`ZIMSERVICE_REQUIRE_DB=1`): lib 925,
  bins 8, wiremock 24, doc 7, integration 82 — 0 failures, no skips.
