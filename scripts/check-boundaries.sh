#!/bin/sh
# M2: module-boundary lint (the use-graph half of the boundary contract).
#
# Companion to check-raw-sql.sh, which owns the raw-SQL *call-site* rules
# (sqlx::query* markers + db::raw::* in src/serve/handlers/). This script
# enforces the module edges the raw-SQL lint does not see — a small
# use-graph/denylist check (grep over `crate::<module>` references and
# call shapes), same style: POSIX sh + grep only, a self-test that pins
# the detection, and a `// RAW-OK: <reason>` marker convention shared with
# check-raw-sql.sh where it applies.
#
# Rule P1 (presentation-layer separation): src/mcp/ and src/serve/ are the
# two presentation layers; neither may depend on the other. ARCHITECTURE.md
# (the `src/content.rs` entry): content.rs exists "so neither presentation
# layer depends on the other". A `crate::serve::` reference under
# src/mcp/ (or `use crate::serve;`) or a `crate::mcp::` reference under
# src/serve/ (outside pure comment lines) is a violation.
#
# Rule P2 (no raw-SQL literals in presentation layers): a string literal in
# src/serve/** or src/mcp/** that STARTS with an uppercase SQL
# statement keyword (SELECT/INSERT/UPDATE/DELETE/CREATE/ALTER/DROP/
# TRUNCATE/COPY/WITH + whitespace) is a violation — presentation layers
# must not carry SQL text at all. Case-sensitive on purpose: SQL in this
# codebase is uppercase, and a case-insensitive match would flag doc
# strings like "Update result". Additive vs check-raw-sql.sh (which sees
# sqlx::query* call sites): this catches SQL text with or without a call
# site, i.e. earlier.
#
# P2 covers ALL of src/serve/, not just src/serve/handlers/: the 2026-12
# review found a stats module at src/serve/db_stats.rs holding four catalog
# queries, which the handlers-only scope let through. The same reasoning that
# moved those queries to src/db/stats.rs applies to any serve-layer file.
#
# Rule P3 (no pool creation in presentation layers): src/serve/** and
# src/mcp/** must not create a database pool (`db::pool::create_pool` /
# `*Pool::connect`) — pools are owned by startup (src/startup.rs, the
# three-pool topology in ARCHITECTURE.md "Persistence layer") and handed
# over via AppState; a presentation layer opening its own pool would
# bypass that contract.
#
# Rule P4 (serve-layer files own no SQL — extends check-raw-sql.sh rule 2):
# rule 2 of check-raw-sql.sh covers src/serve/handlers/ only; the same
# "presentation layer owns no SQL" contract extends to the remaining
# serve-layer files (mod.rs, middleware.rs, openapi.rs, ...): a
# a `db::raw::*` call site there (in either spelling: `db::raw::fetch_all(`
# or the import-abbreviated `raw::fetch_all(` after `use crate::db::raw;`)
# must carry the same `// RAW-OK: <reason>`
# marker (on the call line or the line directly above it — identical
# marker contract to check-raw-sql.sh, pinned by its self-test).
#
# Rule P5 (no settings/serve → startup references): src/settings/ and
# src/serve/ must not reference `crate::startup::` (also the
# `use crate::startup;` form). settings/ and serve/ are lower layers; startup
# owns orchestration and depends on settings, so reaching into it from
# either would invert the graph. (Origin note: the rule was pinned by the
# 2026-10 project-wide review layering fix, which moved cross-layer process-
# mode env readers out of startup/ into the leaf module `crate::process`;
# that module has since been retired together with the multi-instance opt-
# outs it served, and the layering rule stands on its own.) Outside pure
# comment lines.
#
# Rule P6 (the `zims` repository owns every mutation of that table): no
# file under src/ outside src/db/zims.rs may carry a raw mutation
# statement targeting the `zims` table (`INSERT INTO zims` /
# `UPDATE zims` / `DELETE FROM zims`, uppercase SQL as in P2, word-
# boundary-checked so `zimservice_settings` does not match). `zims` is a
# LISTEN/NOTIFY table (crate::db::notify) and its repository
# (crate::db::zims — self-notifying writes plus the documented
# transaction-participant and batch-member escape hatches) fires
# `NOTIFY zimservice_catalog` INSIDE the layer that mutates the table: a
# raw writer outside the repository re-opens the 2026-12 review's
# Architecture M1 bug — a new `zims` write path that forgets the NOTIFY
# keeps every in-process test GREEN while serving stale catalog data to
# peer processes. Exemptions (all
# pinned by the self-test): src/db/zims.rs itself (the repository owns the
# statements); pure comment lines (prose about the contract does not
# write); a `// RAW-OK: <reason>` marker (same contract as P4 — a
# documented last resort that must also carry the NOTIFY to the new
# site); and test code — files under a `tests/` module directory or named
# `tests.rs` (the Rust convention for a factored-out `#[cfg(test)] mod
# tests;`, which carries no in-file attribute for a line-position check),
# and lines at-or-after the first top-level `#[cfg(test)]` attribute of
# the same file — fixtures wipe/seed `zims` rows freely and must not trip
# a production-writer rule (line-position heuristic; intentionally
# coarse, the codebase's module style puts test modules at file ends).
#
# Exit status: 0 when all rules are clean, 1 when a violation is found in
# any rule (a self-test failure also exits 1).

set -u

# SQL statement keywords that may open a raw-SQL string literal (P2).
SQL_KW='SELECT|INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|TRUNCATE|COPY|WITH'

# is_comment LINE → true (0) when LINE is a pure comment line (first
# non-whitespace char starts //, /* or * — the block-comment filler form).
is_comment() {
  case "${1#"${1%%[![:space:]]*}"}" in
    //* | /** | \**) return 0 ;;
    *) return 1 ;;
  esac
}

# suppressed_lines FILE → line numbers carrying a RAW-OK marker (the marker
# line itself, and the call line directly below it). Same contract and same
# helper shape as check-raw-sql.sh.
suppressed_lines() {
  grep -n 'RAW-OK' "$1" 2>/dev/null | grep -oE '^[0-9]+' |
    while read -r m; do
      printf '%s\n%s\n' "$m" "$((m + 1))"
    done
}

# p1_violations ROOT → cross-references between the two presentation
# layers. ROOT is the walk root: `.` for the real run (the script runs from
# the repo root), the scratch root for the self-test; the walked tree is
# `src/...` under it (same relative-path contract as check-raw-sql.sh's
# unmarked_query_sites, which is why the pinned self-test paths work in
# both modes).
p1_violations() {
  (cd "$1" && {
    grep -rnE 'crate::serve(::|;)' src/mcp --include='*.rs'
    grep -rnE 'crate::mcp(::|;)' src/serve --include='*.rs'
  } 2>/dev/null) |
    while IFS=: read -r f l rest; do
      is_comment "$rest" && continue
      printf '%s:%s\n' "$f" "$l"
    done
}

# p2_violations ROOT → string literals starting with an uppercase SQL
# statement keyword in the presentation layers (all of serve + mcp).
p2_violations() {
  (cd "$1" && grep -rnE "\"[[:space:]]*(${SQL_KW})[[:space:]]" \
    src/serve src/mcp --include='*.rs' 2>/dev/null) |
    while IFS=: read -r f l rest; do
      is_comment "$rest" && continue
      printf '%s:%s\n' "$f" "$l"
    done
}

# p3_violations ROOT → pool creation in the presentation layers.
p3_violations() {
  (cd "$1" && grep -rnE 'db::pool::create_pool|[A-Za-z_]*Pool::connect' \
    src/serve src/mcp --include='*.rs' 2>/dev/null) |
    while IFS=: read -r f l rest; do
      is_comment "$rest" && continue
      printf '%s:%s\n' "$f" "$l"
    done
}

# p4_violations ROOT → db::raw::* call sites in serve-layer files OUTSIDE
# src/serve/handlers/ (which check-raw-sql.sh rule 2 already covers)
# lacking a RAW-OK marker. Both spellings count: the 2026-12 review's stats
# module reached the pool through `use crate::db::raw;` + `raw::fetch_all(`,
# and a `db::raw::`-anchored pattern was blind to exactly that form.
p4_violations() {
  (cd "$1" && grep -rnE '(db::)?raw::[A-Za-z0-9_]+[^(]*\(' src/serve \
    --include='*.rs' 2>/dev/null) |
    while IFS=: read -r f l rest; do
      is_comment "$rest" && continue
      case "$f" in
        src/serve/handlers/*) continue ;;
      esac
      if ! suppressed_lines "$1/$f" | grep -xq "$l"; then
        printf '%s:%s\n' "$f" "$l"
      fi
    done
}

# p5_violations ROOT → `crate::startup::` references (also the
# `use crate::startup;` form) under src/settings/ and src/serve/. ROOT has
# the same walk-root contract as p1_violations. settings/ and serve/ are
# lower layers than startup (rule P5 — startup owns orchestration and
# depends on settings, so these edges would invert the graph); the shared
# live env readers both layers need live in the leaf module crate::process.
p5_violations() {
  (cd "$1" && grep -rnE 'crate::startup(::|;)' src/settings src/serve \
    --include='*.rs' 2>/dev/null) |
    while IFS=: read -r f l rest; do
      is_comment "$rest" && continue
      printf '%s:%s\n' "$f" "$l"
    done
}

# p6_violations ROOT → raw mutation statements on the `zims` table outside
# the repository module (rule P6 in the header; exemptions pinned by the
# self-test). Walks all of src/ — this table edge is not presentation-only.
p6_violations() {
  (cd "$1" && grep -rnE \
    '(INSERT[[:space:]]+INTO|UPDATE|DELETE[[:space:]]+FROM)[[:space:]]+zims([^[:alnum:]_]|$)' \
    src --include='*.rs' 2>/dev/null) |
    while IFS=: read -r f l rest; do
      case "$f" in
        src/db/zims.rs) continue ;;
        # Factored-out test modules (rule P6 header): `src/<..>/tests.rs`
        # and anything under a `tests/` directory are `#[cfg(test)]` code
        # by Rust convention — fixtures, not production writers.
        */tests.rs | */tests/*) continue ;;
      esac
      is_comment "$rest" && continue
      # Test-module fixture exemption: at-or-after the first top-level
      # `#[cfg(test)]` attribute of the same file (rule P6 header).
      cfg=$(grep -n '^#\[cfg(test)\]' "$1/$f" 2>/dev/null | head -1 | cut -d: -f1)
      if [ -n "$cfg" ] && [ "$l" -ge "$cfg" ]; then continue; fi
      if ! suppressed_lines "$1/$f" | grep -xq "$l"; then
        printf '%s:%s\n' "$f" "$l"
      fi
    done
}

# --- self-test (pins one positive + the suppression exemptions per rule) --
selftest_dir=$(mktemp -d)
trap 'rm -rf "$selftest_dir"' EXIT
mkdir -p "$selftest_dir/src/serve/handlers" "$selftest_dir/src/mcp" "$selftest_dir/src/settings" "$selftest_dir/src/db" "$selftest_dir/src/zim"
{
  # P1: mcp → serve reference (must be reported)
  printf '%s\n' 'let x = crate::serve::state::AppState;'
  # P1: mcp → serve in a comment line (must NOT be reported)
  printf '%s\n' '// mirrors the router in crate::serve::mod'
} > "$selftest_dir/src/mcp/a.rs"
{
  # P1: serve → mcp reference (must be reported)
  printf '%s\n' 'let x = crate::mcp::run;'
  # P5: serve → startup reference (must be reported)
  printf '%s\n' 'let _ = crate::startup::acquire_mutating_guard(&cfg).await;'
  # P5: startup reference in a comment line (must NOT be reported)
  printf '%s\n' '// see crate::startup::acquire_mutating_guard for the guard contract'
} > "$selftest_dir/src/serve/b.rs"
{
  # P5: settings → startup reference (must be reported)
  printf '%s\n' 'let _ = crate::startup::build_state(&config, req, None);'
} > "$selftest_dir/src/settings/a.rs"
{
  # P2: SQL string literal in a handler (must be reported)
  printf '%s\n' 'let q = "SELECT 1";'
  # P2: lowercase-starting doc string (must NOT be reported — case pin)
  printf '%s\n' 'let d = "Update result";'
  # P2: SQL literal in a comment line (must NOT be reported)
  printf '%s\n' '// let q = "DELETE FROM x";'
} > "$selftest_dir/src/serve/handlers/c.rs"
{
  # P3: pool creation in the serve layer (must be reported)
  printf '%s\n' 'let pool = db::pool::create_pool(&cfg).await;'
} > "$selftest_dir/src/serve/d.rs"
{
  # P3: pool creation in mcp (must be reported — the PgPool::connect form)
  printf '%s\n' 'let pool = sqlx::PgPool::connect(&url).await;'
} > "$selftest_dir/src/mcp/e.rs"
{
  # P2: SQL literal in a NON-handler serve file (must be reported — the
  # handlers-only scope was the gap a stats module's SQL text slipped through)
  printf '%s\n' 'let q = "SELECT pg_database_size(current_database())";'
} > "$selftest_dir/src/serve/stats.rs"
{
  # P4: unmarked db::raw::* call in a non-handler serve file (report)
  printf '%s\n' 'let x = db::raw::fetch_all(&p, "q1", |q| q.bind(1));'
  # P4: marker on the line directly above the call (suppressed)
  printf '%s\n' '// RAW-OK: self-test marker-above contract'
  printf '%s\n' 'let y = db::raw::execute(&p, "q2", |q| q.bind(2));'
  # P4: import-abbreviated call site (`use crate::db::raw;` then `raw::…`) —
  # must be reported (the spelling the old anchored pattern was blind to)
  printf '%s\n' 'let w = raw::fetch_one(&p, "q4", |q| q);'
} > "$selftest_dir/src/serve/middleware.rs"
{
  # P4: db::raw::* call INSIDE handlers/ (out of scope — check-raw-sql.sh
  # rule 2 owns it; must NOT be reported here)
  printf '%s\n' 'let z = db::raw::execute(&p, "q3", |q| q.bind(3));'
} > "$selftest_dir/src/serve/handlers/z.rs"
{
  # P6: production raw mutations of `zims` outside the repository (all
  # three statement kinds must be reported)
  printf '%s\n' 'let q = "INSERT INTO zims (name) VALUES ($1)";'
  printf '%s\n' 'let q = "UPDATE zims SET x = 1 WHERE name = $1";'
  printf '%s\n' 'let q = "DELETE FROM zims WHERE name = $1";'
  # P6: prose mentioning the statement (must NOT be reported — comment)
  printf '%s\n' '// the DELETE FROM zims fixture cleanup lives in test modules'
  # P6: RAW-OK marker on the line directly above (suppressed — contract)
  printf '%s\n' '// RAW-OK: self-test marker contract for P6'
  printf '%s\n' 'let q = "UPDATE zims SET y = 2 WHERE name = $1";'
  # P6: table sharing the name prefix (must NOT be reported — the
  # word-boundary check: zimservice_settings is not zims)
  printf '%s\n' 'let q = "UPDATE zimservice_settings SET v = 1"'
  # P6: lowercase prose inside a string (must NOT be reported — the same
  # case pin P2 uses)
  printf '%s\n' 'let m = "update zims row failed"'
} > "$selftest_dir/src/zim/writer.rs"
{
  # P6: the repository module itself (must NOT be reported — path exemption)
  printf '%s\n' 'let q = "INSERT INTO zims (name) VALUES ($1)";'
} > "$selftest_dir/src/db/zims.rs"
{
  # P6: factored-out test module (`#[cfg(test)] mod tests;` convention) —
  # fixture mutations in tests.rs / tests/mod.rs must NOT be reported
  # (path exemption; there is no in-file attribute for the line heuristic)
  printf '%s\n' 'let q = "DELETE FROM zims WHERE name = $1";'
} > "$selftest_dir/src/zim/tests.rs"
mkdir -p "$selftest_dir/src/zim/tests"
{
  printf '%s\n' 'let q = "DELETE FROM zims WHERE name = $1";'
} > "$selftest_dir/src/zim/tests/mod.rs"
{
  # P6: production mutation BEFORE the file's first top-level #[cfg(test)]
  # (must be reported) ... and the same statement in the test module AFTER
  # it (must NOT be reported — the fixture exemption)
  printf '%s\n' 'let q = "UPDATE zims SET z = 3 WHERE name = $1";'
  printf '%s\n' '#[cfg(test)]'
  printf '%s\n' 'mod tests {'
  printf '%s\n' 'let q = "DELETE FROM zims WHERE name = $1";'
  printf '%s\n' '}'
} > "$selftest_dir/src/settings/mutator.rs"

got=$(
  {
    p1_violations "$selftest_dir"
    p2_violations "$selftest_dir"
    p3_violations "$selftest_dir"
    p4_violations "$selftest_dir"
    p5_violations "$selftest_dir"
    p6_violations "$selftest_dir"
  } | sort
)
want="src/mcp/a.rs:1
src/mcp/e.rs:1
src/serve/b.rs:1
src/serve/b.rs:2
src/serve/d.rs:1
src/serve/handlers/c.rs:1
src/serve/middleware.rs:1
src/serve/middleware.rs:4
src/serve/stats.rs:1
src/settings/a.rs:1
src/settings/mutator.rs:1
src/zim/writer.rs:1
src/zim/writer.rs:2
src/zim/writer.rs:3"
if [ "$got" != "$want" ]; then
  echo "boundary lint: SELF-TEST FAILED — detection drifted from its pinned" >&2
  echo "expected:" >&2
  printf '%s\n' "$want" >&2
  echo "got:" >&2
  printf '%s\n' "$got" >&2
  exit 1
fi

# --- rule P1 ----------------------------------------------------------------
v=$(p1_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P1 — presentation layers must not depend on each other (src/mcp/ <-> src/serve/): the shared content service is src/content.rs; route new shared needs through it:" >&2
  printf '%s\n' "$v" >&2
  exit 1
fi

# --- rule P2 ----------------------------------------------------------------
v=$(p2_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P2 — raw-SQL string literal in a presentation layer (src/serve/, src/mcp/): SQL text belongs in src/db/ (move it into a named db::raw helper — see check-raw-sql.sh):" >&2
  printf '%s\n' "$v" >&2
  exit 1
fi

# --- rule P3 ----------------------------------------------------------------
v=$(p3_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P3 — pool creation in a presentation layer (src/serve/, src/mcp/): pools are owned by startup (src/startup.rs) and passed via AppState — never open a pool in the presentation layer:" >&2
  printf '%s\n' "$v" >&2
  exit 1
fi

# --- rule P4 ----------------------------------------------------------------
v=$(p4_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P4 — db::raw::* call site (either spelling) in a serve-layer file outside src/serve/handlers/ (extend of the check-raw-sql.sh rule-2 contract: presentation layer files own no SQL — move it into a named src/db/ helper; a // RAW-OK: <reason> marker is a last resort, not the fix):" >&2
  printf '%s\n' "$v" >&2
  exit 1
fi

# --- rule P5 ----------------------------------------------------------------
v=$(p5_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P5 — crate::startup:: reference under src/settings/ or src/serve/: settings/ and serve/ are lower layers — startup owns orchestration and depends on settings, so reaching into it inverts the graph; the shared live env readers both layers need live in the leaf module crate::process:" >&2
  printf '%s\n' "$v" >&2
  exit 1
fi

# --- rule P6 ----------------------------------------------------------------
v=$(p6_violations .)
if [ -n "$v" ]; then
  echo "boundary lint: P6 — raw mutation of the zims table outside the repository module: every zims write must live in src/db/zims.rs (crate::db::zims), where the NOTIFY zimservice_catalog fire travels with the write (self-notifying write, or the documented transaction-participant / batch-member escape hatch) — a raw writer elsewhere re-opens the Architecture M1 stale-catalog bug; a // RAW-OK: <reason> marker is a last resort, not the fix:"
  printf '%s\n' "$v" >&2
  exit 1
fi

echo "boundary lint: OK — self-test passed; presentation layers separated (mcp<->serve), no raw-SQL literals or pool creation in presentation layers, no db::raw::* call sites in serve-layer files outside handlers/ (both spellings), no startup references from settings/ or serve/, no raw zims mutations outside the src/db/zims.rs repository"
