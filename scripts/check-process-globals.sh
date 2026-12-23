#!/bin/sh
# Process-globals inventory lint (docs/process_globals.md is the contract).
#
# The repo is fully dependency-injected; process-global statics are a
# documented exception, and the doc says "anything not listed here is a
# violation until it is justified and added". This script makes that
# sentence mechanically checkable, same idiom as check-boundaries.sh /
# check-raw-sql.sh: POSIX sh + grep only, a self-test that pins the
# detection, clear per-rule failure text, exit 0 clean / 1 on any
# violation (a self-test failure also exits 1).
#
# Rule G1: every TOP-LEVEL static in src/ (column-0 `static NAME`, also the
# `pub`/`pub(crate)`/`pub(...)` forms — any visibility) must appear as a
# whole word in docs/process_globals.md. Scope is top-level only on
# purpose: the doc's "Memoized statics" section tracks fn-local memos by
# convention, but only module-scoped statics can hide cross-instance state
# (the DI-exception question), so only those are gated. A name present in
# the doc only as a substring of a longer name does NOT count (word match).
#
# Note: #[cfg(test)] statics are NOT exempt — the doc lists them under
# "Test-only statics", so a new test global must be added there too.

set -u

DOC='docs/process_globals.md'

# static_names ROOT → sorted unique names of top-level statics under
# ROOT/src. ROOT is the walk root: `.` for the real run (the script runs
# from the repo root), the scratch root for the self-test (same relative-
# path contract as check-boundaries.sh's rule functions). The pattern is
# column-0 anchored: an indented `static` is fn-local (or in-file test
# module) and out of scope.
static_names() {
  (cd "$1" && grep -rhoE '^(pub(\([^)]*\))? )?static [A-Za-z_][A-Za-z0-9_]*' \
    src --include='*.rs' 2>/dev/null) |
    sed -E 's/.*static //' | sort -u
}

# missing_names ROOT DOCFILE → names from static_names that do not appear
# as a whole word in DOCFILE.
missing_names() {
  static_names "$1" | while read -r n; do
    grep -qw -- "$n" "$2" || printf '%s\n' "$n"
  done
}

# --- self-test ---------------------------------------------------------------
# Pins: a plain top-level static and a `pub` one missing from the doc are
# reported; a name present in the doc is not; an indented (fn-local)
# static is out of scope; a `pub(...)`-form static whose name appears in
# the doc only inside a LONGER name is reported (the word-match pin).
selftest_dir=$(mktemp -d)
trap 'rm -rf "$selftest_dir"' EXIT
mkdir -p "$selftest_dir/src"
{
  printf '%s\n' 'static MISSING_PLAIN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);'
  printf '%s\n' 'pub static MISSING_PUB: u32 = 0;'
  printf '%s\n' 'pub(crate) static DOCUMENTED_ONE: u32 = 0;'
  printf '%s\n' '    static FN_LOCAL_OUT_OF_SCOPE: u32 = 0;'
  printf '%s\n' 'pub(super) static SHORT: u32 = 0;'
} > "$selftest_dir/src/a.rs"
{
  printf '%s\n' '- `DOCUMENTED_ONE` — covered.'
  printf '%s\n' '  `SHORT_NAME_LONGER` is a different name.'
} > "$selftest_dir/doc.md"
got=$(missing_names "$selftest_dir" "$selftest_dir/doc.md")
want="MISSING_PLAIN
MISSING_PUB
SHORT"
if [ "$got" != "$want" ]; then
  echo "process-globals lint: SELF-TEST FAILED — detection drifted from its pinned" >&2
  echo "expected:" >&2
  printf '%s\n' "$want" >&2
  echo "got:" >&2
  printf '%s\n' "$got" >&2
  exit 1
fi

# --- real run ----------------------------------------------------------------
if [ ! -f "$DOC" ]; then
  echo "process-globals lint: $DOC not found (run from the repo root)" >&2
  exit 1
fi
missing=$(missing_names . "$DOC")
if [ -n "$missing" ]; then
  echo "process-globals lint: G1 — top-level static in src/ missing from $DOC: add it to the matching section (shared-mutable table = a justified DI exception, memoized list = built-once immutable, test-only list = cfg(test)) — a process global goes in the doc in the same commit as the code:" >&2
  printf '%s\n' "$missing" >&2
  exit 1
fi

echo "process-globals lint: OK — self-test passed; every top-level static in src/ appears in $DOC"
