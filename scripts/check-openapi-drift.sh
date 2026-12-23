#!/bin/sh
# Router<->OpenAPI drift lint (the mechanical half of the ARCH-4 "two-sided
# pinning" contract).
#
# Companion to check-boundaries.sh / check-raw-sql.sh /
# check-process-globals.sh: same dialect (POSIX sh + grep/sed only — no
# awk, no bashisms, no dependencies), same ROOT walk-root contract (the
# real run passes `.` from the repo root, the self-test passes its scratch
# dir; the walked tree is `src/serve/**` under it), same built-in
# self-test that pins the extraction, same conventions (fail text to
# stderr, exit 0 when clean / 1 on any violation or self-test failure).
#
# Why this exists: the two existing two-sided pinning tests
# (openapi.rs `openapi_paths_match_route_table`, handlers_test.rs
# `router_serves_all_registered_api_paths`) each compare against a HAND-
# MAINTAINED literal list. A new route forgotten in the utoipa `paths(...)`
# macro AND in both hand lists passes every gate: the server serves a
# route no schema describes and non-UI API consumers silently get nothing.
# This lint closes that hole by deriving BOTH sides from code — the router
# side from the `.route("<literal>"` call sites under src/serve/, the
# documented side from the `path = "<literal>"` argument of every
# `#[utoipa::path(` attribute block under src/serve/ — and asserting they
# agree modulo the R3 allowlist below. No list a forgetting can update
# twice is involved.
#
# Rule R1 (router side): the path template is the first string literal of
# every `.route(` call site. `.route_layer(` / `.nest(` / `.fallback(` do
# not match (the pattern requires `(` directly after `route`);
# `build_router` uses none of them today (verified 2026-12) — if a
# `.nest` group is ever added, extend router_paths() (its literals need
# the mount-prefix). rustfmt puts the literal on its own line when the
# call is long, so each file (comment-stripped first) is folded onto one
# line before matching: the literal may sit any number of lines below its
# `.route(`. Router wildcard templates are normalized to OpenAPI form
# before comparison (`{*path}` → `{path}`): axum spells the `/w/` sub-path
# capture `{*path}` where utoipa documents the same template `{path}` —
# the hand-maintained list already pins `/w/{zim}/{path}` against utoipa,
# so the router side is what gets normalized (pinned by the self-test).
#
# Rule R2 (documented side): every `path = "<literal>"` inside a
# `#[utoipa::path(` attribute block, tracked by a line-state machine from
# the opener to the first line closing it (`)]` — a nested tuple close
# inside the attribute is `),` / `))`, never `)]`; a one-line attribute
# opens and closes on the same line). The literal is word-anchored
# (`file_path = "…"` is Rust code, not an attribute argument) and comment
# lines are stripped BEFORE ranging, so doc prose that quotes
# `#[utoipa::path(` can neither open a block nor leak a `path = "…"`
# mention.
#
# Rule R3 (allowlist): the routes intentionally absent from the OpenAPI
# document — the mirror of the allowlist comment in openapi.rs's
# `openapi_paths_match_route_table` test ("the web-UI pages, the static-
# asset routes (/style.css + the page scripts), and /openapi.json
# itself"), every entry enumerated from `build_router` as of 2026-12. An
# allowlisted path that no longer exists in the router FAILS (drift the
# other direction — a rotting allowlist entry is still drift, and silently
# allowing is exactly the failure mode this lint exists to kill).
#
# Rule R4 (the assertion): router-minus-allowlist == documented, BOTH
# directions. R4a: a router path neither documented nor allowlisted is a
# live route invisible to OpenAPI consumers. R4b: a documented path with
# no router route is a schema pointing at a 404. An EMPTY router set also
# fails (extraction broken — e.g. the wrong cwd — must not pass
# vacuously).
#
# Exit status: 0 when the sets agree, 1 on any drift (a self-test failure
# also exits 1).

set -u
LC_ALL=C
export LC_ALL

# strip_comments FILE → the file without comment lines (the first-token
# contract of check-boundaries.sh's is_comment: leading //, /* or *).
# Applied per file BEFORE folding/ranging so comment prose can never
# contribute a literal or open an attribute range.
strip_comments() {
  grep -vE '^[[:space:]]*(//|/\*|\*)' "$1" 2>/dev/null
}

# allow_paths → sorted unique intentional-undocumented set (rule R3):
# pages /, /search.html, /settings.html, /catalog.html, /activity.html;
# assets /style.css, /common.js, /index.js, /search.js, /settings.js,
# /catalog.js, /activity.js; spec /openapi.json.
allow_paths() {
  printf '%s\n' \
    / \
    /activity.html \
    /activity.js \
    /catalog.html \
    /catalog.js \
    /common.js \
    /index.js \
    /openapi.json \
    /search.html \
    /search.js \
    /settings.html \
    /settings.js \
    /style.css |
    sort -u
}

# router_paths ROOT → sorted unique route templates under ROOT/src/serve
# (rule R1; the {comment-line strip + newline fold} is what handles the
# multi-line `.route(` rustfmt form).
router_paths() {
  (cd "$1" && grep -rl '\.route[[:space:]]*(' src/serve --include='*.rs' 2>/dev/null) |
    while IFS= read -r f; do
      strip_comments "$1/$f" | tr '\n' ' ' |
        grep -oE '\.route[[:space:]]*\([[:space:]]*"[^"]*"' |
        sed -E 's/^[^"]*"([^"]*)".*$/\1/'
    done |
    sed -E 's/\{\*/{/g' | sort -u
}

# utoipa_paths ROOT → sorted unique documented templates under
# ROOT/src/serve (rule R2). State machine, not a sed range: a sed
# /start/,/end/ range cannot close on its own start line, so a one-line
# attribute would leave the range open and leak the next `path = "…"`
# outside it (exactly what the self-test decoy below pins).
utoipa_paths() {
  (cd "$1" && grep -rl '#\[utoipa::path' src/serve --include='*.rs' 2>/dev/null) |
    while IFS= read -r f; do
      strip_comments "$1/$f" | {
        inside=0
        while IFS= read -r line || [ -n "$line" ]; do
          case "$line" in *"#[utoipa::path("*) inside=1 ;; esac
          if [ "$inside" -eq 1 ]; then
            printf '%s\n' "$line" |
              grep -oE '(^|[^[:alnum:]_])path[[:space:]]*=[[:space:]]*"[^"]*"'
          fi
          case "$line" in *")]"*) inside=0 ;; esac
        done
      }
    done |
    sed -E 's/^[^"]*"([^"]*)".*$/\1/' | sort -u
}

# --- self-test (pins both extractions: the multi-line .route form, the   --
# --- wildcard normalization, the fold across blank lines, the comment    --
# --- decoys, .route_layer/.nest blindness, the attribute-range and the  --
# --- word-anchor on path =) -----------------------------------------------
selftest_dir=$(mktemp -d)
set_dir=$(mktemp -d)
trap 'rm -rf "$selftest_dir" "$set_dir"' EXIT
mkdir -p "$selftest_dir/src/serve"
{
  # inline route (must match)
  printf '%s\n' 'Router::new()'
  printf '%s\n' '    .route("/health", get(h))'
  # multi-line route, literal on its own line (must match)
  printf '%s\n' '    .route('
  printf '%s\n' '        "/multi",'
  printf '%s\n' '        get(h2),'
  printf '%s\n' '    )'
  # blank line between .route( and the literal (the fold must cross it)
  printf '%s\n' '    .route('
  printf '%s\n' ''
  printf '%s\n' '        "/gap",'
  printf '%s\n' '        get(h3),'
  printf '%s\n' '    )'
  # axum wildcard (must match, normalized to {rest})
  printf '%s\n' '    .route("/wild/{zim}/{*rest}", get(h4))'
  # two calls, one folded multi-line (both must match)
  printf '%s\n' '    .route("/a", get(h5)).route('
  printf '%s\n' '        "/b", get(h6))'
  # comment decoys (must NOT match)
  printf '%s\n' '    // .route("/commented", get(h7))'
  printf '%s\n' '    /// see .route("/docmention") above'
  # chain methods that are not path registrations (must NOT match;
  # build_router uses none of them today — this pins that)
  printf '%s\n' '    .route_layer(mw)'
  printf '%s\n' '    .nest("/nested", sub)'
} > "$selftest_dir/src/serve/r.rs"
{
  # doc-comment quoting the attribute opener: must not open a block, and
  # the bare-Rust `path =` literal below it must not leak
  printf '%s\n' '// the #[utoipa::path( attribute documents a route'
  printf '%s\n' 'let path = "/leak";'
  # multi-line attribute (must match /health; the responses((…)), line
  # must NOT close the range — only the `)]` line does)
  printf '%s\n' '#[utoipa::path('
  printf '%s\n' '    get,'
  printf '%s\n' '    path = "/health",'
  printf '%s\n' '    responses((status = 200, description = "ok")),'
  printf '%s\n' ')]'
  # one-line attribute (start and close on the same line, must match)
  printf '%s\n' '#[utoipa::path(post, path = "/multi", responses((status = 201)))]'
  # plain-Rust noise outside any block (must NOT match — the word-anchor
  # and the range)
  printf '%s\n' 'let file_path = "src/main.rs";'
  printf '%s\n' 'z.file_path = "/noise2";'
  printf '%s\n' 'let path = "/noise3";'
  # path = after a nested tuple inside the block (must match /doconly)
  printf '%s\n' '#[utoipa::path('
  printf '%s\n' '    put,'
  printf '%s\n' '    (nested = (a = 1)),'
  printf '%s\n' '    path = "/doconly",'
  printf '%s\n' ')]'
  # prose in a doc comment (must NOT match)
  printf '%s\n' '/// path = "/prose"'
} > "$selftest_dir/src/serve/h.rs"

got_router=$(router_paths "$selftest_dir")
want_router="/a
/b
/gap
/health
/multi
/wild/{zim}/{rest}"
got_doc=$(utoipa_paths "$selftest_dir")
want_doc="/doconly
/health
/multi"
if [ "$got_router" != "$want_router" ] || [ "$got_doc" != "$want_doc" ]; then
  echo "openapi drift lint: SELF-TEST FAILED — extraction drifted from its pins" >&2
  echo "router want:" >&2
  printf '%s\n' "$want_router" >&2
  echo "router got:" >&2
  printf '%s\n' "$got_router" >&2
  echo "doc want:" >&2
  printf '%s\n' "$want_doc" >&2
  echo "doc got:" >&2
  printf '%s\n' "$got_doc" >&2
  exit 1
fi

# --- real run: derive both sides from the tree ---------------------------
router=$(router_paths .)
# Fail closed: an empty router set means the extraction found nothing
# (wrong cwd / moved tree), and an all-empty comparison would pass
# vacuously — the failure mode this lint exists to close.
if [ -z "$router" ]; then
  echo "openapi drift lint: no .route(\"…\") literals found under ./src/serve/ — extraction is broken (run from the repo root):" >&2
  exit 1
fi
doc=$(utoipa_paths .)
allow=$(allow_paths)

printf '%s\n' "$router" > "$set_dir/router"
printf '%s\n' "$doc" > "$set_dir/doc"
printf '%s\n' "$allow" > "$set_dir/allow"
comm -23 "$set_dir/router" "$set_dir/allow" > "$set_dir/gated"

# --- rule R4a: router path with neither documentation nor allowlist ------
undocumented=$(comm -23 "$set_dir/gated" "$set_dir/doc")
if [ -n "$undocumented" ]; then
  echo "openapi drift lint: R4a — route(s) registered under src/serve/ with no #[utoipa::path] documentation (a non-UI API consumer gets no schema): document the handler and add it to openapi.rs paths(...), or add it to the intentional-undocumented allowlist in scripts/check-openapi-drift.sh if it is a web-UI page/asset route:" >&2
  printf '%s\n' "$undocumented" >&2
  exit 1
fi

# --- rule R4b: documented path with no router route -----------------------
phantom=$(comm -13 "$set_dir/gated" "$set_dir/doc")
if [ -n "$phantom" ]; then
  echo "openapi drift lint: R4b — OpenAPI-documented path(s) with no matching axum route under src/serve/ (a schema pointing at a 404 — the #[utoipa::path] path argument no longer matches build_router):" >&2
  printf '%s\n' "$phantom" >&2
  exit 1
fi

# --- rule R3: allowlisted path no longer in the router --------------------
stale=$(comm -13 "$set_dir/router" "$set_dir/allow")
if [ -n "$stale" ]; then
  echo "openapi drift lint: R3 — allowlisted path(s) no longer present in the router (drift the other direction: remove the rotting entry from the allowlist in scripts/check-openapi-drift.sh — silently allowing a path that no longer exists hides its removal):" >&2
  printf '%s\n' "$stale" >&2
  exit 1
fi

echo "openapi drift lint: OK — self-test passed; $(wc -l < "$set_dir/gated" | tr -d ' ') router-gated route(s) match the $(wc -l < "$set_dir/doc" | tr -d ' ') documented OpenAPI path(s), and all $(wc -l < "$set_dir/allow" | tr -d ' ') allowlisted UI/asset/spec routes are still present in the router"
