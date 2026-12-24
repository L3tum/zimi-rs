# AGENTS.md — notes for agent runs in this repo

## Tooling gotcha: secrets can arrive masked as `***`

**Symptom.** A command that embeds a credential as a `user:password@` token in a
connection string (e.g. `postgres://user:password@host/db`) can reach the child
process with the password replaced by a **literal `***`** (`[42,42,42]`). The
process then fails with a spurious
`password authentication failed` — which is **not** a Postgres, network, or
wrong-password problem. The credential in `pg_hba`/the server is fine; the
*delivered* value was mangled by the command-execution layer before `exec`.

**How to recognize it (do this before chasing the DB).** Verify at the byte
level what the process actually received — have the process print the value, e.g.:

```
python3 -c 'import os; print(repr(os.environ.get("DATABASE_URL")))'
# or, for a password held separately: print(list(pw.encode()))
```

If you see `***` / `[42,42,42]` where the real password should be, the tooling
masked it — stop diagnosing the server and use the workaround below.

**Reliable workaround.** Do not depend on the password surviving verbatim in the
command text:
- Construct the DSN **in-process** from components (scheme, host, user, port, db
  + a password read from a file/secret the process opens directly), so the
  `user:password@` pattern is never a literal in the tool command; **or**
- Read the credential from a file (e.g. `~/.pgpass` for `psql`, or a local secret
  file the driver opens) rather than passing it inline.

Setting `os.environ["DATABASE_URL"] = "postgres://user:pass@host/db"` from inside
a `python3 -c` driver *has* worked in this repo; prefer the file/secret form for
anything sensitive, and always confirm via the byte-level diagnostic when auth
fails.

**Context.** Observed while configuring the local Postgres (see the `zimservice`
role below) for the `cargo test` DB gate.

## Test gotcha: `start_paused` + a spawned background task only works on a local DB

**Symptom.** A `#[tokio::test(start_paused = true)]` (mock time) test that
*spawns* a background task — e.g. the auto-embed loop, which does
`tokio::time::sleep(tick)` between passes — **times out / never ticks on a
*remote* (slow-RTT) database**, while it passes on a *local* (loopback) one. The
test looks flaky and environment-dependent.

**Root cause.** tokio's paused-clock *auto-advance* does **not** reliably wake a
**spawned** task's timer. The virtual clock can jump far past the spawned task's
`sleep` deadline, yet the spawned task is never woken — so the loop never ticks.
On a *local* DB this is **masked**: fast loopback I/O keeps the worker busy enough
that the spawned task happens to get scheduled. On a *remote* DB the slow real I/O
lets the test's wait budget expire before the spawned loop ever ticks. (A
*main-task* `sleep`/`timeout` is fine — auto-advance handles those correctly; only
*spawned* timers are affected.)

**How to recognize it.** A scratch repro: spawn a task that does
`tokio::time::sleep(60s)` then prints, and drive the clock in the main task. The
clock (read via `tokio::time::Instant::now()`) advances far past 60 s, but the
spawned task never prints. That is the signature: the clock moved, the spawned
timer didn't fire.

**Reliable workaround.** Run such tests on a **real clock** (`#[tokio::test]`,
not paused) and make the cadence a *parameter*: the production loop takes
`tick: Duration` (production passes `60s`; tests pass `~50ms`). With a real clock
the loop's `sleep`, its I/O, and the test's poll waits are all wall-clock, so there
is no paused-clock/auto-advance interaction — green on a local *or* remote DB. A
`tokio::time::resume()`/`pause()` guard around *just* the connect is **not**
enough: the loop's own I/O is still under the paused clock.

**Related latent bug (pgvector dimension).** pgvector stores a `vector(N)`
column's dimension **directly** as `atttypmod` — there is **no** `− 4` (VARHDRSZ)
offset. Reading it as `atttypmod − 4` yields a wrong dimension (e.g. `1520`
instead of `1524`), and inserts fail with `expected 1524 dimensions, not 1520`.
Read `atttypmod` as-is.

**Context.** Discovered while making the `auto_embed_loop` lifecycle tests pass
against a remote dev DB. The two other `start_paused` tests in the crate
(`search/mod.rs`) are pure timeout-mechanism tests with no spawned task and no
real DB, so they are unaffected.

## Flake note: `auto_embed_loop_re_evaluates_enabled_setting` has no structural race

**Symptom.** The test failed once against the remote dev DB under suite load
(2026-11); it passes 3/3 in isolation and the change under test touched
nothing in `src/embed/`.

**Investigation conclusion (2026-11 deferred work).** There is no structural
race to fix:
- `embedding_enabled()` is an in-memory typed read. The loop's
  `SettingsCache` (built by `loop_settings` via `new_with_map`) is flipped
  synchronously by the test's own awaited `settings.update()`; parallel
  tests' writes to the shared dev DB's `settings` table never reach this
  process's in-memory cache (no reload-from-DB path, no invalidation
  listener in test state).
- The claim SQL (`CLAIM_EMBED_BATCH_SQL`) is keyed to the test's own
  freshly-inserted `zims` row id, so other tests' articles are unreachable.
- The test already runs on a real clock with a parameterized 50 ms tick
  (the `start_paused` workaround above), so no paused-clock interaction.

The residual failure class is pure load-induced budget exhaustion: the
real-clock `wait_until` budget is 60 s by default, and a saturated box
(parallel DB jobs + cold compiles, or a remote DB under suite load) can
consume it while the loop merely waits on slow round trips.

**Mitigations already in place.** CI sets
`ZIMSERVICE_LOOP_TEST_BUDGET_SECS: "300"` on all three DB-backed jobs
(`.github/workflows/ci.yml`); `wait_until`'s timeout panic now carries
`timeout_diag` (loop panicked vs. budget exhausted vs. exited normally), so
any future timeout self-reports its cause. For local strict runs against a
remote dev DB, set the same env var (`ZIMSERVICE_LOOP_TEST_BUDGET_SECS=300`)
before `cargo test`.

**How to recognize it.** A red gate whose panic text ends in
"(loop task still running — budget exhausted under load)" is this class;
a rerun clears it. A panic text ending in "(loop task PANICKED: ...)" is a
real defect — chase it.

**Do NOT** change production loop semantics or the test's assertion
structure to fix this class: the 2026-11 review verified the race-free paths
above, and further test-only hardening would paper over a failure mode that
does not exist in the code.

## Gate: `cmd_serve`'s SIGTERM branch is wired by a CI step, not by a test

`cmd_serve`'s graceful-shutdown `tokio::select!` (src/main.rs) includes
`_ = terminated() => {}` — the branch that makes `docker stop` /
`kill -TERM` run the graceful-shutdown path and release
`.zimservice.lock` cleanly (guard drop unlinks it). The only in-suite
coverage is the unit test `terminated_resolves_on_sigterm` (src/main.rs),
which proves the signal future resolves on SIGTERM but **not** that the
`select!` actually contains the branch — a refactor that dropped it would
keep every test green while `docker stop` regressed to default-kill (stale
lockfile left behind; the next start either refuses with the "another
instance holds the lock" message or self-heals via the stale-lock logic).

**This is now gated in CI** (2026-01 review, Architecture M2): the `test` job's
last step starts `target/debug/zimservice serve` against the job's Postgres,
waits for `/health`, asserts `<zim_dir>/.zimservice.lock` exists, sends
SIGTERM, and requires (a) exit status 0 via `wait`, (b) the "SIGTERM received"
log line, (c) the lock file gone, and (d) a second `serve` starting on the same
DSN + `ZIM_DIR`. It is a shell step, not a Rust test, because wiring the real
binary needs a built binary plus a real database; that also means it is
invisible to `cargo test` and to `make test*` — if you restructure shutdown,
change the step, not just the unit test.

**Failure signature if it regresses.** The CI step fails on (b)/(c)/(d); in the
field, `docker stop` / SIGTERM leaves `.zimservice.lock` behind and the next
start's startup logs show the lock contention.

**Registration barrier in the unit test (scheduling margin closed).**
`terminated_resolves_on_sigterm` no longer sleeps 200 ms after spawning
its waiter task, betting the spawned task registered the PROCESS-WIDE
SIGTERM handler first. The test task now registers its own SIGTERM
receiver synchronously (a `_barrier` binding kept alive to the end of the
test) before sending the signal — the first registration installs the
OS-level handler synchronously inside `tokio::signal::unix::signal` (via
`signal_hook_registry::register` → `sigaction`), so by the time the
`libc::kill` line runs there is no scheduling margin and a SIGTERM can
never take the default action. The old mid-suite-abort failure class
(signal landing before registration → Rust default action terminates the
whole test binary → `cargo test` aborts mid-suite with no test-failure
line, the suite output just ending) is closed. The barrier receiver also
receives the signal event (tokio delivers to every receiver of a kind) —
harmless in the test. Note also that installing the handler is global to
the test process for its whole lifetime.

## Running the DB-gated tests

Most DB tests skip silently unless a database is reachable and required:

```
DATABASE_URL=postgres://zimservice:zimservice@<host>:5432/zimservice \
ZIMSERVICE_REQUIRE_DB=1 cargo test
```

**Where the URL lives.** The repo deliberately ships no real host — the
`<host>` above is a placeholder. On the dev machine the concrete URL is in
`dev-database.sh` (gitignored, never commit); source it with
`set -a; source dev-database.sh; set +a` before `cargo test`. That target is
`192.168.0.38:5432/zimservice` (LAN).

**The dev DB is test-only — disposable.** The suites wipe, rewrite, and
re-encrypt its rows freely (the SEC-L5 at-rest-encryption tests sweep and
restore the three secret `settings` keys; the temp-DB test modules create and
drop databases). Treat it as scratch: never point a real deployment at it, and
never expect data written there (real tokens, qBittorrent passwords, …) to
survive a test run.

`zimservice` must be a **superuser**: the migrations run
`CREATE EXTENSION vector`, and pgvector's `vector` extension is `trusted = false`
on the local server, so only a superuser can create it. In a reset/provision
script that recreates the role, use `ALTER ROLE zimservice SUPERUSER;` (or
`CREATE ROLE zimservice LOGIN SUPERUSER PASSWORD 'zimservice';`).

## Runner: job containers ride the runner's per-job network (not the host network)

The runner config's `container.network` is empty ("" — the runner's
documented default). Then for every job the runner creates a **fresh private
docker network** and puts the job container **and** any `services:`
containers on it together: service hostnames resolve, `ports:` mappings are
unneeded, and the whole network is torn down with the job.

History (why this matters): with `container.network: bridge` (the static
shared bridge) services couldn't join the job's network at all, and host-
published ports were unreachable from inside the job (`127.0.0.1` there is
the container's own loopback) — that configuration "didn't work at all".
With `container.network: host` everything became reachable (the job
container *is* the host's network namespace), but every job in every repo
then shared the host's ports: the old one-fixed-port-per-job postgres scheme
(5432-5438) collided as jobs were added, and the two 8899 e2e apps (ci.yml
`docker` job vs release.yml) could collide across workflows.

Cross-step env files: while job containers rode the **host** network,
`$GITHUB_ENV` writes did NOT propagate between steps (2026-11, observed with
the old cross-step ci-postgres actions — `ZIM_PG*` came out empty in consumer
steps). With the per-job network (""), BOTH `$GITHUB_ENV` and `$FORGEJO_ENV`
propagate (verified by the 2026-11 probe workflow). The CI postgres design
below does not rely on either.

## CI convention: DB jobs declare postgres as a runner `services:` entry — never a host port

**Convention (2026-11, runner-native):** every DB-backed CI job declares
postgres as a `services:` entry — image `pgvector/pgvector:pg16`, env
`POSTGRES_USER`/`POSTGRES_PASSWORD`/`POSTGRES_DB` = `zimservice`, and **no
`ports:`** (the service sits on the job's own private per-job network, see
above). The job reaches it by the name `postgres`
(`postgres://zimservice:zimservice@postgres:5432/zimservice`) and waits for
readiness with a `/dev/tcp/postgres/5432` poll (30×1s). The runner owns
bring-up, the network, and teardown.

The e2e app containers (ci.yml `docker`, release.yml `test`) are `docker
run` onto the **job's own per-job network** — discovered by matching the
job's own IP against `docker network inspect` (`{{.IPv4Address}}` is
CIDR-suffixed, e.g. `172.20.0.3/16`) — so they reach `postgres` by name;
the job reaches the app by **container name** (user-defined-network DNS).
The app's `0.0.0.0:8899` bind then lives on the per-job bridge only: no
host port for the app either, so the two 8899 apps can no longer collide.
web-browser-smoke's app is a bare process in the job container on
`127.0.0.1:8877` (the container's own loopback): zero collision surface.

The `zimservice` role is a **superuser** in that image (the entrypoint makes
`POSTGRES_USER` one) — required, because the migrations' `CREATE EXTENSION
vector` needs a superuser (pgvector's `vector` extension is `trusted =
false`). When adding a new DB-backed job, declare the service exactly this
way — do NOT revive a host-port/`ports:` scheme or a manual `docker
network`/`docker run` postgres circus. Full rationale: the runner note at
the top of `.github/workflows/ci.yml`.

## Gotcha: trailing whitespace is load-bearing — never bulk-strip it

Several multi-line Rust string literals use the `\` line-continuation form
with a **trailing space before the backslash** (e.g. `startup.rs`,
`src/torrent/poller/*.rs`): `"...text \"` — that space is part of the
continuation's emitted text. A bulk "strip trailing whitespace" pass (editor
setting, `sed -i 's/ $//'`, formatter) will **silently corrupt** SQL and log
strings by deleting spaces inside the literal. `cargo fmt` does not touch it
and eslint does not flag the web side — this is intentional, not sloppiness.
If a diff removes a space before a `\` continuation, restore it. The repo's
`.editorconfig` sets `trim_trailing_whitespace = false` as the preventive
guard; editors that ignore `.editorconfig` need trimming turned off by hand.

## Convention: recording an audit event (and where SQL is allowed to live)

The event trail is `audit_log` (migration 020), written through
`crate::audit` and read through `crate::db::audit_log`:

- **Record, do not insert.** Background/task code calls `audit::record(state,
  ev)` (fire-and-forget on the background pool), `audit::record_now(&pool, ev)`
  (await it, e.g. in a test), or `audit::record_on(pool, ev)`. Handler code
  calls `audit::request(state, &meta, …)`, which fills actor/addr from the
  `AuditMeta` extractor. **Never write an `INSERT INTO audit_log` elsewhere**:
  there is exactly one `insert()` and the retention prune lives inside it. A
  second write path silently un-bounds the table (the three copies that existed
  before the 2026-12 review were only pruned by one of the three, and had
  already drifted from each other).
- Actor labels come from `AuditActorLabel` (middleware-decided); `detail` is
  structured JSON and must never contain secret material. Text goes through
  `audit::sanitize` / `util::sanitize` (control chars stripped, 512-char clamp)
  — the write path does this for `target`, and the *read* path re-sanitizes
  filter values, because both end up in a UI cell and a mirrored log line.
- A failed audit write is logged and dropped, never propagated: the trail must
  not be able to fail a request. Retention-failure detail is deliberately kept
  in-process (see `src/audit.rs`: Postgres logs the failed statement's text
  with its bound parameters into the journald whose disk the prune protects).
- **Where SQL actually lives (gate vs. convention).** Do not record "SQL
  confined to `src/db/`, gated" — that is false. What the scripts enforce:
  `scripts/check-boundaries.sh` rejects a SQL string literal under
  `src/serve/` and `src/mcp/` (P2) and an unmarked `db::raw::*` / `raw::*`
  call site in serve-layer files outside `src/serve/handlers/` (P4);
  `scripts/check-raw-sql.sh` requires a `// RAW-OK: <reason>` marker on
  every direct `sqlx::query*` call site outside `src/db/` (rule 1) and
  rejects unmarked `db::raw::*` sites in `src/serve/handlers/` (rule 2).
  Background layers (`src/torrent`, `src/zim`, `src/search`, `src/embed`,
  `src/startup`) call `db::raw::*` by design — that is the intended path.
  "Application SQL lives in `src/db/`" is the convention, stated in
  ARCHITECTURE.md ("Persistence layer" → Raw-SQL policy), not a gate. For
  new endpoints it is binding anyway: take the data through a named
  `src/db/<domain>.rs` helper — `handlers/audit.rs` + `db/audit_log.rs`
  and `db_stats.rs` + `db/stats.rs` are the pairs to copy.

## Convention: a stored credential may only travel to the destination it is stored for

The Settings connection probes (`src/serve/handlers/connections.rs`) exist to
test *unsaved edits*, so a body field overrides a stored setting. That is right
for a destination and dangerous for a secret: if the override also drags the
stored credential along, the endpoint becomes a primitive for sending the
qBittorrent login / embedding `Bearer` key to any host the caller names —
defeating the reason secret settings are redacted in every response
(`settings/defs.rs`: a secret never leaves over HTTP, **even to admins**), and
in open mode the caller is any local process.

So, for every probe (`embedding_models`, `embedding_test`, `torrent_test`):

- **A destination override that is not the stored origin never gets a stored
  credential** (`same_destination` compares URL *origins*, so a trailing slash
  or a different path is not a new destination — the credential already
  travels there on normal traffic). A body-supplied credential goes wherever
  the caller asks; the caller demonstrably has it.
- **The probe is refused with an explanatory `ok:false`** rather than sent
  unauthenticated: an upstream 401 tells the operator nothing.
- **The stored half of a probe's inputs comes from the same resolver the
  runtime uses** — `torrent::effective_qbit_inputs(&state.qbit_env,
  &QbitTable::from_settings(...))` for qBittorrent, never the table alone.
  Reading the table directly was the 2026-01 review's H1: an env-supplied
  deployment (empty rows + `QBITTORRENT_*`) tested "broken" while working.
  Anything that must agree with "what the poller will actually do" has to call
  the resolver, and adding a second precedence ladder anywhere else re-opens
  the drift.
- **Every probe writes one `audit_log` row** (`audit_probe`), sent, refused,
  passed or failed, with the destination reduced to its origin by
  `probe_target` (no path, query, or userinfo) and a `credential` field of
  `body`/`stored`/`withheld`/`none` — the value never appears.

**Failure signature if it regresses:** a Settings "Test" click against a
third-party host produces an outbound request carrying a stored secret; the
audit row's `credential` is the field to check first.

## Gates: what must be green before pushing

The CI gate is the contract; the local mirror is `make test-strict-ci`
(strict DB: `ZIMSERVICE_REQUIRE_DB=1` — a missing Postgres is a hard failure,
never a vacuous pass) plus the non-DB jobs. **Pre-push policy:
`make all` (fmt + clippy + `make test`) AND `make test-strict-ci`** — a
`cargo test` run without a reachable DB passes vacuously by design (loud
WARNING banner, DB-gated tests skip), so the strict mirror is the gate that
means something. Web-side: `web/lint` (eslint, `ZIMSERVICE_WEB_CHECK_STRICT=1`)
and the rustdoc gate (`RUSTDOCFLAGS="-D warnings" cargo doc`) are red on
intra-doc link breakage and >100-col `max-len` lines in `web/*.js` — both
have burned a green-local/red-CI merge before; run them, don't skip them.

**Performance gate policy:** CI has no timing ratchet (the `trgm_plan`
EXPLAIN gate pins plan SHAPE only, and plan-shape gates demonstrably don't
catch everything — see the retracted 2026-09 perf F1). The weekly non-blocking
`bench` job (`cargo bench` on the 10k fixture) is the trend detector: a
sustained regression in its output is a signal to investigate, not an
automatic block. If a hot path changes, run `cargo bench` locally and compare
before pushing.

## Accepted trade-offs (review decisions)

**Multi-instance opt-outs RETIRED — no opt-out: ACCEPTED** (operator
decision, executed 2026-01). `ZIMSERVICE_ALLOW_MULTI_INSTANCE` /
`ZIMSERVICE_ALLOW_MULTI_DB` are removed; the single-instance guards (per-DB
advisory lock, per-`zim_dir` PID lock, mutating-CLI refusal) are
unconditional. The `LISTEN`/`NOTIFY` convergence machinery
(`src/db/notify.rs`) is RETAINED — it is the serve process's cache-
invalidation path for CLI-writer and out-of-band (`NOTIFY`-fired or
reconnect-resynced) changes, not an opt-out feature; do not delete it as
"opt-out fallout". Revisit trigger: ever supporting >1 concurrent `serve`
process.

**Plaintext HTTP without server-side TLS: ACCEPTED** (operator decision,
2026-09-24). The server speaks plain HTTP; TLS terminates at a reverse proxy
(README "TLS termination"). The startup warning for password mode on a
non-loopback bind remains the mitigation; the single shared admin credential
is the only secret for all mutating endpoints. Revisit trigger: exposure
beyond the LAN or multi-tenant operation. No code change (no
`ZIMSERVICE_ALLOW_PLAINTEXT` gate or similar).

**Dev Postgres credentials `zimservice`/`zimservice` at `192.168.0.38`
(LAN): ACCEPTED** (operator decision, 2026-09-24). `dev-database.sh` is
gitignored; the DB is test-only/disposable per the "Running the DB-gated
tests" section above. Never point a real deployment at it.

**Open accept-or-tighten decisions** (no code change yet; each needs an
owner decision):
- Over-broad trusted-proxy CIDRs are warn-only — recommend making a prefix
  of >=/8 (v4) or >=/56 (v6) fatal, like the all-zero CIDR already is.
- At-rest secret encryption stays opt-in via `SECURITY_KEY` (keep the
  startup warning prominent).

**Operator reads (`/audit`, `/db-stats`) stay open in open mode: ACCEPTED**
(operator decision, 2026-12-30). The gate is
`AuthContext::require_operator_read`: admin credential in `password` mode, no
check in `open` mode. Rationale: open mode has no credential to present and
already lets the same anonymous caller `PUT /settings`, `POST /index` and
`POST /downloads`, so a 401 on the trail discloses nothing the caller cannot
act on — while gating it would break the standalone `/activity.html` viewer
and the Library's DB panel. Revisit trigger: open mode becoming reachable off
loopback (startup refuses it today) or per-user accounts. Do not "fix" this by
gating open mode; the behavior is pinned by `operator_reads_are_open_in_open_mode`.

**Rate-limiter ownership pointer.** The service-wide single token bucket is
a documented non-goal (docs/ARCHITECTURE.md "Per-client rate limiting";
README "Threat model"). Trigger = the instance becomes multi-tenant /
network-facing; agreed fix when triggered = per-client buckets (IP via the
existing trusted-proxy CIDRs, or token-derived). Owner = repo owner.
