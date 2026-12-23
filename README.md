# zimservice

Cross-ZIM search and serve platform written in Rust.

## Features

- **Hybrid search** — Postgres FTS + pg_trgm fuzzy matching + optional pgvector semantic search
- **Multi-ZIM** — Search across all installed ZIM archives simultaneously
- **Q-ID linking** — Wikidata cross-language article resolution
- **qBittorrent integration** — Download ZIMs via torrent with hardlink-based file sharing
- **MCP server** — AI agent integration via Model Context Protocol (stdio)
- **Web UI** — Library view (category + text filters), catalog browser, search page, settings management
- **OpenAI-compatible embeddings** — Semantic search via any /v1/embeddings endpoint

## Quick Start

### With Docker

```bash
AUTH_PASSWORD='<a real admin password>' docker compose up -d
```

> Compose runs in **password mode** and refuses to start with an empty or
> placeholder `AUTH_PASSWORD` (shell-level `:?` fails fast before the container
> starts). The HTTP port is published on loopback only (`127.0.0.1:8899`).

> **Note:** this service **requires the [pgvector](https://github.com/pgvector/pgvector) Postgres extension** — the initial migration (`CREATE EXTENSION vector`) runs unconditionally, so a stock `postgres` image fails at migration on first boot. The compose file uses the `pgvector/pgvector:pg16` image to provide it.

> A `.dockerignore` keeps the build context lean (excludes `target/`, `.git/`, `docs/`, etc.) so the image build doesn't ship build artifacts or VCS state.
>
> **Production:** the dev compose exposes Postgres at `127.0.0.1:5432` with fixed dev credentials (`zimservice`/`zimservice`) for convenience only. For production, set `POSTGRES_PASSWORD` via `.env`, restrict the port mapping accordingly, and update the `DATABASE_URL` used by `make test-integration` (Makefile) and `tests/integration/common.rs` (`DEFAULT_URL`) — both currently hardcode the dev credentials.

### Manual

1. Start Postgres with pgvector:
```bash
docker run -d --name zimservice-pg \
  -e POSTGRES_USER=zimservice \
  -e POSTGRES_PASSWORD=zimservice \
  -e POSTGRES_DB=zimservice \
  -p 5432:5432 \
  pgvector/pgvector:pg16
```

2. Build and run:
```bash
cargo build --release
ZIM_DIR=./zims DATABASE_URL=postgres://zimservice:zimservice@localhost:5432/zimservice \
  ./target/release/zimservice serve
```

3. Open http://localhost:8899

## CLI

```
zimservice serve          # Start HTTP server
zimservice list           # List ZIM archives (read-only; --sync to reconcile DB with disk)
zimservice status         # Show server status
zimservice index --all    # Index all ZIMs
zimservice index -z name  # Index specific ZIM
zimservice mcp            # Run MCP server on stdio
zimservice embed -z name  # Generate embeddings
```

Note: every subcommand that opens the database — including the read-only
ones (`list`, `status`, `mcp`) — applies pending schema migrations first.
"Read-only" means no *ZIM data* is mutated; schema DDL still runs (it is
idempotent and advisory-locked), so a fresh database migrates on the first
`zimservice status`.

## API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check (returns `200` when the DB is reachable, `503` when the DB is down; the body always reports the real `db_connected`/`qbit_connected` probes) |
| `/diagnostic` | GET | Operator diagnostics (admin token required): pool saturation + checkout waits, vector-index state, LISTEN/NOTIFY invalidation-listener state (`connected`/`reconnecting` + counters), per-ZIM content integrity, settings type mismatches |
| `/db-stats` | GET | Operator database view: `pg_database_size`, per-table row estimates + on-disk size + index count, per-index size + validity, `articles` embedded-row count — taken from the vector-index probe's snapshot when it has one (no extra `count(*)` is run; that snapshot count is exact on the loop's probe ticks and a `pg_stat` estimate on its catalog-only skip ticks), falling back to the exact count only when the probe cannot supply one; ZIM status counts; vector-index state. Admin token in password mode; open in open mode (see [Access control](#access-control)) |
| `/audit` | GET | The event trail (Activity page): `{ events, max_id, total }`. `category` / `status` / `q` filters (ANDed), `limit` (default 50, max 500) + `offset` page newest-first with a `total` for pager bounds; `min_id` switches to **follow** mode — ids above the cursor, oldest-first, no `total` (a delta read skips the `COUNT(*)`). Admin token in password mode; open in open mode |
| `/list` | GET | List ZIM archives |
| `/search?q=...` | GET | Hybrid search (`total` is the returned page length, not a corpus-wide match count) |
| `/suggest?q=...` | GET | Title autocomplete |
| `/read?zim=...&path=...` | GET | Read article as text (truncated at `max_length` chars, default 8000 — a convenience, not a ceiling: larger values are honored up to the 256 KB raw-read bound) |
| `/w/{zim}/{path}` | GET | Raw content (HTML) |
| `/chunks?zim=...&path=...` | GET | RAG text chunks |
| `/interlanguage?zim=...&path=...` | GET | Cross-language links |
| `/snippet?zim=...&path=...` | GET | Indexed snippet + preview |
| `/random?zim=...` | GET | Random article |
| `/settings` | GET/PUT | Settings CRUD |
| `/settings/zim/{name}` | GET/PUT | Per-ZIM settings |
| `/catalog` | GET | OPDS catalog entries (`torrent.opds_url` feed; per-entry downloaded flag from the local library, feed TTL-cached in-process) |
| `/catalog/match` | POST | Apply the feed's metadata (title/description/language/publisher/author/date) to unindexed local ZIM rows — exact stem match on `pending`/`error` rows only; indexed rows are never touched |
| `/index` | POST | Start indexing in-process (works while `serve` holds the instance lock, unlike the CLI `index` command): no body / `names: null` = all ZIMs, `{"names": [...]}` = targeted (max 50). Idempotent (skip-if-unchanged + per-ZIM advisory locks); runs in the background, progress via `GET /list`. `started: true` = a run was newly spawned; `started: false` (still 200) = accepted no-op — every requested target was already in flight (a running bulk covers all names) |
| `/downloads` | GET/POST | Download management |
| `/downloads/{id}` | DELETE | Cancel a download |
| `/collections` | GET/POST | List / create ZIM collections |
| `/collections/{id}` | PUT/DELETE | Update / delete a collection |
| `/openapi.json` | GET | Generated OpenAPI 3.1 spec (utoipa) |

The API is rate-limited (token bucket, service-wide). The bucket is **shared by all clients by design** (single-operator model — see Threat model); one heavy client can 429 every other client. Defaults: `access.rate_limit_rps = 100`,
`access.rate_limit_burst = 200`. Exceeding the limit returns `429 Too Many Requests` with a
`Retry-After` header. `/health` is exempt. The OpenAPI spec is generated by
[utoipa](https://docs.rs/utoipa) from `#[utoipa::path]` attributes on the handlers.

## Configuration

Startup/process settings come from environment variables and compiled-in
defaults (there is no config file).

Runtime settings (search weights, embedding endpoint/model, torrent behavior,
rate limits, access mode) live in the `settings` table and are
managed via the web UI at `/settings.html` — they change without a restart.
A few rows are `config_only` (CORS origins, bind host/port, log level, …):
they are seeded from env vars at startup and read only at startup, so the
UI renders them locked (see [CORS](#cors)).

### Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `ZIM_DIR` | `/zims` | Directory containing `.zim` files |
| `DATABASE_URL` | `postgres://localhost:5432/zimservice` | Postgres connection string (see note below) |
| `DB_POOL_SIZE` | `20` | Postgres connection pool size |
| `HOST` | `127.0.0.1` | HTTP bind address (use `0.0.0.0` only behind a reverse proxy or with `access.mode=password`) |
| `PORT` | `8899` | HTTP listen port |
| `LOG_LEVEL` | `info` | `tracing` level (or `RUST_LOG`) |
| `AUTH_PASSWORD` | (none) | Sets the admin password; locks `access.admin_password` |
| `READ_ONLY_TOKEN` | (none) | Optional **read-only** API token; locks `access.read_only_token`. When set, it authenticates a restricted caller that can hit only the RAG-read allowlist (`/search`, `/suggest`, `/read`, `/snippet`, `/random`, `/chunks`, `/interlanguage`, `/w/…`, `/list`, `/health`, `/openapi.json`) — settings, diagnostics, collections, downloads, the web UI, and every mutating verb are 403 for it. See [Read-only API token](#read-only-api-token) |
| `ACCESS_MODE` | (none) | Sets `access.mode` (`open` or `password`) |
| `REQUIRE_AUTH_FOR_READS` | (none) | Sets `access.require_auth_for_reads`. Without it, the startup default is bind-based: `true` on a non-loopback `HOST` (reads gated), `false` on loopback (reads open) |
| `QBITTORRENT_URL` | (disabled) | qBittorrent WebUI URL; its presence enables torrent support. The poller additionally requires the `torrent.enabled` setting, which defaults to `false` (opt-in) — set it `true` to actually acquire. When set it wins over the `torrent.url` row and locks it (see [Credential precedence](#credential-precedence)) |
| `QBITTORRENT_USER` | (none) | qBittorrent username (optional; some installs run without auth). Wins over `torrent.username` while set |
| `QBITTORRENT_PASS` | (none) | qBittorrent password (optional; some installs run without auth) |
| `EMBEDDING_ENDPOINT` | (none) | OpenAI-compatible `/v1` URL; seeds `embedding.endpoint` |
| `EMBEDDING_API_KEY` | (none) | Seeds `embedding.api_key` |
| `EMBEDDING_MODEL` | (none) | Seeds `embedding.model` |
| `EMBEDDING_DIM` | (none) | Seeds `embedding.dimension` |
| `SECURITY_KEY` | (none) | Enables **at-rest encryption** of the secret-bearing settings (`torrent.password`, `embedding.api_key`, `access.read_only_token`) in the `settings` table. Does not seed a setting. See [At-rest encryption](#at-rest-encryption-security_key) |

`AUTH_PASSWORD`, `READ_ONLY_TOKEN`, `ACCESS_MODE`, `REQUIRE_AUTH_FOR_READS`, and the `EMBEDDING_*` vars seed the
corresponding settings at startup (the env value wins) and lock them in the UI.

#### Credential precedence

Every runtime credential follows **one** rule, and the part that is easy to
get wrong is that it is only visible on a database that already has rows:

> **An env var that is set wins**: it seeds its settings row at startup, locks
> that row in the UI (and against `PUT /settings`), and wins again on every
> restart. **An env var that is unset (or blank) leaves the row alone**, and
> the value an operator saved in the UI is what runs.

| Credential | Env var | Settings row | Resolution |
|---|---|---|---|
| qBittorrent URL | `QBITTORRENT_URL` | `torrent.url` | [`effective_qbit_inputs`](src/torrent/mod.rs) — env if non-blank, else the row; no URL from either ⇒ torrent support off |
| qBittorrent login | `QBITTORRENT_USER` / `QBITTORRENT_PASS` | `torrent.username` / `torrent.password` | same resolver: env if non-empty, else the row. A password containing leading/trailing spaces is that password — credentials are matched on emptiness, never trimmed |
| Embedding endpoint / model / key / dimension | `EMBEDDING_ENDPOINT` / `EMBEDDING_MODEL` / `EMBEDDING_API_KEY` / `EMBEDDING_DIM` | `embedding.*` | seed + lock at startup, so env wins while set (`EmbedConfig::from_settings` then reads the effective row) |
| Admin password / read-only token | `AUTH_PASSWORD` / `READ_ONLY_TOKEN` | `access.admin_password` / `access.read_only_token` | seed + lock; the read-only token is API-immutable (env only) |

Before the 2026-01 review the qBittorrent **credentials** ignored the settings
rows entirely in the runtime (env only) while the Settings "Test" button read
only the rows — so UI-saved credentials passed the test and then failed to
authenticate forever, and env-saved ones made the test report a working
deployment as broken. Both sides now resolve through `effective_qbit_inputs`,
so a passing probe means the poller works.

`DATABASE_URL` accepts `postgres+tls://` / `postgresql+tls://` and the `sslmode`
parameter for readability; the `+tls` scheme is rewritten to the plain form the
driver accepts before use, and TLS is applied per `sslmode` (`require` /
`verify-ca` / `verify-full` enable TLS, `disable` / `off` do not).

### Web routes

| Route | Description |
|-------|-------------|
| `/` | Library view (installed ZIMs; filter row: text / category / language / index status) |
| `/search.html` | Search UI |
| `/catalog.html` | Catalog browser — the OPDS feed from `torrent.opds_url` as compact rows, each marked Downloaded / Available (from the local library) with a one-click Download button (`POST /downloads`); chunked rendering ("show more") for large feeds |
| `/settings.html` | Settings management UI |
| `/activity.html` | Activity viewer: the `/audit` trail as a filterable list (category / status / text), auto-follow for new events via `min_id`, expandable per-row `detail` JSON. Standalone page (no sidebar), also linked from the Library's collapsible "Recent activity" strip |

The Library cards show a `display_title` (metadata title once indexed, a
prettified filename before) over the raw ZIM name, with a category badge
auto-derived from the ZIM name (first `_`-segment; the optional per-ZIM
`category` field overrides it as a manual label). Per-ZIM settings live on the
Library cards themselves — the Settings page has no Per-ZIM section. Not-yet-
indexed (`pending`) cards show a plain "not indexed" label with no progress
bar (the bar implies work in progress; only `indexing` cards carry it), and
each `pending`/`error` card has an **Index** button (`POST /index` with that
ZIM's name). When the corpus has zero indexed articles (`GET /health` →
`articles_count = 0`) and the library is not empty, a banner above the grid
offers **Index pending ZIMs** (bulk `POST /index`, in-process — no restart
needed) and **Match catalog** (`POST /catalog/match`, to enrich the
unindexed rows from the feed before indexing). While any ZIM is `indexing`,
the page polls `/list` every 5 s so the progress bars move. The
Catalog page needs `torrent.opds_url` set (Settings → Torrents); without it the
page shows a not-configured panel instead of entries.

### CORS

CORS is controlled by the `general.cors_origins` setting (a comma-separated origin
allowlist, e.g. `https://a.example,https://b.example`), applied at startup. It is
`config_only` — set it via the `CORS_ORIGINS` env var at startup (it seeds the
setting and locks it in the UI) or via the `settings` table (direct SQL). With an
empty list no `Access-Control-Allow-Origin` header is emitted at all (browsers enforce
same-origin; `curl`, the embedded UI, and MCP are unaffected). When set, only the
listed origins, the methods `GET/POST/PUT/DELETE/OPTIONS`, and the headers
`Authorization`, `Content-Type`, `Range` are allowed.

## Security

### Security model

zimservice follows a **public-read on loopback / private-write** trust model. On a
**loopback** bind (the default), all GET reads (including raw ZIM content via `/read`
and `/w`) are publicly accessible by design — this keeps the web UI and any read-only
client working without authentication. On a **non-loopback** bind in password mode,
reads are **gated by default** (M-1 hardening): `access.require_auth_for_reads`
defaults to `true` there, since an open network-facing read would expose full
article content plus unauthenticated expensive work (a DoS vector). Writes and
mutations are what the access mode controls; set `REQUIRE_AUTH_FOR_READS=false`
to restore open reads on a network bind (a deliberate choice, e.g. a read-only
public mirror behind your reverse proxy).

The server binds to **`127.0.0.1` (loopback) by default**. This is a deliberate
security choice: with no authentication in open mode, only local processes can reach
the API.

### Access control

- **`access.mode = "open"`** (default): all requests are open by design — anyone who
  can reach the server can read content and mutate settings. The server **refuses to
  start** if open mode is combined with a non-loopback bind (e.g. `0.0.0.0`), since
  that would expose the entire API to any network peer without authentication.
  Public `GET /settings` stays open in both modes (read-only view; secrets are
  redacted), but **mutating security-sensitive keys** (auth settings, SSRF policy,
  qBittorrent/embedding endpoints and credentials) is **forbidden with 403 while
  unauthenticated** — those require password mode.
- **Operator reads** (`/audit`, `/db-stats`) are gated by a different rule
  than content reads, because they disclose how the deployment is put together
  (event text, table and index names, sizes): **password mode requires the
  admin credential; open mode is open.** Open mode is not a hole in that rule —
  there is no credential to present there and every mutating route is already
  anonymous, so gating the trail would hide nothing while breaking the Activity
  page and the Library's DB panel (the rule is pinned by
  `operator_reads_are_open_in_open_mode`).
  **`/diagnostic` is the exception** (older rule, still in force): it requires
  an authenticated admin, so it answers `401` in open mode for everyone — read
  the startup warnings and the server log there instead. Unifying it with the
  rule above is an open decision, not an accident.
- **`access.mode = "password"`**: mutating requests (POST/PUT/PATCH/DELETE) require the
  admin password; reads (GET/HEAD/OPTIONS) are open by default on a **loopback** bind
  but **gated by default on a non-loopback** bind (`access.require_auth_for_reads`
  startup default — see Threat model). A blank password in password mode is a **startup
  error** (fail closed).

**Admin password storage.** `access.admin_password` is stored as an **argon2id**
hash (PHC format `$argon2id$v=19$m=19456,t=2,p=1$…`). Legacy `sha2:` hashes and
legacy plaintext values still verify and are transparently re-stored as argon2id
on the next successful auth. Note
that `torrent.password` and `embedding.api_key` are **not** hashed — they are sent
verbatim to qBittorrent / the embedding provider, so the settings table (and its
backups) must be treated as sensitive in both access modes.
Legacy plaintext passwords and older `sha2:` hashes are **deprecated**: both still
verify and are transparently re-hashed to argon2id on the next successful auth.
Removal deadline: **2027-08-30** — after that, plaintext verification will be
removed and a settings table still holding a non-`$argon2id$` value will fail
closed. Check your instance with `SELECT value FROM settings WHERE key =
'access.admin_password' AND value NOT LIKE '$argon2id$%'`.

**Read-only API token (optional, scoped).** `READ_ONLY_TOKEN` (seeded into the
`access.read_only_token` setting at startup, env-locked, secret-redacted, and
transparently upgraded to an argon2id hash on first successful use) grants a
second, *scoped* credential for RAG clients. A request whose `Authorization:
Bearer` token matches it authenticates, but is then restricted to the read-only
allowlist — `GET`/`HEAD`/`OPTIONS` on `/search`, `/suggest`, `/read`,
`/snippet`, `/random`, `/chunks`, `/interlanguage`, `/w/…`, `/list`, `/health`,
and `/openapi.json`. Everything else — `/settings` (secrets), `/diagnostic`
(topology), `/collections`, `/downloads`, the web-UI routes, the MCP server,
and **every mutating verb** — returns **403** for the token (the credential is
valid; the scope is not). An unknown token is **401** (no match). The admin
password keeps full access, and the two caches are separate (a token verified
at the read-only level is never fresh in the admin cache, and vice versa).
When no read-only token is configured the second verification is skipped
entirely (no KDF, no cache entry), so a single-admin-password deployment is
unchanged. The read-only token does **not** authenticate the MCP server, which
still requires the admin password (see MCP server authentication).

**`GET /downloads`** redacts credentials from torrent URLs, but `file_path` reveals
server-local paths (where downloaded files land) — expected for the operator-facing
file-status UI, relevant if the API is exposed beyond the operator.

**`GET /catalog`** is a deliberate exception to that redaction (accepted
trade-off, 2026-11 review): it intentionally does NOT redact feed
entries' acquisition `download_url` for unauthenticated callers. The
catalog page exists to hand users their acquisition URLs, and in open
mode (the default deployment) the auth extractor is always false by
design, so redacting there would be a dead feature; acquisition URLs are
feed content, not operator topology. The configured feed URL itself
(`torrent.opds_url`) is a topology setting and stays S6-redacted from
unauthenticated `GET /settings`, and every queued download still passes
the SSRF validation in `POST /downloads` — to put feed contents behind
the auth gate instead, set `access.require_auth_for_reads` (password
mode). The exception is safe under the threat model because open mode
binds loopback only (enforced at startup) and open reads on a
non-loopback bind are an explicit operator choice whose trust boundary
is the listener's network position; the exposure is therefore
config-conditional: an operator who points `torrent.opds_url` at a
private-mirror feed while running open reads beyond the LAN exposes that
feed's entry URLs to network peers (see Threat model).

In open (passwordless) mode `GET /downloads` redacts each queue row's
URL (SEC-L1), so the catalog page can only correlate queue state for
downloads it enqueued itself (tracked by the download-row id its
`POST /downloads` returns — row ids are never redacted); pre-existing
queue rows from other sessions display as "Available" until the queue
drains.

### At-rest encryption (SECURITY_KEY)

`torrent.password`, `embedding.api_key`, and `access.read_only_token` are sent
**verbatim** to qBittorrent / the embedding provider, so the `settings` table and
its backups must be treated as sensitive. Set **`SECURITY_KEY`** to encrypt those
three values at rest:

- **Format.** Each stored value becomes `enc:v1:` + hex(AES-256-GCM ciphertext with
  a fresh random 12-byte nonce per write and no AAD). The key-encryption key is
  derived from `SECURITY_KEY` with HKDF-SHA256 (fixed salt/info; the plaintext
  value never leaves the process).
- **No key = legacy behavior.** Without `SECURITY_KEY` the values stay plaintext
  exactly as before — acceptable for loopback / throwaway deployments. If any of
  the three secrets is stored while `SECURITY_KEY` is unset, startup prints a
  **boxed warning banner** (it does not refuse to start). **Treat `SECURITY_KEY`
  as required for any deployment reachable beyond loopback** (password mode
  with a non-loopback bind, or behind a proxy): a plaintext settings dump is a
  full credential leak.
- **Migration is automatic.** On the first start with the key set, any still-
  plaintext rows for those keys are re-encrypted in a single transaction; later
  loads never re-write an already-encrypted row. In-memory values are plaintext
  either way — the app must use them; only the stored form changes.
- **Fail-closed.** If an encrypted row cannot be decrypted (wrong or changed
  `SECURITY_KEY`, corrupted row), the instance **refuses to start**. The error
  names the failing setting but never its value. In a mixed-key deployment
  (a peer instance restarted with a different `SECURITY_KEY`), an
  already-running instance logs the decryption error on the next settings
  notification and keeps serving its current in-memory values until it is
  restarted.
- **Key rotation.** Rotating the key does not re-encrypt the old rows — a
  changed key makes every `enc:v1:` row undecryptable (fail-closed). Secret
  settings are redacted in the API by design (`GET /settings` returns
  `"***"` for them), so rotation cannot be done from the API alone.
  Procedure: (1) stop the service; (2) in Postgres: `DELETE FROM settings
  WHERE key IN ('torrent.password', 'embedding.api_key',
  'access.read_only_token');` — the service re-seeds empty defaults on next
  start; (3) set the new `SECURITY_KEY`; (4) start — no ciphertext remains
  to decrypt, so there is no fail-closed trip; (5) re-provide the values
  from the out-of-band source (env vars / secrets manager / upstream
  provider): `QBITTORRENT_PASS` / `EMBEDDING_API_KEY` via env or
  authenticated `PUT /settings` (only while their env vars are unset),
  `READ_ONLY_TOKEN` via env only (API-immutable).
- **Backups.** A dump of the `settings` table is only as sensitive as the
  `SECURITY_KEY` is: with the key set, backup files hold ciphertext. Use a long
  random key (≥32 random chars, e.g. `openssl rand -hex 32`); protect it like a
  password — env at startup, never committed to a repo, never rotated casually.

### Threat model

Be explicit about what each access mode protects:

- **Open mode** — the listener is trusted: every endpoint, including all writes,
is reachable by any network peer. Open mode is rejected at startup on a
  non-loopback bind for exactly this reason.
- **Password mode, loopback bind (default read behavior)** — only **mutating**
  requests are gated. All `GET`/`HEAD`/`OPTIONS` are readable by any *local*
  process: ZIM article content, article text, `/w/` raw content, and the
  settings topology (secrets and internal endpoints redacted, but the *shape*
  of the configuration — models, batch sizes, category names — is visible).
  Open reads are the documented loopback default
  (`access.require_auth_for_reads = false`); set it to `true` to gate them.
- **Password mode, non-loopback bind (M-1 default)** — reads are **gated by
  default**: `access.require_auth_for_reads` starts as `true` on non-loopback
  binds (override with `REQUIRE_AUTH_FOR_READS=false` to expose open reads
  deliberately). An open network-facing read would otherwise hand full ZIM
  article content — plus unauthenticated expensive work (search, `/read`
  range requests) — to any network peer. When reads *are* open (explicit
  `false`), treat the network position of the listener as the trust boundary:
  ZIM article content, article text, `/w/` raw content, and the redacted
  settings topology are visible to anyone who can reach it.
- **Password mode + `access.require_auth_for_reads = true`** (M1) — reads are
  gated too. Consequences:
  - **Known limitation:** the web UI's article links are plain `<a href="/w/…">`
    anchors — a new-tab navigation that cannot carry the Bearer header. With
    the flag on, clicking an article link 401s until the UI is changed to
    fetch raw content via the token-attached `apiFetch` and open a blob URL
    (deferred UI enhancement). Everything else in the UI keeps working: pages
    still load, and every JS data call attaches the token from sessionStorage
    (with a 401 re-prompt fallback).
  - Third-party clients that read-only-scrape the API break by design — that
    is the flag's purpose. It is now the default on non-loopback binds; loopback
    deployments keep the historical default-off behavior.
- **Token-verification cache (M3)** — a successfully verified token is cached
  for 60s to avoid re-running the 100k-iteration hash per request. The cache
  is cleared on `reload()` (env/config change — the only realistic password
  change, since `access.admin_password` is API-immutable) and on `update()` /
  `upgrade_password()` as defense in depth. Worst case without a reload, a
  changed password takes effect within the 60s TTL.
- **Service-wide rate limit** — the token bucket is intentionally not per-client:
  with a single operator, per-client tracking is overkill, and the accepted
  trade-off is that one heavy client can 429 everyone. Raise
  `access.rate_limit_rps` / `access.rate_limit_burst` rather than expecting
  per-IP fairness. Revisit trigger (multi-tenant / network-facing deployment)
  and the agreed fix (per-client buckets via trusted-proxy CIDR or
  token-derived; owner: repo owner) are tracked in AGENTS.md
  "Accepted trade-offs (review decisions)".
- **Auth lockout keys the resolved client IP** — by default the raw TCP peer
  address, with **no** `X-Forwarded-For` parsing, so behind a reverse proxy
  without `general.trusted_proxy_cidrs` configured every client behind one
  proxy shares that proxy's IP (and thus one lockout bucket). With
  `general.trusted_proxy_cidrs` set, the lockout follows the XFF chain via
  the standard right-to-left trusted-chain walk (`client_ip_from_xff`,
  `src/access/cidr.rs`); an untrusted peer's XFF header is ignored entirely,
  so it cannot forge fresh buckets. See
  [Trusted proxy IPs (lockout)](#trusted-proxy-ips-lockout).
- **Outbound HTTP (torrent sources, the embedding endpoint) pins DNS at
  connect time** — `src/netguard.rs` resolves each target once, then
  validates the IP (private/loopback blocking) and the TLS identity against
  that pinned IP, closing the DNS-rebinding class on the outbound path.
  Residual: redirect hops are re-resolved and re-validated per hop, leaving
  a documented sub-second rebinding window per hop.
- **Connection-test probes never carry a stored secret to a caller-chosen
  host.** The Settings page's Test buttons let a body field override a stored
  endpoint/URL so an operator can test unsaved edits. A destination override
  that is **not** the stored origin may bring its own credential but never
  takes the stored one, and the probe is refused with an explanatory
  `ok:false` instead of firing the request — otherwise `POST
  /settings/torrent/test` and `POST /settings/embedding/{test,models}` would
  be a way to send the qBittorrent login / embedding `Bearer` key to any host
  an admin (or, in open mode, any local process) names, which is precisely
  what the redaction invariant exists to prevent. Every probe — sent or
  refused — is one `audit_log` row with the destination reduced to its
  origin (no path, query, or userinfo).
- **`?access_token=` query string** — accepted **only on read-only requests
  (GET/HEAD/OPTIONS)**; mutating requests must use `Authorization: Bearer`.
  Tokens in query strings can leak via server-side logs, proxies, and
  `Referer` headers. `sanitize_uri_for_logs` strips the param from *our*
  request logs, but reverse-proxy / load-balancer access logs are out of our
  control — prefer `Authorization: Bearer` wherever possible. The server
  speaks plain HTTP; terminate TLS at a reverse proxy before exposing it
  beyond loopback.
- **Secrets in the `settings` table are unencrypted at rest** —
  operator-config secrets, specifically `embedding.api_key` and
  `torrent.password`, are redacted in API responses but stored UNENCRYPTED in
  the Postgres `settings` table; anyone with database access (a dump, a DB
  admin) can read them in full. This is a documented, accepted trade-off —
  the settings table and its backups must be treated as sensitive in both
  access modes (see Access control).
- **ZIM content is validated structurally, and against source-declared digests
  when present — not against a fixed digest or signature**
  (Security M-1/M-2) — a malicious swarm peer, torrent, or mirror can serve
  a ZIM that is structurally valid; OPDS catalogs carry no hashes in the
  current live shape, so such a ZIM is accepted, indexed, and served as if
  it were the real archive. When a source *does* declare a digest (the OPDS
  acquire link's `hash`/`digest` attribute) a mismatch is refused
  fail-closed, and a later different-bytes publish of the same identity is
  flagged as drift, never auto-rejected (digests are version-keyed — see
  Content integrity). There is no cryptographic signature check. Two
  independent trust boundaries apply:
  - **Source trust** — the download source (OPDS feed URL, torrent tracker,
    user-supplied URL) is the trust boundary, exactly as with a browser
    download. Prefer pinned, known-good sources (https OPDS endpoints, hash-
    pinned torrents) over open tracker discovery.
  - **Served-content containment** — a tampered or malicious article that
    does get served is contained by the `/w` response headers: CSP
    `script-src 'none'` + `nosniff` + `X-Frame-Options: DENY` (see Served
    content), so it cannot run same-origin JavaScript or read the admin
    token. Search results and article text, however, are returned as-is to
    any caller that can read them.
  - **Plaintext `http` downloads** — the SSRF guard validates *where* a
    download goes, not *what comes back*: over plaintext http a
    network-positioned attacker can substitute the bytes entirely. Prefer
    https endpoints wherever the source offers them.
  Mitigations (known-good OPDS endpoint, per-ZIM SHA-256 + size pinning,
  https-only sources) are **advisory by design** — the digest mechanism binds
  only what the source itself declares (version-keyed, see Content
  integrity), it does not pin a fixed digest. See Download SSRF protection
  and ZIM content trust boundary for the operational checklist.

#### Residual risks (accepted, 2026-09 review)

- **ZIM content is the trust boundary.** A poisoned ZIM (from a torrent
  swarm or OPDS feed) is served with its scripts intact; containment is the
  browser CSP sandbox (`script-src 'none'` + `object-src 'none'`), not
  content inspection. Hash-pinning or a separate origin for untrusted
  sources is future work.
- **Torrent-based acquisition is opt-in** (`torrent.enabled` defaults to
  `false`, migration 018 flipped pre-existing deployments). Enabling it is
  a **source-trust decision**: the poller then auto-seeds from the
  configured OPDS feed, and entries whose catalog declares **no digest**
  (the current live Kiwix catalog shape) are accepted **unverified** —
  structurally valid bytes are indexed and served as if they were the real
  archive (see ZIM content trust boundary). Feeds that *do* declare a
  digest are verified fail-closed, and changed bytes for a known identity
  are flagged as drift, never auto-rejected. High-trust deployments should
  apply the M-2 out-of-band size + SHA-256 pinning to downloaded artifacts
  (see Download SSRF protection).
- **`downloads.max_bytes` defaults to 512 GiB** — an operator-settable cap, far
  above any real ZIM (English Wikipedia ≈ 111 GiB) while bounding a single
  download's disk blast radius (the 2026-09 review flagged the previous
  effectively-unbounded 1 EiB default as a disk-exhaustion DoS vector). Raising
  it further is an explicit, authenticated `PUT /settings` decision.
- **`?access_token=` query-string auth** is limited to read-only verbs
  (log-stripping is verified by test); prefer the `Authorization: Bearer`
  header for scripts/curl (query tokens can leak in logs/shell history).
- **`/health` is public by design** and discloses version, download/article
  counts, and qBittorrent/DB liveness (for monitors) — treat it as not
  confidential.
- **Single shared password, no per-user accounts** (single-operator
  design). The event trail in `/audit` records one shared stream, not
  per-user activity: its `actor` distinguishes `admin` / `read-only` /
  `anonymous` (plus `system` for background work) and `addr` the client
  address, which is enough to attribute a change to a credential class, not
  to a person. A legacy plaintext password in the DB is transparently
  upgraded to a salted hash on first successful auth, and that upgrade is
  compare-and-set on the value it verified, so a concurrent rotation is never
  overwritten.

### MCP server authentication

The MCP stdio server inherits the same access model. When `access.mode = "password"`,
the MCP server requires the `MCP_AUTH_PASSWORD` environment variable to match the
configured admin password before it will start. Without a matching password the MCP
server refuses to start (fail-closed).

The password is presented as `Authorization: Bearer <password>` (preferred for
programmatic clients), or as `?access_token=<password>` on read-only requests
(browser embeds). The query-string form is ignored on mutating requests and is
exposed in server logs and `Referer` headers — prefer the Bearer header
wherever possible.

### Download SSRF protection

Direct `.zim` downloads and torrent fetches are guarded against SSRF:
- The redirect policy re-validates **every** hop, so a `302` to a private or
  metadata IP fails the download instead of following it.
- For direct downloads the host is resolved and **pinned** for the fetch, closing the
  DNS-rebinding time-of-check/time-of-use window.
- Resolved IPs are checked against the private/reserved-range policy. The
  `downloads.allow_private_networks` setting (default `false`) controls whether
  private/LAN/metadata addresses are permitted; by default they are blocked.
- The **qBittorrent Web API** is guarded by the same policy. If your qB instance
  lives on a private/LAN host (e.g. `http://192.168.0.25:8080`), it is blocked by
  default; opt in with the `torrent.allow_private_networks` setting (default
  `false`). Loopback (`localhost`) is always admitted for a local qB install, and
  the always-blocked ranges (cloud-metadata `169.254.169.254`, link-local, IETF-doc,
  NAT64) stay blocked even with the opt-in. Flipping it reconnects the client on
  the next poll tick (no restart).
- Downloaded files pass a **structural check** (`zim::Zim::new` parse) but
  **no checksum verification** — the `zim` 0.5 library exposes no
  checksum/signature API and OPDS catalogs carry no hashes to compare against.
  A structurally valid but tampered or malicious ZIM therefore **parses and is
  served**: there is no end-to-end byte authentication, so trust = pinned
  sources + (https) TLS. Trust the download sources (torrent trackers, OPDS
  URL, user-supplied URLs) the way you would trust a browser download.
- **M-2: pin content by size + hash when tampering matters.** Since the
  server cannot verify integrity itself, high-trust deployments should keep a
  known-good **SHA-256** (and expected size) for every ZIM they expect and
  check downloads against it out-of-band — e.g. a wrapper script or cron job
  that `sha256sum`s fresh files in the ZIM directory against a pinned list
  before/after an install, or a reverse-proxy rule that only serves
  pre-fetched files. This applies to **OPDS auto-updates** as well: the feed
  URL is trusted, but the bytes it points at are only as trustworthy as the
  feed endpoint (see the TLS recommendation below).
- **Plaintext `http` direct downloads are the operator's risk.** The SSRF
  guard validates *where* a download goes, not *what comes back* — over
  plaintext http a network-positioned attacker can substitute the bytes
  entirely. Prefer https endpoints wherever the source offers them; if a
  source is http-only, treat its content as untrusted and pin it by hash.

### Served content

`/w` (raw ZIM content) sets `X-Content-Type-Options: nosniff`, and for
`text/html` responses also a sandboxing `Content-Security-Policy`
(`default-src 'none'; script-src 'none'; style-src 'unsafe-inline'; img-src
data: blob:; font-src data:; frame-ancestors 'none'`) plus `X-Frame-Options:
DENY`. This deliberately breaks ZIM entries that rely on inline scripts: a
served article must not run same-origin JavaScript (it could read the admin
token from `sessionStorage` and call the settings API); inline styles and
data-URI images keep rendering.

The embedded Web UI pages (`/`, `/search.html`, `/catalog.html`,
`/settings.html` + their `web/*.js` scripts) set their own baseline: `Content-Security-Policy`
(`default-src 'self'; script-src 'self'; img-src 'self' data:` — all scripts
are external embedded files, no inline `<script>` blocks, so no
`'unsafe-inline'` or `sha256-` hashes are needed; `img-src data:` admits the
inline SVG favicon; the `pages_have_no_inline_scripts` unit test guards that),
`X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`.

### ZIM content trust boundary

`verify_zim` checks **structural integrity only** (the file parses as a valid
ZIM). It does NOT verify content provenance: no cryptographic signature is
checked. Your trust boundary is the **source** (OPDS feed URL, torrent
tracker), not the file itself. For high-trust deployments, pin torrents by
hash and/or verify the OPDS feed over TLS with a known-good endpoint — and
pin the downloaded artifacts themselves by **size + SHA-256** (a pinned list
checked out-of-band, per the Download SSRF section) — or, when the source
declares digests, rely on the fail-closed declared-digest check (see Content
integrity) since the server performs no *fixed-digest* verification of its
own.

### Content integrity

zimservice trusts the **source** of a ZIM or mirror — the OPDS feed URL or
the torrent info-hash — not the bytes in flight: LAN mirrors are plaintext
HTTP and torrent swarm peers are untrusted, so a network-positioned or
malicious peer can serve different bytes. What the server does about it:

- **Structural verification (always).** `verify_zim` parses the finished
  file (ZIM central directory) before it is installed; a corrupt or
  truncated file is refused, quarantined (staged `.part` removed), and the
  download row is marked `error`. This is format validity, not provenance.
- **Declared-digest verification (fail-closed, when declared).** When the
  source declares a SHA-256 for the artifact — the `hash` or `digest`
  attribute on an OPDS acquire link — it is checked against the measured
  digest of the downloaded bytes at install time. A mismatch is a hard
  refusal: the file is quarantined, the download row is `error` naming
  **both** digests, and nothing is installed. Torrent content is pinned by
  the BitTorrent info-hash itself (piece-checked by qBittorrent), so it is
  never re-verified against a digest claim — the same way an `xt=urn:btih:`
  magnet pins its payload.
- **Digests are version-keyed, never pinned.** The recorded digest is the
  one the source is **currently** publishing for that identity (source URL /
  info-hash), not a fixed digest: a publisher republishing the same URL with
  new content is a new version, not a violation. A later install of the same
  identity whose bytes differ from the identity's previously observed digest
  is **flagged** (`digest_drift`, surfaced on `/diagnostic` and the library
  page) but never auto-rejected — that is a human judgment call. First
  observations are never flagged, and the current Kiwix catalog shape
  declares no digests at all, in which case the structural check is the only
  gate.

The impact of a source that *does* serve different bytes is bounded to
defacement or malicious *content* — the sandboxed render path (see Served
content) blocks script execution, so there is no RCE/XSS from served ZIM
entries. High-trust operators should additionally pin torrents by hash and
use pinned TLS mirrors, since the digest mechanism only binds what the
source itself declares.

### TLS termination

zimservice speaks plain HTTP. For network-facing deployments (password mode +
non-loopback bind), terminate TLS at a reverse proxy (Caddy, nginx, etc.) and
point the proxy at `127.0.0.1:<port>`. The server warns at startup when it
detects a non-loopback bind in password mode.

### Trusted proxy IPs (lockout)

When zimservice sits behind a reverse proxy, all requests appear to come from
the proxy's IP. Set `general.trusted_proxy_cidrs` (comma-separated CIDRs,
e.g. `10.0.0.0/8,192.168.1.0/24`) or the `TRUSTED_PROXY_CIDRS` env var to the
proxy's source range. When set, the auth lockout walks the
`X-Forwarded-For` header right-to-left, skipping trusted CIDRs, to identify
the real client IP. Without this setting, the lockout keys on the proxy IP
(everyone shares one bucket). The server **refuses to start** if the list
contains an all-zero CIDR (`0.0.0.0/0` or `::/0`) — such a list trusts every
`X-Forwarded-For` value, letting a distributed attacker rotate the header and
defeat the per-IP lockout (M-3). Over-broad (but not all-zero) CIDRs (≥ /8
IPv4, ≥ /56 IPv6) still warn at startup. List only ranges the proxy itself
sources from — never a range your clients can reach or spoof: a client
able to put a value inside your trusted range in `X-Forwarded-For`
defeats the per-IP lockout too, and the size warnings above catch overly
broad ranges, not client-reachable ones. This is a config-only setting
(restart required).

> **⚠ Open mode behind a proxy defeats the loopback-only guarantee.** In
> `access.mode=open` the server refuses any non-loopback bind, so the only way
> a public reverse proxy can reach it is by port-forwarding the loopback bind
> to the network. That exposes the **entire library with no password to gate
> reads**, and — unlike password mode — there is no TLS warning to pair with
> it. Since the 2026-09 review the server warns at startup whenever
> `general.trusted_proxy_cidrs` is non-empty in open mode; if that warning
> appears on a deployment you did not intend to expose, remove the proxy
> (or the CIDR list). For genuinely network-facing deployments use
> `access.mode=password` (with `AUTH_PASSWORD`) and terminate TLS at the
> proxy.

### Index checkpoints

Indexing checkpoints are transient JSON (ZIM name + resume counters) written to
a **pid-scoped** subdirectory under the system temp dir (SEC low). They contain
no secrets, and the per-process scoping means two processes can never share (or
clobber) a checkpoint path for the same ZIM name.

### Dependency advisories (RustSec)

CI runs `cargo audit` against the RustSec advisory DB as a blocking job
(`ci.yml`'s `audit`). Advisories that a version bump cannot clear are
accepted **in writing** rather than silenced ad hoc:
[`docs/rustsec-accepted-risk.md`](docs/rustsec-accepted-risk.md) records, per
advisory, why it is unreachable from the compiled graph or bounded in
practice, what would revisit it, and the verification commands behind each
claim. Read that memo before adding an `--ignore` — an `--ignore` with no
entry in it is an undocumented risk acceptance.

## Architecture

```
zimservice
├── axum HTTP server (REST API + embedded web UI)
├── Postgres (FTS + trgm + pgvector)
├── ZIM file reader (zim crate, memmap + zstd)
├── Text extraction (deformat crate, SIMD)
├── Parallel indexing (rayon)
├── qBittorrent client (reqwest)
├── Embedding pipeline (OpenAI-compatible API)
└── MCP server (stdio, JSON-RPC 2.0)
```

## Development

`make help` lists all targets; commonly used:

```sh
make all         # full quality gate (composition below)
make build       # debug build
make release     # optimized build (LTO + strip)
make install     # install to ~/.local/bin
make test        # full test suite (skip-tolerant for integration tests)
make test-fast   # lib + bin tests only, no integration tests
make test-strict # strict mode: DB required (missing DB is a hard failure), runs integration suite
make test-strict-ci # local mirror of the CI `test` job: strict DB, one invocation (lib+bins+wiremock+integration)
make clippy      # lint (denies warnings)
make web-check   # JS + CSS syntax check of the embedded web UI (node optional; skips if absent)
make web-test    # behavioral unit tests for web UI helpers + page scripts
make web-lint    # eslint of the web UI + tests/web; needs npm install; skips if absent
make run         # build + run `zimservice serve`
```

`make all` is the full quality gate: `check + fmt-check + clippy + doc +
raw-sql-lint + boundary-lint + test + web-check + web-test + web-lint`.

The build only embeds migrations via `include_str!` and the static `web/`
UI — nothing else is shipped in the binary. (Point-in-time review / research /
deep-plan process artifacts that used to live in `docs/reviews/` — previously
`plans/` — are preserved in git history.)

**Formatting.** The 100-char line limit is enforced by `cargo fmt` (rustfmt,
`max_width = 100` in `rustfmt.toml`) on Rust code, and by eslint's `max-len`
rule (100 cols, eslint v9 flat config in `eslint.config.mjs`) on
`web/*.js`, `web/check-css.mjs`, and `tests/web/**/*.mjs`. Only the
`migrations/` SQL is exempt.

**JS lint.** eslint v9 (flat config in `eslint.config.mjs`) lints the web
UI's JavaScript: `make web-lint` covers `web/common.js`, the five page
scripts (`web/index.js`, `web/search.js`, `web/settings.js`,
`web/catalog.js`, `web/activity.js`), `web/check-css.mjs`, and `tests/web/*.mjs`. `make
web-lint` is part of `make all`, and CI runs it as a dedicated blocking
`web-lint` job under `ZIMSERVICE_WEB_CHECK_STRICT=1` (a missing node or
eslint fails the job instead of skipping). The behavioral side is
`make web-test`: `node --test` suites (`tests/web/`) that boot the page
scripts in a jsdom real-DOM harness. Real-browser coverage runs only in CI:
the `web-browser-smoke` job (`.github/workflows/ci.yml`) drives headless
Chromium (Playwright, configs in `tests/web/`) against a live `serve` —
smoke, search round-trip, settings save, and the password-mode auth prompt
(the password-mode spec starts its own second server against a throwaway
database, so it skips without one). Locally: `npm run browser-test` with
`ZIMSERVICE_BASE_URL` pointed at a running server (and
`ZIMSERVICE_PW_DATABASE_URL` naming a disposable DB for the password-mode
spec); there is no `make` target for it yet.

## Operations

### Single-instance deployment

zimservice is designed as a **single-instance** service. On startup it acquires a
Postgres advisory lock (`pg_try_advisory_lock`). The `serve` command is a hard
gate on this: if the lock is already held by another instance, a second `serve`
**refuses to start** (non-zero exit before the port is bound) rather than running
side-by-side. The lock protects in-process state that two live servers would
race — the settings cache, the rate limiter, the qBittorrent client cache, and
the ZIM LRU. `ZIMSERVICE_ALLOW_MULTI_INSTANCE=1` overrides the refusal and
starts warn-only — **still not recommended**, but with a precise contract
rather than a mood (the 2026-12 convergence work, `src/db/notify.rs`):

- **Guaranteed, between connected `serve` processes:** every `serve` runs a
  dedicated `LISTEN` session regardless of its own opt-out posture, so even a
  default-posture server converges when an opted-out peer writes. A peer's
  committed **settings** write (`SettingsCache::update`) triggers a full
  settings re-read on every connected peer; a peer's low-frequency `zims`
  write — install finalize (integrity record), resync membership, the index
  pipeline's run-start and terminal `ready`/`error` flips, per-ZIM settings,
  `POST /catalog/match` — triggers a catalog `resync()` plus DB-field
  refresh there. Delivery is within one `NOTIFY` round-trip, and every
  (re)connect of the session runs a full resync of both caches, so a missed
  notification is recovered at reconnect (backoff 1 s → 30 s).
- **Best-effort around that core:** firing the `NOTIFY` is itself
  best-effort — a failure only logs, and peers then degrade to the
  pre-notification bound (stale until their next local resync or restart).
  `index_progress` ticks are deliberately not propagated (their final value
  arrives with the terminal flip). One-shot CLI subcommands *fire*
  notifications but run no listener, so they never *receive* them, and a
  peer whose session is down stays stale until it reconnects and resyncs.
- **Failure mode:** stale settings/catalog reads on a peer — an out-of-date
  `index_status`, a missed membership change — never corruption of the
  peer's caches, and self-healing at the next delivered notification, the
  reconnect resync, or a restart. A listener task dying unexpectedly exits
  the process non-zero (fail-closed supervision) instead of degrading
  silently.
- **Operator duty in that mode:** watch the `notify` section of
  `/diagnostic` on every peer (session `connected`/`reconnecting` plus
  notification/resync/disconnect counters); `/health` reports the
  `multi_instance`/`multi_db` posture to monitors.

Keep treating the opt-out as a supervised degraded mode, not multi-primary:
convergence closes the cache-staleness gap, not the concurrent-writer gap —
with the opt-out two live servers still rewrite the shared `zims` table
unserialized. The mutating subcommands (`index`, `embed`,
`list --sync`) **refuse** to run while a server holds the lock (bail with the
holder's PID, unless `ZIMSERVICE_ALLOW_MULTI_INSTANCE=1`); the read-only
subcommands (`status`, `mcp`) stay warn-only. While a serve instance holds
the lock, the in-process `POST /index` endpoint is the alternative to the
CLI `index` command: it indexes manually placed ZIM files while the server
keeps running (see the API table above). For production deployments, run
at most one `serve` per Postgres database.

**`zim_dir` is a per-database guarantee.** The advisory lock is per-database, so it
cannot exclude an instance that runs against a *different* database. If two
instances share `general.zim_dir` across different databases they will
double-install/double-index the same ZIMs (same `zim_dir` on disk, two writers).
Run at most one `serve` per `zim_dir`, not just per database. The server logs a
one-time startup warning about this.

**Container restarts.** `docker stop` / `docker restart` clean up the
per-`zim_dir` lock file (`<zim_dir>/.zimservice.lock`): SIGTERM is routed
through the graceful-shutdown path, whose guard drop unlinks it. If a SIGKILL
path (`docker kill`, OOM kill, crash) still leaves a stale file behind, the
next start self-heals it: a recorded PID that reads "alive" in the *new*
container's PID namespace is checked against the lock file's creation
timestamp — a process that started *after* the file was written cannot be its
holder, so the file is stolen and startup proceeds.

### Legacy databases / upgrades

`serve` (and the other mutating subcommands) apply pending migrations from
`migrations/` in order on startup. The read-only subcommands (`status`, `mcp`)
apply pending migrations too — "read-only" means *no ZIM data mutation*, not
*no DDL*: every startup run only ever applies pending **schema** DDL (under
the same session advisory lock), never article/ZIM rows.
zimservice does **not** auto-upgrade a
*legacy* database whose `schema_migrations` table still uses the old
`version INTEGER` column — on startup it detects that shape (the tracking
table's leading column is `version` rather than `name`) and bails with an
explanatory error instead of guessing how to migrate it.

The current tracking table is `schema_migrations (name TEXT PRIMARY KEY,
hash TEXT, applied_at TIMESTAMPTZ)`, keyed by migration filename + content
hash. The legacy `(version INTEGER)` table can't be mapped onto it in place,
so the supported upgrade is a **rebuild**:

1. **Back it up** — `pg_dump` the database. The Postgres contents are a
   *derived index*; your real data is the ZIM source files under `ZIM_DIR`.
2. **Rebuild** — point zimservice at a fresh database (or drop and recreate
   the legacy one), then run `zimservice` once. It creates the current
   `schema_migrations` table, applies every numbered file in `migrations/`,
   and re-indexes from your ZIMs.
3. **Verify** — confirm your libraries are searchable again (`zimservice
   list` / the `/list` endpoint) before discarding the backup.

Rebuilding is safe and idempotent because the database is derived from the
ZIM files.

### Pool sizing

The default connection pool size is **20** (`db_pool_size`). All subsystems — the
HTTP API, the download poller, the embedding pipeline, and index COPY operations —
share this single pool. If you experience `429`-like backpressure or pool-wait
timeouts during heavy indexing, consider increasing `db_pool_size` via the
`DB_POOL_SIZE` setting.
The pool has a 10-second wait timeout to fail fast under exhaustion rather than
stalling indefinitely.

### Testing without a database

`make test` runs the full unit test suite. Integration tests that require a live
Postgres instance are skipped gracefully when the database is unreachable. Use
`make test-strict` (which sets `ZIMSERVICE_REQUIRE_DB=1`) to make a missing
database a **hard failure** — this is the gate for CI pipelines with a database
service available.

The OpenAPI spec can also be dumped standalone for review or diffing:

```sh
cargo run --example dump_spec
```

## License

MIT
