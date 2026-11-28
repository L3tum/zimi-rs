# Plan — ZIM UI improvements + Catalog browser

Status: **final** (2026-07-16)
Supersedes the earlier draft in the same file. Decisions confirmed with the
operator via interactive questions.

## Request (verbatim intent)

1. Remove the "Settings" button on ZIMs.
2. Add categories in the app for all ZIMs (Settings no longer needed for that).
3. Improve the ZIM display (title etc.) and add a filter for the Library page.
4. Make it clearer which ZIMs are downloaded and which aren't.

## Decisions (confirmed with the user)

| # | Decision |
|---|----------|
| D1 | Remove the per-card "Settings" button **and** the Settings page's Per-ZIM section (duplicate of what the Library cards already have). The `PUT /settings/zim/{name}` API endpoint stays (Library cards still use it). |
| D2 | "Downloaded vs not" = a **new "Catalog" nav page** browsing the Kiwix OPDS catalog (URL from the existing `torrent.opds_url` setting), each entry marked downloaded / not, with a one-click Download button. Library stays a focused view of installed ZIMs. |
| D3 | Categories are **auto-derived from the ZIM name** (first `_`-segment, e.g. `wikipedia_en_all_maxi_2024-06` → "Wikipedia"). The existing user-set free-text `category` field stays as an optional manual override/label. |
| D4 | Card display: main line = `display_title` (metadata title once indexed; a prettified filename before indexing), second line = raw ZIM name in small mono text, plus a category badge next to the existing language/status badges. |
| D5 | Library filter row: text search + category dropdown + language dropdown + index-status dropdown (defaults; adjust on review if desired). |

## Review decisions (2026-11 themed review — accepted trade-offs)

| # | Decision |
|---|----------|
| R1 | `GET /catalog` does **not** redact entry `download_url`/`name` for unauthenticated callers — documented exception to the SEC-L1/S6 redaction contract (the page exists to hand acquisition URLs to users; in open mode the auth extractor is always false by design, so redaction would be a dead feature). Safety argument lives in README "Threat model". `torrent.opds_url` itself gained `topology: true` (S6), so the feed *URL* is `[redacted]` from unauthenticated `GET /settings`. |
| R2 | No single-flight on catalog cache miss (bounded cold-cache stampede) — deliberate omission, documented in `src/serve/handlers/catalog.rs` module docs. Trigger to revisit: multi-tenant / network-facing operation. |
| R3 | No negative cache / backoff on feed fetch failure (a failing feed refetches per request) — deliberate omission, documented in the same module docs. Trigger to revisit: UI-side auto-refresh of the catalog page. |
| R4 | Cache timestamps use `chrono::DateTime<Utc>` (already a direct dependency) instead of `Instant` + hand-rolled RFC3339 math. |
| R5 | `CatalogCache` lives in `crate::torrent::opds` (domain layer), not the presentation layer — `AppState` core state is typed by domain modules, never handlers. |

## Background (verified facts)

- Every ZIM in the Library is an on-disk file; today there is no
  "available but not downloaded" list anywhere in the UI.
- The OPDS plumbing already exists in `src/torrent/opds.rs`:
  - `pub async fn fetch_catalog(settings, opds_url)` — SSRF-validated
    (`validate_download_url`), manual per-hop redirect pinning, 10 MiB byte
    budget, 30 s timeout.
  - `pub fn catalog_name_from_url(url)` — filename stem without `.zim`.
  - `pub fn parse_catalog(bytes)` → `Vec<OpdsEntry>` (`id`, `title`,
    `updated`, `links`).
  - The poller (`src/torrent/poller/opds.rs`) already reuses this for
    auto-update checks; the catalog feed can be ~5,000 entries.
- `torrent.opds_url` is an existing setting (SSRF-validated at write time,
  redacted from unauthenticated `GET /settings` responses). Read live via
  `SettingsCache::poller_params_snapshot().opds_url`.
- `POST /downloads {url, name?}` already exists with SSRF validation, name
  traversal checks, and URL/name dedup — the catalog Download button reuses it
  verbatim (omits `name`; the server derives it from the URL).
- `ZimManager::list_names()` gives the local ZIM name set for the
  downloaded/not comparison (in-memory, cheap).
- Web UI = embedded classic scripts (`web/index.html|js`, `search.*`,
  `settings.*`), served by `src/serve/handlers/web.rs` with `include_str!`,
  JS version-stamped (`?v=` from content hash, `ASSETS` list +
  `stamp_assets`), CSP without unsafe-inline.
- Tests: jsdom behavioral suites (`tests/web/*.test.mjs`, `make web-test`),
  Playwright browser smokes (CI `web-browser-smoke`), shared `/list` JSON
  fixture between Rust handler tests and JS tests
  (`tests/web/fixtures/list.json`, contract test).

## Changes

### 1. Library page — `web/index.html`, `web/index.js`

- **Nav** (all three existing pages + the new one): add `Catalog` link
  (`/catalog.html`) between Search and Settings.
- **Remove** the per-card "Settings" button from `renderCard()`'s
  `.zim-actions` (the "Search" button stays).
- **Card layout** (D4):
  ```html
  <div class="zim-card-top">
    <div class="zim-title-block">
      <h3 class="zim-title">{title}</h3>      <!-- display_title, or prettified stub -->
      <div class="zim-filename">{name}</div>  <!-- raw name, small mono -->
    </div>
    <div class="zim-badges">
      <span class="zim-badge cat">{category}</span>  <!-- D3: user override || derived -->
      …existing language / status / integrity badges…
    </div>
  </div>
  ```
- **Prettified stub title**: when `display_title === name.replace(/_/g,' ')`
  (the pre-index stub form), render the name-derived title instead:
  first token title-cased + remaining tokens in parens, trailing date token
  dropped — `wikipedia_en_all_maxi_2024-06` → `Wikipedia (en, all, maxi)`.
  Indexed ZIMs keep their metadata `display_title` unchanged.
- **Filter row** (D5) above `#zims`:
  - `#zimFilterText` (matches title, name, description, category),
  - `#zimFilterCategory` (options = union of effective categories),
  - `#zimFilterLanguage` (options = union of languages),
  - `#zimFilterStatus` (ready / indexing / pending / error).
  Filtering is client-side over the last `/list` payload (module variable),
  re-rendering `#zims`; selects populate from the data on each load.
- Keep the existing per-card category input (user override) and embed
  toggle unchanged.

### 2. Categories — `web/common.js`

- New `deriveCategory(name)`: first `_`-segment of the name, first letter
  upper-cased (e.g. `wikipedia`, `wiktionary`, `ted2024`, `books`). Pure,
  shared by the Library page and the new Catalog page.
- Effective category shown on a card = user-set `category` if non-empty,
  else `deriveCategory(name)`.

### 3. Settings page — `web/settings.html`, `web/settings.js`

- Remove the `Per-ZIM` section from `settings.html` (h2 + `#zimRows`).
- Remove from `settings.js`: `zimRows`, `ZIM_ROW_CONTROLS`, `zimRowControls`,
  `loadZimRows()` (+ its call in `loadSettings`), `putZim`, `flashZim`,
  `handleAnchor()` (+ its startup call), `zimTimers` bookkeeping, and the
  `location.hash` flash CSS usage it relied on.
- Global settings sections (General/Search/Downloads/Torrents/Embedding/Access)
  untouched. `PUT /settings/zim/{name}` endpoint stays (Library cards use it).

### 4. Catalog browser — new `web/catalog.html`, `web/catalog.js`

- Same page chrome as the other pages (nav with active state, status bar,
  footer, toast).
- **Filter row**: text input, category select, language select, and an
  "Availability" select (All / Not downloaded / Downloaded).
- **List**: compact rows (not cards — the feed can be thousands of entries):
  title, name (mono), category + language badges, `updated` date, and a status
  pill + button:
  - green "Downloaded" pill — no button;
  - "Available" + Download button → `POST /downloads {url: entry.download_url}`
    → toast, button becomes "Queued…" while the row's URL has an active
    download in `GET /downloads` (reuse index.js's polling pattern).
- Rows render in chunks of 100 with a "Show N more" button (lazy extension,
  no virtualization needed).
- Footer line: entry count + feed fetch timestamp.
- **Not-configured state** (`GET /catalog` returns `configured: false`):
  friendly panel "No catalog URL configured — set `torrent.opds_url` in
  Settings" with a link to `/settings.html`.

### 5. Backend — new `GET /catalog`

- New module `src/serve/handlers/catalog.rs`:
  - DTOs (all `utoipa::ToSchema`, doc-commented per repo style):
    - `CatalogEntryResponse { name, title, updated: Option<String>,
      download_url, downloaded }`
    - `CatalogResponse { configured: bool, fetched_at: Option<String>,
      count: usize, entries: Vec<CatalogEntryResponse> }`
  - Handler `catalog_list(State)`:
    1. Read `torrent.opds_url` live (`state.settings
       .poller_params_snapshot().opds_url`); empty →
       `{configured:false, count:0, entries:[]}` (200, UI shows the
       not-configured state).
    2. `validate_download_url(url, allow_private)` (SSRF, same as the poller).
    3. Feed entries from an in-memory TTL cache (below); on cache miss call
       `crate::torrent::opds::fetch_catalog(&state.settings, url)`.
    4. `downloaded` computed **per request** from
       `state.zims.list_names()` (HashSet), so freshly finished downloads
       flip the flag immediately.
    5. Response in feed order (Kiwix feed is title-sorted already).
  - Pure helper `map_entries(feed_entries, local_names) -> Vec<…>` for
    unit tests.
- **Feed cache**: `AppState.feed_cache: Arc<FeedCache>` — `FeedCache`
  is the domain-layer type `torrent::opds::FeedCache` (internally a
  `std::sync::Mutex<Option<CatalogCache>>`), consulted directly by BOTH
  consumers — `serve::handlers::catalog` (the `GET /catalog` browser)
  and `torrent::poller::opds` (the auto-update check); one fetch serves
  page + poller (R5: no handler-layer caching type).
  `CatalogCache { fetched_at: chrono::DateTime<Utc>,
  entries: Vec<CachedCatalogEntry> }`, where
  `CachedCatalogEntry { name, title, updated: Option<String>,
  download_url, digest }`; `CATALOG_CACHE_TTL = 1h`. Only the *feed* is
  cached; the `downloaded` comparison is always fresh. Documented on the
  field (state.rs header note: field count/module list comment updated
  accordingly).
- Routing: `.route("/catalog", axum::routing::get(handlers::catalog_list))`
  in `src/serve/mod.rs`; module + re-export in `src/serve/handlers/mod.rs`.
- OpenAPI: register `catalog_list` path + both schemas in
  `src/serve/openapi.rs` (`paths` + `components.schemas`).

### 6. Web asset serving — `src/serve/handlers/web.rs`

- `web_catalog_html()` / `web_catalog_js()` handlers (`include_str!`,
  no-cache for HTML).
- Routes `/catalog.html` and `/catalog.js` in `src/serve/mod.rs`.
- Add `catalog.js` to `web.rs`'s `ASSETS` list so it gets `?v=` stamping.

### 7. Tests

- **Rust**:
  - `catalog.rs` unit tests: `map_entries` name/downloaded mapping;
    unconfigured → `configured:false`; private/metadata-IP catalog URL →
    rejected (SSRF) without touching the network.
  - Extend `tests/integration/handlers_test.rs` with a `GET /catalog`
    unconfigured smoke (200, `configured:false`) if that file's harness
    supports it (check existing route-test pattern first).
- **Web (jsdom, `tests/web/*.test.mjs`)**:
  - `index.test.mjs`: update the card-render test (no
    `href="/settings.html#zim-…"` anymore; assert filename subtitle +
    category badge + prettified stub title); add filter tests (text/category/
    status narrow the rendered cards; selects populate from data).
  - `settings.test.mjs`: drop the Per-ZIM rows tests + anchor-flash tests
    (lines ~600–745); keep all global-settings tests.
  - New `catalog.test.mjs`: boot `catalog.html` + `catalog.js` against
    stubbed `/catalog` + `/downloads` + `/list`; assert row rendering,
    Downloaded vs Available pills, not-configured panel, and that the
    Download button issues `POST /downloads` with the entry URL.
  - `smoke.test.mjs`: add a `catalog.html` boot (no thrown errors).
- **Playwright** (`tests/web/browser-smoke.spec.mjs`): add a catalog-page
  load test — renders either entries or the not-configured panel, no uncaught
  errors (CI server likely has no `torrent.opds_url` set → not-configured
  state is the expected branch).
- No DB migration; no fixture changes to `list.json` unless the card contract
  requires new fields (it doesn't — everything needed is already in `/list`).

### 8. Docs — `README.md`

- API table: add `GET /catalog`.
- Web UI description: nav is now Library/Search/Catalog/Settings; Library
  filter row + new card layout; Catalog page behavior + `torrent.opds_url`
  requirement; note that per-ZIM settings live on the Library cards (Settings
  page no longer has a Per-ZIM section).

## Non-goals / out of scope

- No changes to the per-ZIM API (`GET/PUT /settings/zim/{name}` stays).
- No DB schema/migration changes.
- No Collections web UI (the `/collections` API has no web page today).
- OPDS auto-update queue semantics unchanged.
- No virtualized rendering; chunked "show more" is sufficient.

## Verification

Per repo pre-push policy:

1. `make all` (fmt + clippy + `make test`).
2. `make test-strict-ci` (DB-gated strict mirror).
3. `make web-test` (jsdom behavioral suites) + `web/lint` (eslint strict).
4. Rustdoc gate: `RUSTDOCFLAGS="-D warnings" cargo doc`.
5. Manual: run the server, open Library (filters work, no Settings button,
   new card layout) and Catalog (not-configured state, then entries with
   `torrent.opds_url` set), verify a Download click queues via
   `POST /downloads`.
