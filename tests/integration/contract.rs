//! JS↔Rust response-contract tests (Tests Major #5): the jsdom UI tests
//! (tests/web/*.test.mjs) run the page scripts against canned JSON payloads;
//! those payloads are loaded from `tests/web/fixtures/<endpoint>.json` — the
//! SAME files this module asserts the LIVE handler responses against. A
//! handler field rename now breaks both halves in one change: the
//! live-response check below fails, and the UI half renders the renamed
//! field as garbage (its existing assertions catch that).
//!
//! DB-gated like the rest of the suite ([`common::pool_or_skip`]): both
//! handler paths under contract read Postgres state — `/list` after a
//! `resync` of the fixture dir, `/search` over the seeded articles.
//!
//! # Coverage (Tests M1, 2026-12 review)
//!
//! Every UI-consumed endpoint now has a live-response contract test, not just
//! `list`/`search`: [`/settings`], [`/audit`], [`/catalog`], [`/db-stats`],
//! [`/collections`], [`/downloads`] (GET and the settings PUT response). Each
//! fixture pins the field set the corresponding `web/*.js` actually reads,
//! cross-checked field by field (see each test's doc for the list).
//!
//! **Fixture provenance — captured, never hand-authored.** Each live response
//! was captured from the running handler against the suite DB and then reduced
//! to the JS-read field set. To capture them again (or after an intentional
//! handler change), set `ZIMSERVICE_CONTRACT_FIXTURE_DIR=<dir>`: every test
//! below also writes its *raw* live response to
//! `<dir>/<endpoint>.live.json`. Diff that against the committed fixture to
//! see exactly which field a handler rename added, dropped, or retyped. The
//! env var is unset in CI, so the tests never write.
//!
//! **Volatility handling.** [`assert_conforms`] is a *shape* check: it pins
//! key presence and JSON type, never values. That is what makes these fixtures
//! deterministic without normalization — `ts`, download ids, `db_size_bytes`,
//! `total` and `fetched_at` differ on every run but are stable in *type*, so
//! each fixture carries a representative sample and no scrubbing step is
//! needed. Where a field's *presence* (not just its value) is conditional,
//! the fixture excludes it and the test doc says why: a `skip_serializing_if`
//! field that a live response may omit cannot be pinned without first making
//! the test force it to be present.

use super::common::*;
use serde_json::{json, Value};

/// Shared contract fixtures — the SAME files the jsdom tests load
/// (tests/web/index.test.mjs, tests/web/search.test.mjs). Resolved against
/// the crate root, the cwd under `cargo test`.
const LIST_FIXTURE: &str = "tests/web/fixtures/list.json";
const SEARCH_FIXTURE: &str = "tests/web/fixtures/search.json";

// The Tests M1 additions — same directory and format, same provenance rule.
// These are consumed on the JS side by `tests/web/contract-fixtures.test.mjs`,
// which boots each real page in jsdom against these files and asserts every
// field surfaces; the older per-page suites keep their hand-authored payloads
// for the edge cases a live capture cannot produce (500s, empty pages, every
// optionality null, both `/audit` read modes).
const SETTINGS_FIXTURE: &str = "tests/web/fixtures/settings.json";
const SETTINGS_UPDATE_FIXTURE: &str = "tests/web/fixtures/settings-update.json";
const AUDIT_FIXTURE: &str = "tests/web/fixtures/audit.json";
const CATALOG_FIXTURE: &str = "tests/web/fixtures/catalog.json";
const DB_STATS_FIXTURE: &str = "tests/web/fixtures/db-stats.json";
const COLLECTIONS_FIXTURE: &str = "tests/web/fixtures/collections.json";
const DOWNLOADS_FIXTURE: &str = "tests/web/fixtures/downloads.json";

/// Parse a contract fixture (panics with a readable message on I/O or JSON
/// errors — a missing fixture is a build-tree breakage, not a test failure).
fn load_fixture(path: &str) -> Value {
    let raw = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("read contract fixture {path}: {e}"));
    serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("contract fixture {path} is not valid JSON: {e}"))
}

/// Assert that the live response satisfies the contract. The fixture is a
/// contract SUBSET — extra live fields are allowed, but every field the UI
/// reads (every fixture key) must exist with the fixture's JSON type; a
/// renamed field shows up as a missing key and fails. A `null` live value
/// is accepted where the fixture carries a sample: the handler may
/// legitimately omit an optional value (e.g. a ZIM without `category`),
/// and the UI code handles null/absent via `||` / ternaries.
fn assert_conforms(live: &Value, contract: &Value, path: &str) {
    match (contract, live) {
        (Value::Object(c), Value::Object(l)) => {
            for (key, cv) in c {
                let field_path = format!("{path}.{key}");
                assert!(
                    l.contains_key(key),
                    "contract field {field_path} is missing from the live \
                     response — renamed? the UI reads it (tests/web/*.test.mjs)"
                );
                assert_conforms(&l[key], cv, &field_path);
            }
        }
        (Value::Array(c), Value::Array(l)) => {
            assert!(
                !c.is_empty(),
                "contract array {path} is empty in the fixture — it must carry \
                 one sample element"
            );
            assert!(
                !l.is_empty(),
                "contract array {path} is empty in the live response — the \
                 seeded fixture must produce at least one element"
            );
            let elem = &c[0];
            for (i, lv) in l.iter().enumerate() {
                assert_conforms(lv, elem, &format!("{path}[{i}]"));
            }
        }
        (_, lv) => {
            assert!(
                lv.is_null() || json_type(lv) == json_type(contract),
                "contract field {path} is a {} in the fixture but the live \
                 response carries {}",
                type_name(contract),
                type_name(lv)
            );
        }
    }
}

/// Capture a live response for fixture regeneration (see the module doc's
/// provenance note). A no-op unless `ZIMSERVICE_CONTRACT_FIXTURE_DIR` names a
/// directory; CI never sets it, so the suite never writes into the tree.
fn dump_live(endpoint: &str, live: &Value) {
    let Ok(dir) = std::env::var("ZIMSERVICE_CONTRACT_FIXTURE_DIR") else {
        return;
    };
    let path = std::path::Path::new(&dir).join(format!("{endpoint}.live.json"));
    let body = serde_json::to_string_pretty(live).expect("live response is serializable");
    std::fs::write(&path, body).unwrap_or_else(|e| panic!("write {path:?}: {e}"));
}

/// The contract tests' settings: the code defaults held in memory (never the
/// `settings` table, which parallel suites rewrite), plus `overrides` for the
/// few shapes that only exist under a specific setting. Pinning the map is
/// what keeps a fixture independent of another test's writes.
fn contract_settings(pool: &Pool, overrides: &[(&str, Value)]) -> SettingsCache {
    let mut values = zimservice::settings::default_settings();
    for (key, value) in overrides {
        values.insert((*key).to_string(), value.clone());
    }
    SettingsCache::new_with_map(pool.clone(), values, HashMap::new())
}

/// A search engine over `settings` with no ZIM library — the shape every
/// contract test needs to assemble an [`AppState`] but never queries.
fn contract_search(pool: &Pool, settings: &SettingsCache) -> SearchEngine {
    SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    )
}

/// `GET {base}{path}` → the parsed body, with the status asserted 200 (a
/// non-200 here is the handler breaking, not a contract miss).
async fn get_json(base: &str, path: &str) -> Value {
    let resp = reqwest::Client::new()
        .get(format!("{base}{path}"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} must complete: {e}"));
    assert_eq!(resp.status(), 200, "GET {path} must be 200");
    let live: Value = resp
        .json()
        .await
        .unwrap_or_else(|e| panic!("GET {path} body is JSON: {e}"));
    dump_live(
        path.trim_start_matches('/')
            .split('?')
            .next()
            .unwrap_or(path),
        &live,
    );
    live
}

fn json_type(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

fn type_name(v: &Value) -> &'static str {
    match json_type(v) {
        0 => "null",
        1 => "bool",
        2 => "number",
        3 => "string",
        4 => "array",
        _ => "object",
    }
}

/// DB-gated: the live `GET /list` response satisfies the shared contract
/// (tests/web/fixtures/list.json — the same file the jsdom tests load).
#[tokio::test]
async fn list_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    // Open mode, in-memory: the contract is about the response shape, so the
    // shared suite DB's settings rows (other tests may flip `access.mode`)
    // must not matter.
    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let zims = ZimManager::new(std::path::PathBuf::from(FIXTURES_DIR), pool.clone());
    zims.resync().await.expect("resync the fixture dir");
    assert!(
        zims.get("tiny").is_some(),
        "resync must cache the committed fixture"
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool, settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{base}/list"))
        .send()
        .await
        .expect("GET /list must complete");
    assert_eq!(resp.status(), 200, "GET /list must be 200");
    let live: Value = resp.json().await.expect("/list body is JSON");
    assert_conforms(&live, &load_fixture(LIST_FIXTURE), "list");
}

/// DB-gated: the live `GET /search` response (over the seeded articles)
/// satisfies the shared contract (tests/web/fixtures/search.json — the same
/// file the jsdom tests load).
#[tokio::test]
async fn search_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    let engine = seed_search_fixture(&pool).await;
    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract"),
        pool.clone(),
    );
    let state = assemble_state(pool.clone(), settings, zims, engine);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{base}/search?q=alpine&highlight=true"))
        .send()
        .await
        .expect("GET /search must complete");
    assert_eq!(resp.status(), 200, "GET /search must be 200");
    let live: Value = resp.json().await.expect("/search body is JSON");
    assert_conforms(&live, &load_fixture(SEARCH_FIXTURE), "search");
}

// ── Tests M1: the endpoints the jsdom pages hand-author payloads for ─────────

/// The Settings page's field list (`web/settings.js`'s `FIELDS` map + `render`):
/// every category/key the page declares — which is every key the handler emits
/// (cross-checked: 43 each way, no drift) — and per field `info.value`,
/// `info.locked`, `info.locked_by`, `info.redacted` (plus the `***`-sentinel
/// handling for password inputs). The handler's entry shape
/// (`src/settings/tokens.rs::redacted_entry`) also emits `secret` for the five
/// secret keys; `grep -rn '\.secret' web/*.js` finds no reader, so the fixture
/// omits it (reported as a finding rather than pinned as contract).
///
/// DB-gated: `GET /settings` is served by the live handler over the real
/// router (the auth/redaction decision is the middleware's, not a fixture
/// property). The settings MAP is the in-memory default, so which rows the
/// shared suite DB happens to hold cannot change the shape under test.
#[tokio::test]
async fn settings_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");
    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract-settings"),
        pool.clone(),
    );
    let state = assemble_state(pool, settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let live = get_json(&base, "/settings").await;
    assert_conforms(&live, &load_fixture(SETTINGS_FIXTURE), "settings");
}

/// `PUT /settings` — the save path's response (`web/settings.js::saveAll`
/// reads `body.errors`, `body.updated`, `body.settings`). `errors` is the
/// per-key rejection list the page counts, so an empty array is part of the
/// contract, not just its type.
///
/// Two live writes, because the two branches of `saveAll` read the response
/// differently:
/// * the **applied** write (`updated: 1`, `errors: []`) — pinned by value here
///   (`assert_conforms` cannot express "this array is empty": its array rule
///   demands a sample element on both sides), so a rename of `updated`/`errors`
///   fails right here;
/// * a **rejected** write (same key, wrong JSON type — `SettingsCache::update`
///   refuses it before any DB round-trip) — that response is what
///   [`assert_conforms`] checks against the fixture, because it is the only one
///   whose `errors` array carries an element, pinning the string type the page
///   `join()`s onto the message bar.
///
/// Leaves the DB as found: the applied write re-asserts the key's CURRENT
/// stored value (captured from the raw row first, restored afterwards), and the
/// rejected write never reaches the database.
#[tokio::test]
async fn settings_update_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");

    // A plain int key: writable unauthenticated (not security-sensitive), not
    // env-locked, and its type is pinned by `type_mismatch`.
    const KEY: &str = zimservice::settings::KEY_SEARCH_DEFAULT_LIMIT;
    let stored_before: Option<i64> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT (value #>> '{}')::bigint FROM settings WHERE key = $1",
        |q| q.bind(KEY),
    )
    .await
    .expect("read the stored setting");
    // No stored row → write the key's own default back (the same value the
    // in-memory map holds), so the write is a no-op in every case.
    let write_back = stored_before.unwrap_or_else(|| {
        zimservice::settings::default_settings()
            .get(KEY)
            .and_then(Value::as_i64)
            .expect("the settings default for the contracted key must be an int")
    });

    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract-settings-write"),
        pool.clone(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let resp = reqwest::Client::new()
        .put(format!("{base}/settings"))
        .json(&json!({ KEY: write_back }))
        .send()
        .await
        .expect("PUT /settings must complete");
    assert_eq!(resp.status(), 200, "PUT /settings must be 200");
    let live: Value = resp.json().await.expect("PUT /settings body is JSON");
    dump_live("settings-update", &live);

    // The write must have actually applied, or the conformance check below
    // would pin a shape the page never sees on a successful save.
    assert_eq!(
        live.get("updated").and_then(Value::as_i64),
        Some(1),
        "the settings write must report exactly one applied key: {live}"
    );
    assert_eq!(
        live.get("errors").and_then(Value::as_array).map(Vec::len),
        Some(0),
        "a rejected write changes the shape the page reports: {live}"
    );

    // The rejection branch: same key, wrong JSON type. Refused in-memory
    // (nothing is written), and the only response shape that carries an
    // `errors` element for the fixture's array sample to check against.
    let resp = reqwest::Client::new()
        .put(format!("{base}/settings"))
        .json(&json!({ KEY: "not-a-number" }))
        .send()
        .await
        .expect("PUT /settings (rejection case) must complete");
    assert_eq!(
        resp.status(),
        200,
        "a rejected key is reported in-body, not 4xx"
    );
    let rejected: Value = resp
        .json()
        .await
        .expect("PUT /settings rejection body is JSON");
    assert_eq!(
        rejected.get("updated").and_then(Value::as_i64),
        Some(0),
        "the wrong-typed write must be refused, not applied: {rejected}"
    );
    assert_eq!(
        rejected
            .get("errors")
            .and_then(Value::as_array)
            .map(|e| e.len()),
        Some(1),
        "the rejection must name the rejected key: {rejected}"
    );
    assert_conforms(
        &rejected,
        &load_fixture(SETTINGS_UPDATE_FIXTURE),
        "settings-update",
    );

    // Restore: no row where there was none, the old value otherwise.
    match stored_before {
        None => {
            zimservice::db::raw::execute(&pool, "DELETE FROM settings WHERE key = $1", |q| {
                q.bind(KEY)
            })
            .await
            .expect("restore (drop the row the test wrote)");
        }
        Some(v) => {
            zimservice::db::raw::execute(
                &pool,
                "UPDATE settings SET value = to_jsonb($2::bigint) WHERE key = $1",
                |q| q.bind(KEY).bind(v),
            )
            .await
            .expect("restore (rewrite the original value)");
        }
    }
}

/// A `.meta4`-style OPDS feed the catalog test serves through the shared feed
/// cache. The bytes go through the REAL feed path
/// (`opds::parse_catalog` → `cache_entries_from_feed` → `map_entries`), so the
/// fixture pins the feed→DTO mapping, not just the DTO.
const CONTRACT_FEED_URL: &str = "https://catalog.invalid.test/opds.xml";
const CONTRACT_FEED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <id>https://catalog.invalid.test/opds_catalog</id>
  <title>zimservice contract feed</title>
  <updated>2026-01-01T00:00:00Z</updated>
  <entry>
    <id>zim:tiny_2026-01</id>
    <title>Tiny (contract entry)</title>
    <updated>2026-01-01T00:00:00Z</updated>
    <link rel="http://opds-spec.org/acquisition/open-access"
          href="https://download.invalid.test/zim/tiny_2026-01.zim"
          type="application/x-zim"/>
  </entry>
</feed>
"#;

/// `GET /catalog` — field list `web/catalog.js` reads: `configured`,
/// `fetched_at`, `entries[].{name,title,updated,download_url,downloaded}`.
///
/// NOT DB-gated on purpose: the handler's only inputs are the settings map and
/// the shared feed cache, so the feed is published into
/// [`zimservice::torrent::opds::FeedCache`] directly (the same `store()` the
/// fetch path uses). That keeps the test deterministic and offline — no wiremock,
/// no SSRF exception — while still exercising the live handler, the cache hit
/// path, and the `downloaded` annotation against the (empty) local library.
#[tokio::test]
async fn catalog_response_conforms_to_the_js_contract() {
    let entries = zimservice::torrent::opds::cache_entries_from_feed(
        &zimservice::torrent::opds::parse_catalog(CONTRACT_FEED),
    );
    assert!(
        !entries.is_empty(),
        "the contract feed must parse — otherwise this test asserts nothing"
    );

    let mut values = zimservice::settings::default_settings();
    values.insert(
        zimservice::settings::KEY_TORRENT_OPDS_URL.to_string(),
        json!(CONTRACT_FEED_URL),
    );
    let state = zimservice::testing::test_state_with_settings(values);
    state.feed_cache.store(CONTRACT_FEED_URL, Arc::new(entries));

    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;
    let live = get_json(&base, "/catalog").await;
    assert_conforms(&live, &load_fixture(CATALOG_FIXTURE), "catalog");
}

/// The `Activity` page's field list (`web/activity.js`): `events[].{ts,
/// category, action, actor, addr, target, status, detail}` plus the paging
/// envelope `total` / `max_id` (`max_id` is the follow cursor; `id` is pinned
/// too because the cursor's monotonicity is meaningless without row ids).
///
/// Every optional field is seeded on purpose: `actor`/`addr`/`target`/`detail`
/// are `skip_serializing_if = "Option::is_none"`, so a fixture that names them
/// is only honest if the response the test reads carries them. Hence the probe
/// event below sets all four, and the request filters to it (`q=` matches
/// action/target/actor) so no OTHER suite row — a system event with no `addr`,
/// which legitimately omits the key — can fail the shape check.
#[tokio::test]
async fn audit_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");

    // Fixed, suite-unique target: the filter is what isolates the probe rows,
    // and re-runs just add more rows of the identical shape.
    const PROBE_TARGET: &str = "contract-audit-probe";
    zimservice::audit::record_now(
        &pool,
        zimservice::audit::AuditEvent {
            category: "system",
            action: "contract.probe",
            actor: "admin".into(),
            addr: Some("127.0.0.1".into()),
            target: Some(PROBE_TARGET.into()),
            status: "ok",
            detail: Some(json!({ "probe": true, "count": 1 })),
        },
    )
    .await;

    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract-audit"),
        pool.clone(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let live = get_json(&base, &format!("/audit?limit=5&q={PROBE_TARGET}")).await;
    assert!(
        live["events"].as_array().is_some_and(|a| !a.is_empty()),
        "the probe event must come back — the contract would be vacuous: {live}"
    );
    assert_conforms(&live, &load_fixture(AUDIT_FIXTURE), "audit");

    // Leave the shared trail as found.
    zimservice::db::raw::execute(&pool, "DELETE FROM audit_log WHERE target = $1", |q| {
        q.bind(PROBE_TARGET)
    })
    .await
    .expect("delete the probe audit rows");
}

/// `GET /db-stats` — the Library page's DB panel (`web/index.js`):
/// `db_size_bytes`, `articles.{rows_estimate,embedded}`,
/// `zims.{total,ready,indexing,pending,error,other}`,
/// `tables[].{name,rows_estimate,total_bytes,index_count}`,
/// `indexes[].{table,name,bytes,valid}` and `vector_index.{index,embedded_rows}`.
///
/// `vector_index` IS pinned: the probe only reads the catalog + an `articles`
/// count, so on any migrated database it succeeds and the key is present.
/// Its `degraded` note is deliberately NOT in the fixture — it is
/// `skip_serializing_if = "Option::is_none"` and appears only at ≥ 10k embedded
/// rows without a valid index; the JS reads it as "absent means healthy". Same
/// for `zims.other` (emitted, unread by the panel).
#[tokio::test]
async fn db_stats_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");
    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract-dbstats"),
        pool.clone(),
    );
    let state = assemble_state(pool, settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let live = get_json(&base, "/db-stats").await;
    assert_conforms(&live, &load_fixture(DB_STATS_FIXTURE), "db-stats");
}

/// `GET /collections` — what the Library page's collection chips read
/// (`web/index.js::renderCollections`): `collections[].{id,label,is_favorite}`
/// plus `zim_names`. `zim_names` is deliberately NOT in the fixture: this
/// harness's array rule requires a sample element in the fixture AND a
/// non-empty live array, and a collection legitimately has no members — so
/// pinning it there would fail on any other suite row. The test pins it
/// directly instead (one member, resolving to a name), which catches the same
/// rename. `created_at`/`updated_at` are emitted and rendered nowhere.
///
/// The probe collection is seeded with one member ZIM so the member map is
/// exercised at all: an unresolved id would come back as an empty list and the
/// assertion below would fail.
#[tokio::test]
async fn collections_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");

    // The fixture ZIM dir, resynced, so the id → name map resolves a member.
    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(std::path::PathBuf::from(FIXTURES_DIR), pool.clone());
    zims.resync().await.expect("resync the fixture dir");
    let member_id = zims
        .list_id_names()
        .into_iter()
        .find_map(|(id, name)| (name == "tiny").then_some(id).flatten())
        .expect("the fixture ZIM must have a database row id after resync");

    const PROBE_NAME: &str = "contract-probe-collection";
    // Idempotent across runs (a crashed run leaves the row behind).
    zimservice::db::raw::execute(&pool, "DELETE FROM collections WHERE name = $1", |q| {
        q.bind(PROBE_NAME)
    })
    .await
    .expect("clear a stale probe collection");
    zimservice::db::collections::insert_collection(
        &pool,
        PROBE_NAME,
        "Contract probe collection",
        &[member_id],
        true,
    )
    .await
    .expect("seed the probe collection");

    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;
    let live = get_json(&base, "/collections").await;

    let probe = live["collections"]
        .as_array()
        .and_then(|rows| rows.iter().find(|r| r["name"].as_str() == Some(PROBE_NAME)))
        .unwrap_or_else(|| panic!("the probe collection must be listed: {live}"));
    assert_eq!(
        probe["zim_names"].as_array().map(Vec::len),
        Some(1),
        "the member ZIM must resolve to a name — otherwise the array shape \
         under contract is never exercised: {probe}"
    );
    assert_conforms(&live, &load_fixture(COLLECTIONS_FIXTURE), "collections");

    zimservice::db::raw::execute(&pool, "DELETE FROM collections WHERE name = $1", |q| {
        q.bind(PROBE_NAME)
    })
    .await
    .expect("delete the probe collection");
}

/// `GET /downloads` — what BOTH consuming pages read: the Library queue row
/// (`web/index.js::dlRow`: `id`, `created_at`, `name`, `url`, `status`,
/// `progress`, `speed_bps`, `up_speed_bps`, `eta_secs`, `ratio`, `num_seeds`,
/// `error`) and the Catalog page's "already queued" map (`url`, `status`,
/// `name`, `id`). The union is the fixture.
///
/// Unlike the other optionals here, every one of these is always serialized
/// (`Option` fields without `skip_serializing_if` → `null`), which is exactly
/// why `dlRow` can do `d.speed_bps ?? ''` — so all twelve keys are pinned. The
/// fixture's samples for the five nullable fields stand in for the `null` a
/// freshly-queued row really carries: `assert_conforms` accepts `null` under a
/// typed sample, and the sample is what catches a rename to a differently-typed
/// field. In open mode the handler redacts `name`/`url`/`error` for the
/// unauthenticated caller; redaction changes values, not the contract.
#[tokio::test]
async fn downloads_response_conforms_to_the_js_contract() {
    let Some((pool, _gate)) = pool_or_skip().await else {
        return;
    };
    run_migrations(&pool).await.expect("migrations");

    const PROBE_NAME: &str = "__contract_download__";
    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE name = $1", |q| {
        q.bind(PROBE_NAME)
    })
    .await
    .expect("clear a stale probe download");
    insert_download(
        &pool,
        PROBE_NAME,
        "https://download.invalid.test/zim/__contract__.zim",
        "queued",
    )
    .await
    .expect("seed the probe download");

    let settings = contract_settings(&pool, &[]);
    let search = contract_search(&pool, &settings);
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-contract-downloads"),
        pool.clone(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;
    let live = get_json(&base, "/downloads").await;

    let probe = live["downloads"]
        .as_array()
        .and_then(|rows| rows.first())
        .unwrap_or_else(|| panic!("the download list must carry the seeded row: {live}"));
    // `/downloads` is `ORDER BY created_at DESC`, and the DB guard serializes
    // the suite's writers, so row zero is this test's row.
    assert_eq!(
        probe["status"].as_str(),
        Some("queued"),
        "the seeded probe row must be the one read back: {probe}"
    );
    assert!(
        probe.get("error").is_some() && probe.get("num_seeds").is_some(),
        "the redacted/optional queue fields must still be present as keys: {probe}"
    );
    assert_conforms(&live, &load_fixture(DOWNLOADS_FIXTURE), "downloads");

    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE name = $1", |q| {
        q.bind(PROBE_NAME)
    })
    .await
    .expect("delete the probe download");
}
