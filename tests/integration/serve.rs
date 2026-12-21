//! Serve domain integration tests.

use super::common::*;

/// TEST-6 (WI-02): five wrong passwords from one client (one real 127.0.0.1
/// `ConnectInfo`) get 401; the sixth is locked out with 429 + Retry-After.
/// DB-less: the password lives in the in-memory settings cache, so the dead
/// pool is never touched.
#[tokio::test]
async fn listener_five_bad_passwords_lock_out_client() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy("postgres://u:p@127.0.0.1:1/nodb")
        .unwrap();
    let mut map = zimservice::settings::default_settings();
    map.insert("access.mode".into(), serde_json::json!("password"));
    map.insert(
        "access.admin_password".into(),
        serde_json::json!("correct-horse-battery"),
    );
    // Reads gated so `GET /settings` goes through the auth path (by default
    // only mutating verbs require the password).
    map.insert(
        "access.require_auth_for_reads".into(),
        serde_json::json!(true),
    );
    let settings = SettingsCache::new_with_map(pool.clone(), map, HashMap::new());
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-lockout"),
        pool.clone(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let client = reqwest::Client::new();
    for attempt in 1..=5u32 {
        let resp = client
            .get(format!("{base}/settings"))
            .header("Authorization", "Bearer wrong")
            .send()
            .await
            .unwrap_or_else(|e| panic!("attempt {attempt}: request failed: {e}"));
        assert_eq!(
            resp.status(),
            401,
            "attempt {attempt} of 5 must be 401, got {:?}",
            resp.status()
        );
    }
    let locked = client
        .get(format!("{base}/settings"))
        .header("Authorization", "Bearer wrong")
        .send()
        .await
        .unwrap_or_else(|e| panic!("attempt 6: request failed: {e}"));
    assert_eq!(
        locked.status(),
        429,
        "attempt 6 must be locked out (429), keyed on the real 127.0.0.1 ConnectInfo"
    );
    assert!(
        locked
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "lockout 429 must carry Retry-After"
    );
}

/// TEST-6: graceful shutdown serves out the in-flight request before stopping
/// the listener, and afterwards refuses new connections. DB-less.
///
/// Barrier-based (no wall-clock polling): the `/slow` handler first signals
/// "I am now in flight" via a `tokio::sync::Notify` and then blocks on a
/// second `Notify` release barrier before returning 200. The test (1) fires
/// the request (registering the in-flight `notified()` waiter first, so the
/// handler's `notify_waiters` can never land unobserved), (2) awaits the
/// in-flight signal (5 s bound — a deadlock guard, not a scheduler),
/// (3) triggers the graceful shutdown, (4) releases the handler, (5) asserts
/// the in-flight request completed with 200, (6) asserts a new connection is
/// refused. The critical ordering — request in flight BEFORE shutdown, served
/// out AFTER the shutdown trigger — is event-driven, so a stalled runner
/// cannot flip it. A `notify_one` that lands before the handler registers
/// `notified()` is safe: `Notify` stores one permit.
#[tokio::test]
async fn listener_graceful_shutdown_finishes_in_flight() {
    let in_flight = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/slow",
        axum::routing::get({
            let in_flight = in_flight.clone();
            let release = release.clone();
            move || {
                let in_flight = in_flight.clone();
                let release = release.clone();
                async move {
                    // Barrier: signal "handler entered, request is in
                    // flight", then block until the test releases us.
                    in_flight.notify_waiters();
                    release.notified().await;
                    "ok"
                }
            }
        }),
    );
    let (base, trigger) = boot_server(app).await;
    let client = reqwest::Client::new();

    // Register the in-flight waiter BEFORE firing the request: the handler
    // only runs after the server task has accepted the connection, so this
    // guarantees the handler's `notify_waiters` finds a registered waiter.
    let in_flight_wait = in_flight.notified();
    let (task_client, task_base) = (client.clone(), base.clone());
    let in_flight_req = tokio::spawn(async move {
        task_client
            .get(format!("{task_base}/slow"))
            .send()
            .await
            .expect("in-flight request accepted")
    });

    // Wait for the in-flight signal from the handler. The 5 s bound is only a
    // deadlock guard (a hang means a hard failure); it does not schedule the
    // critical event — the handler proves it is in flight itself.
    tokio::time::timeout(Duration::from_secs(5), in_flight_wait)
        .await
        .expect("handler must signal in-flight within 5 s (deadlock guard)");

    // The request is now provably inside the handler (awaiting release).
    // Trigger the graceful shutdown: the listener must stop accepting new
    // connections while this in-flight request is still outstanding.
    trigger.send(()).expect("trigger send");

    // axum serves the in-flight request out before stopping.
    release.notify_one();
    let resp = tokio::time::timeout(Duration::from_secs(5), in_flight_req)
        .await
        .expect("in-flight request must finish within 5 s of the release")
        .expect("in-flight task must not panic");
    assert_eq!(resp.status(), 200);

    // The listener no longer accepts new connections.
    let refused = client.get(format!("{base}/slow")).send().await;
    assert!(
        refused.is_err(),
        "closed listener must refuse new connections"
    );
}

/// TEST-7 (Tests Major #3): a ~50-request concurrent fan-out against a real
/// listener hits the service-wide rate limiter: the burst budget is
/// admitted (valid credentials → 200) and the rest is throttled with
/// 429 + Retry-After + `"rate limit exceeded"`. DB-less: the password
/// lives in the in-memory settings cache, so the dead pool is never
/// touched — which is why it is stored salted-hashed (see the inline note
/// at the `access.admin_password` insert): a legacy-plaintext value would
/// route every admitted request through the transparent upgrade's pool
/// write, and the dead pool's 30 s acquire timeout would stretch the
/// fan-out's wall-clock window until the rps=1 refill alone admits past
/// the window below (observed full-suite flake: ok=49). `rps=1` keeps the
/// refill during the fan-out's arrival window far under a token, so
/// admissions stay pinned near `burst` (the exact admission count is
/// pinned at the limiter unit level by
/// `concurrency_admits_exactly_burst`; this pins the HTTP wiring).
#[tokio::test]
async fn listener_burst_fanout_rate_limited() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy("postgres://u:p@127.0.0.1:1/nodb")
        .unwrap();
    let mut map = zimservice::settings::default_settings();
    map.insert("access.mode".into(), serde_json::json!("password"));
    // Salted-argon2id form, NOT legacy plaintext: a plaintext value makes
    // every Full-auth request take the transparent-upgrade path (see
    // `SettingsAuth::upgrade`), which awaits a pool write. Against this
    // test's dead pool each such write burns the full 30 s acquire timeout,
    // stretching the 50-request fan-out's wall-clock window until the rps=1
    // token refill alone admits well past the (1..=8) window below — the
    // full-suite flake (ok=49). Hashed, the upgrade path is never taken and
    // the dead pool is never touched.
    map.insert(
        "access.admin_password".into(),
        serde_json::json!(zimservice::settings::hash_admin_password(
            "correct-horse-battery"
        )),
    );
    // Reads gated so `GET /settings` goes through the auth path (by default
    // only mutating verbs require the password).
    map.insert(
        "access.require_auth_for_reads".into(),
        serde_json::json!(true),
    );
    map.insert("access.rate_limit_rps".into(), serde_json::json!(1));
    map.insert("access.rate_limit_burst".into(), serde_json::json!(3));
    let settings = SettingsCache::new_with_map(pool.clone(), map, HashMap::new());
    let zims = ZimManager::new(std::path::PathBuf::from("/nonexistent-burst"), pool.clone());
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    const N: usize = 50;
    let client = reqwest::Client::new();
    let mut handles = Vec::with_capacity(N);
    for _ in 0..N {
        let client = client.clone();
        let base = base.clone();
        handles.push(tokio::spawn(async move {
            let resp = client
                .get(format!("{base}/settings"))
                .header("Authorization", "Bearer correct-horse-battery")
                .send()
                .await
                .expect("fan-out request must complete");
            (resp.status(), resp.text().await.unwrap_or_default())
        }));
    }

    let mut ok = 0usize;
    let mut throttled = 0usize;
    for h in handles {
        let (status, body) = h.await.expect("fan-out task must not panic");
        match status.as_u16() {
            200 => ok += 1,
            429 => {
                throttled += 1;
                let v: serde_json::Value = serde_json::from_str(&body).expect("429 body is JSON");
                assert_eq!(
                    v.get("error").and_then(|e| e.as_str()),
                    Some("rate limit exceeded"),
                    "429 must be the rate limiter's, not the lockout's"
                );
            }
            other => panic!("expected 200 or 429, got {other} (body: {body})"),
        }
    }
    assert_eq!(ok + throttled, N);
    assert!(
        (1..=8).contains(&ok),
        "burst=3 at rps=1 admits ~3 (refill margin), got {ok}"
    );
    assert!(throttled >= 1, "a 50-fan-out against burst=3 must throttle");
}

/// TEST-7 (Tests Major #3): five CONCURRENT auth failures from one source
/// IP (one real 127.0.0.1 `ConnectInfo`) engage the per-IP lockout — the
/// sixth request, which would otherwise reach the password check, is
/// rejected with 429 + Retry-After + the lockout body. The rate limiter is
/// set to its ceiling (effectively disabled) so the two 429 sources cannot
/// be confused. DB-less (in-memory settings cache).
#[tokio::test]
async fn listener_burst_fanout_lockout_after_five_concurrent_failures() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy("postgres://u:p@127.0.0.1:1/nodb")
        .unwrap();
    let mut map = zimservice::settings::default_settings();
    map.insert("access.mode".into(), serde_json::json!("password"));
    map.insert(
        "access.admin_password".into(),
        serde_json::json!("correct-horse-battery"),
    );
    map.insert(
        "access.require_auth_for_reads".into(),
        serde_json::json!(true),
    );
    // Ceiling values: the limiter is effectively disabled for 6 requests.
    map.insert("access.rate_limit_rps".into(), serde_json::json!(1_000_000));
    map.insert(
        "access.rate_limit_burst".into(),
        serde_json::json!(1_000_000),
    );
    let settings = SettingsCache::new_with_map(pool.clone(), map, HashMap::new());
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-lockout-burst"),
        pool.clone(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let client = reqwest::Client::new();
    // Five concurrent wrong tokens → five 401s, each recorded as a failure
    // for the same source IP.
    let mut handles = Vec::new();
    for _ in 0..5 {
        let client = client.clone();
        let base = base.clone();
        handles.push(tokio::spawn(async move {
            client
                .get(format!("{base}/settings"))
                .header("Authorization", "Bearer wrong")
                .send()
                .await
                .expect("lockout fan-out request must complete")
                .status()
        }));
    }
    for h in handles {
        let status = h.await.expect("lockout fan-out task must not panic");
        assert_eq!(status.as_u16(), 401, "each of the first 5 must be 401");
    }
    // The sixth from the same IP is locked out before any password check.
    let locked = client
        .get(format!("{base}/settings"))
        .header("Authorization", "Bearer wrong")
        .send()
        .await
        .expect("attempt 6 must complete");
    assert_eq!(
        locked.status(),
        429,
        "attempt 6 from the same IP must be locked out"
    );
    assert!(
        locked
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "lockout 429 must carry Retry-After"
    );
    let v: serde_json::Value = locked.json().await.expect("lockout 429 body is JSON");
    assert_eq!(
        v.get("error").and_then(|e| e.as_str()),
        Some("too many failed authentication attempts"),
        "the 429 must be the lockout's, not the rate limiter's"
    );
}

/// TEST-7 (Tests Major #3c): with the pool's only connection held, a
/// DB-backed request surfaces the pool-exhaustion 503
/// (`PoolTimedOut` → `SERVICE_UNAVAILABLE`) instead of hanging. The shared
/// suite pool (via `pool_or_skip`, which holds the DbExclusiveGuard) is
/// used for the skip decision + its URL only; the server under test is
/// built against a PRIVATE 1-connection pool whose sole connection this
/// test holds — no suite fixture is touched by the private pool (its
/// checkouts time out before any query runs, and the held connection is
/// idle), so the guard's serialization purpose is preserved.
#[tokio::test]
async fn listener_pool_exhausted_returns_503() {
    let Some((_shared, _db_gate)) = pool_or_skip().await else {
        return;
    };
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DEFAULT_URL.to_string());
    // Private 1-connection pool against the same DB; the test holds the
    // sole connection for the duration, so every server-side checkout
    // waits out its 1 s `acquire_timeout` and fails with `PoolTimedOut`.
    let exhausted = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(1))
        .connect(&url)
        .await
        .expect("private pool must connect (the shared pool just proved the DB is up)");
    let held = exhausted.acquire().await.expect("hold the sole connection");

    let settings = SettingsCache::new_with_map(
        exhausted.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let zims = ZimManager::new(
        std::path::PathBuf::from("/nonexistent-pool503"),
        exhausted.clone(),
    );
    let search = SearchEngine::new(
        exhausted.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(exhausted.clone(), settings, zims, search);
    let (base, _trigger) = boot_server(zimservice::serve::build_router(state)).await;

    let client = reqwest::Client::new();
    let resp = tokio::time::timeout(
        Duration::from_secs(15),
        client.get(format!("{base}/search?q=test")).send(),
    )
    .await
    .expect("exhausted-pool request must answer (503), not hang")
    .expect("request must complete");
    assert_eq!(
        resp.status(),
        503,
        "an exhausted pool must surface 503 (PoolTimedOut), not hang or 200"
    );
    drop(held);
}

/// DB-gated: the `POST /catalog/match` UPDATE path against a real database.
///
/// Feed metadata lands on the `pending` stub row (present-only — the feed
/// entry carries every field) and never touches the `ready` row that
/// shares a feed stem (archive-derived metadata is authoritative once
/// indexed). The candidate set comes from the ZimManager in-memory cache
/// (stubbed by `scan()`, exactly as the poller's resync does on a live
/// serve), where BOTH rows still read `pending` — the DB row's `ready`
/// status is newer — so the server-side `WHERE index_status IN
/// ('pending','error')` re-guard is what protects the ready row; this is
/// the transient window the re-guard exists for.
///
/// The shared feed cache is pre-seeded so the handler takes its
/// `fresh()` hit and performs NO network fetch (the catalog URL resolves
/// nowhere and must never be contacted).
#[tokio::test]
async fn catalog_match_updates_pending_rows_only() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    let pending_name = "__imatch__pending";
    let ready_name = "__imatch__ready";
    let url = "https://catalog.test.invalid/v2/entries";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(pending_name).bind(ready_name)
    })
    .await
    .unwrap();
    // The stub shape `resync` persists for a manually placed file, plus a
    // ready row whose name matches the second feed entry.
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status)
         VALUES ($1, 'pending stub title', '/nonexistent/imatch-pending.zim',
                 0, now(), 'pending')",
        |q| q.bind(pending_name),
    )
    .await
    .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status, indexed_entries, article_count)
         VALUES ($1, 'Ready Title (archive)', '/nonexistent/imatch-ready.zim',
                 0, now(), 'ready', 10, 10)",
        |q| q.bind(ready_name),
    )
    .await
    .unwrap();

    // The production trigger shape: two manually placed files in a real
    // directory; `scan()` stubs both into the ZimManager cache with
    // `index_status = 'pending'` regardless of the DB rows' statuses.
    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    std::fs::write(zim_dir.join(format!("{pending_name}.zim")), b"").expect("write fixture file");
    std::fs::write(zim_dir.join(format!("{ready_name}.zim")), b"").expect("write fixture file");

    let mut map = zimservice::settings::default_settings();
    map.insert("torrent.opds_url".into(), serde_json::json!(url));
    let settings = SettingsCache::new_with_map(pool.clone(), map, HashMap::new());
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the two placed files");
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims, search);

    // Arc-clone the manager handle BEFORE `state` is moved into the
    // handler: the F2 assertions below read the in-memory library through
    // it (the same cache instance the handler's refresh writes to).
    let zims_cache = state.zims.clone();

    // Pre-seed the shared feed cache: the handler's `fresh()` hit means no
    // fetch happens at all.
    let mk_entry = |name: &str| zimservice::torrent::opds::CachedCatalogEntry {
        name: name.to_string(),
        title: Some("Feed Title".into()),
        updated: None,
        summary: Some("Feed Summary".into()),
        language: Some("fre".into()),
        author: Some("Feed Author".into()),
        publisher: Some("Feed Publisher".into()),
        issued: Some("2024-06-15T12:30:00Z".into()),
        download_url: format!("https://x/{name}.zim"),
        digest: None,
    };
    state.feed_cache.store(
        url,
        std::sync::Arc::new(vec![mk_entry(pending_name), mk_entry(ready_name)]),
    );

    let axum::response::Json(body) = zimservice::serve::handlers::catalog_match(
        axum::extract::State(state),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
    )
    .await
    .expect("catalog_match succeeds on a live DB");
    assert_eq!(
        body.matched,
        vec![pending_name.to_string()],
        "only the pending row was actually updated"
    );
    // Both stubs read `pending` in the in-memory candidate view — the
    // ready one is excluded only by the DB-side re-guard at UPDATE time.
    assert_eq!(
        body.unindexed, 2,
        "the candidate set comes from the in-memory list"
    );
    assert_eq!(body.feed_entries, 2);

    // The pending stub row now carries the feed's metadata (present-only:
    // every field was present in the feed).
    let (title, desc, lang, publisher, creator, date): (
        String,
        String,
        String,
        String,
        String,
        chrono::NaiveDate,
    ) = zimservice::db::raw::fetch_optional(
        &pool,
        "SELECT display_title, description, language, publisher, creator, date
             FROM zims WHERE name = $1",
        |q| q.bind(pending_name),
    )
    .await
    .unwrap()
    .expect("pending row still exists");
    assert_eq!(title, "Feed Title");
    assert_eq!(desc, "Feed Summary");
    assert_eq!(lang, "fre");
    assert_eq!(publisher, "Feed Publisher");
    assert_eq!(creator, "Feed Author");
    assert_eq!(date, chrono::NaiveDate::from_ymd_opt(2024, 6, 15).unwrap());

    // The ready row with the matching feed stem is untouched — the
    // UPDATE's `index_status IN ('pending','error')` predicate excluded
    // it even though the in-memory candidate view listed it.
    let (ready_title, ready_lang): (String, String) = zimservice::db::raw::fetch_optional(
        &pool,
        "SELECT display_title, language FROM zims WHERE name = $1",
        |q| q.bind(ready_name),
    )
    .await
    .unwrap()
    .expect("ready row still exists");
    assert_eq!(
        ready_title, "Ready Title (archive)",
        "indexed rows are never touched by the match"
    );
    assert_eq!(ready_lang, "en", "the row's default language survived");

    // F2: the in-memory library reflects the applied enrichment
    // immediately — the handler's post-update `refresh_from_db` call
    // (a pure metadata update changes no files, so `resync`'s (mtime,
    // size) early-out would never pick it up without this). `/list` shows
    // the feed's metadata without a restart.
    let pending_meta = zims_cache
        .get(pending_name)
        .expect("pending entry in the cache");
    assert_eq!(pending_meta.display_title, "Feed Title");
    assert_eq!(pending_meta.description.as_deref(), Some("Feed Summary"));
    assert_eq!(pending_meta.language, "fre");
    assert_eq!(pending_meta.publisher.as_deref(), Some("Feed Publisher"));
    assert_eq!(pending_meta.creator.as_deref(), Some("Feed Author"));
    assert_eq!(pending_meta.date.as_deref(), Some("2024-06-15"));

    // …and the ready row's cache entry (not in the applied set) keeps its
    // stub values — refresh touches only the names the update applied to.
    let ready_meta = zims_cache
        .get(ready_name)
        .expect("ready entry in the cache");
    assert_eq!(
        ready_meta.display_title,
        ready_name.replace('_', " "),
        "the untouched row keeps its stub title in memory"
    );
    assert_eq!(
        ready_meta.language, "en",
        "the stub default language survived"
    );

    // Cleanup.
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(pending_name).bind(ready_name)
    })
    .await
    .unwrap();
}

/// DB-gated: `ZimManager::refresh_from_db` — the F1 contract. After an
/// in-process index run writes status/progress to Postgres only (a pure
/// index run changes no files, so `resync`'s (mtime, size) early-out
/// never fires), the in-memory library must be refreshed from the DB's
/// authoritative fields for already-known names: the DB-authoritative
/// fields land on the existing cache entry, membership is unchanged (no
/// inserts for DB rows without a cache entry, no evictions for cache
/// entries without a row), and the disk-truth fields (`file_path` /
/// `file_size`) are untouched — the DB row carries deliberately divergent
/// values for every one of them so the "untouched" proof is non-vacuous.
/// The two UI-written fields (`embed_enabled` / `category`) now
/// **converge to the DB's values** (2026-12 themed review, Architecture
/// H1): the DB row IS the UI's last write (`PUT /settings/zim/{name}`
/// persists them via `update_zim_settings`), so the DB is authoritative
/// and the old memory-only copy was exactly the divergence that kept
/// serving pre-update values from `GET /list` until a resync / restart.
#[tokio::test]
async fn refresh_from_db_updates_known_names_only() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    let name = "__irefresh__";
    let orphan_row = "__irefresh__dbonly";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(name).bind(orphan_row)
    })
    .await
    .unwrap();

    // A dummy ZIM file registered in the cache (the stub shape `scan()`
    // produces — `index_status = 'pending'`, id-less, disk-truth
    // `file_path` / `file_size`).
    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    std::fs::write(zim_dir.join(format!("{name}.zim")), b"dummy-bytes")
        .expect("write fixture file");
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the placed file");
    let before = zims.get(name).expect("stub in the cache");
    assert_eq!(before.index_status, "pending");
    assert_eq!(before.display_title, name.replace('_', " "));
    assert_eq!(before.file_size, 11);
    assert!(before.id.is_none(), "a stub is not yet persisted");
    assert!(before.embed_enabled, "stub default");
    assert_eq!(before.category, None, "stub default");

    // A DB row for the known name carrying deliberately divergent
    // disk-truth + UI-owned values (`file_size = 999999`, a fake path,
    // `embed_enabled = false`, `category = 'wiki'`), plus a row for a
    // name with NO cache entry.
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status, embed_enabled, category)
         VALUES ($1, 'Refresh stub title', '/nonexistent/irefresh.zim', 999999, now(),
                 'pending', false, 'wiki')",
        |q| q.bind(name),
    )
    .await
    .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status)
         VALUES ($1, 'DB-only row', '/nonexistent/irefresh-dbonly.zim', 5, now(), 'ready')",
        |q| q.bind(orphan_row),
    )
    .await
    .unwrap();

    // Simulate the post-index DB state the pipeline would have written
    // (`finalize_zim`'s ready-flip + counts).
    zimservice::db::raw::execute(
        &pool,
        "UPDATE zims SET index_status = 'ready', index_progress = 1.0,
                        indexed_entries = 42, article_count = 7
         WHERE name = $1",
        |q| q.bind(name),
    )
    .await
    .unwrap();

    let membership_before = zims.list_names();
    zims.refresh_from_db(&pool, &[name.to_string(), orphan_row.to_string()])
        .await
        .expect("refresh");

    let after = zims.get(name).expect("entry still present (no eviction)");
    // The DB-authoritative fields landed on the existing cache entry…
    assert_eq!(after.index_status, "ready");
    assert_eq!(after.index_progress, 1.0);
    assert_eq!(after.indexed_entries, 42);
    assert_eq!(after.article_count, 7);
    assert_eq!(after.display_title, "Refresh stub title");
    assert!(after.id.is_some(), "the DB row id lands on the cache entry");

    // …the disk-truth fields are untouched even though the DB row carries
    // different values…
    assert_eq!(
        after.file_path, before.file_path,
        "disk-truth path untouched"
    );
    assert_eq!(
        after.file_size, before.file_size,
        "disk-truth size untouched"
    );
    // …and the two UI-written fields CONVERGED to the DB's values — the
    // DB row is the UI's last write, so the DB is authoritative (2026-12
    // themed review, Architecture H1). The deliberately divergent DB
    // values (`embed_enabled = false`, `category = 'wiki'`) make the
    // convergence proof non-vacuous the same way the disk-truth
    // divergence does.
    assert!(
        !after.embed_enabled,
        "embed_enabled converged to the DB row (UI's last write wins)"
    );
    assert_eq!(
        after.category.as_deref(),
        Some("wiki"),
        "category converged to the DB row (UI's last write wins)"
    );

    // Membership unchanged: no inserts, no evictions.
    assert_eq!(
        zims.list_names(),
        membership_before,
        "no inserts, no evictions"
    );
    assert!(
        zims.get(orphan_row).is_none(),
        "a DB row without a cache entry is ignored"
    );

    // Cleanup.
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(name).bind(orphan_row)
    })
    .await
    .unwrap();
}

/// DB-gated: the H1 handler contract (2026-12 themed review, Architecture
/// H1). `PUT /settings/zim/{name}` wrote the `zims` row via
/// `update_zim_settings` and returned `ok:true` **without** touching the
/// in-memory library — so `GET /list` (memory-backed) kept serving the
/// pre-update `category` / `embed_enabled` until a file-change resync or
/// process restart, while `GET /settings/zim/{name}` (DB-backed) showed the
/// new value. The handler now converges the in-memory entry for the name
/// via `refresh_from_db` (which copies every DB-stored column — including
/// the two UI-written fields, whose DB row IS the UI's last write) after
/// the update commits; this pins that the memory follows the DB on the
/// success path.
#[tokio::test]
async fn put_zim_settings_converges_in_memory() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    let name = "__isettingsconv__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
        .await
        .unwrap();

    // The production shape: `scan()` stubs the file in memory and
    // `resync()`'s persist path writes the row — so a ZIM the user can
    // PUT settings for has a `zims` row.
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                           index_status)
         VALUES ($1, 'Settings conv stub', '/nonexistent/settingsconv.zim', 11, now(),
                 'pending')",
        |q| q.bind(name),
    )
    .await
    .unwrap();

    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    std::fs::write(zim_dir.join(format!("{name}.zim")), b"dummy-bytes")
        .expect("write fixture file");
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the placed file");
    let before = zims.get(name).expect("stub in the cache");
    assert!(before.embed_enabled, "stub default");
    assert_eq!(before.category, None, "stub default");

    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims.clone(), search);

    let body = serde_json::json!({ "embed_enabled": false, "category": "review" });
    let axum::response::Json(resp) = zimservice::serve::handlers::put_zim_settings(
        axum::extract::State(state),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(name.to_string()),
        axum::extract::Json(body),
    )
    .await
    .expect("put_zim_settings succeeds");
    assert!(resp.ok, "the handler acknowledges the applied update");

    // Memory converged for the updated name — `GET /list` (memory-backed)
    // serves the new values immediately, without waiting for a file-change
    // resync or process restart.
    let meta = zims.get(name).expect("entry still present (no eviction)");
    assert!(!meta.embed_enabled, "embed_enabled converged in memory");
    assert_eq!(
        meta.category.as_deref(),
        Some("review"),
        "category converged in memory"
    );

    // …and the DB row agrees (`update_zim_settings`' write).
    let (embed_enabled, category): (bool, Option<String>) = zimservice::db::raw::fetch_optional(
        &pool,
        "SELECT embed_enabled, category FROM zims WHERE name = $1",
        |q| q.bind(name),
    )
    .await
    .unwrap()
    .expect("row present");
    assert!(!embed_enabled, "embed_enabled persisted");
    assert_eq!(category.as_deref(), Some("review"), "category persisted");

    // Cleanup.
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
        .await
        .unwrap();
}

/// DB-gated: the refresh-on-error path of `POST /index` (F1). A targeted
/// run against a garbage `.zim` file fails in the pipeline (the open
/// rejects it cleanly — `Error::Zim`, the same shape the unit tests pin
/// at the indexing open), `mark_index_error` writes
/// `index_status = 'error'` to the DB row, and the spawned task's
/// post-run `refresh_from_db` must make that visible in the in-memory
/// library — without it `/list` would keep reporting `pending` until a
/// process restart and the pipeline's ready-skip gate (which reads the
/// in-memory `index_status`) would re-run the work on every trigger.
#[tokio::test]
async fn index_targeted_run_error_refreshes_memory() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    let name = "__ibadindex__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
        .await
        .unwrap();
    // A pending row the pipeline will fail onto (its `mark_index_error`
    // UPDATE targets it by name).
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status)
         VALUES ($1, 'Garbage ZIM', '/nonexistent/ibadindex.zim', 9, now(), 'pending')",
        |q| q.bind(name),
    )
    .await
    .unwrap();

    // A few bytes of garbage as the "archive": `zim::Zim::new` rejects it
    // cleanly (no partial state).
    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    std::fs::write(zim_dir.join(format!("{name}.zim")), b"not a zim").expect("write garbage file");
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the placed file");

    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims.clone(), search);

    // The targeted request: the run is spawned (the in-process guard is
    // process-fresh in this binary — no other integration test spawns
    // index runs).
    let body_bytes = axum::body::Bytes::from(
        serde_json::to_vec(&serde_json::json!({ "names": [name] })).expect("serialize body"),
    );
    let axum::response::Json(response) = zimservice::serve::handlers::start_indexing(
        axum::extract::State(state),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        body_bytes,
    )
    .await
    .expect("start_indexing succeeds");
    assert!(response.started, "the garbage ZIM's run was newly spawned");
    // `targets` is typed (`IndexTargets`) — assert on the wire value:
    // the enum serializes byte-identically to the previous
    // `serde_json::Value` shape (the type change is wire-invisible).
    assert_eq!(
        serde_json::to_value(&response.targets).expect("targets serializes"),
        serde_json::json!([name])
    );

    // Wait for the spawned task to finish: it fails in the pipeline, writes
    // `index_status = 'error'` to the DB row (`mark_index_error`), and
    // refreshes the in-memory entry from the DB (the F1 fix under test).
    // Wall-clock polling on a REAL clock (see the AGENTS.md `start_paused`
    // note about spawned tasks); the 120 s budget is generous for a
    // failing run on a LAN DB under suite load.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if zims.get(name).is_some_and(|m| m.index_status == "error") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "in-memory entry must show 'error' within the budget"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The in-memory entry shows the DB's error state (visible to `/list`)…
    let meta = zims.get(name).expect("entry still present");
    assert_eq!(meta.index_status, "error");
    // …and the DB row agrees (`mark_index_error`'s write).
    let db_status: String = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT index_status FROM zims WHERE name = $1",
        |q| q.bind(name),
    )
    .await
    .unwrap()
    .expect("row present");
    assert_eq!(db_status, "error");

    // Cleanup.
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
        .await
        .unwrap();
}

/// DB-gated: the SUCCESS path of `POST /index` (the counterpart of
/// `index_targeted_run_error_refreshes_memory`). A targeted run against
/// a REAL fixture archive completes the full pipeline (`update_zim_status`
/// → the per-chunk staging COPY + upsert that writes real `articles`
/// rows → `finalize_zim`'s atomic ready-flip, which writes
/// `index_status = 'ready'`, `index_progress = 1.0`, and the fixture's
/// real entry count to the DB row) — and the spawned task's post-run
/// `refresh_from_db` must make that visible in the in-memory library, the
/// same F1 path the error test pins from the failure side. Without it
/// `/list` would keep reporting `pending` and the pipeline's ready-skip
/// gate would re-run the work on every trigger.
#[tokio::test]
async fn index_targeted_run_success_refreshes_memory() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    let name = "__igoodindex__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
        .await
        .unwrap();
    // A pending row the pipeline will ready (its `UPDATE zims ... WHERE
    // name = $1` statements touch EXISTING rows only, and `SELECT id
    // FROM zims WHERE name = $1` errors if the row is absent — so the
    // pending row MUST pre-exist the run).
    let fixture_bytes = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/tiny.zim"
    ))
    .expect("read the fixture ZIM");
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                          index_status)
         VALUES ($1, 'Good ZIM', '/nonexistent/igoodindex.zim', $2, now(), 'pending')",
        |q| q.bind(name).bind(fixture_bytes.len() as i64),
    )
    .await
    .unwrap();

    // The fixture's real bytes under the scratch name: the pipeline opens
    // and indexes this archive for real (16 article entries).
    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    std::fs::write(zim_dir.join(format!("{name}.zim")), &fixture_bytes)
        .expect("write fixture copy");
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the placed file");

    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings, zims.clone(), search);

    // The targeted request: the run is spawned (the in-process guard is
    // process-fresh in this binary — no other integration test spawns
    // index runs concurrently; the `DbExclusiveGuard` serializes the
    // DB-gated test bodies).
    let body_bytes = axum::body::Bytes::from(
        serde_json::to_vec(&serde_json::json!({ "names": [name] })).expect("serialize body"),
    );
    let axum::response::Json(response) = zimservice::serve::handlers::start_indexing(
        axum::extract::State(state),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        body_bytes,
    )
    .await
    .expect("start_indexing succeeds");
    assert!(response.started, "the good ZIM's run was newly spawned");
    assert_eq!(
        serde_json::to_value(&response.targets).expect("targets serializes"),
        serde_json::json!([name])
    );

    // Wait for the spawned task to finish: it completes the pipeline
    // (`finalize_zim`'s ready-flip lands on the DB row) and refreshes the
    // in-memory entry from the DB (the F1 path under test). Wall-clock
    // polling on a REAL clock (see the AGENTS.md `start_paused` note
    // about spawned tasks); the 120 s budget is generous for a
    // sixteen-entry fixture run on a LAN DB under suite load.
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut last_mem = String::from("<missing>");
    loop {
        if let Some(m) = zims.get(name) {
            last_mem = m.index_status.clone();
            if last_mem == "ready" {
                break;
            }
        }
        if Instant::now() >= deadline {
            let db_status: Option<String> = zimservice::db::raw::fetch_scalar_optional(
                &pool,
                "SELECT index_status FROM zims WHERE name = $1",
                |q| q.bind(name),
            )
            .await
            .ok()
            .flatten();
            panic!(
                "in-memory entry must show 'ready' within the budget \n\
                 (last observed in-memory: {last_mem:?}, DB row: {db_status:?})"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The in-memory entry shows the DB's ready state (visible to
    // `/list`)…
    let meta = zims.get(name).expect("entry still present");
    assert_eq!(meta.index_status, "ready");
    assert_eq!(meta.index_progress, 1.0);
    // …and the DB row agrees (`finalize_zim`'s ready-flip + count).
    let (db_status, db_entries): (String, i64) = zimservice::db::raw::fetch_optional(
        &pool,
        "SELECT index_status, indexed_entries FROM zims WHERE name = $1",
        |q| q.bind(name),
    )
    .await
    .unwrap()
    .expect("row present");
    assert_eq!(db_status, "ready");
    assert!(
        db_entries > 0,
        "indexed_entries must count the fixture's article entries"
    );

    // Cleanup (best-effort — the run wrote real rows into `articles` /
    // `qid_index` under the scratch ZIM's `zim_id`; delete them while the
    // `zims` row still exists so the subquery resolves, then the row
    // itself. `articles_staging` defensively too — a crashed run could
    // have left rows there).
    let _ = zimservice::db::raw::execute(
        &pool,
        "DELETE FROM articles WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
        |q| q.bind(name),
    )
    .await;
    let _ = zimservice::db::raw::execute(
        &pool,
        "DELETE FROM qid_index WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
        |q| q.bind(name),
    )
    .await;
    let _ = zimservice::db::raw::execute(
        &pool,
        "DELETE FROM articles_staging WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
        |q| q.bind(name),
    )
    .await;
    let _ =
        zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(name))
            .await;
}

/// DB-gated: the 2026-12 review High 1 regression gate — a bulk-form
/// `POST /index` run over the PRODUCTION-shaped background pool must
/// complete. The production `db_bg` pool is capped at
/// `BG_POOL_MAX_CONNECTIONS` (4 slots) with a 10 s `acquire_timeout`,
/// and a bulk run over four ZIMs drives exactly four concurrent
/// `index_single_zim` runs (the pipeline's `MAX_PARALLEL_ZIMS` permits).
/// Under the pre-fix code each run held its run-scoped advisory lock on
/// a POOLED `db_bg` connection for the whole run: four concurrent runs
/// pinned all four slots for their entire duration, so every intra-run
/// checkout (the status UPDATE, the staging COPY, `finalize_zim`'s
/// transaction) waited out the 10 s acquire timeout → `PoolTimedOut` →
/// the runs failed and the rows ended `index_status = 'error'`. After
/// the fix the run-scoped lock rides a dedicated NON-POOLED connection
/// (opened per run from `database_url`, released when the connection
/// drops at run end), so the four slots stay available for intra-run
/// checkouts and this exact production shape must complete — this test
/// fails if the lock ever moves back onto a pool slot.
#[tokio::test]
async fn index_bulk_run_on_bg_shaped_pool_completes() {
    let Some((pool, _guard)) = pool_or_skip().await else {
        return;
    };
    zimservice::db::migrate::run_migrations(&pool)
        .await
        .expect("migrations");

    // The production background-pool shape on the same DSN the shared
    // pool connected to (same resolution as `pool_or_skip`): capped at
    // `BG_POOL_MAX_CONNECTIONS` (4 slots), `min_connections = 0`, the
    // same 10 s `acquire_timeout` the production bg pool carries.
    let dsn = std::env::var("DATABASE_URL").unwrap_or_else(|_| DEFAULT_URL.to_string());
    let bg = match sqlx::postgres::PgPoolOptions::new()
        .max_connections(zimservice::db::pool::BG_POOL_MAX_CONNECTIONS)
        .min_connections(0)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&dsn)
        .await
    {
        Ok(p) => p,
        // The shared pool's connect just proved this DSN reachable; a
        // failure here is a transient mid-test infra failure, not a gate
        // failure — record it like the other secondary-pool tests do.
        Err(_) => return skip_midtest("bg pool connect"),
    };

    let names: [String; 4] = [
        "__ibulk1__".into(),
        "__ibulk2__".into(),
        "__ibulk3__".into(),
        "__ibulk4__".into(),
    ];
    let fixture_bytes = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/tiny.zim"
    ))
    .expect("read the fixture ZIM");
    for n in &names {
        zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(n))
            .await
            .unwrap();
        // A pending row the pipeline will ready (same rationale as the
        // targeted test: the pipeline's name-keyed UPDATEs touch EXISTING
        // rows only, and `SELECT id FROM zims WHERE name = $1` errors if
        // the row is absent — so the pending row MUST pre-exist the run).
        zimservice::db::raw::execute(
            &pool,
            "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                              index_status)
             VALUES ($1, 'Bulk ZIM', '/nonexistent/ibulk.zim', $2, now(), 'pending')",
            |q| q.bind(n).bind(fixture_bytes.len() as i64),
        )
        .await
        .unwrap();
    }

    // Four copies of the fixture under one shared tempdir: the bulk run
    // indexes all four in parallel (one spawned run per name, all
    // admitted by the `IndexConcurrency` bundle's four permits).
    let tmp = tempfile::tempdir().expect("tempdir");
    let zim_dir = tmp.path().to_path_buf();
    for n in &names {
        std::fs::write(zim_dir.join(format!("{n}.zim")), &fixture_bytes)
            .expect("write fixture copy");
    }
    let zims = ZimManager::new(zim_dir, pool.clone());
    zims.scan().await.expect("scan stubs the four placed files");

    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    // The production shape under test: `db_bg` is the 4-slot capped pool,
    // NOT the shared suite pool the foreground `db` is.
    let state = assemble_state_with_bg(pool.clone(), bg, settings, zims.clone(), search);

    // The bulk form: an EMPTY body spawns the all-ZIMs run.
    let axum::response::Json(response) = zimservice::serve::handlers::start_indexing(
        axum::extract::State(state),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::body::Bytes::new(),
    )
    .await
    .expect("start_indexing succeeds");
    assert!(response.started, "the bulk run was newly spawned");
    assert_eq!(
        serde_json::to_value(&response.targets).expect("targets serializes"),
        serde_json::json!("all"),
        "the bulk form serializes `targets` as the string \"all\""
    );

    // Poll until ALL FOUR in-memory entries report `ready` (the spawned
    // bulk task's post-run `refresh_from_db` is what flips them). Wall-
    // clock polling on a REAL clock (see the AGENTS.md `start_paused`
    // note about spawned tasks); the 120 s budget is generous for four
    // sixteen-entry fixture runs on a LAN DB under suite load.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let last: Vec<(String, String)> = names
            .iter()
            .map(|n| {
                (
                    n.clone(),
                    zims.get(n)
                        .map(|m| m.index_status.clone())
                        .unwrap_or_else(|| "<missing>".to_string()),
                )
            })
            .collect();
        if last.iter().all(|(_, s)| s == "ready") {
            break;
        }
        if Instant::now() >= deadline {
            panic!(
                "all four in-memory entries must show 'ready' within the budget; \n\
                 last observed (name → status): {last:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // All four DB rows agree (`finalize_zim`'s ready-flip + count).
    for n in &names {
        let (db_status, db_entries): (String, i64) = zimservice::db::raw::fetch_optional(
            &pool,
            "SELECT index_status, indexed_entries FROM zims WHERE name = $1",
            |q| q.bind(n),
        )
        .await
        .unwrap()
        .expect("row present");
        assert_eq!(db_status, "ready", "{n}");
        assert!(
            db_entries > 0,
            "{n}: indexed_entries must count the fixture's article entries"
        );
    }

    // Cleanup (best-effort — the runs wrote real rows into `articles` /
    // `qid_index` under the four scratch ZIM ids; delete them while each
    // `zims` row still exists so the subquery resolves, then the rows
    // themselves. `articles_staging` defensively too — a crashed run
    // could have left rows there).
    for n in &names {
        let _ = zimservice::db::raw::execute(
            &pool,
            "DELETE FROM articles WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
            |q| q.bind(n),
        )
        .await;
        let _ = zimservice::db::raw::execute(
            &pool,
            "DELETE FROM qid_index WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
            |q| q.bind(n),
        )
        .await;
        let _ = zimservice::db::raw::execute(
            &pool,
            "DELETE FROM articles_staging WHERE zim_id = (SELECT id FROM zims WHERE name = $1)",
            |q| q.bind(n),
        )
        .await;
        let _ =
            zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(n))
                .await;
    }
}
