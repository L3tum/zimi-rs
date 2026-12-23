//! Zims domain integration tests.

use super::common::*;

/// `(progress, speed_bps, eta_secs, ratio, up_speed_bps, num_seeds, updated_at)`
type DownloadStatsRow = (
    f32,
    Option<i64>,
    Option<i64>,
    Option<f32>,
    Option<i64>,
    Option<i64>,
    chrono::DateTime<chrono::Utc>,
);

// ── Stub-gap regression: fresh/wiped `zims` table + files on disk ──────────
// `populate_zims` (the production startup order) runs `scan()` BEFORE
// `resync()`, and `scan()` pre-populates the cache with id-less stubs. Before
// the fix, a `resync()` over an unchanged disk early-outed as "no change"
// against those stubs and `persist_to_db` — the only production INSERT into
// `zims` — never ran: the library served id-less stubs forever (0 entries,
// empty search, an empty auto-embed worklist).
#[tokio::test]
async fn resync_persists_unpersisted_stubs_fresh_db() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    const ZIM: &str = "__itest_stubpersist__";
    let tmp = std::env::temp_dir().join(format!(
        "zimservice-stubpersist-itest-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).expect("create temp fixture dir");
    std::fs::copy(
        std::path::Path::new(FIXTURES_DIR).join("tiny.zim"),
        tmp.join(format!("{ZIM}.zim")),
    )
    .expect("copy fixture ZIM");

    // Wipe the row: simulate a fresh (or wiped) `zims` table.
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(ZIM))
        .await
        .unwrap();

    let zims = ZimManager::new(tmp.clone(), pool.clone());
    // The production startup order (populate_zims): scan() pre-populates
    // id-less stubs, load_from_db() finds nothing for our wiped name…
    zims.scan().await.expect("scan");
    zims.load_from_db().await.expect("load_from_db");
    assert_eq!(
        zims.get(ZIM).unwrap().id,
        None,
        "precondition: the cache holds an unpersisted stub"
    );

    // …and resync() must still persist the stub (the pre-fix no-op).
    let report = zims
        .resync()
        .await
        .expect("resync must persist stubs, not no-op");
    assert!(
        report.iter().any(|r| r.starts_with(ZIM)),
        "resync report must list the persisted stub: {report:?}"
    );

    // The row exists and the cache carries the DB id back.
    let id: Option<i32> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT id FROM zims WHERE name = $1",
        |q| q.bind(ZIM),
    )
    .await
    .unwrap();
    assert!(id.is_some(), "the zims row must exist after resync");
    assert_eq!(
        zims.get(ZIM).unwrap().id,
        id,
        "the cache must carry the persisted id"
    );

    // A second resync with an unchanged disk + persisted rows is a no-op
    // (no re-persist, empty report) — pins the once-per-file upsert.
    let report2 = zims.resync().await.expect("second resync");
    assert!(
        report2.is_empty(),
        "second resync must be a no-op: {report2:?}"
    );

    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(ZIM))
        .await
        .unwrap();
    let _ = std::fs::remove_dir_all(&tmp);
}

// ── T7: DB-backed MCP happy paths ─────────────────────────────────────────
// All nine tools driven against the seeded fixture ZIM, asserting the
// success envelope shape and a non-empty result. Skipped when DB
// unreachable.
#[tokio::test]
async fn mcp_tools_db_backed() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    // Dedicated fixture ZIM so this test's inserts/deletes can't collide
    // with `smoke_search_suggest_random_on_seed`'s `__itest__` rows (the
    // suite runs with the default parallel `--test-threads` — disjoint
    // fixtures, not a thread pin, keep parallel runs safe). The ZIM is a
    // copy of the committed `tiny.zim` under a temp dir: `resync` populates
    // the in-memory cache + zims row, so the ZIM-first read tools (`read`,
    // `get_chunks`, `deep_search` auto-read) hit a REAL readable archive.
    const ZIM: &str = "__itest_mcp__";
    const ZIM_DE: &str = "__itest_mcp_de__";
    const COLL: &str = "__itest_mcp_coll__";
    let tmp = std::env::temp_dir().join(format!("zimservice-mcp-itest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).expect("create temp fixture dir");
    std::fs::copy(
        std::path::Path::new(FIXTURES_DIR).join("tiny.zim"),
        tmp.join(format!("{ZIM}.zim")),
    )
    .expect("copy fixture ZIM");

    zimservice::db::raw::execute(&pool, "DELETE FROM collections WHERE name = $1", |q| {
        q.bind(COLL)
    })
    .await
    .unwrap();
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(ZIM).bind(ZIM_DE)
    })
    .await
    .unwrap();

    let zims = ZimManager::new(tmp.clone(), pool.clone());
    zims.resync().await.expect("resync of the temp fixture dir");
    assert!(
        zims.get(ZIM).is_some(),
        "resync must cache the fixture ZIM {ZIM}"
    );

    // Seed article rows (after the resync'd zims row exists). The first
    // article uses the fixture archive's real entry path `main.html` so the
    // ZIM-first read tools return live archive content; a (de-) ZIM shares
    // Q-ID 42 with it for the cross-language tool.
    {
        for (path, title, preview, vec_) in [
            (
                "main.html",
                "Alpine",
                "The Alps are mountains.",
                "alpine peaks europe",
            ),
            (
                "A/Baltic",
                "Baltic Sea",
                "The Baltic is a sea.",
                "baltic sea",
            ),
            (
                "A/Andes",
                "Andes",
                "The Andes are mountains in South America.",
                "andes mountains south america",
            ),
        ] {
            zimservice::db::raw::execute(
                &pool,
                "INSERT INTO articles (zim_id, path, title, content_preview, search_vector) \
                 VALUES ((SELECT id FROM zims WHERE name = $1), $2, $3, $4, to_tsvector('simple', \
                 $5))",
                |q| q.bind(ZIM).bind(path).bind(title).bind(preview).bind(vec_),
            )
            .await
            .unwrap();
        }
        zimservice::db::raw::execute(
            &pool,
            "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime, language,
                           index_status, indexed_entries, article_count)
         VALUES ($1, $1, $1, 0, now(), 'de', 'ready', 1, 1)",
            |q| q.bind(ZIM_DE),
        )
        .await
        .unwrap();
        zimservice::db::raw::execute(
            &pool,
            "INSERT INTO qid_index (zim_id, path, qid) VALUES 
             ((SELECT id FROM zims WHERE name = $1), 'main.html', 42), 
             ((SELECT id FROM zims WHERE name = $2), 'A/Alpen', 42)",
            |q| q.bind(ZIM).bind(ZIM_DE),
        )
        .await
        .unwrap();
        zimservice::db::raw::execute(
            &pool,
            "INSERT INTO collections (name, label, zim_ids, is_favorite) \
             VALUES ($1, $2, ARRAY[(SELECT id FROM zims WHERE name = $3)], true)",
            |q| q.bind(COLL).bind("MCP fixture collection").bind(ZIM),
        )
        .await
        .unwrap();
    }

    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    let state = assemble_state(pool.clone(), settings.clone(), zims, search);

    // 1. search → envelope with results array.
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "search",
        &serde_json::json!({"query": "alpine", "zim": ZIM}),
    )
    .await
    .expect("mcp search");
    assert!(
        res.get("content")
            .and_then(|c| c.get(0))
            .and_then(|c| c.get("text"))
            .is_some(),
        "search envelope should have content[0].text"
    );
    let text = res["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("Alpine"),
        "search result should mention Alpine: {text}"
    );

    // 2. random → envelope with an article.
    let res =
        zimservice::testing::mcp_call_tool(&state, "random", &serde_json::json!({"zim": ZIM}))
            .await
            .expect("mcp random");
    let text = &res["content"][0]["text"];
    assert!(text.as_str().is_some(), "random should return article text");
    let body: serde_json::Value = serde_json::from_str(text.as_str().unwrap()).unwrap();
    assert!(body.get("title").is_some(), "random article has title");
    assert!(body.get("path").is_some(), "random article has path");

    // 3. suggest → envelope with suggestions.
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "suggest",
        &serde_json::json!({"query": "alp", "zim": ZIM}),
    )
    .await
    .expect("mcp suggest");
    let text = &res["content"][0]["text"];
    let sugg: serde_json::Value = serde_json::from_str(text.as_str().unwrap()).unwrap();
    assert!(
        sugg["suggestions"].is_array(),
        "suggest payload is {{suggestions: [...]}}"
    );
    assert!(
        !sugg["suggestions"].as_array().unwrap().is_empty(),
        "suggest should have at least one hit"
    );

    // 4. list_sources → envelope with ZIM list.
    let res = zimservice::testing::mcp_call_tool(&state, "list_sources", &serde_json::json!({}))
        .await
        .expect("mcp list_sources");
    let text = &res["content"][0]["text"];
    let sources: serde_json::Value = serde_json::from_str(text.as_str().unwrap()).unwrap();
    assert!(
        sources["sources"].is_array(),
        "list_sources payload is {{sources: [...]}}"
    );

    // 5. read → live archive content (ZIM-first; no DB fallback involved).
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "read",
        &serde_json::json!({"zim": ZIM, "path": "main.html"}),
    )
    .await
    .expect("mcp read");
    let text = res["content"][0]["text"].as_str().unwrap();
    let body: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(body["path"], "main.html");
    assert!(
        body["content"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "read must return live archive text: {body}"
    );

    // 6. get_chunks → RAG-ready chunks of the same article.
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "get_chunks",
        &serde_json::json!({"zim": ZIM, "path": "main.html", "size": 200, "overlap": 20}),
    )
    .await
    .expect("mcp get_chunks");
    let body: serde_json::Value =
        serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(
        body["chunk_count"].as_u64().is_some_and(|n| n >= 1),
        "get_chunks must yield at least one chunk: {body}"
    );
    assert!(body["chunks"].is_array());

    // 7. deep_search → search + auto-read of the top results.
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "deep_search",
        &serde_json::json!({"query": "alpine", "zim": ZIM}),
    )
    .await
    .expect("mcp deep_search");
    let body: serde_json::Value =
        serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(
        body["count"].as_u64().is_some_and(|n| n >= 1),
        "deep_search must return at least one article: {body}"
    );
    assert_eq!(body["articles"][0]["path"], "main.html");
    assert!(
        body["articles"][0]["content"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "deep_search must auto-read the top article: {body}"
    );

    // 8. article_languages → cross-language hits via the Q-ID index.
    let res = zimservice::testing::mcp_call_tool(
        &state,
        "article_languages",
        &serde_json::json!({"zim": ZIM, "path": "main.html"}),
    )
    .await
    .expect("mcp article_languages");
    let body: serde_json::Value =
        serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["qid"], "Q42");
    let langs = body["languages"].as_array().expect("languages array");
    assert_eq!(langs.len(), 1, "exactly one other-language hit: {body}");
    assert_eq!(langs[0]["zim"], ZIM_DE);
    assert_eq!(langs[0]["path"], "A/Alpen");

    // 9. list_collections → JSON-string envelope with the seeded collection.
    let res =
        zimservice::testing::mcp_call_tool(&state, "list_collections", &serde_json::json!({}))
            .await
            .expect("mcp list_collections");
    let body: serde_json::Value =
        serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
    let colls = body["collections"].as_array().expect("collections array");
    assert!(
        colls.iter().any(|c| c["name"] == COLL),
        "list_collections must include the seeded collection: {body}"
    );

    // Cleanup.
    zimservice::db::raw::execute(&pool, "DELETE FROM collections WHERE name = $1", |q| {
        q.bind(COLL)
    })
    .await
    .unwrap();
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name IN ($1, $2)", |q| {
        q.bind(ZIM).bind(ZIM_DE)
    })
    .await
    .unwrap();
    let _ = std::fs::remove_dir_all(&tmp);
}

// ── T8: SettingsCache update success path ─────────────────────────────────
// H3 regression: an unauthenticated PUT /settings returns a 200 for a
// non-sensitive key, but the response's topology keys must be redacted (the
// write path must not leak the internal qB/embed URLs that GET already hides).
#[tokio::test]
async fn put_settings_unauthenticated_response_redacts_topology() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    // Seed a topology key so the unauthenticated response has something to
    // redact. Captured so we can restore it on cleanup.
    let original: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::text FROM settings WHERE key = $1",
        |q| q.bind("torrent.url"),
    )
    .await
    .ok()
    .flatten();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO settings (key, value) VALUES ('torrent.url', $1)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        |q| q.bind(serde_json::json!("http://qb-host:8080")),
    )
    .await
    .unwrap();

    let state = live_state(pool.clone()).await;

    let res = zimservice::serve::handlers::put_settings(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::http::HeaderMap::new(),
        axum::Json(serde_json::json!({"search.max_limit": 25})),
    )
    .await
    .expect("put_settings");
    assert_eq!(res.updated, 1, "one non-sensitive key updated");
    assert!(
        res.errors.as_array().map(|a| a.is_empty()).unwrap_or(false),
        "no errors expected: {:?}",
        res.errors
    );
    assert_eq!(
        res.settings["torrent"]["url"]["value"],
        serde_json::json!("[redacted]"),
        "unauthenticated response must redact topology"
    );

    // Restore torrent.url to its prior value (usually the empty seed).
    match original {
        Some(v) => zimservice::db::raw::execute(
            &pool,
            "UPDATE settings SET value = $1::jsonb WHERE key = 'torrent.url'",
            |q| q.bind(v),
        )
        .await
        .unwrap(),
        None => zimservice::db::raw::execute(
            &pool,
            "DELETE FROM settings WHERE key = 'torrent.url'",
            |q| q,
        )
        .await
        .unwrap(),
    };
}

// ── T8: SettingsCache update success path ─────────────────────────────────
// Validates the full write-through: update → DB row changed + in-memory
// cache reflects the new value + reload() round-trips.
#[tokio::test]
async fn settings_update_roundtrip() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");

    // 1) Config-only key is rejected (nothing reaches the DB).
    let mut host_updates = HashMap::new();
    host_updates.insert("general.host".to_string(), serde_json::json!("127.0.0.1"));
    let host_errors = settings
        .update(&host_updates, true)
        .await
        .expect("update returns Ok with per-key errors");
    assert!(
        host_errors
            .iter()
            .any(|e| e.contains("set via environment at startup")),
        "general.host should be rejected as config-only: {host_errors:?}"
    );

    // 2) A mutable key writes through: no errors, cache updated, DB row
    //    changed, reload() round-trips.
    let mut updates = HashMap::new();
    updates.insert(
        "embedding.model".to_string(),
        serde_json::json!("itest-model"),
    );
    let model_errors = settings.update(&updates, true).await.expect("update");
    assert!(
        model_errors.is_empty(),
        "no errors expected: {model_errors:?}"
    );
    assert_eq!(
        settings.get("embedding.model").unwrap(),
        serde_json::json!("itest-model")
    );
    {
        let val: String = zimservice::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT value::text FROM settings WHERE key = $1",
            |q| q.bind("embedding.model"),
        )
        .await
        .unwrap()
        .expect("row present");
        assert_eq!(val, "\"itest-model\"");
    }
    settings.reload().await.expect("reload");
    assert_eq!(
        settings.get("embedding.model").unwrap(),
        serde_json::json!("itest-model")
    );

    // 3) API-immutable key is rejected even when otherwise well-formed.
    let mut locked = HashMap::new();
    locked.insert("access.mode".to_string(), serde_json::json!("password"));
    let locked_errors = settings
        .update(&locked, true)
        .await
        .expect("update (may have errors)");
    assert!(
        locked_errors
            .iter()
            .any(|e| e.contains("not changeable via API")),
        "access.mode should be rejected as API-immutable: {locked_errors:?}"
    );

    // 4) Cleanup: drop the seeded row so the next reload falls back to the
    //    seed default (leaves the dev DB as we found it).
    zimservice::db::raw::execute(&pool, "DELETE FROM settings WHERE key = $1", |q| {
        q.bind("embedding.model")
    })
    .await
    .unwrap();
}

// ── B1.2: random article must respect the ZIM filter ────────────────────
// Regression test: the forward/backward index seeks used to carry no ZIM
// filter, so `?zim=A` could return an article from ZIM B.
#[tokio::test]
async fn random_article_respects_zim_filter() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const ZIM_A: &str = "__itest_rand__";
    const ZIM_B: &str = "__itest_rand2__";
    for name in [ZIM_A, ZIM_B] {
        zimservice::db::raw::execute(
            &pool,
            "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                               index_status, indexed_entries, article_count)
             VALUES ($1, $1, $1, 0, now(), 'ready', 5, 5)",
            |q| q.bind(name),
        )
        .await
        .unwrap();
        // Single no-bind execute: Postgres splits the script server-side
        // (simple query protocol) — the same path the migration runner uses.
        zimservice::db::raw::execute(
            &pool,
            &format!(
                "INSERT INTO articles (zim_id, path, title, content_preview, search_vector) \
            VALUES
             ((SELECT id FROM zims WHERE name='{name}'), 'A/a1', 'Rand {name} 1', 'x', \
            to_tsvector('simple','rand')),
             ((SELECT id FROM zims WHERE name='{name}'), 'A/a2', 'Rand {name} 2', 'x', \
            to_tsvector('simple','rand')),
             ((SELECT id FROM zims WHERE name='{name}'), 'A/a3', 'Rand {name} 3', 'x', \
            to_tsvector('simple','rand')),
             ((SELECT id FROM zims WHERE name='{name}'), 'A/a4', 'Rand {name} 4', 'x', \
            to_tsvector('simple','rand')),
             ((SELECT id FROM zims WHERE name='{name}'), 'A/a5', 'Rand {name} 5', 'x', \
            to_tsvector('simple','rand'))"
            ),
            |q| q,
        )
        .await
        .unwrap();
    }
    // Sanity: ZIM_B articles exist, so an unfiltered seek would find them.
    {
        let n: i64 = zimservice::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT count(*) FROM articles a JOIN zims z ON z.id=a.zim_id WHERE z.name=$1",
            |q| q.bind(ZIM_B),
        )
        .await
        .unwrap()
        .expect("row present");
        assert_eq!(
            n, 5,
            "ZIM_B must have 5 articles for the regression to bite"
        );
    }
    // 20 scoped draws — every result must come from ZIM_A.
    for i in 0..20 {
        let art =
            match zimservice::db::random_article::fetch_random_article(&pool, Some(ZIM_A)).await {
                Ok(a) => a,
                Err(e) => {
                    cleanup_rand(&pool, ZIM_A, ZIM_B).await;
                    panic!("draw {i}: {e}")
                }
            };
        assert_eq!(
            art.zim, ZIM_A,
            "draw {i}: scoped to {ZIM_A} but got {}",
            art.zim
        );
    }
    // 20 unfiltered draws — hermetic guard. Unfiltered mode samples the
    // GLOBAL id range by design: a populated DB may contain other ZIMs, so we
    // cannot claim membership in {ZIM_A, ZIM_B} (the old assertion was the
    // original failure condition). We only assert each result is a real, live
    // article row (its id exists and its `zim` resolves to its `zim_id`). The
    // scoped-draws block above is the actual filter regression guard.
    for i in 0..20 {
        let art = match zimservice::db::random_article::fetch_random_article(&pool, None).await {
            Ok(a) => a,
            Err(e) => {
                cleanup_rand(&pool, ZIM_A, ZIM_B).await;
                panic!("draw {i}: {e}")
            }
        };
        let exists: bool = zimservice::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT EXISTS (SELECT 1 FROM articles a
                 JOIN zims z ON z.id = a.zim_id
                 WHERE a.id = $1 AND z.name = $2)",
            |q| q.bind(art.id).bind(art.zim.as_str()),
        )
        .await
        .unwrap()
        .expect("row present");
        assert!(
            exists,
            "unfiltered draw {i} is not a live article row: id={} zim={}",
            art.id, art.zim
        );
    }
    cleanup_rand(&pool, ZIM_A, ZIM_B).await;
}

/// B1.2 cleanup: drop both seeded ZIMs (and their articles). A free
/// `async fn` (not a closure) so it borrows the pool and can be called
/// repeatedly without moving it.
async fn cleanup_rand(pool: &Pool, zim_a: &str, zim_b: &str) {
    zimservice::db::raw::execute(
        pool,
        "DELETE FROM articles WHERE zim_id IN (SELECT id FROM zims WHERE name IN ($1,$2))",
        |q| q.bind(zim_a).bind(zim_b),
    )
    .await
    .unwrap();
    zimservice::db::raw::execute(pool, "DELETE FROM zims WHERE name IN ($1,$2)", |q| {
        q.bind(zim_a).bind(zim_b)
    })
    .await
    .unwrap();
}

// ── B1.3: `.zim` detection must strip query *and* fragment ───────────────
// Regression: the SQL predicate `split_part(url, '?', 1)` left `#fragment`
// in the path, so `...file.zim#frag` was not recognised as a direct download.
#[tokio::test]
async fn direct_zim_fragment() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const ZIM: &str = "__itest_frag__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(ZIM))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                           index_status, indexed_entries, article_count)
         VALUES ($1, $1, $1, 0, now(), 'ready', 3, 3)",
        |q| q.bind(ZIM),
    )
    .await
    .unwrap();
    let cases = [
        // (url, should be a direct .zim row)
        ("https://x/file.zim#frag", true),
        ("https://x/FILE.ZIM?token=1#frag", true),
        ("https://x/file.txt#frag", false),
        ("https://x/file.zim.txt#frag", false),
    ];
    for (url, expected) in cases {
        // TEST-13: use the production ZIM_URL_PREDICATE constant so the test
        // actually verifies parity with production code (previously the SQL
        // was inlined here and could drift).
        let sql = format!(
            "SELECT 1 WHERE {} LIKE '%.zim'",
            zimservice::torrent::poller::ZIM_URL_PREDICATE.replace("url", "$1")
        );
        let row: Option<i32> =
            zimservice::db::raw::fetch_scalar_optional(&pool, &sql, |q| q.bind(url))
                .await
                .unwrap();
        assert_eq!(
            row.is_some(),
            expected,
            "SQL predicate disagrees with Rust is_direct_zim_url for {url}"
        );
    }
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(ZIM))
        .await
        .unwrap();
}

/// BUG-3 (migration 011): an ACTIVE row for a given `name` blocks another
/// active row with the same name — even a different URL — because the direct
/// `.part` file is `{name}.part` and must have one owner. Terminal statuses
/// do not block, and a distinct name never conflicts.
#[tokio::test]
async fn enqueue_rejects_same_name_active_row() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    zimservice::db::raw::execute(
        &pool,
        "DELETE FROM downloads WHERE name LIKE 'itest_dup%' OR name = 'itest_other.zim'",
        |q| q,
    )
    .await
    .unwrap();

    // First queued row for the name.
    let id = insert_download(
        &pool,
        "itest_dup.zim",
        "http://testhost:1/dup.zim",
        "queued",
    )
    .await
    .unwrap();
    // Same name, DIFFERENT url → 23505 from uq_downloads_active_name (003
    // alone would not fire: the URLs differ).
    let err = insert_download(
        &pool,
        "itest_dup.zim",
        "http://testhost:2/dup.zim",
        "downloading",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &err,
            zimservice::error::Error::Database(e)
                if e.as_database_error()
                    .is_some_and(|d| d.code().as_deref() == Some("23505"))
        ),
        "same-name active row must be rejected by 011, got: {err:?}"
    );
    // Terminal rows do not block a new active row for the same name…
    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE id = $1", |q| q.bind(id))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO downloads (name, url, status) VALUES ('itest_dup.zim', \
        'http://testhost:1/done.zim', 'complete')",
        |q| q,
    )
    .await
    .unwrap();
    let _id2 = insert_download(
        &pool,
        "itest_dup.zim",
        "http://testhost:1/dup.zim",
        "queued",
    )
    .await
    .unwrap();
    // …and a distinct name never conflicts.
    let _id3 = insert_download(
        &pool,
        "itest_other.zim",
        "http://testhost:3/other.zim",
        "queued",
    )
    .await
    .unwrap();

    zimservice::db::raw::execute(
        &pool,
        "DELETE FROM downloads WHERE name LIKE 'itest_dup%' OR name = 'itest_other.zim'",
        |q| q,
    )
    .await
    .unwrap();
}

/// BUG-16c (CI-DB): cancelling a `complete` row is a 409 (the row exists but
/// is not cancellable), while a non-existent id is a 404. An active row is
/// cancelled normally (200).
#[tokio::test]
async fn cancel_download_non_cancellable_is_409() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    use zimservice::serve::handlers::cancel_download;
    let state = live_state(pool.clone()).await;

    let complete_id = insert_download(
        &pool,
        "itest_cancel_done.zim",
        "http://testhost:9/done.zim",
        "complete",
    )
    .await
    .expect("insert complete row");
    let queued_id = insert_download(
        &pool,
        "itest_cancel_q.zim",
        "http://testhost:9/q.zim",
        "queued",
    )
    .await
    .expect("insert queued row");

    // Terminal (complete) row → 409 Conflict.
    let err = cancel_download(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(complete_id),
    )
    .await
    .expect_err("a complete row is not cancellable");
    assert!(
        matches!(
            err,
            zimservice::error::Error::Conflict(ref m)
                if m == &format!("download {complete_id} is not cancellable (status: complete)")
        ),
        "expected 409 Conflict, got: {err:?}"
    );

    // Non-existent id → 404 NotFound.
    let missing = cancel_download(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(9_999_999),
    )
    .await
    .expect_err("a missing id is not found");
    assert!(
        matches!(
            missing,
            zimservice::error::Error::NotFound(ref m) if m.contains("not found")
        ),
        "expected 404 NotFound, got: {missing:?}"
    );

    // Active (queued) row → 200 cancelled.
    let res = cancel_download(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(queued_id),
    )
    .await
    .expect("an active row cancels fine");
    assert_eq!(res.0.id, queued_id);

    zimservice::db::raw::execute(
        &pool,
        "DELETE FROM downloads WHERE name IN ('itest_cancel_done.zim', 'itest_cancel_q.zim')",
        |q| q,
    )
    .await
    .unwrap();
}

/// Two concurrent inserts of the same URL with an *active* status race the
/// `idx_downloads_active_url` partial unique index: exactly one succeeds, the
/// other fails with SQLSTATE 23505 (the same `error.rs` mapping the API uses
/// to surface 409).
#[tokio::test]
async fn active_download_unique_race() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_race__";
    const URL: &str = "http://seed.example/__itest_race__.zim";
    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| {
        q.bind(URL)
    })
    .await
    .unwrap();

    let (r1, r2) = tokio::join!(
        insert_download(&pool, NAME, URL, "queued"),
        insert_download(&pool, NAME, URL, "queued"),
    );

    // Exactly one succeeds.
    let (winner, loser_err) = match (r1, r2) {
        (Ok(a), Ok(b)) => panic!("both inserts must not succeed: {a} {b}"),
        (Ok(a), Err(e)) => (a, e),
        (Err(e), Ok(b)) => (b, e),
        (Err(a), Err(b)) => panic!("both inserts failed: {a} {b}"),
    };
    assert!(winner > 0, "winner should have an id");

    // Loser: unique_violation (SQLSTATE 23505).
    let sqlx_err = match &loser_err {
        zimservice::error::Error::Database(e) => e,
        other => panic!("loser must be a Postgres error, got: {other:?}"),
    };
    let db_err = sqlx_err
        .as_database_error()
        .expect("loser must be a Postgres error");
    assert_eq!(
        db_err.code().as_deref(),
        Some("23505"),
        "expected 23505, got: {:?}",
        db_err.code()
    );

    // Exactly one active row remains.
    let n: i64 = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT count(*) FROM downloads WHERE url = $1 AND status IN ('queued','downloading')",
        |q| q.bind(URL),
    )
    .await
    .unwrap()
    .expect("row present");
    assert_eq!(n, 1, "exactly one active row should remain");

    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| {
        q.bind(URL)
    })
    .await
    .unwrap();
}

/// PERF 5 (was M-poller-n1 / PONY-S4): the batched stats flush writes every
/// changed row in a single `UPDATE … FROM unnest(…)` statement (all stats +
/// `updated_at` advanced) and leaves a no-change row untouched (its
/// `updated_at` is not bumped, so the missing-torrent grace clock keeps
/// counting on it).
#[tokio::test]
async fn stats_update_writes_changed_only() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const TAG: &str = "__itest_batch__";
    let urls = [
        format!("http://seed.example/{TAG}_a.zim"),
        format!("http://seed.example/{TAG}_b.zim"),
        format!("http://seed.example/{TAG}_c.zim"),
    ];

    // Clean up leftovers, seed three `downloading` rows (id ascending).
    for u in urls.iter().map(|s| s.as_str()) {
        zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(u))
            .await
            .unwrap();
    }
    let ids = [
        insert_download(&pool, &format!("{TAG}_a"), &urls[0], "downloading")
            .await
            .unwrap(),
        insert_download(&pool, &format!("{TAG}_b"), &urls[1], "downloading")
            .await
            .unwrap(),
        insert_download(&pool, &format!("{TAG}_c"), &urls[2], "downloading")
            .await
            .unwrap(),
    ];

    // Record each row's pre-update `updated_at` (ordered by id).
    let before: Vec<chrono::DateTime<chrono::Utc>> = zimservice::db::raw::fetch_scalar_all(
        &pool,
        "SELECT updated_at FROM downloads WHERE id IN ($1, $2, $3) ORDER BY id",
        |q| q.bind(ids[0]).bind(ids[1]).bind(ids[2]),
    )
    .await
    .unwrap();

    // Rows 0 and 1 changed; row 2 did not → omit it from the batch.
    let changed: Vec<zimservice::torrent::poller::StatsRow> = vec![
        (ids[0], 0.42f32, 102_400, Some(3600), Some(1.25), 40_960, 7),
        (ids[1], 0.75f32, 0, None, Some(2.0), 0, 3),
    ];
    zimservice::torrent::poller::apply_stats_batch(&pool, &changed)
        .await
        .unwrap();

    for (i, id) in ids.iter().enumerate() {
        let (progress, speed_bps, eta_secs, ratio, up_speed_bps, num_seeds, updated):
            DownloadStatsRow =
            zimservice::db::raw::fetch_optional(
                &pool,
                "SELECT progress, speed_bps, eta_secs, ratio, up_speed_bps, num_seeds, updated_at \
                 FROM downloads WHERE id = $1",
                |q| q.bind(id),
            )
            .await
            .unwrap()
            .expect("row present");

        if i < 2 {
            let (_, np, ns, ne, nr, nu, nn) = changed[i];
            assert_eq!(progress, np, "row {i} progress");
            assert_eq!(speed_bps, Some(ns), "row {i} speed_bps");
            assert_eq!(eta_secs, ne, "row {i} eta_secs");
            assert_eq!(ratio, nr, "row {i} ratio");
            assert_eq!(up_speed_bps, Some(nu), "row {i} up_speed_bps");
            assert_eq!(num_seeds, Some(nn), "row {i} num_seeds");
            assert!(updated >= before[i], "row {i} updated_at advanced");
        } else {
            // Untouched: still the seeded defaults (progress 0.0, NULL stats)
            // and the exact same `updated_at` (no write touched it).
            assert_eq!(progress, 0.0, "row 2 progress unchanged");
            assert_eq!(speed_bps, None, "row 2 speed_bps still NULL");
            assert_eq!(num_seeds, None, "row 2 num_seeds still NULL");
            assert_eq!(updated, before[2], "row 2 updated_at unchanged");
        }
    }

    // Clean up.
    for u in urls.iter().map(|s| s.as_str()) {
        zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| q.bind(u))
            .await
            .unwrap();
    }
}

/// `seeding` is deliberately *not* in the 003 partial index, so two seeding
/// rows with the same URL coexist (no false re-download block while seeding),
/// and the 006 seeding columns round-trip.
#[tokio::test]
async fn seeding_rows_not_constrained_and_visible() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_race_seed__";
    const URL: &str = "http://seed.example/__itest_race_seed__.zim";
    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| {
        q.bind(URL)
    })
    .await
    .unwrap();

    // (a) Two seeding rows, same URL — both insert (no false 23505).
    let a = insert_download(&pool, NAME, URL, "seeding")
        .await
        .expect("first seeding row");
    let b = insert_download(&pool, NAME, URL, "seeding")
        .await
        .expect("second seeding row");
    assert_ne!(a, b, "two distinct seeding rows");

    // (b) Seeding columns (006) round-trip.
    zimservice::db::raw::execute(
        &pool,
        "UPDATE downloads SET ratio = 2.5, up_speed_bps = 1024, num_seeds = 7 WHERE id = $1",
        |q| q.bind(a),
    )
    .await
    .unwrap();
    let (ratio, up_speed_bps, num_seeds): (f32, Option<i64>, Option<i64>) =
        zimservice::db::raw::fetch_optional(
            &pool,
            "SELECT ratio, up_speed_bps, num_seeds FROM downloads WHERE id = $1",
            |q| q.bind(a),
        )
        .await
        .unwrap()
        .expect("row present");
    assert!((ratio - 2.5).abs() < f32::EPSILON);
    assert_eq!(up_speed_bps, Some(1024));
    assert_eq!(num_seeds, Some(7));

    zimservice::db::raw::execute(&pool, "DELETE FROM downloads WHERE url = $1", |q| {
        q.bind(URL)
    })
    .await
    .unwrap();
}

/// `collections` CRUD happy path: create → appears in list → delete → absent.
/// Pure DB against a live pool.
#[tokio::test]
async fn collections_crud() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_coll__";
    const NAME2: &str = "__itest_coll2__";
    const LABEL: &str = "ITest Coll";
    const MEMBER: &str = "__itest_coll_member__";
    zimservice::db::raw::execute(
        &pool,
        "DELETE FROM collections WHERE name IN ($1, $2)",
        |q| q.bind(NAME).bind(NAME2),
    )
    .await
    .unwrap();
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| {
        q.bind(MEMBER)
    })
    .await
    .unwrap();

    let state = live_state(pool.clone()).await;
    use zimservice::serve::handlers::{
        create_collection, delete_collection, list_collections, update_collection,
        CreateCollectionBody, UpdateCollectionBody,
    };

    // Create.
    let (_, created) = create_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Json(CreateCollectionBody {
            name: NAME.into(),
            label: LABEL.into(),
            zim_names: vec![],
            is_favorite: false,
        }),
    )
    .await
    .expect("create");
    let id = created.id;
    assert!(id > 0);

    // Appears in the list.
    let list = list_collections(axum::extract::State(state.clone()))
        .await
        .expect("list");
    assert!(
        list.collections
            .iter()
            .any(|c| c.id == id && c.name == NAME),
        "created collection should be listed"
    );

    // BUG-9: a second create with the same name → 23505 pre-mapped to a
    // domain-specific Conflict message.
    let dup = create_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Json(CreateCollectionBody {
            name: NAME.into(),
            label: LABEL.into(),
            zim_names: vec![],
            is_favorite: false,
        }),
    )
    .await
    .expect_err("duplicate name must conflict");
    assert!(
        matches!(
            dup,
            zimservice::error::Error::Conflict(ref m) if m == "collection '__itest_coll__' \
            already exists"
        ),
        "expected a duplicate-name Conflict, got: {dup:?}"
    );

    // H1 (2026-09 review): PUT /collections/{id} — the DB layer dispatches
    // over 16 combinations of 4 optional fields; exercise single-field and
    // multi-field round-trips, duplicate-name 23505, unknown-id 404 and the
    // empty-body 400 so a bind-order or SQL typo in any arm is visible.
    const MEMBER_ZIM_SQL: &str = "INSERT INTO zims (name, display_title, file_path, file_size, \
    file_mtime,
                           index_status, indexed_entries, article_count)
         VALUES ($1, $1, $1, 0, now(), 'ready', 1, 1)";

    // Single-field: label only (name must be untouched).
    let _ = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: Some("It L2".into()),
            zim_names: None,
            is_favorite: None,
        }),
    )
    .await
    .expect("put label only");
    let c = get_collection(&state, id).await;
    assert_eq!(c.label, "It L2", "label-only update sets label");
    assert_eq!(c.name, NAME, "label-only update must not touch name");

    // Single-field: is_favorite only.
    let _ = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: None,
            zim_names: None,
            is_favorite: Some(true),
        }),
    )
    .await
    .expect("put favorite only");
    assert!(
        get_collection(&state, id).await.is_favorite,
        "favorite-only update sets flag"
    );
    assert_eq!(
        get_collection(&state, id).await.label,
        "It L2",
        "favorite-only keeps label"
    );

    // Single-field: zim_names only (member ZIM row seeded).
    zimservice::db::raw::execute(&pool, MEMBER_ZIM_SQL, |q| q.bind(MEMBER))
        .await
        .unwrap();
    // Mirror startup: the handler resolves zim names against the in-memory
    // registry (not the DB), and `live_state`'s manager starts empty —
    // reload it from the DB so the freshly seeded member is resolvable.
    state
        .zims
        .load_from_db()
        .await
        .expect("load_from_db after seeding the member");
    let _ = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: None,
            zim_names: Some(vec![MEMBER.into()]),
            is_favorite: None,
        }),
    )
    .await
    .expect("put zim_names only");
    let c = get_collection(&state, id).await;
    assert_eq!(
        c.zim_names,
        vec![MEMBER.to_string()],
        "zim-only update replaces members"
    );

    // Single-field: name only.
    let _ = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: Some(NAME2.into()),
            label: None,
            zim_names: None,
            is_favorite: None,
        }),
    )
    .await
    .expect("put name only");
    let c = get_collection(&state, id).await;
    assert_eq!(c.name, NAME2, "name-only update renames");
    assert_eq!(c.label, "It L2", "name-only update keeps label");

    // Multi-field: all four at once.
    let _ = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: Some(NAME.into()),
            label: Some("It L4".into()),
            zim_names: Some(vec![]),
            is_favorite: Some(false),
        }),
    )
    .await
    .expect("put all four fields");
    let c = get_collection(&state, id).await;
    assert_eq!(c.name, NAME);
    assert_eq!(c.label, "It L4");
    assert!(c.zim_names.is_empty());
    assert!(!c.is_favorite);

    // Duplicate name → 23505 (mapped to 409 at the HTTP layer). Seed a
    // second collection to collide with.
    let (_, _created) = create_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Json(CreateCollectionBody {
            name: NAME2.into(),
            label: "Other".into(),
            zim_names: vec![],
            is_favorite: false,
        }),
    )
    .await
    .expect("create second collection");
    let dup = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: Some(NAME2.into()),
            label: None,
            zim_names: None,
            is_favorite: None,
        }),
    )
    .await
    .expect_err("rename onto an existing name must fail");
    let sqlx_err = match &dup {
        zimservice::error::Error::Database(e) => e,
        other => panic!("expected a Database(23505) error, got: {other:?}"),
    };
    let code = sqlx_err
        .as_database_error()
        .and_then(|d| d.code().map(|c| c.into_owned()));
    assert_eq!(
        code.as_deref(),
        Some("23505"),
        "duplicate name must hit the unique constraint"
    );

    // Unknown id → NotFound (404).
    let nf = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(999_999),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: Some("x".into()),
            zim_names: None,
            is_favorite: None,
        }),
    )
    .await
    .expect_err("unknown id must not succeed");
    assert!(
        matches!(nf, zimservice::error::Error::NotFound(ref m) if m.contains("999999")),
        "expected a NotFound for the unknown id, got: {nf:?}"
    );

    // Empty body → 400 (nothing to update).
    let empty = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: None,
            zim_names: None,
            is_favorite: None,
        }),
    )
    .await
    .expect_err("all-None body must 400");
    assert!(
        matches!(
            empty,
            zimservice::error::Error::InvalidInput(ref m) if m == "nothing to update"
        ),
        "expected 'nothing to update', got: {empty:?}"
    );

    // Unknown member ZIM → 400.
    let badz = update_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
        axum::Json(UpdateCollectionBody {
            name: None,
            label: None,
            zim_names: Some(vec!["no-such-zim-xyz".into()]),
            is_favorite: None,
        }),
    )
    .await
    .expect_err("unknown ZIM name must 400");
    assert!(
        matches!(badz, zimservice::error::Error::InvalidInput(_)),
        "expected InvalidInput for the unknown ZIM, got: {badz:?}"
    );

    // Delete → absent.
    let del = delete_collection(
        axum::extract::State(state.clone()),
        zimservice::serve::middleware::AuditMeta::synthetic("test"),
        axum::extract::Path(id),
    )
    .await
    .expect("delete");
    assert!(del.ok, "delete should report ok");
    let list2 = list_collections(axum::extract::State(state.clone()))
        .await
        .expect("list after delete");
    assert!(
        !list2.collections.iter().any(|c| c.id == id),
        "deleted collection should be absent"
    );
}

/// `collections_crud` helper: fetch one collection by id from the live list.
async fn get_collection(state: &AppState, id: i32) -> zimservice::serve::handlers::Collection {
    let resp = zimservice::serve::handlers::list_collections(axum::extract::State(state.clone()))
        .await
        .expect("list");
    let zimservice::serve::handlers::ListCollectionsResponse { collections } = resp.0;
    collections
        .into_iter()
        .find(|c| c.id == id)
        .expect("collection row")
}

/// Per-ZIM settings writes: an unknown ZIM 404s (NotFound), a live ZIM
/// round-trips both fields, and an explicit `null` resets the category
/// override. DB-gated — `update_zim_settings` writes to the `zims` table
/// (the 0-row concurrent-delete guard is pinned DB-free in
/// `settings::cache::tests::check_zim_update_affected_zero_rows_is_not_found`).
#[tokio::test]
async fn update_zim_settings_roundtrip_and_not_found() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_zimset__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime,
                           index_status, indexed_entries, article_count)
         VALUES ($1, $1, $1, 0, now(), 'ready', 1, 1)",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();

    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");

    // Unknown ZIM → NotFound (the handler maps this to 404).
    let err = settings
        .update_zim_settings(
            "no-such-zim-xyz",
            &serde_json::json!({ "embed_enabled": true }),
        )
        .await
        .expect_err("unknown ZIM must not succeed");
    assert!(
        matches!(
            err,
            zimservice::error::Error::NotFound(ref m) if m.contains("no-such-zim-xyz")
        ),
        "expected NotFound, got: {err:?}"
    );

    // Happy path: both fields update in one transaction.
    settings
        .update_zim_settings(
            NAME,
            &serde_json::json!({ "embed_enabled": false, "category": "itest" }),
        )
        .await
        .expect("update_zim_settings");
    let (embed_enabled, category): (bool, Option<String>) = zimservice::db::raw::fetch_optional(
        &pool,
        "SELECT embed_enabled, category FROM zims WHERE name = $1",
        |q| q.bind(NAME),
    )
    .await
    .unwrap()
    .expect("row present");
    assert!(!embed_enabled, "embed_enabled must be persisted");
    assert_eq!(
        category.as_deref(),
        Some("itest"),
        "category must be persisted"
    );
    // Read accessor round-trip.
    let got = settings
        .get_zim_settings(NAME)
        .await
        .unwrap()
        .expect("row present");
    assert_eq!(got["embed_enabled"], false);
    assert_eq!(got["category"], "itest");

    // Explicit null resets the override to NULL.
    settings
        .update_zim_settings(NAME, &serde_json::json!({ "category": null }))
        .await
        .expect("category reset");
    let category: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT category FROM zims WHERE name = $1",
        |q| q.bind(NAME),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(category.is_none(), "null must reset the category override");

    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
}

/// DB-gated: producer wiring for the catalog-invalidation channel (2026-12
/// themed review, Architecture H2). `SettingsCache::update_zim_settings`
/// fires `NOTIFY zimservice_catalog` as the **last statement of its
/// transaction**, so Postgres delivers the notification only on commit —
/// a peer process's listener (resync + `refresh_from_db`) converges the
/// new `embed_enabled` / `category` values across processes. This opens a
/// real `LISTEN` session (the same shape as `crate::db::notify`'s
/// dedicated-listener session), applies a per-ZIM settings update through
/// the production API, and asserts the notification arrives. A regression
/// that removes the `NOTIFY` statement (or moves it out of the
/// transaction) keeps every in-process test green — only the peer side
/// diverges — so this is the pin for that wiring. The pipeline producers
/// (`update_zim_status`, the ready/error flips, `set_content_sha256`,
/// catalog-match) share the same `NOTIFY_CATALOG_SQL` constant and fire
/// shape.
#[tokio::test]
async fn update_zim_settings_fires_catalog_invalidation() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__inotifyfire__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime, index_status)
         VALUES ($1, 'Notify stub', '/nonexistent/notif.zim', 1, now(), 'pending')",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();

    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");

    // A `LISTEN` session on the catalog channel (the production listener's
    // shape — `crate::db::notify::spawn_listener`'s dedicated max-1 pool).
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| super::common::DEFAULT_URL.into());
    let mut listener = sqlx::postgres::PgListener::connect(&url)
        .await
        .expect("listener connects");
    sqlx::query("LISTEN zimservice_catalog")
        .execute(&mut listener)
        .await
        .expect("LISTEN accepted");

    settings
        .update_zim_settings(NAME, &serde_json::json!({ "category": "notifytest" }))
        .await
        .expect("update_zim_settings");

    // The notification is delivered on commit — it must arrive promptly.
    // (A notification from any other process on this channel would only
    // make the receipt more likely; the assertion is an existence proof
    // for the wiring, not a count proof.)
    let notification = tokio::time::timeout(std::time::Duration::from_secs(10), listener.recv())
        .await
        .expect("a catalog-channel notification within 10s")
        .expect("recv ok");
    assert_eq!(
        notification.channel(),
        "zimservice_catalog",
        "update_zim_settings's transaction fired the catalog channel"
    );

    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
}

/// Receive one catalog-channel notification within 10s (shared assertion
/// of the repository-fire pins below).
async fn expect_catalog_fire(listener: &mut sqlx::postgres::PgListener, what: &str) {
    let notification = tokio::time::timeout(std::time::Duration::from_secs(10), listener.recv())
        .await
        .unwrap_or_else(|_| panic!("a catalog-channel notification within 10s after {what}"))
        .expect("recv ok");
    assert_eq!(
        notification.channel(),
        "zimservice_catalog",
        "{what} must fire the catalog channel"
    );
}

/// DB-gated: the `zims` repository's self-notifying mutations fire
/// `NOTIFY zimservice_catalog` — the notification travels **inside** the
/// table's repository, so a writer cannot forget it (2026-12 themed
/// review, Architecture M1; extends the wire-level pin above — the
/// settings transaction — to every self-notifying write: the error flip,
/// the run-start flip, the integrity-record write) and to the batch
/// shape: the batch members stay silent and the producer's single
/// end-of-batch fire delivers.
///
/// Same LISTEN-session shape as the pin above: a delivery is an
/// existence proof; foreign notifications only make receipt more likely
/// (the absence checks are sound under the suite's `DbExclusiveGuard`,
/// which serializes every other DB-gated test while it is held).
#[tokio::test]
async fn repository_mutations_fire_catalog_invalidation() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_repo_fire__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime, index_status)
         VALUES ($1, 'Repo fire', '/nonexistent/repofire.zim', 1, now(), 'pending')",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();

    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| super::common::DEFAULT_URL.into());
    let mut listener = sqlx::postgres::PgListener::connect(&url)
        .await
        .expect("listener connects");
    sqlx::query("LISTEN zimservice_catalog")
        .execute(&mut listener)
        .await
        .expect("LISTEN accepted");

    // Every self-notifying mutation is followed by exactly one delivery.
    zimservice::db::zims::mark_index_error(&pool, NAME, "wire-level fire check").await;
    expect_catalog_fire(&mut listener, "mark_index_error").await;

    zimservice::db::zims::mark_index_run_start(
        &pool,
        NAME,
        "Fire title",
        "en",
        &None,
        &None,
        &None,
        &None,
        1,
    )
    .await
    .expect("mark_index_run_start");
    expect_catalog_fire(&mut listener, "mark_index_run_start").await;

    zimservice::db::zims::set_content_digest(&pool, NAME, &"a".repeat(64), None, false)
        .await
        .expect("set_content_digest");
    expect_catalog_fire(&mut listener, "set_content_digest").await;

    // Batch shape: `delete_zim_row` + `upsert_zim` are silent batch
    // members (the producer's fire belongs to the end of the batch, not
    // to the row) — no delivery follows them...
    zimservice::db::zims::delete_zim_row(&pool, NAME)
        .await
        .expect("delete batch member");
    let id = zimservice::db::zims::upsert_zim(
        &pool,
        &zimservice::db::zims::ZimUpsert {
            name: NAME,
            display_title: "Fire upsert",
            description: None,
            language: "en",
            creator: None,
            publisher: None,
            date: None,
            entry_count: 1,
            article_count: 1,
            file_path: "/nonexistent/repofire.zim",
            file_size: 1,
            category: None,
            index_status: "pending",
            index_progress: 0.0,
            indexed_entries: 0,
            embed_enabled: false,
            content_sha256: None,
            publisher_sha256: None,
            digest_drift: false,
        },
    )
    .await
    .expect("upsert batch member")
    .expect("RETURNING id");
    assert!(id > 0, "the membership upsert returns the row id");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), listener.recv())
            .await
            .is_err(),
        "batch members must stay silent — the fire belongs to the producer"
    );
    // ...and the producer's single end-of-batch fire delivers.
    zimservice::db::zims::fire_catalog_invalidation(&pool)
        .await
        .expect("producer fire");
    expect_catalog_fire(&mut listener, "producer batch fire").await;

    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
}

/// DB-gated: the wire semantics the repository's transaction-participant
/// escape hatch relies on (2026-12 themed review, Architecture M1):
/// Postgres delivers a transactional `NOTIFY` **at COMMIT** and **drops
/// it on ROLLBACK** — so the `mark_index_ready_in_tx` flip + its
/// last-statement fire inside `finalize_zim` can never announce a
/// mutation that never became visible, and a committed run delivers
/// promptly. Also asserts the rolled-back flip leaves the row untouched
/// (the participant runs on the CALLER's transaction, not its own).
///
/// The absence window is sound while `pool_or_skip`'s `DbExclusiveGuard`
/// is held (every other DB-gated suite test is serialized behind it); a
/// stray `zimservice serve` pointed at the same database could in
/// principle fire the channel concurrently (the inverted caveat of the
/// existence-proof pins above).
#[tokio::test]
async fn transactional_catalog_fire_delivers_on_commit_and_silently_on_rollback() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");
    const NAME: &str = "__itest_repo_txfire__";
    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO zims (name, display_title, file_path, file_size, file_mtime, index_status)
         VALUES ($1, 'Tx fire', '/nonexistent/txfire.zim', 1, now(), 'indexing')",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();

    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| super::common::DEFAULT_URL.into());
    let mut listener = sqlx::postgres::PgListener::connect(&url)
        .await
        .expect("listener connects");
    sqlx::query("LISTEN zimservice_catalog")
        .execute(&mut listener)
        .await
        .expect("LISTEN accepted");

    // (a) ROLLBACK: flip + fire inside a transaction that is rolled back.
    {
        let mut tx = pool.begin().await.expect("begin");
        zimservice::db::zims::mark_index_ready_in_tx(&mut tx, NAME, 7)
            .await
            .expect("ready flip in tx");
        zimservice::db::zims::fire_catalog_invalidation(&mut *tx)
            .await
            .expect("fire in tx");
        tx.rollback().await.expect("rollback");
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), listener.recv())
            .await
            .is_err(),
        "a rolled-back transaction must NOT deliver its queued NOTIFY"
    );
    let status: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT index_status FROM zims WHERE name = $1",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();
    assert_eq!(
        status.as_deref(),
        Some("indexing"),
        "the rolled-back flip must not persist"
    );

    // (b) COMMIT: the same pair committed — delivered, and the row is ready.
    {
        let mut tx = pool.begin().await.expect("begin");
        zimservice::db::zims::mark_index_ready_in_tx(&mut tx, NAME, 7)
            .await
            .expect("ready flip in tx");
        zimservice::db::zims::fire_catalog_invalidation(&mut *tx)
            .await
            .expect("fire in tx");
        tx.commit().await.expect("commit");
    }
    expect_catalog_fire(&mut listener, "committed ready flip").await;
    let status: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT index_status FROM zims WHERE name = $1",
        |q| q.bind(NAME),
    )
    .await
    .unwrap();
    assert_eq!(
        status.as_deref(),
        Some("ready"),
        "the committed flip persists"
    );

    zimservice::db::raw::execute(&pool, "DELETE FROM zims WHERE name = $1", |q| q.bind(NAME))
        .await
        .unwrap();
}

/// Regression (write-time SSRF): a single batch that enables
/// `torrent.allow_private_networks` **and** sets a private-IP `torrent.url`
/// must persist both rows — the URL's SSRF check must see the pending batch
/// value, not the stale cached flag (the pre-fix code rejected the URL
/// against the pre-batch cache, so a LAN qB endpoint needed two saves).
#[tokio::test]
async fn update_torrent_url_batch_enables_flag_in_same_save() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    const FLAG: &str = "torrent.allow_private_networks";
    const URL: &str = "torrent.url";
    // Snapshot both keys (usually absent or seeded defaults) for restore.
    let mut original: Vec<(&str, Option<String>)> = Vec::new();
    for k in [FLAG, URL] {
        let v = zimservice::db::raw::fetch_scalar_optional(
            &pool,
            "SELECT value::text FROM settings WHERE key = $1",
            |q| q.bind(k),
        )
        .await
        .unwrap();
        original.push((k, v));
    }
    // Hermetic start: the cached flag is false.
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO settings (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        |q| q.bind(FLAG).bind(serde_json::json!(false)),
    )
    .await
    .unwrap();

    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");

    // One save: enable the opt-in and set the private-IP endpoint together.
    let mut updates = HashMap::new();
    updates.insert(FLAG.to_string(), serde_json::json!(true));
    updates.insert(URL.to_string(), serde_json::json!("http://10.0.0.5:8080"));
    let errors = settings.update(&updates, true).await.expect("update");
    assert!(errors.is_empty(), "no errors expected: {errors:?}");

    // Both rows persisted in one commit.
    let flag: bool = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::boolean FROM settings WHERE key = $1",
        |q| q.bind(FLAG),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(flag, "the opt-in flag must be persisted");
    let url: String = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::text FROM settings WHERE key = $1",
        |q| q.bind(URL),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        url, "\"http://10.0.0.5:8080\"",
        "the private endpoint must be persisted in the same save"
    );

    // Restore both keys to their prior state.
    for (key, v) in original {
        match v {
            Some(v) => {
                zimservice::db::raw::execute(
                    &pool,
                    "UPDATE settings SET value = $1::jsonb WHERE key = $2",
                    |q| q.bind(v).bind(key),
                )
                .await
                .unwrap();
            }
            None => {
                zimservice::db::raw::execute(&pool, "DELETE FROM settings WHERE key = $1", |q| {
                    q.bind(key)
                })
                .await
                .unwrap();
            }
        }
    }
}
