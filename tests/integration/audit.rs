//! `GET /audit` through a real router against a live database.
//!
//! Why this exists: the handler's own SQL is unit-tested against fixture rows
//! and the gate is tested at the router level with a dead pool, so nothing
//! proved the *200 envelope* — that `max_id` is really the follow cursor, that
//! paging is newest-first while follow mode is oldest-first, and that `total`
//! appears in one mode and is absent in the other. Those are the four things
//! the Activity viewer's pager and auto-refresh depend on, and they are all
//! invisible to a mocked row struct.
//!
//! Rows written here stay in the shared dev database (marked with a per-run
//! marker in `target`, and matched only by that marker). The table is capped
//! by the write path's retention prune, so this is the same footprint any
//! running server leaves.

use super::common::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use zimservice::audit::AuditEvent;

/// The default (open-mode) state over a live pool: open mode keeps this test
/// about the query shape; the auth gate is covered by the router tests in
/// `src/serve/handlers_test.rs`.
fn live_state(pool: Pool) -> AppState {
    let settings = SettingsCache::new_with_map(
        pool.clone(),
        zimservice::settings::default_settings(),
        HashMap::new(),
    );
    let zims = ZimManager::new(std::path::PathBuf::from("/nonexistent-audit"), pool.clone());
    let search = SearchEngine::new(
        pool.clone(),
        settings.clone(),
        zimservice::health::DegradationTracker::default(),
    );
    assemble_state(pool, settings, zims, search)
}

async fn get_json(state: &AppState, uri: &str) -> serde_json::Value {
    let app = zimservice::serve::build_router(state.clone());
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "GET {uri} must be 200");
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .unwrap()
        .to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn audit_endpoint_serves_paging_and_follow_envelopes() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    // One run, one marker: the `q` filter then selects exactly the rows this
    // test wrote, whatever else the shared database holds.
    let marker = format!(
        "audit_http_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    // Three events, distinct targets so the ordering assertions cannot be
    // satisfied by id ties.
    for n in 1..=3i64 {
        let ev = AuditEvent::new(
            "task",
            "audit.test.action",
            Some(format!("{marker} n{n}")),
            "ok",
            Some(serde_json::json!({ "n": n })),
        );
        zimservice::audit::record_now(&pool, ev).await;
    }

    let state = live_state(pool.clone());
    let q = format!("q={marker}");

    // ── Paging mode: newest-first, bounded page, total across pages ────────
    let page = get_json(&state, &format!("/audit?limit=2&{q}")).await;
    let events = page["events"].as_array().expect("events array");
    assert_eq!(events.len(), 2, "limit=2 returns exactly 2 rows");
    assert!(
        page["total"].as_i64().unwrap() >= 3,
        "total counts every matching row, not the page: {page}"
    );
    let ids: Vec<i64> = events.iter().map(|e| e["id"].as_i64().unwrap()).collect();
    assert!(
        ids[0] > ids[1],
        "paging mode is newest-first (cursor semantics): {ids:?}"
    );
    assert_eq!(
        page["max_id"].as_i64().unwrap(),
        ids[0],
        "max_id is the largest id the query saw"
    );
    // The detail payload survives the round trip (the Activity row's expand
    // body is `detail`; losing it makes every row unexpandable).
    assert_eq!(events[0]["detail"]["n"].as_i64(), Some(3));
    assert_eq!(events[0]["status"], "ok");
    assert_eq!(events[0]["category"], "task");

    // Second page holds strictly older rows (offset paging, same order).
    let page2 = get_json(&state, &format!("/audit?limit=2&offset=2&{q}")).await;
    let ids2: Vec<i64> = page2["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids2.len(), 1, "the third row is the only one left");
    assert!(
        ids2[0] < ids[1],
        "offset=2 must not repeat page 1: {ids:?} then {ids2:?}"
    );

    // ── Follow mode: ascending, cursor-exclusive, no total ─────────────────
    let cursor = ids2[0];
    let follow = get_json(&state, &format!("/audit?min_id={cursor}&{q}")).await;
    let fids: Vec<i64> = follow["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect();
    assert_eq!(fids.len(), 2, "everything newer than the cursor");
    assert!(
        fids.windows(2).all(|w| w[0] < w[1]),
        "follow mode is oldest-first so a client can append: {fids:?}"
    );
    assert!(
        fids.iter().all(|id| *id > cursor),
        "the cursor row itself must not be re-sent: {fids:?} > {cursor}"
    );
    assert!(
        follow.get("total").is_none(),
        "a cursor read reports no total (it is a delta; COUNT(*) is the expensive part): {follow}"
    );
    assert_eq!(
        follow["max_id"].as_i64().unwrap(),
        *fids.last().unwrap(),
        "max_id is the next cursor"
    );

    // ── Filters are ANDed, and a filter narrows `total` too ───────────────
    let none = get_json(&state, &format!("/audit?q={marker}_no_such_term")).await;
    assert_eq!(none["events"].as_array().unwrap().len(), 0);
    assert_eq!(none["total"].as_i64(), Some(0));
    assert_eq!(none["max_id"].as_i64(), Some(0), "empty page ⇒ cursor 0");

    let wrong_status = get_json(&state, &format!("/audit?status=error&{q}")).await;
    assert_eq!(
        wrong_status["total"].as_i64(),
        Some(0),
        "status filter must exclude the seeded `ok` rows"
    );
}
