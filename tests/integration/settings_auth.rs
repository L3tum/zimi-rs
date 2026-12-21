//! Settings auth-service integration tests (the DB-backed arms the unit
//! tests can't reach: `upgrade()`'s *successful* persistence).

use super::common::*;

/// Tests (2026-09 review round 2): `SettingsAuth::upgrade()`'s DB-write
/// **success** path — the unit test pins only the "DB fails, cache still
/// updates" arm (dead pool). Here a live pool must persist the freshly
/// hashed password to the `settings` row AND cache it (the cache update is
/// authoritative for subsequent auth either way).
#[tokio::test]
async fn upgrade_persists_hashed_password_to_settings_row() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    // Snapshot `access.admin_password` before anything touches it (the
    // `SettingsCache::load` below bulk-inserts the `""` default if the key
    // is absent, so the snapshot must precede the load) — restored at the
    // end so the shared dev DB's credential row is left as found (suite
    // convention; see `update_torrent_url_batch_enables_flag_in_same_save`).
    let original: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::text FROM settings WHERE key = 'access.admin_password'",
        |q| q,
    )
    .await
    .expect("settings row snapshot");

    let legacy = "legacy-pw";
    let hashed = zimservice::settings::hash_admin_password(legacy);

    // Put the fixture into the state production is in when this code path
    // runs: the stored row *is* the legacy plaintext. The upgrade write is
    // compare-and-set on exactly that value (`AND value = <the legacy value
    // we verified>`, see `SettingsAuth::write_hash_upgrade`), so without this
    // seed the guard matches nothing, the write is correctly skipped as
    // `Stale`, and the assertion below measures a different scenario than it
    // claims. Upsert because the key may legitimately be absent (the restore
    // at the end deletes it in that case).
    zimservice::db::raw::execute(
        &pool,
        "INSERT INTO settings (key, value) VALUES ('access.admin_password', $1::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        |q| q.bind(serde_json::json!(legacy).to_string()),
    )
    .await
    .expect("seed legacy row");

    // Load after the seed so the cache agrees with the DB, as it does in
    // production at the moment a legacy password first verifies.
    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");

    // Success arm: the UPDATE commits and the stored row carries the hash.
    // `legacy` is the plaintext that "verified" — the write is guarded on the
    // row still holding it (see `SettingsAuth::write_hash_upgrade`).
    settings.auth().upgrade(legacy, hashed.clone()).await;
    let stored: Option<serde_json::Value> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value FROM settings WHERE key = 'access.admin_password'",
        |q| q,
    )
    .await
    .expect("settings row query")
    .expect("settings row present");
    assert_eq!(
        stored.as_ref(),
        Some(&serde_json::Value::String(hashed.clone())),
        "upgrade() must persist the hashed password to the settings row"
    );

    // The cache holds the same hash (subsequent auth verifies against it).
    assert!(settings.auth().verify(legacy), "new password verifies");
    assert!(!settings.auth().verify("not-the-password"));

    // Second upgrade attempt. In production this cannot happen — `upgrade`
    // caches the hash, so `is_legacy_password` is false from here on — but a
    // re-run must still be harmless: the guard no longer matches (the row
    // holds the hash), so the write is skipped as `Stale`, which changes
    // nothing and errors nowhere.
    settings.auth().upgrade(legacy, hashed.clone()).await;
    let stored2: Option<serde_json::Value> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value FROM settings WHERE key = 'access.admin_password'",
        |q| q,
    )
    .await
    .expect("settings row query")
    .expect("settings row present");
    assert_eq!(stored2.as_ref(), Some(&serde_json::Value::String(hashed)));

    // Restore the row to its pre-test state (suite convention: no test
    // leaves a shared-fixture mutation behind).
    match original {
        Some(v) => {
            zimservice::db::raw::execute(
                &pool,
                "UPDATE settings SET value = $1::jsonb WHERE key = 'access.admin_password'",
                |q| q.bind(v),
            )
            .await
            .expect("settings row restore");
        }
        None => {
            zimservice::db::raw::execute(
                &pool,
                "DELETE FROM settings WHERE key = 'access.admin_password'",
                |q| q,
            )
            .await
            .expect("settings row restore");
        }
    }
}

/// H-4 (2026-12 review): the transparent upgrade must not roll back a
/// credential that changed while its own (deliberately slow) KDF was running.
///
/// The scenario is a second writer between our verify and our `UPDATE` —
/// another instance completing its upgrade, or an operator rotating the
/// password. Unguarded, this thread's write lands last and installs
/// `hash(OLD_VALUE)` over the new credential: the rotation is silently
/// undone, and the next request re-hashes whatever plaintext then verifies.
/// The guard is `AND value = <the legacy value we verified>`, so the loser of
/// that race skips its write instead of overwriting.
#[tokio::test]
async fn upgrade_guard_does_not_overwrite_a_concurrent_rotation() {
    let (pool, _db_gate) = match pool_or_skip().await {
        Some(p) => p,
        None => return,
    };
    run_migrations(&pool).await.expect("migrations");

    let original: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::text FROM settings WHERE key = 'access.admin_password'",
        |q| q,
    )
    .await
    .expect("settings row snapshot");

    let legacy = "legacy-race-pw";
    let mine = zimservice::settings::hash_admin_password(legacy);
    // What the *other* writer installed while we were hashing.
    let rotated = zimservice::settings::hash_admin_password("rotated-by-someone-else");
    let rotated_json = serde_json::json!(rotated).to_string();

    async fn set_row(pool: &zimservice::db::Pool, value: &str) {
        zimservice::db::raw::execute(
            pool,
            "UPDATE settings SET value = $1::jsonb WHERE key = 'access.admin_password'",
            |q| q.bind(value),
        )
        .await
        .expect("settings row write");
    }

    // Row holds the legacy plaintext (what our verify step saw).
    set_row(&pool, &serde_json::json!(legacy).to_string()).await;
    let settings = SettingsCache::load(pool.clone(), HashMap::new(), HashMap::new())
        .await
        .expect("settings load");
    assert!(
        settings.auth().verify(legacy),
        "precondition: the legacy plaintext authenticates"
    );

    // The concurrent rotation, after our verify and before our write.
    set_row(&pool, &rotated_json).await;

    settings.auth().upgrade(legacy, mine.clone()).await;

    let stored: Option<String> = zimservice::db::raw::fetch_scalar_optional(
        &pool,
        "SELECT value::text FROM settings WHERE key = 'access.admin_password'",
        |q| q,
    )
    .await
    .expect("settings row read");
    assert_eq!(
        stored.as_deref().map(|s| s.trim_matches('"').to_string()),
        Some(rotated.clone()),
        "the guarded upgrade must not overwrite a value that changed under it"
    );

    // Restore (see the note in the sibling test about shared fixtures).
    match original {
        Some(v) => set_row(&pool, &v).await,
        None => {
            zimservice::db::raw::execute(
                &pool,
                "DELETE FROM settings WHERE key = 'access.admin_password'",
                |q| q,
            )
            .await
            .expect("settings row restore");
        }
    }
}
