// Contract-fixture tests: boot the REAL pages against the REAL handler shapes.
//
// Every other file in tests/web/ feeds the page scripts hand-authored
// payloads. That is right for behavior coverage (empty states, error paths,
// null optionals) and wrong as a contract guard: a payload written from a
// developer's memory of the handler stays green when the handler renames a
// field, which is exactly how the Activity/Settings/Catalog pages break with
// every gate passing.
//
// These tests take their payloads from `tests/web/fixtures/*.json` — the same
// files `tests/integration/contract.rs` regenerates from live handler
// responses (`ZIMSERVICE_CONTRACT_FIXTURE_DIR=<dir> cargo test --test
// integration contract::`) and asserts the Rust side against. The fixture is
// the JS-read field set of a real response, so rendering it here closes the
// other half of the loop:
//
//   - each test asserts the page surfaced a specific fixture value per field it
//     reads, so a handler that renames or drops a key fails here (an absent
//     value renders as an empty cell — `esc()` maps null/undefined to "", so
//     the positive assertion is the detector, not a marker scan);
//   - the key-set self-check at the bottom fails when a fixture is hand-edited
//     into a shape the Rust conformance test does not produce, which is what
//     keeps this file honest about being the same contract the Rust side reads;
//   - the pages are booted from their real HTML with a route whitelist, so a
//     page that starts calling an endpoint no fixture describes fails loudly
//     instead of rendering a blank section.
//
// The hand-authored payloads in the other files stay: they exist to drive edge
// cases the live probe cannot produce (empty pages, 500s, every optionality
// null, cursor-follow modes). What they must no longer be is the only record of
// the response shape — that job belongs to a captured response.
//
// Run: node --test tests/web/contract-fixtures.test.mjs   (or: make web-test)

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { bootPage, tick, res } from './jsdom.mjs';

const fixture = (name) =>
  JSON.parse(readFileSync(new URL(`./fixtures/${name}.json`, import.meta.url), 'utf8'));

const AUDIT = fixture('audit');
const SETTINGS = fixture('settings');
const CATALOG = fixture('catalog');
const DB_STATS = fixture('db-stats');
const COLLECTIONS = fixture('collections');
const DOWNLOADS = fixture('downloads');

// A route whitelist that answers from the fixtures and refuses anything else: a
// page that starts calling an endpoint no fixture describes throws here rather
// than silently rendering an empty section.
//
// Every response is a `structuredClone`: `catalog.js` annotates the entries it
// is handed in place (`_cat`/`_lang`/`_titleL`), so a shared object would come
// back from the page mutated and the key-set self-check below would read the
// page's scratch fields as if they were the server's.
function fixtureFetch() {
  return (url) => {
    const path = new URL(String(url), 'http://localhost').pathname;
    const give = (v) => res(structuredClone(v));
    switch (path) {
      case '/audit': return give(AUDIT);
      case '/settings': return give(SETTINGS);
      case '/catalog': return give(CATALOG);
      case '/db-stats': return give(DB_STATS);
      case '/collections': return give(COLLECTIONS);
      case '/downloads': return give(DOWNLOADS);
      case '/health':
        return res({
          ok: true, status: 'ok', zim_count: 0, indexed_count: 0,
          articles_count: 0, downloads_active: 0, torrent_connected: false,
          torrent_error: null, db_error: null, checks: {},
        });
      case '/list': return res({ zims: [] });
      default:
        throw new Error(
          `no contract fixture for ${path} — add it to this test or the fixture set`
        );
    }
  };
}

// The secondary drift net. `esc()` in web/common.js is `String(s ?? '')`, so a
// renamed field usually renders as an EMPTY cell rather than the literal
// "undefined" — the positive per-field assertions in each test below are what
// actually catches a rename (see the activity test's cell checks). This scan
// still earns its place for the interpolations that skip `esc` (`${d.url}` in a
// template, a `dataset` value) and for objects that reach a text node
// ("[object Object]"), where a shape change is loud.
function assertNoContractLeak(doc, containers, where) {
  for (const id of containers) {
    const el = doc.getElementById(id);
    assert.ok(el, `${where}: #${id} missing from the page — the page's DOM moved`);
    const text = el.textContent;
    for (const marker of ['undefined', 'NaN', '[object Object]', 'null null']) {
      assert.ok(
        !text.includes(marker),
        `${where}: #${id} rendered "${marker}" from the real handler shape — the page reads a ` +
        'field the fixture does not carry (regenerate with ZIMSERVICE_CONTRACT_FIXTURE_DIR and ' +
        'compare against web/*.js)'
      );
    }
  }
}

const noErrors = (booted, where) =>
  assert.equal(
    booted.errors.length, 0,
    `${where}: script threw during load: ${booted.errors.map((e) => e.message).join('; ')}`
  );

test('activity.html renders the shared /audit fixture', async (t) => {
  const handler = fixtureFetch();
  const booted = bootPage('activity.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  noErrors(booted, 'activity.html');
  await tick();

  const row = booted.doc.querySelector('#rows tr');
  assert.ok(row, 'the fixture event must produce a table row');
  const cells = [...row.children].map((c) => c.textContent.trim());
  const evt = AUDIT.events[0];
  // Every column the page renders out of the fixture's event.
  assert.ok(cells.some((c) => c.includes(evt.action)), `action cell: ${cells}`);
  assert.ok(cells.some((c) => c.includes(evt.target)), `target cell: ${cells}`);
  assert.ok(cells.some((c) => c.includes(evt.actor)), `actor cell: ${cells}`);
  assert.ok(cells.some((c) => c.includes(evt.category)), `category cell: ${cells}`);
  assert.ok(cells.some((c) => c.includes(evt.status)), `status cell: ${cells}`);
  // The envelope `total` drives both the count line and the pager bounds.
  assert.equal(
    booted.doc.getElementById('count').textContent.trim(),
    `${AUDIT.total} event`,
    'the envelope total is the count line (singular for 1)'
  );
  assert.equal(
    booted.doc.getElementById('pageInfo').textContent.trim(),
    `1–${AUDIT.total} of ${AUDIT.total}`,
    'the pager bound comes from the same total'
  );
  // `addr` has no column of its own — it is the actor cell's tooltip.
  assert.equal(
    row.querySelector('.l-actor').getAttribute('title'),
    evt.addr,
    'addr must reach the DOM through the actor tooltip'
  );
  assert.ok(
    row.querySelector('.l-detail').getAttribute('title').includes('"probe":true'),
    'detail is rendered as its JSON text'
  );
  assertNoContractLeak(booted.doc, ['rows', 'count', 'statusBar'], 'activity.html');
});

test('index.html renders the shared db-stats/audit/collections/downloads fixtures', async (t) => {
  const handler = fixtureFetch();
  const booted = bootPage('index.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  noErrors(booted, 'index.html');
  await tick();

  const doc = booted.doc;
  // /db-stats: the summary line carries the headline numbers, the body the
  // per-table and per-index breakdown.
  const panel = doc.getElementById('dbStats');
  assert.ok(!panel.hidden, 'the DB panel must render whenever /db-stats answers');
  assert.match(doc.getElementById('dbStatsSummary').textContent, /articles/);
  assert.match(doc.getElementById('dbStatsBody').textContent, /Tables/);
  assert.match(doc.getElementById('dbStatsBody').textContent, /articles/,
    'the fixture table row must be listed');
  // /audit strip: the envelope total in the summary, then ts · action ·
  // target · status per row (the Library's compact variant of the table).
  assert.match(doc.getElementById('activitySum').textContent, /\b\d+\s+events\b/);
  const act = doc.getElementById('activityBody').textContent;
  assert.ok(act.includes(AUDIT.events[0].action), 'the strip row carries the action');
  assert.ok(act.includes(AUDIT.events[0].target), 'the strip row carries the target');
  assert.ok(act.includes(AUDIT.events[0].status), 'the strip row carries the status');
  // /collections chip.
  assert.ok(
    doc.getElementById('colList').textContent.includes(COLLECTIONS.collections[0].label),
    'the fixture collection must render as a chip'
  );
  // /downloads queue row.
  assert.match(doc.getElementById('dlList').textContent, /queued/,
    'the fixture download row must render');
  assertNoContractLeak(
    booted.doc,
    ['dbStatsSummary', 'dbStatsBody', 'activitySum', 'activityBody', 'colList', 'dlList'],
    'index.html'
  );
});

test('catalog.html renders the shared /catalog and /downloads fixtures', async (t) => {
  const handler = fixtureFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  noErrors(booted, 'catalog.html');
  await tick();

  const doc = booted.doc;
  const entry = CATALOG.entries[0];
  const row = doc.querySelector('#rows tr');
  assert.ok(row, 'the fixture entry must produce a row');
  assert.ok(row.textContent.includes(entry.title), 'title cell');
  assert.ok(row.textContent.includes(entry.name), 'name cell');
  assert.ok(row.textContent.includes('Jan 1, 2026'), `updated is date-formatted: ${entry.updated}`);
  const btn = row.querySelector('button');
  assert.equal(btn?.dataset.url, entry.download_url,
    'the queue button must carry the fixture download_url');
  assert.match(doc.getElementById('catFooter').textContent, /1/, 'the count line');
  assertNoContractLeak(booted.doc, ['rows', 'catFooter', 'statusBar'], 'catalog.html');
});

test('settings.html renders the shared /settings fixture', async (t) => {
  const handler = fixtureFetch();
  const booted = bootPage('settings.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  noErrors(booted, 'settings.html');
  await tick();

  const doc = booted.doc;
  const sections = doc.getElementById('sections');
  // Every field the fixture declares must have a control, keyed by its full
  // `category.key` (`data-key` is what saveAll reads back, `data-field` is the
  // row wrapper) — a server-side key rename leaves the page rendering the
  // OLD row with no value, which this set comparison catches directly.
  const rows = [...sections.querySelectorAll('[data-field]')];
  const expected = Object.entries(SETTINGS)
    .flatMap(([cat, fields]) => Object.keys(fields).map((key) => `${cat}.${key}`))
    .sort();
  assert.deepEqual(
    rows.map((r) => r.dataset.field).sort(),
    expected,
    'the rows the page built and the fields the server sent must be the same set'
  );
  const controls = [...sections.querySelectorAll('[data-key]')];
  assert.deepEqual(
    [...new Set(controls.map((c) => c.dataset.key))].sort(),
    expected,
    'every field must carry a control keyed by its full key'
  );
  const port = controls.find((c) => c.dataset.key === 'general.port');
  assert.equal(port.value, String(SETTINGS.general.port.value), 'the port input value');
  // `locked` renders a disabled control plus the reason tag; `redacted` a
  // disabled placeholder whose value never reaches an unauthenticated DOM.
  assert.ok(
    sections.textContent.includes(SETTINGS.access.admin_password.locked_by),
    'the lock reason must render'
  );
  assert.ok(
    controls.find((c) => c.dataset.key === 'access.admin_password').disabled,
    'a locked field must render disabled'
  );
  const redactedKey = Object.entries(SETTINGS.embedding)
    .find((entry) => entry[1].redacted);
  assert.ok(redactedKey, 'the fixture must carry a redacted example');
  const redactedCtl = controls.find(
    (c) => c.dataset.key === `embedding.${redactedKey[0]}`
  );
  assert.ok(redactedCtl.disabled, 'a redacted field must render disabled');
  assert.equal(redactedCtl.value, '', 'a redacted value must never reach the DOM');
  assertNoContractLeak(booted.doc, ['sections', 'msg'], 'settings.html');
});

// ── Fixture self-checks ─────────────────────────────────────────────────────
// These fail when a fixture is hand-edited into a shape the Rust side does not
// produce (the fixture is only a contract while both sides read the same file).

test('fixtures carry exactly the envelope keys the pages read', () => {
  assert.deepEqual(Object.keys(AUDIT).sort(), ['events', 'max_id', 'total']);
  assert.deepEqual(Object.keys(CATALOG).sort(), ['configured', 'entries', 'fetched_at']);
  assert.deepEqual(
    Object.keys(DB_STATS).sort(),
    ['articles', 'db_size_bytes', 'indexes', 'tables', 'vector_index', 'zims']
  );
  assert.deepEqual(Object.keys(COLLECTIONS), ['collections']);
  assert.deepEqual(Object.keys(DOWNLOADS), ['downloads']);
  assert.deepEqual(
    Object.keys(AUDIT.events[0]).sort(),
    ['action', 'actor', 'addr', 'category', 'detail', 'id', 'status', 'target', 'ts']
  );
  assert.deepEqual(
    Object.keys(CATALOG.entries[0]).sort(),
    ['download_url', 'downloaded', 'name', 'title', 'updated']
  );
  assert.deepEqual(
    Object.keys(DB_STATS.vector_index).sort(),
    ['embedded_rows', 'index']
  );
  assert.deepEqual(
    Object.keys(DOWNLOADS.downloads[0]).sort(),
    ['created_at', 'error', 'eta_secs', 'id', 'name', 'num_seeds', 'progress',
      'ratio', 'speed_bps', 'status', 'up_speed_bps', 'url']
  );
  // /settings: every entry is {value} plus the optional lock/redaction flags.
  for (const [cat, fields] of Object.entries(SETTINGS)) {
    for (const [key, info] of Object.entries(fields)) {
      assert.ok('value' in info, `${cat}.${key} has no value`);
      const extra = Object.keys(info).filter((k) => k !== 'value');
      assert.deepEqual(
        extra.sort(), extra.filter((k) => ['locked', 'locked_by', 'redacted'].includes(k)).sort(),
        `${cat}.${key} carries non-JS-read attributes`
      );
    }
  }
});
