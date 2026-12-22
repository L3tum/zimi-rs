// Behavioral unit tests for web/index.js (library + downloads page).
//
// web/index.js is a classic browser script (no module exports): it reads
// document/fetch/timers and uses web/common.js helpers as globals. We boot
// common.js + index.js as real top-level classic scripts in a jsdom window
// against the minimal HTML the page scripts touch (tests/web/jsdom.mjs
// #bootScripts), with a stubbed fetch and controllable timers, then exercise
// the top-level functions and the delegated event handlers.
//
// NOTE: like on the real page, the top-level loadLibrary()/loadDownloads()/
// setInterval() fire at script boot, so every route those calls need must be
// part of each test's routes.
//
// Run: node --test tests/web/index.test.mjs   (or: make web-test)

import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { bootScripts, tick } from './jsdom.mjs';

// Minimal skeleton of web/index.html: every element index.js touches by id.
const HTML = `<!doctype html>
<html><head><title>index</title></head>
<body>
  <div id="statusBar"></div>
  <details class="dbstats" id="dbStats" hidden>
    <summary>Database<span class="db-sum" id="dbStatsSummary"></span></summary>
    <div class="db-body" id="dbStatsBody"></div>
  </details>
  <div class="index-banner" id="indexBanner" hidden>
    <span id="indexBannerText"></span>
    <span class="banner-actions">
      <button class="btn btn-sm" id="matchCatalogBtn">Match catalog</button>
      <button class="btn btn-sm btn-primary" id="indexNowBtn">Index pending ZIMs</button>
    </span>
  </div>
  <div class="filter-bar" id="filterBar" hidden>
    <input type="text" id="zimFilterText">
    <select id="zimFilterLanguage"></select>
    <select id="zimFilterStatus"></select>
  </div>
  <div id="zims"></div>
  <button id="colNew">+ New</button>
  <div id="colList"></div>
  <input type="text" id="dlUrl">
  <input type="text" id="dlName">
  <button id="dlAdd">Add</button>
  <div id="dlList"></div>
  <details class="dbstats" id="activityBox">
    <summary>Recent activity<span id="activitySum"></span></summary>
    <div id="activityBody"></div>
  </details>
  <div class="toast" id="toast"></div>
</body></html>`;

// Default fetch: loud failure if a test forgets to stub one.
const NO_FETCH = () => {
  throw new Error('fetch should not be called in these tests');
};

const ok = (body) => ({ status: 200, ok: true, json: async () => body });

/**
 * Boot common.js + index.js in a fresh jsdom window with controllable timers.
 * `close` MUST be registered with `t.after` (an open window hangs the run).
 */
function loadIndex({ fetch: fetchFn, prompt } = {}) {
  const { window, doc, errors, timers } = bootScripts(
    HTML,
    ['common.js', 'index.js'],
    { fetchHandler: fetchFn ?? NO_FETCH, promptHandler: prompt, timers: true },
  );
  assert.deepEqual(errors, [], errors.map((e) => e.message).join('; '));
  return { window, doc, timers, close: () => window.close() };
}

// Stubbed fetch that routes by URL path and records every call. A route
// body may be a plain value (wrapped as 200 + json) or a function of
// { url, opts, n } (may throw, or return a full response object); a value
// carrying `status`/`json` is passed through as-is (non-2xx responses).
// Last matching route wins (per-test overrides are appended after defaults).
function routingFetch(routes) {
  const calls = [];
  const fetchStub = async (url, opts) => {
    calls.push({ url, opts });
    const path = String(url).split('?')[0];
    const n = calls.length;
    let hit;
    for (let i = routes.length - 1; i >= 0; i--) {
      if (routes[i].path === path) { hit = routes[i]; break; }
    }
    assert.ok(hit, `unexpected fetch: ${url}`);
    const body = typeof hit.body === 'function' ? hit.body({ url, opts, n }) : hit.body;
    if (body && typeof body === 'object' && typeof body.status === 'number') return body;
    return ok(body);
  };
  return { fetchStub, calls };
}

// Mirrors HealthResponse (src/serve/handlers/zims.rs): status/db_connected
// and index.building are always present on the wire; `degraded` is omitted
// when empty.
const HEALTH = {
  status: 'ok',
  version: '1.2.3',
  articles_count: 12345,
  db_connected: true,
  qbit_connected: true,
  index: { building: false },
};
// Shared JS<->Rust response contract (Tests Major #5): the canned /list
// payload is loaded from the SAME fixture file the Rust integration test
// asserts the live handler response against (tests/integration/contract.rs,
// tests/web/fixtures/list.json) - a handler field rename breaks both halves.
const here = dirname(fileURLToPath(import.meta.url));
const LIST_FIXTURE = JSON.parse(
  readFileSync(join(here, 'fixtures', 'list.json'), 'utf8'),
);
const ZIMS = LIST_FIXTURE.zims;

function libraryRoutes(extra = []) {
  return [
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: ZIMS } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/audit', body: { events: [], max_id: 0, total: 0 } },
    ...extra,
  ];
}

// ── loadLibrary / renderZims ────────────────────────────────────────────

test('loadLibrary: renders status bar from /health + /list', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const bar = doc.getElementById('statusBar').innerHTML;
  assert.ok(bar.includes('v1.2.3'));
  assert.ok(bar.includes('1 ZIMs'));
  assert.ok(bar.includes('12,345 articles indexed'));
  assert.ok(bar.includes('qBittorrent connected'));
  assert.ok(bar.includes('dot ok'), 'healthy qbit dot');
});

test('db-stats panel: summary + tables from /db-stats; hidden on failure', async (t) => {
  const STATS = {
    db_size_bytes: 1.5e9,
    tables: [
      { name: 'articles', rows_estimate: 12345, total_bytes: 9e8, index_count: 3 },
      { name: 'zims', rows_estimate: 2, total_bytes: 32768, index_count: 2 },
    ],
    indexes: [
      { table: 'articles', name: 'articles_content_ftx', bytes: 4e8, valid: true },
      { table: 'articles', name: 'idx_bad', bytes: 1, valid: false },
    ],
    articles: { rows: 12345, rows_estimate: 12345, embedded: 7000 },
    zims: { total: 2, pending: 1, indexing: 0, ready: 1, error: 0, other: 0 },
    vector_index: { index: 'absent', embedded_rows: 7000, degraded: null },
  };
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/db-stats', body: STATS },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const panel = doc.getElementById('dbStats');
  assert.equal(panel.hidden, false, 'panel shown');
  assert.ok(doc.getElementById('dbStatsSummary').textContent.includes('1.4 GB'));
  const body = doc.getElementById('dbStatsBody').innerHTML;
  assert.ok(body.includes('articles'), 'table row');
  assert.ok(body.includes('12,345'), 'row count');
  assert.ok(body.includes('idx_bad'), 'invalid index listed');
  assert.ok(body.includes('class="bad"'), 'invalid index marked');
  assert.ok(body.includes('Semantic (vector) index'), 'vector-index note');
  assert.ok(calls.some((c) => c.url === '/db-stats'));

  // Failure path: /db-stats errors → the library still renders, panel hides.
  const { fetchStub: f2 } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/db-stats', body: { status: 500, json: async () => ({ error: 'boom' }) } },
  ]);
  const r2 = loadIndex({ fetch: f2 });
  t.after(r2.close);
  await r2.window.loadLibrary();
  assert.equal(r2.doc.getElementById('dbStats').hidden, true, 'panel hides on error');
  assert.ok(r2.doc.getElementById('statusBar').innerHTML.includes('v1.2.3'),
    'library renders despite the stats failure');
});

test('loadLibrary: qbit_connected=false shows bad dot + "unavailable"', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, qbit_connected: false } },
    { path: '/list', body: { zims: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const bar = doc.getElementById('statusBar').innerHTML;
  assert.ok(bar.includes('dot bad'));
  // "unavailable" (not "not configured"): the probe cannot tell an absent
  // qB from a configured-but-unreachable one, and the old wording lied.
  assert.ok(bar.includes('qBittorrent unavailable'));
});

test('loadLibrary: error → status bar shows error message, HTML-escaped', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: () => { throw new Error('boom <x>'); } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const bar = doc.getElementById('statusBar').innerHTML;
  assert.ok(bar.includes('Error loading library: boom &lt;x&gt;'));
});

test('renderZims: empty library → empty message', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.ok(doc.getElementById('zims').innerHTML.includes('No ZIM files found'));
  assert.equal(
    doc.getElementById('filterBar').hidden, true,
    'filter row hidden for an empty library',
  );
});

test('renderZims: full card with badges, progress bar, embed toggle, links', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(html.includes('<h3 class="zim-title">Wiki EN</h3>'), 'display_title wins');
  assert.ok(html.includes('zim-filename'), 'raw filename line present');
  assert.ok(
    html.includes('<h2 class="group-h">Wiki <span class="count">· 1</span></h2>'),
    'card grouped under its category header',
  );
  assert.ok(html.includes('<span class="badge">eng</span>'));
  assert.ok(html.includes('<span class="badge">2024</span>'));
  assert.ok(html.includes('100 entries · 1.0 MB'));
  assert.ok(html.includes('50 indexed · 50%'));
  assert.ok(html.includes('width:50%'), 'index progress bar at 50%');
  assert.ok(html.includes('status status-indexing'));
  assert.ok(html.includes('embedding on'));
  assert.ok(html.includes('data-embed="wiki_en" checked'));
  const searchHref = 'href="/search.html?q=&amp;zim=wiki_en"';
  assert.ok(html.includes(searchHref), 'q= serializes with escaped &');
  assert.ok(!html.includes('/settings.html#zim-'), 'Settings link is gone from the card');
});

test('renderZims: filter row populated from the library data', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.equal(doc.getElementById('filterBar').hidden, false, 'bar visible with data');
  const langOpts = [...doc.getElementById('zimFilterLanguage').children]
    .map((o) => o.value);
  assert.deepEqual(langOpts, ['', 'eng']);
  const statusOpts = [...doc.getElementById('zimFilterStatus').children]
    .map((o) => o.value);
  assert.deepEqual(statusOpts, ['', 'indexing']);
});

test('renderZims: cards group under per-category sections', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [
        ZIMS[0], // category "Wiki"
        { ...ZIMS[0], name: 'ref_fr', display_title: 'Reference FR',
          category: 'Reference', index_status: 'ready', index_progress: 1 },
      ],
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const root = doc.getElementById('zims');
  const headers = [...root.querySelectorAll('h2.group-h')].map((h) => h.textContent.trim());
  assert.deepEqual(headers, ['Reference · 1', 'Wiki · 1'], 'one section per category, sorted');
  const sections = [...root.querySelectorAll('section.zim-group')];
  assert.equal(sections.length, 2);
  assert.ok(sections[0].innerHTML.includes('Reference FR'));
  assert.ok(!sections[0].innerHTML.includes('Wiki EN'));
  assert.ok(sections[1].innerHTML.includes('Wiki EN'));
  assert.equal(doc.getElementById('zimFilterCategory'), null,
    'the category filter select is gone (grouping replaced it)');
});

test('renderZims: language filter hides ZIMs of other languages', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [
        ZIMS[0], // language "eng"
        { ...ZIMS[0], name: 'ref_fr', display_title: 'Reference FR',
          language: 'fre', category: null, index_status: 'ready', index_progress: 1 },
      ],
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const sel = doc.getElementById('zimFilterLanguage');
  assert.deepEqual(
    [...sel.children].map((o) => o.value), ['', 'eng', 'fre'],
    'both languages offered (sorted)',
  );
  sel.value = 'fre';
  sel.dispatchEvent(new window.Event('change'));
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(html.includes('Reference FR'), 'matching ZIM stays');
  assert.ok(!html.includes('Wiki EN'), 'non-matching ZIM hidden');
});

test('renderZims: status filter hides ZIMs with other index statuses', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [
        ZIMS[0], // index_status "indexing"
        { ...ZIMS[0], name: 'done_zim', display_title: 'Done Zim',
          category: null, index_status: 'ready', index_progress: 1 },
      ],
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const sel = doc.getElementById('zimFilterStatus');
  assert.deepEqual(
    [...sel.children].map((o) => o.value), ['', 'indexing', 'ready'],
    'both statuses offered (sorted)',
  );
  sel.value = 'ready';
  sel.dispatchEvent(new window.Event('change'));
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(html.includes('Done Zim'), 'matching ZIM stays');
  assert.ok(!html.includes('Wiki EN'), 'non-matching ZIM hidden');
});

test('renderZims: text filter matches title, name, description, category', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes());
  const { window, doc, timers, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const input = doc.getElementById('zimFilterText');
  const filter = async (q) => {
    input.value = q;
    input.dispatchEvent(new window.Event('input'));
    // The render is debounced ~150 ms (web/index.js). This page boots with
    // the harness's controllable timers (loadIndex → timers: true), so the
    // debounce setTimeout is captured, not scheduled on the real clock:
    // wait the window out by flushing captured timers (≤200 ms) instead
    // of a real-time sleep, which would never fire the captured timer.
    await timers.flush(200);
    return doc.getElementById('zims').innerHTML;
  };
  assert.ok(await filter('wiki en'), 'matches display_title');
  assert.ok(await filter('WIKI_EN'.toLowerCase()), 'matches raw name');
  assert.ok(await filter('wiki'), 'matches category');
  assert.ok((await filter('zzz-no-match')).includes('No ZIMs match the filter above'));
});

test('renderZims: pre-index stub title prettified (display_title == stub form)', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [{
        name: 'wikipedia_en_all_maxi_2024-06',
        // The pre-index stub form: raw name with underscores replaced.
        display_title: 'wikipedia en all maxi 2024-06',
        language: 'en', category: null, date: null,
        entry_count: 0, file_size: 0,
        index_status: 'pending', index_progress: 0, indexed_entries: 0,
        embed_enabled: false,
      }],
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(
    html.includes('<h3 class="zim-title">Wikipedia (en, all, maxi)</h3>'),
    'stub title title-cased, trailing date dropped',
  );
  // User category empty → name-derived category drives the group header.
  assert.ok(html.includes('<h2 class="group-h">Wikipedia <span class="count">· 1</span></h2>'),
    'derived category section header');
  assert.ok(html.includes('Not searchable yet'), 'pending card explains what pending means');
});

test('renderZims: no progress bar when indexing is done; name is URL-encoded', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [{ ...ZIMS[0], name: 'a/b', index_status: 'done', index_progress: 1 }],
    } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(!html.includes('class="prog"'), 'no progress bar for done ZIM');
  assert.ok(html.includes('zim=a%2Fb'), 'search link encodes slash');
  assert.ok(html.includes('data-embed="a/b"'), 'raw name in data attribute');
});

// A not-yet-indexed ZIM (the live-deployment state: manually placed, stub
// title, index_status='pending').
const PENDING_ZIM = {
  name: 'wiki_en_all_2024-06',
  display_title: 'wiki en all 2024-06', // pre-index stub form
  language: 'en', category: null, date: null,
  entry_count: 0, file_size: 0,
  index_status: 'pending', index_progress: 0, indexed_entries: 0,
  embed_enabled: false,
};

// ── Empty-index banner + indexing actions ────────────────────────────────

test('index banner: shown when articles_count === 0 and ZIMs are unindexed', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const banner = doc.getElementById('indexBanner');
  assert.equal(banner.hidden, false, 'banner visible for an empty corpus');
  const text = banner.textContent;
  assert.ok(text.includes('No content is indexed yet'));
  assert.ok(text.includes('1 of 1 ZIM files are not indexed'));
  assert.ok(text.includes('Index pending ZIMs'), 'the action is named');
});

test('index banner: hidden when articles_count > 0', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH }, // articles_count: 12345
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.equal(doc.getElementById('indexBanner').hidden, true);
});

test('index banner: hidden when the library is empty (nothing to index)', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.equal(doc.getElementById('indexBanner').hidden, true,
    'the empty-library message already covers that case');
});

test('index banner: hidden when every ZIM is indexed but the corpus is still empty', async (t) => {
  // The "0 of N not indexed" edge: articles_count = 0 with all ZIMs
  // already `ready` (e.g. article-less archives) — the banner's action
  // cannot fix that state, so it must not render a zero count.
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [
      { ...PENDING_ZIM, name: 'done_a', index_status: 'ready', index_progress: 1 },
      { ...PENDING_ZIM, name: 'done_b', index_status: 'ready', index_progress: 1 },
    ] } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.equal(doc.getElementById('indexBanner').hidden, true,
    'no "0 of N not indexed" banner when nothing is unindexed');
});

test('indexNowBtn click: fires POST /index with NO body + success toast', async (t) => {
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/index', body: { started: true, targets: 'all' } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('indexNowBtn').click();
  await tick();
  const post = calls.find((c) => c.url === '/index');
  assert.ok(post, 'POST /index sent');
  assert.equal(post.opts.method, 'POST');
  assert.equal(post.opts.body, undefined, 'no body = the bulk form');
  assert.equal(
    doc.getElementById('toast').textContent,
    'Indexing started — watch the cards for progress',
  );
});

test('indexNowBtn click: started: false → "already running" toast (accepted no-op)', async (t) => {
  // `POST /index` answers 200 + `started: false` when a run covering the
  // request is already in flight — the UI must show a distinct message
  // instead of claiming a new run started.
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/index', body: { started: false, targets: 'all' } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('indexNowBtn').click();
  await tick();
  const post = calls.find((c) => c.url === '/index');
  assert.ok(post, 'POST /index sent');
  assert.equal(
    doc.getElementById('toast').textContent,
    'Indexing is already running — nothing new started',
    'distinct message for the accepted no-op, not the success toast',
  );
});

test('indexNowBtn click: missing `started` field (older server) → success toast', async (t) => {
  // Tolerance: a server predating the `started` field omits it — the
  // response body is just `{ targets: 'all' }`. `undefined !== false`, so
  // the success path must hold.
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/index', body: { targets: 'all' } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('indexNowBtn').click();
  await tick();
  assert.equal(
    doc.getElementById('toast').textContent,
    'Indexing started — watch the cards for progress',
  );
});

test('indexNowBtn click: API failure → error toast, button re-enabled', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    {
      path: '/index',
      body: { status: 400, ok: false, json: async () => ({ error: 'names is empty' }) },
    },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('indexNowBtn').click();
  await tick();
  assert.equal(
    doc.getElementById('toast').textContent, 'Failed: names is empty');
  assert.ok(doc.getElementById('toast').className.includes('err'));
  assert.equal(doc.getElementById('indexNowBtn').disabled, false);
});

test('indexNowBtn click: auth rejection → admin-password toast', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    // The auth middleware's 401 body shape (src/serve/middleware.rs):
    // error "authentication required" + a hint.
    {
      path: '/index',
      body: {
        status: 401, ok: false,
        json: async () => ({ error: 'authentication required', hint: 'h' }),
      },
    },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('indexNowBtn').click();
  await tick();
  assert.equal(
    doc.getElementById('toast').textContent,
    'Admin password required — enter it when prompted',
    'the UX must name the admin password, not a raw HTTP code',
  );
});

test('pending card: no progress bar + plain "not indexed" label', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(!html.includes('class="prog"'),
    'a pending card must not imply work in progress (F9)');
  assert.ok(html.includes('status status-pending'), 'pill keeps its class');
  assert.ok(html.includes('>not indexed</span>'), 'plain label');
  assert.ok(!html.includes('>pending</span>'), 'raw status word not shown');
});

test('per-card Index button: present on pending + error cards only', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [
      PENDING_ZIM,
      { ...PENDING_ZIM, name: 'broken_zim', index_status: 'error' },
      { ...PENDING_ZIM, name: 'done_zim', index_status: 'ready', index_progress: 1 },
      ZIMS[0], // "indexing"
    ] } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.ok(doc.querySelector('[data-index="wiki_en_all_2024-06"]'),
    'pending card gets an Index button');
  assert.ok(doc.querySelector('[data-index="broken_zim"]'),
    'error card gets an Index button');
  assert.equal(doc.querySelector('[data-index="done_zim"]'), null,
    'ready card has no Index button');
  assert.equal(doc.querySelector('[data-index="wiki_en"]'), null,
    'indexing card has no Index button');
});

test('per-card Index button click: POST /index {"names":[name]} + toast', async (t) => {
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/index', body: { started: true, targets: ['wiki_en_all_2024-06'] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.querySelector('[data-index="wiki_en_all_2024-06"]').click();
  await tick();
  const post = calls.find((c) => c.url === '/index');
  assert.ok(post, 'POST /index sent');
  assert.equal(post.opts.method, 'POST');
  assert.deepEqual(JSON.parse(post.opts.body),
    { names: ['wiki_en_all_2024-06'] });
  assert.equal(doc.getElementById('toast').textContent,
    'Indexing started for wiki_en_all_2024-06');
});

test('per-card Index click: started: false → "already running" toast for that name', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/index', body: { started: false, targets: ['wiki_en_all_2024-06'] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.querySelector('[data-index="wiki_en_all_2024-06"]').click();
  await tick();
  assert.equal(
    doc.getElementById('toast').textContent,
    'Indexing is already running for wiki_en_all_2024-06 — nothing new started',
  );
});

test('matchCatalogBtn click: POST /catalog/match + toast + library refresh', async (t) => {
  let listCalls = 0;
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    {
      path: '/list',
      body: () => { listCalls += 1; return { zims: [PENDING_ZIM] }; },
    },
    { path: '/downloads', body: { downloads: [] } },
    {
      path: '/catalog/match',
      body: { matched: ['wiki_en_all_2024-06'], unindexed: 1, feed_entries: 500 },
    },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('matchCatalogBtn').click();
  await tick();
  const post = calls.find((c) => c.url === '/catalog/match');
  assert.ok(post, 'POST /catalog/match sent');
  assert.equal(post.opts.method, 'POST');
  assert.equal(post.opts.body, undefined, 'the match runs over the whole library');
  assert.equal(
    doc.getElementById('toast').textContent,
    'Catalog metadata applied to 1 ZIM');
  assert.ok(listCalls >= 2, 'the library re-fetched to show fresh metadata');
});

test('matchCatalogBtn click: zero matches → informational toast', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, articles_count: 0 } },
    { path: '/list', body: { zims: [PENDING_ZIM] } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/catalog/match', body: { matched: [], unindexed: 1, feed_entries: 42 } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  doc.getElementById('matchCatalogBtn').click();
  await tick();
  assert.equal(
    doc.getElementById('toast').textContent,
    'No unindexed ZIMs matched the catalog feed (42 entries)');
});

test('indexing cards start the 5 s poll; it stops when none are indexing', async (t) => {
  let zim = { ...ZIMS[0], index_status: 'indexing', index_progress: 0.5 };
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: () => ({ zims: [zim] }) },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, timers, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.equal(timers.intervals.filter((ms) => ms === 5000).length, 1,
    'the 5 s index poll started');
  zim = { ...zim, index_status: 'ready', index_progress: 1 };
  await window.loadLibrary();
  assert.ok(timers.cleared.length >= 1, 'polling stopped when settled');
  assert.equal(timers.intervals.filter((ms) => ms === 5000).length, 1,
    'no second poll was started');
});

test('idle refresh: suppressed while the index poll is active, resumes when it ends', async (t) => {
  // The 15 s idle refresh (idleLibraryRefresh) and the 5 s index poll both
  // fetch /health + /list — while the index poll is active the idle tick
  // must not double-poll the library, and it resumes once nothing is
  // indexing again.
  let listCalls = 0;
  let status = 'indexing';
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: () => {
      listCalls += 1;
      return { zims: [{ ...ZIMS[0], index_status: status,
        index_progress: status === 'indexing' ? 0.5 : 1 }] };
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, timers, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  // jsdom reports `document.hidden = true` (visibilityState "prerender") —
  // force visibility so the tick's visibility check doesn't mask the
  // poll-suppression behavior under test.
  Object.defineProperty(doc, 'hidden', { value: false, configurable: true });

  await window.loadLibrary(); // a ZIM is `indexing` → the 5 s poll starts
  assert.equal(timers.intervals.filter((ms) => ms === 5000).length, 1,
    'the 5 s index poll is active');
  const baseline = listCalls;

  window.idleLibraryRefresh();
  await tick();
  assert.equal(listCalls, baseline,
    'the idle tick must not re-fetch /list while the index poll runs');

  // Nothing indexing anymore → the index poll stops, the idle tick resumes.
  status = 'ready';
  await window.loadLibrary();
  assert.ok(timers.cleared.length >= 1, 'the index poll was cleared');
  const baseline2 = listCalls;
  window.idleLibraryRefresh();
  await tick();
  assert.equal(listCalls, baseline2 + 1,
    'the idle refresh resumes once the index poll ends');
});

// ── Per-ZIM embed toggle (delegated change event on #zims) ──────────────

test('embed toggle: change → PUT /settings/zim/<name> + success toast', async (t) => {
  const { fetchStub, calls } = routingFetch([
    ...libraryRoutes(),
    { path: '/settings/zim/wiki_en', body: {} },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const cb = doc.querySelector('[data-embed="wiki_en"]');
  cb.checked = true;
  cb.dispatchEvent(new window.Event('change', { bubbles: true }));
  await tick();
  const put = calls.find((c) => c.url === '/settings/zim/wiki_en');
  assert.ok(put, 'PUT sent');
  assert.equal(put.opts.method, 'PUT');
  assert.deepEqual(JSON.parse(put.opts.body), { embed_enabled: true });
  assert.equal(doc.getElementById('toast').textContent, 'Embedding enabled for wiki_en');
  assert.ok(doc.getElementById('toast').className.includes('ok'));
});

test('embed toggle: success writes through to zimsData (filter re-render keeps it)', async (t) => {
  const { fetchStub } = routingFetch([
    ...libraryRoutes(),
    { path: '/settings/zim/wiki_en', body: {} },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  // Fixture starts embed-enabled; toggle off, then force a re-render from
  // zimsData via the filter box. Without the write-through the rebuilt card
  // would show the stale checked=true until the 15 s refresh.
  const cb = doc.querySelector('[data-embed="wiki_en"]');
  cb.checked = false;
  cb.dispatchEvent(new window.Event('change', { bubbles: true }));
  await tick();
  // Re-render straight from zimsData (the filter box debounces ~150 ms;
  // renderZims is the exact path it takes).
  window.renderZims();
  const rebuilt = doc.querySelector('[data-embed="wiki_en"]');
  assert.ok(rebuilt, 'card re-rendered under the filter');
  assert.equal(rebuilt.checked, false, 're-render reflects the saved state');
});

test('embed toggle: API failure → error toast + checkbox reverted', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes([
    { path: '/settings/zim/wiki_en', body: () => { throw new Error('denied'); } },
  ]));
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const cb = doc.querySelector('[data-embed="wiki_en"]');
  cb.checked = false; // user toggles off
  cb.dispatchEvent(new window.Event('change', { bubbles: true }));
  await tick();
  assert.equal(cb.checked, true, 'checkbox reverted');
  assert.equal(doc.getElementById('toast').textContent, 'Save failed: denied');
  assert.ok(doc.getElementById('toast').className.includes('err'));
});

// ── Downloads: loadDownloads / renderDownloads / polling ────────────────

test('loadDownloads: fetch error → visible error state, keeps retrying', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads', body: () => { throw new Error('nope'); } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  await window.loadDownloads(); // must not throw
  // The silent-blank behavior is gone: the section says WHY it is blank.
  assert.ok(
    doc.getElementById('dlList').innerHTML.includes('Downloads unavailable: nope'),
    'visible error state instead of a blank section',
  );
});

test('loadDownloads: no downloads → empty message, no polling', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes());
  const { window, doc, timers, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadDownloads();
  assert.ok(doc.getElementById('dlList').innerHTML.includes('No downloads yet'));
  const noPoll = timers.intervals.filter((ms) => ms === 3000).length;
  assert.equal(noPoll, 0, 'no polling when nothing active');
});

test('loadDownloads: active download keeps polling; a drained queue stops it', async (t) => {
  let active = true;
  const dlBody = () => ({
    downloads: [{ id: 1, status: active ? 'downloading' : 'complete' }],
  });
  const { fetchStub } = routingFetch(libraryRoutes([
    { path: '/downloads', body: dlBody },
  ]));
  const { window, timers, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadDownloads();
  const dlTimers = () => [...timers.pending.values()].filter(x => x.ms === 3000).length;
  assert.equal(dlTimers(), 1, 'one 3 s poll scheduled (startPoll, dlPoll guard)');
  // Fire the poll while active: it re-schedules itself.
  await timers.flush(3000);
  assert.equal(dlTimers(), 1, 'active → poll continues');
  // Drained: the fired poll stops instead of re-arming.
  active = false;
  await timers.flush(3000);
  assert.equal(dlTimers(), 0, 'drained queue stops the poll');
});

test('renderDownloads: empty list message', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  window.renderDownloads([]);
  assert.ok(doc.getElementById('dlList').innerHTML.includes('No downloads yet'));
});

test('renderDownloads: queued item has muted progress bar + Cancel button', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  const queued = { id: 7, name: 'a.zim', url: 'magnet:?xt=1', status: 'queued', progress: 0.45 };
  window.renderDownloads([queued]);
  const html = doc.getElementById('dlList').innerHTML;
  assert.ok(html.includes('45%'));
  assert.ok(html.includes('data-id="7"'), 'cancel button carries id');
  assert.ok(html.includes('var(--muted)'));
  assert.ok(html.includes('>queued</span>'));
});

test('renderDownloads: downloading item shows speed + ETA in detail line', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  window.renderDownloads([{
    id: 1, name: 'b.zim', url: 'https://x/b.zim', status: 'downloading',
    progress: 1.2, // > 1 must clamp
    speed_bps: 1048576, up_speed_bps: 2048, eta_secs: 90,
  }]);
  const html = doc.getElementById('dlList').innerHTML;
  assert.ok(html.includes('width:100%'), 'progress clamped to 100%');
  assert.ok(html.includes('100% · 1.0 MB/s · ▲ 2.0 KB/s · ETA 1m 30s'));
});

test('renderDownloads: seeding item shows upload speed, ratio, seeders', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  window.renderDownloads([{
    id: 2, name: 'c.zim', url: 'u', status: 'seeding',
    up_speed_bps: 4096, ratio: 1.256, num_seeds: 3,
  }]);
  const html = doc.getElementById('dlList').innerHTML;
  assert.ok(html.includes('▲ 4.0 KB/s · ratio 1.26 · 3 seeders'));
  assert.ok(!html.includes('Cancel'), 'no cancel button when seeding');
});

test('renderDownloads: error download renders escaped error detail', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  const errDl = { id: 3, name: 'd.zim', url: 'u', status: 'error', error: '404 <gone>' };
  window.renderDownloads([errDl]);
  const dlHtml = doc.getElementById('dlList').innerHTML;
  assert.ok(dlHtml.includes('<span class="err">404 &lt;gone&gt;</span>'));
});

// Regression (2026-01 review, Bugs L2): the date cell is an innerHTML sink and
// `fmtDate` returns its input verbatim when it cannot parse it
// (`isNaN(d) ? String(s)`), so an unparseable `created_at` used to land in the
// DOM unescaped while every neighbouring field went through `esc`.
test('renderDownloads: an unparseable created_at is escaped, not injected', (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  const hostile = '<img src=x onerror=alert(1)>';
  window.renderDownloads([
    { id: 9, name: 'e.zim', url: 'u', status: 'complete', created_at: hostile },
  ]);
  const dlList = doc.getElementById('dlList');
  assert.ok(
    dlList.innerHTML.includes('&lt;img src=x onerror=alert(1)&gt;'),
    `the value must be shown escaped, got: ${dlList.innerHTML}`,
  );
  assert.equal(
    dlList.querySelectorAll('img').length,
    0,
    'no element may be created from a date string',
  );
  const cell = dlList.querySelector('.dl-date');
  assert.equal(
    cell.textContent,
    hostile,
    'fmtDate echoes an unparseable value, so it must arrive as text',
  );
  // A real timestamp still renders as a formatted date (the fix must not
  // break the normal path).
  window.renderDownloads([
    { id: 10, name: 'f.zim', url: 'u', status: 'complete', created_at: '2026-01-02T03:04:05Z' },
  ]);
  const date = doc.getElementById('dlList').querySelector('.dl-date');
  assert.ok(date.textContent.length > 0, 'formatted date still shown');
  assert.ok(!/[<>]/.test(date.textContent), 'and it is plain text');
});

// ── addDownload ─────────────────────────────────────────────────────────

test('addDownload: empty URL → error toast, no request', async (t) => {
  const { fetchStub, calls } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  doc.getElementById('dlUrl').value = '   ';
  await window.addDownload();
  assert.equal(calls.filter((c) => c.opts && c.opts.method === 'POST').length, 0);
  assert.equal(doc.getElementById('toast').textContent, 'Enter a URL or magnet link');
  assert.equal(doc.getElementById('dlAdd').disabled, false);
});

test('addDownload: posts URL (+name), clears inputs, toasts, refreshes', async (t) => {
  const { fetchStub, calls } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  doc.getElementById('dlUrl').value = ' magnet:?xt=abc ';
  doc.getElementById('dlName').value = 'My ZIM';
  await window.addDownload();
  await tick();
  const post = calls.find((c) => c.opts && c.opts.method === 'POST');
  assert.equal(post.url, '/downloads');
  assert.deepEqual(JSON.parse(post.opts.body), { url: 'magnet:?xt=abc', name: 'My ZIM' });
  assert.equal(doc.getElementById('dlUrl').value, '');
  assert.equal(doc.getElementById('dlName').value, '');
  assert.equal(doc.getElementById('toast').textContent, 'Download queued');
  const dlListHtml = doc.getElementById('dlList').innerHTML;
  assert.ok(dlListHtml.includes('No downloads yet'), 'list refreshed from server');
});

test('addDownload: name left blank → omitted from body', async (t) => {
  const { fetchStub, calls } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  doc.getElementById('dlUrl').value = 'u';
  await window.addDownload();
  await tick();
  const post = calls.find((c) => c.opts && c.opts.method === 'POST');
  const body = JSON.parse(post.opts.body);
  assert.equal(body.url, 'u');
  assert.equal('name' in body, false);
});

test('addDownload: API error → "Failed: <msg>" toast', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    {
      path: '/downloads',
      body: ({ opts }) => (opts && opts.method === 'POST'
        ? { status: 400, ok: false, json: async () => ({ error: 'bad magnet' }) }
        : { downloads: [] }),
    },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  doc.getElementById('dlUrl').value = 'u';
  await window.addDownload();
  await tick();
  assert.equal(doc.getElementById('toast').textContent, 'Failed: bad magnet');
});

// ── cancelDownload ──────────────────────────────────────────────────────

test('cancelDownload: DELETE ok → list refreshed', async (t) => {
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads/5', body: {} },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.cancelDownload(5);
  await tick(); // cancelDownload refreshes the list without awaiting it
  assert.equal(calls.find((c) => c.url === '/downloads/5').opts.method, 'DELETE');
  assert.ok(doc.getElementById('dlList').innerHTML.includes('No downloads yet'));
  assert.equal(doc.getElementById('toast').textContent, 'Download cancelled');
});

test('cancelDownload: non-ok response → error toast with the server message', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads/5',
      body: { status: 404, ok: false, json: async () => ({ error: 'download 5 not found' }) } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.cancelDownload(5);
  // apiJson surfaces the handler's precise error text (CancelOutcome::NotFound),
  // not a bare status code.
  assert.equal(doc.getElementById('toast').textContent,
    'Cancel failed: download 5 not found');
});

test('dlList click: delegated to cancelDownload via data-id', async (t) => {
  const { fetchStub, calls } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads/9', body: {} },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  // Materialize a cancel button (the empty list from /downloads has none).
  doc.getElementById('dlList').innerHTML = '<button class="btn" data-id="9">Cancel</button>';
  doc.querySelector('[data-id="9"]').click();
  await tick();
  assert.equal(calls.find((c) => c.url === '/downloads/9').opts.method, 'DELETE');
});

// ── Status bar: degraded DB + index-build signals (UI review P2/P3) ──────

test('loadLibrary: degraded /health (503 + body) still renders library + chip', async (t) => {
  const degraded = {
    status: 'degraded', version: '9.9.9', articles_count: 7,
    db_connected: false, qbit_connected: true, degraded: ['db'],
    index: { building: false },
  };
  const { fetchStub } = routingFetch([
    // A 503 whose BODY is the point: the library lists from memory, and
    // the bar must show which branch is degraded — not "Error loading".
    { path: '/health', body: { status: 503, ok: false, json: async () => degraded } },
    { path: '/list', body: { zims: ZIMS } },
    { path: '/downloads', body: { downloads: [] } },
    { path: '/db-stats', body: () => { throw new Error('db down'); } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const bar = doc.getElementById('statusBar').innerHTML;
  assert.ok(bar.includes('Database: degraded'), 'degraded chip names the DB');
  assert.ok(bar.includes('db'), 'the degraded branch list is surfaced');
  assert.ok(!bar.includes('Error loading library'), 'the library did not die on the 503');
  // The ZIM cards still rendered (memory-backed /list) — the old code died
  // here with "Error loading library: HTTP 503".
  assert.ok(doc.getElementById('zims').innerHTML.includes('wiki_en'), 'cards render');
});

test('loadLibrary: index.building=true shows the building chip', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes([
    {
      path: '/health',
      body: { ...HEALTH, index: { building: true } },
    },
  ]));
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  assert.ok(
    doc.getElementById('statusBar').textContent.includes('vector index building'),
    'the hours-long CREATE INDEX gets its honest chip',
  );
});

// ── Category override (per-card categorize) ──────────────────────────────

test('categorize: prompt → PUT /settings/zim/<name> {category} + card regroup', async (t) => {
  const { fetchStub, calls } = routingFetch([
    ...libraryRoutes(),
    { path: '/settings/zim/wiki_en', body: { ok: true, name: 'wiki_en' } },
  ]);
  const { window, doc, close } = loadIndex({
    fetch: fetchStub, prompt: () => 'Reference',
  });
  t.after(close);
  await window.loadLibrary();
  doc.querySelector('[data-cat="wiki_en"]').click();
  await tick();
  const put = calls.find((c) => c.url === '/settings/zim/wiki_en');
  assert.equal(put.opts.method, 'PUT');
  assert.deepEqual(JSON.parse(put.opts.body), { category: 'Reference' });
  assert.ok(doc.getElementById('toast').textContent.includes('Reference'));
  // The card jumped to the overridden category (write-through + re-render).
  assert.ok(doc.getElementById('zims').innerHTML.includes('Reference'), 'group header');
});

test('categorize: cancelled prompt → no request', async (t) => {
  const { fetchStub, calls } = routingFetch(libraryRoutes());
  const { window, doc, close } = loadIndex({ fetch: fetchStub, prompt: () => null });
  t.after(close);
  await window.loadLibrary();
  doc.querySelector('[data-cat="wiki_en"]').click();
  await tick();
  assert.ok(!calls.some((c) => c.url.startsWith('/settings/zim/')), 'cancel is inert');
});

// ── Collections panel ─────────────────────────────────────────────────────

const COLLECTIONS = {
  collections: [
    { id: 3, name: 'ref', label: 'Reference', zim_names: ['wiki_en'], is_favorite: false },
  ],
};

test('collections: render + favorite click → PUT is_favorite', async (t) => {
  const { fetchStub, calls } = routingFetch([
    ...libraryRoutes(),
    { path: '/collections', body: COLLECTIONS },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  void window;
  t.after(close);
  await tick();
  const list = doc.getElementById('colList').innerHTML;
  assert.ok(list.includes('Reference'), 'label rendered');
  assert.ok(list.includes('wiki_en'), 'members rendered');
  doc.querySelector('[data-colact="fav"]').click();
  await tick();
  const put = calls.find((c) => c.url === '/collections/3');
  assert.equal(put.opts.method, 'PUT');
  assert.deepEqual(JSON.parse(put.opts.body), { is_favorite: true });
});

test('collections: empty list gets the explainer, not blank space', async (t) => {
  const { fetchStub } = routingFetch([
    ...libraryRoutes(),
    { path: '/collections', body: { collections: [] } },
  ]);
  const { doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await tick();
  assert.ok(
    doc.getElementById('colList').textContent.includes('No collections yet'),
    'first-run guidance instead of a bare heading',
  );
});

// ── Downloads: capped render, created_at, show-older ─────────────────────

test('renderDownloads: >cap rows show a "show older" button that extends', async (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  const many = Array.from({ length: 31 }, (_, i) => ({
    id: i + 1, name: `z${i}.zim`, url: 'magnet:u', status: 'complete',
  }));
  window.renderDownloads(many);
  const list = doc.getElementById('dlList');
  assert.equal(list.querySelectorAll('.dl-item').length, 30, 'capped at 30 rows');
  const more = list.querySelector('[data-dlmore]');
  assert.ok(more && more.textContent.includes('1 older'), 'show-older button');
  more.click();
  assert.equal(
    doc.querySelectorAll('#dlList .dl-item').length, 31, 'extended after click',
  );
});

test('renderDownloads: rows carry the created_at date (raw value in title)', async (t) => {
  const { window, doc, close } = loadIndex();
  t.after(close);
  window.renderDownloads([{
    id: 1, name: 'a.zim', url: 'magnet:u', status: 'complete',
    created_at: '2026-01-02T03:04:05Z',
  }]);
  const want = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium' })
    .format(new Date('2026-01-02T03:04:05Z'));
  const span = doc.querySelector('#dlList .dl-date');
  assert.equal(span.textContent, want, 'short local date');
  assert.equal(span.getAttribute('title'), '2026-01-02T03:04:05Z', 'raw in tooltip');
});

test('cancel button disables while the DELETE is in flight, re-enables on failure', async (t) => {
  let release;
  const gate = new Promise((r) => { release = r; });
  const { fetchStub } = routingFetch([
    ...libraryRoutes(),
    {
      path: '/downloads/7',
      body: async () => { await gate; throw new Error('nope'); },
    },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  window.renderDownloads([{ id: 7, name: 'a', url: 'u', status: 'downloading', progress: 0.2 }]);
  const btn = doc.querySelector('[data-id="7"]');
  btn.click();
  assert.equal(btn.disabled, true, 'double-click window closed');
  release();
  await tick();
  assert.equal(btn.disabled, false, 'restored after the failed cancel');
  assert.ok(doc.getElementById('toast').textContent.includes('nope'));
});

// ── Recent activity strip (GET /audit?limit=8) ───────────────────────────

test('loadLibrary: activity strip renders events + headline', async (t) => {
  const recent = {
    events: [
      { id: 9, ts: new Date().toISOString(), category: 'download',
        action: 'download.queued', actor: 'admin', status: 'ok',
        target: 'wikipedia.zim' },
      { id: 8, ts: new Date().toISOString(), category: 'task',
        action: 'index.failed', status: 'error' },
    ],
    max_id: 9,
    total: 137,
  };
  const { fetchStub } = routingFetch(libraryRoutes([{ path: '/audit', body: recent }]));
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const box = doc.getElementById('activityBox');
  assert.equal(box.hidden, false, 'strip visible when the log answers');
  const body = doc.getElementById('activityBody').innerHTML;
  assert.ok(body.includes('download.queued'), 'action rendered');
  assert.ok(body.includes('wikipedia.zim'), 'target rendered');
  assert.ok(body.includes('error'), 'failing status rendered');
  assert.ok(doc.getElementById('activitySum').textContent.includes('137'),
    'headline carries the total');
});

test('loadLibrary: failed /audit hides the activity strip', async (t) => {
  const { fetchStub } = routingFetch(libraryRoutes([
    { path: '/audit', body: () => { throw new Error('offline'); } },
  ]));
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary(); // the failure must not take the library down
  assert.equal(doc.getElementById('activityBox').hidden, true,
    'strip hides when the endpoint fails');
  assert.ok(doc.getElementById('statusBar').innerHTML.includes('v1.2.3'),
    'library itself still rendered');
});
