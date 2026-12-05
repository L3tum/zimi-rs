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
  <div class="index-banner" id="indexBanner" hidden>
    <span id="indexBannerText"></span>
    <span class="banner-actions">
      <button class="btn btn-sm" id="matchCatalogBtn">Match catalog</button>
      <button class="btn btn-sm btn-primary" id="indexNowBtn">Index pending ZIMs</button>
    </span>
  </div>
  <div class="filter-bar" id="filterBar" hidden>
    <input type="text" id="zimFilterText">
    <select id="zimFilterCategory"></select>
    <select id="zimFilterLanguage"></select>
    <select id="zimFilterStatus"></select>
  </div>
  <div id="zims"></div>
  <input type="text" id="dlUrl">
  <input type="text" id="dlName">
  <button id="dlAdd">Add</button>
  <div id="dlList"></div>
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

const HEALTH = { version: '1.2.3', articles_count: 12345, qbit_connected: true };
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

test('loadLibrary: qbit_connected=false shows bad dot + "not configured"', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: { ...HEALTH, qbit_connected: false } },
    { path: '/list', body: { zims: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const bar = doc.getElementById('statusBar').innerHTML;
  assert.ok(bar.includes('dot bad'));
  assert.ok(bar.includes('qBittorrent not configured'));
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
  assert.ok(html.includes('<span class="badge badge-cat">Wiki</span>'), 'user category badge');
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
  const catOpts = [...doc.getElementById('zimFilterCategory').children]
    .map((o) => o.value);
  assert.deepEqual(catOpts, ['', 'Wiki'], 'All + derived/user category');
  const langOpts = [...doc.getElementById('zimFilterLanguage').children]
    .map((o) => o.value);
  assert.deepEqual(langOpts, ['', 'eng']);
  const statusOpts = [...doc.getElementById('zimFilterStatus').children]
    .map((o) => o.value);
  assert.deepEqual(statusOpts, ['', 'indexing']);
});

test('renderZims: category filter hides non-matching ZIMs', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: {
      zims: [
        ZIMS[0], // category "Wiki"
        { ...ZIMS[0], name: 'ref_fr', display_title: 'Reference FR',
          category: 'Reference', index_status: 'done', index_progress: 1 },
      ],
    } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  const sel = doc.getElementById('zimFilterCategory');
  assert.deepEqual(
    [...sel.children].map((o) => o.value), ['', 'Reference', 'Wiki'],
    'both categories in the select (sorted)',
  );
  sel.value = 'Reference';
  sel.dispatchEvent(new window.Event('change'));
  const html = doc.getElementById('zims').innerHTML;
  assert.ok(html.includes('Reference FR'), 'matching ZIM stays');
  assert.ok(!html.includes('Wiki EN'), 'non-matching ZIM hidden');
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
  // User category empty → name-derived category badge.
  assert.ok(html.includes('<span class="badge badge-cat">Wikipedia</span>'));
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

test('loadDownloads: fetch error is silent (no status update)', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads', body: () => { throw new Error('nope'); } },
  ]);
  const { window, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.loadLibrary();
  await window.loadDownloads(); // must not throw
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

test('loadDownloads: active download starts polling once; none stops it', async (t) => {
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
  assert.equal(
    timers.intervals.filter((ms) => ms === 3000).length, 1,
    'top-level + this call share one poll (dlPoll guard)',
  );
  active = false;
  await window.loadDownloads();
  assert.ok(timers.cleared.length >= 1, 'polling stopped');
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
});

test('cancelDownload: non-ok response → error toast', async (t) => {
  const { fetchStub } = routingFetch([
    { path: '/health', body: HEALTH },
    { path: '/list', body: { zims: [] } },
    { path: '/downloads/5', body: { status: 404, ok: false, json: async () => ({}) } },
    { path: '/downloads', body: { downloads: [] } },
  ]);
  const { window, doc, close } = loadIndex({ fetch: fetchStub });
  t.after(close);
  await window.cancelDownload(5);
  assert.equal(doc.getElementById('toast').textContent, 'Cancel failed: 404');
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
