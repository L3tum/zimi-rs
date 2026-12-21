// Real-DOM tests for the catalog page (web/catalog.html + web/catalog.js).
//
// Boots the actual page via bootPage() (tests/web/jsdom.mjs) so the real
// HTML wiring (filter selects, rows tbody, more-button) is what runs —
// the same gap the smoke tests close for the other pages — plus targeted
// behavior tests for the render/filter/queue logic, modeled on
// tests/web/index.test.mjs.
//
// Data shape (GET /catalog, src/serve/handlers/catalog.rs):
//   { configured, fetched_at, count,
//     entries: [{ name, title, updated, download_url, downloaded }] }
//
// Run: node --test tests/web/catalog.test.mjs   (or: make web-test)

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { bootPage, tick } from './jsdom.mjs';

// A catalog entry (CatalogEntryResponse shape).
const entry = (over = {}) => ({
  name: 'wikipedia_en_all_maxi_2024-06',
  title: 'Wikipedia (en) — Maximum',
  updated: '2024-07-01T00:00:00Z',
  download_url: 'https://download.kiwix.org/zim/wikipedia/wikipedia_en_all_maxi_2024-06.zim',
  downloaded: false,
  ...over,
});

const ENTRIES = [
  entry(), // available
  entry({
    name: 'ted2024_multimaxi_2024-04',
    title: 'TED Talks (multimaxi)',
    download_url: 'https://download.kiwix.org/zim/ted/ted2024_multimaxi_2024-04.zim',
    downloaded: true,
  }),
];

// Default fetch: loud failure if a test forgets to stub a route.
function catalogFetch({ entries = ENTRIES, downloads = [] } = {}) {
  const calls = [];
  const handler = (url, opts) => {
    calls.push({ url, opts });
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: entries.length, entries,
        }),
      });
    }
    if (url === '/downloads') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({ downloads }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  return { handler, calls };
}

const rowsOf = (doc) => doc.getElementById('rows').querySelectorAll('tr');
const rowTitles = (doc) =>
  [...rowsOf(doc)].map((r) => r.querySelector('.t-title').textContent);

test('catalog: unconfigured state shows the not-configured panel, no table', async (t) => {
  const handler = (url) => {
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({ configured: false, fetched_at: null, count: 0, entries: [] }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.equal(booted.errors.length, 0, booted.errors.map((e) => e.message).join('; '));
  assert.equal(booted.doc.getElementById('notConfigured').hidden, false, 'panel visible');
  assert.equal(booted.doc.getElementById('catTable').hidden, true, 'table hidden');
  assert.equal(booted.doc.getElementById('filtersBar').hidden, true, 'filter row hidden');
});

test('catalog: downloaded entry shows the badge and no Download button', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.equal(booted.errors.length, 0, booted.errors.map((e) => e.message).join('; '));
  const rows = rowsOf(booted.doc);
  assert.equal(rows.length, 2);
  // Row 2 (ted2024… downloaded:true).
  const html = rows[1].innerHTML;
  assert.ok(html.includes('badge-downloaded'), 'downloaded badge rendered');
  assert.ok(html.includes('Downloaded'));
  assert.equal(rows[1].querySelector('.dl-btn'), null, 'no Download button when downloaded');
});

test('catalog: available entry shows a Download button carrying its URL', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const btn = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  assert.ok(btn, 'Download button rendered');
  assert.equal(btn.dataset.url, ENTRIES[0].download_url, 'data-url carries the acquisition URL');
});

test('catalog: queued download (GET /downloads) flips the entry to Queued…', async (t) => {
  const { handler } = catalogFetch({
    downloads: [{ id: 1, url: ENTRIES[0].download_url, status: 'downloading' }],
  });
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const row = rowsOf(booted.doc)[0];
  assert.ok(row.innerHTML.includes('badge-queued'), 'queued badge rendered');
  const btn = row.querySelector('.dl-btn');
  assert.equal(btn.disabled, true, 'queued button disabled');
  assert.equal(btn.textContent.trim(), 'Queued…');
});

test('catalog: name-based queued state — .meta4 entry queued via row name', async (t) => {
  // Kiwix v2 feed: the entry's download_url is a `.zim.meta4` metalink.
  // The queue row's URL is the RESOLVED mirror URL (the server rewrites
  // it on enqueue), so URL matching misses the row — the row's `name`
  // (the ZIM stem) is what matches the entry.
  const entries = [entry({
    name: 'devdocs_en_influxdata_2026-10',
    title: 'Devdocs (en)',
    download_url:
      'https://download.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim.meta4',
  })];
  const { handler } = catalogFetch({
    entries,
    downloads: [{
      id: 9,
      name: 'devdocs_en_influxdata_2026-10',
      url: 'https://mirror.example/zim/devdocs/devdocs_en_influxdata_2026-10.zim',
      status: 'queued',
    }],
  });
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const row = rowsOf(booted.doc)[0];
  assert.ok(row.innerHTML.includes('badge-queued'),
    'queued badge via the row-name match (URLs differ)');
  assert.equal(row.querySelector('.dl-btn').disabled, true,
    'queued button disabled');
});

test('catalog: name-based queued state — .zim-suffixed row name still matches', async (t) => {
  // A plain direct .zim download's row name keeps the .zim suffix
  // (the server's default_download_name) — the page strips it to reach
  // the stem convention the catalog entries use. The row URL does NOT
  // match the entry's download_url, so only the name path can claim it.
  const { handler } = catalogFetch({
    downloads: [{
      id: 5,
      name: 'wikipedia_en_all_maxi_2024-06.zim',
      url: 'https://unrelated.example/other-host.zim',
      status: 'downloading',
    }],
  });
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const row = rowsOf(booted.doc)[0];
  assert.ok(row.innerHTML.includes('badge-queued'),
    'queued badge via the normalized row-name match');
});

test('catalog: text filter matches title or name (debounced ~150 ms)', async (t) => {
  const { handler } = catalogFetch();
  // Fake timers (bootPage timers: true): the page's ~150 ms debounce
  // setTimeout is captured by the harness instead of scheduled on the
  // real clock, so the test fires it deterministically with
  // timers.flush(150) — no real-time wait, no load-induced flake on CI.
  const booted = bootPage('catalog.html', { fetchHandler: handler, timers: true });
  t.after(() => booted.window.close());
  await tick();
  const q = booted.doc.getElementById('q');
  // The text filter render is debounced (~150 ms, web/catalog.js): fire
  // the captured debounce timer before each keystroke assertion.
  q.value = 'wikipedia';
  q.dispatchEvent(new booted.window.Event('input'));
  await booted.timers.flush(150);
  assert.deepEqual(rowTitles(booted.doc), ['Wikipedia (en) — Maximum']);
  q.value = 'ted2024_multimaxi'; // matches the raw name, not the title
  q.dispatchEvent(new booted.window.Event('input'));
  await booted.timers.flush(150);
  assert.deepEqual(rowTitles(booted.doc), ['TED Talks (multimaxi)']);
  q.value = 'zzz';
  q.dispatchEvent(new booted.window.Event('input'));
  await booted.timers.flush(150);
  assert.equal(rowsOf(booted.doc).length, 0);
  assert.equal(booted.doc.getElementById('emptyBox').hidden, false, 'no-match message shown');
});

test('catalog: category + language selects filter by the name-derived values', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const doc = booted.doc;
  // Selects populated from the data: Wikipedia/Ted2024 categories, 'en' language.
  assert.deepEqual(
    [...doc.getElementById('catFilter').children].map((o) => o.value),
    ['', 'Ted2024', 'Wikipedia'],
  );
  assert.deepEqual(
    [...doc.getElementById('langFilter').children].map((o) => o.value),
    ['', 'en'],
    "ted2024_multimaxi… has no language segment → only 'en' offered",
  );
  doc.getElementById('catFilter').value = 'Wikipedia';
  doc.getElementById('catFilter').dispatchEvent(new booted.window.Event('change'));
  assert.deepEqual(rowTitles(doc), ['Wikipedia (en) — Maximum']);
  doc.getElementById('langFilter').value = 'en';
  doc.getElementById('langFilter').dispatchEvent(new booted.window.Event('change'));
  assert.equal(rowsOf(doc).length, 1, 'language filter keeps the Wikipedia row');
});

test('catalog: availability filter shows only downloaded / only not-downloaded', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const doc = booted.doc;
  const avail = doc.getElementById('availFilter');
  avail.value = 'yes';
  avail.dispatchEvent(new booted.window.Event('change'));
  assert.deepEqual(rowTitles(doc), ['TED Talks (multimaxi)'], 'only the downloaded entry');
  avail.value = 'not';
  avail.dispatchEvent(new booted.window.Event('change'));
  assert.deepEqual(rowTitles(doc), ['Wikipedia (en) — Maximum'], 'only the available entry');
});

test('catalog: chunked rendering — 100 of 150 rows, "Show 50 more" extends', async (t) => {
  const many = Array.from({ length: 150 }, (_, i) => entry({
    name: `wikipedia_en_vol${i}_2024-01`,
    title: `Volume ${i}`,
    download_url: `https://download.kiwix.org/zim/wikipedia/vol${i}.zim`,
  }));
  const { handler } = catalogFetch({ entries: many });
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const doc = booted.doc;
  assert.equal(rowsOf(doc).length, 100, 'first chunk of 100 rendered');
  const moreBtn = doc.getElementById('moreBtn');
  assert.equal(doc.getElementById('moreWrap').hidden, false, 'more button visible');
  assert.equal(moreBtn.textContent, 'Show 50 more');
  moreBtn.dispatchEvent(new booted.window.Event('click'));
  assert.equal(rowsOf(doc).length, 150, 'extended to all matching rows');
  assert.equal(doc.getElementById('moreWrap').hidden, true, 'more button gone');
  assert.equal(doc.getElementById('count').textContent, '150 of 150 entries');
});

test('catalog: Download click POSTs /downloads {url} and re-renders Queued…', async (t) => {
  const calls = [];
  const dlList = []; // mirrors the server: a POSTed download appears in GETs
  const handler = (url, opts) => {
    calls.push({ url, opts });
    if (url === '/downloads') {
      if (opts && opts.method === 'POST') {
        const body = JSON.parse(opts.body);
        dlList.push({ id: 1, url: body.url, status: 'queued' });
        return Promise.resolve({ status: 200, ok: true, json: async () => ({}) });
      }
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({ downloads: dlList }),
      });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: ENTRIES.length, entries: ENTRIES,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const btn = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  btn.dispatchEvent(new booted.window.MouseEvent('click', { bubbles: true }));
  await tick();
  const post = calls.find((c) => c.opts && c.opts.method === 'POST');
  assert.ok(post, 'POST issued');
  assert.equal(post.url, '/downloads');
  assert.deepEqual(JSON.parse(post.opts.body), { url: ENTRIES[0].download_url });
  // The re-poll after the POST sees the queued download → Queued… state.
  const row = rowsOf(booted.doc)[0];
  assert.ok(row.innerHTML.includes('badge-queued'), 'entry now Queued…');
  assert.equal(row.querySelector('.dl-btn').disabled, true);
  assert.equal(
    booted.doc.getElementById('toast').textContent, 'Download queued',
  );
});

test('catalog: footer line carries the entry count and feed fetch timestamp', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const footer = booted.doc.getElementById('catFooter');
  assert.equal(footer.hidden, false);
  assert.ok(footer.textContent.includes('2 entries'), 'entry count in the footer');
  // The raw RFC 3339 stamp became a short local date (fmtDate) — compare
  // against the same formatter the page uses so the test stays locale-true.
  const want = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium' })
    .format(new Date('2026-01-01T00:00:00Z'));
  assert.ok(
    footer.textContent.includes(`fetched ${want}`), `fetch date (medium) in the footer`,
  );
});

test('catalog: GET /catalog failure shows a status bar error, not the table', async (t) => {
  const handler = (url) => {
    if (url === '/catalog') {
      return Promise.resolve({
        status: 500, ok: false,
        json: async () => ({ error: 'internal server error' }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.equal(booted.errors.length, 0, booted.errors.map((e) => e.message).join('; '));
  assert.equal(
    booted.doc.getElementById('statusBar').textContent,
    'Could not load catalog: internal server error',
  );
  assert.equal(booted.doc.getElementById('catTable').hidden, true, 'table stays hidden');
  assert.equal(
    booted.doc.getElementById('notConfigured').hidden, true,
    'a failure is not the unconfigured state',
  );
});

test('catalog: configured but empty feed hides the table without a no-match message', async (t) => {
  const handler = (url) => {
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: 0, entries: [],
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.equal(booted.doc.getElementById('catTable').hidden, true, 'empty feed → no table');
  // A configured-but-empty feed now says so (it used to render NOTHING,
  // indistinguishable from a broken page) — but it is NOT the no-match
  // filter message.
  const empty = booted.doc.getElementById('emptyBox');
  assert.equal(empty.hidden, false, 'empty feed gets a message');
  assert.ok(empty.textContent.includes('feed is empty'), 'the feed-empty wording');
  assert.ok(!empty.textContent.includes('match your filter'), 'not the no-match wording');
});

test('catalog: POST /downloads failure → error toast + Download button restored', async (t) => {
  const handler = (url, opts) => {
    if (url === '/downloads') {
      if (opts && opts.method === 'POST') {
        return Promise.resolve({
          status: 400, ok: false,
          json: async () => ({ error: 'invalid URL' }),
        });
      }
      return Promise.resolve({ status: 200, ok: true, json: async () => ({ downloads: [] }) });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: ENTRIES.length, entries: ENTRIES,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const btn = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  btn.dispatchEvent(new booted.window.MouseEvent('click', { bubbles: true }));
  await tick();
  assert.equal(
    booted.doc.getElementById('toast').textContent,
    'Download failed: invalid URL',
  );
  assert.ok(
    booted.doc.getElementById('toast').className.includes('err'),
    'error toast styling',
  );
  const restored = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  assert.ok(restored, 'Download button restored after the failed POST');
  assert.equal(restored.disabled, false, 'button re-enabled');
  assert.equal(restored.textContent.trim(), 'Download');
});

test('catalog: queue draining re-derives downloaded flags from GET /list', async (t) => {
  // Feed says nothing is downloaded; one entry starts queued. When the
  // queue drains and the local library now holds that ZIM (GET /list),
  // its row must flip to Downloaded.
  const wikiUrl = ENTRIES[0].download_url;
  let dlQueue = [{ id: 1, url: wikiUrl, status: 'downloading' }];
  let zimsLocal = [];
  const handler = (url, opts) => {
    if (url === '/downloads') {
      if (opts && opts.method === 'POST') {
        return Promise.resolve({ status: 200, ok: true, json: async () => ({}) });
      }
      return Promise.resolve({ status: 200, ok: true, json: async () => ({ downloads: dlQueue }) });
    }
    if (url === '/list') {
      return Promise.resolve({ status: 200, ok: true, json: async () => ({ zims: zimsLocal }) });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: ENTRIES.length, entries: ENTRIES,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.ok(rowsOf(booted.doc)[0].innerHTML.includes('badge-queued'), 'starts Queued…');
  // The download completes: it leaves the active queue and lands in the
  // local library.
  dlQueue = [];
  zimsLocal = [{ name: 'wikipedia_en_all_maxi_2024-06' }];
  await booted.window.pollDownloads();
  await tick(); // refreshDownloadedFlags() is fire-and-forget inside pollDownloads
  const rowHtml = rowsOf(booted.doc)[0].innerHTML;
  assert.ok(rowHtml.includes('badge-downloaded'), 'row flipped to Downloaded after drain');
  assert.equal(
    rowsOf(booted.doc)[0].querySelector('.dl-btn'), null,
    'no Download button once downloaded',
  );
});

// ── Open-mode queue-state correlation (SEC-L1 redacts row urls) ──────────
// In open mode (no password set) GET /downloads redacts every row's
// url/name/error to the literal "[redacted]" sentinel, but id + status
// are never redacted — so rows THIS page enqueued are tracked by the id
// POST /downloads returns (web/catalog.js selfRows).

test('catalog: open mode — redacted row keeps our queued entry Queued… via id', async (t) => {
  // The entry this page POSTs must stay "Queued…" while its row (id 7)
  // is queued. Before the id-correlation fix, the sentinel row reverted
  // the optimistic badge on the same-tick poll (activeUrls would hold
  // the literal "[redacted]", never matching the entry's download_url).
  // Fresh local entries: the shared ENTRIES const is mutated by the
  // queue-draining test (refreshDownloadedFlags writes e.downloaded),
  // so reusing ENTRIES would leak `downloaded: true` into this test.
  const entries = [entry()];
  const handler = (url, opts) => {
    if (url === '/downloads') {
      if (opts && opts.method === 'POST') {
        return Promise.resolve({
          status: 200, ok: true, json: async () => ({ id: 7, status: 'queued' }),
        });
      }
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          downloads: [{ id: 7, name: '[redacted]', url: '[redacted]', status: 'queued' }],
        }),
      });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: entries.length, entries,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  assert.ok(
    !rowsOf(booted.doc)[0].innerHTML.includes('badge-queued'),
    'pre-existing redacted row does not claim our entry before we POST',
  );
  const btn = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  btn.dispatchEvent(new booted.window.MouseEvent('click', { bubbles: true }));
  await tick(); // POST settles + the click handler's pollDownloads() runs
  const row = rowsOf(booted.doc)[0];
  assert.ok(row.innerHTML.includes('badge-queued'),
    'id-correlated row keeps the Queued… badge (no sentinel revert)');
  assert.equal(row.querySelector('.dl-btn').disabled, true);
});

test('catalog: open mode — redacted queued rows never claim an entry', async (t) => {
  // No POST is performed: a redacted row's url is the sentinel, not a
  // URL, so it can never match an entry's download_url → no "Queued…".
  // Fresh local entries (the shared ENTRIES const is mutated by the
  // queue-draining test — see the first open-mode test's note).
  const entries = [entry()];
  const handler = (url) => {
    if (url === '/downloads') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          downloads: [
            { id: 3, name: '[redacted]', url: '[redacted]', status: 'queued' },
            { id: 4, name: '[redacted]', url: '[redacted]', status: 'downloading' },
          ],
        }),
      });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: entries.length, entries,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  for (const row of rowsOf(booted.doc)) {
    assert.ok(!row.innerHTML.includes('badge-queued'),
      'no entry claimed by a sentinel row');
  }
  assert.ok(rowsOf(booted.doc)[0].innerHTML.includes('badge-available'),
    'our entry stays Available');
});

test('catalog: open mode — our row reaching a terminal status drops out', async (t) => {
  // After enrolling selfRows via POST (fixture returns id 7), row 7
  // completes → it leaves the active set, selfRows drops it, and the
  // entry flips back to Available (instead of waiting for the whole
  // queue to drain).
  // Fresh local entries (the shared ENTRIES const is mutated by the
  // queue-draining test — see the first open-mode test's note).
  const entries = [entry()];
  let dlRows = [{ id: 7, name: '[redacted]', url: '[redacted]', status: 'queued' }];
  const handler = (url, opts) => {
    if (url === '/downloads') {
      if (opts && opts.method === 'POST') {
        return Promise.resolve({
          status: 200, ok: true, json: async () => ({ id: 7, status: 'queued' }),
        });
      }
      return Promise.resolve({
        status: 200, ok: true, json: async () => ({ downloads: dlRows }),
      });
    }
    if (url === '/list') {
      return Promise.resolve({
        status: 200, ok: true, json: async () => ({ zims: [] }),
      });
    }
    if (url === '/catalog') {
      return Promise.resolve({
        status: 200, ok: true,
        json: async () => ({
          configured: true, fetched_at: '2026-01-01T00:00:00Z',
          count: entries.length, entries,
        }),
      });
    }
    throw new Error('unexpected fetch: ' + url);
  };
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const btn = rowsOf(booted.doc)[0].querySelector('.dl-btn');
  btn.dispatchEvent(new booted.window.MouseEvent('click', { bubbles: true }));
  await tick();
  assert.ok(rowsOf(booted.doc)[0].innerHTML.includes('badge-queued'),
    'Queued… while our row is queued');
  // Row 7 completes: terminal status → out of the active set.
  dlRows = [{ id: 7, name: '[redacted]', url: '[redacted]', status: 'complete' }];
  await booted.window.pollDownloads();
  await tick(); // refreshDownloadedFlags() is fire-and-forget inside pollDownloads
  const rowHtml = rowsOf(booted.doc)[0].innerHTML;
  assert.ok(!rowHtml.includes('badge-queued'), 'terminal row drops out of the active set');
  assert.ok(rowHtml.includes('badge-available'), 'entry back to Available');
});

// ── Humanized dates + empty-feed guidance (UI review P13) ───────────────

test('catalog: updated column shows a short date with the raw stamp in the title', async (t) => {
  const { handler } = catalogFetch();
  const booted = bootPage('catalog.html', { fetchHandler: handler });
  t.after(() => booted.window.close());
  await tick();
  const cell = booted.doc.querySelector('#catTable td.t-updated');
  const want = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium' })
    .format(new Date('2024-07-01T00:00:00Z'));
  assert.equal(cell.textContent, want, 'RFC 3339 stamp replaced by a readable date');
  assert.equal(cell.getAttribute('title'), '2024-07-01T00:00:00Z', 'raw stamp in tooltip');
});
