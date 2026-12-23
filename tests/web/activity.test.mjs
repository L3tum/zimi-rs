// Behavioral unit tests for web/activity.js (the audit-log page).
//
// web/activity.js is a classic browser script: it reads document/fetch/timers
// and uses web/common.js helpers as globals, so it boots exactly the way
// tests/web/index.test.mjs boots index.js — common.js + activity.js as real
// top-level classic scripts in jsdom against the minimal HTML the page
// touches (#bootScripts), with a stubbed fetch and controllable timers.
//
// Wiring notes these tests depend on:
//   - like the real page, load() + setInterval() run at script boot, so the
//     boot-time (paging) /audit route is stubbed in every test;
//   - bootScripts' makeTimers records interval DELAYS but never fires them;
//     the follow-cursor tests must fire a tick, so loadActivity() installs its
//     own setInterval recorder in `beforeParse` that keeps the callbacks;
//   - jsdom reports `document.hidden === true` ("prerender"), the opposite of
//     the tab under test, so loadActivity() forces it visible (the same
//     Object.defineProperty trick tests/web/index.test.mjs uses) and the
//     visibility tests flip it back.
//
// Server contract (src/audit.rs `audit_query`, read-only here):
//   paging  GET /audit?limit&offset&category&status&q -> {events,total,max_id}
//   follow  GET /audit?min_id&…                      -> {events,max_id} (no
//           `total`: the COUNT round-trip is skipped), ids ASCENDING.
//
// Run: node --test tests/web/activity.test.mjs   (or: make web-test)

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { bootScripts, tick } from './jsdom.mjs';

// Minimal skeleton of web/activity.html: every element activity.js touches.
// The #refresh select mirrors the real page (10 s default).
const HTML = `<!doctype html>
<html><head><title>activity</title></head>
<body>
  <div class="status-bar" id="statusBar">Loading activity…</div>
  <select id="catFilter">
    <option value="">All categories</option>
    <option value="task">Tasks</option>
  </select>
  <select id="statusFilter">
    <option value="">All outcomes</option>
    <option value="error">Error</option>
  </select>
  <select id="refresh">
    <option value="0">No auto-refresh</option>
    <option value="10" selected>Refresh every 10s</option>
    <option value="30">Refresh every 30s</option>
    <option value="120">Refresh every 2min</option>
  </select>
  <input type="text" id="q">
  <span class="count" id="count"></span>
  <table class="log" id="logTable" hidden><tbody id="rows"></tbody></table>
  <div class="empty" id="emptyBox" hidden>No matching events.</div>
  <div class="pager" id="pager" hidden>
    <button class="btn" id="newerBtn">Newer</button>
    <span id="pageInfo"></span>
    <button class="btn" id="olderBtn">Older</button>
  </div>
</body></html>`;

// activity.js's own cadences (ms): the rel-time repaint, and the #refresh
// select's 10 s default. The 2 min option is used for cadence-change tests so
// it can never be confused with the 30 s repaint.
const RELTIME_MS = 30000;
const REFRESH_MS = 10000;
const OTHER_REFRESH_MS = 120000;

// Boot-time default: a loud failure if a test forgets to stub a route.
const NO_FETCH = () => {
  throw new Error('fetch should not be called in these tests');
};

// One AuditEntry (src/audit.rs). `ts` defaults to 10 minutes ago so relTime()
// renders "10 min ago" whatever today's real date is.
const evt = (id, over = {}) => ({
  id,
  ts: new Date(Date.now() - 600_000).toISOString(),
  category: 'task',
  action: `action_${id}`,
  actor: 'system',
  addr: null,
  target: null,
  status: 'ok',
  detail: { n: id },
  ...over,
});

// A non-2xx /audit response (apiJson turns `error` into the thrown message).
const failWith = (msg) => ({
  status: 500, ok: false, json: async () => ({ error: msg }),
});

// GET /audit stub that speaks BOTH server modes. `paging`/`follow` are values
// or functions of { url, minId }; a value carrying `status`/`json` is passed
// through as-is (the failure case). Every call is logged in URL order.
function auditFetch({ paging, follow } = {}) {
  const calls = [];
  const fetchStub = async (url, opts) => {
    calls.push({ url, opts });
    const u = new URL(String(url), 'http://localhost');
    assert.equal(u.pathname, '/audit', `unexpected fetch: ${url}`);
    const minId = u.searchParams.get('min_id');
    const spec = minId === null ? paging : follow;
    assert.ok(spec, `no ${minId === null ? 'paging' : 'follow'} stub: ${url}`);
    const body = typeof spec === 'function'
      ? spec({ url, minId: Number(minId) })
      : spec;
    if (body && typeof body === 'object' && typeof body.status === 'number') return body;
    return { status: 200, ok: true, json: async () => body };
  };
  return { fetchStub, calls };
}

const param = (url, name) =>
  new URL(url, 'http://localhost').searchParams.get(name);

// A page's /audit page-1 shape used by most tests: two events, 137 total.
const PAGE_1 = { events: [evt(20), evt(19)], total: 137, max_id: 20 };

// Boot common.js + activity.js. `close` MUST go to `t.after` (an open jsdom
// window keeps the test runner alive).
function loadActivity({ fetch: fetchFn, hidden = false } = {}) {
  const intervals = [];
  const { window, doc, errors, timers } = bootScripts(
    HTML,
    ['common.js', 'activity.js'],
    {
      fetchHandler: fetchFn ?? NO_FETCH,
      timers: true,
      beforeParse(w) {
        // makeTimers() records interval delays but never fires them; keep the
        // callbacks so the tests can fire a tick. Ids are 1..n in order.
        w.setInterval = (fn, ms) => {
          intervals.push({ fn, ms, cleared: false });
          return intervals.length;
        };
        w.clearInterval = (id) => {
          const it = intervals[id - 1];
          if (it) it.cleared = true;
        };
      },
    },
  );
  assert.deepEqual(errors, [], errors.map((e) => e.message).join('; '));
  setHidden(doc, hidden);
  return { window, doc, errors, timers, intervals, close: () => window.close() };
}

// jsdom's document.hidden is a getter (always true = "prerender"); override it
// on the instance, which is what the page script reads.
function setHidden(doc, value) {
  Object.defineProperty(doc, 'hidden', { value, configurable: true });
}

const liveIntervals = (intervals, ms) =>
  intervals.filter((i) => i.ms === ms && !i.cleared);

// Fire the (single) live interval of the given cadence and let the read it
// kicks off settle.
async function fireInterval(intervals, ms) {
  const live = liveIntervals(intervals, ms);
  assert.equal(live.length, 1, `expected exactly one live ${ms} ms interval, ` +
    `saw [${intervals.map((i) => `${i.ms}${i.cleared ? '(cleared)' : ''}`).join(', ')}]`);
  await live[0].fn();
  await tick();
}

const actionNames = (doc) => [...doc.querySelectorAll('#rows .l-action')]
  .map((td) => td.textContent);

// ── render path (paging read) ─────────────────────────────────────────────

test('boot: a paging page renders rows, count, and pager bounds', async (t) => {
  const { fetchStub, calls } = auditFetch({ paging: PAGE_1 });
  const { doc, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  assert.equal(doc.querySelectorAll('#rows tr').length, 2, 'one row per event');
  assert.deepEqual(actionNames(doc), ['action_20', 'action_19'], 'newest first');
  const html = doc.getElementById('rows').innerHTML;
  assert.ok(html.includes('10 min ago'), 'relative time rendered');
  assert.ok(html.includes('pill-ok'), 'status pill');
  // target:null renders an EMPTY cell — never the literal text 'null'
  // (the sink's `|| ''` guard; a bare ${r.target} would print it).
  assert.ok(html.includes('<td class="l-target"></td>'), 'null target renders empty');
  assert.equal(doc.getElementById('logTable').hidden, false, 'table shown');
  assert.equal(doc.getElementById('emptyBox').hidden, true, 'empty box hidden');
  assert.equal(doc.getElementById('count').textContent, '137 events');
  assert.equal(doc.getElementById('pageInfo').textContent, '1–2 of 137');
  assert.equal(doc.getElementById('pager').hidden, false, 'pager shown');
  assert.equal(doc.getElementById('newerBtn').disabled, true, 'already page 1');
  assert.equal(doc.getElementById('olderBtn').disabled, false, 'more below');
  assert.match(doc.getElementById('statusBar').textContent, /Every mutating action/);

  // The boot read is a PAGING read (page 1, no cursor): it is user-initiated,
  // so paying for `total` is correct here.
  assert.equal(calls.length, 1, 'one read at boot');
  assert.equal(param(calls[0].url, 'offset'), '0');
  assert.equal(param(calls[0].url, 'limit'), '50');
  assert.equal(param(calls[0].url, 'min_id'), null, 'no cursor in paging mode');
});

test('boot: no matching events → empty state, pager hidden', async (t) => {
  const { fetchStub } = auditFetch({
    paging: { events: [], total: 0, max_id: 0 },
  });
  const { doc, errors, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  assert.deepEqual(errors, [], 'no uncaught error on the empty page');
  assert.equal(doc.getElementById('logTable').hidden, true);
  assert.equal(doc.getElementById('emptyBox').hidden, false);
  assert.equal(doc.getElementById('pager').hidden, true, 'nothing to page through');
  assert.equal(doc.getElementById('pageInfo').textContent, '');
  assert.equal(doc.getElementById('count').textContent, '0 events');
});

test('failed /audit: status line names the failure, table hides', async (t) => {
  const { fetchStub } = auditFetch({ paging: failWith('db is down') });
  const { doc, errors, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  // The failure is caught by the page (not an uncaught script error).
  assert.deepEqual(errors, [], 'the error path must not throw');
  assert.equal(
    doc.getElementById('statusBar').textContent,
    'Activity log unavailable: db is down',
  );
  assert.equal(doc.getElementById('logTable').hidden, true, 'table hidden');
  assert.equal(doc.getElementById('emptyBox').hidden, false, 'placeholder shown');
  assert.equal(doc.getElementById('rows').children.length, 0, 'no stale rows');
});

// ── filters + pager (non-auto-refresh behavior) ───────────────────────────

test('filters + pager: each change is a paging read with the right params', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: ({ url }) => (param(url, 'offset') === '50'
      // A deeper page holds OLDER (lower) ids.
      ? { events: [evt(15), evt(14)], total: 137, max_id: 15 }
      : PAGE_1),
  });
  const { window, doc, timers, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  doc.getElementById('catFilter').value = 'task';
  doc.getElementById('catFilter').dispatchEvent(new window.Event('change'));
  await tick();
  assert.ok(calls.some((c) => param(c.url, 'category') === 'task'),
    'category filter reaches the server');
  assert.deepEqual(actionNames(doc), ['action_20', 'action_19']);

  doc.getElementById('statusFilter').value = 'error';
  doc.getElementById('statusFilter').dispatchEvent(new window.Event('change'));
  await tick();
  assert.ok(calls.some((c) => param(c.url, 'status') === 'error'),
    'status filter reaches the server');

  doc.getElementById('olderBtn').click();
  await tick();
  assert.ok(calls.some((c) => param(c.url, 'offset') === '50'),
    'Older requests the next page');
  assert.equal(doc.getElementById('pageInfo').textContent, '51–52 of 137');
  assert.equal(doc.getElementById('newerBtn').disabled, false, 'can go back');

  // The text filter is debounced with the shared TEXT_FILTER_DEBOUNCE_MS
  // (150 ms) — the page-local 300 ms literal is gone.
  const input = doc.getElementById('q');
  input.value = 'index';
  input.dispatchEvent(new window.Event('input'));
  const pending = [...timers.pending.values()].map((p) => p.ms);
  assert.equal(pending.filter((ms) => ms === 150).length, 1,
    'one debounce armed at TEXT_FILTER_DEBOUNCE_MS (150)');
  assert.equal(pending.filter((ms) => ms === 300).length, 0, 'no 300 ms literal left');
  await timers.flush(150);
  assert.ok(calls.some((c) => param(c.url, 'q') === 'index'),
    'the debounced text filter reaches the server');
});

// ── auto-refresh: follow cursor + gates ────────────────────────────────────

test('auto-refresh registers the rel-time repaint and the 10 s cadence', async (t) => {
  const { fetchStub, calls } = auditFetch({ paging: PAGE_1 });
  const { doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  assert.deepEqual(intervals.map((i) => i.ms), [RELTIME_MS, REFRESH_MS],
    'the repaint + the #refresh default cadence are the only intervals');
  assert.equal(calls.length, 1, 'registering the cadence fetches nothing by itself');
  assert.equal(doc.getElementById('statusBar').textContent.includes('Loading'), false);
});

test('auto-refresh tick: follow read on the cursor, prepended, total grows', async (t) => {
  const cursors = [];
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: ({ minId }) => {
      cursors.push(minId);
      // Follow mode: the delta ASCENDING, and NO `total` (src/audit.rs).
      return { events: [evt(21), evt(22)], max_id: 22 };
    },
  });
  const { doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  const before = calls.length;
  await fireInterval(intervals, REFRESH_MS);

  assert.equal(calls.length, before + 1, 'exactly one read per tick');
  const tickUrl = calls[before].url;
  assert.deepEqual(cursors, [20], 'cursor = highest id ever seen (page 1 max_id)');
  assert.equal(param(tickUrl, 'min_id'), '20', 'the tick is a follow read');
  assert.equal(param(tickUrl, 'offset'), null, 'a tick never pays the paging COUNT');
  assert.equal(param(tickUrl, 'limit'), '50');

  assert.deepEqual(actionNames(doc), ['action_22', 'action_21', 'action_20', 'action_19'],
    'delta prepended, window still newest-first');
  assert.equal(doc.getElementById('count').textContent, '139 events',
    'total grew by the delta length (follow omits total)');
  assert.equal(doc.getElementById('pageInfo').textContent, '1–4 of 139');
  assert.equal(doc.getElementById('logTable').hidden, false);

  // The cursor advanced from the follow response's max_id and never rewinds:
  // the next tick asks strictly above what it now has.
  await fireInterval(intervals, REFRESH_MS);
  assert.equal(param(calls[calls.length - 1].url, 'min_id'), '22');
});

test('auto-refresh tick: filters ride along on the follow read', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: { events: [], max_id: 20 },
  });
  const { window, doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  doc.getElementById('catFilter').value = 'task';
  doc.getElementById('catFilter').dispatchEvent(new window.Event('change'));
  doc.getElementById('q').value = 'sync';
  await tick();

  const before = calls.length;
  await fireInterval(intervals, REFRESH_MS);
  assert.equal(calls.length, before + 1, 'exactly one read for that tick');
  const tickUrl = calls[calls.length - 1].url;
  assert.equal(param(tickUrl, 'min_id'), '20');
  assert.equal(param(tickUrl, 'category'), 'task', 'filter applies to the delta read');
  assert.equal(param(tickUrl, 'q'), 'sync');
  assert.equal(param(tickUrl, 'offset'), null);
});

test('auto-refresh tick: no new events touches nothing', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: { events: [], max_id: 0 },
  });
  const { doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  const rowsHtml = doc.getElementById('rows').innerHTML;
  await fireInterval(intervals, REFRESH_MS);
  assert.ok(calls.some((c) => param(c.url, 'min_id') === '20'), 'the tick did read');
  assert.equal(doc.getElementById('rows').innerHTML, rowsHtml, 'window untouched');
  assert.equal(doc.getElementById('count').textContent, '137 events', 'total unchanged');
  assert.equal(doc.getElementById('pageInfo').textContent, '1–2 of 137');
});

test('auto-refresh tick: a hidden tab issues NO fetch at all', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: { events: [evt(21)], max_id: 21 },
  });
  const { window, doc, intervals, close } = loadActivity({ fetch: fetchStub, hidden: true });
  t.after(close);
  await tick();
  assert.equal(calls.length, 1, 'boot read happened (not gated)');

  for (let i = 0; i < 3; i += 1) {
    await fireInterval(intervals, REFRESH_MS);
  }
  assert.equal(calls.length, 1, 'three hidden ticks fetched nothing');

  // Becoming visible catches up on the spot (follow, since the log is loaded)
  // instead of waiting a whole cadence.
  setHidden(doc, false);
  doc.dispatchEvent(new window.Event('visibilitychange'));
  await tick();
  assert.equal(calls.length, 2, 'the visibility change triggered one catch-up');
  assert.equal(param(calls[1].url, 'min_id'), '20', 'catch-up is the cheap follow read');
  assert.deepEqual(actionNames(doc), ['action_21', 'action_20', 'action_19']);
  assert.equal(doc.getElementById('count').textContent, '138 events');
});

test('auto-refresh tick: paged deeper (offset > 0) issues no fetch', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: ({ url }) => (param(url, 'offset') === '50'
      // Deeper page: LOWER max_id than page 1's.
      ? { events: [evt(15), evt(14)], total: 137, max_id: 15 }
      : PAGE_1),
    follow: { events: [evt(21)], max_id: 21 },
  });
  const { doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  doc.getElementById('olderBtn').click();
  await tick();
  assert.equal(doc.getElementById('pageInfo').textContent, '51–52 of 137');

  const before = calls.length;
  await fireInterval(intervals, REFRESH_MS);
  assert.equal(calls.length, before,
    'a tick must not yank an operator paging deeper back to page 1');

  // Back on page 1 the cursor still sits at 20 — the deeper page's lower
  // max_id did not rewind it — so events 16..20 are not re-fetched and
  // anything newer is picked up normally.
  doc.getElementById('newerBtn').click();
  await tick();
  await fireInterval(intervals, REFRESH_MS);
  const tickUrl = calls[calls.length - 1].url;
  assert.equal(param(tickUrl, 'offset'), null, 'back on page 1 the tick follows');
  assert.equal(param(tickUrl, 'min_id'), '20', 'cursor never moves backwards');
  assert.deepEqual(actionNames(doc), ['action_21', 'action_20', 'action_19']);
});

test('cursor: a read that matches only older events never rewinds it', async (t) => {
  // The rewind hazard: the operator narrows to a filter whose page holds only
  // OLD events. Its max_id sits below the cursor, and a cursor that follows
  // it backwards would re-prepend events already on screen once the filter
  // clears (and mask anything newer while it is on).
  const { fetchStub, calls } = auditFetch({
    paging: ({ url }) => (param(url, 'q') === 'old'
      ? { events: [evt(9), evt(8)], total: 2, max_id: 9 }
      : PAGE_1),
    follow: { events: [], max_id: 0 },
  });
  const { window, doc, timers, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  const input = doc.getElementById('q');
  input.value = 'old';
  input.dispatchEvent(new window.Event('input'));
  await timers.flush(150);
  await tick(); // let the debounced read settle before asserting on the DOM
  assert.deepEqual(actionNames(doc), ['action_9', 'action_8'], 'older-only page shown');

  await fireInterval(intervals, REFRESH_MS);
  const tickUrl = calls[calls.length - 1].url;
  assert.equal(param(tickUrl, 'min_id'), '20',
    'cursor stayed at the highest id ever seen, not this page\'s 9');
});

test('auto-refresh: cadence change re-arms exactly one interval; 0 stops it', async (t) => {
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: { events: [], max_id: 20 },
  });
  const { window, doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  const sel = doc.getElementById('refresh');
  sel.value = '120';
  sel.dispatchEvent(new window.Event('change'));
  assert.equal(liveIntervals(intervals, REFRESH_MS).length, 0, 'old cadence cleared');
  assert.equal(liveIntervals(intervals, OTHER_REFRESH_MS).length, 1, '2 min cadence armed');
  assert.equal(liveIntervals(intervals, RELTIME_MS).length, 1, 'repaint untouched');

  await fireInterval(intervals, OTHER_REFRESH_MS);
  assert.equal(calls.length, 2, 'the new cadence ticks once, no double-poll');

  sel.value = '0';
  sel.dispatchEvent(new window.Event('change'));
  assert.equal(liveIntervals(intervals, OTHER_REFRESH_MS).length, 0,
    'No auto-refresh leaves nothing running');
  const before = calls.length;
  await tick();
  assert.equal(calls.length, before, 'and nothing fires afterwards');
});

test('auto-refresh tick: transient failure keeps the rows and says so, then heals', async (t) => {
  let failNext = true;
  const { fetchStub, calls } = auditFetch({
    paging: PAGE_1,
    follow: () => {
      if (failNext) {
        failNext = false;
        return failWith('connection reset');
      }
      return { events: [], max_id: 20 };
    },
  });
  const { doc, intervals, errors, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();

  await fireInterval(intervals, REFRESH_MS);
  assert.equal(
    doc.getElementById('statusBar').textContent,
    'Activity log unavailable — retrying on the next refresh',
  );
  assert.equal(doc.getElementById('logTable').hidden, false,
    'a background refresh failure must not blank the operator\'s window');
  assert.deepEqual(actionNames(doc), ['action_20', 'action_19'], 'rows kept');

  // The next (empty) follow heals the status line — no user action needed.
  await fireInterval(intervals, REFRESH_MS);
  assert.match(doc.getElementById('statusBar').textContent, /Every mutating action/);
  assert.deepEqual(errors, [], 'neither failure escaped as an uncaught error');
  assert.ok(calls.length >= 3);
});

// ── the 30 s relative-time repaint ─────────────────────────────────────────

test('rel-time repaint: the 30 s interval skips its work while hidden', async (t) => {
  const { fetchStub } = auditFetch({ paging: PAGE_1, follow: { events: [], max_id: 20 } });
  const { doc, intervals, close } = loadActivity({ fetch: fetchStub });
  t.after(close);
  await tick();
  const cell = doc.querySelector('#rows .l-time');
  assert.equal(cell.textContent, '10 min ago', 'rendered relative time');

  cell.textContent = 'SENTINEL';
  setHidden(doc, true);
  await fireInterval(intervals, RELTIME_MS);
  assert.equal(cell.textContent, 'SENTINEL', 'hidden tab does no repaint work');

  setHidden(doc, false);
  await fireInterval(intervals, RELTIME_MS);
  assert.equal(cell.textContent, '10 min ago', 'visible tab repaints relative time');
  assert.equal(cell.getAttribute('title'), PAGE_1.events[0].ts,
    'the raw ts stays available in the tooltip for the next repaint');
});
