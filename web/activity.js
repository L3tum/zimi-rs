// Activity log page: a windowed viewer over GET /audit (the task/audit
// log). Newest-first, category/status/text filters, optional auto-refresh.
// Auth: /audit is an operator read — it needs the admin credential in
// password mode and is open in open mode (independent of
// require_auth_for_reads, which only gates content reads). apiJson attaches
// the token and retries a 401 with the prompt, same as every other page, so
// password mode just shows the password dialog on first use).
//
// Why auto-refresh is a follow read, not a page reload (H-8):
// paging mode (`?offset=`) answers with the page PLUS a `total`, which the
// server computes with SELECT count(*) over the filtered audit table plus
// the unindexed ILIKE text scans (crate::db::audit_log::query). Paying that
// every 10 s for a tab nobody is watching is pure server load, so the tick
// uses the server's follow mode instead: `?min_id=<cursor>` returns the
// events with id > cursor, ascending, and skips the COUNT round-trip
// entirely (its `total` is null). The page keeps a follow cursor —
// `maxSeen`, the highest event id ever seen, taken from ANY response's
// `max_id` (paging or follow) — so a tick is a small delta read: the new
// rows are prepended onto the current window and `total` grows by the
// delta's length. Consequences, all deliberate:
//   - the COUNT + ILIKE cost is paid only on user-initiated reads (first
//     paint, filter change, pager clicks);
//   - a tick never yanks an operator who paged deeper back to page 1
//     (offset > 0 → the tick does nothing; page reads keep advancing the
//     cursor, so no event is lost when they come back to page 1);
//   - a hidden tab does no work at all (repo pattern, cf. index.js's
//     `idleLibraryRefresh`), and catches up on the first click back.

// Shared helpers from web/common.js (classic-script globals). The `var`
// alias is load-bearing: a `const`/`let` alias of the same name collides
// with common.js's function declaration in the shared global scope.
var { html, fmtRelTime } = window;

const PAGE_SIZE = 50;

// What the status bar says while the log is healthy (render() restores it).
const STATUS_TEXT =
  'Every mutating action, task run, download, indexing pass, access ' +
  'failure and server lifecycle event.';

let offset = 0;
let total = 0;
let timer = null;
let qDebounce = null;
// Follow cursor: the highest event id ever seen. Only ever moves forward
// (paging deeper returns OLDER, i.e. lower, ids).
let maxSeen = 0;
// The current window (newest-first), so a follow read can prepend to it
// instead of re-reading page 1.
let events = [];
// Has a paging read ever succeeded? Until then there is no window to prepend
// to, so the tick falls back to a normal (paging) load.
let loaded = false;

const $ = (id) => document.getElementById(id);

// Relative "when" (the log is mostly "how long ago did this happen?").
// Thin alias over the shared engine (web/common.js fmtRelTime): this page
// uses the 'long' style — full words, and beyond a week the absolute date
// is more useful than "8 days ago" (that cap is part of the style).
function relTime(iso) { return fmtRelTime(iso, 'long'); }

function detailCell(detail) {
  if (detail === null || detail === undefined) return '';
  let text;
  try {
    text = JSON.stringify(detail);
  } catch {
    text = String(detail);
  }
  const short = text.length > 90 ? `${text.slice(0, 87)}…` : text;
  return html`<span class="l-detail" title="${text}">${short}</span>`;
}

function render() {
  const body = $('rows');
  body.innerHTML = '';
  for (const r of events) {
    const tr = document.createElement('tr');
    const status = r.status || 'ok';
    tr.innerHTML = html`<td class="l-time" title="${r.ts}">${relTime(r.ts)}</td>`
      + html`<td><span class="l-cat">${r.category}</span></td>`
      + html`<td class="l-action">${r.action}</td>`
      + html`<td class="l-actor" title="${r.addr || ''}">${r.actor}</td>`
      + html`<td class="l-target">${r.target || ''}</td>`
      + html`<td><span class="pill pill-${status}">${status}</span></td>`
      + html`<td>${detailCell(r.detail)}</td>`;
    body.appendChild(tr);
  }
  $('logTable').hidden = events.length === 0;
  $('emptyBox').hidden = events.length !== 0;
  const last = offset + events.length;
  $('pager').hidden = total === 0;
  $('newerBtn').disabled = offset === 0;
  $('olderBtn').disabled = last >= total;
  $('pageInfo').textContent = total ? `${offset + 1}–${last} of ${fmtNum(total)}` : '';
  $('count').textContent = `${fmtNum(total)} event${total === 1 ? '' : 's'}`;
  $('statusBar').textContent = STATUS_TEXT;
}

// The filters both read modes share (page size + category/status/text).
function filterParams() {
  const p = new URLSearchParams();
  p.set('limit', String(PAGE_SIZE));
  const cat = $('catFilter').value;
  const status = $('statusFilter').value;
  const q = $('q').value.trim();
  if (cat) p.set('category', cat);
  if (status) p.set('status', status);
  if (q) p.set('q', q);
  return p;
}

// Paging read (user-initiated): the only read that pays for `total`.
function queryUrl() {
  const p = filterParams();
  p.set('offset', String(offset));
  return `/audit?${p.toString()}`;
}

// Follow read (auto-refresh): the delta past the cursor, no COUNT round-trip.
function followUrl() {
  const p = filterParams();
  p.set('min_id', String(maxSeen));
  return `/audit?${p.toString()}`;
}

// Advance the follow cursor from a response's `max_id`. Never backwards: a
// deeper page (or a filter that matches only old events) reports ids below
// the cursor, and rewinding would replay events already on screen.
function trackMaxId(data) {
  const m = Number(data.max_id) || 0;
  if (m > maxSeen) maxSeen = m;
}

async function load() {
  try {
    const data = await apiJson(queryUrl());
    total = data.total || 0;
    events = data.events || [];
    trackMaxId(data);
    loaded = true;
    render();
  } catch (e) {
    // A failed read has no window to show: drop it so a later follow tick
    // cannot resurrect rows from before the failure.
    events = [];
    $('statusBar').textContent = `Activity log unavailable: ${e.message}`;
    $('logTable').hidden = true;
    $('emptyBox').hidden = false;
  }
}

// Delta read against the cursor. Deliberately quiet: with nothing new it
// touches nothing (no re-render, no scroll jump, no `total` re-read).
async function followLoad() {
  try {
    const data = await apiJson(followUrl());
    trackMaxId(data);
    const fresh = data.events || [];
    if (fresh.length === 0) {
      // Heal a transient tick failure's status line — but only when the log
      // is actually on screen; a failed paging read owns its own message.
      if (!$('logTable').hidden) $('statusBar').textContent = STATUS_TEXT;
      return;
    }
    // The follow arm orders ids ASCENDING, so reverse the delta to keep the
    // window newest-first, then cap it at one page. A follow response omits
    // `total`, so the delta's own length is what the total grew by.
    events = [...fresh.slice().reverse(), ...events].slice(0, PAGE_SIZE);
    total += fresh.length;
    render();
  } catch {
    // Auto-refresh is not user-initiated: keep the rows on screen and say so
    // in the status line; the next tick retries.
    $('statusBar').textContent =
      'Activity log unavailable — retrying on the next refresh';
  }
}

// The auto-refresh tick. See the header comment for the whole design.
function autoRefreshTick() {
  if (document.hidden) return; // nothing is reading a backgrounded tab
  if (offset !== 0) return; // never yank a deeper page back to page 1
  if (!loaded) {
    load(); // first paint failed or has not run yet: do the real read
    return;
  }
  followLoad();
}

function reloadFirstPage() {
  offset = 0;
  load();
}

function setupAutoRefresh() {
  if (timer) clearInterval(timer);
  timer = null;
  const secs = Number($('refresh').value);
  if (secs > 0) timer = setInterval(autoRefreshTick, secs * 1000);
}

// A tab backgrounded through several cadences catches up on the first click
// back, rather than staring at stale rows for a whole interval.
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) autoRefreshTick();
});

// Keep relative timestamps honest even between fetches.
setInterval(() => {
  if (document.hidden) return; // skip the repaint work for a hidden tab
  document.querySelectorAll('#rows .l-time').forEach((td) => {
    const iso = td.getAttribute('title');
    if (iso) td.textContent = relTime(iso);
  });
}, 30000);

$('catFilter').addEventListener('change', reloadFirstPage);
$('statusFilter').addEventListener('change', reloadFirstPage);
$('refresh').addEventListener('change', setupAutoRefresh);
$('q').addEventListener('input', () => {
  clearTimeout(qDebounce);
  qDebounce = setTimeout(reloadFirstPage, TEXT_FILTER_DEBOUNCE_MS);
});
$('newerBtn').addEventListener('click', () => {
  offset = Math.max(0, offset - PAGE_SIZE);
  load();
});
$('olderBtn').addEventListener('click', () => {
  offset += PAGE_SIZE;
  load();
});

setupAutoRefresh();
load();
