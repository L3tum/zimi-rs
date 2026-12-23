'use strict';

// ── Magic constants (timing / sizes) ─────────────────────────────────
// How many filtered rows are rendered per chunk (the feed can hold
// thousands of entries; the page extends lazily via "Show more").
const CATALOG_PAGE_SIZE = 100;
// How often the download list is re-polled while an entry is queued
// (ms) — same pattern as the library page's in-flight polling.
const DL_POLL_INTERVAL_MS = 5000;

// Shared helper from web/common.js (classic-script global). The `var`
// alias is load-bearing: a `const`/`let` alias of the same name collides
// with common.js's function declaration in the shared global scope.
var { html } = window;

// Catalog page: browse the configured OPDS (Kiwix) catalog, filter it, and
// queue downloads for entries not yet in the local library.
//
// Data comes from GET /catalog (Rust side: src/serve/handlers/catalog.rs):
//   { configured, fetched_at,
//     entries: [{ name, title, updated, download_url, downloaded }] }
//
// The `downloaded` flag is computed server-side against the live local
// library on every request. An entry is "Queued…" while its download URL
// has an active (queued/downloading) download in GET /downloads — the
// same pattern as the library page's in-flight polling.

// full list from the server (feed order); each entry carries client-only
// `_cat` / `_lang` fields precomputed at load time (see `precompute()`).
let entries = [];
let fetchedAt = '';        // feed fetch timestamp (server, RFC3339)
let activeUrls = new Set(); // URLs with a queued/downloading download
let activeNames = new Set(); // ZIM names with a queued/downloading download
let selfRows = new Map(); // url -> download-row id (rows this page enqueued)
let shown = 0;             // rows rendered so far (chunk cursor)
let dlPoll = null;

const rowsEl = document.getElementById('rows');
const qEl = document.getElementById('q');
const catEl = document.getElementById('catFilter');
const langEl = document.getElementById('langFilter');
const availEl = document.getElementById('availFilter');

function stateOf(e) {
  if (e.downloaded) return 'downloaded';
  if (activeUrls.has(e.download_url)
    || activeNames.has(String(e.name || '').toLowerCase()))
    return 'queued';
  return 'available';
}

function badge(e) {
  const s = stateOf(e);
  if (s === 'downloaded')
    return html`<span class="badge badge-downloaded">&#10003; Downloaded</span>`;
  if (s === 'queued')
    return html`<span class="badge badge-queued">Queued…</span>`;
  return html`<span class="badge badge-available">Available</span>`;
}

function rowOf(e) {
  const cat = e._cat;
  const lang = e._lang;
  const s = stateOf(e);
  const badges = html`${cat ? html`<span class="badge badge-lang">${cat}</span> ` : ''}${
    lang ? html`<span class="badge badge-lang">${lang}</span>` : ''}`;
  const action = s === 'downloaded'
    ? ''
    : html`<button class="btn btn-primary dl-btn"
        data-url="${e.download_url}" ${s === 'queued' ? 'disabled' : ''}>
        ${s === 'queued' ? 'Queued…' : 'Download'}
      </button>`;
  return html`
    <tr>
      <td>
        <div class="t-title">${e.title}</div>
        <div class="t-name" title="${e.name}">${e.name}</div>
      </td>
      <td class="t-updated" title="${e.updated || ''}">${fmtDate(e.updated)}</td>
      <td>${badges}${badge(e)}</td>
      <td>${action}</td>
    </tr>`;
}

// Entries passing the current filter row (text over title + name, derived
// category, derived language, download state). Pure over the current DOM.
// Category/language come from the per-entry precomputed fields (set in
// `precompute()` at load time — not re-derived per entry per keystroke).
function visible() {
  const q = qEl.value.trim().toLowerCase();
  const cat = catEl.value;
  const lang = langEl.value;
  const avail = availEl.value;
  return entries.filter((e) => {
    if (q && !(e._titleL.includes(q) || e._nameL.includes(q))) return false;
    if (cat && e._cat !== cat) return false;
    if (lang && e._lang !== lang) return false;
    if (avail === 'yes' && !e.downloaded) return false;
    if (avail === 'not' && e.downloaded) return false;
    return true;
  });
}

// Precompute the derived category/language and the lowercased
// title/name once per feed load (2026-11 deferred work, Perf m2):
// without this the filter's keystroke path would re-run
// `deriveCategory`/`deriveLanguage` (string split + regex) and the
// `toLowerCase()` calls per entry per keystroke — ~15k small
// allocations for a 5k-entry feed.
function precompute() {
  for (const e of entries) {
    e._cat = deriveCategory(e.name);
    e._lang = deriveLanguage(e.name);
    e._titleL = (e.title || '').toLowerCase();
    e._nameL = (e.name || '').toLowerCase();
  }
}

// Populate the category/language selects from the data, keeping the current
// selection if it still exists.
function populateFilters() {
  const cats = [...new Set(entries.map(e => e._cat).filter(Boolean))].sort();
  const langs = [...new Set(entries.map(e => e._lang).filter(Boolean))].sort();
  fillSelect(catEl, cats);
  fillSelect(langEl, langs);
}

function render() {
  const vis = visible();
  const chunk = vis.slice(0, shown);
  rowsEl.innerHTML = chunk.map(rowOf).join('');
  document.getElementById('count').textContent =
    `${vis.length} of ${entries.length} entries`;

  const remaining = vis.length - chunk.length;
  const moreBtn = document.getElementById('moreBtn');
  moreBtn.textContent = remaining > 0
    ? `Show ${Math.min(CATALOG_PAGE_SIZE, remaining)} more`
    : 'Show more';
  document.getElementById('moreWrap').hidden = remaining <= 0;

  // Footer line: entry count + feed fetch timestamp (short local date;
  // RFC 3339 was unreadable and duplicated the status line).
  const footerEl = document.getElementById('catFooter');
  footerEl.hidden = entries.length === 0;
  footerEl.textContent = entries.length
    ? `${entries.length} entries${fetchedAt ? ` \u00b7 fetched ${fmtDate(fetchedAt)}` : ''}`
    : '';

  // States. A configured feed with zero entries used to leave the page
  // blank except a cleared status bar; now it says "feed is empty" —
  // distinct from "no entries match your filter".
  const noMatch = entries.length > 0 && vis.length === 0;
  document.getElementById('catTable').hidden = entries.length === 0 || noMatch;
  const emptyBox = document.getElementById('emptyBox');
  emptyBox.hidden = entries.length > 0 && !noMatch;
  emptyBox.textContent = entries.length
    ? 'No entries match your filter.'
    : 'The catalog feed is empty \u2014 no entries to show.';
}

async function load() {
  const bar = document.getElementById('statusBar');
  try {
    const data = await apiJson('/catalog');
    if (!data.configured) {
      document.getElementById('notConfigured').hidden = false;
      bar.textContent = '';
      return;
    }
    entries = data.entries || [];
    precompute();
    fetchedAt = data.fetched_at || '';
    populateFilters();
    shown = CATALOG_PAGE_SIZE;
    if (entries.length)
      document.getElementById('filtersBar').hidden = false;
    render();
    bar.textContent = '';
    // Re-derive queued state from the server's download list (covers a page
    // reload mid-download).
    pollDownloads();
  } catch (err) {
    bar.textContent = 'Could not load catalog: ' + err.message;
  }
}

// ── Queued-state tracking (GET /downloads polling, index.js pattern) ─────

// Re-derive the `downloaded` flags from the local library (GET /list)
// after the download queue drains: the server recomputes the flags
// against the live local library on every GET /catalog, so a ZIM that
// finished downloading mid-session flips to "Downloaded" immediately —
// without re-fetching /catalog (whose browser response may be cached
// up to 60 s by Cache-Control: max-age=60).
async function refreshDownloadedFlags() {
  let data;
  try {
    data = await apiJson('/list');
  } catch { return; }
  const local = new Set((data.zims || []).map(z => z.name.toLowerCase()));
  entries.forEach(e => { e.downloaded = local.has(e.name.toLowerCase()); });
  render();
}

async function pollDownloads() {
  let data;
  try {
    data = await apiJson('/downloads');
  } catch { return; }
  const rows = data.downloads || [];
  const next = new Set(
    rows
      // Skip rows whose url is the open-mode redaction sentinel — it is
      // not a URL, so it can never match an entry's download_url.
      .filter(d => d.url !== '[redacted]'
        && (d.status === 'queued' || d.status === 'downloading'))
      .map(d => d.url),
  );
  // Name-based queued state: for `.meta4` metalink entries the queue row's
  // URL is the RESOLVED mirror URL, not the entry's `.meta4` acquisition
  // URL — so URL matching alone misses those rows; the row's `name` (the
  // ZIM stem) matches the entry's `name` instead. Row names carry the
  // entry's `.zim` suffix for plain direct downloads, so strip it to
  // reach the stem convention the catalog entries use (same lowercase
  // convention as the `downloaded` flags above). Open-mode rows have
  // `name` = "[redacted]" (SEC-L1b) — the sentinel never matches an entry.
  const nextNames = new Set(
    rows
      .filter(d => (d.status === 'queued' || d.status === 'downloading'))
      .map(d => String(d.name || '')
        .toLowerCase()
        .replace(/\.zim$/, '')),
  );
  // WHY id-based correlation: in open mode every row's url is the
  // "[redacted]" sentinel (SEC-L1), so URL-based correlation is
  // impossible — but row id + status are never redacted, so rows this
  // page created (POST /downloads -> {id}) are tracked by id. Rows from
  // other sessions can't be correlated in open mode (documented
  // limitation: they simply show as Available).
  for (const [url, id] of selfRows) {
    const row = rows.find(r => r.id === id);
    if (row && (row.status === 'queued' || row.status === 'downloading'))
      next.add(url); // this page's row is still active
    else
      selfRows.delete(url); // aged out of the queue window or terminal
  }
  const wasActive = activeUrls.size > 0;
  // Skip the full-table re-render when the active set (URLs AND names) is
  // unchanged (size + membership): the table shows per-row state only, so
  // an unchanged queue would be a zero-visible-change swap. The drain
  // transition still renders here, and refreshDownloadedFlags() renders
  // again itself when the flags flip.
  let changed = next.size !== activeUrls.size
    || nextNames.size !== activeNames.size;
  if (!changed)
    for (const u of next) if (!activeUrls.has(u)) { changed = true; break; }
  if (!changed)
    for (const n of nextNames) if (!activeNames.has(n)) { changed = true; break; }
  activeUrls = next;
  activeNames = nextNames;
  if (changed) render();
  if (next.size && !dlPoll)
    dlPoll = setInterval(pollDownloads, DL_POLL_INTERVAL_MS);
  if (!next.size && dlPoll) { clearInterval(dlPoll); dlPoll = null; }
  // Queue drained (active a moment ago, empty now) → re-derive the
  // downloaded flags so finished downloads flip over.
  if (wasActive && !next.size)
    refreshDownloadedFlags();
}

// Delegated: rows are re-rendered on every filter change / queue action.
rowsEl.addEventListener('click', async (e) => {
  const btn = e.target.closest('.dl-btn');
  if (!btn || btn.disabled) return;
  const url = btn.dataset.url;
  btn.disabled = true;
  btn.textContent = 'Queueing…';
  try {
    const created = await apiJson('/downloads', {
      method: 'POST',
      body: JSON.stringify({ url }),
    });
    if (typeof created?.id === 'number') selfRows.set(url, created.id);
    activeUrls.add(url); // optimistic until the next poll confirms
    toast('Download queued');
    render();
    pollDownloads();
  } catch (err) {
    toast('Download failed: ' + err.message, false);
    render(); // restore the button state
  }
});

document.getElementById('moreBtn').addEventListener('click', () => {
  shown += CATALOG_PAGE_SIZE;
  render();
});

// Text filter: ~150 ms debounce (2026-11 deferred work, Perf m2) — rapid
// typing coalesces into one render instead of re-rendering the chunked
// table on every keystroke (select filters stay immediate: their
// `change` event fires on commit, not per keystroke).
let qDebounce = null;
qEl.addEventListener('input', () => {
  shown = CATALOG_PAGE_SIZE;
  clearTimeout(qDebounce);
  qDebounce = setTimeout(render, TEXT_FILTER_DEBOUNCE_MS);
});
catEl.addEventListener('change', () => { shown = CATALOG_PAGE_SIZE; render(); });
langEl.addEventListener('change', () => { shown = CATALOG_PAGE_SIZE; render(); });
availEl.addEventListener('change', () => { shown = CATALOG_PAGE_SIZE; render(); });

load();
