'use strict';

// ── Magic constants (timing / sizes) ─────────────────────────────────
// Upper bound for a progress percentage (index + download bars).
const MAX_PERCENT = 100;
// How often the download list is re-polled while something is in flight (ms).
const DOWNLOAD_POLL_INTERVAL_MS = 3000;
// How often the library refreshes while the tab is visible (ms).
const LIBRARY_REFRESH_INTERVAL_MS = 15000;
// How often the library re-polls while any ZIM is `indexing` (ms): the idle
// refresh above is too slow to track an in-flight index run.
const INDEX_POLL_INTERVAL_MS = 5000;

// ── Library ─────────────────────────────────────────────────────────────
let zimsData = [];

// ── Library filter row (client-side over the last /list payload) ───────────
const filterText = document.getElementById('zimFilterText');
const filterLanguage = document.getElementById('zimFilterLanguage');
const filterStatus = document.getElementById('zimFilterStatus');

// (Re)populate the filter selects from the current library data, keeping a
// selection if it still exists.
function populateFilters() {
  const langs = [...new Set(zimsData.map(z => z.language || '').filter(Boolean))].sort();
  const statuses = [...new Set(zimsData.map(z => z.index_status || '').filter(Boolean))].sort();
  fillSelect(filterLanguage, langs);
  fillSelect(filterStatus, statuses);
}

// The ZIM card title: the metadata display_title once it differs from the
// pre-index stub (raw name with underscores replaced by spaces), else the
// prettified stub title.
function cardTitle(z) {
  const stub = (z.name || '').replace(/_/g, ' ');
  return z.display_title && z.display_title !== stub ? z.display_title : stubTitle(z.name);
}

// ZIMs passing the current filter row (text over title/name/description +
// language + index-status selects; grouping happens at render time).
function visibleZims() {
  const q = (filterText.value || '').trim().toLowerCase();
  const lang = filterLanguage.value;
  const status = filterStatus.value;
  return zimsData.filter(z => {
    if (lang && (z.language || '') !== lang) return false;
    if (status && z.index_status !== status) return false;
    if (q) {
      const hay = [z.name, cardTitle(z), z.description || '', effectiveCategory(z)]
        .join(' ').toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });
}

async function loadLibrary() {
  const bar = document.getElementById('statusBar');
  try {
    // /health answers 503 — WITH the full degraded body — when the DB probe
    // fails, while /list keeps serving from memory. Fetch health through a
    // path that reads the body regardless of status, and never let it take
    // the library down with it (that was "Error loading library: HTTP 503"
    // with a perfectly listable library underneath).
    // /db-stats is the panel's only source but must never block the library
    // itself — a null there just hides the panel.
    const [health, list, dbStats, recent] = await Promise.all([
      fetchHealth(),
      apiJson('/list'),
      apiJson('/db-stats').catch(() => null),
      apiJson('/audit?limit=8').catch(() => null),
    ]);
    zimsData = list.zims || [];
    renderStatusBar(health);
    populateFilters();
    document.getElementById('filterBar').hidden = !zimsData.length;
    renderIndexBanner(health && health.articles_count || 0);
    renderDbStats(dbStats);
    renderActivity(recent);
    updateIndexPolling();
    renderZims();
  } catch (e) {
    bar.innerHTML =
      `<span><span class="dot bad"></span>Error loading library: ${esc(e.message)}</span>`;
  }
}

// GET /health, body-or-null: a 503 still carries the degraded report, so
// read the JSON regardless of status; null only when nothing parses.
async function fetchHealth() {
  try {
    const r = await apiFetch('/health');
    return await r.json().catch(() => null);
  } catch { return null; }
}

// The status bar carries the health truth the old one hid: DB degraded +
// which branches, and the in-flight vector-index build (hours-long on big
// libraries; silent before). qBittorrent's probe cannot tell "not
// configured" from "configured but offline", so it says `unavailable`.
function renderStatusBar(health) {
  const bar = document.getElementById('statusBar');
  const parts = [];
  if (!health) {
    parts.push('<span><span class="dot bad"></span>service status unavailable</span>');
  } else {
    const dbDown = !health.db_connected || health.status === 'degraded';
    parts.push(`<span><span class="dot ${dbDown ? 'bad' : 'ok'}"></span>`
      + `v${esc(health.version)}</span>`);
    parts.push(`<span>${fmtNum(health.articles_count)} articles indexed</span>`);
    if (dbDown) {
      const why = (health.degraded && health.degraded.length)
        ? ' — ' + esc(health.degraded.join(', ')) : '';
      parts.push(`<span class="chip chip-bad">Database: degraded${why}</span>`);
    }
    parts.push(`<span><span class="dot ${health.qbit_connected ? 'ok' : 'bad'}"></span>`
      + `qBittorrent ${health.qbit_connected ? 'connected' : 'unavailable'}</span>`);
    if (health.index && health.index.building) {
      parts.push('<span class="chip chip-warn" title="CREATE INDEX CONCURRENTLY '
        + 'is running — everything else stays responsive">vector index building…</span>');
    }
  }
  bar.innerHTML = `<span>${zimsData.length} ZIMs</span>` + parts.join('')
    + '<a class="btn btn-sm" href="/openapi.json">API</a>';
}

// ── Recent activity strip (GET /audit?limit=8) ────────────────────────────
// The library page's glimpse of the task/audit log: last few events, with
// the full viewer one click away on /activity.html. Never blocks anything:
// a null render hides the section.
function activityRelTime(iso) {
  const t = Date.parse(iso);
  if (Number.isNaN(t)) return '';
  const secs = Math.max(0, (Date.now() - t) / 1000);
  if (secs < 45) return 'now';
  if (secs < 3600) return `${Math.round(secs / 60)}m ago`;
  if (secs < 86400) return `${Math.round(secs / 3600)}h ago`;
  return `${Math.round(secs / 86400)}d ago`;
}

function renderActivity(a) {
  const box = document.getElementById('activityBox');
  const sum = document.getElementById('activitySum');
  const body = document.getElementById('activityBody');
  if (!box || !sum || !body) return; // harness/variant DOM without the strip
  if (!a) { box.hidden = true; return; }
  box.hidden = false;
  const events = a.events || [];
  sum.textContent = ` ${fmtNum(a.total || 0)} events` +
    (events.length ? ` · last ${activityRelTime(events[0].ts)}` : '');
  if (!events.length) {
    body.innerHTML = '<div class="db-na">Nothing recorded yet.</div>';
    return;
  }
  body.innerHTML = events.map(e =>
    `<div style="display:flex;gap:12px;padding:3px 0;border-bottom:1px solid #21262d;">` +
    `<span style="color:var(--muted);min-width:56px;font-size:12px">` +
      `${esc(activityRelTime(e.ts))}</span>` +
    `<span style="min-width:180px;font-size:12px">${esc(e.action)}</span>` +
    `<span style="flex:1;font-size:12px;color:var(--muted);overflow:hidden;` +
      `text-overflow:ellipsis;white-space:nowrap">${esc(e.target || '')}</span>` +
    `<span class="db-na" style="color:${e.status === 'error' ? 'var(--red)' : `var(--muted)`}` +
      `;font-size:12px">${esc(e.status)}</span></div>`).join('');
}

const activityBoxEl = document.getElementById('activityBox');
if (activityBoxEl) {
  // Refresh when the operator opens it (the page-load copy goes stale
  // exactly when someone is watching).
  activityBoxEl.addEventListener('toggle', (ev) => {
    if (ev.target.open) {
      apiJson('/audit?limit=8').then(renderActivity).catch(() => {});
    }
  });
}

// ── Database status panel (GET /db-stats) ─────────────────────────────────
// Sizes, counts, index health. The closed summary carries the headline
// numbers; opening it reveals per-table and per-index breakdowns plus the
// vector-index state (the thing that makes semantic search fast or slow).
function renderDbStats(s) {
  const panel = document.getElementById('dbStats');
  const sum = document.getElementById('dbStatsSummary');
  const body = document.getElementById('dbStatsBody');
  if (!s) { panel.hidden = true; return; }
  panel.hidden = false;
  const zc = s.zims || {};
  const indexedZims = (zc.ready || 0) + (zc.indexing || 0);
  sum.textContent = ` ${fmtBytes(s.db_size_bytes)} · ` +
    `${fmtNum(s.articles && s.articles.rows_estimate)} articles ` +
    `(${fmtNum(s.articles && s.articles.embedded)} embedded) · ` +
    `${indexedZims}/${zc.total || 0} ZIMs indexed`;

  const rowsTbl = (s.tables || []).map(t =>
    `<tr><td>${esc(t.name)}</td><td class="num">${fmtNum(t.rows_estimate)}</td>` +
    `<td class="num">${fmtBytes(t.total_bytes)}</td>` +
    `<td class="num">${fmtNum(t.index_count)}</td></tr>`).join('');
  const idxRows = (s.indexes || []);
  const badIdx = idxRows.filter(i => !i.valid);
  const idxTbl = idxRows.slice(0, 12).map(i =>
    `<tr${i.valid ? '' : ' class="bad"'}><td>${esc(i.table)}</td>` +
    `<td>${esc(i.name)}</td><td class="num">${fmtBytes(i.bytes)}</td>` +
    `<td>${i.valid ? '' : 'invalid'}</td></tr>`).join('');

  let viNote = '';
  const vi = s.vector_index;
  if (vi) {
    const stateTxt = { present: 'present', absent: 'missing',
      present_invalid: 'invalid (failed/in-progress build)' }[vi.index] || vi.index;
    const cls = vi.degraded ? 'warn' : (vi.index === 'present' ? '' : 'warn');
    viNote = `<div class="db-note ${cls}">Semantic (vector) index ` +
      `<code>idx_articles_embedding</code>: <strong>${esc(stateTxt)}</strong>` +
      ` over ${fmtNum(vi.embedded_rows)} embedded rows.` +
      (vi.degraded ? ` ${esc(vi.degraded)}` : '') + `</div>`;
  }
  const badNote = badIdx.length
    ? `<div class="db-note err">${badIdx.length} invalid index(es) — a failed ` +
      'CONCURRENTLY build; drop and rebuild it (it is not used by queries).</div>'
    : '';
  const errZims = zc.error || 0;
  const pendZims = zc.pending || 0;
  const zimNote = (errZims || pendZims)
    ? `<div class="db-note${errZims ? ' err' : ' warn'}">` +
      (errZims ? `${errZims} ZIM(s) failed indexing — see the card error. ` : '') +
      (pendZims ? `${pendZims} ZIM(s) pending — not searchable until indexed.` : '') +
      '</div>'
    : '';

  body.innerHTML = `
    <div class="db-col">
      <h3>Tables</h3>
      <table class="db-tbl"><tr><th>name</th><th class="num">rows≈</th>` +
      `<th class="num">size</th><th class="num">idx</th></tr>${rowsTbl}</table>
    </div>
    <div class="db-col">
      <h3>Indexes${idxRows.length > 12 ? ' (top 12 by size)' : ''}</h3>
      <table class="db-tbl"><tr><th>table</th><th>name</th><th class="num">size</th>` +
      `<th></th></tr>${idxTbl}</table>
      ${viNote}${badNote}
    </div>`;
  if (zimNote) body.insertAdjacentHTML('beforeend', zimNote);
}

// ── Empty-index banner (no content indexed yet → act now) ───────────────
// Shown when the corpus has zero indexed articles and the library is not
// empty — the live-deployment state where manually placed ZIMs sit at
// index_status='pending' and search returns nothing. Names the action that
// fixes it (POST /index, in-process: no restart needed).
function renderIndexBanner(articlesCount) {
  const banner = document.getElementById('indexBanner');
  const total = zimsData.length;
  if (articlesCount > 0 || !total) { banner.hidden = true; return; }
  const unindexed = zimsData.filter(
    z => z.index_status === 'pending' || z.index_status === 'error',
  ).length;
  // The "0 of N not indexed" edge: every ZIM is already ready/indexing
  // while the corpus still reports zero articles (e.g. article-less
  // archives). The banner's action cannot fix that state, so hide it
  // instead of rendering a zero count.
  if (!unindexed) { banner.hidden = true; return; }
  document.getElementById('indexBannerText').innerHTML =
    `No content is indexed yet — ${unindexed} of ${total} ZIM files are not ` +
    'indexed. Use <strong>Index pending ZIMs</strong> to start indexing in ' +
    'the background (no restart needed).';
  banner.hidden = false;
}

// ── Indexing progress polling ──────────────────────────────────────────
// While any ZIM is `indexing`, refresh the library every 5 s so the cards'
// progress bars move. A separate interval from the downloads poll (a
// different resource at a different cadence) — the two never poll the same
// endpoint against each other. Stops as soon as nothing is indexing.
let indexPoll = null;
function updateIndexPolling() {
  const anyIndexing = zimsData.some(z => z.index_status === 'indexing');
  if (anyIndexing && !indexPoll) {
    indexPoll = setInterval(() => {
      if (!document.hidden) loadLibrary();
    }, INDEX_POLL_INTERVAL_MS);
  } else if (!anyIndexing && indexPoll) {
    clearInterval(indexPoll);
    indexPoll = null;
  }
}

// The idle library refresh tick (the 15 s cadence). Suppressed while the
// index-progress poll above is active: the 5 s poll already refreshes the
// same /health + /list data at a faster cadence, so running both would
// double-poll the library during an index run. The interval is registered
// once and never cleared — suppression happens here at tick time, so the
// refresh simply resumes on the next idle tick once the index poll stops.
function idleLibraryRefresh() {
  if (document.hidden) return;
  if (indexPoll !== null) return; // the 5 s index poll covers the data meanwhile
  loadLibrary();
}

// ── Indexing actions (POST /index) ─────────────────────────────────────

// Honest failure toast: the auth middleware's 401 body carries the error
// string "authentication required" (apiJson throws exactly that), so an
// auth rejection names the admin password explicitly; anything else
// surfaces the server's message.
function failToast(e) {
  return e.message.includes('authentication required')
    ? 'Admin password required — enter it when prompted'
    : 'Failed: ' + e.message;
}

// The banner's global button: the bulk form (no body = every ZIM).
async function indexAll() {
  const btn = document.getElementById('indexNowBtn');
  btn.disabled = true;
  try {
    const res = await apiJson('/index', { method: 'POST' });
    // `started: false` = accepted no-op: a run covering the request is
    // already in flight (the server's in-flight guard). Older servers
    // omit the field entirely — treat "absent" as started (tolerant).
    toast(res.started === false
      ? 'Indexing is already running — nothing new started'
      : 'Indexing started — watch the cards for progress');
    loadLibrary();
  } catch (e) {
    toast(failToast(e), false);
  }
  btn.disabled = false;
}

document.getElementById('indexNowBtn').addEventListener('click', indexAll);

// The banner's second button: enrich pending/error rows from the catalog
// feed BEFORE indexing, so the cards show real titles right away.
async function matchCatalog() {
  const btn = document.getElementById('matchCatalogBtn');
  btn.disabled = true;
  try {
    const res = await apiJson('/catalog/match', { method: 'POST' });
    if (res.matched.length) {
      toast(`Catalog metadata applied to ${res.matched.length} ` +
        `${res.matched.length > 1 ? 'ZIMs' : 'ZIM'}`);
      await loadLibrary(); // show the fresh titles/descriptions
    } else {
      toast(`No unindexed ZIMs matched the catalog feed (${res.feed_entries} entries)`);
    }
  } catch (e) {
    toast(failToast(e).replace('Failed: ', 'Catalog match failed: '), false);
  }
  btn.disabled = false;
}

document.getElementById('matchCatalogBtn').addEventListener('click', matchCatalog);

// One targeted ZIM (the per-card button): names: [name]. The button is
// disabled for the request's duration so a double-click cannot fire a
// second request under the first (the server-side in-flight guard would
// still hold — `started: false` — but the disabled button is the UI-level
// signal that a request is already under way; same idiom as `matchCatalog`).
async function indexOne(name, btn) {
  if (btn) btn.disabled = true;
  try {
    const res = await apiJson('/index', {
      method: 'POST',
      body: JSON.stringify({ names: [name] }),
    });
    // `started: false` = accepted no-op (a run covering this name is
    // already in flight); a missing field (older servers) = started.
    toast(res.started === false
      ? `Indexing is already running for ${name} — nothing new started`
      : `Indexing started for ${name}`);
    loadLibrary();
  } catch (e) {
    toast(failToast(e), false);
  }
  // `loadLibrary()` may have re-rendered the grid (detaching this button
  // node) — re-enabling a detached node is a harmless no-op then.
  if (btn) btn.disabled = false;
}

document.getElementById('zims').addEventListener('click', (e) => {
  const btn = e.target.closest('[data-index]');
  if (btn) indexOne(btn.dataset.index, btn);
});

// Per-card category override: the free-text `category` wins over the
// name-derived one wherever the UI groups (see effectiveCategory). The
// server converges /list immediately, so the card jumps groups at once.
// Cancel is a no-op; blank restores the name-derived auto category.
document.getElementById('zims').addEventListener('click', async (e) => {
  const btn = e.target.closest('[data-cat]');
  if (!btn) return;
  const name = btn.dataset.cat;
  const z = zimsData.find((x) => x.name === name);
  const v = prompt(`Category for ${name} (blank = auto-derive from the file name):`,
    (z && z.category) || '');
  if (v === null) return; // cancelled — nothing changed
  const next = v.trim();
  btn.disabled = true;
  try {
    await apiJson(`/settings/zim/${encodeURIComponent(name)}`, {
      method: 'PUT', body: JSON.stringify({ category: next }),
    });
    if (z) z.category = next;
    renderZims();
    toast(next ? `Category set to "${next}"` : `Category reset (auto) for ${name}`);
  } catch (err) {
    toast('Category update failed: ' + err.message, false);
    btn.disabled = false;
  }
});

// Per-card "why is it like this" line: what the status means *for search*
// and what would change it — the raw status word alone ("pending") never
// answered "pending for what?".
function statusWhy(z) {
  switch (z.index_status) {
    case 'ready': {
      const emb = z.embed_enabled
        ? ' · embedding on (semantic search included)'
        : ' · embedding off (keyword search only)';
      return `<div class="why ok">Searchable.${emb}</div>`;
    }
    case 'indexing':
      return `<div class="why">Indexing now — searchable when it reaches ` +
        `${fmtNum(z.entry_count)} entries.</div>`;
    case 'error': {
      const err = String(z.index_error || 'no error detail recorded');
      const short = err.length > 140 ? err.slice(0, 140) + '…' : err;
      return `<div class="why err" title="${esc(err)}">Indexing failed: ` +
        `${esc(short)} — fix the cause and press Index to retry.</div>`;
    }
    default: // pending (and any future not-yet-indexed value)
      return '<div class="why">Not searchable yet — never indexed. ' +
        'Press <strong>Index</strong> to add its articles to search.</div>';
  }
}

// The card grid, grouped by (derived or overridden) category — one titled
// section per category, ZIMs of the same kind together. Sections sort by
// name; an unnamed group falls under "Other".
function renderZims() {
  const root = document.getElementById('zims');
  const zims = visibleZims();
  if (!zimsData.length) {
    root.innerHTML =
      '<div class="empty">No ZIM files found. Add one via Downloads below, or place a '
      + '.zim file in the configured ZIM directory.</div>';
    return;
  }
  if (!zims.length) {
    root.innerHTML = '<div class="empty">No ZIMs match the filter above.</div>';
    return;
  }
  const groups = new Map();
  for (const z of zims) {
    const cat = effectiveCategory(z) || 'Other';
    if (!groups.has(cat)) groups.set(cat, []);
    groups.get(cat).push(z);
  }
  const cats = [...groups.keys()].sort((a, b) => a.localeCompare(b));
  root.innerHTML = cats.map(cat => `
    <section class="zim-group">
      <h2 class="group-h">${esc(cat)} <span class="count">· ${groups.get(cat).length}</span></h2>
      <div class="zim-grid">${groups.get(cat).map(zimCard).join('')}</div>
    </section>`).join('');
}

function zimCard(z) {
    const pct = Math.min(MAX_PERCENT, Math.round((z.index_progress || 0) * 100));
    // F9: the progress bar implies work in progress — only `indexing`
    // cards get it. `pending` cards get a plain "not indexed" label below.
    const bar = z.index_status === 'indexing'
      ? `<div class="prog"><div style="width:${pct}%"></div></div>` : '';
    // Plain label for not-yet-indexed cards (the raw status word would be
    // an opaque implementation detail here).
    const statusLabel = z.index_status === 'pending' ? 'not indexed' : z.index_status;
    // Content-integrity record (SEC): short observed SHA-256 (full hash in
    // the tooltip), a "publisher verified" badge when the source declared a
    // claim and it matched, and a drift warning when the same identity
    // served different bytes at a later install (flag, not rejection).
    const shaBadge = z.content_sha256
      ? `<span class="badge" title="content SHA-256: ${esc(z.content_sha256)}">`
        + `sha ${esc(z.content_sha256.slice(0, 12))}…</span>`
      : '';
    const verifiedBadge = z.publisher_sha256
      ? '<span class="badge badge-green" '
        + 'title="publisher-declared SHA-256 verified against '
        + 'the installed bytes">'
        + 'publisher verified</span>'
      : '';
    const driftBadge = z.digest_drift
      ? '<span class="badge badge-warn" '
        + 'title="same source served different bytes at a later install — '
        + 'inspect before relying on this ZIM">'
        + 'digest drift</span>'
      : '';
    const integrityBadges = `${shaBadge} ${verifiedBadge} ${driftBadge}`;
    const embedBadge = z.embed_enabled
      ? '<span class="badge badge-green">embedding on</span>'
      : '';
    return `
    <div class="zim-card">
      <div class="zim-card-top">
        <div class="zim-title-block">
          <h3 class="zim-title">${esc(cardTitle(z))}</h3>
          <div class="zim-filename" title="${esc(z.name)}">${esc(z.name)}</div>
        </div>
        <div class="zim-badges">
          <span class="badge">${esc(z.language)}</span>
          ${z.date ? `<span class="badge">${esc(z.date)}</span>` : ''}
          ${z.creator ? `<span class="badge" title="creator">${esc(z.creator)}</span>` : ''}
          ${integrityBadges}
        </div>
      </div>
      <div class="meta">
        <div>${fmtNum(z.entry_count)} entries · ${fmtBytes(z.file_size)}</div>
        <div>${fmtNum(z.indexed_entries)} indexed${
          z.index_status === 'indexing' ? ` · ${pct}%` : ''}</div>
        ${bar}
        <div class="mt8">
          <span class="status status-${esc(z.index_status)}">${esc(statusLabel)}</span>
          ${embedBadge}
        </div>
        ${statusWhy(z)}
        ${z.description
          ? `<div class="zim-desc" title="${esc(z.description)}">${esc(z.description)}</div>`
          : ''}
      </div>
      <div class="zim-settings">
        ${zimControls(z)}
      </div>
      <div class="zim-actions">
        <a class="btn" href="/search.html?q=&zim=${encodeURIComponent(z.name)}">Search</a>
        <button class="btn btn-xs" data-cat="${esc(z.name)}"
          title="Override the grouping category
(blank restores the name-derived one)">categorize</button>
      </div>
    </div>`;
}

// ── Filter row events ─────────────────────────────────────────────────────
// Text filter: ~150 ms debounce (same pattern as the catalog page's `q`
// filter) — rapid typing coalesces into one render instead of re-rendering
// the card grid on every keystroke (select filters stay immediate: their
// `change` event fires on commit, not per keystroke).
let textDebounce = null;
filterText.addEventListener('input', () => {
  clearTimeout(textDebounce);
  textDebounce = setTimeout(renderZims, TEXT_FILTER_DEBOUNCE_MS);
});
filterLanguage.addEventListener('change', renderZims);
filterStatus.addEventListener('change', renderZims);

// Per-ZIM settings (immediate save)
document.getElementById('zims').addEventListener('change', async (e) => {
  const name = e.target.dataset.embed;
  if (!name) return;
  try {
    await apiJson(`/settings/zim/${encodeURIComponent(name)}`, {
      method: 'PUT',
      body: JSON.stringify({ embed_enabled: e.target.checked }),
    });
    // Write through to the in-memory data: a filter keystroke re-renders
    // from zimsData, and without this the toggle visibly flips back until
    // the next 15 s library refresh.
    const z = zimsData.find((x) => x.name === name);
    if (z) z.embed_enabled = e.target.checked;
    toast(`Embedding ${e.target.checked ? 'enabled' : 'disabled'} for ${name}`);
  } catch (err) {
    toast('Save failed: ' + err.message, false);
    e.target.checked = !e.target.checked;
  }
});

// ── Downloads ───────────────────────────────────────────────────────────
// ── Collections (GET/POST/PUT/DELETE /collections) ──────────────────
// A collection is a named, favoritable group of ZIMs — the user-facing
// curation concept the API always had but no page showed. Mutations 401
// without a token (apiFetch prompts for the admin password).
let collections = [];

async function loadCollections() {
  try {
    const d = await apiJson('/collections');
    collections = d.collections || [];
    renderCollections();
  } catch { /* panel is best-effort: keep the last render */ }
}

function renderCollections() {
  const el = document.getElementById('colList');
  if (!collections.length) {
    el.innerHTML = '<div class="empty">No collections yet — group ZIMs into '
      + 'curated sets ("Reference", "School" …) with + New above.</div>';
    return;
  }
  el.innerHTML = collections.map(c => `
    <div class="col-item">
      <button class="col-fav ${c.is_favorite ? 'on' : ''}"
        data-col="${c.id}" data-colact="fav" aria-pressed="${c.is_favorite ? 'true' : 'false'}"
        aria-label="Toggle favorite" title="Favorite">${c.is_favorite ? '★' : '☆'}</button>
      <span class="col-label">${esc(c.label)}</span>
      <span class="col-members">${esc((c.zim_names || []).join(', ') || 'no ZIMs yet')}</span>
      <button class="btn btn-xs" data-col="${c.id}" data-colact="edit">Edit</button>
      <button class="btn btn-xs btn-danger" data-col="${c.id}" data-colact="del">Delete</button>
    </div>`).join('');
}

// Comma-separated ZIM names → array ('' → []).
function parseZimList(s) {
  return String(s || '').split(',').map(x => x.trim()).filter(Boolean);
}

async function createCollection() {
  const name = (prompt('Collection id (short, unique, e.g. "reference"):') || '').trim();
  if (!name) return;
  const label = (prompt('Display label:', name) || '').trim() || name;
  const zimNames = parseZimList(prompt('ZIMs in this collection (comma-separated names):', ''));
  try {
    await apiJson('/collections', {
      method: 'POST',
      body: JSON.stringify({ name, label, zim_names: zimNames, is_favorite: false }),
    });
    toast(`Collection "${label}" created`);
    loadCollections();
  } catch (e) { toast('Create failed: ' + e.message, false); }
}

async function editCollection(c) {
  const label = prompt('Display label:', c.label);
  if (label === null) return;
  const zimsCsv = prompt('ZIMs (comma-separated names):', (c.zim_names || []).join(', '));
  if (zimsCsv === null) return;
  try {
    await apiJson(`/collections/${c.id}`, {
      method: 'PUT',
      body: JSON.stringify({ label: label.trim() || c.label, zim_names: parseZimList(zimsCsv) }),
    });
    toast('Collection updated');
    loadCollections();
  } catch (e) { toast('Update failed: ' + e.message, false); }
}

async function deleteCollection(c) {
  if (!confirm(`Delete collection "${c.label}"? (the ZIMs themselves are untouched)`)) return;
  try {
    await apiJson(`/collections/${c.id}`, { method: 'DELETE' });
    toast(`Collection "${c.label}" deleted`);
    loadCollections();
  } catch (e) { toast('Delete failed: ' + e.message, false); }
}

document.getElementById('colNew').addEventListener('click', createCollection);
document.getElementById('colList').addEventListener('click', async (e) => {
  const btn = e.target.closest('[data-col]');
  if (!btn) return;
  const c = collections.find(x => String(x.id) === btn.dataset.col);
  if (!c) return;
  if (btn.dataset.colact === 'fav') {
    try {
      await apiJson(`/collections/${c.id}`, {
        method: 'PUT', body: JSON.stringify({ is_favorite: !c.is_favorite }),
      });
      loadCollections();
    } catch (err) { toast('Update failed: ' + err.message, false); }
  } else if (btn.dataset.colact === 'edit') editCollection(c);
  else deleteCollection(c);
});

// (Collections live above; this is the downloads section.)
// Poll handle + capped rendering: the endpoint returns up to 500 rows and a
// full re-render every 3 s poll would stomp the page, so only the newest
// DOWNLOAD_RENDER_CAP rows render until "show older" is clicked.
let dlPoll = null;
const DOWNLOAD_RENDER_CAP = 30;
let dlRows = [];
let dlShown = DOWNLOAD_RENDER_CAP;

// One fetch: refreshes the cached rows and renders; returns "still
// active" for the poller. Throws on a failed fetch (the poller backs off).
async function fetchDownloads() {
  const data = await apiJson('/downloads');
  dlRows = data.downloads || [];
  if (dlShown > dlRows.length) dlShown = Math.max(dlRows.length, 1);
  renderDownloads();
  return dlRows.some(
    d => d.status === 'queued' || d.status === 'downloading' || d.status === 'seeding',
  );
}

async function loadDownloads() {
  try {
    if (await fetchDownloads()) ensureDownloadPolling();
  } catch (e) {
    // A visible error state beats a silently blank section.
    document.getElementById('dlList').innerHTML =
      `<div class="empty">Downloads unavailable: ${esc(e.message)}</div>`;
    ensureDownloadPolling(); // retry quietly, backing off while failing
  }
}

// Poll while anything is in flight; fetch failures double the interval
// (startPoll) up to a minute instead of hammering a failing endpoint.
function ensureDownloadPolling() {
  if (dlPoll) return;
  dlPoll = startPoll({
    intervalMs: DOWNLOAD_POLL_INTERVAL_MS,
    tick: async () => {
      if (!(await fetchDownloads())) { dlPoll = null; return false; }
      return true;
    },
  });
}

// `rows` optionally overrides the cached list (tests / one-off renders).
function renderDownloads(rows) {
  if (rows) dlRows = rows;
  const list = document.getElementById('dlList');
  if (!dlRows.length) { list.innerHTML = '<div class="empty">No downloads yet.</div>'; return; }
  const shown = dlRows.slice(0, dlShown);
  const rest = dlRows.length - shown.length;
  const more = rest > 0
    ? `<div class="mt4"><button class="btn btn-xs" data-dlmore="1">`
      + `Show ${Math.min(DOWNLOAD_RENDER_CAP, rest)} older</button></div>`
    : '';
  list.innerHTML = shown.map(dlRow).join('') + more;
}

function dlRow(d) {
  const pct = Math.min(MAX_PERCENT, Math.round((d.progress || 0) * 100));
  const inFlight = d.status === 'queued' || d.status === 'downloading';
  const speed = d.speed_bps ? ` · ${fmtBytes(d.speed_bps)}/s` : '';
  const upSpeed = d.up_speed_bps ? ` · ▲ ${fmtBytes(d.up_speed_bps)}/s` : '';
  const eta = d.eta_secs ? ` · ETA ${fmtEta(d.eta_secs)}` : '';
  const progBg = d.status === 'queued' ? 'var(--muted)' : 'var(--accent)';
  const prog = inFlight
    ? `<div class="prog"><div style="width:${pct}%;background:${progBg}"></div></div>`
    : '';
  const statusColor = {
    queued: 'var(--muted)',
    downloading: 'var(--accent)',
    complete: 'var(--green)',
    seeding: 'var(--purple)',
    error: 'var(--red)',
    cancelled: 'var(--muted)',
  }[d.status] || 'var(--muted)';
  let seedDetail = '';
  if (d.status === 'seeding') {
    const up = d.up_speed_bps != null ? `▲ ${fmtBytes(d.up_speed_bps)}/s` : '▲ –';
    const ratio = d.ratio != null ? ` · ratio ${d.ratio.toFixed(2)}` : '';
    const seeds = d.num_seeds != null ? ` · ${d.num_seeds} seeders` : '';
    const down = d.speed_bps ? ` · ▼ ${fmtBytes(d.speed_bps)}/s` : '';
    seedDetail = `<div class="detail">${up}${ratio}${seeds}${down}</div>`;
  }
  const cancelBtn = inFlight
    ? `<button class="btn btn-danger btn-xs" data-id="${d.id}"
        title="Cancel this download (frees its .part space)">Cancel</button>`
    : '';
  // created_at is ISO-precise; the row shows a short local date (raw value
  // stays in the tooltip). `fmtDate` echoes its input verbatim when it is not
  // a parseable date (common.js: `isNaN(d) ? String(s)`), and this is an
  // innerHTML sink, so the result needs `esc` like every other interpolation
  // here — `activity.js`/`catalog.js` already wrap it the same way.
  const when = d.created_at
    ? `<span class="dl-date" title="${esc(d.created_at)}">${esc(fmtDate(d.created_at))}</span>`
    : '';
  return `
    <div class="dl-item">
      <div class="row1">
        <span class="status" style="color:${statusColor}">${esc(d.status)}</span>
        <span class="name">${esc(d.name)}</span>
        ${when}
        ${cancelBtn}
      </div>
      <div class="row1 mt4"><span class="url">${esc(d.url)}</span></div>
      ${prog}
      ${inFlight ? `<div class="detail">${pct}%${speed}${upSpeed}${eta}</div>` : ''}
      ${seedDetail}
      ${d.error ? `<div class="detail"><span class="err">${esc(d.error)}</span></div>` : ''}
    </div>`;
}

async function addDownload() {
  const url = document.getElementById('dlUrl').value.trim();
  const name = document.getElementById('dlName').value.trim();
  if (!url) { toast('Enter a URL or magnet link', false); return; }
  const btn = document.getElementById('dlAdd');
  btn.disabled = true;
  try {
    await apiJson('/downloads', {
      method: 'POST',
      body: JSON.stringify({ url, name: name || undefined }),
    });
    document.getElementById('dlUrl').value = '';
    document.getElementById('dlName').value = '';
    toast('Download queued');
    loadDownloads();
  } catch (e) { toast('Failed: ' + e.message, false); }
  btn.disabled = false;
}
document.getElementById('dlUrl').addEventListener('keydown', e => {
  if (e.key === 'Enter') addDownload();
});
// Enter in the name field submits too — same as the Search page.
document.getElementById('dlName').addEventListener('keydown', e => {
  if (e.key === 'Enter') addDownload();
});
document.getElementById('dlAdd').addEventListener('click', addDownload);
document.getElementById('dlList').addEventListener('click', e => {
  if (e.target.closest('[data-dlmore]')) {
    dlShown += DOWNLOAD_RENDER_CAP;
    renderDownloads();
    return;
  }
  const btn = e.target.closest('[data-id]');
  if (btn) cancelDownload(Number(btn.dataset.id), btn);
});

async function cancelDownload(id, btn) {
  if (btn) btn.disabled = true; // one click; success re-renders the list
  try {
    // apiJson so a failure surfaces the server's precise message
    // ("download 7 is not cancellable (status: complete)") instead of a bare
    // HTTP status code.
    await apiJson(`/downloads/${id}`, { method: 'DELETE' });
    toast('Download cancelled');
    loadDownloads();
  } catch (e) {
    toast('Cancel failed: ' + e.message, false);
    if (btn) btn.disabled = false;
  }
}

loadLibrary();
loadCollections(); // curation panel (GET /collections)
loadDownloads();
setInterval(idleLibraryRefresh, LIBRARY_REFRESH_INTERVAL_MS);
// keep index progress / new files fresh (paused while the tab is hidden;
// suppressed while the index poll is active — see idleLibraryRefresh)
