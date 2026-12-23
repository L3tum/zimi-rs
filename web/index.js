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

// Shared helpers from web/common.js (classic-script globals). The `var`
// alias is load-bearing: a `const`/`let` alias of the same name collides
// with common.js's function declaration in the shared global scope.

var { html, raw, fmtRelTime } = window;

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
      html`<span><span class="dot bad"></span>Error loading library: ${e.message}</span>`;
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
    parts.push(html`<span><span class="dot bad"></span>service status unavailable</span>`);
  } else {
    const dbDown = !health.db_connected || health.status === 'degraded';
    const dot = dbDown ? 'bad' : 'ok';
    parts.push(html`<span><span class="dot ${dot}"></span>v${health.version}</span>`);
    parts.push(html`<span>${fmtNum(health.articles_count)} articles indexed</span>`);
    if (dbDown) {
      const why = (health.degraded && health.degraded.length)
        ? html` — ${health.degraded.join(', ')}` : '';
      parts.push(html`<span class="chip chip-bad">Database: degraded${why}</span>`);
    }
    const qdot = health.qbit_connected ? 'ok' : 'bad';
    const qword = health.qbit_connected ? 'connected' : 'unavailable';
    parts.push(html`<span><span class="dot ${qdot}"></span>qBittorrent ${qword}</span>`);
    if (health.index && health.index.building) {
      parts.push(raw('<span class="chip chip-warn" title="CREATE INDEX '
        + 'CONCURRENTLY is running — everything else stays responsive">'
        + 'vector index building…</span>'));
    }
  }
  // parts holds only html``/raw() fragments, so the default-escaping
  // flatten of ${parts} passes each through verbatim.
  bar.innerHTML = html`<span>${zimsData.length} ZIMs</span>${parts}${
    raw('<a class="btn btn-sm" href="/openapi.json">API</a>')}`;
}

// ── Recent activity strip (GET /audit?limit=8) ────────────────────────────
// The library page's glimpse of the task/audit log: last few events, with
// the full viewer one click away on /activity.html. Never blocks anything:
// a null render hides the section.
// Thin alias over the shared engine (web/common.js fmtRelTime) in the
// strip's 'compact' style: tight labels, no 7-day cap, '' for an
// unparseable ts (the strip is chrome, not data).
function activityRelTime(iso) { return fmtRelTime(iso, 'compact'); }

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
  // Static inline-style fragments of the strip rows. They carry no
  // escapable characters (interpolating them is escape-inert), and hoisting
  // them keeps every template line under max-len without letting a source
  // newline leak into the single-line row markup.
  const actRowStyle = 'display:flex;gap:12px;padding:3px 0;border-bottom:1px solid #21262d;';
  const actTsStyle = 'color:var(--muted);min-width:56px;font-size:12px';
  const actActionStyle = 'min-width:180px;font-size:12px';
  const actTargetStyle =
    'flex:1;font-size:12px;color:var(--muted);overflow:hidden;'
    + 'text-overflow:ellipsis;white-space:nowrap';
  body.innerHTML = events.map(e => html`<div style="${actRowStyle}">${
    html`<span style="${actTsStyle}">${activityRelTime(e.ts)}</span>`}${
    html`<span style="${actActionStyle}">${e.action}</span>`}${
    html`<span style="${actTargetStyle}">${e.target || ''}</span>`}${
    html`<span class="db-na" style="color:${
      e.status === 'error' ? 'var(--red)' : 'var(--muted)'};font-size:12px">${
      e.status}</span>`}</div>`).join('');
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

  const tdNum = (v) => html`<td class="num">${v}</td>`;
  const rowsTbl = (s.tables || []).map(t =>
    html`<tr><td>${t.name}</td>${tdNum(fmtNum(t.rows_estimate))}${
      tdNum(fmtBytes(t.total_bytes))}${tdNum(fmtNum(t.index_count))}</tr>`);
  const idxRows = (s.indexes || []);
  const badIdx = idxRows.filter(i => !i.valid);
  const idxTbl = idxRows.slice(0, 12).map(i =>
    // raw(): the fallback carries markup quotes — escaping it would turn
    // class="bad" into class=&quot;bad&quot; (byte change, not an XSS fix).
    html`<tr${i.valid ? '' : raw(' class="bad"')}><td>${i.table}</td><td>${i.name}</td>${
      tdNum(fmtBytes(i.bytes))}<td>${i.valid ? '' : 'invalid'}</td></tr>`);

  let viNote = '';
  const vi = s.vector_index;
  if (vi) {
    const stateTxt = { present: 'present', absent: 'missing',
      present_invalid: 'invalid (failed/in-progress build)' }[vi.index] || vi.index;
    const cls = vi.degraded ? 'warn' : (vi.index === 'present' ? '' : 'warn');
    viNote = html`<div class="db-note ${cls}">${
      raw('Semantic (vector) index <code>idx_articles_embedding</code>: ')
      }<strong>${stateTxt}</strong> over ${
      fmtNum(vi.embedded_rows)} embedded rows.${
      vi.degraded ? html` ${vi.degraded}` : ''}</div>`;
  }
  const badNote = badIdx.length
    ? html`<div class="db-note err">${badIdx.length}${
      ' invalid index(es) — a failed CONCURRENTLY build; drop and rebuild it '
      }(it is not used by queries).</div>`
    : '';
  const errZims = zc.error || 0;
  const pendZims = zc.pending || 0;
  const zimNote = (errZims || pendZims)
    ? html`<div class="db-note${errZims ? ' err' : ' warn'}">${
      errZims ? `${errZims} ZIM(s) failed indexing — see the card error. ` : ''}${
      pendZims ? `${pendZims} ZIM(s) pending — not searchable until indexed.` : ''
      }</div>`
    : '';

  body.innerHTML = html`
    <div class="db-col">
      <h3>Tables</h3>
      <table class="db-tbl"><tr><th>name</th><th class="num">rows≈</th>${
        raw('<th class="num">size</th><th class="num">idx</th></tr>')
      }${rowsTbl}</table>
    </div>
    <div class="db-col">
      <h3>Indexes${idxRows.length > 12 ? ' (top 12 by size)' : ''}</h3>
      <table class="db-tbl"><tr><th>table</th><th>name</th><th class="num">size</th>${
        raw('<th></th></tr>')}${idxTbl}</table>
      ${viNote}${badNote}
    </div>`;
  if (zimNote) body.insertAdjacentHTML('beforeend', String(zimNote));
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
    html`No content is indexed yet — ${unindexed} of ${total} ZIM files are not indexed.${
      raw(' Use <strong>Index pending ZIMs</strong> to start indexing in '
        + 'the background (no restart needed).')}`;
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
      return html`<div class="why ok">Searchable.${emb}</div>`;
    }
    case 'indexing':
      return html`<div class="why">Indexing now — searchable when it reaches ${
        fmtNum(z.entry_count)} entries.</div>`;
    case 'error': {
      const err = String(z.index_error || 'no error detail recorded');
      const short = err.length > 140 ? err.slice(0, 140) + '…' : err;
      return html`<div class="why err" title="${err}">Indexing failed: ${
        short} — fix the cause and press Index to retry.</div>`;
    }
    default: // pending (and any future not-yet-indexed value)
      return html`<div class="why">Not searchable yet — never indexed. ${
        raw('Press <strong>Index</strong> to add its articles to search.')}</div>`;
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
  root.innerHTML = cats.map(cat => html`
    <section class="zim-group">
      <h2 class="group-h">${cat} <span class="count">· ${groups.get(cat).length}</span></h2>
      <div class="zim-grid">${groups.get(cat).map(zimCard)}</div>
    </section>`).join('');
}

function zimCard(z) {
    const pct = Math.min(MAX_PERCENT, Math.round((z.index_progress || 0) * 100));
    // F9: the progress bar implies work in progress — only `indexing`
    // cards get it. `pending` cards get a plain "not indexed" label below.
    const bar = z.index_status === 'indexing'
      ? html`<div class="prog"><div style="width:${pct}%"></div></div>` : '';
    // Plain label for not-yet-indexed cards (the raw status word would be
    // an opaque implementation detail here).
    const statusLabel = z.index_status === 'pending' ? 'not indexed' : z.index_status;
    // Content-integrity record (SEC): short observed SHA-256 (full hash in
    // the tooltip), a "publisher verified" badge when the source declared a
    // claim and it matched, and a drift warning when the same identity
    // served different bytes at a later install (flag, not rejection).
    const shaBadge = z.content_sha256
      ? html`<span class="badge" title="content SHA-256: ${z.content_sha256}">sha ${
        z.content_sha256.slice(0, 12)}…</span>`
      : '';
    const verifiedBadge = z.publisher_sha256
      ? raw('<span class="badge badge-green" '
        + 'title="publisher-declared SHA-256 verified against '
        + 'the installed bytes">'
        + 'publisher verified</span>')
      : '';
    const driftBadge = z.digest_drift
      ? raw('<span class="badge badge-warn" '
        + 'title="same source served different bytes at a later install — '
        + 'inspect before relying on this ZIM">'
        + 'digest drift</span>')
      : '';
    const integrityBadges = html`${shaBadge} ${verifiedBadge} ${driftBadge}`;
    const embedBadge = z.embed_enabled
      ? raw('<span class="badge badge-green">embedding on</span>')
      : '';
    const desc = z.description
      ? html`<div class="zim-desc" title="${z.description}">${z.description}</div>`
      : '';
    // encodeURIComponent output is attribute-safe (%, alphanumerics only —
    // never & < > "); raw() keeps the URL byte-exact (an apostrophe would
    // otherwise come back as &#39; inside this double-quoted href).
    const searchHref =
      raw('/search.html?q=&zim=' + encodeURIComponent(z.name));
    return html`
    <div class="zim-card">
      <div class="zim-card-top">
        <div class="zim-title-block">
          <h3 class="zim-title">${cardTitle(z)}</h3>
          <div class="zim-filename" title="${z.name}">${z.name}</div>
        </div>
        <div class="zim-badges">
          <span class="badge">${z.language}</span>
          ${z.date ? html`<span class="badge">${z.date}</span>` : ''}
          ${z.creator ? html`<span class="badge" title="creator">${z.creator}</span>` : ''}
          ${integrityBadges}
        </div>
      </div>
      <div class="meta">
        <div>${fmtNum(z.entry_count)} entries · ${fmtBytes(z.file_size)}</div>
        <div>${fmtNum(z.indexed_entries)} indexed${
          z.index_status === 'indexing' ? ` · ${pct}%` : ''}</div>
        ${bar}
        <div class="mt8">
          <span class="status status-${z.index_status}">${statusLabel}</span>
          ${embedBadge}
        </div>
        ${statusWhy(z)}
        ${desc}
      </div>
      <div class="zim-settings">
        ${zimControls(z)}
      </div>
      <div class="zim-actions">
        <a class="btn" href="${searchHref}">Search</a>
        <button class="btn btn-xs" data-cat="${z.name}"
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
  el.innerHTML = collections.map(c => html`
    <div class="col-item">
      <button class="col-fav ${c.is_favorite ? 'on' : ''}"
        data-col="${c.id}" data-colact="fav" aria-pressed="${c.is_favorite ? 'true' : 'false'}"
        aria-label="Toggle favorite" title="Favorite">${c.is_favorite ? '★' : '☆'}</button>
      <span class="col-label">${c.label}</span>
      <span class="col-members">${(c.zim_names || []).join(', ') || 'no ZIMs yet'}</span>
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
      html`<div class="empty">Downloads unavailable: ${e.message}</div>`;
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
    ? html`<div class="mt4"><button class="btn btn-xs" data-dlmore="1">Show ${
      Math.min(DOWNLOAD_RENDER_CAP, rest)} older</button></div>`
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
    ? html`<div class="prog"><div style="width:${pct}%;background:${progBg}"></div></div>`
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
    seedDetail = html`<div class="detail">${up}${ratio}${seeds}${down}</div>`;
  }
  const cancelBtn = inFlight
    ? html`<button class="btn btn-danger btn-xs" data-id="${d.id}"
        title="Cancel this download (frees its .part space)">Cancel</button>`
    : '';
  // created_at is ISO-precise; the row shows a short local date (raw value
  // stays in the tooltip). `fmtDate` echoes its input verbatim when it is not
  // a parseable date (common.js: `isNaN(d) ? String(s)`), so both
  // interpolations need escaping — the html`` sink does it for every one.
  const when = d.created_at
    ? html`<span class="dl-date" title="${d.created_at}">${fmtDate(d.created_at)}</span>`
    : '';
  return html`
    <div class="dl-item">
      <div class="row1">
        <span class="status" style="color:${statusColor}">${d.status}</span>
        <span class="name">${d.name}</span>
        ${when}
        ${cancelBtn}
      </div>
      <div class="row1 mt4"><span class="url">${d.url}</span></div>
      ${prog}
      ${inFlight ? html`<div class="detail">${pct}%${speed}${upSpeed}${eta}</div>` : ''}
      ${seedDetail}
      ${d.error ? html`<div class="detail"><span class="err">${d.error}</span></div>` : ''}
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
