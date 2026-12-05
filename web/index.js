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
const filterCategory = document.getElementById('zimFilterCategory');
const filterLanguage = document.getElementById('zimFilterLanguage');
const filterStatus = document.getElementById('zimFilterStatus');

// (Re)populate the filter selects from the current library data, keeping a
// selection if it still exists.
function populateFilters() {
  const cats = [...new Set(zimsData.map(effectiveCategory).filter(Boolean))].sort();
  const langs = [...new Set(zimsData.map(z => z.language || '').filter(Boolean))].sort();
  const statuses = [...new Set(zimsData.map(z => z.index_status || '').filter(Boolean))].sort();
  fillSelect(filterCategory, cats);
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

// ZIMs passing the current filter row (text over title/name/description/
// category + category + language + index-status selects).
function visibleZims() {
  const q = (filterText.value || '').trim().toLowerCase();
  const cat = filterCategory.value;
  const lang = filterLanguage.value;
  const status = filterStatus.value;
  return zimsData.filter(z => {
    if (cat && effectiveCategory(z) !== cat) return false;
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
    const [health, list] = await Promise.all([
      apiJson('/health'),
      apiJson('/list'),
    ]);
    zimsData = list.zims || [];
    bar.innerHTML =
      `<span><span class="dot ok"></span>v${esc(health.version)}</span>` +
      `<span>${zimsData.length} ZIMs</span>` +
      `<span>${fmtNum(health.articles_count)} articles indexed</span>` +
      `<span><span class="dot ${health.qbit_connected ? 'ok' : 'bad'}"></span>qBittorrent ` +
      `${health.qbit_connected ? 'connected' : 'not configured'}</span>` +
      `<a class="btn btn-sm" href="/openapi.json">API</a>`;
    populateFilters();
    document.getElementById('filterBar').hidden = !zimsData.length;
    renderIndexBanner(health.articles_count || 0);
    updateIndexPolling();
    renderZims();
  } catch (e) {
    bar.innerHTML =
      `<span><span class="dot bad"></span>Error loading library: ${esc(e.message)}</span>`;
  }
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

function renderZims() {
  const grid = document.getElementById('zims');
  const zims = visibleZims();
  if (!zimsData.length) {
    grid.innerHTML =
      '<div class="empty">No ZIM files found. Add one via Downloads below, or place a '
      + '.zim file in the configured ZIM directory.</div>';
    return;
  }
  if (!zims.length) {
    grid.innerHTML = '<div class="empty">No ZIMs match the filter above.</div>';
    return;
  }
  grid.innerHTML = zims.map(z => {
    const pct = Math.min(MAX_PERCENT, Math.round((z.index_progress || 0) * 100));
    // F9: the progress bar implies work in progress — only `indexing`
    // cards get it. `pending` cards get a plain "not indexed" label below.
    const bar = z.index_status === 'indexing'
      ? `<div class="prog"><div style="width:${pct}%"></div></div>` : '';
    // Plain label for not-yet-indexed cards (the raw status word would be
    // an opaque implementation detail here).
    const statusLabel = z.index_status === 'pending' ? 'not indexed' : z.index_status;
    const cat = effectiveCategory(z);
    const catBadge = cat ? `<span class="badge badge-cat">${esc(cat)}</span>` : '';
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
          ${catBadge}
          <span class="badge">${esc(z.language)}</span>
          ${z.date ? `<span class="badge">${esc(z.date)}</span>` : ''}
          ${integrityBadges}
        </div>
      </div>
      <div class="meta">
        <div>${fmtNum(z.entry_count)} entries · ${fmtBytes(z.file_size)}</div>
        <div>${fmtNum(z.indexed_entries)} indexed · ${pct}%</div>
        ${bar}
        <div class="mt8">
          <span class="status status-${esc(z.index_status)}">${esc(statusLabel)}</span>
          ${embedBadge}
        </div>
      </div>
      <div class="zim-settings">
        ${zimControls(z)}
      </div>
      <div class="zim-actions">
        <a class="btn" href="/search.html?q=&zim=${encodeURIComponent(z.name)}">Search</a>
      </div>
    </div>`;
  }).join('');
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
filterCategory.addEventListener('change', renderZims);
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
    toast(`Embedding ${e.target.checked ? 'enabled' : 'disabled'} for ${name}`);
  } catch (err) {
    toast('Save failed: ' + err.message, false);
    e.target.checked = !e.target.checked;
  }
});

// ── Downloads ───────────────────────────────────────────────────────────
let dlPoll = null;

async function loadDownloads() {
  let data;
  try {
    data = await apiJson('/downloads');
  } catch { return; }
  const dl = data.downloads || [];
  renderDownloads(dl);
  // Keep polling only while something is in flight.
  const active = dl.some(
    d => d.status === 'queued' || d.status === 'downloading' || d.status === 'seeding'
  );
  if (active && !dlPoll) dlPoll = setInterval(loadDownloads, DOWNLOAD_POLL_INTERVAL_MS);
  if (!active && dlPoll) { clearInterval(dlPoll); dlPoll = null; }
}

function renderDownloads(dl) {
  const list = document.getElementById('dlList');
  if (!dl.length) { list.innerHTML = '<div class="empty">No downloads yet.</div>'; return; }
  list.innerHTML = dl.map(d => {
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
      ? `<button class="btn btn-danger btn-xs" data-id="${d.id}">Cancel</button>`
      : '';
    return `
    <div class="dl-item">
      <div class="row1">
        <span class="status" style="color:${statusColor}">${esc(d.status)}</span>
        <span class="name">${esc(d.name)}</span>
        ${cancelBtn}
      </div>
      <div class="row1 mt4"><span class="url">${esc(d.url)}</span></div>
      ${prog}
      ${inFlight ? `<div class="detail">${pct}%${speed}${upSpeed}${eta}</div>` : ''}
      ${seedDetail}
      ${d.error ? `<div class="detail"><span class="err">${esc(d.error)}</span></div>` : ''}
    </div>`;
  }).join('');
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
document.getElementById('dlAdd').addEventListener('click', addDownload);
document.getElementById('dlList').addEventListener('click', e => {
  const btn = e.target.closest('[data-id]');
  if (btn) cancelDownload(Number(btn.dataset.id));
});

async function cancelDownload(id) {
  try {
    const r = await apiFetch(`/downloads/${id}`, { method: 'DELETE' });
    if (!r.ok) throw new Error(r.status);
    loadDownloads();
  } catch (e) { toast('Cancel failed: ' + e.message, false); }
}

loadLibrary();
loadDownloads();
setInterval(idleLibraryRefresh, LIBRARY_REFRESH_INTERVAL_MS);
// keep index progress / new files fresh (paused while the tab is hidden;
// suppressed while the index poll is active — see idleLibraryRefresh)
