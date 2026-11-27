'use strict';

// ── Magic constants (timing / sizes) ─────────────────────────────────
// Upper bound for a progress percentage (index + download bars).
const MAX_PERCENT = 100;
// How often the download list is re-polled while something is in flight (ms).
const DOWNLOAD_POLL_INTERVAL_MS = 3000;
// How often the library refreshes while the tab is visible (ms).
const LIBRARY_REFRESH_INTERVAL_MS = 15000;

// ── Library ─────────────────────────────────────────────────────────────
// Per-page parts of the shared zimControls() markup (see web/common.js).
const ZIM_CARD_CONTROLS = {
  toggleTitle: 'Enable semantic (embedding) search for this ZIM',
  embedAttr: 'embed',
  labelHtml: '<span title="Embedding">embed</span>',
  catAttr: 'cat',
  msgClass: 'cat-saved',
  msgAttr: 'catmsg',
  msgText: '✓',
};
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
  const fill = (sel, values) => {
    const cur = sel.value;
    sel.innerHTML = '<option value="">All</option>' +
      values.map(v => `<option value="${esc(v)}"${cur === v ? ' selected' : ''}>${esc(v)}</option>`)
        .join('');
  };
  fill(filterCategory, cats);
  fill(filterLanguage, langs);
  fill(filterStatus, statuses);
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
    renderZims();
  } catch (e) {
    bar.innerHTML =
      `<span><span class="dot bad"></span>Error loading library: ${esc(e.message)}</span>`;
  }
}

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
    const bar = (z.index_status === 'indexing' || z.index_status === 'pending')
      ? `<div class="prog"><div style="width:${pct}%"></div></div>` : '';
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
          <span class="status status-${esc(z.index_status)}">${esc(z.index_status)}</span>
          ${embedBadge}
        </div>
      </div>
      <div class="zim-settings">
        ${zimControls(z, ZIM_CARD_CONTROLS)}
      </div>
      <div class="zim-actions">
        <a class="btn" href="/search.html?q=&zim=${encodeURIComponent(z.name)}">Search</a>
      </div>
    </div>`;
  }).join('');
}

// ── Filter row events ─────────────────────────────────────────────────────
filterText.addEventListener('input', renderZims);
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

let catTimers = {};
document.getElementById('zims').addEventListener('input', (e) => {
  const name = e.target.dataset.cat;
  if (!name) return;
  clearTimeout(catTimers[name]);
  catTimers[name] = setTimeout(() => saveCategory(name, e.target), CATEGORY_SAVE_DEBOUNCE_MS);
});
async function saveCategory(name, input) {
  const z = zimsData.find(x => x.name === name);
  if (!z) return;
  const val = input.value.trim();
  if (val === (z.category || '')) return; // unchanged
  try {
    await apiJson(`/settings/zim/${encodeURIComponent(name)}`, {
      method: 'PUT',
      body: JSON.stringify({ category: val || null }),
    });
    z.category = val || null;
    const msg = document.querySelector(`[data-catmsg="${CSS.escape(name)}"]`);
    if (msg) {
      msg.style.opacity = 1;
      setTimeout(() => { msg.style.opacity = 0; }, SAVED_MARKER_FADE_MS);
    }
  } catch (err) { toast('Category save failed: ' + err.message, false); }
}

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
setInterval(() => { if (!document.hidden) loadLibrary(); }, LIBRARY_REFRESH_INTERVAL_MS);
// keep index progress / new files fresh (paused while the tab is hidden)
