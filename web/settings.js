'use strict';

// ── Magic constants (timing) ─────────────────────────────────────
// How long the save-bar success/error message lingers before clearing (ms).
const SAVE_MESSAGE_CLEAR_MS = 6000;

// Shared helpers from web/common.js (classic-script globals). The `var`
// alias is load-bearing: a `const`/`let` alias of the same name collides
// with common.js's function declaration in the shared global scope.
var { html, raw } = window;

// Field metadata: label, description, input type. `int`/`float`/`password`/
// `select` default to text. `config_only` settings render disabled with a 🔒
// "environment (not runtime)" tag (the server marks them `locked`).
const FIELDS = {
  'general.zim_dir': {
    label: 'ZIM directory',
    desc: 'Directory scanned for .zim files (watched for changes)',
  },
  'general.host': { label: 'Bind host' },
  'general.port': { label: 'Port', type: 'int' },
  'general.log_level': {
    label: 'Log level',
    type: 'select',
    options: ['trace', 'debug', 'info', 'warn', 'error'],
  },
  'general.cors_origins': {
    label: 'CORS origins',
    desc: 'Comma-separated allowed origins (applied at startup)',
  },
  'general.trusted_proxy_cidrs': {
    label: 'Trusted proxy CIDRs',
    desc: 'Comma-separated reverse-proxy source CIDRs (applied at startup)',
  },

  'downloads.max_bytes': {
    label: 'Max download size',
    desc: 'Largest .zim accepted by direct downloads (bytes)',
    type: 'int',
  },
  'downloads.allow_private_networks': {
    label: 'Allow private networks',
    desc: 'Permit direct downloads from private/LAN addresses (SSRF opt-in)',
  },

  'search.fts_weight': {
    label: 'Full-text weight',
    desc: 'Hybrid: weight of FTS matches (0–1)',
    type: 'float',
  },
  'search.trgm_weight': {
    label: 'Trigram weight',
    desc: 'Hybrid: weight of fuzzy matches (0–1)',
    type: 'float',
  },
  'search.vector_weight': {
    label: 'Vector weight',
    desc: 'Hybrid: weight of semantic matches (0–1); requires embeddings',
    type: 'float',
  },
  'search.trgm_threshold': {
    label: 'Trigram threshold',
    desc: 'Minimum similarity for fuzzy matches (0–1)',
    type: 'float',
  },
  'search.default_limit':  { label: 'Default result limit', type: 'int' },
  'search.max_limit':      { label: 'Max result limit', type: 'int' },

  'torrent.enabled': {
    label: 'Enable qBittorrent',
    desc: 'Manage ZIM downloads via the qBittorrent Web API. '
      + 'Needs a reachable URL + working login below — use Test to verify.',
  },
  'torrent.url': {
    label: 'qBittorrent URL',
    desc: 'Web API base URL, e.g. http://192.168.1.10:8080 (qBittorrent → '
      + 'Options → Web UI). For a qB on another machine enable “Allow LAN”.',
    probe: { path: '/settings/torrent/test', keys: ['torrent.url',
      'torrent.username', 'torrent.password'], label: 'Test' },
  },
  'torrent.username':       { label: 'qBittorrent username' },
  'torrent.password': {
    label: 'qBittorrent password', type: 'password',
    desc: 'Stored server-side; never displayed back. Leave the dots alone to '
      + 'keep it — type a new value only to replace it.',
  },
  'torrent.save_path': {
    label: 'Save path',
    desc: 'Directory inside qBittorrent where ZIM torrents are stored',
  },
  'torrent.category':       { label: 'Torrent category' },
  'torrent.max_active':     { label: 'Max active downloads', type: 'int' },
  'torrent.poll_secs':      { label: 'Poll interval (seconds)', type: 'int' },
  'torrent.file_strategy': {
    label: 'File strategy',
    desc: 'hardlink = no extra disk space (same filesystem); copy = always duplicate',
    type: 'select',
    options: ['hardlink', 'copy'],
  },
  'torrent.seed_ratio': {
    label: 'Seed ratio cap',
    desc: 'Stop seeding after this upload/download ratio',
    type: 'float',
  },
  'torrent.keep_completed': {
    label: 'Keep completed torrents',
    desc: 'Leave finished torrents in qBittorrent (recommended for seeding)',
  },
  'torrent.opds_url': {
    label: 'OPDS catalog URL',
    desc: 'Kiwix catalog polled for new ZIM versions. Test fetches it and '
      + 'reports the entry count.',
    probe: { path: '/settings/opds/test', keys: ['torrent.opds_url'],
      label: 'Test feed' },
  },
  'torrent.allow_private_networks': {
    label: 'Allow LAN qBittorrent',
    desc: 'Permit the qB endpoint on private/LAN addresses (SSRF opt-in)',
  },
  'torrent.auto_update': {
    label: 'Auto-update ZIMs',
    desc: 'Queue newer catalog versions as downloads automatically. ' +
      'Trust model: downloaded ZIMs are structurally verified only — the ' +
      'OPDS source is trusted, so use a catalog you control',
  },

  'embedding.enabled': {
    label: 'Enable embeddings',
    desc: 'Semantic (vector) search. Needs: a reachable endpoint below, a '
      + 'model whose output matches Vector dimension, and embedding turned '
      + 'on per ZIM (Library cards). Search still works via keywords without '
      + 'it.',
  },
  'embedding.endpoint': {
    label: 'Embeddings endpoint',
    desc: 'OpenAI-compatible base URL (no /embeddings suffix): Ollama → '
      + 'http://localhost:11434/v1 · OpenAI → https://api.openai.com/v1. '
      + 'Test runs one probe embed and compares dimensions.',
    probe: { path: '/settings/embedding/test', keys: ['embedding.endpoint',
      'embedding.api_key', 'embedding.model'], label: 'Test' },
  },
  'embedding.api_key': {
    label: 'API key',
    desc: 'Optional — leave empty for local servers (Ollama needs none). '
      + 'OpenAI: a secret key starting with sk-. Stored server-side, never '
      + 'shown back.',
    type: 'password',
  },
  'embedding.model': {
    label: 'Model',
    desc: 'Must be an embedding model (returns vectors), not a chat model. '
      + 'Load models lists what the endpoint serves.',
    models: true,
  },
  'embedding.dimension': {
    label: 'Vector dimension',
    desc: 'Width the model outputs (nomic-embed-text: 768, bge-m3: 1024, '
      + 'matryoshka-truncated: your cut). Test reports the model’s actual '
      + 'width. Changing it re-embeds everything.',
    type: 'int',
  },
  'embedding.batch_size':       { label: 'Batch size', type: 'int' },
  'embedding.hnsw_threshold': {
    label: 'HNSW below (rows)',
    desc: 'Use HNSW index when row count is below this (IVFFlat above)',
    type: 'int',
  },
  'embedding.max_concurrency': {
    label: 'Max concurrent embeds',
    desc: 'Parallel embedding HTTP calls per batch',
    type: 'int',
  },
  'embedding.timeout_secs': {
    label: 'Embed timeout (secs)',
    desc: 'Per-request timeout for the embedding HTTP call',
    type: 'int',
  },

  'access.mode': {
    label: 'Access mode',
    desc: 'open = no auth · password = shared token required for mutating API '
      + 'calls (POST/PUT/DELETE) via Bearer header or ?access_token=',
    type: 'select',
    options: ['open', 'password'],
  },
  'access.admin_password': {
    label: 'Admin password',
    desc: 'Required when mode = password',
    type: 'password',
  },
  'access.read_only_token': {
    label: 'Read-only API token',
    desc: 'Optional: grants read-only API access (search/suggest/content) only',
    type: 'password',
  },
  'access.rate_limit_rps': {
    label: 'Rate limit (req/s)',
    desc: 'Sustained requests per second allowed (token bucket refill rate)',
    type: 'int',
  },
  'access.rate_limit_burst': {
    label: 'Rate limit (burst)',
    desc: 'Max burst of requests before throttling to the rate above',
    type: 'int',
  },
  'access.require_auth_for_reads': {
    label: 'Require auth for reads',
    desc: 'Gate GET/HEAD/OPTIONS (incl. /w/ raw content) behind the token',
  },
};
const CAT_ORDER = ['general', 'search', 'downloads', 'torrent', 'embedding', 'access'];
const CAT_NAMES = {
  general: 'General',
  search: 'Search',
  downloads: 'Downloads',
  torrent: 'Torrent (qBittorrent)',
  embedding: 'Embedding',
  access: 'Access',
};

let settings = {};   // raw server response: {cat: {key: {value, locked?, locked_by?}}}
let originals = {};  // full key -> original value (for change detection + typing)

// Rebuild the change-detection index from the current `settings` map.
function indexOriginals() {
  originals = {};
  for (const [cat, fields] of Object.entries(settings))
    for (const [key, info] of Object.entries(fields))
      originals[`${cat}.${key}`] = info.value;
}

async function load() {
  settings = await apiJson('/settings');
  indexOriginals();
  render();
}

function inputFor(fullKey, info) {
  const val = info.value;
  const locked = !!info.locked;
  const redacted = !!info.redacted;
  const meta = FIELDS[fullKey] || {};
  const type = meta.type
    || (typeof val === 'number' ? (Number.isInteger(val) ? 'int' : 'float') : 'text');

  // Topology the server hides from this (unauthenticated) view: show a
  // disabled placeholder instead of the literal "[redacted]" — the value is
  // stored server-side and the Test buttons work against it, so it neither
  // needs to be visible to be used nor may be overwritten from here.
  if (redacted) {
    return html`<input type="text" data-key="${fullKey}" disabled${
      raw(' placeholder="hidden — stored on the server"'
        + ' title="The server hides endpoints from unauthenticated views. '
        + 'Unlock with the admin password to reveal, or Test the connection '
        + 'against the stored value.">')
      }<button class="show-pass" data-unlock="1">Unlock</button>`;
  }

  if (typeof val === 'boolean') {
    const checked = val ? 'checked' : '';
    const disabled = locked ? 'disabled' : '';
    return html`<label class="toggle"><input type="checkbox" data-key="${fullKey}" ${checked} ${
      disabled}><span class="slider"></span></label>`;
  }
  if (type === 'select') {
    // opts is an array of html fragments — the ${opts} flatten joins with
    // '' exactly like the old .join('') did.
    const opts = (meta.options || [String(val)])
      .map(o => html`<option ${o === String(val) ? 'selected' : ''}>${o}</option>`);
    return html`<select data-key="${fullKey}" ${locked ? 'disabled' : ''}>${opts}</select>`;
  }
  if (type === 'password') {
    // A locked secret is set elsewhere (env); never echo its value into the DOM.
    const shown = locked ? '' : val;
    // raw(): these placeholders carry markup quotes — the default escaper
    // would turn " into &quot; (byte change, not an XSS fix).
    const ph = locked ? raw(' placeholder="locked (set via env)"')
      : raw(' placeholder="•••••• (unchanged — type to replace)"');
    const disabled = locked ? 'disabled' : '';
    // The server answers secret keys with the `***` marker, never the real
    // value: render an empty field meaning "keep the stored secret" (an
    // empty password is treated as unchanged by currentValue()).
    const v = shown === '***' ? '' : shown;
    return html`<input type="password" data-key="${fullKey}" value="${v}"${ph} ${
      disabled} autocomplete="new-password">
            <button class="show-pass" ${disabled}>show</button>`;
  }
  if (meta.models) {
    // Free-text model name + a datalist populated by the Load models probe.
    return html`<input type="text" data-key="${fullKey}" list="dl-${fullKey}" value="${val}" ${
      locked ? 'disabled' : ''}><datalist id="dl-${fullKey}"></datalist>`;
  }
  const itype = type === 'int' || type === 'float' ? 'number' : 'text';
  // raw(): the attribute fragment carries markup quotes (see ph above).
  const step = type === 'float' ? raw('step="any"') : '';
  return html`<input type="${itype}" ${step} data-key="${fullKey}" value="${val}" ${
    locked ? 'disabled' : ''}>`;
}

function render() {
  const cats = [
    ...CAT_ORDER.filter(c => settings[c]),
    ...Object.keys(settings).filter(c => !CAT_ORDER.includes(c)),
  ];
  document.getElementById('sections').innerHTML = cats.map(cat => {
    const fields = Object.entries(settings[cat]).map(([key, info]) => {
      const fullKey = `${cat}.${key}`;
      const meta = FIELDS[fullKey] || {};
      const tags = [];
      const lockedBy = info.locked_by || 'env';
      if (info.locked) {
        tags.push(html`<span class="tag lock" title="Set via ${
          info.locked_by || 'environment variable'}">🔒 ${lockedBy}</span>`);
      }
      // Connection probes ride the field they test (the group's primary
      // field carries `meta.probe`; see FIELDS).
      const probeBtn = meta.probe
        ? html`<button class="show-pass" data-probe="${meta.probe.path}" data-keys="${
          meta.probe.keys.join(' ')}">${meta.probe.label}</button>`
        : '';
      const modelsBtn = meta.models
        ? html`<button class="show-pass" data-models="1">Load models</button>`
        : '';
      const controls = html`${tags}${inputFor(fullKey, info)}${probeBtn}${modelsBtn}`;
      return html`<div class="field" data-field="${fullKey}">
        <div>
          <div class="flabel">${meta.label || key}</div>
          ${meta.desc ? html`<div class="desc">${meta.desc}</div>` : ''}
        </div>
        <div class="fcontrol">${controls}</div>
      </div>`;
    });
    return html`<div class="section"><h2>${CAT_NAMES[cat] || cat}</h2>${fields}</div>`;
  }).join('');
  bindChanges();
  updateSaveBtn();
  // NOTE: rendering must not fire a connection probe. It used to call
  // maybeAutoLoadModels() here — one POST /settings/embedding/models per
  // page view — which broke two things at once: merely OPENING Settings
  // issued an outbound request to a third-party endpoint (held open for up
  // to the server's 20 s PROBE_TIMEOUT when that endpoint is dead), and a
  // page with such a request in flight can never go network-idle — which is
  // what blew the 30 s budget of
  // `page.reload({waitUntil: 'networkidle'})` in
  // tests/web/password-auth-flow.spec.mjs. Loading models is an explicit
  // act: the "Load models" button beside the field.
}

// ── Connection probes (Test / Load models buttons) ───────────────────
// Full setting key → probe-body field name (see `EmbedProbeBody` et al. in
// src/serve/handlers/connections.rs). Fields that are blank, locked, or
// server-hidden are omitted from the body → the server falls back to the
// *stored* value, so a hidden endpoint is still testable.
const PROBE_BODY_FIELD = {
  'embedding.endpoint': 'endpoint',
  'embedding.api_key': 'api_key',
  'embedding.model': 'model',
  'torrent.url': 'url',
  'torrent.username': 'username',
  'torrent.password': 'password',
  'torrent.opds_url': 'url',
};

// { fullKey: currentValueOrNull } for fields that should override the
// stored settings in a probe body (skips disabled/blank fields).
function probeBody(keys) {
  const out = {};
  for (const k of keys) {
    const field = document.querySelector(`.field[data-field="${k}"] [data-key]`);
    if (!field || field.disabled) continue;
    const v = String(field.value ?? '').trim();
    if (!v) continue;
    const name = PROBE_BODY_FIELD[k];
    if (name) out[name] = v;
  }
  return out;
}

async function runProbe(btn) {
  const keys = (btn.dataset.keys || '').split(' ').filter(Boolean);
  btn.disabled = true;
  try {
    const r = await apiJson(btn.dataset.probe, {
      method: 'POST', body: JSON.stringify(probeBody(keys)),
    });
    if (!r.ok) throw new Error(r.error || 'connection failed');
    if (r.dimension != null && r.expected_dimension != null) {
      const match = r.dimension === r.expected_dimension;
      toast(match
        ? `Embedding OK — ${r.dimension}-dim vectors in ${r.latency_ms} ms`
        : `Endpoint answers but the model returns ${r.dimension} dims while `
          + `Vector dimension is ${r.expected_dimension} — set them equal`,
        match);
    } else if (r.version != null) {
      toast(`qBittorrent ${r.version} — login OK (${r.latency_ms} ms)`);
    } else if (r.entries != null) {
      toast(`Feed OK — ${fmtNum(r.entries)} entries (${r.latency_ms} ms)`);
    } else {
      toast('Connection OK');
    }
  } catch (e) {
    toast('Test failed: ' + e.message, false);
  }
  btn.disabled = false;
}

// Explicit only (see the note at the end of render()): the operator clicks
// "Load models", so every outcome is announced — no silent variant any more.
async function loadModels(btn) {
  btn.disabled = true;
  try {
    const r = await apiJson('/settings/embedding/models', {
      method: 'POST',
      body: JSON.stringify(probeBody(['embedding.endpoint', 'embedding.api_key'])),
    });
    if (!r.ok) throw new Error(r.error || 'probe failed');
    const models = r.models || [];
    const dl = document.getElementById('dl-embedding.model');
    if (dl) {
      dl.innerHTML = html`${models.map(m => html`<option value="${m}"></option>`)}`;
    }
    toast(models.length
      ? `Endpoint serves ${models.length} model${models.length > 1 ? 's' : ''}: `
        + `${models.slice(0, 3).join(', ')}${models.length > 3 ? ' …' : ''}`
        + ' — pick one (or type it)'
      : 'Endpoint answered but listed no models', models.length > 0);
  } catch (e) {
    toast('Load models failed: ' + e.message, false);
  }
  btn.disabled = false;
}

// (There deliberately is NO automatic model fetch on page load — see the
// note at the end of render(): a page view must not issue a probe.)

// Reveal hidden topology: store an admin token and reload (the server
// reveals endpoint URLs only to authenticated reads; in open mode nothing
// can reveal them — the Test buttons work against stored values anyway).
function unlockTopology() {
  const t = prompt('Enter the admin password to reveal endpoint URLs:');
  if (!t) return;
  sessionStorage.setItem('zimservice_token', t);
  load()
    .then(() => {
      // GET /settings answers 200 either way — the honest verdict is
      // whether the redaction actually lifted.
      const stillHidden = Object.values(settings).some(
        (cat) => Object.values(cat).some((info) => info.redacted),
      );
      toast(stillHidden
        ? 'Endpoints still hidden — open mode always hides them, or the '
          + 'password was wrong (Test still works against stored values)'
        : 'Endpoints unlocked');
    })
    .catch(e => toast('Reload failed: ' + e.message, false));
}

function togglePass(btn) {
  const inp = btn.previousElementSibling;
  const show = inp.type === 'password';
  inp.type = show ? 'text' : 'password';
  btn.textContent = show ? 'hide' : 'show';
}

function currentValue(el) {
  if (el.type === 'checkbox') return el.checked;
  if (el.tagName === 'SELECT') return el.value;
  const orig = originals[el.dataset.key];
  // Empty password field = "keep the stored secret" (the server never
  // echoes secrets back, so the field renders empty by design).
  if (el.type === 'password' && el.value === '' && typeof orig === 'string') {
    return orig;
  }
  if (typeof orig === 'number' || el.type === 'number') {
    const n = Number(el.value);
    return el.value.trim() === '' ? null : n;
  }
  return el.value;
}

function bindChanges() {
  document.querySelectorAll('[data-key]').forEach(el => {
    if (el.disabled) return;
    const evt = (el.tagName === 'SELECT' || el.type === 'checkbox') ? 'change' : 'input';
    el.addEventListener(evt, () => {
      el.closest('.field').classList.add('changed');
      updateSaveBtn();
    });
  });
}

function changedEntries() {
  const out = {};
  document.querySelectorAll('.field[data-field]').forEach(f => {
    const key = f.dataset.field;
    const el = f.querySelector('[data-key]');
    if (!el || el.disabled) return;
    const v = currentValue(el);
    if (v === originals[key]) return;
    out[key] = v;
  });
  return out;
}

function updateSaveBtn() {
  const changed = changedEntries();
  const n = Object.keys(changed).length;
  // Field-level markers mirror the save bar: which fields are still
  // pending, and they clear when a value is typed back to the original
  // (the old code only ever ADDed .changed, so reverted fields stayed
  // flagged until the next reload).
  document.querySelectorAll('.field[data-field]').forEach(f => {
    const isChg = Object.prototype.hasOwnProperty.call(changed, f.dataset.field);
    f.classList.toggle('changed', isChg);
    const chip = f.querySelector('.tag.chg');
    if (isChg && !chip) {
      f.querySelector('.fcontrol')
        ?.insertAdjacentHTML('afterbegin', '<span class="tag chg">changed</span>');
    } else if (!isChg && chip) {
      chip.remove();
    }
  });
  const btn = document.getElementById('save');
  btn.disabled = n === 0 || btn.dataset.saving === '1';
  btn.textContent = n ? `Save ${n} change${n > 1 ? 's' : ''}` : 'Save';
}

async function saveAll() {
  const updates = changedEntries();
  if (!Object.keys(updates).length) return;
  const btn = document.getElementById('save');
  const msg = document.getElementById('msg');
  // Drop the previous verdict before starting. Leaving the old "Saved 1
  // setting." (or an old error) on screen while this save is in flight makes
  // the bar lie about a save that has not happened yet — and it let a
  // follow-up assertion match the PREVIOUS save's message, so the browser
  // test believed the third save had finished while the page was still dirty
  // (its beforeunload guard then cancelled the reload).
  msg.className = 'msg';
  msg.textContent = '';
  btn.dataset.saving = '1';
  btn.disabled = true;
  try {
    const body = await apiJson('/settings', {
      method: 'PUT',
      body: JSON.stringify(updates),
    });
    if (body.errors && body.errors.length) {
      msg.className = 'msg error';
      msg.textContent = body.errors.join('\n');
      // Reconcile immediately. The old code left the client believing it
      // had set everything: the next Save re-sent keys the server had
      // ALREADY accepted. Adopt the server's post-write map, then restore
      // the rejected keys' typed values on top so they stay editable —
      // only they remain flagged as pending.
      const errKeys = body.errors.map(s => String(s).split(':')[0].trim());
      const keep = {};
      for (const k of errKeys) {
        const el = document.querySelector(`.field[data-field="${k}"] [data-key]`);
        if (el && !el.disabled) keep[k] = el.value;
      }
      if (body.settings) {
        settings = body.settings;
        indexOriginals();
      }
      render();
      for (const [k, v] of Object.entries(keep)) {
        const el = document.querySelector(`.field[data-field="${k}"] [data-key]`);
        if (el) el.value = v; // differs from the new original → stays 'changed'
      }
      updateSaveBtn();
    } else {
      // Refresh the baseline BEFORE announcing success. Announcing first
      // published a window in which the page said "Saved 1 setting." while
      // it was still mid-refresh: `data-saving` kept the Save button
      // disabled through it, and its re-render overwrote anything typed in
      // it (a follow-up edit vanished). Consumers — including the browser
      // tests — may now read the message as "the page has settled".
      await load();
      msg.className = 'msg success';
      msg.textContent = `Saved ${body.updated} setting${body.updated === 1 ? '' : 's'}.`;
    }
  } catch (e) {
    msg.className = 'msg error';
    msg.textContent = 'Error: ' + e.message;
  } finally {
    delete btn.dataset.saving;
    updateSaveBtn();
    setTimeout(() => { msg.textContent = ''; msg.className = 'msg'; }, SAVE_MESSAGE_CLEAR_MS);
  }
}

// Unsaved edits deserve a browser confirm: navigating away used to lose
// them silently (the save bar sits below the fold on a long page).
window.addEventListener('beforeunload', (e) => {
  if (Object.keys(changedEntries()).length) {
    e.preventDefault();
    e.returnValue = '';
  }
});

// No inline handlers: the save button is static, the show/hide, probe,
// model-list and unlock buttons are re-rendered by render(), so delegate.
document.getElementById('save').addEventListener('click', saveAll);
document.getElementById('sections').addEventListener('click', (e) => {
  const unlock = e.target.closest('[data-unlock]');
  if (unlock) { unlockTopology(); return; }
  const probe = e.target.closest('[data-probe]');
  if (probe) { runProbe(probe); return; }
  const models = e.target.closest('[data-models]');
  if (models) { loadModels(models); return; }
  const btn = e.target.closest('.show-pass');
  if (btn) togglePass(btn);
});

load().catch(e => {
  const msg = html`<div class="sub">Failed to load settings: ${e.message}</div>`;
  document.getElementById('sections').innerHTML = msg;
});
