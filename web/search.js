'use strict';

// ── Magic constants (sizes / timing) ────────────────────────────────────
// Shortest query (chars) before the autocomplete starts suggesting.
const SUGGEST_MIN_QUERY_LENGTH = 2;
// How many suggestions to request from the server.
const SUGGEST_LIMIT = 8;
// Debounce before a search-as-you-type suggestion fetch fires (ms).
const SUGGEST_DEBOUNCE_MS = 200;
// Results fetched per page; "Load more" requests the next offset. The
// server's default_limit is the same size, but pinning it here keeps the
// paging arithmetic exact if the server default ever changes.
const SEARCH_PAGE_SIZE = 25;

// Shared helpers from web/common.js (classic-script globals). The `var`
// alias is load-bearing: a `const`/`let` alias of the same name collides
// with common.js's function declaration in the shared global scope.
var { html, raw } = window;

let zims = [];
const params = new URLSearchParams(location.search);
const initialQ = params.get('q') || '';
const initialZim = params.get('zim') || '';
const initialLang = params.get('lang') || '';
const mode = params.get('mode');
const initialMode = ['hybrid','fts','trgm','vector'].includes(mode) ? mode : 'hybrid';
const qInput = document.getElementById('q');
qInput.value = initialQ;
document.getElementById('mode').value = initialMode;

async function loadZims() {
  try {
    const data = await apiJson('/list');
    zims = data.zims || [];
    const zimSel = document.getElementById('zim');
    const langSel = document.getElementById('lang');
    const langs = new Set();
    zims.forEach(z => {
      const opt = document.createElement('option');
      opt.value = z.name;
      opt.textContent = z.display_title;
      if (z.name === initialZim) opt.selected = true;
      zimSel.appendChild(opt);
      if (z.language) langs.add(z.language);
    });
    [...langs].sort().forEach(l => {
      const opt = document.createElement('option');
      opt.value = l;
      opt.textContent = l;
      if (l === initialLang) opt.selected = true;
      langSel.appendChild(opt);
    });
    if (initialQ) doSearch();
  } catch (e) {
    // showState assigns textContent: pass the raw message (esc'ing here was
    // a double-escape — "Could not load ZIM list: &amp;#39;…&amp;#39;").
    showState('error', 'Could not load ZIM list: ' + e.message);
  }
}

function showState(which, msg) {
  ['loading', 'error', 'empty'].forEach(id => {
    document.getElementById(id).style.display = 'none';
  });
  if (which && which !== 'results') {
    const el = document.getElementById(which);
    if (msg != null) el.textContent = msg;
    el.style.display = 'block';
  }
}

let searchSeq = 0;
let offset = 0;          // results already on screen (paging cursor)
let lastCount = 0;       // size of the most recent page
let searchedOnce = false; // a query ran since load (filters re-run it)

function currentUrl(atOffset) {
  const q = qInput.value.trim();
  const zim = document.getElementById('zim').value;
  const lang = document.getElementById('lang').value;
  const mode = document.getElementById('mode').value;
  return `/search?q=${encodeURIComponent(q)}&highlight=true`
    + (zim ? '&zim=' + encodeURIComponent(zim) : '')
    + (lang ? '&language=' + encodeURIComponent(lang) : '')
    + `&mode=${encodeURIComponent(mode)}`
    + `&limit=${SEARCH_PAGE_SIZE}&offset=${atOffset}`;
}

// doSearch(reset=true) replaces the list from offset 0; loadMore() extends
// it. Filter selects re-run the current query (they used to be inert until
// the next manual Search click).
async function doSearch(reset = true) {
  const q = qInput.value.trim();
  if (!q) {
    document.getElementById('stats').textContent = 'Type something to search.';
    return;
  }
  closeSuggestions();
  if (reset) offset = 0;
  const url = currentUrl(offset);
  const seq = ++searchSeq;
  showState(reset ? 'loading' : null);
  const t0 = performance.now();
  try {
    const data = await apiJson(url);
    if (seq !== searchSeq) return; // stale response
    const ms = (performance.now() - t0).toFixed(0);
    const results = data.results || [];
    lastCount = results.length;
    searchedOnce = true;
    // The API's `total` is the count in this page (see GET /search docs), so
    // an "(of X total)" suffix would always repeat the shown count — dropped.
    document.getElementById('stats').textContent = reset
      ? `${results.length} results in ${ms}ms`
      : `${offset + results.length} results shown`;
    renderResults(results, !reset);
    history.replaceState(null, '', currentUrl(offset));
  } catch (e) {
    if (seq !== searchSeq) return;
    // showState assigns textContent — pass the raw message (esc'd was a
    // double-escape bug: users saw &amp;#39; in the error line).
    showState('error', 'Search failed: ' + e.message);
    document.getElementById('stats').textContent = '';
  }
}

function renderResults(results, append = false) {
  // `markup` (not `html`): the top-level `var { html, raw } = window` alias
  // would otherwise be shadowed right where it is needed.
  const markup = results.map(res => {
    // encodeURIComponent output is attribute-safe (%, alphanumerics only —
    // never & < > "); raw() keeps the URL byte-exact.
    const href =
      raw(`/w/${encodeURIComponent(res.zim_name)}/${encodeURIComponent(res.path)}`);
    const score = Number(res.score).toFixed(3);
    return html`
    <div class="result">
      <h3><a href="${href}">${res.title}</a></h3>
      <div class="snippet">${raw(snippetHtml(res.snippet || res.content_preview || ''))}</div>
      <div class="meta">${res.zim_name} · ${res.language} · score ${score}</div>
    </div>
  `;
  }).join('');
  const box = document.getElementById('results');
  if (append) box.insertAdjacentHTML('beforeend', markup);
  else box.innerHTML = markup;
  if (!append) showState(results.length ? 'results' : 'empty');
  // A full page means "there may be more" (the API pages, it does not
  // report a grand total); a short page ends the list.
  document.getElementById('moreWrap').hidden = lastCount < SEARCH_PAGE_SIZE;
}

// ── Autocomplete (no inline handlers; safe with arbitrary titles) ──────────
let suggestTimer = null;
let suggestItems = [];
let suggestSel = -1;

function closeSuggestions() {
  document.getElementById('suggestions').style.display = 'none';
  suggestItems = [];
  suggestSel = -1;
}

qInput.addEventListener('input', function() {
  clearTimeout(suggestTimer);
  const q = this.value.trim();
  if (q.length < SUGGEST_MIN_QUERY_LENGTH) { closeSuggestions(); return; }
  suggestTimer = setTimeout(async () => {
    try {
      // Scope suggestions to the selected ZIM (the endpoint takes ?zim=);
      // an All-ZIMs suggestion on a ZIM-filtered page was a dead end.
      const sugZim = document.getElementById('zim').value;
      const data = await apiJson(`/suggest?q=${encodeURIComponent(q)}`
        + `&limit=${SUGGEST_LIMIT}`
        + (sugZim ? '&zim=' + encodeURIComponent(sugZim) : ''));
      if (qInput.value.trim() !== q) return; // user kept typing
      renderSuggestions(data.suggestions || []);
    } catch { /* non-fatal */ }
  }, SUGGEST_DEBOUNCE_MS);
});

function renderSuggestions(items) {
  const list = document.getElementById('suggestions');
  list.innerHTML = '';
  suggestItems = items;
  suggestSel = -1;
  if (!items.length) { list.style.display = 'none'; return; }
  items.forEach((s, i) => {
    const div = document.createElement('div');
    div.textContent = s;
    div.addEventListener('mousedown', (e) => { e.preventDefault(); pickSuggestion(s); });
    div.addEventListener('mouseenter', () => setSuggestSel(i));
    list.appendChild(div);
  });
  list.style.display = 'block';
}

function setSuggestSel(i) {
  const list = document.getElementById('suggestions');
  suggestSel = i;
  [...list.children].forEach((el, j) => el.classList.toggle('sel', j === i));
  if (suggestSel >= 0) qInput.value = suggestItems[suggestSel];
}

function pickSuggestion(title) {
  qInput.value = title;
  closeSuggestions();
  doSearch();
}

qInput.addEventListener('keydown', function(e) {
  const open = document.getElementById('suggestions').style.display === 'block';
  if (e.key === 'Enter') {
    if (open && suggestSel >= 0) pickSuggestion(suggestItems[suggestSel]);
    else doSearch();
  } else if (open && e.key === 'ArrowDown') {
    e.preventDefault();
    setSuggestSel((suggestSel + 1) % suggestItems.length);
  } else if (open && e.key === 'ArrowUp') {
    e.preventDefault();
    setSuggestSel(suggestSel <= 0 ? suggestItems.length - 1 : suggestSel - 1);
  } else if (e.key === 'Escape' && open) {
    closeSuggestions();
  }
});
document.addEventListener('click', (e) => {
  if (!e.target.closest('.search-box')) closeSuggestions();
});
document.getElementById('go').addEventListener('click', () => doSearch());

// Filter/engine changes re-run the current query immediately (P11).
['zim', 'lang', 'mode'].forEach(id =>
  document.getElementById(id).addEventListener('change', () => {
    if (searchedOnce) doSearch();
  }));

// Paging: a full page keeps "Load more" up (the API reports no grand total).
document.getElementById('moreBtn').addEventListener('click', () => {
  offset += lastCount;
  doSearch(false);
});

// Random article, scoped to the selected ZIM when one is picked.
document.getElementById('random').addEventListener('click', async () => {
  const zim = document.getElementById('zim').value;
  try {
    const a = await apiJson('/random' + (zim ? '?zim=' + encodeURIComponent(zim) : ''));
    location.href = `/w/${encodeURIComponent(a.zim)}/${encodeURIComponent(a.path)}`;
  } catch (e) {
    toast('No random article: ' + e.message, false);
  }
});

// First paint with a ?q= in the URL happens in loadZims (after the ZIM
// select is populated, so a ?zim= filter applies to the first search).
if (!initialQ) {
  document.getElementById('stats').textContent = 'Type something to search.';
}

loadZims();
