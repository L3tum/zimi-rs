/* exported apiFetch, apiJson, esc, fillSelect, fmtBytes, fmtDate, fmtEta,
   fmtNum, fmtRelTime, html, raw, snippetHtml, startPoll, toast, zimControls,
   deriveCategory, deriveLanguage, effectiveCategory, stubTitle,
   TEXT_FILTER_DEBOUNCE_MS */
'use strict';

// ── Magic constants (sizes / timing) ───────────────────────────────────────
// How long an ok toast stays on screen before auto-dismissing (ms).
const TOAST_AUTO_DISMISS_MS = 3000;
// Error toasts often carry the server's only copy of a failure message —
// hold them long enough to read (and they dismiss on click too).
const TOAST_ERROR_DISMISS_MS = 10000;
// Base unit for human-readable byte formatting (1 KB = 1024 B, and so on).
const BYTES_PER_UNIT = 1024;
// Debounce before a text filter re-renders its page (ms). Used by the
// library page's ZIM text filter, the catalog page's `q` filter and the
// activity page's `q` filter — one cadence for every text filter in the UI.
const TEXT_FILTER_DEBOUNCE_MS = 150;

// ── HTML escape ──────────────────────────────────────────────────────────
function esc(s) {
  const map = {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'};
  return String(s ?? '').replace(/[&<>"']/g, c => map[c]);
}

// ── Default-escaping HTML templates ────────────────────────────────
// `html` is a tagged template that escapes every interpolation through
// `esc()` by default: a forgotten opt-out renders inert text, where a
// forgotten `esc()` used to inject markup (the CSP is a backstop, not the
// design). Interpolating a nested html`` result does NOT double-escape —
// those are marked safe and pass through verbatim. Everything else must
// be an explicit `raw()` at the call site to pass unescaped, so a full
// audit of the opt-outs is one grep for `raw(`.
//
// Value rules match the pre-migration sinks exactly: esc()'d interpolations
// behave as before, arrays flatten item-by-item (a drop-in for
// `rows.map(…).join('')`), null/undefined render as '' and numbers as
// String(). The result is a String subclass, so assigning it to innerHTML
// (or joining it) behaves like the plain string it is.
//
// Page scripts pull these off `window` (`var { html, raw } = window;`):
// they are classic-script globals, but a top-level `const`/`let` alias with
// the same name would collide with the function declaration (SyntaxError),
// which is why pages use a `var` alias.
class SafeMarkup extends String {}

// Explicit opt-out: interpolate `s` verbatim. Never call this on
// server-controlled data — it is the one door back to raw innerHTML.
function raw(s) {
  return new SafeMarkup(String(s ?? ''));
}

function html(strings, ...values) {
  if (!strings || !strings.raw) {
    throw new TypeError('html is a tagged template helper: html`…`');
  }
  const piece = (v) => {
    if (Array.isArray(v)) return v.map(piece).join('');
    if (v instanceof SafeMarkup) return String(v);
    return esc(v);
  };
  let out = strings[0];
  for (let i = 0; i < values.length; i++) out += piece(values[i]) + strings[i + 1];
  return new SafeMarkup(out);
}

// ── Auth token (password mode) ─────────────────────────────────────────────
// sessionStorage (not localStorage): the token is cleared when the browser
// tab closes, which is the correct lifetime for a shared-service admin token.
// localStorage would persist across sessions and risk the token lingering on a
// shared machine. sessionStorage also isolates per-tab, so two users on the
// same machine don't interfere.
function _getToken() { return sessionStorage.getItem('zimservice_token') || ''; }
function _setToken(t) {
  if (t) sessionStorage.setItem('zimservice_token', t);
  else sessionStorage.removeItem('zimservice_token');
}
function _promptToken() {
  const t = prompt('Enter admin password:');
  if (t) _setToken(t);
  return !!t;
}
async function apiFetch(url, opts) {
  // Build a fresh request object so the caller's opts is never mutated:
  // headers are added here, and the retry flag is internal to this call.
  const merged = { ...opts };
  const headers = { ...(opts?.headers || {}) };
  const token = _getToken();
  if (token) headers['Authorization'] = 'Bearer ' + token;
  // Default the Content-Type for requests carrying a body: every caller sends
  // a JSON body (JSON.stringify at each site), so centralizing the header here
  // keeps the per-page calls free of the repeated literal.
  if (merged.body && !headers['Content-Type']) {
    headers['Content-Type'] = 'application/json';
  }
  merged.headers = headers;
  let r = await fetch(url, merged);
  if (r.status === 401 && !merged._retried) {
    if (_promptToken()) {
      merged._retried = true;
      merged.headers['Authorization'] = 'Bearer ' + _getToken();
      r = await fetch(url, merged);
    }
  }
  return r;
}

function fmtBytes(n) {
  if (n == null || isNaN(n)) return '–';
  const u = ['B','KB','MB','GB','TB']; let i = 0;
  while (n >= BYTES_PER_UNIT && i < u.length - 1) { n /= BYTES_PER_UNIT; i++; }
  return n.toFixed(n >= 100 || i === 0 ? 0 : 1) + ' ' + u[i];
}
function fmtNum(n) { return n == null ? '–' : n.toLocaleString(); }

// RFC 3339 (server timestamps) → a short local date; the raw string when it
// does not parse (never render "Invalid Date" in place of data).
function fmtDate(s) {
  if (!s) return '';
  const d = new Date(s);
  return isNaN(d) ? String(s)
    : new Intl.DateTimeFormat(undefined, { dateStyle: 'medium' }).format(d);
}
function fmtEta(s) {
  if (s == null || !isFinite(s) || s < 0) return '';
  s = Math.round(s);
  if (s < 60) return s + 's';
  if (s < 3600) return Math.floor(s/60) + 'm ' + (s%60) + 's';
  return Math.floor(s/3600) + 'h ' + Math.floor(s%3600/60) + 'm';
}

// ── Relative time (one engine, two output styles) ─────────────────────
// Shared by the activity log page (style 'long') and the library's
// Recent-activity strip (style 'compact'). The engine — parse, future
// clamp, thresholds (<45 s now / minutes < 1 h / hours < 24 h / days,
// all rounded) — is one implementation now; only the renderings below
// differ, and they differ deliberately:
//   long    — full words ('10 min ago'); >= 7 days renders an absolute
//             date instead of '312 d ago' (a full-page log has room and
//             old rows deserve a date); an unparseable ts falls back to
//             fmtDate's passthrough of the raw string.
//   compact — tight labels ('10m ago'), no 7-day cap (the strip cell is
//             narrow and its rows are the newest events anyway); an
//             unparseable ts renders '' (the strip is chrome, not data).
// Output is PLAIN text: escaping is the caller's html`` sink or
// textContent's job (the activity page's old formatter returned esc()'d
// text, which its 30 s repaint loop then double-escaped as DOM text).
const _REL_STYLES = {
  long: { now: 'just now', units: [' min ago', ' h ago', ' d ago'],
    capDays: 7, absolute: fmtDate },
  compact: { now: 'now', units: ['m ago', 'h ago', 'd ago'],
    capDays: Infinity, absolute: () => '' },
};
function fmtRelTime(iso, style) {
  const st = _REL_STYLES[style];
  if (!st) throw new TypeError('fmtRelTime: unknown style ' + style);
  const t = Date.parse(iso);
  if (Number.isNaN(t)) return st.absolute(iso);
  const secs = Math.max(0, (Date.now() - t) / 1000);
  if (secs < 45) return st.now;
  if (secs < 3600) return Math.round(secs / 60) + st.units[0];
  if (secs < 86400) return Math.round(secs / 3600) + st.units[1];
  if (st.capDays !== Infinity && secs >= st.capDays * 86400) {
    return st.absolute(iso);
  }
  return Math.round(secs / 86400) + st.units[2];
}

// ── Toast notifications ──────────────────────────────────────────────────
// Errors hold the screen ~10 s (they often carry the server's only copy of
// the message) and dismiss on click; ok toasts use the short cadence.
// The #toast element carries role="status" / aria-live="polite" in each
// page's markup so the announcement reaches assistive tech.
let _toastTimer;
function toast(msg, ok = true) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.className = 'toast show ' + (ok ? 'ok' : 'err');
  clearTimeout(_toastTimer);
  _toastTimer = setTimeout(
    () => t.className = 'toast',
    ok ? TOAST_AUTO_DISMISS_MS : TOAST_ERROR_DISMISS_MS,
  );
}
// Click-to-dismiss for the lingering error toast (ok toasts vanish sooner).
toast.dismiss = () => {
  const t = document.getElementById('toast');
  if (t) { clearTimeout(_toastTimer); t.className = 'toast'; }
};

// ── Poll with failure backoff ──────────────────────────────────────────
// Runs `tick` every `intervalMs` while it succeeds; on a rejected tick the
// interval doubles (capped at `maxIntervalMs`) instead of hammering a
// failing endpoint, and resets on the next success. Returns stop().
function startPoll({ intervalMs, maxIntervalMs = 60000, tick, onDone }) {
  let current = intervalMs;
  let timer = null;
  const schedule = () => {
    timer = setTimeout(async () => {
      let keepGoing = true;
      try {
        keepGoing = (await tick()) !== false;
        current = intervalMs; // success: back to the base cadence
      } catch {
        current = Math.min(current * 2, maxIntervalMs);
      }
      if (!keepGoing) {
        timer = null;
        if (onDone) onDone();
        return;
      }
      schedule();
    }, current);
  };
  schedule();
  return () => { if (timer) { clearTimeout(timer); timer = null; } };
}

// ── Filter-select population (catalog + library pages) ─────────────────
// Replace a <select>'s options with an "All" option (value "") followed
// by one option per value (in the given order), preserving the select's
// current value if it is still offered. Shared by the catalog page's
// category/language row and the library page's filter row.
function fillSelect(sel, values) {
  const cur = sel.value;
  sel.innerHTML = '<option value="">All</option>' +
    values.map(v =>
      html`<option value="${v}"${cur === v ? ' selected' : ''}>${v}</option>`)
      .join('');
}

// ── JSON fetch helper ────────────────────────────────────────────────────
// Wraps apiFetch + r.json() + error extraction. Use in place of the repeated
//   const r = await apiFetch(url, opts);
//   const body = await r.json();
//   if (!r.ok) throw new Error(body.error || 'HTTP ' + r.status);
// pattern found across all pages.
async function apiJson(url, opts) {
  const r = await apiFetch(url, opts);
  const body = await r.json();
  if (!r.ok) throw new Error(body.error || 'HTTP ' + r.status);
  return body;
}

// ── Search snippet highlighting ──────────────────────────────────────────
// The API wraps matched terms in <b>…</b> (ts_headline) when highlight=true.
// Everything else is plain text, so: find the literal <b>/</b> tag pairs,
// escape everything, and re-emit the matched pairs as <mark>…</mark>.
function snippetHtml(raw) {
  if (!raw) return '';
  const re = /<\/b>|<b>/g;
  let out = '';
  let i = 0;
  let inMark = false;
  let m;
  while ((m = re.exec(raw)) !== null) {
    out += esc(raw.slice(i, m.index));
    if (m[0] === '<b>' && !inMark) {
      inMark = true;
      out += '<mark>';
    } else if (m[0] === '</b>' && inMark) {
      inMark = false;
      out += '</mark>';
    } else {
      out += esc(m[0]); // unbalanced tag → render as literal text
    }
    i = m.index + m[0].length;
  }
  out += esc(raw.slice(i));
  return out;
}

// ── Category / language derivation from the ZIM name ────────────────────
// Categories are auto-derived from the ZIM name: the first `_`-segment,
// first letter upper-cased (`wikipedia_en_all_maxi_2024-06` → "Wikipedia").
// The user-set free-text `category` field remains an optional manual
// override (see effectiveCategory).
function deriveCategory(name) {
  const first = String(name || '').split('_')[0] || '';
  return first ? first.charAt(0).toUpperCase() + first.slice(1) : '';
}

// Language code from the name: the second `_`-segment when it looks like a
// language tag (`wikipedia_en_all…` → "en"); '' otherwise.
function deriveLanguage(name) {
  const seg = String(name || '').split('_')[1] || '';
  return /^[a-z]{2,3}(-[a-z]{2,4})*$/.test(seg) ? seg : '';
}

// Effective category shown for a ZIM: the user-set `category` if non-empty,
// else the name-derived one.
function effectiveCategory(z) {
  return (z.category && String(z.category).trim()) || deriveCategory(z.name) || '';
}

// Prettified stub title for a not-yet-indexed ZIM (whose display_title is
// the raw name with underscores replaced by spaces): first `_`-segment
// title-cased + the remaining segments in parens, trailing date segment
// dropped. `wikipedia_en_all_maxi_2024-06` → "Wikipedia (en, all, maxi)".
function stubTitle(name) {
  const segs = String(name || '').split('_').filter(Boolean);
  if (!segs.length) return String(name || '');
  if (segs.length > 1 && /^(\d{4}(-\d{2}){0,2}|\d{6})$/.test(segs[segs.length - 1]))
    segs.pop(); // trailing date segment (2024 / 2024-06 / 2024-06-01 / 202406)
  const head = segs[0].charAt(0).toUpperCase() + segs[0].slice(1);
  const rest = segs.slice(1).join(', ');
  return rest ? `${head} (${rest})` : head;
}

// Error toasts (the long-lived ones) dismiss on click — every page's
// #toast div precedes its script tags, so the element exists here.
const _toastEl = document.getElementById('toast');
if (_toastEl) _toastEl.addEventListener('click', toast.dismiss);

// ── Per-ZIM controls (embed toggle + index trigger) ──────────────────────
// Rendered on the library page's ZIM cards (web/index.js) — the helper's
// only consumer (the settings page's per-ZIM rows were removed in the
// OPDS commit), so the formerly page-passed labels/ids are constants here.
//
// The Index button appears only on not-yet-indexed cards (`pending` and
// `error`): it fires `POST /index` with `names: [name]` (the click is
// delegated in web/index.js). `ready`/`indexing` cards keep the row clean —
// re-indexing a ready ZIM is a deliberate operator act via the API/CLI.
function zimControls(z) {
  // Static tail hoisted as an explicit raw() opt-out so the button stays a
  // single html`` template (`html\`…\` + 'tail'` would concatenate to a
  // plain string, which an outer html`` sink then re-escapes).
  const btnTail =
    raw('title="Index this ZIM now (in-process, no restart needed)">Index</button>');
  const indexBtn = z.index_status === 'pending' || z.index_status === 'error'
    ? html`<button class="btn btn-primary btn-xs" data-index="${z.name}" ${btnTail}`
    : '';
  return html`
      <label class="toggle" title="Enable semantic (embedding) search for this ZIM">
        <input type="checkbox"
          aria-label="Enable embedding search for ${z.name}"
          data-embed="${z.name}" ${z.embed_enabled ? 'checked' : ''}>
        <span class="slider"></span>
      </label>
      <span title="Embedding">embed</span>${indexBtn}`;
}
