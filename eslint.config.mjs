// Flat config (eslint v9). Scope:
//   1. The embedded web UI: web/common.js plus the per-page scripts, matched
//      BY GLOB (`web/*.js`) so page #7 is linted the day it lands — the old
//      per-file list is how web/activity.js sat unlinted (26 no-undef
//      errors) behind a green `make web-lint`. Every web/*.js is a classic
//      browser script (no import/export) → sourceType: 'script';
//      web/check-css.mjs is a node CLI (block 3) and stays its own argument.
//   2. The web-UI test suite: tests/web/**/*.mjs. These are ESM + node:test
//      modules → sourceType: 'module' with the node globals.
//   3. The CSS check script: web/check-css.mjs — a node CLI (ESM) that
//      parses the embedded CSS/inline styles, not a browser script.
//
// The pages load web/common.js first and use its helpers + timing constants
// as globals (declared below as readonly for the per-page scripts only): this
// silences no-undef in the page scripts; common.js marks the same names as
// exported (`/* exported … */` at its top) so they don't trip no-unused-vars
// there. Keep both lists in sync with the symbols the pages actually call.
//
// web/common.js is EXCLUDED from the page glob by that block's `ignores`
// (not by array order, so reordering this config can never silently change
// what sees what): common.js DECLARES those names, so it must keep the
// browser globals ONLY.
import js from '@eslint/js';
import globals from 'globals';

const commonJsGlobals = {
  apiFetch: 'readonly',
  apiJson: 'readonly',
  esc: 'readonly',
  fillSelect: 'readonly',
  fmtBytes: 'readonly',
  fmtDate: 'readonly',
  fmtEta: 'readonly',
  fmtNum: 'readonly',
  snippetHtml: 'readonly',
  startPoll: 'readonly',
  toast: 'readonly',
  zimControls: 'readonly',
  deriveCategory: 'readonly',
  deriveLanguage: 'readonly',
  effectiveCategory: 'readonly',
  stubTitle: 'readonly',
  TEXT_FILTER_DEBOUNCE_MS: 'readonly',
};

export default [
  { ignores: ['node_modules/**'] },
  js.configs.recommended,
  {
    // The shared helper script. Browser globals only: it DECLARES the
    // commonJsGlobals it hands to the pages (see the page block's `ignores`).
    files: ['web/common.js'],
    languageOptions: { ecmaVersion: 2022, sourceType: 'script', globals: globals.browser },
    rules: {
      'no-unused-vars': ['error', { args: 'none' }],
      'max-len': ['error', { code: 100 }],
    },
  },
  {
    // Every page script, by glob (web/activity.js and whatever lands next are
    // linted automatically): common.js helpers as readonly globals on top of
    // the browser's.
    files: ['web/*.js'],
    ignores: ['web/common.js'],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'script',
      globals: { ...globals.browser, ...commonJsGlobals },
    },
    rules: {
      'no-unused-vars': ['error', { args: 'none' }],
      'max-len': ['error', { code: 100 }],
    },
  },
  {
    files: ['web/check-css.mjs'],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'module',
      globals: globals.node,
    },
    rules: {
      'max-len': ['error', { code: 100 }],
    },
  },
  {
    files: ['tests/web/**/*.mjs'],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'module',
      globals: globals.node,
    },
    rules: {
      // Same 100-col limit as the page scripts: the test harness is project
      // code too, so keep it in the same style lane (the old gap let ~20+
      // over-length lines slip through unlinted).
      'max-len': ['error', { code: 100 }],
    },
  },
];
