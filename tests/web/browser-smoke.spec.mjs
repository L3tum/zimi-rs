// Real-browser smoke tests (Playwright, headless Chromium) for the
// zimservice web UI.
//
// The jsdom suite (tests/web/*.test.mjs) boots the page scripts against a
// simulated DOM; these tests close the last gap — a real browser engine
// against a LIVE zimservice process — so page-level wiring faults (script
// load order, handler attachment, render-path throws, CSS/layout) are
// caught end to end (2026-10 review, Tests: the web UI had no
// real-browser coverage).
//
// Requires a running zimservice instance:
//   CI: the `web-browser-smoke` job (`.github/workflows/ci.yml`).
//   Local: start `zimservice serve` on 127.0.0.1:8877 (open mode, loopback),
//   then:
//     ZIMSERVICE_BASE_URL=http://127.0.0.1:8877 \
//       npx playwright test --config tests/web/playwright.config.mjs

import { test, expect } from '@playwright/test';

// ── library page ─────────────────────────────────────────────────────────────

test('library: loads in a real browser and renders the live status bar', async ({
  page,
}) => {
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));

  await page.goto('/', { waitUntil: 'networkidle' });

  // loadLibrary() replaced the static "Loading…" placeholder with the live
  // status line (ZIM count / articles indexed / qBittorrent state).
  const bar = page.locator('#statusBar');
  await expect(bar).not.toContainText('Loading');
  await expect(bar).toContainText(/ZIMs/);
  await expect(bar).toContainText(/articles indexed/);

  // No uncaught exceptions during load (script order, handler wiring).
  expect(errors, `uncaught page errors: ${errors.join('; ')}`).toEqual([]);
});

// ── search page ──────────────────────────────────────────────────────────────

test('search: submits a query in a real browser and renders the result state', async ({
  page,
}) => {
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));

  await page.goto('/search.html', { waitUntil: 'networkidle' });

  // Filter dropdowns are populated from /list before the query is submitted
  // (empty DB → only the default "All" options).
  const zimOptions = await page.locator('#zim option').count();
  expect(zimOptions, 'at least the default All-ZIMs option').toBeGreaterThanOrEqual(
    1
  );

  await page.fill('#q', 'zimservice');
  await page.click('#go');

  // Empty-DB search: 200 with zero results → the stats line shows "0
  // results" and the empty-state div is visible. A wiring fault would leave
  // the "Searching…" state up, pop the error state, or throw in the page.
  await expect(page.locator('#stats')).toContainText(/0 results/);
  await expect(page.locator('#empty')).toBeVisible();
  await expect(page.locator('#loading')).toBeHidden();

  expect(errors, `uncaught page errors: ${errors.join('; ')}`).toEqual([]);
});

// ── catalog page ────────────────────────────────────────────────────────────

test('catalog: page loads in a real browser without page errors', async ({ page }) => {
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));

  // In CI the web-browser-smoke job empties `torrent.opds_url` right
  // before booting the server (.github/workflows/ci.yml), so GET
  // /catalog returns `configured: false` and the page renders its
  // not-configured state — #notConfigured is shown, no upstream OPDS
  // fetch is performed at all, and the load is deterministic. We assert
  // that panel plus the page chrome; row-level rendering of a
  // configured feed is covered by the network-free jsdom suite
  // (tests/web/catalog.test.mjs).
  await page.goto('/catalog.html');

  // Deterministic not-configured state (CI empties the feed URL).
  await expect(page.locator('#notConfigured')).toBeVisible();

  // Static page chrome (present in the DOM regardless of feed state).
  await expect(page.locator('nav a[href="/catalog.html"]'))
    .toHaveCount(1, 'nav Catalog link');
  await expect(page.locator('nav a[href="/catalog.html"]')).toHaveClass(/active/);
  await expect(page.locator('#count')).toHaveCount(1);
  await expect(page.locator('#catFooter')).toHaveCount(1);
  await expect(page.locator('#q')).toHaveCount(1);
  // The category/language selects are populated from the feed data (no
  // static options), so assert the elements exist, not their contents.
  await expect(page.locator('#catFilter')).toHaveCount(1);
  await expect(page.locator('#langFilter')).toHaveCount(1);

  expect(errors, `uncaught page errors: ${errors.join('; ')}`).toEqual([]);
});
