// Real-browser Activity page (Playwright, headless Chromium).
//
// Why this spec exists (2026-12 themed review): the Activity page had NO
// real-browser coverage — only jsdom (`tests/web/activity.test.mjs`), which
// stubs `fetch` and never touches the audit table, a real DOM parser, or the
// page's CSP. The seam under test here is the whole round trip: a UI write →
// `audit::request` → `db::audit_log::query` → `GET /audit` JSON → the row
// template in `web/activity.js`. A field rename on either side shows up here
// as a blank cell, not as a caught exception, which is exactly the failure
// class the jsdom stubs can hide.
//
// Needs the main live server (see playwright.config.mjs); runs in open mode
// in CI, where the settings write is unauthenticated.
//
// Deterministic-by-construction: the test performs its OWN auditable action
// (a settings save, then restores the value — same discipline as
// settings-save-flow.spec.mjs) instead of assuming the trail is empty or
// populated, so the row assertions hold on a fresh CI database and on a
// developer's long-lived one.

import { test, expect } from '@playwright/test';

// A non-secret, non-env-locked int key with a known server-side default
// (the same key the settings round-trip spec uses, for the same reason).
const KEY = 'search.default_limit';

test('activity: a settings write round-trips into a rendered event row', async ({
  page,
}) => {
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));

  // ── produce the event through the UI, then leave the instance as found ──
  await page.goto('/settings.html', { waitUntil: 'networkidle' });
  const input = page.locator(`input[data-key="${KEY}"]`);
  await expect(input).toBeVisible();
  const original = await input.inputValue();

  await input.fill(String(Number(original) + 1));
  await page.locator('#save').click();
  await expect(page.locator('#msg')).toHaveClass(/success/);

  await input.fill(original);
  await page.locator('#save').click();
  await expect(page.locator('#msg')).toHaveClass(/success/);

  // ── the Activity page must show those writes, newest first ──────────────
  await page.goto('/activity.html', { waitUntil: 'networkidle' });
  const rows = page.locator('#rows tr');
  await expect(rows.first(), 'the writes produced at least one row').toBeVisible();
  expect(await rows.count(), 'both settings saves are audited').toBeGreaterThanOrEqual(2);
  await expect(page.locator('#logTable')).toBeVisible();
  await expect(page.locator('#emptyBox')).toBeHidden();
  await expect(page.locator('#count')).toHaveText(/\d+ events/);

  const first = rows.first();
  await expect(first.locator('td'), 'row matches the 7-column template').toHaveCount(7);
  await expect(first.locator('.l-cat')).toHaveText('settings');
  await expect(first.locator('td.l-action')).toHaveText('settings.updated');
  await expect(first.locator('td.l-target')).toHaveText(KEY);
  // The template emits `class="pill pill-<status>"`, so match the status
  // token as a word of the class list (a `class^=` prefix match cannot see
  // it — the attribute starts with the shared `pill` class).
  const pill = first.locator('span.pill-ok');
  await expect(pill).toHaveCount(1);
  await expect(pill).toHaveText('ok');

  // The newest row is seconds old, so the consolidated 'long' relative style
  // (web/common.js fmtRelTime, which absorbed this page's private copy) must
  // render its sub-45s branch — and the raw ISO timestamp must survive in
  // the title attribute (the row's absolute-time affordance).
  const time = first.locator('td.l-time');
  await expect(time).toHaveText('just now');
  await expect(time).toHaveAttribute('title', /^\d{4}-\d{2}-\d{2}T/);

  // Blank-cell class of bugs: a missing/renamed field renders as the literal
  // "null"/"undefined"/"NaN" text rather than throwing. `target` is the one
  // column the template guards with `|| ''` (an event with no target must
  // render an EMPTY cell — see the `null target renders empty` jsdom case),
  // so no rendered cell may spell those words out.
  const grid = (await page.locator('#rows').innerText()) ?? '';
  expect(grid).not.toMatch(/\b(null|undefined|NaN|Invalid Date)\b/);

  // ── the category filter is wired to the server-side filter, not a local
  //    array filter: the request must carry `category` (GET /audit is the
  //    single source of truth for both paging and filtering).
  const req = page
    .waitForRequest((r) => {
      const u = new URL(r.url());
      return u.pathname === '/audit';
    })
    .catch(() => null);
  await page.selectOption('#catFilter', 'settings');
  const seen = await req;
  expect(seen, 'changing the category filter re-queries /audit').not.toBeNull();
  expect(new URL(seen.url()).searchParams.get('category')).toBe('settings');
  await expect.poll(async () => {
    const cats = await page.locator('#rows tr .l-cat').allInnerTexts();
    return cats.length > 0 && cats.every((c) => c === 'settings');
  }, { message: 'every rendered row is in the selected category' }).toBe(true);

  expect(errors, `uncaught page errors: ${errors.join('; ')}`).toEqual([]);
});
