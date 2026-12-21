-- Task/audit log: "what did this service do, and what is it doing?" The
-- application event history an operator can read in the UI (Activity tab)
-- and grep in the DB. Curated lifecycle events (task start/finish/fail,
-- admin mutations, access failures, server start/stop) — NOT a firehose of
-- every request; OWASP Logging Cheat Sheet: proportionate events, never
-- secrets (no passwords/tokens/URLs with credentials in `detail`).
--
-- Retention is bounded by the writer (src/audit.rs prunes to the newest
-- AUDIT_MAX_ROWS rows every AUDIT_PRUNE_EVERY inserts) so logging can never
-- deplete the database (OWASP: "logging cannot be used to deplete system
-- resources").
CREATE TABLE IF NOT EXISTS audit_log (
    id       BIGSERIAL PRIMARY KEY,
    -- Event time (server clock, UTC). Rendered by the UI as a local time.
    ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Coarse grouping for the UI filter: system | task | zim | download |
    -- catalog | settings | collection | access.
    category TEXT NOT NULL,
    -- Dotted action vocabulary, e.g. `server.started`, `index.completed`,
    -- `settings.updated`, `access.denied`. Stable identifiers — UI colors
    -- and humans grep on these.
    action   TEXT NOT NULL,
    -- Who: 'system' (background loop/lifecycle), 'admin' (a request that
    -- passed auth in password mode), 'anonymous' (open-mode request).
    -- Never any token material.
    actor    TEXT,
    -- Client address for request-driven events (same key the lockout uses;
    -- text, not inet: no cast surprises through proxies).
    addr     TEXT,
    -- What it acted on: ZIM name, download id, key list… bounded free text.
    target   TEXT,
    -- started | ok | error — where a lifecycle stands/wound up.
    status   TEXT NOT NULL,
    -- Structured extras (counts, reasons, changed keys). JSONB so queries
    -- can reach into it; NULL when the event needs no payload. Never
    -- contains secret values — key names only, messages redacted upstream.
    detail   JSONB
);

-- The UI's two access patterns: newest-first paging (id/ts DESC) and
-- category-filtered paging.
CREATE INDEX IF NOT EXISTS idx_audit_log_ts ON audit_log (ts DESC);
CREATE INDEX IF NOT EXISTS idx_audit_log_category ON audit_log (category, ts DESC);

COMMENT ON TABLE audit_log IS
  'application task/audit log: curated lifecycle + mutation + access events (src/audit.rs)';
