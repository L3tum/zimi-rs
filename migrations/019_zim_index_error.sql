-- Per-ZIM index failure reason (UI gap: an `index_status='error'` row told
-- the operator nothing — the reason lived only in the process log).
--   zims.index_error — the Display text of the error that ended the last
--   indexing run for this ZIM. Written by `mark_index_error` alongside the
--   `index_status='error'` flip; cleared (NULL) when a new run starts
--   (`index_status='indexing'`) and on the `ready` flip. NULL for every
--   healthy/pending row.

ALTER TABLE zims ADD COLUMN IF NOT EXISTS index_error TEXT;
COMMENT ON COLUMN zims.index_error IS
  'why the last indexing run failed (index_status=error); NULL when healthy or cleared by a newer run';
