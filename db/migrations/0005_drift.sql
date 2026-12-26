-- Differences that were still there after everything in flight had been processed (spec 6.9).
-- Each one is a sign of a bug, or of someone changing the index directly.
CREATE TABLE pipeline.drift (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  index_name   text        NOT NULL,
  product_id   bigint      NOT NULL,
  difference   text        NOT NULL,
  likely_cause text        NOT NULL,
  found_at     timestamptz NOT NULL DEFAULT now(),
  -- Set once a later check finds the document correct.
  repaired_at  timestamptz
);
CREATE INDEX drift_open_idx ON pipeline.drift (index_name, product_id) WHERE repaired_at IS NULL;
