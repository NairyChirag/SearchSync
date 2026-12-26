-- One row per index build (spec 6.8), so a backfill can stop and resume.
CREATE TABLE pipeline.index_build (
  index_name      text        PRIMARY KEY,
  state           text        NOT NULL CHECK (state IN ('backfilling', 'backfilled', 'live', 'retired')),
  -- Every product up to this id has been written.
  last_product_id bigint      NOT NULL DEFAULT 0,
  products_written bigint     NOT NULL DEFAULT 0,
  started_at      timestamptz NOT NULL DEFAULT now(),
  finished_at     timestamptz
);
