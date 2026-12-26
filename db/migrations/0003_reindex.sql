-- One row per index build (spec 6.8), so a build can stop and resume.
CREATE TABLE pipeline.index_build (
  index_name       text        PRIMARY KEY,
  -- backfilling: consumer offsets are saved, products are being copied, nothing is consumed yet
  -- catching_up: the indexer consumes from the saved offsets
  -- live:        the search alias points here
  -- standby:     an earlier live index, still updated so that it can be switched back to
  -- retired:     no longer updated
  state            text        NOT NULL
    CHECK (state IN ('backfilling', 'catching_up', 'live', 'standby', 'retired')),
  -- {"topic": {"partition": "offset"}} for both dirty topics, taken before the first read.
  start_offsets    jsonb       NOT NULL,
  -- Every product up to this id has been written.
  last_product_id  bigint      NOT NULL DEFAULT 0,
  products_written bigint      NOT NULL DEFAULT 0,
  started_at       timestamptz NOT NULL DEFAULT now(),
  switched_at      timestamptz
);
CREATE UNIQUE INDEX one_live_index ON pipeline.index_build (state) WHERE state = 'live';
