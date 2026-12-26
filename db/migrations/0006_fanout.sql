-- Changes that affect too many products to expand inline (spec 6.5). The router adds a job only
-- once the change is visible, so every page the worker reads already includes it.
CREATE TABLE pipeline.fanout_job (
  id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  scope             text        NOT NULL CHECK (scope IN ('seller', 'category')),
  scope_id          bigint      NOT NULL,
  -- The cause that each dirty message carries.
  cause             jsonb       NOT NULL,
  -- Every affected product up to this id has been published.
  last_product_id   bigint      NOT NULL DEFAULT 0,
  products_published bigint     NOT NULL DEFAULT 0,
  created_at        timestamptz NOT NULL DEFAULT now(),
  finished_at       timestamptz,
  -- The router may see the same change twice. It must not become two jobs.
  UNIQUE (scope, scope_id, cause)
);
CREATE INDEX fanout_job_open_idx ON pipeline.fanout_job (id) WHERE finished_at IS NULL;
