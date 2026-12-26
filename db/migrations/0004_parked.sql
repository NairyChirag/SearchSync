-- Documents that OpenSearch refuses because of their content (spec 6.6). Never used for outages.
CREATE TABLE pipeline.parked_document (
  index_name      text        NOT NULL,
  product_id      bigint      NOT NULL,
  -- The version of the refused write. A later successful write clears the entry.
  version         bigint      NOT NULL,
  reason          text        NOT NULL,
  first_parked_at timestamptz NOT NULL DEFAULT now(),
  last_parked_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (index_name, product_id)
);
