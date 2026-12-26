-- What Debezium reads. The slot is NOT created here: a slot retains WAL from the moment it
-- exists, so tools/setup creates it after the first data load.

-- Old values on these two small tables let the router skip changes that no document shows,
-- such as category.parent_id.
ALTER TABLE seller REPLICA IDENTITY FULL;
ALTER TABLE category REPLICA IDENTITY FULL;

CREATE PUBLICATION searchsync_pub
  FOR TABLE seller, category, product, product_category;

CREATE SCHEMA pipeline;

-- Records that we created a slot. If a row exists but the slot does not, changes were lost
-- and setup must refuse to continue silently (spec 6.7).
CREATE TABLE pipeline.replication_slot (
  slot_name   text        PRIMARY KEY,
  created_lsn pg_lsn      NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);
