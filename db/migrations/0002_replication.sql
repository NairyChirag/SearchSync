-- What Debezium reads. The slot is NOT created here: a slot retains WAL from the moment it
-- exists, so tools/setup creates it after the first data load.

-- Old values on these two small tables let the router skip changes that no document shows,
-- such as category.parent_id.
ALTER TABLE seller REPLICA IDENTITY FULL;
ALTER TABLE category REPLICA IDENTITY FULL;

CREATE SCHEMA pipeline;

-- Debezium updates this row regularly. Without a change in a published table, the slot would not
-- move while only other tables are written, and would keep all their WAL.
CREATE TABLE pipeline.heartbeat (
  id      smallint    PRIMARY KEY CHECK (id = 1),
  beat_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO pipeline.heartbeat (id) VALUES (1);

CREATE PUBLICATION searchsync_pub
  FOR TABLE seller, category, product, product_category, pipeline.heartbeat;

-- Records that we created a slot. If a row exists but the slot does not, changes were lost
-- and setup must refuse to continue silently (spec 6.7).
CREATE TABLE pipeline.replication_slot (
  slot_name        text        PRIMARY KEY,
  created_lsn      pg_lsn      NOT NULL,
  created_at       timestamptz NOT NULL DEFAULT now(),
  -- When the connector was first seen with a stored position. After that, a missing position
  -- means that Kafka lost its data.
  delivering_since timestamptz
);
