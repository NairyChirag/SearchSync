-- When the reconciler last finished checking the whole index. Without it, a reconciler that is
-- stopped or keeps failing looks the same as one that finds no drift.
ALTER TABLE pipeline.index_build ADD COLUMN reconciled_at timestamptz;
