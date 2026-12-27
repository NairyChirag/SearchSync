# Runbook

One entry for each alert in [alerts.yml](../ops/prometheus/alerts.yml). Start with the dashboard at
http://127.0.0.1:13000: it shows the stages in order, and the first one that is behind is the cause.

Nothing here can lose data unless an entry says so. Every step can be repeated.

## SearchStale

A change has not been searchable for more than a minute. Follow the stages:

| Behind | Look at |
| --- | --- |
| Stage 1, WAL not read by Debezium | [ConnectorDown](#connectordown), [SlotLag](#slotlag) |
| Stage 2, changes not routed | `docker compose logs router` |
| Stage 3, products not indexed | `docker compose logs indexer`, [OpenSearchOverloaded](#opensearchoverloaded) |
| None | `docker compose logs monitor`. Can the search alias be read at all? |

If OpenSearch is down, bring it back. The indexer waits, parks nothing, and catches up by itself.

## SlotLag

Postgres keeps WAL until Debezium has read it. At 8 GB (`max_slot_wal_keep_size`) it gives up the
slot to protect its disk, and changes are lost. Fix [the connector](#connectordown) before then.

If the connector runs and the lag still grows, something writes more than Debezium can read. Look
for a large migration or import.

## SlotLost

Changes were missed. Setup refuses to go on, on purpose. To recover:

1. `npm run recover` starts the change stream again from now.
2. `npm run reindex -- build --index=products_v<next>` builds a complete new index. Search keeps
   using the old one, which stays wrong about the lost changes until step 3.
3. `npm run reindex -- switch --index=products_v<next>` checks the new index and switches to it.
4. `npm run compare` confirms that nothing differs.

The same steps apply when setup reports that Kafka lost its data, or that Postgres was replaced or
restored from a backup. Do not delete the connector's offsets in any other way: without them, it
would quietly create a new slot and skip everything in between.

## ConnectorDown

    curl -s http://127.0.0.1:18083/connectors/searchsync-postgres/status

Look at the **task**, not only the connector: a failed task leaves the connector `RUNNING`.

- Kafka Connect does not answer: `docker compose up -d connect`.
- Setup says that Connect is stuck: `docker compose restart connect`, then setup again. After the
  broker was killed, Connect can stop reading its own settings while it still streams changes.
- The task failed: read its trace, fix the cause, then run `npm run setup:pipeline`. That restarts
  the task, and reports it if the slot was lost.

## ConsumerStuck

A consumer group has not caught up for 10 minutes. Read the logs of the router or the indexer. Both
stop rather than skip a message they cannot process, so look for a repeated error and restart.

Deadline: the change topics keep messages for 24 hours and the dirty topics for 48. A consumer that
was down for longer **skips what expired without an error**. If that happened, run a full reindex as
in [SlotLost](#slotlost), steps 2 to 4.

## FanoutStuck

A renamed seller or category is not reaching its products. Changes to single products are not
affected, so search looks fresh. Read `docker compose logs fanout` and start it again if it stopped:
`docker compose up -d fanout`. It goes on where it was.

If it is running without errors, there are more large renames than it can expand. They are done in
order, and nothing is lost.

## DocumentsParked

OpenSearch refused single documents, for example because a value is too long. All others are fine.

    SELECT * FROM pipeline.parked_document ORDER BY last_parked_at DESC;

Fix the product in Postgres: the next successful write clears the entry. If the cause was the
mapping, build a new index with the corrected one. To retry: `npm run unpark -- --product=<id>`, or
`--all`.

## DriftFound

The reconciler found documents that differ from Postgres, and sent them to be written again.

    SELECT * FROM pipeline.drift ORDER BY id DESC LIMIT 20;

Repairs hide the symptom, so find the cause. Somebody changed OpenSearch directly, a consumer was
down for longer than the retention, or there is a bug. Rows without `repaired_at` could not be
repaired: check [DocumentsParked](#documentsparked) and the indexer.

## ReconcilerStuck

The reconciler has not finished checking an index for hours, so drift may exist that nobody sees. Read
`docker compose logs reconciler`. It tries again a minute after each error, so look for one that
repeats, and start it again if it stopped: `docker compose up -d reconciler`.

`npm run compare` checks everything at once in the meantime.

## OpenSearchOverloaded

OpenSearch answers with 429. The indexer has already halved its requests, and live changes go first.
If it lasts, look for an expensive search or a reindex, and lower `--max-rate` of the reindex.

Look at `npm run reindex -- status` as well. Every index that is not retired gets
every change, so an old index that you keep for a rollback costs as much writing as the live one.
Once you no longer need it, remove it with `npm run reindex -- retire --index=<name>`.

## A node is lost during a reindex

Search and live changes go on, because the live index has a copy on another node. The new index has
none until it is filled, so `build` retries until the node is back. It can be stopped at any time and
run again with the same `--index`, and it goes on where it was. If the node is lost for good, remove
the new index with `npm run reindex -- abandon --index=<name>` and build another.

## IndexerDown

`docker compose up -d indexer`, then read why it stopped. It stops by itself if an index it should
keep up to date does not exist: a missing index is never created with a guessed mapping.

## MonitorBlind

The monitor cannot read one part of the system, or is down itself. Other alerts about that part
cannot fire until this is fixed. Its logs name the error. A part that hangs counts as unreadable after
10 seconds, and its graphs end instead of showing old values.
