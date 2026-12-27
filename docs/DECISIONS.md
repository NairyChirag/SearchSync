# Decisions

Each entry: context, options, choice, consequence.

## 1. Capture changes from the WAL

**Context.** Every committed change must reach search, even if a process dies right after the commit.

**Options.**
- Write to both systems from the app. Not atomic: one write can fail and nothing notices.
- Transactional outbox: the app also inserts an event row in the same transaction. Atomic, and events can be designed freely, but every writer must remember to do it, and manual SQL or a bulk script bypasses it.
- Read the WAL with Debezium. Catches every committed change, whoever made it.

**Choice.** The WAL.

**Consequence.** The write API knows nothing about search. In return we depend on a replication slot, which can fill the disk if its reader stops, and we see table rows rather than business events.

## 2. Messages say "dirty", not what changed

**Context.** One document is built from four tables, and messages can be repeated or reordered.

**Options.** Carry the new data in the message and join in a stream processor, or carry only the product ID and re-read from Postgres.

**Choice.** Re-read.

**Consequence.** Duplicates and reordering are harmless, and joins stay in SQL. It costs extra reads on Postgres: without renames, about 45% more CPU time than the writes alone. The README has the measurements.

## 3. The router waits until a change is visible

**Context.** The original spec assumed that once a change's message arrives, any later read sees that change. Postgres does not promise this: a commit is written to the WAL, where Debezium can read it, before it becomes visible to other sessions (PostgreSQL bug #19733, with no fix found as of December 2026). An update could then be lost:

1. Change C arrives before it is visible. Worker A takes version 10, reads, does not see C and waits.
2. Worker B, handling another message for the same product, takes version 11, also reads without C, and writes.
3. A re-reads, now sees C, and writes with version 10. It is rejected as stale, and a rejection counts as done.

**Options.**
- Compare `row_version` and re-read, as first specified. Loses the update above, and misses deletes.
- Take a new version for each re-read. Makes the window smaller but does not close it.
- `SELECT ... FOR SHARE`. Waits for the writer, but cannot wait for a row that was inserted and is not visible yet.
- Check visibility in the same statement that takes the version, in the indexer. Correct, but every consumer needs the transaction IDs and the check.
- Wait once, in the router, before publishing.

**Choice.** Wait in the router, using `pg_xact_status`. It is better than `pg_visible_in_snapshot` because it can also tell us that a transaction was aborted or is unknown, which means the database was restored or failed over.

**Consequence.** The indexer, fan-out worker and backfill need no check of their own. The router makes one small extra query per batch and waits for the slowest commit in it.

## 4. Deleting a category or seller in use is refused

**Context.** Deleting a category with 200,000 products would produce 200,000 link-row deletes. Each looks like a small change, so they would all go to the live lane.

**Options.** Cascade and detect large transactions in the router, or refuse.

**Choice.** Refuse, with `ON DELETE RESTRICT`.

**Consequence.** Products must be moved first. One SQL statement that updates very many products directly still floods the live lane; this is a known limit of v1.

## 5. Setup creates the replication slot and remembers it

**Context.** A slot keeps WAL from the moment it exists. And if Debezium has no stored offset, it silently creates a missing slot, which would hide lost changes.

**Options.** Let Debezium create it, create it in a migration, or create it in a setup step after the first data load.

**Choice.** A setup step that also records the slot in `pipeline.replication_slot`.

**Consequence.** The first load does not pass through the change stream. If the recorded slot is missing, setup stops and points to the runbook.

## 6. JSON messages checked with zod

**Options.** Avro or Protobuf with a schema registry, or JSON.

**Choice.** JSON. One team owns every producer and consumer, so a registry would be another service without a problem to solve.

**Consequence.** Larger messages, and compatibility is our responsibility: messages carry a version field. IDs are strings, because a JavaScript number cannot hold every `bigint`.

## 7. Plain SQL and a small migration runner

**Options.** An ORM, a migration library, or SQL files with a small runner.

**Choice.** SQL files. The interesting parts of this project are SQL.

**Consequence.** We maintain the runner ourselves, and there are no down migrations.

## 8. Node runs the TypeScript files directly

**Options.** Compile to JavaScript, use a loader such as tsx, or use Node's built-in type stripping.

**Choice.** Type stripping, with `tsc` only checking types.

**Consequence.** No build step. Syntax that needs compiling, such as enums and parameter properties, is not allowed. Workspace packages must stay symlinked, because Node refuses to strip types inside `node_modules`.

## 9. Two data nodes and one small manager node for failure tests

**Context.** The development machine has 16 GB of memory.

**Options.** Three full nodes; two nodes; or two data nodes plus a small manager-eligible node without data.

**Choice.** The last one. With only two manager-eligible nodes, losing one can leave the cluster without a majority.

**Consequence.** Any single node can be lost. With one data node down there is one copy of the data.

## 10. Accept the audit warning for `tar`

**Context.** `npm audit` reports `tar` 7, which the installer of `@confluentinc/kafka-javascript` uses to unpack its prebuilt library.

**Options.** Force `tar` 8, build the native library ourselves, or accept the warning.

**Choice.** Accept it. Forcing version 8 broke the install.

**Consequence.** The package runs only during `npm ci`, and only on Confluent's release file, downloaded over HTTPS. Check again when the client is upgraded.

## 11. Live and bulk changes have their own consumers

**Context.** With one consumer, a live change waits behind whatever bulk batch is being written. With two independent limits, neither would notice that the other overloads OpenSearch.

**Choice.** The indexer runs one consumer for `dirty.live` and one for `dirty.bulk`, and both share one limit on requests to OpenSearch. Bulk work always leaves one place free, and one live request may start whatever the limit is. The limit halves on a 429 and grows by about one per round of successes.

**Consequence.** Two Kafka clients per index, and bulk work never uses the full limit.

## 12. Large changes become jobs

**Context.** The router would otherwise stand still for the whole expansion, and a crash would start it again from the beginning. Saving the position after publishing means that a crash repeats a page, which is harmless, and never skips one.

**Choice.** If a change affects more than 500 products, the router stores a job in Postgres. The fan-out worker publishes the products page by page and saves its position after each acknowledged page.

## 13. The reconciler ignores products that keep changing

**Context.** A busy product can always be a moment behind. Reporting it would fill the drift table with false alarms, and real drift would be missed among them.

**Choice.** A difference counts as drift only if it remains after every change so far was delivered, **and** the product did not change in Postgres in the meantime. A product that did change is looked at again in the next pass.

## 14. Redpanda writes to disk before it acknowledges

**Context.** In the default development mode, killing the broker lost 14 to 50 acknowledged messages in 3 of 3 tries. Nothing would send them again. Fault 14 kills the broker repeatedly under load and then compares every document.

**Choice.** Write caching is off and `fsync` is on, although `dev-container` mode does the opposite.

**Consequence.** Slower acknowledgements.

## 15. No consumer group calls through the Kafka admin client

**Context.** In `@confluentinc/kafka-javascript` 1.11.1, two admin calls end the whole Node process if the broker answers late or goes away: `fetchOffsets` fails an assertion, and `describeGroups` reads a missing field (6 of 6 tries). The monitor would die exactly when it is needed. Crash dumps from the test suite led to both.

**Choice.** Lag is read with a consumer that never subscribes, and whether a group is in use comes from the list of groups.

**Consequence.** Check again when the library fixes them.

## 16. The monitor measures freshness from outside

**Context.** Lag can be zero while search is stale, for example if the alias points at the wrong index. During an outage no measurement ever finishes, so only the waiting time shows it.

**Choice.** A separate service changes an archived product every few seconds and searches for it. It reports the time each change took, and how long the current one has been waiting.

**Consequence.** One product in the catalogue that is not for sale. Because it never stops changing, exact comparisons need the monitor to be stopped.

## 17. Our own proxy for the overload test

**Context.** The spec names Toxiproxy for faults. It works on TCP connections, so it can delay or cut them, but it cannot answer an HTTP request with 429.

**Choice.** A small HTTP proxy in the fault lab that delays requests and refuses a share of them. Everything else is broken for real, by stopping, freezing or killing containers.

**Consequence.** No extra service to run, and the proxy also counts how many requests were in progress at once.

## 18. Places are taken for each request, and requests carry up to 500 documents

**Context.** The full-scale fault lab refused 70% of the requests for 5 minutes. Changes became searchable later and later, until one took more than 120 s: about 180 live changes per second arrived and only about 150 were written. A batch kept its place while it waited before a retry, requests carried only 250 documents, and with two live requests at a time, both were often waiting while a place stayed empty.

**Choice.** A place is taken for one read or one request, and given back during waits. Requests carry up to 500 documents. The live lane takes up to 4,000 messages at once, so that there is always a request to send.

Between tries a request waits at most 1 s, not 5 s. The next batch waits for the slowest request of this one, so one that was refused many times in a row held up everything: a CI run measured 63 s. In a simulation of 5-minute overloads with 180 changes per second and one place, 11 of 40 had a change that took over 60 s with the longer wait, and 0 of 40 with the shorter one.

**Consequence.** While live changes have a backlog under overload, bulk work gets almost nothing through.

## 19. The fault lab's writes rename sellers at random, not the seller of a random product

**Context.** Large sellers have many products, so choosing a random product nearly always chose a large seller: on average, each rename rewrote 4,557 of the 2 million products. Two such renames per second are more than one machine can index, and more than any shop makes. The backlog then grew for as long as the writes continued.

**Choice.** Each seller is equally likely, with 100 products on average. Renames of the largest category have their own scenario, fault 9.

**Consequence.** The lab does not claim that the pipeline keeps up with constant very large renames. It does not: the changes wait in `dirty.bulk` and arrive late, but none is lost.

## 20. The parts that check are checked too

**Context.** A review of the monitoring found failures that nobody would have seen. The canary changes one product, so it says nothing about large renames: with the fan-out worker stopped, search still looked fresh. A stopped reconciler looked the same as one that finds nothing. When Postgres hung instead of failing, the monitor waited for ever and kept showing the last good values.

**Choice.** Two alerts, `FanoutStuck` and `ReconcilerStuck`. The reconciler records when it finished checking each index. The monitor gives up on Postgres after 10 seconds, and then removes its values.

**Consequence.** The alert rules have their own tests, which also check the text that a person reads: one alert always said that Postgres kept "0B" of WAL.
