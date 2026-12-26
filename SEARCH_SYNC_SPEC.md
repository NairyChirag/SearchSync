# Search Sync Pipeline: Project Spec

This file is the source of truth for the project. Read all of it before writing code. If something here is wrong or ambiguous, say so and propose a change to this file instead of silently deviating.

## 1. The problem

Many products keep their real data in Postgres and copy it into OpenSearch so users can search it. The copy goes wrong in familiar ways:

- The app writes to both, one write fails, and they disagree forever.
- Updates arrive out of order and an old version overwrites a new one.
- One rename touches 200,000 documents and everything else waits behind it.
- OpenSearch slows down, retries pile up, and the retries make it worse.
- A mapping change needs a full reindex, and search breaks or goes stale while it runs.
- Nobody notices missing records until a user complains.

We are building a pipeline that handles all of these, plus a fault lab that proves it.

### Guarantees

1. **Convergence:** once writes stop and every component is healthy, OpenSearch matches Postgres exactly, whatever failed along the way. Parked documents (6.6) are the one exception: they are counted, alerted on and listed.
2. **No going backwards:** a stale write never replaces a newer one, and a deleted record never comes back.
3. **Zero-downtime reindex:** search keeps serving fresh results during a mapping change, and it can be rolled back.
4. **Visible drift:** differences are found, counted and repaired automatically.

Search is **eventually consistent**. The README must say so and give the measured delay.

### Non-goals for v1

- Search relevance tuning, vector search, autocomplete
- Multiple regions, multiple tenants, authentication
- A frontend beyond Grafana dashboards
- A generic framework for any schema. Build it for the one domain below

## 2. Working rules for Claude Code

1. **One milestone at a time.** Meet every acceptance criterion, then stop until told to continue.
2. **Explain before coding.** Start each milestone with a short design summary, including rejected alternatives. Wait for a go-ahead.
3. **No quizzing during development.** Add likely interview questions to `docs/INTERVIEW.md` without answers. When the owner says development is finished, run one quiz from it.
4. **Record decisions** in `docs/DECISIONS.md`: context, options, choice, consequence.
5. **Every failure in section 7 gets an automated test.** Never weaken a test to make it pass.
6. **Never invent numbers.** Benchmarks come from real runs, with hardware and command recorded.
7. Ask before adding dependencies or services not listed here.
8. Commit messages must not credit Claude: no `Co-Authored-By` line or other attribution.
9. No code, data, names or configuration from any employer, anywhere in the repo.

### Orchestration

The main Claude Code session is the **orchestrator**. It plans, delegates to subagents, integrates and verifies. It should not write most of the code itself.

For each milestone, after the go-ahead:

1. **Fix the contracts first.** The orchestrator writes and commits the shared parts: message schemas, database migrations, TypeScript interfaces and config. Subagents may not change these. If one needs a change, it stops and reports back.
2. **Split the work** into a task list with dependencies. Each task has one owner, a list of files it may touch, and the acceptance criteria it must meet.
3. **Run independent tasks in parallel**, at most 3 at a time, each in its own git worktree. Two running tasks must never edit the same files. Tasks that depend on each other run in order.
4. **Brief each subagent fully**, because it cannot see this conversation: the goal, the relevant spec sections, the contracts, the allowed files and how to run its tests. It returns a short summary, its test results and anything it is unsure about.
5. **Integrate one branch at a time**, running the full test suite after each merge.
6. **Review with a fresh subagent** that did not write the code. It checks the result against this spec and tries to break the guarantees in section 1. Fix what it finds before finishing.
7. **Report** what was built, test results, open risks and decisions for the owner, then stop.

| Role           | Owns                                                   |
| -------------- | ------------------------------------------------------ |
| Orchestrator   | Contracts, plan, merges, docs, final verification      |
| Pipeline agent | `router`, `fanout`, `indexer`                          |
| Data agent     | `write-api`, data generator, `reindexer`, `reconciler` |
| Platform agent | Docker Compose, CI, metrics, dashboards, `search-api`  |
| Test agent     | Fault lab, property tests, comparison tool             |
| Reviewer       | Read-only: correctness and spec compliance             |

Do not split up the versioning and tombstone logic (6.3 and 6.4). One agent writes it in a single shared module, the test agent writes its tests separately from the spec, and every service uses that module.

Skip subagents for small tasks, where briefing one costs more than doing the work.

## 3. Tech

| Area            | Choice                                                                                                              |
| --------------- | ------------------------------------------------------------------------------------------------------------------- |
| Language        | TypeScript (strict), Node.js LTS                                                                                    |
| Source of truth | PostgreSQL with logical replication                                                                                 |
| Change capture  | Debezium on Kafka Connect                                                                                           |
| Log             | Redpanda locally (Kafka API)                                                                                        |
| Search          | OpenSearch: 1 node for development. For failure tests, 2 data nodes plus a small manager-eligible node without data |
| Clients         | `pg`, `@confluentinc/kafka-javascript`, `@opensearch-project/opensearch`                                            |
| Libraries       | zod (message checks), Fastify (HTTP), prom-client (metrics), Biome (lint and format)                                |
| Tests           | Vitest, Testcontainers, fast-check                                                                                  |
| Faults and load | Toxiproxy, k6                                                                                                       |
| Observability   | Prometheus, Grafana, OpenTelemetry traces                                                                           |
| Local setup     | Docker Compose, one command to start                                                                                |

Run on Linux or WSL2, with the repo inside the Linux filesystem.

## 4. Domain

An invented marketplace, chosen because one search document is built from several tables.

- `seller(id, name, rating)`
- `category(id, name, parent_id)`
- `product(id, seller_id, title, description, price_minor, status)`
- `product_category(product_id, category_id)`

One OpenSearch document per product includes its seller's name and rating and its category names. So a seller or category change can affect many documents. Only a product's direct categories count, not their parents.

A seller or category that still has products cannot be deleted. Otherwise one delete would become up to 200,000 link-row deletes in the live lane.

Every table has a `row_version bigint`, set by a `BEFORE INSERT OR UPDATE` trigger from a shared sequence.

**Dataset:** 2 million products, 20,000 sellers, 2,000 categories, heavily skewed, so the largest category has about 200,000 products. A seeded generator creates it.

## 5. Architecture

```text
 write API --> Postgres --WAL--> Debezium --> cdc.* topics
                  ^                               |
                  |                               v
                  |                            router
                  |                     which products changed?
                  |                      |                 |
                  |              few products       many products
                  |                      v                 v
                  |                 dirty.live       fan-out worker
                  |                      |           (pages through IDs)
                  |                      |                 v
                  |                      |             dirty.bulk
                  |                      v                 |
                  +---- re-read ----- indexer <------------+
                                         |
                                         v  bulk writes with versions
                                    OpenSearch
                                         ^
 search API -----------------------------+   via alias
 reconciler ---- compares both sides, sends repairs to dirty.bulk
```

### Services

| Service      | Job                                                                 |
| ------------ | ------------------------------------------------------------------- |
| `write-api`  | Create, update and delete domain rows. Knows nothing about search   |
| `router`     | Turns row changes into "this product is dirty" messages             |
| `fanout`     | Expands one large change into many dirty messages, with checkpoints |
| `indexer`    | Re-reads dirty products from Postgres and writes them to OpenSearch |
| `reindexer`  | Runs backfills and switches indexes                                 |
| `reconciler` | Finds and repairs drift                                             |
| `search-api` | Search with filters and facets, through an alias                    |

## 6. Key design decisions

### 6.1 Capture changes from the WAL, not from the app

Writing to both systems from the app cannot be atomic. The WAL already holds every committed change in order. Compare this with a transactional outbox in `DECISIONS.md`.

### 6.2 A message says "this is dirty", not "here is the new data"

A dirty message carries the product ID, plus the table, key and `row_version` that caused it. The indexer then reads the **current** product from Postgres.

- Duplicates and reordering become harmless.
- Ten changes to one product in a batch become one read and one write.
- Joins happen in SQL rather than in a stream processor.
- **Cost:** extra read load on Postgres. Measure it.

### 6.3 Take the version before reading

Two workers can read at different times and write in the wrong order. Two rules together prevent a lost update.

**Rule 1: the router publishes a dirty message only once the change is visible.** Postgres can stream a commit to Debezium shortly before other sessions can see it (PostgreSQL bug #19733). So before the router publishes, creates a fan-out job or counts affected products, it waits until every transaction in its batch has finished:

- Poll `pg_xact_status(xid)`, each poll in its own `READ COMMITTED` statement on the primary. Wait while it says `in progress`. `committed`, or null for a very old transaction, means go on. `aborted` or an error means the history changed (a restore or failover): stop and alert.
- Debezium reports 32-bit transaction IDs. Widen one with the **signed** 32-bit distance from the current snapshot's xmax. Simply comparing it with xmax can choose the wrong epoch and wrongly report "visible".
- Check every transaction, not only the latest. Transactions can become visible in a different order from their commits.
- Commit the CDC offsets only after the dirty messages are acknowledged.

So a dirty message always refers to a change that every later read will see.

**Rule 2: the indexer takes the version first.** For each batch, in this exact order:

1. Take a version: `SELECT nextval('doc_version_seq')`, committed on its own
2. **Then** read the products, in a separate statement so it gets a newer snapshot
3. Write to OpenSearch with that number, using `version_type: external`

OpenSearch rejects a write whose version is not higher than the stored one. The last change's own re-read takes its version after that change is visible. Any write with a higher version took its number later still, so it also read later and must include the change.

Breaking either rule loses updates. Write tests that prove it for both.

- Read from the primary, never a lagging replica.
- Use one SQL statement to build a document, so its parts agree. If a `REPEATABLE READ` transaction is ever needed, take the version **outside** it: its snapshot is fixed when its first statement starts.
- The sequence keeps `CACHE 1`. Per-session caching would hand out low numbers late.
- If stored versions are ever above the sequence (a Postgres restore, or a crash in a very small window), writes get 409s that look like success. Check for this at startup and in the reconciler, and move the sequence forward.

### 6.4 Deletes are tombstones first

OpenSearch forgets a deleted document's version after a short time (`index.gc_deletes`, 60 seconds by default). A late write after that would bring the product back.

So a delete writes `{ "deleted": true }` with a version. The search alias filters these out, and a cleanup job removes them after 7 days. The cleanup deletes only if the document is unchanged since it was read (`if_seq_no` and `if_primary_term`), so it cannot remove a product that was just recreated.

### 6.5 Big changes use a separate lane

If a change affects more than 500 products, the router creates a fan-out job instead of expanding it inline. The worker pages through product IDs into `dirty.bulk`, saving its position as it goes. The indexer always leaves capacity for `dirty.live`, so renaming a category does not delay a price change.

### 6.6 Handle each bulk result separately

A bulk request can return 200 while individual items failed.

| Item result                | Action                                                                                                              |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| Success                    | Done                                                                                                                |
| 409 version conflict       | Done: something newer is already there                                                                              |
| 429 rejected               | Retry with backoff and jitter, and reduce concurrency                                                               |
| 400 mapping or parse error | Park it in Postgres with the error, then continue                                                                   |
| 5xx or timeout             | Retry                                                                                                               |
| Cluster unreachable        | Pause consuming. **Never park documents because of an outage**                                                      |
| Index not found            | Stop and alert. Automatic index creation is turned off, so a write can never create an index with a guessed mapping |

- Commit Kafka offsets only when every item in the batch is done or parked.
- Concurrency rises slowly while healthy and halves on 429s.
- Parked documents are visible, alerted on and can be retried with one command. A later successful write for the same product clears its entry.

### 6.7 Protect Postgres from the pipeline

A replication slot keeps WAL until Debezium reads it. If Debezium stays down, **the source database can run out of disk**. Set `max_slot_wal_keep_size`, alert on slot lag, and document the recovery: if the slot is lost, recreate it and run a full reindex.

Our setup creates the slot and records that it did. With no stored offset, Debezium silently creates a missing slot, which would hide a gap. So setup refuses to start the connector if a recorded slot is missing.

### 6.8 Reindex without downtime

Each index version (`products_v1`, `products_v2`) has **its own consumer group**.

1. Create the new index with the new mapping.
2. Create its consumer group at the **current** end of both dirty topics, and save those offsets.
3. Backfill all products by ID range, using the same version-then-read path (6.3).
4. Start consuming from the saved offsets until caught up. Nothing is missed, because the offsets are older than every backfill read.
5. Verify: counts, a sampled document comparison and a set of saved queries.
6. Switch the alias in one atomic call.
7. Keep the old index updating for 24 hours as a rollback, then retire it.

- The backfill can stop and resume, and slows down when Postgres or OpenSearch is under pressure.
- Refresh and replicas may be turned off during the backfill. Restore them and wait for green **before** the switch.
- Topic retention must be longer than the backfill plus catch-up time. Check this before starting.
- The first load uses this same path, so configure Debezium to skip its own initial data snapshot.

### 6.9 Reconciliation

- Walk the ID space slowly, build each document from Postgres, and compare it with what OpenSearch holds. Also look for documents with no matching product.
- A difference may only be a change in flight. Check again after longer than the current lag, and count it as drift only if it is still wrong.
- Repair by sending a dirty message. Never write to OpenSearch directly.
- Any drift is a bug signal: record the product, the difference and the likely cause.

## 7. Fault lab

Each scenario is an automated test: load a dataset, run traffic, inject the fault, heal it, wait, then compare **every** document with Postgres.

Durations are configurable. CI uses short ones so it stays usable; published results always use the full durations below.

| #   | Fault                                                   | Expected                                                 |
| --- | ------------------------------------------------------- | -------------------------------------------------------- |
| 1   | Indexer killed mid-batch                                | Work repeats harmlessly                                  |
| 2   | Indexer frozen for 2 minutes, then resumed              | Its stale writes are rejected                            |
| 3   | OpenSearch down for 10 minutes                          | Consumption pauses, nothing is parked, lag drains after  |
| 4   | OpenSearch slow and returning 429s                      | Concurrency drops, no retry storm, live lane still moves |
| 5   | One OpenSearch node lost out of 3                       | Search and indexing continue                             |
| 6   | Debezium down for 10 minutes                            | Slot lag alert fires, then full catch-up                 |
| 7   | Replication slot invalidated                            | Runbook restores convergence through a reindex           |
| 8   | Messages duplicated and shuffled                        | Same final result                                        |
| 9   | Category with 200,000 products renamed under load       | Live freshness stays within target                       |
| 10  | Document that breaks the mapping                        | Parked, others unaffected                                |
| 11  | Delete, then a very late old write                      | Product stays deleted                                    |
| 12  | Reindex during heavy writes, with a crash in the middle | Resumes, switches, no lost update                        |
| 13  | Documents altered or removed directly in OpenSearch     | Reconciler finds and repairs all of them                 |

## 8. Observability

- **Freshness:** time from Postgres commit to searchable, measured with a canary product that is updated and searched for every few seconds
- Lag per topic and consumer group, slot lag in bytes
- Bulk latency, 429 rate, current concurrency, batch size
- Parked documents, drift found and repaired, tombstone count
- Reindex progress and estimated finish

One Grafana dashboard answers: is search fresh, and if not, which stage is behind? Each alert links to an entry in `docs/RUNBOOK.md`.

**Search API when OpenSearch is down:** short timeout, circuit breaker, then a clear 503. Do not fall back to `LIKE` queries on Postgres, which could take down the source of truth as well. Product lookup by ID still works from Postgres.

## 9. Milestones

### M0: Skeleton

- [ ] Docker Compose stack, migrations, data generator, CI
- [ ] `docs/DESIGN.md` with capacity estimates: event rate, document size, topic size, backfill time

### M1: Happy path

- [ ] A row change becomes searchable through Debezium, router and indexer
- [ ] The shared versioning and tombstone module (6.3 and 6.4), because the backfill runs beside live writes
- [ ] Backfill of the full dataset
- [ ] A comparison tool that checks every document against Postgres

### M2: Correctness

- [ ] Bulk error handling, parking, tombstone cleanup, and tests that break each rule in 6.3
- [ ] Property test: random writes with random duplication, reordering and crashes always converge
- [ ] Faults 1, 2, 3, 8, 10, 11 pass
- **Complete and demoable. Tag `v0.1`.**

### M3: Load

- [ ] Two lanes, fan-out jobs, adaptive concurrency
- [ ] Dashboard, alerts, canary
- [ ] Faults 4, 5, 6, 9 pass

### M4: Reindex and reconciliation

- [ ] Full reindex under load with rollback
- [ ] Reconciler
- [ ] Faults 7, 12, 13 pass

### M5: Case study and polish

- [ ] Case study (section 11)
- [ ] README, benchmarks, recorded demo of a reindex under load while OpenSearch loses a node
- [ ] Tag `v1.0`

### Stretch, only after v1.0

Read-your-own-writes tokens, blue-green clusters, cheaper reconciliation with range checksums, a transactional outbox version for comparison.

## 10. Benchmarks

Record hardware, versions, dataset, commit hash and exact command. Report p50, p95 and p99.

**Starting targets.** These are guesses; replace them with measurements.

| Measure                                                          | Target    |
| ---------------------------------------------------------------- | --------- |
| Freshness p95 at 500 row changes/s                               | under 3 s |
| Freshness p95 of the live lane during a 200,000-document fan-out | under 5 s |
| Failed searches during a reindex and switch                      | 0         |
| Differences after any fault scenario                             | 0         |

Also report the extra read load on Postgres, the backfill rate, and the first bottleneck found with how it was fixed.

## 11. Case study: a real class of incident

Recreate the _type_ of OpenSearch problem the owner has fixed in production, in this project's invented domain. **The owner fills this in** before M5:

- Symptom:
- How it was noticed:
- Wrong theories ruled out:
- Root cause:
- Fix:
- How recurrence was prevented:

Then add a switch that turns the fix off, a load test that reproduces the failure, and before-and-after graphs. Describe the technical pattern only: no employer name, data, screenshots, code or internal details.

## 12. Definition of done

- [ ] A stranger can start everything with one command and run any fault scenario with another
- [ ] README has: the problem, a diagram, guarantees and limits, the fault table with results, benchmarks and a demo
- [ ] The owner can explain without notes: why dual writes fail, why the version is taken before the read, why deletes need tombstones, how a reindex misses nothing, and why an outage must not fill the parked list

### Resume bullets to earn

Fill in X and Y from real measurements only.

- Designed a Postgres-to-OpenSearch sync pipeline (Debezium, Kafka) keeping X million documents fresh within Y s at p95, with no divergence across 13 injected failure scenarios.
- Built zero-downtime reindexing of X million documents under live writes, with atomic cutover, rollback and automatic drift repair.
- Isolated bulk updates from live traffic, holding freshness at Y s during a 200,000-document fan-out.

## 13. References

- Debezium PostgreSQL connector documentation
- OpenSearch documentation on the bulk API, external versioning and aliases
- PostgreSQL documentation on logical replication slots
- _Designing Data-Intensive Applications_, chapters on derived data and stream processing

## 14. First prompt for Claude Code

> Read SEARCH_SYNC_SPEC.md fully. You are the orchestrator described in section 2. List anything ambiguous or wrong, and try to find a hole in the versioning argument in 6.3. Then propose a design for M0 only, with the contracts, the task split, which subagent owns what and what can run in parallel. Wait for my go-ahead before writing code or starting subagents.
