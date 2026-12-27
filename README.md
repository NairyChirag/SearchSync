# SearchSync

Keeps an OpenSearch index in step with Postgres, and proves it by breaking every part on purpose.

Many products store their data in Postgres and copy it to OpenSearch so that people can search it. That copy tends to go wrong quietly. One of two writes fails, an old update overwrites a new one, a deleted product comes back, or a mapping change takes search down. This project handles those cases for an invented marketplace of 2,000,000 products, and has a fault lab that compares **every** document with Postgres after each failure.

## How it works

```mermaid
flowchart LR
  W[write API] --> P[(Postgres)]
  P -- WAL --> D[Debezium]
  D -- row changes --> R[router]
  R -- dirty.live --> I[indexer]
  R -- large change --> F[fan-out]
  F -- dirty.bulk --> I
  P -. reads current rows .-> I
  I -- versioned writes --> O[(OpenSearch)]
  O --> S[search API]
  C[reconciler] -- repairs --> I
  X[reindexer] -- new index --> O
```

- **Nothing is written twice by the application.** Changes come from the Postgres write-ahead log.
- **A message only says "product 7 changed".** The indexer reads the current rows, so repeated or shuffled messages do no harm.
- **The version is taken before the read.** A write with a higher version can therefore never hold older data, and OpenSearch refuses the lower one.
- **Large changes have their own lane.** Renaming a category with 200,000 products does not delay a price change.
- **A reindex runs next to live updates**, then one atomic step moves search to the new index.

[docs/DESIGN.md](docs/DESIGN.md) explains why no update is lost.

## What it guarantees

1. **Convergence.** Once writes stop and every part is healthy, OpenSearch matches Postgres exactly. The one exception is a document that OpenSearch refuses, which is listed and raises an alert.
2. **No going backwards.** An old write never replaces a newer one, and a deleted product stays deleted.
3. **Reindexing without downtime**, with a way back.
4. **Visible drift.** Differences are found, counted and repaired.

Search is **eventually consistent**: a change is not searchable at once, not even for the person who made it.

### Limits

- If the replication slot is lost, changes are missed until a full reindex. The pipeline refuses to hide this, and [the runbook](docs/RUNBOOK.md#slotlost) has the steps.
- A consumer that is down for longer than the topics keep messages (24 and 48 hours) needs a reindex too.
- `TRUNCATE` is refused on the domain tables, because it cannot be turned into product changes.
- One Kafka broker and one copy of each message, so a lost broker disk means a reindex.
- The search API returns every product status unless `status` is given. There is no sign-in.

## Try it

Needs Docker with about 6 GB of memory, and Node 24.

```sh
npm ci
docker compose up -d --build --wait     # 500 products; SEED_SCALE=small has 20,000, full 2,000,000

curl -X PATCH localhost:13001/products/7 -H 'content-type: application/json' -d '{"title":"Zanzibar lantern"}'
curl 'localhost:13002/search?q=zanzibar'
```

| What | Where |
| --- | --- |
| Write API, search API | http://127.0.0.1:13001, http://127.0.0.1:13002 |
| Dashboard | http://127.0.0.1:13000 |
| Alerts | http://127.0.0.1:19090/alerts |

```sh
npm run reindex -- build --index=products_v2     # copy everything while updates continue
npm run reindex -- switch --index=products_v2    # check the copy, then move search to it
npm run reindex -- rollback                      # and back
npm run fault -- 3                               # break something; without a number, everything
npm run bench                                    # freshness at 500 changes per second
npm run bench:reads                              # what the pipeline costs Postgres
```

`npm run compare` compares every document. The monitor's canary product changes every few seconds, so stop it first: `docker compose stop monitor`.

## Results

Measured on 27 December 2026 on one desktop: AMD Ryzen 5 5600, Windows 11, everything in Docker on WSL2 with 7.7 GB of memory. One node each of Postgres 18.7, Redpanda 26.3.2, Debezium 3.8.0 and OpenSearch 3.10.1. The dataset has 2 million products, 20,000 sellers and 2,000 categories (`SEED_SCALE=full`).

| Measure | Target | Result | Command, at commit |
| --- | --- | --- | --- |
| Time until a change is searchable, 485 changes/s | p95 under 3 s | p50 0.9 s, p95 1.5 s, p99 1.8 s | `npm run bench -- --no-renames`, c848e26 |
| The same with renames mixed in, 429 to 442 changes/s, two runs | p95 under 3 s | **missed**: p50 1.7 s, p95 3.1 and 3.6 s, p99 4.4 and 4.7 s | `npm run bench`, c848e26 and 83f48b8 |
| The same while the largest category (197,000 products) is renamed again and again, 50 changes/s | p95 under 5 s | p50 1.9 s, p95 3.3 s, p99 3.8 s | `npm run fault -- 9 --full`, b712682 |
| Reindex and switch, 92 changes/s | 0 failed searches | 0 of 5,299 failed. Copied 16,400 products/s, switched after 194 s, freshness p95 2.9 s | `npm run bench -- --rate=100 --reindex`, 6dd0d64 |
| Reindex under load, 500 changes/s | it finishes | **missed**: the new index was built in 215 s (9,300 products/s), but the changes that came in meanwhile were still piling up 7 minutes later, so I stopped it | `npm run bench -- --reindex`, b712682 |
| Differences after a fault, over all 2 million products | 0 | 0 | see below |
| Copying 2 million products into a new index, no other writes | | 82 s, 24,000 products/s | `docker compose up`, c9f718a |

`npm run bench` ran with `OPENSEARCH_HEAP=2g OPENSEARCH_MEMORY=3g`, except for the unfinished reindex. That one and everything else had the default heap of 1 GB. With renames, 1 in 100 changes renames a category and 2 in 100 rename a seller, which causes about 8,000 document writes per second.

### Faults

`npm run fault -- --full`. Every run ends by comparing all products with Postgres. All of them used the full dataset except fault 5, because three OpenSearch nodes and 2 million products do not fit in this memory. Random writes continue during the faults, except in 11 and 13.

| | Fault | Length | Differences after recovery |
| --- | --- | --- | --- |
| 1 | Indexer killed again and again | 2 min | 0 |
| 2 | Indexer frozen, replaced, then resumed | 2 min | 0 |
| 3 | OpenSearch down | 10 min | 0 |
| 4 | OpenSearch slow, and refusing 70% of requests | 5 min | 0 |
| 5 | One of three OpenSearch nodes killed, with 20,000 products | 5 min | 0. 1 of 11,724 searches failed, 149 ms after the kill |
| 6 | Debezium down | 10 min | 0, caught up and compared in 6.5 min |
| 7 | Replication slot lost | | 0, after the steps in the runbook |
| 8 | 420,000 old messages sent again in random order | 1 min | 0 |
| 9 | Largest category renamed under load | 2 min | 0 |
| 10 | Document that breaks the mapping | | 1 until it was fixed, then 0 |
| 11 | Delete, then a very late old write | 3 min | 0 |
| 12 | Reindex under load, killed in the middle | | 0 |
| 13 | 40 documents changed or deleted directly in OpenSearch | | 0, all 40 found |
| 14 | Redpanda killed under load | 1 min | 0 |

Faults 1, 2, 3, 6, 7, 10, 11 and 14 ran at c9f718a, fault 5 at 6dd0d64, fault 8 at c28c701, the others at b712682.

### What it costs Postgres

The indexer reads every changed product again, so the pipeline puts extra load on the source database. `npm run bench:reads -- --seconds=30` aims for the same 500 changes/s without the pipeline, with it, and during a pass of the reconciler, and reached 435 to 500. It includes the time to catch up afterwards.

| CPU time of Postgres for each change | No pipeline | With it | And the reconciler |
| --- | --- | --- | --- |
| Without renames, two runs | 0.61 and 0.60 ms | 0.89 and 0.86 ms | 0.99 and 0.99 ms |
| With renames, one run | 0.74 ms | 2.97 ms | 2.91 ms |

- Without renames, the pipeline adds about 45% to what the writes cost. For each change, Postgres reads 43 pages of 8 kB instead of 27, nearly all of them already in its memory. In total it used 0.3 to 0.4 of a CPU core.
- With renames it needs four times the CPU of the writes alone, about 1.1 cores, because one rename means reading all of its products.
- The reconciler reads at its own pace, whatever the number of changes.

This includes Debezium reading the WAL. The first run was at commit 8d533da, the others at 24d5c43, with 2 million products and a 2 GB OpenSearch heap.

### What broke first

With 70% of its requests refused, the indexer wrote about 150 products per second while 180 arrived, so a change could take longer than 2 minutes. Its two live requests were often both waiting for their next try while OpenSearch had room. Reading further ahead fixed it: in the same test, half of the changes were then searchable within 9 s and the slowest took 45 s. One request that is refused many times in a row could still hold up everything behind it, and a CI run measured 63 s. Shorter waits between tries brought the slowest change down to 25 s, measured with 20,000 products. [Decision 18](docs/DECISIONS.md) has the details.

The next limit is OpenSearch itself. While two indexes are kept up to date, it uses more than 4 of the 6 cores, and the renames in the benchmark ask for more document writes than that. Live changes still go first, and the large renames wait.

The renames are also what keeps the delay above its target: without them the p95 is 1.5 s, with them over 3 s.

With the default heap, 2 of 4,825 searches failed during the reindex. They took longer than the search API's limit of 1 s, because OpenSearch paused to free memory. With twice the heap none failed. In one of the two benchmarks with renames, 1 of 1,473 searches did.

## Tests

```sh
npm test                    # unit tests
npm run test:integration    # real Postgres, Redpanda and OpenSearch, in containers
npm run test:alerts         # the alert rules, against made-up metrics
```

One test applies random writes with duplicated, reordered, delayed and crashed work, and checks that the result always converges. CI runs all of this and the fault lab with short durations.

## Documents

- [Design](docs/DESIGN.md): the path of a change, and how large things get
- [Decisions](docs/DECISIONS.md): what was chosen, and why
- [Experiments](docs/EXPERIMENTS.md): what was measured before relying on it
- [Runbook](docs/RUNBOOK.md): one entry for each alert
- [Spec](SEARCH_SYNC_SPEC.md): what was asked for

Postgres 18, Debezium 3.8, Redpanda, OpenSearch 3.10, and TypeScript on Node 24.
