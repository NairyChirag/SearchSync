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
```

`npm run compare` compares every document. The monitor's canary product changes every few seconds, so stop it first: `docker compose stop monitor`.

## Results

Measured on 27 December 2026 on one desktop: AMD Ryzen 5 5600, Windows 11, everything in Docker on WSL2 with 7.7 GB of memory. One node each of Postgres 18.7, Redpanda 26.3.2, Debezium 3.8.0 and OpenSearch 3.10.1. The dataset has 2 million products, 20,000 sellers and 2,000 categories (`SEED_SCALE=full`).

| Measure | Target | Result | Command, at commit |
| --- | --- | --- | --- |
| Time until a change is searchable, 453 changes/s | p95 under 3 s | **missed**: p50 2.1 s, p95 3.7 s, p99 4.6 s | `npm run bench`, b712682 |
| The same while the largest category (197,000 products) is renamed again and again, 50 changes/s | p95 under 5 s | p50 1.9 s, p95 3.3 s, p99 3.8 s | `npm run fault -- 9 --full`, b712682 |
| Reindex and switch, 90 changes/s | 0 failed searches | **missed**: 2 of 4,825 failed. Copied 14,700 products/s, switched after 3 min, freshness p95 3.1 s | `npm run bench -- --rate=100 --reindex`, adb6cae |
| Reindex under load, 500 changes/s | it finishes | **missed**: the new index was built in 215 s (9,300 products/s), but the changes that came in meanwhile were still piling up 7 minutes later, so I stopped it | `npm run bench -- --reindex`, b712682 |
| Differences after a fault, over all 2 million products | 0 | 0 | see below |
| Copying 2 million products into a new index, no other writes | | 82 s, 24,000 products/s | `docker compose up`, c9f718a |

In the first row, 1 in 100 changes renames a category and 2 in 100 rename a seller, so the 453 changes caused about 8,000 document writes per second. The benchmark aimed for 500 changes per second and reached 453.

### Faults

`npm run fault -- --full`. Every run ends by comparing all products with Postgres. Random writes continue during the faults, except in 11 and 13.

| | Fault | Length | Differences after recovery |
| --- | --- | --- | --- |
| 1 | Indexer killed again and again | 2 min | 0 |
| 2 | Indexer frozen, replaced, then resumed | 2 min | 0 |
| 3 | OpenSearch down | 10 min | 0 |
| 4 | OpenSearch slow, and refusing 70% of requests | 5 min | 0 |
| 5 | One of three OpenSearch nodes lost | | not run yet |
| 6 | Debezium down | 10 min | 0, caught up and compared in 6.5 min |
| 7 | Replication slot lost | | 0, after the steps in the runbook |
| 8 | 420,000 old messages sent again in random order | 1 min | 0 |
| 9 | Largest category renamed under load | 2 min | 0 |
| 10 | Document that breaks the mapping | | 1 until it was fixed, then 0 |
| 11 | Delete, then a very late old write | 3 min | 0 |
| 12 | Reindex under load, killed in the middle | | 0 |
| 13 | 40 documents changed or deleted directly in OpenSearch | | 0, all 40 found |
| 14 | Redpanda killed under load | 1 min | 0 |

Faults 1, 2, 3, 6, 7, 10, 11 and 14 ran at c9f718a, fault 8 at c28c701, the others at b712682.

### What broke first

With 70% of its requests refused, the indexer wrote about 150 products per second while 180 arrived, so a change could take longer than 2 minutes. Its two live requests were often both waiting for their next try while OpenSearch had room. Reading further ahead fixed it: in the same test, half of the changes are now searchable within 9 s and the slowest took 45 s. [Decision 18](docs/DECISIONS.md) has the details.

The next limit is OpenSearch itself. While two indexes are kept up to date, it uses more than 4 of the 6 cores, and the renames in the benchmark ask for more document writes than that. Live changes still go first, and the large renames wait.

The 2 failed searches took longer than the search API's limit of 1 s. Both happened while OpenSearch paused for more than a second to free memory, during the copy and not at the switch. It has a small heap here. More memory or a lower `--max-rate` should help, but neither has been measured yet.

## Tests

```sh
npm test                    # unit tests
npm run test:integration    # real Postgres, Redpanda and OpenSearch, in containers
```

One test applies random writes with duplicated, reordered, delayed and crashed work, and checks that the result always converges. CI runs all of this and the fault lab with short durations.

## Documents

- [Design](docs/DESIGN.md): the path of a change, and how large things get
- [Decisions](docs/DECISIONS.md): what was chosen, and why
- [Experiments](docs/EXPERIMENTS.md): what was measured before relying on it
- [Runbook](docs/RUNBOOK.md): one entry for each alert
- [Spec](SEARCH_SYNC_SPEC.md): what was asked for

Postgres 18, Debezium 3.8, Redpanda, OpenSearch 3.10, and TypeScript on Node 24.
