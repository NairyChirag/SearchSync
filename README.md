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
