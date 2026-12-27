# Design

`SEARCH_SYNC_SPEC.md` says what the system must do, and `docs/DECISIONS.md` says why it is built this way. This file describes how the parts fit together and how big things get.

## The path of a change

1. A transaction commits in Postgres. A trigger has stamped each changed row with a `row_version`.
2. Debezium reads the commit from the WAL and writes one event per row to that table's `cdc.public.*` topic.
3. The router reads the events and waits until their transactions are visible on the primary. Then it works out which products are affected and publishes one dirty message for each.
4. The indexer collects a batch of dirty messages and removes duplicates. It takes a version, **then** reads the products, then writes them to OpenSearch with that version.
5. OpenSearch rejects any write that is not newer than what it has. After the next refresh the change is searchable.

Search is eventually consistent: there is always a short delay between steps 1 and 5.

## Why no update is lost

Suppose change C is the last change to a product.

- C's dirty message is published only after C is visible (step 3).
- The indexer takes version V after receiving that message, and reads after taking V. So write V includes C.
- Any write with a version above V took its version later, so it also read later, and includes C too.
- Any write with a version below V is replaced by V, or rejected if it arrives afterwards.

So the document that remains includes C. This holds for deletes as well, because a deleted product is written as a tombstone with a version.

It depends on two more things. Offsets are committed only after the work is done, so a crash repeats messages instead of losing them. And everything reads from the primary.

## Topics

| Topic | Key | Partitions | Retention |
| --- | --- | --- | --- |
| `cdc.public.seller`, `cdc.public.category` | row key | 3 | 24 h |
| `cdc.public.product`, `cdc.public.product_category` | row key | 6 | 24 h |
| `dirty.live`, `dirty.bulk` | product ID | 12 | 48 h |

Using the product ID as the key puts repeated changes to a product in the same partition, so they usually land in one batch and become one read and one write. Correctness does not depend on it.

## Capacity

### Measured

Sizes are averages over the 20,000 products of the `small` dataset. The load is one run of the `full` dataset with other containers running, on an AMD Ryzen 5 5600 with 7.7 GB given to WSL2.

| What | Value |
| --- | --- |
| Search document, as JSON | 739 bytes (largest 948) |
| Product change event | 1,050 bytes |
| Dirty message | 208 bytes |
| Full dataset in Postgres | 1.6 GB, with 2,000,000 products and 3,180,217 category links |
| Loading the full dataset | 133 s |
| Copying it into a new index | 82 s, or 24,000 products per second, with no other writes |
| Index of the full dataset | 2.3 GB, a third of it documents that were replaced and not yet merged away |
| Comparing every document with Postgres | 50 s |
| One pass of the reconciler, which is slow on purpose | about 17 minutes |

The change event size combines a real Debezium envelope with generated product rows.

### Calculated

At the target of 500 row changes per second, if all of them are product changes and each makes one product dirty:

| What | Rate | Kept on disk |
| --- | --- | --- |
| Change events | 0.5 MB/s | 45 GB for 24 h |
| Dirty messages | 0.1 MB/s | 18 GB for 48 h |

This is before compression, and only if the load runs all day. Benchmark runs are short, so a development machine needs far less.

| What | Size |
| --- | --- |
| All documents as JSON, before indexing | 1.5 GB per index, and double that during a reindex |
| Renaming the largest category | 200,000 dirty messages, 42 MB |

## Protecting Postgres

A replication slot keeps WAL until Debezium has read it. `max_slot_wal_keep_size` is 8 GB, which limits the damage: past that, Postgres gives up the slot instead of filling the disk. We then need a full reindex, but the source database stays up.
