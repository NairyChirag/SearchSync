# Experiments

Checks made before building, to test the assumptions in the spec. Run on 27 December 2026.

**Machine:** AMD Ryzen 5 5600 (6 cores), 16 GB RAM, Windows 11, Docker 29.3 in WSL2 with 7.7 GB.
**Versions:** PostgreSQL 18.7, OpenSearch 3.10.1, Debezium 3.8.0.Final, Redpanda 26.3.2.
**Scripts:** `experiments/visibility`. The rates depend on the machine; what matters is whether something happens at all.

## A change can arrive before it is visible

A client streamed the logical replication slot. On every commit message it read the row at once in a new `READ COMMITTED` statement, then waited for the transaction to become visible and read again.

| Setup | Commits checked | Stale first reads |
| --- | --- | --- |
| No standby, 4 clients at 1,000/s, two runs | 19,903 and 19,573 | 1 and 0 |
| No standby, 8 clients flat out, two runs | 33,380 and 26,686 | 58 and 451 |
| No standby, 64 clients | 3,450 | 22 |
| Healthy synchronous standby, two runs | 7,627 and 7,263 | 7,591 and 7,240 |
| Synchronous standby, `remote_apply`, 50 ms delay, two runs | 4,676 and 4,680 | all |

Two other runs without a standby saw none: 200 clients, with only 279 commits checked, and a run where the client had fallen far behind.

**After waiting for visibility:** 0 stale reads in 195,867 commits. That includes 19,164 deletes whose row was still visible when the delete arrived.

The median wait with a synchronous standby was 1.5 to 4 ms. With no standby connected, commits stayed invisible for about 115 seconds although they had already been streamed, so the wait needs a timeout.

This run waited with `pg_visible_in_snapshot`. It also showed that function returning true for an aborted transaction, which is one reason the project uses `pg_xact_status` instead.

## The original version rule loses updates

With the commit held invisible on purpose, and real OpenSearch as the store:

| Order | Result, 3 runs each |
| --- | --- |
| Take a version, read, re-read if the row looks old | Diverged 3 of 3: search kept the old price for good |
| Wait until visible, take a version, read | Converged 3 of 3 |

## Where the version is taken

`SELECT nextval(...)` as the first statement of a `REPEATABLE READ` transaction fixes the snapshot. A change committed after it was missing from the later read. Taken on its own before the read, the change was there.

## OpenSearch

- A bulk write to a missing index creates it by default. With `action.auto_create_index=false`, the response is still HTTP 200, and the item fails with 404 `index_not_found_exception`.
- A write with an equal or lower external version fails with an item-level 409, also inside an HTTP 200.
- A real delete forgets its version. With `index.gc_deletes` set to 2 seconds, a stale write was rejected at first, but about 8 seconds later it brought the document back.

## Debezium and a missing slot

- **With a stored offset:** the task goes to `FAILED`, but the connector still says `RUNNING`. Monitor the task.
- **Without a stored offset:** Debezium creates a new slot, stays `RUNNING`, and the changes in between are lost silently.
- `source.txId` is the top-level transaction ID, also for changes made inside a savepoint.
