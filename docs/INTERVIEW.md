# Interview questions

Likely questions, without answers. The quiz happens once, when development is finished.

## Foundations
- Why can the app not simply write to Postgres and OpenSearch?
- How does reading the WAL compare with a transactional outbox? When would you choose the outbox?
- What does "eventually consistent" mean for someone using this search?
- Why does a message carry only a product ID?

## Correctness
- Why is the version taken before the read, and not after?
- A change's message has arrived. Why might a query on the primary still not see that change?
- How could an update be lost if the indexer simply re-read when the row looked old?
- Why must the version not be taken inside the `REPEATABLE READ` transaction that reads the product?
- What would break if the version sequence had `CACHE 100`?
- Why is a 409 from OpenSearch treated as success? When would that be wrong?
- Debezium gives a 32-bit transaction ID. What goes wrong if you widen it carelessly?
- Why do deletes need tombstones?

## Operations
- What happens to Postgres if Debezium stays down for a day?
- The replication slot is gone. What was lost, and how do you recover?
- Why is the slot created after the first data load?
- Why turn off automatic index creation?
- What limits this design first as the write rate grows?

## Data model
- Why is deleting a category that is in use refused?
- Which indexes does fan-out need, and why in that column order?
- Why do only `seller` and `category` have a full replica identity?
