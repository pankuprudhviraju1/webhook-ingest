# Solution

## What was broken

Deduplication used `SELECT` followed by `INSERT`. Two deliveries could both
observe that an event was absent, then each insert it and increment the account
totals. `event_id` also had a non-unique index, so Postgres could not enforce the
invariant. In addition, the event, call, and aggregate were written in three
independent statements: a failure between them left partial state that a retry
could count incorrectly.

Recording goroutines reused the HTTP request context. The handler returning a
200 cancels that context, so the later database update often failed; its error
was discarded. Those goroutines were not drained on shutdown, and unfinished
work was not recovered after a restart. Finally, cache writes lacked the mutex
used by reads, which caused races (and potentially concurrent-map panics), and
the cache restarted empty even though Postgres held the durable totals.

## Design choices

Postgres is now the idempotency authority. A unique index on `events.event_id`
and `INSERT ... ON CONFLICT DO NOTHING` make the decision atomic across all
instances. When the insert wins, the event, call upsert, and aggregate increment
commit in one transaction; when it loses, nothing is counted. This is preferable
to Redis `SETNX`: Redis would introduce a second consistency boundary and could
either suppress a retry after a failed database write or expire too early. The
migration removes historic duplicate events and rebuilds aggregates from the
unique calls table.

Recording work is detached from the request context, logs failures with the call
identifier (and the event identifier when available), drains during graceful
shutdown, and retries unprocessed call rows at startup. Cache writes are
synchronized; stats reads use Postgres as their correctness source and refresh
the cache, so restarts and multiple service instances cannot return stale local
totals.

The startup retry is intentionally small: the placeholder database update is
idempotent, but multiple instances may repeat the simulated recording work, and
a process can still die while doing it. Real recording processing should use a
transactional outbox and a durable queue with leases/retries rather than an
in-process goroutine.

## At 10,000 webhooks/second

I would acknowledge only after durably appending the event, then move call
projection, aggregation, and recording work to partitioned consumers (for
example Kafka partitions keyed by account/call). I would batch database writes,
partition the event table, pool connections carefully, add bounded worker queues
with backpressure, and use an outbox/checkpoint so consumption is restartable.
Redis could serve the stats read model, rebuilt from Postgres or the event log.
I would also add queue-lag, duplicate-rate, transaction-latency, and failed-work
metrics plus dead-letter handling and load/failure tests.
