-- The provider may deliver the same event concurrently. Postgres is the
-- authority for deduplication, so event_id must be unique at the database.
BEGIN;

-- Keep the oldest raw delivery if this migration is applied to affected data.
DELETE FROM events newer
USING events older
WHERE newer.event_id = older.event_id
  AND newer.id > older.id;

CREATE UNIQUE INDEX IF NOT EXISTS uq_events_event_id ON events (event_id);

-- Repair aggregates that may already have drifted. calls.call_id is unique, so
-- it is the durable source of truth for the number and duration of calls.
DELETE FROM account_stats;
INSERT INTO account_stats (account_id, call_count, total_duration_sec)
SELECT account_id, count(*), coalesce(sum(duration_sec), 0)
FROM calls
GROUP BY account_id;

COMMIT;
