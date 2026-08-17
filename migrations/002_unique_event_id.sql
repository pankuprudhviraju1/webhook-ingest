-- The provider may deliver the same event concurrently. Postgres is the
-- authority for deduplication, so event_id must be unique at the database.
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_event_id ON events (event_id);
