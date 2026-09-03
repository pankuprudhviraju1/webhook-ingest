# Idempotent Webhook Ingestion Service

A production-minded Go service that fixes duplicate delivery, partial-write, background-work, restart, and cache-consistency failures in an at-least-once call-webhook pipeline.

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-source%20of%20truth-4169E1?logo=postgresql&logoColor=white) ![Redis](https://img.shields.io/badge/Redis-connected-DC382D?logo=redis&logoColor=white)

## What was fixed

- Atomic idempotency with a unique `event_id` constraint and `INSERT ... ON CONFLICT DO NOTHING`
- One transaction for the event, call upsert, and account aggregate
- Background recording work detached from the request context
- Logged processing failures, graceful draining, and restart recovery
- Synchronized cache writes and PostgreSQL-backed stats correctness
- Regression coverage for the failure modes

The full investigation and trade-offs are documented in [SOLUTION.md](SOLUTION.md).

## Run locally

```bash
git clone https://github.com/pankuprudhviraju1/webhook-ingest.git
cd webhook-ingest
docker compose up -d --build
curl localhost:8080/healthz
go test ./...
```

Use `make reset` to rebuild the local Postgres and Redis volumes from scratch. Ports are configurable through `.env.example`.

## API

### `POST /webhooks/calls`

```json
{
  "event_id": "evt_01H8XK2M9P",
  "call_id": "call_9f2ab31c",
  "account_id": "acc_123",
  "status": "completed",
  "duration_sec": 143,
  "recording_url": "https://recordings.example.com/9f2ab31c.wav",
  "occurred_at": "2026-08-13T09:12:00Z"
}
```

`status` is one of `completed`, `failed`, or `no_answer`.

### `GET /accounts/{account_id}/stats`

Returns the durable per-account call aggregate.

### `GET /healthz`

Readiness check for the service.

## Layout

```text
cmd/server/           process entrypoint and wiring
internal/config/      environment configuration
internal/store/       PostgreSQL repository and transactions
internal/stats/       synchronized cache
internal/ingest/      idempotent ingestion and background processing
internal/httpapi/     routes and handlers
internal/redisclient/ Redis connection
internal/testutil/    shared test setup
migrations/           database invariants and schema changes
```

## Scaling direction

At 10,000 webhooks/second, durably append before acknowledgement, partition consumers by account/call, batch database work, and move recording processing to a durable queue with leases, retries, dead-letter handling, and queue-lag metrics.