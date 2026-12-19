# Architecture notes

## Diagram
```mermaid
flowchart LR
    SIM[Device simulator<br/>buffer + replay] -- "HTTP POST /events (batch)" --> API[FastAPI API]
    API -- "validate, dedupe by event_id<br/>status=pending" --> DB[(PostgreSQL / SQLite)]
    W[Worker process] -- "claim pending<br/>SKIP LOCKED" --> DB
    W -- "evaluate rules,<br/>open/update incident,<br/>write audit + outbox" --> DB
    W -- "silence check every 5s" --> DB
    W -- "webhook + retry/backoff" --> N[Notification service]
    API -- "SSE /stream (polls DB 1s)" --> UI[Dashboard in browser]
    UI -- "REST: ack, resolve, rules" --> API
```
Data path: device -> API (ack fast) -> DB (durable queue) -> worker -> incidents/outbox -> SSE -> dashboard.

## Key decisions
| Decision | Why | Alternative considered |
|---|---|---|
| **HTTP batch POST** from devices | simplest, works through firewalls, batches map naturally to "reconnect burst", easy to test with curl | MQTT (the real IoT standard, but needs a broker and more setup); WebSocket (stateful, harder to retry) |
| **DB as the queue** (`status` column + `FOR UPDATE SKIP LOCKED`) | one system to run and reason about; event + queue entry are saved atomically, so "accepted but processing fails" cannot lose an event | Redis/Kafka/RabbitMQ: better throughput, but extra moving parts and a dual-write problem |
| **Postgres** (SQLite fallback for local) | real concurrency, partial unique indexes, SKIP LOCKED | MongoDB, TimescaleDB (good for time-series at scale) |
| **SSE** instead of WebSocket | updates are server->client only; the browser auto-reconnects; plain HTTP | WebSocket if we needed bidirectional |
| **Plain HTML/JS dashboard** | no build step, easy for a reviewer to run | React (better for a larger UI) |
| **Outbox table for notifications** | incident creation never depends on the external service | calling the webhook inline (a slow/down service would block incidents) |

## Delivery guarantees
- **Device -> platform: at-least-once.** The device keeps events until the API confirms; it retries with the same `event_id`.
- **Storage: effectively once.** `event_id` is the primary key, so a duplicate insert fails and is reported as `duplicates`.
- **Processing: at-least-once, idempotent.** If a worker dies, events stuck in `processing` for >60s go back to `pending`.
  Re-processing is safe: incident linking is keyed on (incident, event), and the one-active-incident constraint prevents duplicates.
  Failed processing is retried up to 5 times, then marked `failed` with the error stored.
- **Notifications: at-least-once** (a crash between sending and marking `sent` can send twice). Retry with exponential backoff, 6 attempts, then `failed`.

## How each failure case is handled
| Failure | Behaviour |
|---|---|
| Same event delivered twice | PK conflict -> counted as duplicate, stored once |
| Event accepted, processing fails | it is already durable as `pending`; retried up to 5x; error visible in `events.last_error` and `/stats` |
| Worker/app restarts | nothing is held in memory; pending events resume, stuck `processing` events are recovered after 60s |
| Notification service down | incident still opens; outbox row retries with backoff; status shown in dashboard and `/stats` |
| Device offline for minutes, then burst | batch accepted (max 1000/request); out-of-order is fine (`last_event_ts` only moves forward; `last_seen` is server time) |
| Burst > processing capacity | API only inserts rows (fast, returns 202); backlog grows in `pending` and is visible as *Queue backlog*; worker drains it. Add workers to scale |
| Malformed payload | rejected per event with a reason, rest of batch kept, logged |
| Browser loses connection | banner shown, last data stays visible, actions disabled; EventSource reconnects and the page refetches state |
| Database down | `/health` returns 503; worker and stream log the error and retry; devices keep buffering |

## Incident de-duplication
A partial unique index allows only one **unresolved** incident per (rule, device). Repeated matches attach to it
(`event_count` grows). This holds even with several workers racing. After *resolve*, the next match opens a new incident.

## Observability
Structured logs (ingest / worker / rules / notifier), `/health`, `/stats` (queue backlog, incidents by state, events/min,
notification outcomes), and a `rule_evaluations` audit table: every rule check on every event stores matched yes/no and the
reason, so "why was / wasn't an incident created?" has an answer (`GET /events/{id}/evaluations`, incident detail panel).

## Known limitations (honest list)
- No authentication or per-device keys (a real deployment needs device tokens/mTLS and operator login with roles).
- The SSE endpoint polls the DB every second per connected client; fine for a few operators, not for hundreds
  (use Postgres LISTEN/NOTIFY or Redis pub/sub).
- "Appropriate operator" routing is a single webhook; no operator/on-call model yet.
- Silence rules need the worker running; threshold rules look at single readings only (no windows/averages).
- Events are stored forever (no retention/partitioning). No rate limiting on the API.
- Late events from a device evaluate threshold rules normally but cannot "un-fire" a silence incident.
- SQLite is for local demo only; run Postgres for concurrency.

## Deployment, monitoring, scaling (for a real client)
- **Deploy:** containers (API, worker) behind a load balancer with TLS; managed PostgreSQL (RDS / Cloud SQL) with backups
  and a read replica for dashboards; run migrations with Alembic instead of `create_all`. Secrets via a secret manager.
- **Scale:** API is stateless -> add instances. Workers scale horizontally because of `SKIP LOCKED`. Partition `events` by
  time and add retention. If ingestion outgrows Postgres, put Kafka/Redpanda/MQTT in front and keep the same worker logic.
- **Monitor:** scrape `/health` and `/stats` (export as Prometheus metrics); alert on queue backlog age, `failed` events,
  failed notifications, worker heartbeat, DB connections. Ship logs to a central store (Loki/ELK/CloudWatch).
- **Harden:** device auth, per-device rate limits, request size limits, dead-letter review UI for `failed` events,
  on-call/escalation model for notifications.
