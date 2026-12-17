# Kafka order pipeline

An event-driven order pipeline in **Python (FastAPI) + Apache Kafka + React (TypeScript)**.
It focuses on the parts that are easy to get wrong in event-driven systems:

- **Idempotent consumer.** A dedupe table in the same DB transaction as the business change
  makes Kafka's at-least-once delivery effectively-once.
- **Non-blocking retries.** A delayed retry topic with exponential backoff; new orders keep
  flowing while a failed one waits.
- **Dead-letter topic** for poison messages and exhausted retries, with one-click **replay**.
- **Eventual consistency, made visible.** The API answers `202 Accepted`. The outcome arrives
  later on a status topic and is pushed to the browser over Server-Sent Events. The API's
  read model is rebuilt from Kafka alone and copes with out-of-order events.

![Dashboard: confirmed, rejected, duplicate-skipped and dead-lettered orders, with the DLQ panel](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    UI[React UI] -- POST /api/orders --> API[FastAPI]
    API -- OrderPlaced --> O[(orders)]
    O --> W[Worker<br/>consumer group]
    W -- transient error --> R[(orders.retry<br/>retry_at header)]
    R --> W
    W -- permanent error /<br/>out of retries --> D[(orders.dlq)]
    W -- confirmed / rejected /<br/>retrying --> S[(orders.status<br/>compacted)]
    W <--> DB[(SQLite<br/>inventory, orders,<br/>processed_events)]
    O & S & D --> RM[API read model]
    RM -- SSE snapshots --> UI
    UI -- replay --> API
    API -- re-publish --> O
```

| Topic | Key | What's on it |
|---|---|---|
| `orders` | order_id | `OrderPlaced` events from the API (and DLQ replays) |
| `orders.retry` | order_id | the same bytes plus `attempt`, `retry_at`, `last_error` headers |
| `orders.dlq` | order_id | the original bytes, untouched, plus `error`, `error_type`, `attempts`, origin headers |
| `orders.status` | order_id | `StatusEvent`s from the worker. Compacted, so the latest status per order is always kept |

**One message through the worker** (`backend/src/orderpipe/worker.py`):

1. If it comes from `orders.retry` and its `retry_at` is in the future: pause *that partition*,
   seek back to the message and carry on with everything else. Resume once it's due.
2. `process()` (`processor.py`, no Kafka in it) parses the event. It checks `processed_events`
   for its `event_id`, then in one `BEGIN IMMEDIATE` transaction checks stock, charges the
   (fake) payment provider, decrements stock, inserts the order and records the `event_id`.
3. Outcome:
   - success or business rejection goes to `orders.status`
   - `TransientError` goes to `orders.retry` with exponential backoff (2s, 4s, 8s … capped at 30s)
   - `PermanentError`, or the 4th failed attempt, goes to `orders.dlq`
4. Wait for the broker to ack that write, **then** commit the consumer offset.

A crash anywhere before step 4 means Kafka redelivers the message, and step 2 recognises the
`event_id` and changes nothing. It re-sends the *stored* outcome, so a status message lost
in the crash still arrives.

## Run it

Needs Python via [uv](https://docs.astral.sh/uv/), Node 20+, a JDK 17+ and
[Apache Kafka 4.x](https://kafka.apache.org/downloads) (KRaft mode, no ZooKeeper).

### Windows (one command)

Developed on Windows without Docker or WSL. Kafka runs natively from its `bin\windows`
scripts. The script expects a JDK at `D:\Tools\jdk-21` and Kafka at `D:\Tools\kafka`;
set `JAVA_HOME` / `KAFKA_HOME` to use other paths.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\dev.ps1
```

It starts Kafka in its own window (if nothing listens on :9092), builds the UI, creates the
topics, runs the worker and serves everything on **http://localhost:8000**.
Ctrl+C stops the API and worker; close the Kafka window to stop the broker.

> Apache Kafka doesn't officially support Windows for production. Here it's only the local
> dev broker, and it ran the whole test suite without problems.

### Linux / macOS / WSL

```sh
export KAFKA_HOME=~/kafka_2.13-4.4.0          # extracted Kafka download
./scripts/kafka.sh                            # terminal 1: broker (formats storage on first run)
cd backend && uv run orderpipe-worker         # terminal 2: worker (creates topics)
cd backend && uv run orderpipe-api            # terminal 3: API on :8000
cd frontend && npm ci && npm run dev          # terminal 4: UI on :5173 (proxies /api)
```

### Things to try (about 2 minutes)

Each button on the left sends the order through a different path:

| Button | What you'll see |
|---|---|
| **Happy path** | Placed, then Confirmed (attempt 1). Stock goes down. |
| **Duplicate** | The same event is published twice. It's confirmed once with a `+1 dup` badge, and stock moves once. |
| **Flaky payment** | Fails twice. Retrying, with a countdown (2s, then 4s), then Confirmed on attempt 3. |
| **Payment down** | Fails 4 times and lands in the DLQ. Press **Replay**: one more failure, then Confirmed on attempt 6. |
| **Poison message** | Truncated JSON. Straight to the DLQ (`PermanentError`), no retries. Replaying it fails again, as it should. |
| Qty above stock | A business **rejection** (`out of stock`), not an error. It isn't retried. |

Also worth trying:
- **Scale out:** run a second `uv run orderpipe-worker`. The group rebalances and each worker
  logs its partitions (`assigned orders[2], orders.retry[2]`).
- **Rebuild the read model:** restart the API. It replays the topics from the start and shows
  the same state, without touching the worker's database.
- **Reset everything:** stop all processes, then delete `.kafka/` and `backend/orderpipe.db`.

## Tests

```sh
cd backend
uv run pytest -m "not integration"   # 27 unit tests, no broker needed
uv run pytest                        # + 7 integration tests against Kafka on localhost:9092
cd ../frontend && npm test           # 4 vitest tests
```

- **Unit:** idempotency (same event twice, two stores racing on one DB), rollback on transient
  failure, permanent vs transient routing, backoff, and DLQ-replay budgets. The read model gets
  out-of-order events, stale retries after a final state, and a re-sent outcome repairing a
  lost one.
- **Integration (real Kafka):** every scenario above end to end through the API, a waiting
  retry not blocking new orders, and a worker **crashing after the DB commit but before the
  offset commit**. The next worker gets the redelivery and skips it. Each run uses its own
  topic prefix and deletes its topics afterwards.

## Design decisions and trade-offs

- **Dedupe table, not Kafka transactions.** Kafka's exactly-once only covers Kafka-to-Kafka.
  The side effect here is a database write (and a payment), so the idempotency key has to
  live next to that data. `processed_events` is written in the same transaction as the stock change.
- **Payment idempotency key = `event_id`.** The charge happens inside the DB transaction.
  If the process dies after charging but before committing, the retry charges again with
  the same key, and the provider returns the first charge (the fake one does exactly that).
  Real providers such as Stripe work this way.
- **Retry topic instead of sleeping in the consumer.** Sleeping blocks the partition and can
  exceed `max.poll.interval.ms`. Pausing only the retry partition keeps `orders` flowing.
  Cost: one retry topic holds every delay, so a short-delay message can wait behind a long one
  (bounded by the 30s cap). Production setups often use one topic per delay tier.
- **Retries break per-key ordering.** A retried order can finish after a newer one. That's fine
  here, because each order is its own aggregate with one event. It wouldn't be fine for, say,
  "update address" events on the same customer.
- **Status topic, not reading the worker's DB.** The API owns a read model built from events
  (CQRS-style). It can be thrown away and rebuilt. The price is eventual consistency: a fresh
  order shows "Placed" for a moment.
- **Read model rules for reordering.** `confirmed`/`rejected` are final; `placed` never moves
  a status backwards; otherwise the newer timestamp wins. Timestamps come from the worker's
  clock, which is fine with one machine. Across hosts I'd use a per-order version number instead.
- **SQLite** keeps the demo to one command. The pattern is the same in Postgres
  (`INSERT … ON CONFLICT DO NOTHING` on the dedupe key).
- **Per-message synchronous commit and flush** are easy to reason about but slow. Batching
  commits is the obvious next step if throughput matters. I haven't load-tested it, so I make
  no throughput claims.

## Project layout

```
backend/src/orderpipe/
  events.py      event schemas, catalog, header helpers
  processor.py   business logic + fake payment provider (pure, unit-tested)
  store.py       SQLite: inventory, orders, processed_events (dedupe)
  retry.py       transient vs permanent, backoff, retry budget
  worker.py      Kafka consumer loop, retry topic pause/seek, DLQ, offset commits
  projection.py  read model built from Kafka topics
  api.py         FastAPI: publish, SSE stream, DLQ replay; serves the built UI
  topics.py      topic creation
frontend/src/    React + TypeScript dashboard (Vite)
scripts/         kafka.ps1 / kafka.sh (KRaft broker), dev.ps1 (everything)
infra/kafka/     single-node KRaft config
```

Built on the official Vite `react-ts` template. The KRaft config is adapted from Kafka's
own `config/server.properties`. Everything else was written for this project.
See [INTERVIEW_NOTES.md](INTERVIEW_NOTES.md) for the questions I'd expect about it.

## License

MIT
