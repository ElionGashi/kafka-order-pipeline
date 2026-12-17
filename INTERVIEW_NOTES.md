# Interview notes

Questions I'd expect about this project, with short, honest answers. Context first:
this is a **side project** I built to learn Kafka and Python backend patterns hands-on.
It isn't production software and has no real users. My production experience is in
TypeScript/React/Node and real-time sync (WebSockets, Phoenix LiveView, ElectricSQL).

---

**1. Walk me through what happens when someone places an order.**
FastAPI validates the request and publishes an `OrderPlaced` event to the `orders` topic,
keyed by `order_id`, with a UUID `event_id`. It returns `202 Accepted` straight away. A worker in
the `order-processor` consumer group picks it up, checks stock, charges a fake payment
provider and decrements stock in one SQLite transaction, and publishes the outcome to
`orders.status`. The API consumes that topic into an in-memory read model and pushes a fresh
snapshot to the browser over Server-Sent Events.

**2. Kafka delivers at least once. How do you avoid processing an order twice?**
With a dedupe table, `processed_events`, keyed by `event_id`. It's written in the *same
transaction* as the stock change, so "stock went down" and "this event is done" can't
disagree. A duplicate (a double publish, or a redelivery after a crash) finds the row and
changes nothing. The worker re-checks under `BEGIN IMMEDIATE` so two workers racing on the same
event can't both pass. There's a test for that, and an integration test where the worker crashes
after the DB commit but before the offset commit.

**3. Why commit the offset after publishing the outcome and not before?**
If I committed first and then crashed, the message would be gone and the outcome never
published: a lost order. The order is: process, publish the outcome and wait for the broker
ack, then commit. A crash in between causes a redelivery, which the dedupe table makes harmless.
I'd rather handle a duplicate than lose a message.

**4. What if the worker crashes after the DB commit but before the status event is sent?**
On redelivery the duplicate path doesn't stay silent. It re-sends the *stored* outcome from
`processed_events`, so the lost status still reaches the UI. The read model treats that
re-sent copy as the real outcome if it never saw the original.

**5. What about the payment? You can't roll back a charge.**
Right. The charge happens inside the DB transaction, so a crash after charging but before
commit means the retry charges again. That's why the charge uses `event_id` as an
**idempotency key**: the provider returns the original charge instead of charging twice
(Stripe works like this; my fake provider simulates it). A real system would probably split
it into reserve → charge → confirm steps (a saga) rather than hold a DB lock during an HTTP call.

**6. How do retries work? Why not just `time.sleep` and try again?**
Sleeping inside the consumer blocks the whole partition and can exceed `max.poll.interval.ms`,
which gets the consumer kicked from the group. Instead, a transient failure republishes the
message to `orders.retry` with `attempt` and `retry_at` headers (backoff 2s, 4s, 8s, capped at
30s). When the worker reads a retry message that isn't due, it **pauses only that partition**
and seeks back to it, so new orders on `orders` keep flowing. There's an integration test
for exactly that.

**7. Which errors are retried and which go to the DLQ?**
`TransientError` (provider unavailable) is retried. `PermanentError` (invalid payload) goes
straight to the DLQ, because retrying a broken message only wastes time. Unknown exceptions
count as transient, so a bug gets a few tries and is then parked in the DLQ rather than
dropped. "Out of stock" is neither: it's a normal business outcome (`rejected`), not an error.

**8. What's in the DLQ, and what does replay do?**
The **original bytes untouched**, plus headers: error, error type, attempts, original
topic/partition/offset. Replay republishes them to `orders`. The attempt count carries on
(for honest logs), but the message gets a **fresh retry budget**. Replay keeps the `event_id`, so if
the message actually succeeded somewhere, the dedupe table still protects us. While demoing I
found a bug: after a replay the backoff was computed from the absolute attempt number, so it
waited 30s instead of 2s. I fixed it to count from the start of the new budget and added a test.

**9. Where is the eventual consistency, and how does the UI deal with it?**
POST returns before anything is processed, so a new order shows "Placed" for a moment. The
read model is built from three topics, so events can arrive out of order (e.g. "confirmed"
before "placed"). The rules: confirmed/rejected are final; "placed" only fills in details and
never moves a status back; otherwise the newer timestamp wins. Stock follows the newest
`stock_left`, not the last message to arrive. All of these have unit tests.

**10. How does it scale? What happens when you add a worker?**
`orders` has 3 partitions, so up to 3 workers share the load. I started a second worker and
watched the group rebalance (`assigned orders[2], orders.retry[2]`). Per-order ordering holds
because the key is `order_id`. Two caveats: retries move a message to another topic, so ordering
across retries isn't guaranteed (fine here, with one event per order), and SQLite is a
single-writer database. With several workers I'd move to Postgres.

**11. Why Server-Sent Events and not WebSockets?**
The browser only needs to *receive* updates; commands go over plain POSTs. SSE is one-way,
runs over normal HTTP, and `EventSource` reconnects on its own. I've built WebSocket sync
before (500+ devices at AlbiSmart), and that's the right tool when the client also streams data
to the server. Each SSE message is a full snapshot, so the UI holds no state that could drift.
That's fine for a demo; with lots of data I'd send diffs.

**12. How did you test it?**
Pure logic (processor, retry policy, read model) has no Kafka in it, so most tests are fast
unit tests. Integration tests run against a real broker with a unique topic prefix per run: the
API → Kafka → worker → status → read model path for each scenario, plus the crash-before-commit
case. In total: 27 unit + 7 integration tests in Python and 4 vitest tests for the UI.

---

## Known limits and what I'd do next

- **Postgres instead of SQLite**, so several workers can write concurrently.
- **Transactional outbox** for the API's publish: today the API writes only to Kafka, so
  there's no dual write, but a real order service would save the order and the event together.
- **Schema registry** (Avro/Protobuf) instead of JSON with Pydantic, to make schema evolution explicit.
- **One retry topic per delay tier**, so a 2s retry never waits behind a 30s one. Add jitter to the backoff.
- **Batch offset commits** instead of committing synchronously per message; then measure
  throughput, which I haven't done, so I make no performance claims.
- **Observability:** consumer lag per partition, DLQ size alerts, and trace IDs in headers.
- **Replay locking:** pressing replay twice publishes two copies. It's safe (the second is
  skipped as a duplicate), but the UI could disable the button until the outcome arrives.
- **Auth** on the API and DLQ replay, since right now anyone who can reach port 8000 can replay.
