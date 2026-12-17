"""FastAPI service: accepts orders (publishes events) and serves a live read model.

POST /api/orders                   publish OrderPlaced, return 202 (the outcome comes later)
GET  /api/state                    current read model snapshot
GET  /api/events                   Server-Sent Events: a fresh snapshot on every change
POST /api/dlq/{event_id}/replay    re-publish a dead-lettered message to `orders`
GET  /api/catalog, /api/health

Run: uv run orderpipe-api   (serves the built React app on http://localhost:8000)
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from confluent_kafka import Consumer, KafkaException, Producer
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .config import BACKEND_DIR, Settings
from .events import CATALOG, OrderPlaced, StatusEvent
from .projection import ReadModel, dlq_replay_headers
from .topics import ensure_topics

log = logging.getLogger("orderpipe.api")
FRONTEND_DIST = BACKEND_DIR.parent / "frontend" / "dist"


class PlaceOrderRequest(BaseModel):
    customer: str = Field(min_length=1, max_length=60)
    sku: str
    qty: int = Field(ge=1, le=50)
    # Demo knobs that make failure modes visible in the UI.
    fail_times: int = Field(default=0, ge=0, le=10, description="payment fails this many attempts first")
    duplicate: bool = Field(default=False, description="publish the same event twice")
    poison: bool = Field(default=False, description="publish a payload that can't be parsed")


class LiveState:
    """The read model plus a background consumer that keeps it up to date."""

    def __init__(self, settings: Settings, loop: asyncio.AbstractEventLoop) -> None:
        self.s = settings
        self.loop = loop
        self.model = ReadModel(CATALOG)
        self.lock = threading.Lock()
        self.changed = asyncio.Event()
        self.ready = threading.Event()  # set once the backlog has been replayed
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name="read-model", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def snapshot(self) -> dict:
        with self.lock:
            return self.model.snapshot()

    def _notify(self) -> None:
        self.changed.set()
        self.changed.clear()  # waiters that were woken stay woken

    def _run(self) -> None:
        consumer = Consumer({
            "bootstrap.servers": self.s.bootstrap,
            # A fresh group each start plus `earliest`: replay everything and
            # rebuild the state. No offsets are committed; this is a projection.
            "group.id": f"orders-api-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        consumer.subscribe([self.s.orders_topic, self.s.status_topic, self.s.dlq_topic])
        idle_polls = 0
        try:
            while not self.stop.is_set():
                msgs = consumer.consume(num_messages=200, timeout=0.2)
                if not msgs:
                    idle_polls += 1
                    if idle_polls >= 3:
                        self.ready.set()
                    continue
                with self.lock:
                    for msg in msgs:
                        if msg.error():
                            log.warning("read-model consumer: %s", msg.error())
                            continue
                        self._apply(msg)
                self.loop.call_soon_threadsafe(self._notify)
        finally:
            consumer.close()

    def _apply(self, msg) -> None:
        topic = msg.topic()
        if topic == self.s.orders_topic:
            self.model.on_order_message(msg.key(), msg.value())
        elif topic == self.s.status_topic:
            try:
                self.model.on_status(StatusEvent.model_validate_json(msg.value() or b""))
            except ValueError:
                log.warning("bad status event at offset %s", msg.offset())
        elif topic == self.s.dlq_topic:
            self.model.on_dlq(msg.key(), msg.value(), msg.headers())


class AsyncProducer:
    """confluent-kafka's Producer with delivery reports turned into awaitables."""

    def __init__(self, settings: Settings, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.producer = Producer({
            "bootstrap.servers": settings.bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 2,
        })
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._poll, name="producer-poll", daemon=True)
        self.thread.start()

    def _poll(self) -> None:
        while not self.stop.is_set():
            self.producer.poll(0.1)  # runs delivery callbacks

    async def send(self, topic: str, key: bytes, value: bytes, headers=None, timeout: float = 10) -> None:
        future = self.loop.create_future()

        def on_delivery(err, msg) -> None:
            if err is not None:
                self.loop.call_soon_threadsafe(future.set_exception, KafkaException(err))
            else:
                self.loop.call_soon_threadsafe(future.set_result, (msg.partition(), msg.offset()))

        self.producer.produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)
        await asyncio.wait_for(future, timeout)

    def close(self) -> None:
        self.producer.flush(5)
        self.stop.set()


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    await asyncio.to_thread(ensure_topics, settings)
    loop = asyncio.get_running_loop()
    app.state.live = LiveState(settings, loop)
    app.state.live.start()
    app.state.producer = AsyncProducer(settings, loop)
    yield
    app.state.live.stop.set()
    app.state.producer.close()


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="Kafka order pipeline", lifespan=lifespan)
    app.state.settings = settings or Settings()

    @app.get("/api/health")
    async def health(request: Request) -> dict:
        return {"ok": True, "read_model_ready": request.app.state.live.ready.is_set()}

    @app.get("/api/catalog")
    async def catalog() -> dict:
        return CATALOG

    @app.get("/api/state")
    async def state(request: Request) -> dict:
        return request.app.state.live.snapshot()

    @app.post("/api/orders", status_code=202)
    async def place_order(body: PlaceOrderRequest, request: Request) -> dict:
        s: Settings = request.app.state.settings
        producer: AsyncProducer = request.app.state.producer
        event = OrderPlaced.new(body.customer, body.sku, body.qty, body.fail_times)
        key = event.order_id.encode()
        headers = [("event_id", event.event_id.encode())]
        value = event.model_dump_json().encode()
        if body.poison:
            # Truncated JSON: the worker can't parse it and dead-letters it at once.
            value = value[: len(value) // 2]
        copies = 2 if body.duplicate else 1
        try:
            for _ in range(copies):
                await producer.send(s.orders_topic, key, value, headers)
        except (KafkaException, asyncio.TimeoutError) as exc:
            raise HTTPException(503, f"could not publish to Kafka: {exc}") from exc
        # 202: accepted for processing. The outcome shows up on /api/events.
        return {"order_id": event.order_id, "event_id": event.event_id, "messages_sent": copies}

    @app.post("/api/dlq/{event_id}/replay", status_code=202)
    async def replay(event_id: str, request: Request) -> dict:
        s: Settings = request.app.state.settings
        live: LiveState = request.app.state.live
        with live.lock:
            entry = live.model.dlq.get(event_id)
            resolved = entry is not None and live.model.orders.get(entry.order_id) is not None \
                and live.model.orders[entry.order_id].status in {"confirmed", "rejected"}
        if entry is None:
            raise HTTPException(404, "no such DLQ entry")
        if resolved:
            raise HTTPException(409, "order already has a final outcome")
        try:
            await request.app.state.producer.send(
                s.orders_topic, entry.order_id.encode(), entry.raw_value or b"", dlq_replay_headers(entry)
            )
        except (KafkaException, asyncio.TimeoutError) as exc:
            raise HTTPException(503, f"could not publish to Kafka: {exc}") from exc
        return {"replayed": event_id, "attempt": entry.attempts + 1}

    @app.get("/api/events")
    async def events(request: Request) -> StreamingResponse:
        live: LiveState = request.app.state.live

        async def stream():
            sent_version = -1
            while not await request.is_disconnected():
                snap = live.snapshot()
                if snap["version"] != sent_version:
                    sent_version = snap["version"]
                    yield f"data: {json.dumps(snap)}\n\n"
                try:
                    await asyncio.wait_for(live.changed.wait(), timeout=15)
                    await asyncio.sleep(0.05)  # coalesce bursts into one snapshot
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    if FRONTEND_DIST.exists():
        app.mount("/", StaticFiles(directory=FRONTEND_DIST, html=True), name="ui")
    return app


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")
    uvicorn.run(create_app(), host="127.0.0.1", port=8000)


if __name__ == "__main__":
    main()
