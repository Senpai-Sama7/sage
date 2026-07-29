"""
infrastructure/event_bus.py - NATS JetStream event bus + in-memory fallback.
Fixed: deprecated asyncio.iscoroutinefunction -> inspect, fire-and-forget task tracking, backpressure.
"""

from __future__ import annotations

import json
import asyncio
import inspect
from typing import Optional, AsyncIterator, Callable, Dict, List, Any, Set
from datetime import datetime
import logging
from collections import defaultdict

from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from contracts.core import BaseEvent, EventType

logger = logging.getLogger(__name__)

# Try to import nats, but make it optional
try:
    import nats
    from nats.aio.client import Client as NATS
    from nats.js.api import ConsumerConfig, DeliverPolicy
    from nats.js.errors import NotFoundError

    NATS_AVAILABLE = True
except ImportError:
    NATS_AVAILABLE = False
    NATS = Any
    ConsumerConfig = Any
    DeliverPolicy = Any
    NotFoundError = Exception


class InMemoryEventBus:
    """
    In-memory event bus for testing without NATS.
    Implements same interface as NATSEventBus with backpressure and task tracking.
    """

    def __init__(self, stream_name: str = "ADOS_EVENTS", max_queue: int = 1000):
        self.stream_name = stream_name
        self._events: List[BaseEvent] = []
        self._handlers: Dict[EventType, List[Callable]] = defaultdict(list)
        self._queue_groups: Dict[str, List[Callable]] = defaultdict(list)
        self._lock = asyncio.Lock()
        self._background_tasks: Set[asyncio.Task] = set()
        self._max_queue = max_queue

    async def connect(self):
        logger.info("Connected to InMemoryEventBus")

    async def publish(self, event: BaseEvent):
        # Backpressure check
        async with self._lock:
            if len(self._events) >= self._max_queue:
                logger.warning(f"Event bus queue full ({self._max_queue}), dropping oldest")
                self._events.pop(0)
            self._events.append(event)
        logger.debug(f"Published {event.event_id} type={event.event_type} aggregate={event.aggregate_id}")

        # Trigger handlers - snapshot handlers without holding lock during execution
        async with self._lock:
            handlers = list(self._handlers.get(event.event_type, []))

        for handler in handlers:
            try:
                if inspect.iscoroutinefunction(handler):
                    task = asyncio.create_task(self._safe_handle(handler, event))
                    # Track task to avoid garbage collection and handle exceptions
                    self._background_tasks.add(task)
                    task.add_done_callback(self._background_tasks.discard)
                else:
                    try:
                        handler(event)
                    except Exception as e:
                        logger.error(f"Sync handler failed for {event.event_type}: {e}", exc_info=True)
            except Exception as e:
                logger.error(f"Handler dispatch failed for {event.event_type}: {e}", exc_info=True)

    async def _safe_handle(self, handler, event):
        try:
            await handler(event)
        except Exception as e:
            logger.error(f"Async handler failed for {event.event_type}: {e}", exc_info=True)

    async def subscribe(
        self, event_type: EventType, handler: Callable, queue_group: Optional[str] = None
    ):
        async with self._lock:
            self._handlers[event_type].append(handler)
            if queue_group:
                self._queue_groups[queue_group].append(handler)
        logger.info(f"Subscribed to {event_type} queue_group={queue_group}")

    async def replay(
        self, aggregate_id: str, from_timestamp: Optional[str] = None
    ) -> AsyncIterator[BaseEvent]:
        """Replay events for aggregate_id."""
        from_dt = None
        if from_timestamp:
            try:
                from_dt = datetime.fromisoformat(from_timestamp.replace("Z", "+00:00"))
            except Exception:
                from_dt = None

        async with self._lock:
            events_copy = list(self._events)

        for event in events_copy:
            if event.aggregate_id != aggregate_id:
                continue
            if from_dt:
                try:
                    evt_dt = datetime.fromisoformat(event.timestamp.replace("Z", "+00:00"))
                    if evt_dt < from_dt:
                        continue
                except Exception:
                    pass
            yield event

    async def get_all_events(self) -> List[BaseEvent]:
        async with self._lock:
            return list(self._events)

    async def close(self):
        # Cancel background tasks
        for task in list(self._background_tasks):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._background_tasks.clear()
        logger.info("InMemoryEventBus closed")

    async def purge(self):
        """For testing: clear all events."""
        async with self._lock:
            self._events.clear()


class NATSEventBus:
    """NATS JetStream implementation with full replay support."""

    def __init__(self, nats_url: str, stream_name: str = "ADOS_EVENTS"):
        if not NATS_AVAILABLE:
            raise ImportError("nats-py not installed. Install with: pip install nats-py")
        self.nats_url = nats_url
        self.stream_name = stream_name
        self.nc: Optional[NATS] = None
        self.js = None

    async def connect(self):
        self.nc = await nats.connect(
            self.nats_url, max_reconnect_attempts=-1, reconnect_time_wait=2, allow_reconnect=True
        )
        self.js = self.nc.jetstream()
        try:
            await self.js.stream_info(self.stream_name)
        except NotFoundError:
            await self.js.add_stream(
                name=self.stream_name,
                subjects=["ados.>"],
                retention="limits",
                max_age=86400 * 7,
                storage="file",
                num_replicas=3,
            )
        logger.info(f"Connected to NATS at {self.nats_url} stream={self.stream_name}")

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((ConnectionError, TimeoutError, asyncio.TimeoutError)),
    )
    async def publish(self, event: BaseEvent):
        subject = f"ados.{event.event_type.value}"
        payload = event.model_dump_json().encode()
        ack = await self.js.publish(
            subject,
            payload,
            timeout=5.0,
            headers={
                "aggregate_id": event.aggregate_id,
                "event_type": event.event_type.value,
                "trace_id": event.trace_id,
            },
        )
        logger.debug(f"Published {event.event_id} seq:{ack.seq} subject={subject}")

    async def subscribe(
        self, event_type: EventType, handler: Callable, queue_group: Optional[str] = None
    ):
        subject = f"ados.{event_type.value}"
        durable_name = f"ados-{event_type.value}-{queue_group or 'default'}"

        async def message_handler(msg):
            try:
                event_data = json.loads(msg.data.decode())
                event = BaseEvent(**event_data)
                await handler(event)
                await msg.ack()
            except Exception as e:
                logger.error(f"Handler failed for {subject}: {e}", exc_info=True)
                await msg.nak()

        await self.js.subscribe(
            subject, cb=message_handler, durable=durable_name, queue=queue_group, manual_ack=True
        )
        logger.info(f"Subscribed to {subject} durable={durable_name}")

    async def replay(
        self, aggregate_id: str, from_timestamp: Optional[str] = None
    ) -> AsyncIterator[BaseEvent]:
        config = ConsumerConfig(
            filter_subject="ados.>",
            deliver_policy=DeliverPolicy.ALL if not from_timestamp else DeliverPolicy.BY_START_TIME,
            start_time=datetime.fromisoformat(from_timestamp.replace("Z", "+00:00")) if from_timestamp else None,
            ack_policy="none",
        )
        consumer = await self.js.pull_subscribe(stream=self.stream_name, subject="ados.>", config=config)
        try:
            while True:
                try:
                    msgs = await consumer.fetch(batch=100, timeout=1.0)
                    for msg in msgs:
                        event_data = json.loads(msg.data.decode())
                        if event_data.get("aggregate_id") == aggregate_id:
                            yield BaseEvent(**event_data)
                except Exception as e:
                    if "Timeout" in type(e).__name__ or isinstance(e, asyncio.TimeoutError):
                        break
                    logger.debug(f"Replay fetch ended: {e}")
                    break
        finally:
            try:
                await consumer.unsubscribe()
            except Exception:
                pass

    async def close(self):
        if self.nc:
            try:
                await self.nc.drain()
            except Exception:
                pass
            try:
                await self.nc.close()
            except Exception:
                pass
        logger.info("NATSEventBus closed")


def get_event_bus(nats_url: Optional[str] = None, stream_name: str = "ADOS_EVENTS"):
    """Factory: returns NATSEventBus if nats_url provided and nats-py available, else InMemory."""
    if nats_url and NATS_AVAILABLE:
        try:
            return NATSEventBus(nats_url, stream_name)
        except Exception as e:
            logger.warning(f"Failed to create NATSEventBus, falling back to memory: {e}")
            return InMemoryEventBus(stream_name)
    return InMemoryEventBus(stream_name)
