# blueprints/event_bus.md
# NATS JetStream Event Bus with Full Replay Support

```python
# infrastructure/event_bus.py
import json
import nats
from nats.aio.client import Client as NATS
from nats.js.api import ConsumerConfig, DeliverPolicy
from typing import Optional, AsyncIterator, Callable
from datetime import datetime
import logging
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

logger = logging.getLogger(__name__)

class NATSEventBus:
    def __init__(self, nats_url: str, stream_name: str = "ADOS_EVENTS"):
        self.nats_url = nats_url
        self.stream_name = stream_name
        self.nc: Optional[NATS] = None
        self.js = None

    async def connect(self):
        self.nc = await nats.connect(self.nats_url, max_reconnect_attempts=-1, reconnect_time_wait=2, allow_reconnect=True)
        self.js = self.nc.jetstream()
        try:
            await self.js.stream_info(self.stream_name)
        except nats.js.errors.NotFoundError:
            await self.js.add_stream(name=self.stream_name, subjects=["ados.>"], retention="limits",
                                     max_age=86400*7, storage="file", num_replicas=3)
        logger.info(f"Connected to NATS at {self.nats_url}")

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1,min=1,max=10),
           retry=retry_if_exception_type((ConnectionError,TimeoutError)))
    async def publish(self, event: 'BaseEvent'):
        subject = f"ados.{event.event_type.value}"
        payload = event.model_dump_json().encode()
        ack = await self.js.publish(subject, payload, timeout=5.0,
                                    headers={"aggregate_id":event.aggregate_id,"event_type":event.event_type.value,"trace_id":event.trace_id})
        logger.debug(f"Published {event.event_id} seq:{ack.seq}")

    async def subscribe(self, event_type: 'EventType', handler: Callable, queue_group: Optional[str] = None):
        subject = f"ados.{event_type.value}"
        durable_name = f"ados-{event_type.value}-{queue_group or 'default'}"
        async def message_handler(msg):
            try:
                event = BaseEvent(**json.loads(msg.data.decode()))
                await handler(event)
                await msg.ack()
            except Exception as e:
                logger.error(f"Handler failed: {e}", exc_info=True)
                await msg.nak()
        await self.js.subscribe(subject, cb=message_handler, durable=durable_name, queue=queue_group, manual_ack=True)

    async def replay(self, aggregate_id: str, from_timestamp: Optional[str] = None) -> AsyncIterator['BaseEvent']:
        config = ConsumerConfig(filter_subject="ados.>", deliver_policy=DeliverPolicy.ALL if not from_timestamp else DeliverPolicy.BY_START_TIME,
                                start_time=datetime.fromisoformat(from_timestamp) if from_timestamp else None, ack_policy=nats.js.api.AckPolicy.NONE)
        consumer = await self.js.pull_subscribe(stream=self.stream_name, subject="ados.>", config=config)
        try:
            while True:
                try:
                    msgs = await consumer.fetch(batch=100, timeout=1.0)
                    for msg in msgs:
                        event_data = json.loads(msg.data.decode())
                        if event_data["aggregate_id"] == aggregate_id:
                            yield BaseEvent(**event_data)
                except nats.errors.TimeoutError:
                    break
        finally:
            await consumer.unsubscribe()

    async def close(self):
        if self.nc: await self.nc.drain(); await self.nc.close()
```
