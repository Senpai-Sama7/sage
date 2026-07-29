# blueprints/capability_registry.md
# Secure Capability Registry with Rate Limiting, Schema Validation, Cost Checking

```python
# infrastructure/capability_registry.py
import redis.asyncio as redis
import json
import time
from typing import Dict, Any, Optional
import jsonschema
import pathlib
import logging
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

logger = logging.getLogger(__name__)

class SecurePathValidator:
    def __init__(self, allowed_root: str):
        self.allowed_root = pathlib.Path(allowed_root).resolve()
        self.allowed_root.mkdir(parents=True, exist_ok=True)
    def validate_path(self, path: str) -> pathlib.Path:
        normalized = path.lstrip("/")
        full_path = (self.allowed_root / normalized)
        try:
            parent = full_path.parent.resolve()
            if not str(parent).startswith(str(self.allowed_root)):
                raise PermissionError("Access denied: path outside allowed root")
            if full_path.exists() and not str(full_path.resolve()).startswith(str(self.allowed_root)):
                raise PermissionError("Access denied: symlink escape")
            return full_path
        except Exception as e:
            raise PermissionError(f"Path validation failed: {e}")

class RedisCapabilityRegistry:
    def __init__(self, redis_url: str):
        self.redis = redis.from_url(redis_url, max_connections=100)
        self.providers: Dict[str, Any] = {}

    async def register(self, descriptor: 'CapabilityDescriptor', provider_instance: Any):
        self.providers[descriptor.provider] = provider_instance
        await self.redis.hset("capabilities:registry", descriptor.capability_id, descriptor.model_dump_json())
        await self.redis.sadd(f"providers:{descriptor.provider}:caps", descriptor.capability_id)

    async def resolve(self, capability_id: str) -> 'CapabilityDescriptor':
        cap_data = await self.redis.hget("capabilities:registry", capability_id)
        if not cap_data: raise ValueError(f"Capability not found: {capability_id}")
        return CapabilityDescriptor.model_validate_json(cap_data)

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1,min=1,max=10),
           retry=retry_if_exception_type((redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)))
    async def invoke(self, capability_id: str, input_data: Dict[str, Any], context: 'ExecutionContext') -> Dict[str, Any]:
        descriptor = await self.resolve(capability_id)
        if not await self._check_rate_limit(context.user_id, capability_id):
            raise RuntimeError("Rate limit exceeded")
        try:
            jsonschema.validate(instance=input_data, schema=descriptor.input_schema)
        except jsonschema.ValidationError as e:
            raise ValueError(f"Invalid input: {e.message}")
        if descriptor.cost_estimate > 0 and not await self._check_budget(context, descriptor.cost_estimate):
            raise RuntimeError("Cost budget exceeded")
        provider = self.providers.get(descriptor.provider)
        if not provider: raise RuntimeError(f"Provider not available: {descriptor.provider}")
        start = time.time()
        try:
            result = await provider.execute(capability_id, input_data, context)
            await self._record_metrics(capability_id, True, time.time()-start)
            return result
        except Exception as e:
            await self._record_metrics(capability_id, False, time.time()-start)
            raise

    async def _check_rate_limit(self, user_id: str, cap_id: str, limit: int = 100, window: int = 60) -> bool:
        key = f"ratelimit:{user_id}:{cap_id}"
        now = time.time()
        pipe = self.redis.pipeline()
        pipe.zremrangebyscore(key, 0, now - window)
        pipe.zadd(key, {now: now})
        pipe.zcard(key)
        pipe.expire(key, window)
        _, _, count, _ = await pipe.execute()
        return count <= limit

    async def _check_budget(self, context: 'ExecutionContext', cost: float) -> bool:
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        return not (remaining and float(remaining) < cost)

    async def _record_metrics(self, cap_id: str, success: bool, latency: float):
        if success:
            await self.redis.hincrby(f"metrics:{cap_id}", "success", 1)
        else:
            await self.redis.hincrby(f"metrics:{cap_id}", "failure", 1)
        await self.redis.zadd(f"latency:{cap_id}", {f"{time.time()}:{latency}": latency})
```
