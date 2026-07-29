"""
infrastructure/capability_registry.py - Secure capability registry with fixes
Fixed: inspect.iscoroutinefunction, rate limit memory leak, locks, circuit breaker bounds
"""

from __future__ import annotations

import time
import asyncio
import inspect
import logging
from typing import Dict, Any, Optional, List
from collections import defaultdict
from enum import Enum
from dataclasses import dataclass

try:
    import jsonschema

    JSONSCHEMA_AVAILABLE = True
except ImportError:
    JSONSCHEMA_AVAILABLE = False
    jsonschema = None

try:
    import redis.asyncio as redis

    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    redis = None

from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from contracts.core import CapabilityDescriptor, ExecutionContext

logger = logging.getLogger(__name__)


class CircuitBreakerState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class CircuitBreakerStats:
    failure_count: int = 0
    success_count: int = 0
    last_failure_time: Optional[float] = None
    state: CircuitBreakerState = CircuitBreakerState.CLOSED


class AdvancedCircuitBreaker:
    """
    Advanced circuit breaker with half-open canary testing and adaptive thresholds.
    Fixed: bounded memory via LRU eviction, proper locking
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 60.0,
        success_threshold: int = 2,
        half_open_max_calls: int = 3,
        max_entries: int = 1000,
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.success_threshold = success_threshold
        self.half_open_max_calls = half_open_max_calls
        self.max_entries = max_entries
        self._stats: Dict[str, CircuitBreakerStats] = {}
        self._access_order: List[str] = []  # For LRU
        self._lock = asyncio.Lock()

    async def _get_stats(self, key: str) -> CircuitBreakerStats:
        """Get or create stats with LRU eviction."""
        if key not in self._stats:
            # Evict if too many entries
            if len(self._stats) >= self.max_entries and self._access_order:
                oldest = self._access_order.pop(0)
                self._stats.pop(oldest, None)
            self._stats[key] = CircuitBreakerStats()
            self._access_order.append(key)
        else:
            # Update LRU order
            if key in self._access_order:
                self._access_order.remove(key)
            self._access_order.append(key)
        return self._stats[key]

    async def call(self, key: str, func, *args, **kwargs):
        async with self._lock:
            stats = await self._get_stats(key)

            # Check if we should transition from OPEN to HALF_OPEN
            if stats.state == CircuitBreakerState.OPEN:
                if stats.last_failure_time and (time.time() - stats.last_failure_time) >= self.recovery_timeout:
                    stats.state = CircuitBreakerState.HALF_OPEN
                    stats.success_count = 0
                    logger.info(f"Circuit breaker {key} transitioning to HALF_OPEN")
                else:
                    raise RuntimeError(f"Circuit breaker OPEN for {key}")

            # In HALF_OPEN, limit concurrent calls
            if stats.state == CircuitBreakerState.HALF_OPEN:
                if stats.success_count >= self.half_open_max_calls:
                    raise RuntimeError(f"Circuit breaker HALF_OPEN limit reached for {key}")

        try:
            if inspect.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)
                if inspect.iscoroutinefunction(result):
                    result = await result

            # Success
            async with self._lock:
                stats = self._stats.get(key)
                if stats:
                    stats.success_count += 1
                    stats.failure_count = 0
                    if stats.state == CircuitBreakerState.HALF_OPEN and stats.success_count >= self.success_threshold:
                        stats.state = CircuitBreakerState.CLOSED
                        logger.info(f"Circuit breaker {key} closed after successful canary")
                    elif stats.state == CircuitBreakerState.CLOSED:
                        stats.success_count = min(stats.success_count, self.success_threshold)
            return result
        except Exception:
            async with self._lock:
                stats = self._stats.get(key)
                if stats:
                    stats.failure_count += 1
                    stats.last_failure_time = time.time()
                    stats.success_count = 0
                    if stats.failure_count >= self.failure_threshold:
                        stats.state = CircuitBreakerState.OPEN
                        logger.warning(f"Circuit breaker OPEN for {key} after {stats.failure_count} failures")
            raise

    def get_state(self, key: str) -> CircuitBreakerState:
        stats = self._stats.get(key)
        return stats.state if stats else CircuitBreakerState.CLOSED

    async def reset(self, key: str):
        async with self._lock:
            self._stats.pop(key, None)
            if key in self._access_order:
                self._access_order.remove(key)

    async def cleanup_expired(self, max_age_seconds: int = 3600):
        """Cleanup stats that haven't been used in max_age_seconds"""
        async with self._lock:
            now = time.time()
            to_remove = []
            for key, stats in self._stats.items():
                last_time = stats.last_failure_time or 0
                # If no failure time and state is CLOSED, it's old if not in recent access
                if key in self._access_order:
                    # Keep recently accessed
                    continue
                if now - last_time > max_age_seconds and stats.state == CircuitBreakerState.CLOSED:
                    to_remove.append(key)
            for key in to_remove:
                self._stats.pop(key, None)


class CapabilityProvider:
    """Base class for capability providers."""

    async def execute(
        self, capability_id: str, input_data: Dict[str, Any], context: ExecutionContext
    ) -> Dict[str, Any]:
        raise NotImplementedError


class InMemoryCapabilityRegistry:
    """
    In-memory capability registry for testing and local development.
    Fixed: locks for thread-safety, bounded rate limit store, no memory leak
    """

    def __init__(self, rate_limit_max_entries: int = 10000):
        self._descriptors: Dict[str, CapabilityDescriptor] = {}
        self._providers: Dict[str, CapabilityProvider] = {}
        self._rate_limit_store: Dict[str, List[float]] = defaultdict(list)
        self._metrics: Dict[str, Dict[str, int]] = defaultdict(lambda: {"success": 0, "failure": 0})
        self._budgets: Dict[str, float] = {}
        self.circuit_breaker = AdvancedCircuitBreaker()
        self._lock = asyncio.Lock()
        self._rate_limit_max_entries = rate_limit_max_entries
        self._rate_limit_cleanup_counter = 0

    async def register(self, descriptor: CapabilityDescriptor, provider_instance: Any):
        async with self._lock:
            self._descriptors[descriptor.capability_id] = descriptor
            self._providers[descriptor.capability_id] = provider_instance
            self._providers[descriptor.provider] = provider_instance
        logger.info(f"Registered capability {descriptor.capability_id} provider={descriptor.provider}")

    async def discover(self, capability_pattern: str) -> List[CapabilityDescriptor]:
        import fnmatch

        async with self._lock:
            descriptors_copy = list(self._descriptors.items())

        matched = []
        for cap_id, desc in descriptors_copy:
            if fnmatch.fnmatch(cap_id, capability_pattern):
                matched.append(desc)
        return matched

    async def resolve(self, capability_id: str, version: Optional[str] = None) -> CapabilityDescriptor:
        async with self._lock:
            desc = self._descriptors.get(capability_id)

        if not desc:
            raise ValueError(f"Capability not found: {capability_id}")
        if version and desc.interface_version != version:
            raise ValueError(f"Capability version mismatch: {capability_id} requested {version}, got {desc.interface_version}")
        return desc

    def set_budget(self, thread_id: str, remaining: float):
        self._budgets[thread_id] = remaining

    async def _check_rate_limit(self, user_id: str, cap_id: str, limit: int = 100, window: int = 60) -> bool:
        key = f"{user_id}:{cap_id}"
        now = time.time()

        async with self._lock:
            # Clean old entries
            self._rate_limit_store[key] = [t for t in self._rate_limit_store[key] if now - t < window]
            if len(self._rate_limit_store[key]) >= limit:
                return False
            self._rate_limit_store[key].append(now)

            # Periodic cleanup of empty/old keys to prevent memory leak
            self._rate_limit_cleanup_counter += 1
            if self._rate_limit_cleanup_counter >= 1000:
                self._rate_limit_cleanup_counter = 0
                # Remove keys with no recent entries and limit total size
                keys_to_remove = [k for k, v in self._rate_limit_store.items() if len(v) == 0]
                for k in keys_to_remove:
                    del self._rate_limit_store[k]
                # If still too many keys, remove oldest (by last access approximation)
                if len(self._rate_limit_store) > self._rate_limit_max_entries:
                    # Remove 10% oldest entries (simplified: remove arbitrary keys)
                    remove_count = len(self._rate_limit_store) // 10
                    for k in list(self._rate_limit_store.keys())[:remove_count]:
                        del self._rate_limit_store[k]

            return True

    async def _check_budget(self, context: ExecutionContext, cost: float) -> bool:
        # No lock needed for _budgets read - but we should still protect
        remaining = self._budgets.get(context.thread_id)
        if remaining is None:
            return context.cost_budget >= cost
        return remaining >= cost

    async def _record_metrics(self, cap_id: str, success: bool, latency: float):
        async with self._lock:
            if success:
                self._metrics[cap_id]["success"] += 1
            else:
                self._metrics[cap_id]["failure"] += 1

    async def invoke(
        self, capability_id: str, input_data: Dict[str, Any], context: ExecutionContext
    ) -> Dict[str, Any]:
        descriptor = await self.resolve(capability_id)

        # Rate limiting
        if not await self._check_rate_limit(context.user_id, capability_id):
            raise RuntimeError(f"Rate limit exceeded for {context.user_id}:{capability_id}")

        # Schema validation
        if JSONSCHEMA_AVAILABLE and descriptor.input_schema:
            try:
                jsonschema.validate(instance=input_data, schema=descriptor.input_schema)
            except jsonschema.ValidationError as e:
                raise ValueError(f"Invalid input for {capability_id}: {e.message}") from e

        # Cost check
        if descriptor.cost_estimate > 0:
            if not await self._check_budget(context, descriptor.cost_estimate):
                raise RuntimeError(f"Cost budget exceeded for {context.thread_id}: {descriptor.cost_estimate}")

        # Resolve provider
        async with self._lock:
            provider = self._providers.get(capability_id) or self._providers.get(descriptor.provider)

        if not provider:
            raise RuntimeError(f"Provider not available for {capability_id}: {descriptor.provider}")

        # Check permissions
        if descriptor.requires_approval and "approver" not in context.permissions and "*" not in context.permissions:
            if capability_id not in context.capabilities and "*" not in context.capabilities:
                if context.capabilities:
                    raise PermissionError(f"Capability {capability_id} not in allowed capabilities")

        start = time.time()
        try:

            async def _execute():
                if hasattr(provider, "execute"):
                    return await provider.execute(capability_id, input_data, context)
                elif callable(provider):
                    if inspect.iscoroutinefunction(provider):
                        return await provider(input_data)
                    result = provider(input_data)
                    if inspect.iscoroutinefunction(result) or asyncio.iscoroutine(result):
                        result = await result
                    return result
                else:
                    raise RuntimeError(f"Provider {descriptor.provider} has no execute method")

            result = await self.circuit_breaker.call(capability_id, _execute)
            await self._record_metrics(capability_id, True, time.time() - start)
            return result
        except Exception:
            await self._record_metrics(capability_id, False, time.time() - start)
            raise


class RedisCapabilityRegistry:
    """Redis-backed production registry."""

    def __init__(self, redis_url: str):
        if not REDIS_AVAILABLE:
            raise ImportError("redis not installed")
        self.redis = redis.from_url(redis_url, max_connections=100, decode_responses=False)
        self._providers: Dict[str, Any] = {}
        self.circuit_breaker = AdvancedCircuitBreaker()

    async def register(self, descriptor: CapabilityDescriptor, provider_instance: Any):
        self._providers[descriptor.provider] = provider_instance
        self._providers[descriptor.capability_id] = provider_instance
        await self.redis.hset("capabilities:registry", descriptor.capability_id, descriptor.model_dump_json())
        await self.redis.sadd(f"providers:{descriptor.provider}:caps", descriptor.capability_id)

    async def discover(self, capability_pattern: str) -> List[CapabilityDescriptor]:
        import fnmatch

        all_caps = await self.redis.hgetall("capabilities:registry")
        matched = []
        for cap_id_bytes, data_bytes in all_caps.items():
            cap_id = cap_id_bytes.decode() if isinstance(cap_id_bytes, bytes) else cap_id_bytes
            if fnmatch.fnmatch(cap_id, capability_pattern):
                data = data_bytes.decode() if isinstance(data_bytes, bytes) else data_bytes
                matched.append(CapabilityDescriptor.model_validate_json(data))
        return matched

    async def resolve(self, capability_id: str, version: Optional[str] = None) -> CapabilityDescriptor:
        cap_data = await self.redis.hget("capabilities:registry", capability_id)
        if not cap_data:
            raise ValueError(f"Capability not found: {capability_id}")
        if isinstance(cap_data, bytes):
            cap_data = cap_data.decode()
        desc = CapabilityDescriptor.model_validate_json(cap_data)
        if version and desc.interface_version != version:
            raise ValueError(f"Version mismatch for {capability_id}")
        return desc

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((Exception,)),
    )
    async def invoke(
        self, capability_id: str, input_data: Dict[str, Any], context: ExecutionContext
    ) -> Dict[str, Any]:
        descriptor = await self.resolve(capability_id)

        if not await self._check_rate_limit(context.user_id, capability_id):
            raise RuntimeError("Rate limit exceeded")

        if JSONSCHEMA_AVAILABLE and descriptor.input_schema:
            try:
                jsonschema.validate(instance=input_data, schema=descriptor.input_schema)
            except jsonschema.ValidationError as e:
                raise ValueError(f"Invalid input: {e.message}") from e

        if descriptor.cost_estimate > 0 and not await self._check_budget(context, descriptor.cost_estimate):
            raise RuntimeError("Cost budget exceeded")

        provider = self._providers.get(descriptor.provider) or self._providers.get(capability_id)
        if not provider:
            raise RuntimeError(f"Provider not available: {descriptor.provider}")

        start = time.time()
        try:

            async def _execute():
                return await provider.execute(capability_id, input_data, context)

            result = await self.circuit_breaker.call(capability_id, _execute)
            await self._record_metrics(capability_id, True, time.time() - start)
            return result
        except Exception:
            await self._record_metrics(capability_id, False, time.time() - start)
            raise

    async def _check_rate_limit(self, user_id: str, cap_id: str, limit: int = 100, window: int = 60) -> bool:
        key = f"ratelimit:{user_id}:{cap_id}"
        now = time.time()
        pipe = self.redis.pipeline()
        pipe.zremrangebyscore(key, 0, now - window)
        pipe.zadd(key, {str(now): now})
        pipe.zcard(key)
        pipe.expire(key, window)
        results = await pipe.execute()
        count = results[2] if len(results) > 2 else 0
        return count <= limit

    async def _check_budget(self, context: ExecutionContext, cost: float) -> bool:
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        if remaining is None:
            return True
        if isinstance(remaining, bytes):
            remaining = remaining.decode()
        try:
            return float(remaining) >= cost
        except ValueError:
            return True

    async def _record_metrics(self, cap_id: str, success: bool, latency: float):
        if success:
            await self.redis.hincrby(f"metrics:{cap_id}", "success", 1)
        else:
            await self.redis.hincrby(f"metrics:{cap_id}", "failure", 1)
        await self.redis.zadd(f"latency:{cap_id}", {f"{time.time()}:{latency}": latency})
