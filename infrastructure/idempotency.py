"""
infrastructure/idempotency.py - Idempotency manager with thread safety and bounded memory
"""

from __future__ import annotations

import json
import asyncio
from typing import Dict, Any, Optional
import time

from contracts.core import Command


class IdempotencyManager:
    """Redis-backed idempotency manager with proper error handling."""

    def __init__(self, redis_client):
        self.redis = redis_client

    async def check_and_mark(self, command: Command, ttl: int = 86400) -> bool:
        if ttl <= 0 or ttl > 86400 * 7:
            raise ValueError(f"TTL out of range [1, 7 days]: {ttl}")

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        try:
            acquired = await self.redis.set(key, "PROCESSING", nx=True, ex=ttl)
            # Normalize return values from different redis clients: truthy -> acquired, falsy (None/False) -> not acquired
            if not acquired:
                state = await self.redis.get(key)
                if isinstance(state, bytes):
                    state = state.decode()
                if state == "PROCESSING":
                    raise RuntimeError(f"Command {command.command_id} is currently being processed by another worker")
                return False
            return True
        except RuntimeError:
            raise
        except Exception as e:
            raise RuntimeError(f"Idempotency check failed: {e}") from e

    async def store_result(self, command: Command, result: Dict[str, Any], ttl: int = 86400):
        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        # Validate result size (prevent DoS)
        result_json = json.dumps(result)
        if len(result_json) > 10 * 1024 * 1024:  # 10MB
            raise ValueError(f"Result too large: {len(result_json)} bytes")
        await self.redis.set(key, result_json, ex=ttl)

    async def get_result(self, command: Command) -> Optional[Dict[str, Any]]:
        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        try:
            data = await self.redis.get(key)
            if data is None:
                return None
            if isinstance(data, bytes):
                data = data.decode()
            if data == "PROCESSING":
                return None
            return json.loads(data)
        except json.JSONDecodeError:
            return None
        except Exception as e:
            raise RuntimeError(f"Failed to get idempotency result: {e}") from e


class InMemoryIdempotencyManager:
    """In-memory idempotency manager - thread safe, bounded, with expiration."""

    def __init__(self, max_entries: int = 10000):
        self._store: Dict[str, tuple[str, float, float]] = {}  # key -> (value, created_at, ttl)
        self._lock = asyncio.Lock()
        self._max_entries = max_entries

    def _is_expired(self, created_at: float, ttl: float) -> bool:
        return time.time() - created_at > ttl

    def _cleanup_expired(self):
        now = time.time()
        expired = [k for k, (_, created, ttl) in self._store.items() if now - created > ttl]
        for k in expired:
            self._store.pop(k, None)

    async def check_and_mark(self, command: Command, ttl: int = 86400) -> bool:
        if ttl <= 0:
            raise ValueError("TTL must be positive")

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        async with self._lock:
            self._cleanup_expired()

            if key in self._store:
                value, created, stored_ttl = self._store[key]
                if self._is_expired(created, stored_ttl):
                    del self._store[key]
                else:
                    if value == "PROCESSING":
                        raise RuntimeError(f"Command {command.command_id} is currently being processed")
                    return False

            # Bounded memory
            if len(self._store) >= self._max_entries:
                # Remove oldest 10%
                sorted_keys = sorted(self._store.keys(), key=lambda k: self._store[k][1])
                for old_key in sorted_keys[: self._max_entries // 10]:
                    self._store.pop(old_key, None)

            self._store[key] = ("PROCESSING", time.time(), ttl)
            return True

    async def store_result(self, command: Command, result: Dict[str, Any], ttl: int = 86400):
        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        result_json = json.dumps(result)
        if len(result_json) > 1024 * 1024:  # 1MB limit for in-memory
            raise ValueError("Result too large for in-memory store")

        async with self._lock:
            self._store[key] = (result_json, time.time(), ttl)

    async def get_result(self, command: Command) -> Optional[Dict[str, Any]]:
        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        async with self._lock:
            if key not in self._store:
                return None
            value, created, ttl = self._store[key]
            if self._is_expired(created, ttl):
                self._store.pop(key, None)
                return None
            if value == "PROCESSING":
                return None
            try:
                return json.loads(value)
            except json.JSONDecodeError:
                return None

    async def clear(self):
        async with self._lock:
            self._store.clear()

    async def count(self) -> int:
        async with self._lock:
            self._cleanup_expired()
            return len(self._store)
