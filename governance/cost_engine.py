"""
governance/cost_engine.py - Cost metering and budget enforcement
Fixed: double-count bug in record_usage, proper locking, bounded memory
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Dict, Any, Optional, List
import asyncio
from collections import defaultdict
import logging

try:
    import redis.asyncio as redis

    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False

from contracts.core import CostMetric, ExecutionContext

logger = logging.getLogger(__name__)


class InMemoryCostEngine:
    """In-memory cost engine for testing - fixed double-count bug."""

    def __init__(self, max_metrics_per_thread: int = 10000):
        # thread_id -> list of metrics
        self._metrics: Dict[str, List[CostMetric]] = defaultdict(list)
        # thread_id -> budget info
        self._budgets: Dict[str, Dict[str, Any]] = {}
        self._lock = asyncio.Lock()
        self._max_metrics = max_metrics_per_thread

    async def record_usage(self, metric: CostMetric):
        async with self._lock:
            thread_id = metric.context.get("thread_id", "unknown")

            # Bounded memory: evict oldest if too many
            if len(self._metrics[thread_id]) >= self._max_metrics:
                self._metrics[thread_id] = self._metrics[thread_id][-self._max_metrics // 2 :]

            self._metrics[thread_id].append(metric)

            # FIXED: Update budget correctly - don't double count used
            # Previously did: used += cost and then used = limit - remaining
            # Which double counts. Now only track remaining, compute used from limit-remaining
            if thread_id in self._budgets:
                remaining = self._budgets[thread_id].get("remaining")
                if remaining is not None:
                    new_remaining = remaining - metric.total_cost
                    self._budgets[thread_id]["remaining"] = new_remaining
                    # Used is derived: limit - remaining
                    limit = self._budgets[thread_id].get("budget_limit", 0)
                    self._budgets[thread_id]["used"] = limit - new_remaining
                else:
                    # If no remaining tracked, track used directly
                    self._budgets[thread_id]["used"] = self._budgets[thread_id].get("used", 0) + metric.total_cost

        logger.debug(f"Recorded cost {metric.total_cost} for {thread_id} resource={metric.resource_type}")

    async def check_budget(self, context: ExecutionContext, estimated_cost: float) -> bool:
        # Read without lock for performance, but handle race: copy budget dict
        budget = self._budgets.get(context.thread_id)
        if not budget:
            return context.cost_budget >= estimated_cost
        remaining = budget.get("remaining")
        if remaining is None:
            # Check used vs limit
            used = budget.get("used", 0)
            limit = budget.get("budget_limit", float("inf"))
            return (used + estimated_cost) <= limit
        return remaining >= estimated_cost

    async def set_budget(self, context_id: str, budget_limit: float, reset_at: Optional[datetime] = None):
        if budget_limit < 0:
            raise ValueError(f"Budget limit must be >=0, got {budget_limit}")

        async with self._lock:
            self._budgets[context_id] = {
                "budget_limit": budget_limit,
                "used": 0.0,
                "remaining": budget_limit,
                "reset_at": reset_at.isoformat() if reset_at else None,
            }
        logger.info(f"Set budget {budget_limit} for {context_id}")

    async def enforce_limits(self, context: ExecutionContext):
        # Snapshot metrics and budget to avoid holding lock during sum
        async with self._lock:
            budget = self._budgets.get(context.thread_id)
            budget_copy = dict(budget) if budget else None
            metrics_copy = list(self._metrics.get(context.thread_id, []))

        if budget_copy:
            remaining = budget_copy.get("remaining", 0)
            if remaining <= 0:
                raise RuntimeError(
                    f"Cost budget exhausted for {context.thread_id}: "
                    f"limit={budget_copy.get('budget_limit')} used={budget_copy.get('used')}"
                )

        # Also check context budget
        total_used = sum(m.total_cost for m in metrics_copy)
        if total_used > context.cost_budget:
            raise RuntimeError(f"Context budget exceeded: {total_used} > {context.cost_budget}")

    async def get_usage_report(self, aggregate_by: str, start: datetime, end: datetime) -> Dict[str, Any]:
        """Get usage report aggregated by specified field."""
        # Copy metrics outside lock processing
        async with self._lock:
            all_metrics = []
            for thread_metrics in self._metrics.values():
                all_metrics.extend(list(thread_metrics))
            budgets_copy = dict(self._budgets)

        filtered_metrics = []
        for metric in all_metrics:
            try:
                metric_time = datetime.fromisoformat(metric.timestamp.replace("Z", "+00:00"))
                if start <= metric_time <= end:
                    filtered_metrics.append(metric)
            except Exception:
                if aggregate_by == "all":
                    filtered_metrics.append(metric)

        # Aggregate
        aggregated: Dict[str, float] = defaultdict(float)
        for metric in filtered_metrics:
            if aggregate_by == "resource_type":
                key = metric.resource_type
            elif aggregate_by == "thread_id":
                key = metric.context.get("thread_id", "unknown")
            elif aggregate_by == "correlation_id":
                key = metric.correlation_id
            else:
                key = "all"
            aggregated[key] += metric.total_cost

        total_cost = sum(m.total_cost for m in filtered_metrics)
        return {
            "aggregated_by": aggregate_by,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "total_cost": total_cost,
            "total_metrics": len(filtered_metrics),
            "breakdown": dict(aggregated),
            "budgets": budgets_copy,
        }

    async def get_thread_usage(self, thread_id: str) -> Dict[str, Any]:
        async with self._lock:
            metrics = list(self._metrics.get(thread_id, []))
            budget = dict(self._budgets[thread_id]) if thread_id in self._budgets else None

        total = sum(m.total_cost for m in metrics)
        return {
            "thread_id": thread_id,
            "total_cost": total,
            "count": len(metrics),
            "budget": budget,
            "metrics": [m.__dict__ for m in metrics[-10:]],
        }

    async def clear(self):
        async with self._lock:
            self._metrics.clear()
            self._budgets.clear()


class CostEngine:
    """Redis-backed production cost engine."""

    def __init__(self, redis_url: str):
        if not REDIS_AVAILABLE:
            raise ImportError("redis not installed")
        self.redis = redis.from_url(redis_url, max_connections=50, decode_responses=False)

    async def record_usage(self, metric: CostMetric):
        thread_id = metric.context.get("thread_id", "unknown")
        import dataclasses

        metric_dict = dataclasses.asdict(metric) if hasattr(metric, "__dataclass_fields__") else metric.__dict__
        await self.redis.zadd(
            f"cost_metrics:{thread_id}",
            {json.dumps(metric_dict, default=str): metric.timestamp},
        )
        await self.redis.expire(f"cost_metrics:{thread_id}", 86400 * 30)

        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hincrbyfloat(f"budget:{thread_id}", "used", metric.total_cost)
            pipe.hincrbyfloat(f"budget:{thread_id}", "remaining", -metric.total_cost)
            try:
                await pipe.execute()
            except Exception as e:
                logger.warning(f"Budget update failed: {e}")

    async def check_budget(self, context: ExecutionContext, estimated_cost: float) -> bool:
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        if remaining is None:
            return True
        if isinstance(remaining, bytes):
            remaining = remaining.decode()
        try:
            return float(remaining) >= estimated_cost
        except ValueError:
            return True

    async def set_budget(self, context_id: str, budget_limit: float, reset_at: Optional[datetime] = None):
        if budget_limit < 0:
            raise ValueError("Budget negative")
        await self.redis.hset(
            f"budget:{context_id}",
            mapping={
                "budget_limit": budget_limit,
                "used": 0.0,
                "remaining": budget_limit,
                "reset_at": reset_at.isoformat() if reset_at else "",
            },
        )

    async def enforce_limits(self, context: ExecutionContext):
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        if remaining:
            if isinstance(remaining, bytes):
                remaining = remaining.decode()
            try:
                if float(remaining) <= 0:
                    raise RuntimeError(f"Cost budget exhausted for {context.thread_id}")
            except ValueError:
                pass

    async def get_usage_report(self, aggregate_by: str, start: datetime, end: datetime) -> Dict[str, Any]:
        return {
            "aggregated_by": aggregate_by,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "note": "Redis implementation - full aggregation requires scanning",
        }
