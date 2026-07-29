# blueprints/cost_engine.md
# Cost Engine with Redis Sorted Sets and Budget Enforcement

```python
# governance/cost_engine.py
import json
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import redis.asyncio as redis
from collections import defaultdict
from contracts.core import CostMetric, ExecutionContext

class CostEngine:
    def __init__(self, redis_url: str):
        self.redis = redis.from_url(redis_url, max_connections=50)

    async def record_usage(self, metric: CostMetric):
        await self.redis.zadd(f"cost_metrics:{metric.context.get('thread_id','unknown')}",
                              {json.dumps(metric.__dict__): metric.timestamp})
        await self.redis.expire(f"cost_metrics:{metric.context.get('thread_id','unknown')}", 86400*30)
        async with self.redis.pipeline(transaction=True) as pipe:
            await pipe.hincrbyfloat(f"budget:{metric.context.get('thread_id')}", "used", metric.total_cost)
            await pipe.hincrbyfloat(f"budget:{metric.context.get('thread_id')}", "remaining", -metric.total_cost)
            await pipe.execute()

    async def check_budget(self, context: ExecutionContext, estimated_cost: float) -> bool:
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        return not (remaining and float(remaining) < estimated_cost)

    async def set_budget(self, context_id: str, budget_limit: float, reset_at: Optional[datetime] = None):
        await self.redis.hset(f"budget:{context_id}", mapping={
            "budget_limit": budget_limit, "budget_used": 0.0, "budget_remaining": budget_limit,
            "reset_at": reset_at.isoformat() if reset_at else None
        })

    async def enforce_limits(self, context: ExecutionContext):
        remaining = await self.redis.hget(f"budget:{context.thread_id}", "remaining")
        if remaining and float(remaining) <= 0:
            raise RuntimeError(f"Cost budget exhausted for {context.thread_id}")
```
