"""
Tests for governance layer - cost engine
"""

import pytest
from datetime import datetime, timezone, timedelta

from governance.cost_engine import InMemoryCostEngine
from contracts.core import CostMetric, ExecutionContext
import uuid


@pytest.fixture
def cost_context():
    return ExecutionContext(
        thread_id="test-thread-cost",
        session_id="session-123",
        user_id="user-1",
        repo_id="repo-1",
        tenant_id="default",
        permissions=["*"],
        cost_budget=10.0,
        deadline=None,
        trace_id=str(uuid.uuid4()),
        span_id="span-123",
        capabilities=["*"],
        correlation_id="corr-123",
        command_id="cmd-123",
    )


class TestCostEngine:
    @pytest.mark.asyncio
    async def test_record_usage(self, cost_context):
        engine = InMemoryCostEngine()

        metric = CostMetric(
            metric_id="m1",
            resource_type="llm_tokens",
            quantity=100,
            unit_cost=0.001,
            total_cost=0.1,
            timestamp=datetime.now(timezone.utc).isoformat(),
            context={"thread_id": cost_context.thread_id},
            correlation_id=cost_context.correlation_id,
        )

        await engine.record_usage(metric)

        usage = await engine.get_thread_usage(cost_context.thread_id)
        assert usage["total_cost"] == 0.1
        assert usage["count"] == 1

    @pytest.mark.asyncio
    async def test_budget_enforcement(self, cost_context):
        engine = InMemoryCostEngine()
        await engine.set_budget(cost_context.thread_id, 1.0)

        # Should pass if within budget
        assert await engine.check_budget(cost_context, 0.5) is True

        # Record usage that exceeds budget
        metric = CostMetric(
            metric_id="m1",
            resource_type="llm_tokens",
            quantity=1000,
            unit_cost=0.001,
            total_cost=1.5,
            timestamp=datetime.now(timezone.utc).isoformat(),
            context={"thread_id": cost_context.thread_id},
            correlation_id="corr-1",
        )
        await engine.record_usage(metric)

        # Now remaining should be negative
        assert await engine.check_budget(cost_context, 0.1) is False

        # Enforce should raise
        with pytest.raises(RuntimeError, match="budget exhausted"):
            await engine.enforce_limits(cost_context)

    @pytest.mark.asyncio
    async def test_set_budget(self):
        engine = InMemoryCostEngine()
        await engine.set_budget("thread-1", 5.0)

        usage = await engine.get_thread_usage("thread-1")
        assert usage["budget"]["budget_limit"] == 5.0
        assert usage["budget"]["remaining"] == 5.0

    @pytest.mark.asyncio
    async def test_usage_report(self, cost_context):
        engine = InMemoryCostEngine()

        now = datetime.now(timezone.utc)
        start = now - timedelta(hours=1)
        end = now + timedelta(hours=1)

        # Record multiple metrics with different resource types
        for i, res_type in enumerate(["llm_tokens", "storage", "llm_tokens"]):
            metric = CostMetric(
                metric_id=f"m{i}",
                resource_type=res_type,
                quantity=100,
                unit_cost=0.001,
                total_cost=0.1 * (i + 1),
                timestamp=now.isoformat(),
                context={"thread_id": cost_context.thread_id},
                correlation_id=f"corr-{i}",
            )
            await engine.record_usage(metric)

        report = await engine.get_usage_report("resource_type", start, end)
        assert report["total_cost"] == pytest.approx(0.6)  # 0.1+0.2+0.3
        assert report["total_metrics"] == 3
        assert "llm_tokens" in report["breakdown"]
        assert "storage" in report["breakdown"]

    @pytest.mark.asyncio
    async def test_check_budget_no_budget_set(self, cost_context):
        """If no budget set, should check against context cost_budget."""
        engine = InMemoryCostEngine()

        # Context has budget 10.0
        assert await engine.check_budget(cost_context, 5.0) is True
        assert await engine.check_budget(cost_context, 15.0) is False

    @pytest.mark.asyncio
    async def test_enforce_with_context_budget(self, cost_context):
        """Enforce should also check context budget if no explicit budget set."""
        engine = InMemoryCostEngine()

        # Record usage exceeding context budget (10.0)
        for i in range(5):
            metric = CostMetric(
                metric_id=f"m{i}",
                resource_type="llm",
                quantity=1000,
                unit_cost=0.01,
                total_cost=3.0,  # 5 * 3 = 15 > 10
                timestamp=datetime.now(timezone.utc).isoformat(),
                context={"thread_id": cost_context.thread_id},
                correlation_id="corr-1",
            )
            await engine.record_usage(metric)

        with pytest.raises(RuntimeError, match="Context budget exceeded"):
            await engine.enforce_limits(cost_context)

    @pytest.mark.asyncio
    async def test_clear(self, cost_context):
        engine = InMemoryCostEngine()
        metric = CostMetric(
            metric_id="m1",
            resource_type="llm",
            quantity=1,
            unit_cost=1,
            total_cost=1,
            timestamp=datetime.now(timezone.utc).isoformat(),
            context={"thread_id": cost_context.thread_id},
            correlation_id="corr-1",
        )
        await engine.record_usage(metric)
        assert (await engine.get_thread_usage(cost_context.thread_id))["count"] == 1

        await engine.clear()
        assert (await engine.get_thread_usage(cost_context.thread_id))["count"] == 0
