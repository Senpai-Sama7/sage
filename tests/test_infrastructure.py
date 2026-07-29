"""
Tests for infrastructure layer - event bus, capability registry, idempotency, circuit breaker
"""

import pytest
import asyncio
import uuid
from datetime import datetime, timezone

from contracts.core import BaseEvent, EventType, CapabilityDescriptor, ExecutionContext
from infrastructure.event_bus import InMemoryEventBus
from infrastructure.capability_registry import (
    InMemoryCapabilityRegistry,
    CapabilityProvider,
    AdvancedCircuitBreaker,
    CircuitBreakerState,
)
from infrastructure.idempotency import InMemoryIdempotencyManager
from contracts.core import Command


class EchoProvider(CapabilityProvider):
    async def execute(self, capability_id, input_data, context):
        return {"echoed": input_data.get("message", ""), "capability_id": capability_id}


class FailingProvider(CapabilityProvider):
    def __init__(self, fail_times=1):
        self.fail_times = fail_times
        self.call_count = 0

    async def execute(self, capability_id, input_data, context):
        self.call_count += 1
        if self.call_count <= self.fail_times:
            raise RuntimeError("Simulated failure")
        return {"success": True, "call_count": self.call_count}


class TestEventBus:
    @pytest.mark.asyncio
    async def test_publish_and_replay(self):
        bus = InMemoryEventBus()
        await bus.connect()

        event = BaseEvent(
            event_type=EventType.AGENT_STARTED,
            aggregate_id="agg-123",
            trace_id="trace-123",
            span_id="span-123",
            correlation_id="corr-123",
        )

        await bus.publish(event)
        events = await bus.get_all_events()
        assert len(events) == 1
        assert events[0].aggregate_id == "agg-123"

        # Replay
        replayed = []
        async for evt in bus.replay("agg-123"):
            replayed.append(evt)
        assert len(replayed) == 1
        assert replayed[0].event_id == event.event_id

        await bus.close()

    @pytest.mark.asyncio
    async def test_replay_filters_by_aggregate(self):
        bus = InMemoryEventBus()
        await bus.connect()

        for agg_id in ["agg-1", "agg-2", "agg-1"]:
            evt = BaseEvent(
                event_type=EventType.TASK_EXECUTED,
                aggregate_id=agg_id,
                trace_id="trace-1",
                span_id="span-1",
            )
            await bus.publish(evt)

        # Only agg-1 should be returned
        agg1_events = []
        async for evt in bus.replay("agg-1"):
            agg1_events.append(evt)
        assert len(agg1_events) == 2

        agg2_events = []
        async for evt in bus.replay("agg-2"):
            agg2_events.append(evt)
        assert len(agg2_events) == 1

    @pytest.mark.asyncio
    async def test_subscribe(self):
        bus = InMemoryEventBus()
        await bus.connect()

        received = []

        async def handler(event: BaseEvent):
            received.append(event)

        await bus.subscribe(EventType.TASK_EXECUTED, handler)

        evt = BaseEvent(
            event_type=EventType.TASK_EXECUTED,
            aggregate_id="agg-1",
            trace_id="trace-1",
            span_id="span-1",
        )
        await bus.publish(evt)

        # Give some time for async handler
        await asyncio.sleep(0.1)

        assert len(received) == 1
        assert received[0].event_type == EventType.TASK_EXECUTED

    @pytest.mark.asyncio
    async def test_purge(self):
        bus = InMemoryEventBus()
        await bus.connect()
        evt = BaseEvent(
            event_type=EventType.AGENT_STARTED,
            aggregate_id="agg-1",
            trace_id="trace-1",
            span_id="span-1",
        )
        await bus.publish(evt)
        assert len(await bus.get_all_events()) == 1
        await bus.purge()
        assert len(await bus.get_all_events()) == 0


class TestCapabilityRegistry:
    @pytest.mark.asyncio
    async def test_register_and_resolve(self):
        registry = InMemoryCapabilityRegistry()
        desc = CapabilityDescriptor(
            capability_id="test.echo",
            interface_version="1.0.0",
            description="Echo",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test-provider",
        )
        await registry.register(desc, EchoProvider())

        resolved = await registry.resolve("test.echo")
        assert resolved.capability_id == "test.echo"

    @pytest.mark.asyncio
    async def test_resolve_not_found(self):
        registry = InMemoryCapabilityRegistry()
        with pytest.raises(ValueError, match="not found"):
            await registry.resolve("nonexistent.cap")

    @pytest.mark.asyncio
    async def test_discover(self):
        registry = InMemoryCapabilityRegistry()
        for cap_id in ["fs.read", "fs.write", "git.clone"]:
            desc = CapabilityDescriptor(
                capability_id=cap_id,
                interface_version="1.0.0",
                description="Test",
                input_schema={},
                output_schema={},
                risk_level="low",
                requires_approval=False,
                cost_estimate=0.01,
                provider="test",
            )
            await registry.register(desc, EchoProvider())

        fs_caps = await registry.discover("fs.*")
        assert len(fs_caps) == 2

        all_caps = await registry.discover("*")
        assert len(all_caps) == 3

    @pytest.mark.asyncio
    async def test_invoke_success(self, execution_context):
        registry = InMemoryCapabilityRegistry()
        desc = CapabilityDescriptor(
            capability_id="test.echo",
            interface_version="1.0.0",
            description="Echo",
            input_schema={
                "type": "object",
                "properties": {"message": {"type": "string"}},
                "required": ["message"],
            },
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test-provider",
        )
        await registry.register(desc, EchoProvider())

        result = await registry.invoke("test.echo", {"message": "hello"}, execution_context)
        assert result["echoed"] == "hello"

    @pytest.mark.asyncio
    async def test_invoke_schema_validation(self, execution_context):
        registry = InMemoryCapabilityRegistry()
        desc = CapabilityDescriptor(
            capability_id="test.strict",
            interface_version="1.0.0",
            description="Strict",
            input_schema={
                "type": "object",
                "properties": {"age": {"type": "integer", "minimum": 0}},
                "required": ["age"],
            },
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test-provider",
        )
        await registry.register(desc, EchoProvider())

        # Valid
        result = await registry.invoke("test.strict", {"age": 25}, execution_context)
        assert result is not None

        # Invalid - age should be integer, not string (if jsonschema available)
        # If jsonschema not installed, validation is skipped - so check
        try:
            import jsonschema

            with pytest.raises(ValueError, match="Invalid input"):
                await registry.invoke("test.strict", {"age": "not a number"}, execution_context)
        except ImportError:
            pytest.skip("jsonschema not available")

    @pytest.mark.asyncio
    async def test_rate_limiting(self, execution_context):
        registry = InMemoryCapabilityRegistry()
        desc = CapabilityDescriptor(
            capability_id="test.echo",
            interface_version="1.0.0",
            description="Echo",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test-provider",
        )
        await registry.register(desc, EchoProvider())

        # Exhaust rate limit (default 100 per 60s) - we'll set low limit via internal method
        # Test with custom limit by directly calling _check_rate_limit
        # For integration test, invoke many times and expect eventually rate limited
        # But 100 is high for test, so we test the method directly

        for i in range(5):
            assert await registry._check_rate_limit("user-1", "test.echo", limit=5, window=60) is True

        # 6th should fail
        assert await registry._check_rate_limit("user-1", "test.echo", limit=5, window=60) is False

    @pytest.mark.asyncio
    async def test_budget_check(self, execution_context):
        registry = InMemoryCapabilityRegistry()
        registry.set_budget(execution_context.thread_id, 0.05)

        desc = CapabilityDescriptor(
            capability_id="test.expensive",
            interface_version="1.0.0",
            description="Expensive",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.1,  # More than budget
            provider="test-provider",
        )
        await registry.register(desc, EchoProvider())

        with pytest.raises(RuntimeError, match="budget"):
            await registry.invoke("test.expensive", {}, execution_context)

        # Cheap one should pass
        desc2 = CapabilityDescriptor(
            capability_id="test.cheap",
            interface_version="1.0.0",
            description="Cheap",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test-provider",
        )
        await registry.register(desc2, EchoProvider())
        result = await registry.invoke("test.cheap", {}, execution_context)
        assert result is not None


class TestCircuitBreaker:
    @pytest.mark.asyncio
    async def test_closed_to_open(self):
        cb = AdvancedCircuitBreaker(failure_threshold=2, recovery_timeout=0.1, success_threshold=1)

        # Fail twice - should open
        async def failing_func():
            raise RuntimeError("fail")

        with pytest.raises(RuntimeError):
            await cb.call("test-key", failing_func)
        assert cb.get_state("test-key") == CircuitBreakerState.CLOSED  # Still closed after 1 failure

        with pytest.raises(RuntimeError):
            await cb.call("test-key", failing_func)
        assert cb.get_state("test-key") == CircuitBreakerState.OPEN  # Now open

        # Next call should fail immediately with circuit open
        with pytest.raises(RuntimeError, match="OPEN"):
            await cb.call("test-key", failing_func)

    @pytest.mark.asyncio
    async def test_half_open_recovery(self):
        cb = AdvancedCircuitBreaker(failure_threshold=1, recovery_timeout=0.1, success_threshold=1)

        async def failing_func():
            raise RuntimeError("fail")

        async def success_func():
            return "ok"

        # Cause open
        with pytest.raises(RuntimeError):
            await cb.call("test-key", failing_func)
        assert cb.get_state("test-key") == CircuitBreakerState.OPEN

        # Wait for recovery timeout
        await asyncio.sleep(0.15)

        # Should transition to half-open and allow call
        result = await cb.call("test-key", success_func)
        assert result == "ok"
        assert cb.get_state("test-key") == CircuitBreakerState.CLOSED

    @pytest.mark.asyncio
    async def test_success_resets_failures(self):
        cb = AdvancedCircuitBreaker(failure_threshold=3, recovery_timeout=10)

        async def failing_func():
            raise RuntimeError("fail")

        async def success_func():
            return "ok"

        # Fail once
        with pytest.raises(RuntimeError):
            await cb.call("test-key", failing_func)
        assert cb.get_state("test-key") == CircuitBreakerState.CLOSED

        # Success should reset counter
        await cb.call("test-key", success_func)
        # Now need 3 failures again to open
        for _ in range(2):
            with pytest.raises(RuntimeError):
                await cb.call("test-key", failing_func)
            assert cb.get_state("test-key") == CircuitBreakerState.CLOSED

        with pytest.raises(RuntimeError):
            await cb.call("test-key", failing_func)
        assert cb.get_state("test-key") == CircuitBreakerState.OPEN


class TestIdempotency:
    @pytest.mark.asyncio
    async def test_in_memory_idempotency(self):
        manager = InMemoryIdempotencyManager()
        cmd = Command(correlation_id="corr-1", aggregate_id="agg-1", command_type="test", payload={})

        assert await manager.check_and_mark(cmd) is True

        # Duplicate while PROCESSING
        with pytest.raises(RuntimeError):
            await manager.check_and_mark(cmd)

        await manager.store_result(cmd, {"status": "done"})

        # After stored, returns False (already completed)
        assert await manager.check_and_mark(cmd) is False

        result = await manager.get_result(cmd)
        assert result["status"] == "done"

    @pytest.mark.asyncio
    async def test_clear(self):
        manager = InMemoryIdempotencyManager()
        cmd = Command(correlation_id="c1", aggregate_id="a1", command_type="t", payload={})
        await manager.check_and_mark(cmd)
        await manager.clear()
        # After clear, should be able to mark again
        assert await manager.check_and_mark(cmd) is True
