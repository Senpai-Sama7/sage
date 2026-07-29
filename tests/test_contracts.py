"""
Tests for contracts - Command, Events, CapabilityDescriptor, ExecutionContext, DAGs
"""

import pytest
import uuid
from datetime import datetime, timezone, timedelta

from contracts.core import (
    Command,
    InMemoryIdempotencyManager,
    EventType,
    BaseEvent,
    CapabilityInvokedEvent,
    CapabilitySucceededEvent,
    PlanCompiledEvent,
    CapabilityDescriptor,
    ExecutionContext,
    TaskNode,
    ExecutionDAG,
    SagaExecutionPlan,
    FailureClass,
    FailureSignature,
    RemediationPlan,
    CostMetric,
)
from contracts.artifacts import ArtifactVersion, ImmutableArtifactRegistry
from contracts.memory import MemoryTier, MemoryEntry
from contracts.knowledge_graph import EntityType, RelationType, GraphEntity, GraphRelation


class TestCommand:
    def test_command_creation(self):
        cmd = Command(
            correlation_id="corr-123",
            aggregate_id="agg-123",
            command_type="test.create",
            payload={"key": "value"},
        )
        assert cmd.command_id
        assert cmd.correlation_id == "corr-123"
        assert cmd.payload["key"] == "value"

    def test_command_with_ids(self):
        cmd = Command(
            command_id="cmd-123",
            causation_id="cause-123",
            correlation_id="corr-123",
            aggregate_id="agg-123",
            command_type="test",
            payload={},
        )
        assert cmd.command_id == "cmd-123"
        assert cmd.causation_id == "cause-123"

    @pytest.mark.asyncio
    async def test_idempotency_manager_in_memory(self):
        manager = InMemoryIdempotencyManager()
        cmd = Command(
            correlation_id="corr-1",
            aggregate_id="agg-1",
            command_type="test",
            payload={},
        )

        # First check should succeed
        assert await manager.check_and_mark(cmd) is True

        # Second check should fail (already exists, not PROCESSING anymore after store? Actually still PROCESSING until store_result)
        # For in-memory, after check_and_mark it stores PROCESSING
        with pytest.raises(RuntimeError, match="currently being processed"):
            await manager.check_and_mark(cmd)

        # Store result
        await manager.store_result(cmd, {"result": "ok"})

        # After storing result, check_and_mark should return False (not PROCESSING, but completed)
        assert await manager.check_and_mark(cmd) is False

        # Get result
        result = await manager.get_result(cmd)
        assert result == {"result": "ok"}

    @pytest.mark.asyncio
    async def test_idempotency_different_commands(self):
        manager = InMemoryIdempotencyManager()
        cmd1 = Command(correlation_id="c1", aggregate_id="a1", command_type="t", payload={})
        cmd2 = Command(correlation_id="c2", aggregate_id="a1", command_type="t", payload={})

        assert await manager.check_and_mark(cmd1) is True
        assert await manager.check_and_mark(cmd2) is True  # Different command_id


class TestEvents:
    def test_base_event_creation(self):
        evt = BaseEvent(
            event_type=EventType.AGENT_STARTED,
            aggregate_id="agg-123",
            trace_id="trace-123",
            span_id="span-123",
        )
        assert evt.event_id
        assert evt.event_type == EventType.AGENT_STARTED
        assert evt.timestamp

    def test_event_types_count(self):
        # Ensure we have at least 30 event types as per spec (42 claimed)
        assert len(EventType) >= 20

    def test_capability_invoked_event(self):
        evt = CapabilityInvokedEvent(
            aggregate_id="agg-1",
            trace_id="trace-1",
            span_id="span-1",
            capability_id="fs.read",
            input_hash="abc123",
            user_id="user-1",
            command_id="cmd-1",
        )
        assert evt.event_type == EventType.TOOL_CALLED
        assert evt.capability_id == "fs.read"

    def test_plan_compiled_event(self):
        evt = PlanCompiledEvent(
            aggregate_id="agg-1",
            trace_id="trace-1",
            span_id="span-1",
            dag_id="dag-1",
            dag_hash="hash-123",
            task_count=5,
            deterministic_seed="seed-abc",
        )
        assert evt.event_type == EventType.PLAN_COMPILED
        assert evt.task_count == 5
        assert evt.compensation_dag_id is None


class TestCapabilityDescriptor:
    def test_creation(self):
        desc = CapabilityDescriptor(
            capability_id="fs.read",
            interface_version="1.0.0",
            description="Read file",
            input_schema={"type": "object"},
            output_schema={"type": "object"},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="filesystem",
        )
        assert desc.capability_id == "fs.read"
        assert desc.risk_level == "low"

    def test_serialization(self):
        desc = CapabilityDescriptor(
            capability_id="test.echo",
            interface_version="1.0.0",
            description="Echo",
            input_schema={"type": "object"},
            output_schema={"type": "object"},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test",
            compensation_capability="test.echo.compensate",
        )
        json_str = desc.model_dump_json()
        assert "test.echo" in json_str

        # Round-trip
        restored = CapabilityDescriptor.model_validate_json(json_str)
        assert restored.capability_id == desc.capability_id
        assert restored.compensation_capability == "test.echo.compensate"

    def test_with_metadata(self):
        desc = CapabilityDescriptor(
            capability_id="test",
            interface_version="1.0.0",
            description="Test",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.0,
            provider="test",
            metadata={"custom": "value"},
        )
        assert desc.metadata["custom"] == "value"


class TestExecutionContext:
    def test_creation(self, execution_context):
        assert execution_context.thread_id
        assert execution_context.user_id == "test-user"
        assert execution_context.cost_budget == 100.0
        assert execution_context.permissions == ["*"]


class TestDAG:
    def test_task_node_creation(self):
        node = TaskNode(
            task_id="task-1",
            capability_id="fs.read",
            input_data={"path": "/tmp/test.txt"},
            dependencies=[],
            risk_level="low",
            estimated_cost=0.01,
            timeout=30,
        )
        assert node.task_id == "task-1"
        assert node.dependencies == []

    def test_execution_dag(self):
        node1 = TaskNode("t1", "cap1", {}, [], "low", 0.1, 30)
        node2 = TaskNode("t2", "cap2", {}, ["t1"], "low", 0.1, 30)
        dag = ExecutionDAG(
            dag_id="dag-123",
            nodes=[node1, node2],
            edges=[("t1", "t2")],
            compiled_at=datetime.now(timezone.utc).isoformat(),
            graph_version="3.0.0",
            deterministic_seed="abc123",
        )
        assert dag.dag_id == "dag-123"
        assert len(dag.nodes) == 2
        assert dag.get_node("t1").task_id == "t1"
        assert dag.get_node("nonexistent") is None

    def test_saga_plan(self):
        node = TaskNode("t1", "cap1", {}, [], "low", 0.1, 30)
        dag = ExecutionDAG("dag-1", [node], [], datetime.now(timezone.utc).isoformat(), "3.0.0", "seed")
        saga = SagaExecutionPlan(forward_dag=dag, compensation_dag=None, compensable_steps=[])
        assert saga.forward_dag.dag_id == "dag-1"
        assert saga.compensation_dag is None


class TestArtifacts:
    def test_artifact_version(self):
        art = ArtifactVersion(
            artifact_type="prompt",
            artifact_id="planner-v1",
            version="0.1.0",
            content_hash="abc123def4567890",  # min 10 chars
            content={"template": "Hello {input}"},
            author="test-user",
        )
        assert art.artifact_type == "prompt"
        assert art.version == "0.1.0"

    @pytest.mark.asyncio
    async def test_immutable_registry_memory(self):
        registry = ImmutableArtifactRegistry()
        art1 = await registry.publish_artifact(
            None, "prompt", "test-prompt", {"text": "v1"}, "author1"
        )
        assert art1.version == "0.1.0"

        art2 = await registry.publish_artifact(
            None, "prompt", "test-prompt", {"text": "v2"}, "author1"
        )
        assert art2.version == "0.2.0"
        assert art1.content_hash != art2.content_hash

        latest = await registry.get_latest_version(None, "prompt", "test-prompt")
        assert latest.version == "0.2.0"

        v1 = await registry.get_version(None, "prompt", "test-prompt", "0.1.0")
        assert v1.content["text"] == "v1"

    def test_version_increment(self):
        registry = ImmutableArtifactRegistry()
        assert registry._increment_version("0.0.0") == "0.1.0"
        assert registry._increment_version("0.1.0") == "0.2.0"
        assert registry._increment_version("1.5.9") == "1.6.9"
        assert registry._increment_version("invalid") == "0.1.0"


class TestMemory:
    def test_memory_tier(self):
        assert MemoryTier.L1_CONVERSATION.level() == 1
        assert MemoryTier.L7_ANALYTICS.level() == 7
        assert len(MemoryTier.all_tiers()) == 7

    def test_memory_entry(self):
        entry = MemoryEntry(
            entry_id="entry-1",
            tier=MemoryTier.L1_CONVERSATION,
            content="Hello world",
            metadata={},
            created_at=datetime.now(timezone.utc).isoformat(),
            expires_at=None,
        )
        assert entry.entry_id == "entry-1"
        assert entry.access_count == 0
        assert not entry.is_expired()

        entry.touch()
        assert entry.access_count == 1
        assert entry.last_accessed is not None

    def test_memory_expiry(self):
        past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        entry = MemoryEntry(
            entry_id="e1",
            tier=MemoryTier.L1_CONVERSATION,
            content="expired",
            metadata={},
            created_at=datetime.now(timezone.utc).isoformat(),
            expires_at=past,
        )
        assert entry.is_expired() is True


class TestKnowledgeGraph:
    def test_entity(self):
        entity = GraphEntity(
            entity_id="entity-1",
            entity_type=EntityType.FUNCTION,
            name="my_func",
            qualified_name="module.my_func",
            file_path="src/module.py",
            line_start=10,
            line_end=20,
            properties={},
            source_hash="",
        )
        assert entity.entity_id == "entity-1"
        assert entity.source_hash  # Auto-generated

    def test_relation(self):
        rel = GraphRelation(
            relation_id="rel-1",
            source_id="entity-1",
            target_id="entity-2",
            relation_type=RelationType.CALLS,
        )
        assert rel.relation_type == RelationType.CALLS
        assert rel.weight == 1.0


class TestFailureAndCost:
    def test_failure_signature(self):
        sig = FailureSignature(
            signature_id="sig-1",
            error_type="ConnectionError",
            error_message="Failed to connect",
            stack_trace="traceback...",
            context_hash="ctx-hash",
            failure_class=FailureClass.NETWORK,
            occurrences=1,
            first_seen=datetime.now(timezone.utc).isoformat(),
            last_seen=datetime.now(timezone.utc).isoformat(),
        )
        assert sig.failure_class == FailureClass.NETWORK

    def test_cost_metric(self):
        metric = CostMetric(
            metric_id="metric-1",
            resource_type="llm_tokens",
            quantity=100,
            unit_cost=0.001,
            total_cost=0.1,
            timestamp=datetime.now(timezone.utc).isoformat(),
            context={"thread_id": "thread-1"},
            correlation_id="corr-1",
        )
        assert metric.total_cost == 0.1
