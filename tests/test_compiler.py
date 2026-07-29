"""
Tests for compiler layer - SagaWorkflowCompiler, ResourceAwareDagOptimizer
"""

import pytest
from datetime import datetime, timezone

from contracts.core import ExecutionContext, TaskNode, ExecutionDAG
from compiler.saga_compiler import SagaWorkflowCompiler
from compiler.optimizer import ResourceAwareDagOptimizer
from infrastructure.capability_registry import InMemoryCapabilityRegistry, CapabilityProvider
from contracts.core import CapabilityDescriptor


class EchoProvider(CapabilityProvider):
    async def execute(self, capability_id, input_data, context):
        return {"echoed": input_data.get("message", ""), "capability_id": capability_id}


@pytest.fixture
def registry_with_caps():
    registry = InMemoryCapabilityRegistry()
    return registry


@pytest.mark.asyncio
async def test_compile_simple_dag(execution_context, registry_with_caps, sample_plan):
    # Register capability
    desc = CapabilityDescriptor(
        capability_id="test.echo",
        interface_version="1.0.0",
        description="Echo",
        input_schema={"type": "object", "properties": {"message": {"type": "string"}}},
        output_schema={"type": "object"},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.01,
        provider="test-provider",
        compensation_capability="test.echo.compensate",
    )
    await registry_with_caps.register(desc, EchoProvider())
    # Also register compensation capability with minimal provider
    comp_desc = CapabilityDescriptor(
        capability_id="test.echo.compensate",
        interface_version="1.0.0",
        description="Compensate echo",
        input_schema={},
        output_schema={},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.005,
        provider="test-provider",
    )
    await registry_with_caps.register(comp_desc, EchoProvider())

    compiler = SagaWorkflowCompiler(registry_with_caps)
    dag = await compiler.compile_plan(sample_plan, execution_context)

    assert dag.dag_id
    assert len(dag.nodes) == 2
    assert len(dag.edges) == 1
    assert dag.edges[0] == ("step1", "step2")
    assert dag.deterministic_seed
    assert len(dag.deterministic_seed) == 16


@pytest.mark.asyncio
async def test_deterministic_seed(execution_context, registry_with_caps, sample_plan):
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
    await registry_with_caps.register(desc, EchoProvider())

    compiler = SagaWorkflowCompiler(registry_with_caps)

    dag1 = await compiler.compile_plan(sample_plan, execution_context)
    dag2 = await compiler.compile_plan(sample_plan, execution_context)

    # Same plan => same seed
    assert dag1.deterministic_seed == dag2.deterministic_seed

    # Different plan => different seed
    different_plan = {
        "steps": [
            {"step_id": "step1", "capability_id": "test.echo", "input_data": {"message": "different"}, "dependencies": []}
        ]
    }
    dag3 = await compiler.compile_plan(different_plan, execution_context)
    assert dag1.deterministic_seed != dag3.deterministic_seed


@pytest.mark.asyncio
async def test_seed_sanitization(execution_context, registry_with_caps):
    """Ephemeral fields like timestamp should not affect seed."""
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
    await registry_with_caps.register(desc, EchoProvider())
    compiler = SagaWorkflowCompiler(registry_with_caps)

    plan1 = {
        "steps": [
            {
                "step_id": "s1",
                "capability_id": "test.echo",
                "input_data": {"message": "hello", "timestamp": "2024-01-01T00:00:00Z"},
                "dependencies": [],
            }
        ]
    }
    plan2 = {
        "steps": [
            {
                "step_id": "s1",
                "capability_id": "test.echo",
                "input_data": {"message": "hello", "timestamp": "2025-01-01T00:00:00Z"},
                "dependencies": [],
            }
        ]
    }

    dag1 = await compiler.compile_plan(plan1, execution_context)
    dag2 = await compiler.compile_plan(plan2, execution_context)

    # Seeds should be same despite different timestamps
    assert dag1.deterministic_seed == dag2.deterministic_seed


@pytest.mark.asyncio
async def test_cycle_detection(execution_context, registry_with_caps, cyclic_plan):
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
    await registry_with_caps.register(desc, EchoProvider())
    compiler = SagaWorkflowCompiler(registry_with_caps)

    with pytest.raises(ValueError, match="cycle"):
        await compiler.compile_plan(cyclic_plan, execution_context)


@pytest.mark.asyncio
async def test_compile_saga_with_compensation(execution_context, registry_with_caps, sample_plan):
    # Register both forward and compensation caps
    desc = CapabilityDescriptor(
        capability_id="test.echo",
        interface_version="1.0.0",
        description="Echo",
        input_schema={},
        output_schema={},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.1,
        provider="test-provider",
        compensation_capability="test.echo.compensate",
    )
    comp_desc = CapabilityDescriptor(
        capability_id="test.echo.compensate",
        interface_version="1.0.0",
        description="Compensate",
        input_schema={},
        output_schema={},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.05,
        provider="test-provider",
    )
    await registry_with_caps.register(desc, EchoProvider())
    await registry_with_caps.register(comp_desc, EchoProvider())

    compiler = SagaWorkflowCompiler(registry_with_caps)
    saga = await compiler.compile_saga(sample_plan, execution_context)

    assert saga.forward_dag
    assert len(saga.forward_dag.nodes) == 2
    scaffold = saga.compensable_steps
    assert scaffold
    assert len(scaffold) == 2  # Both steps have compensation

    assert saga.compensation_dag is not None
    assert len(saga.compensation_dag.nodes) == 2
    # Compensation should be in reverse order
    # step2 was last, so its compensation should be first
    assert saga.compensation_dag.nodes[0].task_id == "compensate_step2"
    assert saga.compensation_dag.nodes[0].capability_id == "test.echo.compensate"


@pytest.mark.asyncio
async def test_topological_sort(execution_context, registry_with_caps):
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
    await registry_with_caps.register(desc, EchoProvider())
    compiler = SagaWorkflowCompiler(registry_with_caps)

    # Diamond DAG: a -> b, a -> c, b -> d, c -> d
    plan = {
        "steps": [
            {"step_id": "a", "capability_id": "test.echo", "dependencies": []},
            {"step_id": "b", "capability_id": "test.echo", "dependencies": ["a"]},
            {"step_id": "c", "capability_id": "test.echo", "dependencies": ["a"]},
            {"step_id": "d", "capability_id": "test.echo", "dependencies": ["b", "c"]},
        ]
    }

    dag = await compiler.compile_plan(plan, execution_context)
    sorted_ids = compiler._topological_sort(dag)

    # a must come before b,c and b,c before d
    assert sorted_ids.index("a") < sorted_ids.index("b")
    assert sorted_ids.index("a") < sorted_ids.index("c")
    assert sorted_ids.index("b") < sorted_ids.index("d")
    assert sorted_ids.index("c") < sorted_ids.index("d")


@pytest.mark.asyncio
async def test_validate_plan_schema(execution_context, registry_with_caps):
    compiler = SagaWorkflowCompiler(registry_with_caps)

    # Invalid: no steps
    assert compiler._validate_plan_schema({}) is False
    assert compiler._validate_plan_schema({"steps": []}) is False

    # Invalid: missing capability_id
    assert compiler._validate_plan_schema({"steps": [{"step_id": "a"}]}) is False

    # Valid
    assert compiler._validate_plan_schema({"steps": [{"step_id": "a", "capability_id": "cap.a"}]}) is True


class TestOptimizer:
    @pytest.mark.asyncio
    async def test_optimize_preserves_dependencies(self):
        optimizer = ResourceAwareDagOptimizer()
        node_a = TaskNode("a", "cap.a", {}, [], "low", 10.0, 30)
        node_b = TaskNode("b", "cap.b", {}, ["a"], "low", 1.0, 30)
        node_c = TaskNode("c", "cap.c", {}, ["a"], "low", 5.0, 30)
        dag = ExecutionDAG(
            "dag-1",
            [node_a, node_b, node_c],
            [("a", "b"), ("a", "c")],
            "2024-01-01T00:00:00Z",
            "3.0.0",
            "seed123",
        )

        optimized = await optimizer.optimize(dag)

        # Edges preserved
        assert set(optimized.edges) == set(dag.edges)
        # All nodes present
        assert len(optimized.nodes) == 3
        # Topological order preserved: a before b and c
        node_ids = [n.task_id for n in optimized.nodes]
        assert node_ids.index("a") < node_ids.index("b")
        assert node_ids.index("a") < node_ids.index("c")

    @pytest.mark.asyncio
    async def test_parallel_groups(self):
        optimizer = ResourceAwareDagOptimizer()
        # a -> b, a -> c, b -> d, c -> d
        nodes = [
            TaskNode("a", "cap.a", {}, [], "low", 1.0, 30),
            TaskNode("b", "cap.b", {}, ["a"], "low", 1.0, 30),
            TaskNode("c", "cap.c", {}, ["a"], "low", 1.0, 30),
            TaskNode("d", "cap.d", {}, ["b", "c"], "low", 1.0, 30),
        ]
        dag = ExecutionDAG("dag-1", nodes, [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")], "now", "3.0.0", "seed")

        groups = optimizer.get_parallel_groups(dag)
        # Level 0: [a], Level 1: [b,c], Level 2: [d]
        assert len(groups) == 3
        assert set(groups[0]) == {"a"}
        assert set(groups[1]) == {"b", "c"}
        assert set(groups[2]) == {"d"}

    @pytest.mark.asyncio
    async def test_critical_path(self):
        optimizer = ResourceAwareDagOptimizer()
        # a(10) -> b(1) -> d(1)  total 12
        # a(10) -> c(5) -> d(1) total 16 (critical)
        nodes = [
            TaskNode("a", "cap.a", {}, [], "low", 10.0, 30),
            TaskNode("b", "cap.b", {}, ["a"], "low", 1.0, 30),
            TaskNode("c", "cap.c", {}, ["a"], "low", 5.0, 30),
            TaskNode("d", "cap.d", {}, ["b", "c"], "low", 1.0, 30),
        ]
        dag = ExecutionDAG("dag-1", nodes, [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")], "now", "3.0.0", "seed")

        critical = optimizer.estimate_critical_path(dag)
        # Critical path should include c (more expensive than b)
        assert "c" in critical
        assert "a" in critical
        assert "d" in critical
