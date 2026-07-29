"""
testing/test_properties.py - Property-based tests with graceful fallback.
"""

import pytest
import uuid

try:
    from hypothesis import given, strategies as st, settings, HealthCheck

    HYPOTHESIS_AVAILABLE = True
except ImportError:
    HYPOTHESIS_AVAILABLE = False

from compiler.saga_compiler import SagaWorkflowCompiler
from infrastructure.capability_registry import InMemoryCapabilityRegistry
from contracts.core import CapabilityDescriptor, ExecutionContext


def make_context():
    return ExecutionContext(
        thread_id="test-thread",
        session_id="test-session",
        user_id="test-user",
        repo_id="test-repo",
        tenant_id="default",
        permissions=["*"],
        cost_budget=100.0,
        deadline=None,
        trace_id=str(uuid.uuid4()),
        span_id="span-123",
        capabilities=["*"],
        correlation_id=str(uuid.uuid4()),
        command_id=str(uuid.uuid4()),
    )


def make_registry():
    return InMemoryCapabilityRegistry()


if HYPOTHESIS_AVAILABLE:

    @pytest.mark.asyncio
    @given(
        st.lists(
            st.tuples(
                st.text(min_size=1, max_size=10, alphabet="abcdefghijklmnopqrstuvwxyz"),
                st.lists(
                    st.text(min_size=1, max_size=10, alphabet="abcdefghijklmnopqrstuvwxyz"),
                    max_size=3,
                ),
            ),
            max_size=20,
        )
    )
    @settings(max_examples=50, suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])
    async def test_dag_compiler_never_creates_cycles_property(tasks):
        seen = set()
        steps = []
        for step_id, deps in tasks:
            if step_id in seen:
                continue
            seen.add(step_id)
            steps.append({"step_id": step_id, "capability_id": "test.echo", "dependencies": deps})

        if not steps:
            return

        plan = {"steps": steps}
        registry = make_registry()
        desc = CapabilityDescriptor(
            capability_id="test.echo",
            interface_version="1.0.0",
            description="Echo",
            input_schema={},
            output_schema={},
            risk_level="low",
            requires_approval=False,
            cost_estimate=0.01,
            provider="test",
        )
        await registry.register(desc, type("P", (), {"execute": lambda self, *a, **k: {"ok": True}})())

        compiler = SagaWorkflowCompiler(registry)
        context = make_context()

        try:
            dag = await compiler.compile_plan(plan, context)
            assert not compiler._has_cycle(dag.nodes, dag.edges)
        except ValueError as e:
            assert "cycle" in str(e).lower()

else:

    def test_dag_compiler_never_creates_cycles_property():
        pytest.skip("hypothesis not installed")


@pytest.mark.asyncio
async def test_dag_compiler_deterministic_seed_property():
    """Deterministic seed test - always runnable."""
    registry = make_registry()
    desc = CapabilityDescriptor(
        capability_id="test.echo",
        interface_version="1.0.0",
        description="Echo",
        input_schema={},
        output_schema={},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.01,
        provider="test",
    )
    await registry.register(desc, type("P", (), {"execute": lambda self, *a, **k: {"ok": True}})())
    compiler = SagaWorkflowCompiler(registry)
    context = make_context()

    plan = {
        "steps": [
            {"step_id": "a", "capability_id": "test.echo", "dependencies": []},
            {"step_id": "b", "capability_id": "test.echo", "dependencies": ["a"]},
        ]
    }

    dag1 = await compiler.compile_plan(plan, context)
    dag2 = await compiler.compile_plan(plan, context)
    assert dag1.deterministic_seed == dag2.deterministic_seed


@pytest.mark.asyncio
async def test_dag_compiler_no_cycle_simple():
    registry = make_registry()
    desc = CapabilityDescriptor(
        capability_id="test.echo",
        interface_version="1.0.0",
        description="Echo",
        input_schema={},
        output_schema={},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.01,
        provider="test",
    )
    await registry.register(desc, type("P", (), {"execute": lambda self, *a, **k: {"ok": True}})())

    compiler = SagaWorkflowCompiler(registry)
    context = make_context()

    plan = {
        "steps": [
            {"step_id": "a", "capability_id": "test.echo", "dependencies": []},
            {"step_id": "b", "capability_id": "test.echo", "dependencies": ["a"]},
            {"step_id": "c", "capability_id": "test.echo", "dependencies": ["a"]},
        ]
    }
    dag = await compiler.compile_plan(plan, context)
    assert len(dag.nodes) == 3
    assert not compiler._has_cycle(dag.nodes, dag.edges)

    cyclic_plan = {
        "steps": [
            {"step_id": "a", "capability_id": "test.echo", "dependencies": ["c"]},
            {"step_id": "b", "capability_id": "test.echo", "dependencies": ["a"]},
            {"step_id": "c", "capability_id": "test.echo", "dependencies": ["b"]},
        ]
    }
    with pytest.raises(ValueError, match="cycle"):
        await compiler.compile_plan(cyclic_plan, context)


@pytest.mark.asyncio
async def test_has_cycle_unit():
    from contracts.core import TaskNode

    registry = make_registry()
    compiler = SagaWorkflowCompiler(registry)

    nodes = [
        TaskNode("a", "cap.a", {}, [], "low", 0.1, 30),
        TaskNode("b", "cap.b", {}, ["a"], "low", 0.1, 30),
    ]
    edges = [("a", "b")]
    assert compiler._has_cycle(nodes, edges) is False

    nodes_cycle = [
        TaskNode("a", "cap.a", {}, ["b"], "low", 0.1, 30),
        TaskNode("b", "cap.b", {}, ["a"], "low", 0.1, 30),
    ]
    edges_cycle = [("b", "a"), ("a", "b")]
    assert compiler._has_cycle(nodes_cycle, edges_cycle) is True

    assert compiler._has_cycle([], []) is False

    nodes_self = [TaskNode("a", "cap.a", {}, ["a"], "low", 0.1, 30)]
    edges_self = [("a", "a")]
    assert compiler._has_cycle(nodes_self, edges_self) is True
