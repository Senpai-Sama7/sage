"""Shared fixtures for ADOS tests."""

import pytest
import uuid
from datetime import datetime, timezone
from typing import Dict, Any

from contracts.core import (
    ExecutionContext,
    CapabilityDescriptor,
    Command,
)
from contracts.knowledge_graph import GraphEntity, EntityType, GraphRelation, RelationType
from infrastructure.event_bus import InMemoryEventBus
from infrastructure.capability_registry import InMemoryCapabilityRegistry
from intelligence.memory import InMemoryMemoryManager
from intelligence.knowledge_graph import InMemoryKnowledgeGraph
from intelligence.self_healing import SelfHealingEngine, InMemorySelfHealingStore
from governance.cost_engine import InMemoryCostEngine
from compiler.saga_compiler import SagaWorkflowCompiler
from security.encryption import InMemoryKeyManager, SecureEncryption


@pytest.fixture
def execution_context() -> ExecutionContext:
    return ExecutionContext(
        thread_id="test-thread-" + str(uuid.uuid4())[:8],
        session_id="test-session-" + str(uuid.uuid4())[:8],
        user_id="test-user",
        repo_id="test-repo",
        tenant_id="default",
        permissions=["*"],
        cost_budget=100.0,
        deadline=None,
        trace_id=str(uuid.uuid4()),
        span_id=str(uuid.uuid4())[:16],
        capabilities=["*"],
        correlation_id=str(uuid.uuid4()),
        command_id=str(uuid.uuid4()),
    )


@pytest.fixture
def capability_registry() -> InMemoryCapabilityRegistry:
    return InMemoryCapabilityRegistry()


@pytest.fixture
def event_bus() -> InMemoryEventBus:
    return InMemoryEventBus()


@pytest.fixture
def memory_manager() -> InMemoryMemoryManager:
    return InMemoryMemoryManager()


@pytest.fixture
def knowledge_graph() -> InMemoryKnowledgeGraph:
    return InMemoryKnowledgeGraph()


@pytest.fixture
def cost_engine() -> InMemoryCostEngine:
    return InMemoryCostEngine()


@pytest.fixture
def self_healing_store() -> InMemorySelfHealingStore:
    return InMemorySelfHealingStore()


@pytest.fixture
def self_healing_engine(self_healing_store) -> SelfHealingEngine:
    return SelfHealingEngine(store=self_healing_store)


@pytest.fixture
def compiler(capability_registry) -> SagaWorkflowCompiler:
    return SagaWorkflowCompiler(capability_registry=capability_registry)


@pytest.fixture
def key_manager() -> InMemoryKeyManager:
    return InMemoryKeyManager()


@pytest.fixture
def encryption(key_manager) -> SecureEncryption:
    return SecureEncryption(key_manager=key_manager)


@pytest.fixture
def sample_capability() -> CapabilityDescriptor:
    return CapabilityDescriptor(
        capability_id="test.echo",
        interface_version="1.0.0",
        description="Echo capability for testing",
        input_schema={"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        output_schema={"type": "object", "properties": {"echoed": {"type": "string"}}},
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.01,
        provider="test-provider",
        compensation_capability="test.echo.compensate",
    )


@pytest.fixture
def sample_plan() -> Dict[str, Any]:
    return {
        "steps": [
            {
                "step_id": "step1",
                "capability_id": "test.echo",
                "input_data": {"message": "hello"},
                "dependencies": [],
                "timeout": 30,
            },
            {
                "step_id": "step2",
                "capability_id": "test.echo",
                "input_data": {"message": "world"},
                "dependencies": ["step1"],
                "timeout": 30,
            },
        ]
    }


@pytest.fixture
def cyclic_plan() -> Dict[str, Any]:
    return {
        "steps": [
            {"step_id": "a", "capability_id": "test.echo", "dependencies": ["c"]},
            {"step_id": "b", "capability_id": "test.echo", "dependencies": ["a"]},
            {"step_id": "c", "capability_id": "test.echo", "dependencies": ["b"]},
        ]
    }
