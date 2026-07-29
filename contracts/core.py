"""
contracts/core.py - Canonical contracts for ADOS v3.0
Fixed: validation, bounded inputs, secure defaults, no DoS vectors
"""

from __future__ import annotations

from typing import Protocol, Any, AsyncIterator, Dict, List, Optional, Union, Callable
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
import uuid
from pydantic import BaseModel, Field, ConfigDict, field_validator
import json


class Command(BaseModel):
    """Base command with idempotency support - with validation"""

    model_config = ConfigDict(frozen=False)

    command_id: str = Field(default_factory=lambda: str(uuid.uuid4()), max_length=128)
    causation_id: Optional[str] = Field(default=None, max_length=128)
    correlation_id: str = Field(..., min_length=1, max_length=128)
    aggregate_id: str = Field(..., min_length=1, max_length=256)
    command_type: str = Field(..., min_length=1, max_length=100, pattern=r"^[a-zA-Z_][a-zA-Z0-9_\.\-]*$")
    payload: Dict[str, Any]
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("payload")
    @classmethod
    def validate_payload_size(cls, v):
        # Prevent DoS via huge payload
        try:
            payload_str = json.dumps(v, default=str)
            if len(payload_str) > 1024 * 1024:  # 1MB
                raise ValueError(f"Payload too large: {len(payload_str)} bytes")
            if len(v) > 1000:
                raise ValueError("Payload has too many keys")
        except (TypeError, ValueError) as e:
            if "too large" in str(e) or "too many" in str(e):
                raise
            raise ValueError(f"Payload not JSON serializable: {e}") from e
        return v

    @field_validator("command_id", "correlation_id", "aggregate_id")
    @classmethod
    def validate_id_format(cls, v):
        if not v or not v.strip():
            raise ValueError("ID cannot be empty")
        # Prevent path traversal in IDs
        if ".." in v or "/" in v or "\\" in v:
            raise ValueError(f"Invalid ID format: {v[:50]}")
        return v.strip()


class IdempotencyManager:
    """Redis-backed idempotency key management with validation."""

    def __init__(self, redis_client):
        self.redis = redis_client

    async def check_and_mark(self, command: Command, ttl: int = 86400) -> bool:
        if not 1 <= ttl <= 86400 * 7:
            raise ValueError(f"TTL out of range [1, 7 days]: {ttl}")

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        if len(key) > 512:
            raise ValueError("Idempotency key too long")

        try:
            acquired = await self.redis.set(key, "PROCESSING", nx=True, ex=ttl)
            if acquired is None:
                acquired = True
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
        result_json = json.dumps(result, default=str)
        if len(result_json) > 10 * 1024 * 1024:
            raise ValueError(f"Result too large: {len(result_json)}")
        await self.redis.set(key, result_json, ex=ttl)

    async def get_result(self, command: Command) -> Optional[Dict[str, Any]]:
        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        try:
            data = await self.redis.get(key)
            if data is None or data == "PROCESSING":
                return None
            if isinstance(data, bytes):
                data = data.decode()
            return json.loads(data)
        except json.JSONDecodeError:
            return None
        except Exception as e:
            raise RuntimeError(f"Failed to get result: {e}") from e


class InMemoryIdempotencyManager:
    """In-memory implementation - thread safe, bounded"""

    def __init__(self, max_entries: int = 10000):
        import asyncio

        self._store: Dict[str, tuple[str, float, float]] = {}
        self._max_entries = max_entries
        self._lock = asyncio.Lock()

    async def check_and_mark(self, command: Command, ttl: int = 86400) -> bool:
        if not 1 <= ttl <= 86400 * 7:
            raise ValueError(f"TTL out of range: {ttl}")

        import time

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        async with self._lock:
            # Cleanup expired
            now = time.time()
            expired = [k for k, (_, created, stored_ttl) in self._store.items() if now - created > stored_ttl]
            for k in expired:
                self._store.pop(k, None)

            if key in self._store:
                value, _, _ = self._store[key]
                if value == "PROCESSING":
                    raise RuntimeError(f"Command {command.command_id} is currently being processed by another worker")
                return False

            if len(self._store) >= self._max_entries:
                oldest = sorted(self._store.keys(), key=lambda k: self._store[k][1])[: self._max_entries // 10]
                for old in oldest:
                    self._store.pop(old, None)

            self._store[key] = ("PROCESSING", time.time(), ttl)
            return True

    async def store_result(self, command: Command, result: Dict[str, Any], ttl: int = 86400):
        import time

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        result_json = json.dumps(result, default=str)
        if len(result_json) > 1024 * 1024:
            raise ValueError("Result too large")
        async with self._lock:
            self._store[key] = (result_json, time.time(), ttl)

    async def get_result(self, command: Command) -> Optional[Dict[str, Any]]:
        import time

        key = f"idempotency:{command.aggregate_id}:{command.command_id}"
        async with self._lock:
            if key not in self._store:
                return None
            value, created, ttl = self._store[key]
            if time.time() - created > ttl:
                del self._store[key]
                return None
            if value == "PROCESSING":
                return None
            try:
                return json.loads(value)
            except json.JSONDecodeError:
                return None


# ----------------- Event System (Typed) -----------------
class EventType(str, Enum):
    AGENT_STARTED = "agent.started"
    PLAN_GENERATED = "plan.generated"
    PLAN_COMPILED = "plan.compiled"
    TASK_SCHEDULED = "task.scheduled"
    TASK_EXECUTED = "task.executed"
    TASK_RETRIED = "task.retried"
    TASK_CANCELLED = "task.cancelled"
    TOOL_CALLED = "tool.called"
    TOOL_COMPLETED = "tool.completed"
    TOOL_FAILED = "tool.failed"
    PATCH_SUCCEEDED = "patch.succeeded"
    ROLLBACK_NEEDED = "rollback.needed"
    CHECKPOINT_CREATED = "checkpoint.created"
    REPLAY_COMPLETED = "replay.completed"
    FAILURE_DETECTED = "failure.detected"
    FAILURE_CLASSIFIED = "failure.classified"
    REMEDIATION_GENERATED = "remediation.generated"
    REMEDIATION_APPLIED = "remediation.applied"
    APPROVAL_REQUESTED = "approval.requested"
    APPROVAL_GRANTED = "approval.granted"
    APPROVAL_DENIED = "approval.denied"
    COST_EXCEEDED = "cost.exceeded"
    COST_RECORDED = "cost.recorded"
    KNOWLEDGE_UPDATED = "knowledge.updated"
    LEARNING_CYCLE_COMPLETED = "learning.cycle.completed"
    POLICY_UPDATED = "policy.updated"
    SAGA_STARTED = "saga.started"
    SAGA_COMPENSATING = "saga.compensating"
    SAGA_COMPLETED = "saga.completed"


class BaseEvent(BaseModel):
    model_config = ConfigDict(frozen=False)

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()), max_length=128)
    event_type: EventType
    aggregate_id: str = Field(..., min_length=1, max_length=256)
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat(), max_length=100)
    trace_id: str = Field(..., min_length=1, max_length=128)
    span_id: str = Field(..., min_length=1, max_length=64)
    correlation_id: Optional[str] = Field(default=None, max_length=128)
    causation_id: Optional[str] = Field(default=None, max_length=128)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("aggregate_id", "trace_id", "span_id")
    @classmethod
    def validate_id(cls, v):
        if not v or not v.strip():
            raise ValueError("ID cannot be empty")
        if ".." in v or "/" in v:
            raise ValueError(f"Invalid ID format: {v[:50]}")
        return v.strip()

    @field_validator("metadata")
    @classmethod
    def validate_metadata_size(cls, v):
        if len(v) > 100:
            raise ValueError("Metadata too many keys")
        try:
            meta_str = json.dumps(v, default=str)
            if len(meta_str) > 10 * 1024:
                raise ValueError("Metadata too large")
        except Exception as e:
            if "too large" in str(e) or "too many" in str(e):
                raise
        return v


class CapabilityInvokedEvent(BaseEvent):
    event_type: EventType = EventType.TOOL_CALLED
    capability_id: str = Field(..., max_length=256)
    input_hash: str = Field(..., max_length=256)
    user_id: str = Field(..., max_length=128)
    command_id: str = Field(..., max_length=128)


class CapabilitySucceededEvent(BaseEvent):
    event_type: EventType = EventType.TOOL_COMPLETED
    capability_id: str = Field(..., max_length=256)
    output_hash: str = Field(..., max_length=256)
    latency_ms: float = Field(..., ge=0, le=3600000)
    cost: float = Field(..., ge=0, le=10000)
    command_id: str = Field(..., max_length=128)


class PlanCompiledEvent(BaseEvent):
    event_type: EventType = EventType.PLAN_COMPILED
    dag_id: str = Field(..., max_length=128)
    dag_hash: str = Field(..., max_length=256)
    task_count: int = Field(..., ge=0, le=10000)
    deterministic_seed: str = Field(..., max_length=64)
    compensation_dag_id: Optional[str] = Field(default=None, max_length=128)


class EventBus(Protocol):
    async def publish(self, event: BaseEvent) -> None: ...
    async def subscribe(self, event_type: EventType, handler: Callable, queue_group: Optional[str] = None) -> None: ...
    async def replay(self, aggregate_id: str, from_timestamp: Optional[str] = None) -> AsyncIterator[BaseEvent]: ...


# ----------------- Capability Registry -----------------
@dataclass(frozen=True)
class CapabilityDescriptor:
    capability_id: str
    interface_version: str
    description: str
    input_schema: Dict[str, Any]
    output_schema: Dict[str, Any]
    risk_level: str
    requires_approval: bool
    cost_estimate: float
    provider: str
    compensation_capability: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        # Validation
        if not self.capability_id or len(self.capability_id) > 256:
            raise ValueError(f"Invalid capability_id: {self.capability_id}")
        if not self.capability_id.replace(".", "").replace("_", "").replace("-", "").isalnum():
            # More lenient: allow dot, underscore, hyphen, alphanumeric
            if any(c in self.capability_id for c in [" ", "/", "\\", ";"]):
                raise ValueError(f"Invalid capability_id format: {self.capability_id}")
        if len(self.description) > 2048:
            raise ValueError("Description too long")
        if self.cost_estimate < 0 or self.cost_estimate > 10000:
            raise ValueError(f"Invalid cost_estimate: {self.cost_estimate}")
        if self.risk_level not in ("low", "medium", "high", "critical"):
            raise ValueError(f"Invalid risk_level: {self.risk_level}")
        if len(self.provider) > 128 or not self.provider:
            raise ValueError(f"Invalid provider: {self.provider}")
        if len(self.input_schema) > 1000 or len(self.output_schema) > 1000:
            raise ValueError("Schema too large")

    def model_dump(self) -> Dict[str, Any]:
        return asdict(self)

    def model_dump_json(self) -> str:
        return json.dumps(self.model_dump(), sort_keys=True, default=str)

    @classmethod
    def model_validate(cls, data: Dict[str, Any]) -> "CapabilityDescriptor":
        return cls(**data)

    @classmethod
    def model_validate_json(cls, json_data: Union[str, bytes]) -> "CapabilityDescriptor":
        if isinstance(json_data, bytes):
            json_data = json_data.decode()
        try:
            data = json.loads(json_data)
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON: {e}") from e
        if len(json_data) > 1024 * 1024:
            raise ValueError("JSON too large")
        return cls(**data)


class CapabilityRegistry(Protocol):
    async def register(self, descriptor: CapabilityDescriptor, provider: Any) -> None: ...
    async def discover(self, capability_pattern: str) -> List[CapabilityDescriptor]: ...
    async def resolve(self, capability_id: str, version: Optional[str] = None) -> CapabilityDescriptor: ...
    async def invoke(self, capability_id: str, input_data: Dict[str, Any], context: "ExecutionContext") -> Dict[str, Any]: ...


@dataclass(frozen=True)
class ExecutionContext:
    thread_id: str
    session_id: str
    user_id: str
    repo_id: str
    tenant_id: str
    permissions: List[str]
    cost_budget: float
    deadline: Optional[datetime]
    trace_id: str
    span_id: str
    capabilities: List[str]
    correlation_id: str
    command_id: str

    def __post_init__(self):
        # Validate budgets
        if self.cost_budget < 0 or self.cost_budget > 1_000_000:
            raise ValueError(f"Invalid cost_budget: {self.cost_budget}")
        # Validate no empty critical IDs
        if not self.thread_id or not self.session_id or not self.user_id:
            raise ValueError("thread_id, session_id, user_id required")


@dataclass(frozen=True)
class TaskNode:
    task_id: str
    capability_id: str
    input_data: Dict[str, Any]
    dependencies: List[str]
    risk_level: str
    estimated_cost: float
    timeout: int
    resource_requirements: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.task_id or len(self.task_id) > 128:
            raise ValueError(f"Invalid task_id: {self.task_id}")
        if self.estimated_cost < 0 or self.estimated_cost > 10000:
            raise ValueError(f"Invalid cost: {self.estimated_cost}")
        if self.timeout <= 0 or self.timeout > 3600:
            raise ValueError(f"Invalid timeout: {self.timeout}")
        if self.risk_level not in ("low", "medium", "high", "critical"):
            raise ValueError(f"Invalid risk_level: {self.risk_level}")


@dataclass(frozen=True)
class ExecutionDAG:
    dag_id: str
    nodes: List[TaskNode]
    edges: List[tuple]
    compiled_at: str
    graph_version: str
    deterministic_seed: str

    def __post_init__(self):
        if not self.dag_id or len(self.dag_id) > 128:
            raise ValueError(f"Invalid dag_id: {self.dag_id}")
        if len(self.nodes) > 1000:
            raise ValueError(f"DAG too large: {len(self.nodes)} nodes")
        if len(self.edges) > 10000:
            raise ValueError(f"DAG too many edges: {len(self.edges)}")

    def get_node(self, task_id: str) -> Optional[TaskNode]:
        for n in self.nodes:
            if n.task_id == task_id:
                return n
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dag_id": self.dag_id,
            "nodes": [asdict(n) for n in self.nodes],
            "edges": self.edges,
            "compiled_at": self.compiled_at,
            "graph_version": self.graph_version,
            "deterministic_seed": self.deterministic_seed,
        }


@dataclass(frozen=True)
class SagaExecutionPlan:
    forward_dag: ExecutionDAG
    compensation_dag: Optional[ExecutionDAG]
    compensable_steps: List[str]

    def __post_init__(self):
        if len(self.compensable_steps) > 1000:
            raise ValueError("Too many compensable steps")


class WorkflowCompiler(Protocol):
    async def compile_plan(self, plan: Dict[str, Any], context: ExecutionContext) -> ExecutionDAG: ...
    async def compile_saga(self, plan: Dict[str, Any], context: ExecutionContext) -> SagaExecutionPlan: ...
    async def optimize(self, dag: ExecutionDAG) -> ExecutionDAG: ...
    async def validate(self, dag: ExecutionDAG, policies: List[str]) -> bool: ...


class FailureClass(str, Enum):
    INFRASTRUCTURE = "infrastructure"
    NETWORK = "network"
    MODEL = "model"
    CAPABILITY = "capability"
    POLICY = "policy"
    RESOURCE = "resource"
    USER = "user"


@dataclass(frozen=True)
class FailureSignature:
    signature_id: str
    error_type: str
    error_message: str
    stack_trace: str
    context_hash: str
    failure_class: FailureClass
    occurrences: int
    first_seen: str
    last_seen: str

    def __post_init__(self):
        if not self.signature_id or len(self.signature_id) > 64:
            raise ValueError("Invalid signature_id")
        if self.occurrences < 0:
            raise ValueError("occurrences must be >=0")


@dataclass(frozen=True)
class RemediationPlan:
    plan_id: str
    signature_id: str
    root_cause_hypothesis: str
    remediation_steps: List[Dict[str, Any]]
    confidence: float
    success_rate: float
    last_attempted: Optional[str]
    attempts: int = 0

    def __post_init__(self):
        if not self.plan_id or len(self.plan_id) > 128:
            raise ValueError("Invalid plan_id")
        if not 0 <= self.confidence <= 1:
            raise ValueError(f"confidence must be in [0,1], got {self.confidence}")
        if not 0 <= self.success_rate <= 1:
            raise ValueError(f"success_rate must be in [0,1], got {self.success_rate}")
        if len(self.remediation_steps) > 100:
            raise ValueError("Too many remediation steps")
        if len(self.root_cause_hypothesis) > 5000:
            raise ValueError("Hypothesis too long")


class SelfHealingEngine(Protocol):
    async def analyze_failure(self, error: Exception, context: ExecutionContext) -> FailureSignature: ...
    async def classify_failure(self, error: Exception) -> FailureClass: ...
    async def generate_remediation(self, signature: FailureSignature) -> Optional[RemediationPlan]: ...
    async def apply_remediation(self, plan: RemediationPlan, context: ExecutionContext) -> bool: ...
    async def record_outcome(self, plan_id: str, success: bool) -> None: ...


@dataclass(frozen=True)
class CostMetric:
    metric_id: str
    resource_type: str
    quantity: float
    unit_cost: float
    total_cost: float
    timestamp: str
    context: Dict[str, Any]
    correlation_id: str

    def __post_init__(self):
        if not self.metric_id or len(self.metric_id) > 128:
            raise ValueError("Invalid metric_id")
        if self.quantity < 0 or self.unit_cost < 0 or self.total_cost < 0:
            raise ValueError("Cost values must be >=0")
        if self.total_cost > 100000:
            raise ValueError(f"total_cost too large: {self.total_cost}")


class CostEngine(Protocol):
    async def record_usage(self, metric: CostMetric) -> None: ...
    async def check_budget(self, context: ExecutionContext, estimated_cost: float) -> bool: ...
    async def get_usage_report(self, aggregate_by: str, start: datetime, end: datetime) -> Dict[str, Any]: ...
    async def enforce_limits(self, context: ExecutionContext) -> None: ...
    async def set_budget(self, context_id: str, budget_limit: float, reset_at: Optional[datetime] = None) -> None: ...
