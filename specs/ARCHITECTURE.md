# ADOS v3.0 Architecture Decision Records (ADRs) & High-Level Design

## ADR-001: Event Sourcing with NATS JetStream
**Status**: Accepted
**Decision**: Use NATS JetStream with file-based persistence, 7-day retention, 3 replicas.
**Rationale**: Durable, replayable event log for state reconstruction, debugging, and learning.

## ADR-002: Redis as Primary Ephemeral State Store
**Status**: Accepted
**Decision**: Redis Cluster with mTLS for sessions, rate limits, budgets, cache.
**Rationale**: Sub-millisecond latency for hot paths; Lua scripts for atomic operations.

## ADR-003: LangGraph for Workflow Orchestration
**Status**: Accepted
**Decision**: LangGraph + PostgresSaver (encrypted) for stateful, checkpointable, interruptible execution.
**Rationale**: Native support for human-in-the-loop, time-travel debugging, and saga patterns.

## ADR-004: OPA for Policy Enforcement
**Status**: Accepted
**Decision**: Open Policy Agent (Rego) deployed as sidecar. All capability invocations and approvals evaluated by OPA.
**Rationale**: Declarative, version-controlled, auditable policy engine decoupled from code.

## ADR-005: Knowledge Graph as Source of Truth for Code
**Status**: Accepted
**Decision**: Neo4j stores AST-parsed entities (Function, Class, Module, Test, Endpoint) and relations (CALLS, IMPORTS, TESTS, DEPENDS_ON).
**Rationale**: Agents reason over relationships, not files. Enables impact analysis and precise retrieval.

## ADR-006: Capability-Based Tool Access (No Direct Calls)
**Status**: Accepted
**Decision**: All tools are registered capabilities with typed schemas, risk levels, compensation hooks, and policy gates.
**Rationale**: Zero-trust, auditability, rate limiting, cost tracking, and safe sandboxing.

## ADR-007: Deterministic Execution via Compiled DAGs + Seeds
**Status**: Accepted
**Decision**: LLM plans are compiled into `ExecutionDAG` with deterministic seeds (hash of plan structure only). Same inputs + seed = identical execution.
**Rationale**: Reproducibility for debugging, testing, and compliance.

## ADR-008: Saga Transactions for All Destructive Operations
**Status**: Accepted
**Decision**: Every mutating workflow generates a forward DAG + compensation DAG. Failures trigger automatic rollback via compensation capabilities.
**Rationale**: Guaranteed consistency even across distributed services.

## ADR-009: Multi-Model Router with Cost Awareness
**Status**: Accepted
**Decision**: Router selects model based on task type, required quality, token cost, latency SLO, and cache hit rate.
**Rationale**: Cost is a first-class metric. Optimizer considers total cost of ownership.

## ADR-010: 7-Tier Memory Hierarchy
**Status**: Accepted
**Decision**: L1 (Conversation) → L2 (Working) → L3 (Project) → L4 (Repository) → L5 (Semantic) → L6 (Failure) → L7 (Analytics). Consolidation moves entries between tiers based on age/access.
**Rationale**: Prevents context window explosion while preserving critical long-term knowledge.

## Component Interaction (High-Level)

```
User/CLI/API
    ↓ (JWT + mTLS)
Session Gateway (FastAPI)
    ↓ (OPA check)
Planner → Workflow Compiler → ExecutionDAG + CompensationDAG
    ↓
Supervisor (LangGraph) executes via Capability Registry
    ↓ (policy + schema + cost + rate-limit checks)
MCP Servers / Kubernetes Jobs / vLLM / Git / DB
    ↓ (all state changes)
NATS JetStream (event sourcing) → Projections → Knowledge Graph, Memory, Learning
    ↓
OpenTelemetry (GenAI SemConv) → Jaeger / Prometheus / Loki / Grafana
```

## Request Lifecycle (End-to-End)

1. User submits task → Gateway creates session + correlation_id
2. OPA evaluates request policy
3. Planner generates raw plan (LLM)
4. Compiler validates, compiles to DAG, generates compensation DAG, computes deterministic seed
5. Supervisor executes DAG node-by-node via Capability Registry
6. Every capability invocation: rate-limit → schema → cost → OPA → execute → record cost → emit event
7. On failure: Self-Healing classifies, generates remediation, applies or escalates
8. On completion: emit completion event, update knowledge graph, trigger learning cycle
9. Response returned with artifacts + trace_id for full replay
