# ADOS v3.0 Technical Specifications (SPECS)

## 1. Architecture Paradigm

- **Event-Driven**: Every state mutation emits a typed `BaseEvent` to NATS JetStream.
- **Capability-Based**: Tools are isolated behind `CapabilityRegistry`. No direct imports or calls.
- **Knowledge-First**: Codebase is a living Neo4j property graph. Agents query relationships.
- **Deterministic**: Plans compile to DAGs with seeds. Replay produces identical results.
- **Zero-Trust**: mTLS + OAuth2/JWT + OPA Rego on every request and capability invocation.

## 2. Tech Stack (Authoritative)

| Layer | Technology | Version/Notes |
|-------|------------|---------------|
| Language | Python | 3.11+ (async-first, Pydantic v2) |
| Orchestration | LangGraph | PostgresSaver (encrypted checkpoints) |
| API Gateway | FastAPI + uvicorn | OpenAPI 3.1, OTel instrumentation |
| Event Bus | NATS JetStream | 3 replicas, 7-day retention |
| State / Cache | Redis Cluster | mTLS, Lua scripts for atomic ops |
| Primary DB | PostgreSQL | 15, asyncpg, row-level security |
| Knowledge Graph | Neo4j | 5.x + APOC, AST ingestion |
| Vector DB | Qdrant | Hybrid search (BM25 + Vector + Graph) |
| LLM Inference | vLLM | xgrammar structured outputs |
| Policy Engine | OPA | Rego sidecar per pod |
| Observability | OpenTelemetry | GenAI semantic conventions |
| Tracing | Jaeger | OTLP gRPC |
| Metrics | Prometheus | + custom cost & capability metrics |
| Logs | Loki | Structured JSON |
| Dashboards | Grafana | Enterprise dashboards |
| Secrets | External Secrets + KMS | AES-256-GCM envelope encryption |
| IaC / GitOps | Kubernetes + ArgoCD | Istio service mesh |
| Supply Chain | Cosign + SBOM | SLSA provenance attestation |

## 3. Canonical Data Models (Must Match contracts/ exactly)

See `contracts/core.py`, `contracts/artifacts.py`, `contracts/knowledge_graph.py`, `contracts/memory.py` for the authoritative Pydantic models and Protocols.

Key models that every implementation must use without modification:
- `Command` (idempotency)
- `BaseEvent` + `EventType` enum (42 event types)
- `CapabilityDescriptor`
- `ExecutionContext`
- `TaskNode` + `ExecutionDAG` + `SagaExecutionPlan`
- `FailureSignature` + `RemediationPlan`
- `CostMetric`
- `ArtifactVersion`
- `GraphEntity` + `GraphRelation`
- `MemoryEntry` + `MemoryTier` enum (7 tiers)

## 4. Security & Hardening Requirements

- AES-256-GCM envelope encryption with key rotation (see `security/encryption.py`)
- `SecurePathValidator` prevents symlink traversal and path escape
- `SQLSanitizer` — parameterized queries only, identifier validation
- Supply chain: SBOM (CycloneDX), cosign image signing, SLSA provenance
- Runtime: non-root, read-only FS, dropped capabilities, seccomp RuntimeDefault, NetworkPolicies

## 5. Reliability Patterns (Mandatory)

- Adaptive retry via `tenacity` (success-rate aware)
- `AdvancedCircuitBreaker` with half-open canary testing
- Saga orchestrator with automatic compensation DAG execution
- IdempotencyManager (Redis SETNX + result caching)

## 6. Performance Requirements

- p95 capability routing < 200ms
- Multi-level cache (L1 in-memory, L2 Redis) for LLM responses, ASTs, embeddings
- Resource-aware DAG scheduler (K8s metrics + GPU awareness)
- Connection pooling: asyncpg (min 10 / max 50), redis (max 100)

## 7. Observability Contract

Every service MUST emit:
- OpenTelemetry traces with GenAI attributes (`gen_ai.*`, `cost.*`)
- Structured JSON logs with `trace_id`, `span_id`, `correlation_id`
- Metrics: task rate, latency histograms, cost per task, capability health, failure rate by type

## 8. Testing Mandate

- Contract tests (Pact) for every capability interface
- Property-based tests (`hypothesis`) — DAG never produces cycles, seeds are deterministic
- Replay-based regression harness — 100% of historical bundles must replay cleanly
