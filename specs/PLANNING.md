# ADOS v3.0 Implementation Planning & Phased Roadmap

## Phase 1: Foundation & Contracts (Week 1-2)

**Goal**: Establish immutable contracts, security primitives, and core infrastructure.

**Tasks**:
1. Create directory structure and `opencode.json`
2. Implement `contracts/core.py` — Command, BaseEvent, EventType, ExecutionContext, CapabilityDescriptor, IdempotencyManager
3. Implement `contracts/artifacts.py` — ArtifactVersion + ImmutableArtifactRegistry
4. Implement `security/encryption.py` — SecureEncryption (AES-256-GCM) + KeyManager
5. Implement `security/validators.py` — SecurePathValidator + SQLSanitizer
6. Write pytest tests for all contracts and validators (target 100% coverage on these modules)
7. Set up PostgreSQL schema with indexes (`migrations/001_initial_schema.sql`)
8. Set up Redis Cluster + NATS JetStream (docker-compose baseline)

**Exit Criteria**:
- All contracts import cleanly and validate
- Encryption round-trips correctly with key rotation
- Path validator blocks symlink escapes and traversal
- Database migrations apply without error

## Phase 2: Core Infrastructure (Week 3-4)

**Goal**: Event-driven backbone + capability execution surface.

**Tasks**:
1. Implement `infrastructure/event_bus.py` — NATSEventBus with JetStream, durable consumers, replay by aggregate_id
2. Implement `infrastructure/capability_registry.py` — RedisCapabilityRegistry with rate limiting, schema validation, cost checking, SecurePathValidator integration
3. Implement `infrastructure/idempotency.py` — IdempotencyManager (full)
4. Create Session Gateway (`gateway/main.py`) — FastAPI + JWT + mTLS + OPA check + health endpoint
5. Write contract tests (Pact) for filesystem capability
6. Add property-based tests for idempotency and event publishing

**Exit Criteria**:
- Events published and replayed successfully
- Capability invocation goes through all gates (rate, schema, cost, policy)
- Gateway health check returns 200 with DB/Redis status

## Phase 3: Orchestration & Intelligence (Week 5-6)

**Goal**: Workflow compilation, saga support, knowledge graph, memory.

**Tasks**:
1. Implement `compiler/saga_compiler.py` — SagaWorkflowCompiler with forward + compensation DAGs, Kahn cycle detection, deterministic seed
2. Implement `compiler/optimizer.py` — ResourceAwareDagOptimizer (K8s metrics)
3. Implement `intelligence/knowledge_graph.py` — KnowledgeGraphStore (Neo4j) with entity/relation ingestion + impact analysis
4. Implement `intelligence/memory.py` — MemoryManager (7-tier hierarchy, consolidation, decay)
5. Implement `intelligence/retrieval.py` — HybridRetriever (BM25 + Vector + Graph + reranker)
6. Wire LangGraph Supervisor with PostgresSaver checkpoints

**Exit Criteria**:
- Plans compile to DAGs without cycles
- Compensation DAG executes correctly on failure
- Knowledge graph queries return correct impact sets
- Memory consolidation moves entries between tiers

## Phase 4: Autonomy & Governance (Week 7-8)

**Goal**: Self-healing, cost control, continuous learning, policy automation.

**Tasks**:
1. Implement `intelligence/self_healing.py` — SelfHealingEngine (failure classification, sanitization, LLM remediation generation, outcome recording)
2. Implement `governance/cost_engine.py` — CostEngine (Redis sorted sets, budget enforcement, usage reports)
3. Implement `learning/engine.py` — ContinuousLearningEngine (trace collection, pattern extraction, policy/prompt updates)
4. Integrate OPA sidecar with Rego policies for tool whitelisting and risk levels
5. Add supply-chain workflow (SBOM + cosign + SLSA)

**Exit Criteria**:
- Failures are classified and remediation plans generated with >70% success rate on retry
- Cost budgets are enforced in real time
- Learning cycle completes and updates at least one policy/prompt

## Phase 5: Deployment, Observability & Hardening (Week 9-10)

**Goal**: Production-ready deployment, full observability, compliance.

**Tasks**:
1. Create `docker-compose.yml` with all services (Postgres, Redis, NATS, Neo4j, Qdrant, vLLM, OPA, OTel, Jaeger, Prometheus, Grafana)
2. Create `k8s/` manifests (Namespace, Deployments, HPAs, NetworkPolicies, Istio)
3. Configure OpenTelemetry Collector with GenAI semantic conventions
4. Create Grafana dashboards (Task rate, Model latency P95, Cost per task, Capability health, Failure pie)
5. Implement replay-based regression test harness
6. Run full security scan (trivy + cosign verify)
7. Execute property-based + contract + replay test suites

**Exit Criteria**:
- `docker-compose up` brings healthy stack
- `kubectl apply -f k8s/` succeeds
- All traces/metrics/logs visible in observability stack
- 100% replay success on historical bundles
- Zero critical/high vulnerabilities in images

## Ongoing: Agent Coding Rules (from specs/AGENTS.md)

- Read specs/ before writing any code
- Implement exactly the contracts defined — no deviations
- Use adaptive retry + circuit breaker on all external calls
- Emit OpenTelemetry spans with GenAI attributes on every operation
- Update knowledge graph after every code change
- Never commit secrets or encryption keys
