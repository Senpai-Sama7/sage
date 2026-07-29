# ADOS v3.0 — AI Development Operating System

Enterprise-grade, autonomous AI Development Operating System that orchestrates stateful, tool-native AI agents with zero-trust security, deterministic replayability, self-healing resilience, cost accountability, and continuous learning.

> **Status**: Early implementation — contracts, security primitives, and infrastructure layers implemented. External services (NATS, Postgres, Neo4j) abstracted with in-memory fakes for local testing.

## Quick Start

```bash
# Install base (works without external services)
pip install -e .

# Full stack with all optional deps
pip install -e ".[full]"

# Dev + test
pip install -e ".[all]"

# Run tests (no external deps required)
pytest

# Run gateway (requires REDIS_URL, DATABASE_URL env vars or in-memory fallback)
uvicorn gateway.main:app --reload --port 8080

# Full stack via Docker
docker-compose -f deployment/docker-compose.yml up
```

## Architecture (10 Commandments)

1. Everything is an Event — NATS JetStream event sourcing
2. Everything is a Capability — Redis-backed, schema-validated tool registry
3. Knowledge is Graph-First — Neo4j AST property graph
4. Execution is Deterministic — DAGs with deterministic seeds
5. State is Sacred — Redis, Postgres, JetStream only
6. Security is Zero-Trust — mTLS, JWT, OPA Rego
7. Observability is Mandatory — OpenTelemetry GenAI semconv
8. Failure is Expected — Saga compensation, circuit breakers
9. Artifacts are Immutable — Versioned, hashed
10. Cost is First-Class — Token-level metering

## Project Structure

```
sage/
├── contracts/       # Canonical Pydantic models & Protocols (source of truth)
├── security/        # Encryption, validators, sanitizers
├── infrastructure/  # Event bus, capability registry, idempotency
├── compiler/        # Workflow compiler (Saga + DAG)
├── intelligence/    # Knowledge graph, memory, retrieval, self-healing
├── governance/      # Cost engine, policy
├── gateway/         # FastAPI session gateway
├── observability/   # OTel collector config
├── deployment/      # docker-compose.yml, k8s/ manifests
├── testing/         # Contract + property tests
├── specs/           # PRD, ARCHITECTURE, SPECS, PLANNING, AGENTS.md
└── blueprints/      # Layer-by-layer implementation guides
```

## Non-Negotiable Rules (from specs/AGENTS.md)

- Python 3.11+, Pydantic v2, async-first
- NEVER use print() — use structlog
- NEVER hardcode secrets — env vars only
- ALL mutations via Command + IdempotencyManager
- ALL state changes emit BaseEvent to NATS
- ALL file paths validated by SecurePathValidator
- ALL SQL via parameterized queries (asyncpg)
- ALL external calls via CircuitBreaker + retry

## Environment Variables

```bash
DATABASE_URL=postgresql://ados:password@localhost:5432/ados
REDIS_URL=redis://:password@localhost:6379/0
NATS_URL=nats://localhost:4222
JWT_SECRET=your-secret
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
# docker-compose full stack:
POSTGRES_PASSWORD=...
REDIS_PASSWORD=...
NEO4J_PASSWORD=...
HF_TOKEN=...
VLLM_API_KEY=...
GRAFANA_PASSWORD=...
```

## Verification

```bash
pytest                          # unit + property
pytest -m contract              # contract tests (Pact)
pytest --cov                    # with coverage
```

## Blueprint

Original 4054-line spec: `ADOS_v3.0_The_Complete_Blueprint.txt`
