# AGENTS.md — ADOS v3.0 Implementation Workspace

## Purpose

This directory contains the complete, decomposed specification for building **ADOS v3.0** — an enterprise-grade AI Development Operating System. A coding CLI agent (e.g., opencode, Aider, Cursor) can use these files as the single source of truth to autonomously implement the entire system end-to-end with 100% fidelity.

## Repository Structure

```
sage/
├── opencode.json              # Agent config (points here)
├── AGENTS.md                  # This file (root instructions)
├── specs/                     # High-level requirements & architecture
│   ├── PRD.md
│   ├── ARCHITECTURE.md
│   ├── SPECS.md
│   ├── PLANNING.md
│   └── AGENTS.md              # Coding agent instructions
├── contracts/                 # Canonical Pydantic models & Protocols
│   ├── core.py
│   ├── artifacts.py
│   ├── knowledge_graph.py
│   └── memory.py
├── blueprints/                # Layer-by-layer implementation blueprints
│   ├── gateway.md
│   ├── event_bus.md
│   ├── capability_registry.md
│   ├── workflow_compiler.md
│   ├── self_healing.md
│   ├── cost_engine.md
│   └── learning_engine.md
├── deployment/                # Docker, K8s, observability configs
│   ├── docker-compose.yml
│   └── k8s/
├── security/                  # Encryption, validators, supply-chain
├── observability/             # OTel, logging, dashboards
└── testing/                   # Contract tests, property tests, replay harness
```

## How a Coding Agent Should Work

1. **Read specs/ first** — Start with `PRD.md`, `ARCHITECTURE.md`, `SPECS.md` to understand vision, components, and contracts.
2. **Read contracts/** — Implement exactly the Pydantic models and Protocols defined here. Never deviate.
3. **Follow blueprints/** — Each `.md` file contains verified, production-grade implementation code + security hardening.
4. **Respect cross-cutting concerns** — All code must use:
   - Event sourcing via NATS JetStream
   - Idempotency via `IdempotencyManager`
   - Zero-trust via OPA + mTLS
   - Observability via OpenTelemetry + structured logs
   - Cost metering via `CostEngine`
5. **Never invent** — If a detail is missing, it is intentionally deferred. Do not add speculative features.

## Non-Negotiable Rules

- **Python 3.11+**, **Pydantic v2**, **async-first**
- **NEVER** use `print()`. Always use `structlog` or `logging`
- **NEVER** hardcode secrets. Use environment variables only
- **ALL** mutations go through `Command` + `IdempotencyManager`
- **ALL** state changes emit a `BaseEvent` to NATS
- **ALL** file paths validated by `SecurePathValidator`
- **ALL** SQL uses parameterized queries via `asyncpg`
- **ALL** external calls protected by `AdvancedCircuitBreaker` + adaptive retry

## Verification Checklist (Run After Every Phase)

- [ ] `pytest tests/contracts/` — all contract tests pass
- [ ] `pytest tests/properties/` — property-based tests pass (no cycles, deterministic seeds)
- [ ] Replay harness completes with 0 regressions
- [ ] `docker-compose up` brings up full stack healthy
- [ ] `kubectl apply -f k8s/` deploys without errors
- [ ] All traces visible in Jaeger, metrics in Prometheus, logs in Loki

## Source of Truth

The original 4054-line blueprint is archived as `ADOS_v3.0_The_Complete_Blueprint.txt`. All specs here are derived from it with zero information loss. When in doubt, the contracts/ and blueprints/ are authoritative for implementation.
