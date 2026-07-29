# AGENTS.md — Sage / ADOS v3.0

## Repo state

Early implementation workspace — now **fully installable and tested**. Python 3.11+, Pydantic v2, async-first.
- **Build**: `pyproject.toml` exists. `pip install -e ".[all]"` installs everything. `pytest` runs 115 tests (2 skipped).
- **Coverage**: 68% overall. Core compiler 96%+, contracts 70%+, security 69%+.
- **Blueprint**: `ADOS_v3.0_The_Complete_Blueprint.txt` (4054 lines) + `specs/` + `blueprints/`
- **Implemented**: `contracts/` (validated Pydantic + dataclasses), `security/` (AES-GCM fixed + validators), `infrastructure/` (event bus, capability registry, idempotency, circuit breaker), `compiler/` (Saga + optimizer), `intelligence/` (memory 7-tier, KG, retrieval, self-healing), `governance/` (cost engine), `gateway/` (FastAPI with resilient Redis fallback)
- **No `.git`** yet, `k8s/` exists but empty, `deployment/docker-compose.yml` exists (requires env vars).

## Commands

```bash
pip install -e ".[all]"                # install
pytest tests/ testing/ -v               # 115 passed, 2 skipped (pact, hypothesis optional)
pytest --cov                            # coverage
python -c "import contracts, security" # import check
uvicorn gateway.main:app --reload       # gateway (works without Redis via fallback)
```

## opencode.json

Pinned to `xai/grok-4.3`, 200k context, loads:
`specs/AGENTS.md`, `PRD.md`, `ARCHITECTURE.md`, `SPECS.md`, `PLANNING.md`

`specs/AGENTS.md` is authoritative for non-negotiable rules:
- NEVER print() — use structlog
- NEVER hardcode secrets — env vars
- ALL mutations via Command + IdempotencyManager
- ALL state changes emit BaseEvent
- ALL paths via SecurePathValidator
- ALL SQL parameterized (asyncpg)
- ALL external calls via CircuitBreaker + retry

## Critical fixes applied (security audit)

- **AES-GCM AAD bug**: encrypt used timestamp in AAD but decrypt used only version — now both use version only, verified roundtrip.
- **Neo4j eval() RCE**: `eval(props["properties"])` replaced with `json.loads` + warning.
- **Frozen dataclass mutation**: `TaskNode.__dict__["dependencies"]` replaced with `dataclasses.replace`.
- **SecretRedactor closure bug**: loop closure capturing late binding — fixed with factory function.
- **CostEngine double-count**: `used += cost` then `used = limit - remaining` double counted — fixed to derive used from remaining.
- **Path traversal**: removed `str.startswith()` checks, now only `relative_to()` (secure).
- **Gateway leaks**: health endpoint sanitized in production, JWT weak default warns, rate limiting added, request size limits (4KB sessions, 8KB tasks), UUID validation on IDs, locks on in-memory stores.
- **Memory leaks**: rate limit store, circuit breaker, idempotency, memory tier all have bounded eviction + LRU.
- **Deprecation**: `asyncio.iscoroutinefunction` -> `inspect.iscoroutinefunction`.
- **Performance**: memory search, KG traverse, etc. copy data out of lock before heavy work; iterative DFS not recursive for cycles; event bus tracks background tasks.
- **Validation**: all contracts have size/length checks, Pydantic validators prevent DoS (payload 1MB, content 5MB, IDs 128 chars, etc).

## Architecture notes

- `get_event_bus(nats_url)` factory returns InMemoryEventBus if NATS not available — tests run without any external service.
- `InMemoryCapabilityRegistry` has `_lock` for thread safety + bounded rate limit store (10k entries) + periodic cleanup.
- `AdvancedCircuitBreaker` has max_entries 1000 with LRU eviction and `cleanup_expired()`.
- All in-memory stores have `clear()` for testing and `max_entries` bounds.
- Gateway `ResilientRedisWrapper` switches to fallback permanently after first Redis connection failure — ensures tests pass without Redis.

## Env vars

`DATABASE_URL`, `REDIS_URL` (or memory fallback), `JWT_SECRET` (required in production), `OTEL_EXPORTER_OTLP_ENDPOINT`, `ENV=production|development`, for docker-compose full stack: `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `NEO4J_PASSWORD`, `HF_TOKEN`, `VLLM_API_KEY`, `GRAFANA_PASSWORD`, `ADOS_ENCRYPTION_KEY` (base64 32 bytes).

## Known gaps (not bugs, deferred by spec)

- `k8s/` empty — no manifests yet (Phase 5 in PLANNING.md).
- `deployment/docker-compose.yml` references `./opa/policies:/policies` and `./otel-collector-config.yaml` but OTel config is in `observability/` — needs volume path fix for full stack.
- Gateway has no real JWT auth yet (HTTPBearer placeholder).
- SelfHealingEngine `apply_remediation` is stub (no actual capability invocations).
- Retrieval vector store is mock (no Qdrant integration).
- No SBOM/cosign supply-chain yet.
