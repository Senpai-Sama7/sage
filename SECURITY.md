# Security Policy for ADOS v3.0

## Audited Vulnerabilities — Fixed

This codebase has been audited for common security issues. The following were found and fixed:

### Critical (Fixed)

- **AES-GCM AAD Mismatch** (`security/encryption.py`): Encrypt used `timestamp + version` as AAD, decrypt used only `version`. This caused decryption to always fail (cryptographic DoS). Fixed: both now use only 4-byte key_version as AAD, verified roundtrip.

- **Neo4j eval() RCE** (`intelligence/knowledge_graph.py`): Production Neo4j implementation used `eval(props["properties"])` to parse properties stored as string. This is arbitrary code execution if DB is compromised. Fixed: replaced with `json.loads` + secure error handling. Properties now stored via `json.dumps`.

- **Frozen Dataclass Mutation** (`compiler/saga_compiler.py`): Used `node.__dict__["dependencies"] = [...]` to mutate frozen dataclass, breaking immutability contract. Fixed: uses `dataclasses.replace()` to create new instances.

### High (Fixed)

- **SecretRedactor Closure Bug** (`security/validators.py`): Loop variable `group_idx` captured by closure late-binding, causing all replacers to use last pattern's group index. Fixed: factory function `make_replacer(idx)` with default arg capture.

- **CostEngine Double-Count** (`governance/cost_engine.py`): Did `used += cost` then `used = limit - remaining` (double count). Fixed: only track `remaining`, derive `used = limit - remaining`.

- **Path Traversal via str.startswith** (`security/validators.py`, `gateway/main.py`): Used `str(resolved).startswith(str(root))` which is bypassable via `/allowed_root_evil`. Fixed: only `relative_to()` check (secure).

- **Gateway Error Leakage** (`gateway/main.py`): Health endpoint returned `str(e)` exposing internal DB/Redis errors in production. Fixed: sanitizes to generic message in production, detailed only in dev.

- **Weak JWT Default** (`gateway/main.py`): Used `dev-secret-do-not-use-in-prod` without warning. Fixed: raises error if `JWT_SECRET` not set in production, warns in dev.

### Medium (Fixed)

- **Rate Limit Store Memory Leak** (`infrastructure/capability_registry.py`): `defaultdict(list)` grew unbounded, no cleanup. Fixed: bounded 10k entries, periodic cleanup of empty keys + LRU eviction.

- **Circuit Breaker Unbounded Growth** (`infrastructure/capability_registry.py`): `defaultdict(CircuitBreakerStats)` grew unbounded. Fixed: max_entries 1000 with LRU eviction list + `cleanup_expired()`.

- **Idempotency Store Memory Leak** (`infrastructure/idempotency.py`): No expiration handling in memory. Fixed: stores (value, created_at, ttl), `_cleanup_expired()`, bounded 10k entries.

- **Memory Tier Memory Leak** (`intelligence/memory.py`): No bounds. Fixed: max_entries 10k per tier, evicts lowest confidence.

- **Deprecation** (`event_bus.py`, `capability_registry.py`): Used `asyncio.iscoroutinefunction` deprecated in 3.14. Fixed: `inspect.iscoroutinefunction`.

- **Performance: Lock Contention** (`intelligence/memory.py`, `knowledge_graph.py`): Held lock during JSON dumps, string processing, expensive ops. Fixed: copy data snapshot out of lock, then process.

- **Performance: Recursive DFS** (`intelligence/knowledge_graph.py`): `find_cycles()` used recursion, could hit recursion limit. Fixed: iterative DFS with explicit stack.

### Remaining (by Design, Documented)

- **No JWT Auth Enforcement**: Gateway has `HTTPBearer` placeholder but no real JWT validation. Deferred to Phase 5 — requires Auth0 or similar.
- **SelfHealingEngine.apply_remediation Stub**: No actual capability invocations. Deferred — requires capability registry wiring.
- **Vector Store Mock**: `HybridRetriever` vector scores are mocked BM25, no Qdrant integration yet.
- **k8s/ Empty**: No manifests — Phase 5 task.
- **docker-compose Volumes**: `deployment/docker-compose.yml` references `./opa/policies` and `./otel-collector-config.yaml` but OTel file is in `observability/` — needs path fix for full prod stack.

## Security Checklist for Production

- [ ] Set `ENV=production`
- [ ] Set strong `JWT_SECRET` (32+ chars random)
- [ ] Set `ADOS_ENCRYPTION_KEY` as base64 32 bytes
- [ ] Enable mTLS via Istio or service mesh
- [ ] Deploy OPA sidecar with Rego policies (not just gateway check)
- [ ] Use non-root containers, read-only FS, seccomp RuntimeDefault
- [ ] Enable NetworkPolicies in K8s
- [ ] Rotate encryption keys via `KeyManager.rotate_key()` every 90 days
- [ ] Scan images with Trivy, sign with Cosign, SBOM CycloneDX
- [ ] Never use `InMemory*` classes in prod — only `Redis*`, `NATSEventBus`, `Neo4jKnowledgeGraph`

## Reporting

If you find a vulnerability, please email security@example.com (placeholder) or open a private issue.
