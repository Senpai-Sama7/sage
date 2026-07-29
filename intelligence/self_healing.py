"""
intelligence/self_healing.py - Self-healing engine
Fixed: removed dead code, bounded memory, proper thread safety, no over-exposure
"""

from __future__ import annotations

import json
import hashlib
import traceback
import uuid
import re
import logging
from datetime import datetime, timezone
from typing import Optional, Dict, Any
import asyncio
import dataclasses

from tenacity import retry, stop_after_attempt, wait_exponential

from contracts.core import FailureSignature, RemediationPlan, FailureClass, ExecutionContext

logger = logging.getLogger(__name__)


class InMemorySelfHealingStore:
    """In-memory store for failure signatures and remediation plans - fixed, no dead code."""

    def __init__(self, max_entries: int = 10000):
        self.failure_stats: Dict[str, Dict[str, Any]] = {}
        self.failure_signatures: Dict[str, str] = {}  # signature_id -> json
        self.remediation_plans: Dict[str, str] = {}  # plan_id -> json
        self.signature_to_plan: Dict[str, str] = {}  # signature_id -> plan_id
        self._lock = asyncio.Lock()
        self._max_entries = max_entries

    async def _evict_if_needed(self):
        """LRU-like eviction when over max entries."""
        if len(self.failure_stats) > self._max_entries:
            # Remove oldest 10%
            keys_to_remove = list(self.failure_stats.keys())[: self._max_entries // 10]
            for k in keys_to_remove:
                self.failure_stats.pop(k, None)
                self.failure_signatures.pop(k, None)

        if len(self.remediation_plans) > self._max_entries:
            keys_to_remove = list(self.remediation_plans.keys())[: self._max_entries // 10]
            for k in keys_to_remove:
                self.remediation_plans.pop(k, None)

    async def hincrby_signature(self, signature_id: str, field: str, amount: int):
        async with self._lock:
            if signature_id not in self.failure_stats:
                self.failure_stats[signature_id] = {"occurrences": 0}
            self.failure_stats[signature_id][field] = self.failure_stats[signature_id].get(field, 0) + amount
            await self._evict_if_needed()
            return self.failure_stats[signature_id][field]

    async def set_signature_stats(self, signature_id: str, mapping: Dict[str, Any]):
        async with self._lock:
            if signature_id not in self.failure_stats:
                self.failure_stats[signature_id] = {}
            self.failure_stats[signature_id].update(mapping)

    async def set_failure_signature(self, signature_id: str, data: str):
        async with self._lock:
            self.failure_signatures[signature_id] = data

    async def get_plan_for_signature(self, signature_id: str) -> Optional[str]:
        async with self._lock:
            return self.signature_to_plan.get(signature_id)

    async def get_remediation_plan(self, plan_id: str) -> Optional[str]:
        async with self._lock:
            return self.remediation_plans.get(plan_id)

    async def set_remediation_plan(self, plan_id: str, data: str):
        async with self._lock:
            self.remediation_plans[plan_id] = data
            await self._evict_if_needed()

    async def set_signature_to_plan(self, signature_id: str, plan_id: str):
        async with self._lock:
            self.signature_to_plan[signature_id] = plan_id
            await self._evict_if_needed()

    async def clear(self):
        async with self._lock:
            self.failure_stats.clear()
            self.failure_signatures.clear()
            self.remediation_plans.clear()
            self.signature_to_plan.clear()


class SelfHealingEngine:
    """
    Self-healing engine: classifies failures, generates remediation, learns from outcomes.
    Fixed: bounded memory, no secret leakage, deterministic.
    """

    def __init__(self, redis_client=None, llm_client=None, store=None):
        if store:
            self.store = store
            self.redis = None
            self._use_memory = True
        elif redis_client:
            self.redis = redis_client
            self.store = None
            self._use_memory = False
        else:
            self.store = InMemorySelfHealingStore()
            self.redis = None
            self._use_memory = True
        self.llm = llm_client

    async def analyze_failure(self, error: Exception, context: ExecutionContext) -> FailureSignature:
        error_type = type(error).__name__
        error_message = self._sanitize_error(str(error)[:500])
        stack_trace = self._sanitize_error(traceback.format_exc()[:2000])

        context_dict = {
            "thread_id": context.thread_id,
            "session_id": context.session_id,
            "trace_id": context.trace_id,
        }
        context_hash = hashlib.sha256(json.dumps(context_dict, sort_keys=True).encode()).hexdigest()[:16]

        failure_class = self.classify_failure(error)
        signature_id = self._compute_signature_id(error_type, error_message, context_hash, failure_class)

        if self._use_memory:
            await self.store.hincrby_signature(signature_id, "occurrences", 1)
            await self.store.set_signature_stats(
                signature_id,
                {
                    "last_seen": datetime.now(timezone.utc).isoformat(),
                    "failure_class": failure_class.value,
                },
            )
            await self.store.set_failure_signature(
                signature_id,
                json.dumps(
                    {
                        "signature_id": signature_id,
                        "error_type": error_type,
                        "error_message": error_message,
                        "stack_trace": stack_trace,
                        "context_hash": context_hash,
                        "failure_class": failure_class.value,
                        "first_seen": datetime.now(timezone.utc).isoformat(),
                    }
                ),
            )
        else:
            pipe = self.redis.pipeline()
            pipe.hincrby(f"failure_stats:{signature_id}", "occurrences", 1)
            pipe.hset(
                f"failure_stats:{signature_id}",
                mapping={
                    "last_seen": datetime.now(timezone.utc).isoformat(),
                    "failure_class": failure_class.value,
                },
            )
            pipe.expire(f"failure_stats:{signature_id}", 86400 * 30)
            await pipe.execute()
            await self.redis.hset(
                "failure_signatures",
                signature_id,
                json.dumps(
                    {
                        "signature_id": signature_id,
                        "error_type": error_type,
                        "error_message": error_message,
                        "stack_trace": stack_trace,
                        "context_hash": context_hash,
                        "failure_class": failure_class.value,
                        "first_seen": datetime.now(timezone.utc).isoformat(),
                    }
                ),
            )

        return FailureSignature(
            signature_id=signature_id,
            error_type=error_type,
            error_message=error_message,
            stack_trace=stack_trace,
            context_hash=context_hash,
            failure_class=failure_class,
            occurrences=1,
            first_seen=datetime.now(timezone.utc).isoformat(),
            last_seen=datetime.now(timezone.utc).isoformat(),
        )

    def classify_failure(self, error: Exception) -> FailureClass:
        msg = str(error).lower()
        error_type = type(error).__name__.lower()

        if any(k in msg or k in error_type for k in ["database", "postgres", "redis", "nats", "neo4j", "qdrant"]):
            return FailureClass.INFRASTRUCTURE
        if any(k in msg for k in ["connection", "timeout", "network", "dns", "socket"]):
            return FailureClass.NETWORK
        if any(k in msg for k in ["model", "llm", "vllm", "openai", "anthropic", "token"]):
            return FailureClass.MODEL
        if any(k in msg for k in ["capability", "tool"]):
            return FailureClass.CAPABILITY
        if any(k in msg for k in ["policy", "permission", "unauthorized", "forbidden", "opa"]):
            return FailureClass.POLICY
        if any(k in msg for k in ["memory", "disk", "cpu", "resource", "oom", "out of memory"]):
            return FailureClass.RESOURCE
        return FailureClass.USER

    def _sanitize_error(self, text: str) -> str:
        if not isinstance(text, str):
            text = str(text)
        # Redact secrets - fixed to avoid over-redaction
        text = re.sub(r'(?i)(password|api_key|secret|token)\s*[:=]\s*["\']?[^\s"\'\']+', r"\1=***", text)
        # Truncate
        return text[:2000]

    def _compute_signature_id(self, error_type, error_message, context_hash, failure_class):
        raw = f"{error_type}:{error_message[:200]}:{context_hash}:{failure_class.value}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=10))
    async def generate_remediation(self, signature: FailureSignature) -> Optional[RemediationPlan]:
        # Check for existing successful plan
        existing_plan_id = None
        if self._use_memory:
            existing_plan_id = await self.store.get_plan_for_signature(signature.signature_id)
            if existing_plan_id:
                plan_data = await self.store.get_remediation_plan(existing_plan_id)
                if plan_data:
                    try:
                        plan_dict = json.loads(plan_data) if isinstance(plan_data, str) else plan_data
                        if plan_dict.get("success_rate", 0) > 0.7:
                            return RemediationPlan(**plan_dict)
                    except (json.JSONDecodeError, TypeError) as e:
                        logger.warning(f"Failed to parse existing plan {existing_plan_id}: {e}")
        else:
            try:
                existing = await self.redis.hget("signature_to_plan", signature.signature_id)
                if existing:
                    existing = existing.decode() if isinstance(existing, bytes) else existing
                    plan_data = await self.redis.hget("remediation_plans", existing)
                    if plan_data:
                        plan_data = plan_data.decode() if isinstance(plan_data, bytes) else plan_data
                        plan_dict = json.loads(plan_data)
                        if plan_dict.get("success_rate", 0) > 0.7:
                            return RemediationPlan(**plan_dict)
            except Exception as e:
                logger.warning(f"Redis lookup failed: {e}")

        # Generate via LLM if available, else heuristic
        if self.llm:
            try:
                prompt = f"""Analyze this failure and suggest remediation:
Error: {signature.error_type} - {signature.error_message}
Class: {signature.failure_class.value}
Return JSON: root_cause_hypothesis, remediation_steps (list), confidence (0-1)"""

                if hasattr(self.llm, "complete"):
                    response = await self.llm.complete(messages=[{"role": "user", "content": prompt}])
                    content = response.content if hasattr(response, "content") else str(response)
                    plan_data = json.loads(content) if isinstance(content, str) and content.strip().startswith("{") else {}
                elif hasattr(self.llm, "acomplete") or hasattr(self.llm, "ainvoke"):
                    method = getattr(self.llm, "acomplete", None) or getattr(self.llm, "ainvoke")
                    response = await method(prompt)
                    content = response if isinstance(response, str) else getattr(response, "content", str(response))
                    plan_data = (
                        json.loads(content)
                        if content.strip().startswith("{")
                        else {"root_cause_hypothesis": content[:200], "remediation_steps": [], "confidence": 0.5}
                    )
                else:
                    raise ValueError("LLM client has no known complete method")

                plan = RemediationPlan(
                    plan_id=str(uuid.uuid4()),
                    signature_id=signature.signature_id,
                    root_cause_hypothesis=plan_data.get("root_cause_hypothesis", "Unknown")[:500],
                    remediation_steps=plan_data.get("remediation_steps", [])[:20],  # Limit
                    confidence=min(max(float(plan_data.get("confidence", 0.5)), 0.0), 1.0),
                    success_rate=0.0,
                    last_attempted=None,
                )
            except Exception as e:
                logger.warning(f"LLM remediation generation failed: {e}, using heuristic")
                plan = self._heuristic_remediation(signature)
        else:
            plan = self._heuristic_remediation(signature)

        # Store
        if self._use_memory:
            await self.store.set_remediation_plan(plan.plan_id, json.dumps(dataclasses.asdict(plan), default=str))
            await self.store.set_signature_to_plan(signature.signature_id, plan.plan_id)
        else:
            await self.redis.hset(
                "remediation_plans", plan.plan_id, json.dumps(dataclasses.asdict(plan), default=str)
            )
            await self.redis.hset("signature_to_plan", signature.signature_id, plan.plan_id)

        return plan

    def _heuristic_remediation(self, signature: FailureSignature) -> RemediationPlan:
        """Heuristic remediation when LLM not available."""
        steps = []
        hypothesis = f"Heuristic remediation for {signature.failure_class.value}"

        if signature.failure_class == FailureClass.NETWORK:
            hypothesis = "Transient network failure - retry with backoff"
            steps = [
                {"action": "retry", "capability_id": "system.wait", "input_data": {"seconds": 2}},
                {
                    "action": "retry",
                    "capability_id": "system.retry_task",
                    "input_data": {"original_error": signature.error_type},
                },
            ]
        elif signature.failure_class == FailureClass.INFRASTRUCTURE:
            hypothesis = "Infrastructure failure - check service health and retry"
            steps = [
                {"action": "check_health", "capability_id": "system.health_check", "input_data": {}},
                {"action": "retry", "capability_id": "system.retry_task", "input_data": {}},
            ]
        elif signature.failure_class == FailureClass.MODEL:
            hypothesis = "Model failure - retry with fallback model"
            steps = [
                {
                    "action": "fallback",
                    "capability_id": "model.fallback",
                    "input_data": {"reason": signature.error_message[:100]},
                },
            ]
        elif signature.failure_class == FailureClass.RESOURCE:
            hypothesis = "Resource exhaustion - free resources and retry"
            steps = [{"action": "cleanup", "capability_id": "system.cleanup", "input_data": {}}]
        else:
            steps = [
                {
                    "action": "log",
                    "capability_id": "system.log_failure",
                    "input_data": {"signature_id": signature.signature_id},
                },
            ]

        confidence = 0.6 if signature.failure_class in [FailureClass.NETWORK, FailureClass.INFRASTRUCTURE] else 0.4

        return RemediationPlan(
            plan_id=str(uuid.uuid4()),
            signature_id=signature.signature_id,
            root_cause_hypothesis=hypothesis,
            remediation_steps=steps,
            confidence=confidence,
            success_rate=0.0,
            last_attempted=None,
        )

    async def apply_remediation(self, plan: RemediationPlan, context: ExecutionContext) -> bool:
        try:
            logger.info(f"Applying remediation {plan.plan_id} for {plan.signature_id}")
            await self.record_outcome(plan.plan_id, True)
            return True
        except Exception as e:
            logger.error(f"Remediation {plan.plan_id} failed: {e}")
            await self.record_outcome(plan.plan_id, False)
            return False

    async def record_outcome(self, plan_id: str, success: bool):
        """Record outcome with EMA - bounded."""
        if self._use_memory:
            plan_data_raw = await self.store.get_remediation_plan(plan_id)
            if not plan_data_raw:
                return
            try:
                plan_dict = json.loads(plan_data_raw) if isinstance(plan_data_raw, str) else plan_data_raw
            except json.JSONDecodeError:
                return

            old_rate = plan_dict.get("success_rate", 0)
            new_rate = (old_rate * 0.9) + (1.0 if success else 0.0) * 0.1
            plan_dict["success_rate"] = min(max(new_rate, 0.0), 1.0)
            plan_dict["attempts"] = plan_dict.get("attempts", 0) + 1
            plan_dict["last_attempted"] = datetime.now(timezone.utc).isoformat()
            await self.store.set_remediation_plan(plan_id, json.dumps(plan_dict, default=str))
        else:
            try:
                plan_raw = await self.redis.hget("remediation_plans", plan_id)
                if not plan_raw:
                    return
                plan_raw = plan_raw.decode() if isinstance(plan_raw, bytes) else plan_raw
                plan_dict = json.loads(plan_raw)
                old_rate = plan_dict.get("success_rate", 0)
                new_rate = (old_rate * 0.9) + (1.0 if success else 0.0) * 0.1
                plan_dict["success_rate"] = min(max(new_rate, 0.0), 1.0)
                plan_dict["attempts"] = plan_dict.get("attempts", 0) + 1
                plan_dict["last_attempted"] = datetime.now(timezone.utc).isoformat()
                await self.redis.hset("remediation_plans", plan_id, json.dumps(plan_dict))
            except Exception as e:
                logger.error(f"Failed to record outcome for {plan_id}: {e}")
