# blueprints/self_healing.md
# Self-Healing Engine with LLM Remediation Generation

```python
# intelligence/self_healing.py
import json, hashlib, traceback, uuid
from datetime import datetime, timezone
from typing import Optional
import redis.asyncio as redis
from tenacity import retry, stop_after_attempt, wait_exponential
from contracts.core import FailureSignature, RemediationPlan, FailureClass, ExecutionContext

class SelfHealingEngine:
    def __init__(self, redis_client: redis.Redis, llm_client):
        self.redis = redis_client
        self.llm = llm_client

    async def analyze_failure(self, error: Exception, context: ExecutionContext) -> FailureSignature:
        error_type = type(error).__name__
        error_message = self._sanitize_error(str(error)[:500])
        stack_trace = self._sanitize_error(traceback.format_exc()[:2000])
        context_hash = hashlib.sha256(json.dumps({
            "thread_id":context.thread_id,"session_id":context.session_id,"trace_id":context.trace_id
        }, sort_keys=True).encode()).hexdigest()[:16]
        failure_class = self.classify_failure(error)
        signature_id = self._compute_signature_id(error_type, error_message, context_hash, failure_class)
        pipe = self.redis.pipeline()
        pipe.hincrby(f"failure_stats:{signature_id}", "occurrences", 1)
        pipe.hset(f"failure_stats:{signature_id}", mapping={"last_seen":datetime.now(timezone.utc).isoformat(),"failure_class":failure_class.value})
        pipe.expire(f"failure_stats:{signature_id}", 86400*30)
        await pipe.execute()
        await self.redis.hset("failure_signatures", signature_id, json.dumps({
            "signature_id":signature_id,"error_type":error_type,"error_message":error_message,
            "stack_trace":stack_trace,"context_hash":context_hash,"failure_class":failure_class.value,
            "first_seen":datetime.now(timezone.utc).isoformat()
        }))
        return FailureSignature(signature_id, error_type, error_message, stack_trace, context_hash, failure_class, 1,
                                datetime.now(timezone.utc).isoformat(), datetime.now(timezone.utc).isoformat())

    def classify_failure(self, error: Exception) -> FailureClass:
        msg = str(error).lower()
        if "connection" in msg or "timeout" in msg or "network" in msg: return FailureClass.NETWORK
        if "database" in msg or "redis" in msg or "nats" in msg: return FailureClass.INFRASTRUCTURE
        if "model" in msg or "llm" in msg or "vllm" in msg: return FailureClass.MODEL
        if "capability" in msg or "tool" in msg: return FailureClass.CAPABILITY
        if "policy" in msg or "permission" in msg or "unauthorized" in msg: return FailureClass.POLICY
        if "memory" in msg or "disk" in msg or "cpu" in msg: return FailureClass.RESOURCE
        return FailureClass.USER

    def _sanitize_error(self, text: str) -> str:
        import re
        text = re.sub(r'(password|api_key|token)\s*[:=]\s*\S+', r'\1=***', text, flags=re.IGNORECASE)
        return re.sub(r'/[^\s]+', '[path]', text)

    def _compute_signature_id(self, error_type, error_message, context_hash, failure_class):
        return hashlib.sha256(f"{error_type}:{error_message[:200]}:{context_hash}:{failure_class.value}".encode()).hexdigest()[:16]

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1,min=1,max=10))
    async def generate_remediation(self, signature: FailureSignature) -> Optional[RemediationPlan]:
        existing = await self.redis.hget("signature_to_plan", signature.signature_id)
        if existing:
            plan_data = await self.redis.hget("remediation_plans", existing)
            if plan_data:
                plan = json.loads(plan_data)
                if plan.get("success_rate",0) > 0.7: return RemediationPlan(**plan)
        prompt = f"""Analyze this failure and suggest remediation:
Error: {signature.error_type} - {signature.error_message}
Class: {signature.failure_class.value}
Return JSON: root_cause_hypothesis, remediation_steps (list of action+capability_id+input_data), confidence (0-1)"""
        response = await self.llm.complete(messages=[{"role":"user","content":prompt}],
                                           response_format={"type":"json_schema","json_schema":{"name":"remediation","schema":{...}}})
        plan_data = json.loads(response.content)
        plan = RemediationPlan(str(uuid.uuid4()), signature.signature_id, plan_data["root_cause_hypothesis"],
                               plan_data["remediation_steps"], plan_data["confidence"], 0.0, None)
        await self.redis.hset("remediation_plans", plan.plan_id, plan.model_dump_json())
        await self.redis.hset("signature_to_plan", signature.signature_id, plan.plan_id)
        return plan

    async def apply_remediation(self, plan: RemediationPlan, context: ExecutionContext) -> bool:
        try:
            for step in plan.remediation_steps:
                # capability_registry.invoke(step["capability_id"], step["input_data"], context)
                pass
            await self.record_outcome(plan.plan_id, True)
            return True
        except Exception:
            await self.record_outcome(plan.plan_id, False)
            return False

    async def record_outcome(self, plan_id: str, success: bool):
        plan = json.loads(await self.redis.hget("remediation_plans", plan_id))
        new_rate = (plan.get("success_rate",0)*0.9) + (1.0 if success else 0.0)*0.1
        plan["success_rate"] = new_rate
        plan["attempts"] = plan.get("attempts",0)+1
        plan["last_attempted"] = datetime.now(timezone.utc).isoformat()
        await self.redis.hset("remediation_plans", plan_id, json.dumps(plan))
```
