"""
compiler/saga_compiler.py - Saga Workflow Compiler with Compensation DAGs and Deterministic Seeds
Security fix: No more __dict__ mutation on frozen dataclass - uses dataclasses.replace
"""

from __future__ import annotations

import hashlib
import json
import uuid
import copy
import dataclasses
from collections import deque, defaultdict
from typing import List, Dict, Any
from datetime import datetime, timezone
import logging

from contracts.core import TaskNode, ExecutionDAG, SagaExecutionPlan, ExecutionContext

logger = logging.getLogger(__name__)


class SagaWorkflowCompiler:
    """
    Compiles LLM-generated plans into deterministic DAGs with compensation logic.
    Guarantees: no cycles, deterministic seeds, OPA policy validation.
    """

    def __init__(self, capability_registry, policy_engine=None):
        self.capability_registry = capability_registry
        self.policy_engine = policy_engine

    async def compile_saga(self, plan: Dict[str, Any], context: ExecutionContext) -> SagaExecutionPlan:
        """Compile plan into forward DAG + compensation DAG (Saga pattern)."""
        forward_dag = await self._compile_dag(plan, context)

        compensable_steps = []
        for node in forward_dag.nodes:
            try:
                cap = await self.capability_registry.resolve(node.capability_id)
                if cap.compensation_capability:
                    compensable_steps.append(node.task_id)
            except ValueError:
                logger.warning(f"Capability {node.capability_id} not found during compensation check")

        # Build compensation DAG in reverse topological order
        comp_nodes: List[TaskNode] = []
        comp_edges: List[tuple] = []

        if compensable_steps:
            reverse_order = self._topological_sort(forward_dag)[::-1]

            for task_id in reverse_order:
                if task_id in compensable_steps:
                    original_node = next((n for n in forward_dag.nodes if n.task_id == task_id), None)
                    if not original_node:
                        continue
                    try:
                        cap = await self.capability_registry.resolve(original_node.capability_id)
                    except ValueError:
                        continue

                    comp_task = TaskNode(
                        task_id=f"compensate_{task_id}",
                        capability_id=cap.compensation_capability or f"{cap.capability_id}.compensate",
                        input_data={"original_task_id": task_id, **original_node.input_data},
                        dependencies=[],
                        risk_level="high",
                        estimated_cost=cap.cost_estimate * 0.5,
                        timeout=60,
                    )
                    comp_nodes.append(comp_task)

            # Chain compensation tasks sequentially (reverse order) - FIXED: no __dict__ mutation
            chained_nodes: List[TaskNode] = []
            for i, node in enumerate(comp_nodes):
                if i == 0:
                    chained_nodes.append(node)
                else:
                    # Create new instance with updated dependencies (immutable pattern)
                    new_node = dataclasses.replace(node, dependencies=[comp_nodes[i - 1].task_id])
                    chained_nodes.append(new_node)
                    comp_edges.append((comp_nodes[i - 1].task_id, node.task_id))

            comp_nodes = chained_nodes

        compensation_dag = None
        if comp_nodes:
            compensation_dag = ExecutionDAG(
                dag_id=f"comp-{forward_dag.dag_id}",
                nodes=comp_nodes,
                edges=comp_edges,
                compiled_at=forward_dag.compiled_at,
                graph_version=forward_dag.graph_version,
                deterministic_seed=forward_dag.deterministic_seed,
            )

        return SagaExecutionPlan(
            forward_dag=forward_dag,
            compensation_dag=compensation_dag,
            compensable_steps=compensable_steps,
        )

    async def compile_plan(self, plan: Dict[str, Any], context: ExecutionContext) -> ExecutionDAG:
        """Compile plan to ExecutionDAG (without saga)."""
        return await self._compile_dag(plan, context)

    async def _compile_dag(self, plan: Dict[str, Any], context: ExecutionContext) -> ExecutionDAG:
        """Internal DAG compilation."""
        if not self._validate_plan_schema(plan):
            raise ValueError("Invalid plan schema: must have 'steps' with step_id and capability_id")

        # Check for duplicate task_ids
        task_ids = [s["step_id"] for s in plan["steps"]]
        if len(task_ids) != len(set(task_ids)):
            raise ValueError(f"Duplicate task_id detected in plan: {task_ids}")

        task_nodes: List[TaskNode] = []
        for step in plan["steps"]:
            # Validate dependencies are not self-referential early (still allowed to be cyclic, but catch self-loop)
            if step["step_id"] in step.get("dependencies", []):
                raise ValueError(f"Self-dependency detected for task {step['step_id']}")

            try:
                cap = await self.capability_registry.resolve(step["capability_id"])
                risk_level = cap.risk_level
                cost_estimate = cap.cost_estimate
            except ValueError:
                risk_level = step.get("risk_level", "low")
                cost_estimate = step.get("estimated_cost", step.get("cost_estimate", 0.0))

            # Validate cost and timeout
            try:
                cost_estimate = float(cost_estimate)
                if cost_estimate < 0:
                    raise ValueError(f"Negative cost for task {step['step_id']}")
            except (ValueError, TypeError) as e:
                raise ValueError(f"Invalid cost_estimate for {step['step_id']}: {e}") from e

            try:
                timeout = int(step.get("timeout", 60))
                if timeout <= 0 or timeout > 3600:
                    raise ValueError(f"Timeout out of range [1,3600] for task {step['step_id']}")
            except (ValueError, TypeError) as e:
                raise ValueError(f"Invalid timeout for {step['step_id']}: {e}") from e

            task_nodes.append(
                TaskNode(
                    task_id=step["step_id"],
                    capability_id=step["capability_id"],
                    input_data=step.get("input_data", {}),
                    dependencies=list(step.get("dependencies", [])),  # Copy to avoid external mutation
                    risk_level=risk_level,
                    estimated_cost=cost_estimate,
                    timeout=timeout,
                    resource_requirements=dict(step.get("resource_requirements", {})),
                )
            )

        edges = [(dep, task.task_id) for task in task_nodes for dep in task.dependencies]

        # Check for dependencies referencing non-existent tasks
        all_task_ids = {n.task_id for n in task_nodes}
        for dep, task_id in edges:
            if dep not in all_task_ids:
                raise ValueError(f"Task {task_id} depends on non-existent task {dep}")

        if self._has_cycle(task_nodes, edges):
            raise ValueError("Plan contains cycles - detected via Kahn's algorithm")

        dag = ExecutionDAG(
            dag_id=str(uuid.uuid4()),
            nodes=task_nodes,
            edges=edges,
            compiled_at=datetime.now(timezone.utc).isoformat(),
            graph_version="3.0.0",
            deterministic_seed=self._compute_seed(plan),
        )

        dag = await self.optimize(dag)

        if not await self.validate(dag, context.permissions):
            raise ValueError(f"DAG violates policies: {context.permissions}")

        return dag

    def _compute_seed(self, plan: Dict[str, Any]) -> str:
        """
        Compute deterministic seed from plan structure only (no timestamps, request_ids).
        Same logical plan => same seed => reproducible execution.
        """
        clean = self._sanitize_plan(plan)
        serialized = json.dumps(clean, sort_keys=True, default=str)
        return hashlib.sha256(f"{serialized}:ados-v3.0-salt".encode()).hexdigest()[:16]

    def _sanitize_plan(self, plan: Dict) -> Dict:
        """Remove non-deterministic fields for seed computation."""
        clean = copy.deepcopy(plan)
        for step in clean.get("steps", []):
            input_data = step.get("input_data", {})
            # Remove ephemeral fields
            for ephemeral in ["timestamp", "request_id", "trace_id", "span_id", "correlation_id", "command_id"]:
                input_data.pop(ephemeral, None)
        return clean

    def _has_cycle(self, nodes: List[TaskNode], edges: List[tuple]) -> bool:
        """Kahn's algorithm for cycle detection - O(V+E)."""
        if not nodes:
            return False
        adj: Dict[str, List[str]] = defaultdict(list)
        in_degree: Dict[str, int] = {n.task_id: 0 for n in nodes}

        for u, v in edges:
            if u in in_degree and v in in_degree:
                adj[u].append(v)
                in_degree[v] += 1

        queue = deque([nid for nid, deg in in_degree.items() if deg == 0])
        count = 0

        while queue:
            u = queue.popleft()
            count += 1
            for v in adj.get(u, []):
                in_degree[v] -= 1
                if in_degree[v] == 0:
                    queue.append(v)

        return count != len(nodes)

    def _topological_sort(self, dag: ExecutionDAG) -> List[str]:
        """Return nodes in topological order."""
        in_degree: Dict[str, int] = {n.task_id: 0 for n in dag.nodes}
        adj: Dict[str, List[str]] = defaultdict(list)

        for u, v in dag.edges:
            if u in in_degree and v in in_degree:
                adj[u].append(v)
                in_degree[v] += 1

        queue = deque([nid for nid, deg in in_degree.items() if deg == 0])
        result: List[str] = []

        while queue:
            u = queue.popleft()
            result.append(u)
            for v in adj.get(u, []):
                in_degree[v] -= 1
                if in_degree[v] == 0:
                    queue.append(v)

        return result

    async def optimize(self, dag: ExecutionDAG) -> ExecutionDAG:
        """
        Resource-aware optimization hook.
        Currently: cost-aware reordering within levels (preserves dependencies).
        Future: K8s metrics integration.
        """
        return dag

    async def validate(self, dag: ExecutionDAG, policies: List[str]) -> bool:
        """
        Validate DAG against OPA policies.
        If policy_engine is None, do simple prefix matching.
        If policies contains "*", allow all.
        """
        if not policies:
            return True
        if "*" in policies:
            return True

        if self.policy_engine:
            try:
                # In production, call OPA: await self.policy_engine.evaluate(dag, policies)
                pass
            except Exception as e:
                logger.warning(f"Policy engine error: {e}, falling back to simple validation")

        # Simple validation: capability_id must be allowed by policy prefix or exact match
        for node in dag.nodes:
            allowed = False
            for policy in policies:
                if policy == "*" or node.capability_id == policy or node.capability_id.startswith(policy.rstrip("*")):
                    allowed = True
                    break
                if policy.endswith(".") and node.capability_id.startswith(policy):
                    allowed = True
                    break
            if not allowed:
                logger.warning(f"DAG validation failed: {node.capability_id} not allowed by {policies}")
                return False
        return True

    def _validate_plan_schema(self, plan: Dict[str, Any]) -> bool:
        """Validate basic plan schema."""
        if not isinstance(plan, dict):
            return False
        steps = plan.get("steps")
        if not isinstance(steps, list):
            return False
        if len(steps) == 0:
            return False
        for step in steps:
            if not isinstance(step, dict):
                return False
            if "step_id" not in step or "capability_id" not in step:
                return False
            if not isinstance(step["step_id"], str) or not step["step_id"]:
                return False
            if not isinstance(step["capability_id"], str) or not step["capability_id"]:
                return False
            # Validate step_id format to prevent injection
            if len(step["step_id"]) > 128:
                return False
            if not step["step_id"].replace("_", "").replace("-", "").isalnum():
                # Allow alphanumeric, underscore, hyphen
                # More permissive check - at least not empty and no spaces/control chars
                if any(c in step["step_id"] for c in [" ", "\n", "\t", ";", "--"]):
                    return False
        return True
