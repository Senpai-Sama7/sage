# blueprints/workflow_compiler.md
# Saga Workflow Compiler with Compensation DAGs and Deterministic Seeds

```python
# compiler/saga_compiler.py
import hashlib, json, uuid
from collections import deque, defaultdict
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone
from contracts.core import TaskNode, ExecutionDAG, SagaExecutionPlan, ExecutionContext

class SagaWorkflowCompiler:
    def __init__(self, capability_registry, policy_engine):
        self.capability_registry = capability_registry
        self.policy_engine = policy_engine

    async def compile_saga(self, plan: Dict[str, Any], context: ExecutionContext) -> SagaExecutionPlan:
        forward_dag = await self._compile_dag(plan, context)
        compensable_steps = []
        for node in forward_dag.nodes:
            cap = await self.capability_registry.resolve(node.capability_id)
            if cap.compensation_capability:
                compensable_steps.append(node.task_id)
        comp_nodes, comp_edges = [], []
        reverse_order = self._topological_sort(forward_dag)[::-1]
        for task_id in reverse_order:
            if task_id in compensable_steps:
                node = next(n for n in forward_dag.nodes if n.task_id == task_id)
                cap = await self.capability_registry.resolve(node.capability_id)
                comp_task = TaskNode(task_id=f"compensate_{task_id}", capability_id=cap.compensation_capability,
                                     input_data={"original_task_id":task_id, **node.input_data},
                                     dependencies=[], risk_level="high", estimated_cost=cap.cost_estimate*0.5, timeout=60)
                comp_nodes.append(comp_task)
        for i in range(1, len(comp_nodes)):
            comp_nodes[i].dependencies.append(comp_nodes[i-1].task_id)
            comp_edges.append((comp_nodes[i-1].task_id, comp_nodes[i].task_id))
        compensation_dag = ExecutionDAG(dag_id=f"comp-{forward_dag.dag_id}", nodes=comp_nodes, edges=comp_edges,
                                        compiled_at=forward_dag.compiled_at, graph_version=forward_dag.graph_version,
                                        deterministic_seed=forward_dag.deterministic_seed) if comp_nodes else None
        return SagaExecutionPlan(forward_dag=forward_dag, compensation_dag=compensation_dag, compensable_steps=compensable_steps)

    async def _compile_dag(self, plan: Dict[str, Any], context: ExecutionContext) -> ExecutionDAG:
        if not self._validate_plan_schema(plan): raise ValueError("Invalid plan schema")
        task_nodes = []
        for step in plan["steps"]:
            cap = await self.capability_registry.resolve(step["capability_id"])
            task_nodes.append(TaskNode(task_id=step["step_id"], capability_id=step["capability_id"],
                                       input_data=step.get("input_data",{}), dependencies=step.get("dependencies",[]),
                                       risk_level=cap.risk_level, estimated_cost=cap.cost_estimate, timeout=step.get("timeout",60)))
        edges = [(dep, task.task_id) for task in task_nodes for dep in task.dependencies]
        if self._has_cycle(task_nodes, edges): raise ValueError("Plan contains cycles")
        dag = ExecutionDAG(dag_id=str(uuid.uuid4()), nodes=task_nodes, edges=edges,
                           compiled_at=datetime.now(timezone.utc).isoformat(), graph_version="3.0.0",
                           deterministic_seed=self._compute_seed(plan))
        dag = await self.optimize(dag)
        if not await self.validate(dag, context.permissions): raise ValueError("DAG violates policies")
        return dag

    def _compute_seed(self, plan: Dict[str, Any]) -> str:
        clean = self._sanitize_plan(plan)
        return hashlib.sha256(f"{json.dumps(clean,sort_keys=True)}:ados-v3.0-salt".encode()).hexdigest()[:16]

    def _sanitize_plan(self, plan: Dict) -> Dict:
        import copy
        clean = copy.deepcopy(plan)
        for step in clean.get("steps",[]): step.get("input_data",{}).pop("timestamp",None); step.get("input_data",{}).pop("request_id",None)
        return clean

    def _has_cycle(self, nodes: List[TaskNode], edges: List[tuple]) -> bool:
        adj, in_degree = defaultdict(list), {n.task_id:0 for n in nodes}
        for u,v in edges: adj[u].append(v); in_degree[v] += 1
        queue = deque([nid for nid,deg in in_degree.items() if deg==0])
        count = 0
        while queue:
            u = queue.popleft(); count += 1
            for v in adj[u]:
                in_degree[v] -= 1
                if in_degree[v]==0: queue.append(v)
        return count != len(nodes)

    def _topological_sort(self, dag: ExecutionDAG) -> List[str]:
        in_degree, adj = {n.task_id:0 for n in dag.nodes}, defaultdict(list)
        for u,v in dag.edges: adj[u].append(v); in_degree[v] += 1
        queue = deque([nid for nid,deg in in_degree.items() if deg==0])
        result = []
        while queue:
            u = queue.popleft(); result.append(u)
            for v in adj[u]:
                in_degree[v] -= 1
                if in_degree[v]==0: queue.append(v)
        return result

    async def optimize(self, dag: ExecutionDAG) -> ExecutionDAG:
        # Level-order cost-aware reordering (simplified)
        return dag

    async def validate(self, dag: ExecutionDAG, policies: List[str]) -> bool:
        for node in dag.nodes:
            if not any(node.capability_id.startswith(p) or p=="*" for p in policies): return False
        return True

    def _validate_plan_schema(self, plan: Dict[str,Any]) -> bool:
        return "steps" in plan and all("step_id" in s and "capability_id" in s for s in plan["steps"])
```
