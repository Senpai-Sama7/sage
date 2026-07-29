"""
compiler/optimizer.py - Resource-aware DAG optimizer
"""

from __future__ import annotations

from typing import List, Dict, Optional
from collections import defaultdict, deque
import logging

from contracts.core import ExecutionDAG, TaskNode

logger = logging.getLogger(__name__)


class ResourceAwareDagOptimizer:
    """
    Optimizes DAG execution order based on resource constraints, cost, and K8s metrics.
    Currently implements:
    - Level grouping for parallel execution
    - Cost-aware ordering within levels
    - Critical path estimation
    Future: K8s metrics integration, GPU awareness.
    """

    def __init__(self, k8s_metrics_client=None):
        self.k8s_client = k8s_metrics_client

    async def optimize(self, dag: ExecutionDAG) -> ExecutionDAG:
        """
        Optimize DAG:
        1. Group nodes by topological level
        2. Within each level, sort by estimated_cost (cheapest first) and risk
        3. Preserve dependencies
        """
        if not dag.nodes:
            return dag

        # Build adjacency and in-degree
        in_degree: Dict[str, int] = {n.task_id: 0 for n in dag.nodes}
        adj: Dict[str, List[str]] = defaultdict(list)
        node_map: Dict[str, TaskNode] = {n.task_id: n for n in dag.nodes}

        for u, v in dag.edges:
            if u in in_degree and v in in_degree:
                adj[u].append(v)
                in_degree[v] += 1

        # Topological sort with level tracking
        queue = deque([nid for nid, deg in in_degree.items() if deg == 0])
        levels: Dict[str, int] = {nid: 0 for nid in queue}
        sorted_nodes: List[str] = []

        while queue:
            u = queue.popleft()
            sorted_nodes.append(u)
            for v in adj.get(u, []):
                in_degree[v] -= 1
                # Track max level of dependencies
                levels[v] = max(levels.get(v, 0), levels[u] + 1)
                if in_degree[v] == 0:
                    queue.append(v)

        # Group by level
        level_groups: Dict[int, List[str]] = defaultdict(list)
        for task_id in sorted_nodes:
            level_groups[levels.get(task_id, 0)].append(task_id)

        # Within each level, sort by cost (cheapest first) for faster failure detection of cheap tasks
        # Also prioritize low risk before high risk
        risk_order = {"low": 0, "medium": 1, "high": 2, "critical": 3}

        def sort_key(task_id: str):
            node = node_map[task_id]
            return (risk_order.get(node.risk_level, 1), node.estimated_cost)

        optimized_order: List[str] = []
        for level in sorted(level_groups.keys()):
            group = level_groups[level]
            sorted_group = sorted(group, key=sort_key)
            optimized_order.extend(sorted_group)

        # Reconstruct nodes in optimized order
        # Edges remain same - only execution order within levels changes
        # The DAG itself is unchanged structurally, but we can return nodes sorted by optimized order
        optimized_nodes = [node_map[tid] for tid in optimized_order if tid in node_map]

        return ExecutionDAG(
            dag_id=dag.dag_id,
            nodes=optimized_nodes,
            edges=dag.edges,
            compiled_at=dag.compiled_at,
            graph_version=dag.graph_version,
            deterministic_seed=dag.deterministic_seed,
        )

    def estimate_critical_path(self, dag: ExecutionDAG) -> List[str]:
        """Estimate critical path (longest path by cost)."""
        if not dag.nodes:
            return []

        # Build graph
        adj: Dict[str, List[str]] = defaultdict(list)
        in_degree: Dict[str, int] = {n.task_id: 0 for n in dag.nodes}
        node_map = {n.task_id: n for n in dag.nodes}

        for u, v in dag.edges:
            if u in in_degree and v in in_degree:
                adj[u].append(v)
                in_degree[v] += 1

        # Initialize distances
        dist: Dict[str, float] = {nid: 0.0 for nid in in_degree}
        prev: Dict[str, Optional[str]] = {nid: None for nid in in_degree}

        # Topological order
        queue = deque([nid for nid, deg in in_degree.items() if deg == 0])
        topo_order: List[str] = []

        while queue:
            u = queue.popleft()
            topo_order.append(u)
            for v in adj.get(u, []):
                in_degree[v] -= 1
                if in_degree[v] == 0:
                    queue.append(v)

        # Longest path
        for u in topo_order:
            for v in adj.get(u, []):
                cost_v = node_map[v].estimated_cost if v in node_map else 0
                if dist[v] < dist[u] + cost_v:
                    dist[v] = dist[u] + cost_v
                    prev[v] = u

        # Find node with max distance
        if not dist:
            return []
        end_node = max(dist, key=lambda k: dist[k])
        path = []
        cur = end_node
        while cur is not None:
            path.append(cur)
            cur = prev[cur]
        path.reverse()
        return path

    def get_parallel_groups(self, dag: ExecutionDAG) -> List[List[str]]:
        """Get groups of tasks that can be executed in parallel."""
        if not dag.nodes:
            return []

        in_degree: Dict[str, int] = {n.task_id: 0 for n in dag.nodes}
        adj: Dict[str, List[str]] = defaultdict(list)

        for u, v in dag.edges:
            if u in in_degree and v in in_degree:
                adj[u].append(v)
                in_degree[v] += 1

        groups: List[List[str]] = []
        queue = deque([nid for nid, deg in in_degree.items() if deg == 0])
        in_degree_copy = dict(in_degree)

        while queue:
            # Current level can all run in parallel
            current_level = list(queue)
            groups.append(current_level)
            next_queue = deque()
            for u in current_level:
                for v in adj.get(u, []):
                    in_degree_copy[v] -= 1
                    if in_degree_copy[v] == 0:
                        next_queue.append(v)
            queue = next_queue

        return groups
