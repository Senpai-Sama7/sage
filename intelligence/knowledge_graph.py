"""
intelligence/knowledge_graph.py - Knowledge graph with in-memory and Neo4j implementations.
Security fix: removed eval() RCE vulnerability, using json.loads.
Performance: iterative DFS to avoid recursion limits.
"""

from __future__ import annotations

import asyncio
import json
from typing import List, Dict, Any
from collections import defaultdict, deque
import logging

from contracts.knowledge_graph import EntityType, RelationType, GraphEntity, GraphRelation

logger = logging.getLogger(__name__)

# Try neo4j import
try:
    from neo4j import AsyncGraphDatabase

    NEO4J_AVAILABLE = True
except ImportError:
    NEO4J_AVAILABLE = False
    AsyncGraphDatabase = None


class InMemoryKnowledgeGraph:
    """
    In-memory knowledge graph for testing.
    Implements full traversal, impact analysis, cycle detection.
    """

    def __init__(self):
        self._entities: Dict[str, GraphEntity] = {}
        self._relations: Dict[str, GraphRelation] = {}
        # Indexes for fast lookup
        self._entities_by_type: Dict[EntityType, List[str]] = defaultdict(list)
        self._relations_by_source: Dict[str, List[str]] = defaultdict(list)
        self._relations_by_target: Dict[str, List[str]] = defaultdict(list)
        self._relations_by_type: Dict[RelationType, List[str]] = defaultdict(list)
        self._lock = asyncio.Lock()

    async def add_entity(self, entity: GraphEntity) -> None:
        async with self._lock:
            is_new = entity.entity_id not in self._entities
            self._entities[entity.entity_id] = entity
            if is_new:
                self._entities_by_type[entity.entity_type].append(entity.entity_id)
        logger.debug(f"Added entity {entity.entity_id} type={entity.entity_type}")

    async def add_relation(self, relation: GraphRelation) -> None:
        async with self._lock:
            self._relations[relation.relation_id] = relation
            self._relations_by_source[relation.source_id].append(relation.relation_id)
            self._relations_by_target[relation.target_id].append(relation.relation_id)
            self._relations_by_type[relation.relation_type].append(relation.relation_id)
        logger.debug(f"Added relation {relation.relation_id} {relation.source_id} -> {relation.target_id}")

    async def query_entities(self, entity_type: EntityType, filters: Dict[str, Any]) -> List[GraphEntity]:
        async with self._lock:
            entity_ids = list(self._entities_by_type.get(entity_type, []))
            # Copy entities to avoid holding lock during filtering if heavy
            entities_copy = [self._entities.get(eid) for eid in entity_ids]

        results = []
        for entity in entities_copy:
            if not entity:
                continue
            # Apply filters
            match = True
            for key, value in filters.items():
                if key == "name" and value not in entity.name:
                    match = False
                    break
                elif key == "file_path" and value != entity.file_path:
                    match = False
                    break
                elif hasattr(entity, key):
                    attr_val = getattr(entity, key)
                    if attr_val != value:
                        match = False
                        break
                elif key in entity.properties:
                    if entity.properties[key] != value:
                        match = False
                        break
            if match:
                results.append(entity)
        return results

    async def traverse(
        self, start_entity_id: str, relation_types: List[RelationType], max_depth: int = 3
    ) -> Dict[str, Any]:
        """
        BFS traversal from start_entity_id following relation_types.
        Returns visited entities and relations.
        """
        async with self._lock:
            if start_entity_id not in self._entities:
                return {"entities": [], "relations": [], "depths": {}}
            # Copy necessary data
            entities_snapshot = dict(self._entities)
            relations_by_source = {k: list(v) for k, v in self._relations_by_source.items()}
            relations_snapshot = dict(self._relations)

        visited = set()
        queue = deque([(start_entity_id, 0)])
        result_entities: List[GraphEntity] = []
        result_relations: List[GraphRelation] = []
        depths: Dict[str, int] = {start_entity_id: 0}

        while queue:
            current_id, depth = queue.popleft()
            if current_id in visited:
                continue
            if depth > max_depth:
                continue

            visited.add(current_id)
            entity = entities_snapshot.get(current_id)
            if entity:
                result_entities.append(entity)

            if depth == max_depth:
                continue

            # Find outgoing relations
            rel_ids = relations_by_source.get(current_id, [])
            for rel_id in rel_ids:
                rel = relations_snapshot.get(rel_id)
                if not rel:
                    continue
                if relation_types and rel.relation_type not in relation_types:
                    continue
                result_relations.append(rel)
                if rel.target_id not in visited and rel.target_id not in depths:
                    depths[rel.target_id] = depth + 1
                    queue.append((rel.target_id, depth + 1))

        return {
            "entities": [e.to_dict() if hasattr(e, "to_dict") else e for e in result_entities],
            "relations": [r.to_dict() if hasattr(r, "to_dict") else r for r in result_relations],
            "depths": depths,
            "visited_count": len(visited),
        }

    async def impact_analysis(self, entity_id: str, change_type: str) -> Dict[str, Any]:
        """
        Analyze impact of changing entity_id.
        Returns affected entities via reverse traversal + specific relation types.
        """
        async with self._lock:
            if entity_id not in self._entities:
                return {"impacted": [], "risk": "unknown"}
            entities_snapshot = dict(self._entities)
            relations_by_target = {k: list(v) for k, v in self._relations_by_target.items()}
            relations_snapshot = dict(self._relations)

        # For impact analysis, traverse reverse: who depends on this entity?
        impact_relations = {
            RelationType.IMPORTS,
            RelationType.CALLS,
            RelationType.DEPENDS_ON,
            RelationType.EXTENDS,
            RelationType.IMPLEMENTS,
        }

        # BFS on reverse graph (incoming edges)
        visited = set()
        queue = deque([entity_id])
        impacted: List[GraphEntity] = []

        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            visited.add(current)

            # Find entities that have relation TO current (incoming)
            incoming_rel_ids = relations_by_target.get(current, [])
            for rel_id in incoming_rel_ids:
                rel = relations_snapshot.get(rel_id)
                if not rel:
                    continue
                # If relation type indicates dependency, source is impacted
                if rel.relation_type in impact_relations:
                    source_entity = entities_snapshot.get(rel.source_id)
                    if source_entity and rel.source_id not in visited:
                        impacted.append(source_entity)
                        queue.append(rel.source_id)

        # Risk assessment based on count and change_type
        risk = "low"
        if len(impacted) > 10:
            risk = "high"
        elif len(impacted) > 3:
            risk = "medium"
        if change_type in ["delete", "breaking"]:
            risk = "high" if risk != "low" else "medium"

        return {
            "entity_id": entity_id,
            "change_type": change_type,
            "impacted": [e.to_dict() if hasattr(e, "to_dict") else e for e in impacted],
            "impacted_count": len(impacted),
            "risk": risk,
            "visited": list(visited),
        }

    async def find_cycles(self, entity_type: EntityType) -> List[List[str]]:
        """
        Find cycles using iterative DFS to avoid recursion limits.
        Returns list of cycles (each cycle is list of entity_ids).
        """
        async with self._lock:
            entity_ids = list(self._entities_by_type.get(entity_type, []))
            if not entity_ids:
                return []
            # Build adjacency for these entities
            adj: Dict[str, List[str]] = defaultdict(list)
            entity_id_set = set(entity_ids)
            for eid in entity_ids:
                rel_ids = self._relations_by_source.get(eid, [])
                for rel_id in rel_ids:
                    rel = self._relations.get(rel_id)
                    if rel and rel.target_id in entity_id_set:
                        adj[eid].append(rel.target_id)
            # Copy for use outside lock
            adj_copy = {k: list(v) for k, v in adj.items()}
            entity_ids_copy = list(entity_ids)

        # Iterative DFS cycle detection
        visited: Dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=visited
        cycles: List[List[str]] = []

        # Stack holds (node, iterator_index, path)
        # We need to track path for each traversal
        for start in entity_ids_copy:
            if start in visited:
                continue

            # Iterative DFS with explicit stack
            stack = [(start, 0, [start])]  # (node, next_neighbor_idx, path)
            visited[start] = 1

            while stack:
                node, idx, path = stack[-1]
                neighbors = adj_copy.get(node, [])

                if idx < len(neighbors):
                    neighbor = neighbors[idx]
                    # Update stack to next neighbor
                    stack[-1] = (node, idx + 1, path)

                    if neighbor not in visited:
                        visited[neighbor] = 1
                        stack.append((neighbor, 0, path + [neighbor]))
                    elif visited[neighbor] == 1:
                        # Found cycle - neighbor is in current path
                        try:
                            cycle_start_idx = path.index(neighbor)
                            cycle = path[cycle_start_idx:] + [neighbor]
                            cycles.append(cycle)
                        except ValueError:
                            pass
                else:
                    # Done with this node
                    visited[node] = 2
                    stack.pop()

        return cycles

    async def get_call_graph(self, function_id: str, direction: str = "both") -> Dict[str, Any]:
        """
        Get call graph for function.
        direction: 'incoming' (who calls me), 'outgoing' (who I call), 'both'
        """
        async with self._lock:
            if function_id not in self._entities:
                return {"nodes": [], "edges": [], "function_id": function_id}
            entities_snapshot = dict(self._entities)
            relations_by_source = {k: list(v) for k, v in self._relations_by_source.items()}
            relations_by_target = {k: list(v) for k, v in self._relations_by_target.items()}
            relations_snapshot = dict(self._relations)

        nodes = {function_id}
        edges = []

        if direction in ["outgoing", "both"]:
            rel_ids = relations_by_source.get(function_id, [])
            for rel_id in rel_ids:
                rel = relations_snapshot.get(rel_id)
                if rel and rel.relation_type == RelationType.CALLS:
                    nodes.add(rel.target_id)
                    edges.append(rel.to_dict() if hasattr(rel, "to_dict") else rel)

        if direction in ["incoming", "both"]:
            rel_ids = relations_by_target.get(function_id, [])
            for rel_id in rel_ids:
                rel = relations_snapshot.get(rel_id)
                if rel and rel.relation_type == RelationType.CALLS:
                    nodes.add(rel.source_id)
                    edges.append(rel.to_dict() if hasattr(rel, "to_dict") else rel)

        entities = []
        for nid in nodes:
            e = entities_snapshot.get(nid)
            if e:
                entities.append(e.to_dict() if hasattr(e, "to_dict") else e)

        return {"nodes": entities, "edges": edges, "function_id": function_id, "direction": direction}

    async def count(self) -> Dict[str, int]:
        async with self._lock:
            return {
                "entities": len(self._entities),
                "relations": len(self._relations),
                "by_type": {t.value: len(ids) for t, ids in self._entities_by_type.items()},
            }

    async def clear(self):
        async with self._lock:
            self._entities.clear()
            self._relations.clear()
            self._entities_by_type.clear()
            self._relations_by_source.clear()
            self._relations_by_target.clear()
            self._relations_by_type.clear()


class Neo4jKnowledgeGraph:
    """Production Neo4j implementation (requires Neo4j running)."""

    def __init__(self, uri: str, user: str, password: str):
        if not NEO4J_AVAILABLE:
            raise ImportError("neo4j driver not installed")
        self.driver = AsyncGraphDatabase.driver(uri, auth=(user, password))

    async def add_entity(self, entity: GraphEntity) -> None:
        # SECURITY: Use json.dumps for properties, not str(), and avoid eval on read
        async with self.driver.session() as session:
            await session.run(
                """
                MERGE (e:Entity {entity_id: $entity_id})
                SET e.entity_type = $entity_type, e.name = $name,
                    e.qualified_name = $qualified_name, e.file_path = $file_path,
                    e.line_start = $line_start, e.line_end = $line_end,
                    e.properties = $properties, e.source_hash = $source_hash
                """,
                entity_id=entity.entity_id,
                entity_type=entity.entity_type.value,
                name=entity.name,
                qualified_name=entity.qualified_name,
                file_path=entity.file_path,
                line_start=entity.line_start,
                line_end=entity.line_end,
                properties=json.dumps(entity.properties),  # SECURE: json, not str
                source_hash=entity.source_hash,
            )

    async def add_relation(self, relation: GraphRelation) -> None:
        async with self.driver.session() as session:
            await session.run(
                """
                MATCH (a:Entity {entity_id: $source_id}), (b:Entity {entity_id: $target_id})
                MERGE (a)-[r:RELATION {relation_id: $relation_id}]->(b)
                SET r.relation_type = $relation_type, r.properties = $properties, r.weight = $weight
                """,
                source_id=relation.source_id,
                target_id=relation.target_id,
                relation_id=relation.relation_id,
                relation_type=relation.relation_type.value,
                properties=json.dumps(relation.properties),  # SECURE
                weight=relation.weight,
            )

    async def query_entities(self, entity_type: EntityType, filters: Dict[str, Any]) -> List[GraphEntity]:
        async with self.driver.session() as session:
            result = await session.run(
                "MATCH (e:Entity {entity_type: $entity_type}) RETURN e",
                entity_type=entity_type.value,
            )
            records = await result.data()
            entities = []
            for record in records:
                props = record["e"]
                # SECURE: Use json.loads, NEVER eval
                raw_props = props.get("properties", "{}")
                try:
                    if isinstance(raw_props, str):
                        properties = json.loads(raw_props)
                    else:
                        properties = raw_props
                except (json.JSONDecodeError, TypeError):
                    properties = {}
                    logger.warning(f"Failed to parse properties for {props.get('entity_id')}")

                entities.append(
                    GraphEntity(
                        entity_id=props["entity_id"],
                        entity_type=EntityType(props["entity_type"]),
                        name=props["name"],
                        qualified_name=props["qualified_name"],
                        file_path=props["file_path"],
                        line_start=props["line_start"],
                        line_end=props["line_end"],
                        properties=properties,
                        source_hash=props["source_hash"],
                    )
                )
            return entities

    async def traverse(self, start_entity_id: str, relation_types: List[RelationType], max_depth: int = 3) -> Dict[str, Any]:
        raise NotImplementedError("Use InMemoryKnowledgeGraph for local testing - Neo4j traverse requires APOC")

    async def impact_analysis(self, entity_id: str, change_type: str) -> Dict[str, Any]:
        raise NotImplementedError

    async def find_cycles(self, entity_type: EntityType) -> List[List[str]]:
        raise NotImplementedError

    async def get_call_graph(self, function_id: str, direction: str = "both") -> Dict[str, Any]:
        raise NotImplementedError

    async def close(self):
        await self.driver.close()
