"""
contracts/knowledge_graph.py - Knowledge graph contracts
Fixed: validation, bounded properties, secure helpers
"""

from __future__ import annotations

from typing import Protocol, List, Dict, Any
from dataclasses import dataclass, field, asdict
from enum import Enum
import hashlib


class EntityType(str, Enum):
    CLASS = "class"
    FUNCTION = "function"
    MODULE = "module"
    FILE = "file"
    DIRECTORY = "directory"
    API_ENDPOINT = "api_endpoint"
    DATABASE_TABLE = "database_table"
    TEST_CASE = "test_case"
    DEPENDENCY = "dependency"
    SERVICE = "service"


class RelationType(str, Enum):
    IMPORTS = "imports"
    EXTENDS = "extends"
    IMPLEMENTS = "implements"
    CALLS = "calls"
    WRITES = "writes"
    READS = "reads"
    DEPENDS_ON = "depends_on"
    TESTED_BY = "tested_by"
    BREAKS = "breaks"
    DEPLOYS_TO = "deploys_to"
    OWNS = "owns"
    DOCUMENTED_BY = "documented_by"


@dataclass
class GraphEntity:
    entity_id: str
    entity_type: EntityType
    name: str
    qualified_name: str
    file_path: str
    line_start: int
    line_end: int
    properties: Dict[str, Any] = field(default_factory=dict)
    source_hash: str = ""

    def __post_init__(self):
        # Validation
        if not self.entity_id or len(self.entity_id) > 256:
            raise ValueError(f"Invalid entity_id: {self.entity_id}")
        if len(self.name) > 512 or len(self.qualified_name) > 1024:
            raise ValueError("Name too long")
        if len(self.file_path) > 1024:
            raise ValueError("file_path too long")
        if self.line_start < 0 or self.line_end < 0 or self.line_end < self.line_start:
            raise ValueError(f"Invalid line range: {self.line_start}-{self.line_end}")
        if len(self.properties) > 100:
            raise ValueError("Too many properties")
        # Auto-compute hash if not provided
        if not self.source_hash:
            content = f"{self.qualified_name}:{self.file_path}:{self.line_start}:{self.line_end}"
            self.source_hash = hashlib.sha256(content.encode()).hexdigest()[:16]

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["entity_type"] = self.entity_type.value if isinstance(self.entity_type, Enum) else self.entity_type
        return d

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "GraphEntity":
        if not isinstance(data, dict):
            raise TypeError("data must be dict")
        data_copy = dict(data)
        if isinstance(data_copy.get("entity_type"), str):
            try:
                data_copy["entity_type"] = EntityType(data_copy["entity_type"])
            except ValueError as e:
                raise ValueError(f"Invalid entity_type: {data_copy['entity_type']}") from e
        return cls(**data_copy)


@dataclass
class GraphRelation:
    relation_id: str
    source_id: str
    target_id: str
    relation_type: RelationType
    properties: Dict[str, Any] = field(default_factory=dict)
    weight: float = 1.0

    def __post_init__(self):
        if not self.relation_id or len(self.relation_id) > 256:
            raise ValueError(f"Invalid relation_id: {self.relation_id}")
        if not self.source_id or not self.target_id:
            raise ValueError("source_id and target_id required")
        if self.source_id == self.target_id and self.relation_type != RelationType.DEPENDS_ON:
            # Allow self-dependency only for DEPENDS_ON? Actually no self-calls either? Let's allow but warn
            pass
        if not 0 <= self.weight <= 10:
            raise ValueError(f"Weight must be in [0,10], got {self.weight}")
        if len(self.properties) > 50:
            raise ValueError("Too many properties")

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["relation_type"] = self.relation_type.value if isinstance(self.relation_type, Enum) else self.relation_type
        return d

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "GraphRelation":
        if not isinstance(data, dict):
            raise TypeError("data must be dict")
        data_copy = dict(data)
        if isinstance(data_copy.get("relation_type"), str):
            try:
                data_copy["relation_type"] = RelationType(data_copy["relation_type"])
            except ValueError as e:
                raise ValueError(f"Invalid relation_type: {data_copy['relation_type']}") from e
        return cls(**data_copy)


class KnowledgeGraphStore(Protocol):
    async def add_entity(self, entity: GraphEntity) -> None: ...
    async def add_relation(self, relation: GraphRelation) -> None: ...
    async def query_entities(self, entity_type: EntityType, filters: Dict[str, Any]) -> List[GraphEntity]: ...
    async def traverse(self, start_entity_id: str, relation_types: List[RelationType], max_depth: int = 3) -> Dict[str, Any]: ...
    async def impact_analysis(self, entity_id: str, change_type: str) -> Dict[str, Any]: ...
    async def find_cycles(self, entity_type: EntityType) -> List[List[str]]: ...
    async def get_call_graph(self, function_id: str, direction: str = "both") -> Dict[str, Any]: ...
