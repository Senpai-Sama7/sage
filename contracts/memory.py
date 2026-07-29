"""
contracts/memory.py - 7-tier memory hierarchy
Fixed: touch() no longer uses __dict__ hack, proper validation, immutable-friendly
"""

from __future__ import annotations

from typing import Protocol, Any, List, Dict, Optional
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum


class MemoryTier(str, Enum):
    L1_CONVERSATION = "l1_conversation"
    L2_WORKING = "l2_working"
    L3_PROJECT = "l3_project"
    L4_REPOSITORY = "l4_repository"
    L5_SEMANTIC = "l5_semantic"
    L6_FAILURE = "l6_failure"
    L7_ANALYTICS = "l7_analytics"

    @classmethod
    def all_tiers(cls) -> List["MemoryTier"]:
        return list(cls)

    def level(self) -> int:
        mapping = {
            MemoryTier.L1_CONVERSATION: 1,
            MemoryTier.L2_WORKING: 2,
            MemoryTier.L3_PROJECT: 3,
            MemoryTier.L4_REPOSITORY: 4,
            MemoryTier.L5_SEMANTIC: 5,
            MemoryTier.L6_FAILURE: 6,
            MemoryTier.L7_ANALYTICS: 7,
        }
        return mapping[self]

    def is_ephemeral(self) -> bool:
        """L1-L2 are ephemeral, L3+ are persistent."""
        return self in (MemoryTier.L1_CONVERSATION, MemoryTier.L2_WORKING)


@dataclass
class MemoryEntry:
    entry_id: str
    tier: MemoryTier
    content: Any
    metadata: Dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    expires_at: Optional[str] = None
    access_count: int = 0
    last_accessed: Optional[str] = None
    confidence: float = 1.0
    source: str = "system"

    def __post_init__(self):
        # Validation
        if not self.entry_id or len(self.entry_id) > 128:
            raise ValueError(f"Invalid entry_id: {self.entry_id}")
        if not 0 <= self.confidence <= 1:
            raise ValueError(f"Confidence must be in [0,1], got {self.confidence}")
        if self.access_count < 0:
            raise ValueError(f"access_count must be >=0, got {self.access_count}")

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["tier"] = self.tier.value if isinstance(self.tier, Enum) else self.tier
        return d

    def touch(self) -> None:
        """Increment access count and update last_accessed - fixed, no __dict__ hack."""
        # MemoryEntry is mutable by design (not frozen), so direct assignment is fine
        # This is intentionally mutable for performance - access tracking
        self.access_count += 1
        self.last_accessed = datetime.now(timezone.utc).isoformat()

    def with_confidence(self, new_confidence: float) -> "MemoryEntry":
        """Return new entry with updated confidence (immutable style)."""
        if not 0 <= new_confidence <= 1:
            raise ValueError(f"Confidence must be in [0,1], got {new_confidence}")
        return MemoryEntry(
            entry_id=self.entry_id,
            tier=self.tier,
            content=self.content,
            metadata=dict(self.metadata),
            created_at=self.created_at,
            expires_at=self.expires_at,
            access_count=self.access_count,
            last_accessed=self.last_accessed,
            confidence=new_confidence,
            source=self.source,
        )

    def is_expired(self) -> bool:
        if not self.expires_at:
            return False
        try:
            exp = datetime.fromisoformat(self.expires_at.replace("Z", "+00:00"))
            return datetime.now(timezone.utc) > exp
        except Exception:
            # If expires_at is malformed, treat as not expired to avoid data loss
            return False

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "MemoryEntry":
        if not isinstance(data, dict):
            raise TypeError("data must be dict")
        # Copy to avoid mutating input
        data_copy = dict(data)
        if isinstance(data_copy.get("tier"), str):
            try:
                data_copy["tier"] = MemoryTier(data_copy["tier"])
            except ValueError as e:
                raise ValueError(f"Invalid tier: {data_copy['tier']}") from e
        return cls(**data_copy)


class MemoryManager(Protocol):
    async def store(self, tier: MemoryTier, key: str, value: Any, metadata: Optional[Dict] = None) -> str: ...
    async def retrieve(self, tier: MemoryTier, key: str) -> Optional[MemoryEntry]: ...
    async def search(self, query: str, tiers: List[MemoryTier], limit: int = 10) -> List[MemoryEntry]: ...
    async def consolidate(self, from_tier: MemoryTier, to_tier: MemoryTier, criteria: Dict[str, Any]) -> int: ...
    async def decay(self, tier: MemoryTier, decay_factor: float = 0.95) -> None: ...
    async def get_context_window(self, task_id: str, max_tokens: int = 4000) -> Dict[str, Any]: ...
