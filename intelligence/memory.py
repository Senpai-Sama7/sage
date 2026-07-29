"""
intelligence/memory.py - 7-tier memory hierarchy with fixes
Fixed: lock contention - copy data before heavy processing, proper touch handling
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, List, Dict, Optional
from datetime import datetime, timezone
import uuid
import logging

from contracts.memory import MemoryTier, MemoryEntry

logger = logging.getLogger(__name__)


class InMemoryMemoryManager:
    """
    In-memory 7-tier memory manager.
    Fixed: minimal lock hold time, bounded memory, proper expiration.
    """

    def __init__(self, max_entries_per_tier: int = 10000):
        self._store: Dict[MemoryTier, Dict[str, MemoryEntry]] = {tier: {} for tier in MemoryTier}
        self._lock = asyncio.Lock()
        self._max_entries = max_entries_per_tier

    async def store(self, tier: MemoryTier, key: str, value: Any, metadata: Optional[Dict] = None) -> str:
        if not key or len(key) > 512:
            raise ValueError(f"Invalid key length: {len(key) if key else 0}")

        entry_id = str(uuid.uuid4())
        entry = MemoryEntry(
            entry_id=entry_id,
            tier=tier,
            content=value,
            metadata=metadata or {},
            created_at=datetime.now(timezone.utc).isoformat(),
            expires_at=None,
            access_count=0,
            last_accessed=None,
            confidence=1.0,
            source="system",
        )
        async with self._lock:
            # Bounded memory: LRU eviction if too many
            if len(self._store[tier]) >= self._max_entries:
                # Remove lowest confidence or oldest
                sorted_keys = sorted(
                    self._store[tier].keys(),
                    key=lambda k: (
                        self._store[tier][k].confidence,
                        self._store[tier][k].created_at,
                    ),
                )
                for old_key in sorted_keys[: self._max_entries // 10]:
                    del self._store[tier][old_key]

            self._store[tier][key] = entry
        logger.debug(f"Stored memory {tier.value}:{key} id={entry_id}")
        return entry_id

    async def retrieve(self, tier: MemoryTier, key: str) -> Optional[MemoryEntry]:
        async with self._lock:
            entry = self._store[tier].get(key)
            if not entry:
                return None
            if entry.is_expired():
                del self._store[tier][key]
                return None
            # Create copy with incremented access to avoid holding lock during touch logic
            # Actually touch needs to mutate - we do it within lock but minimal
            entry.touch()
            # Return same object (now touched) - caller shouldn't mutate
            return entry

    async def search(self, query: str, tiers: List[MemoryTier], limit: int = 10) -> List[MemoryEntry]:
        """
        Fixed: copy data out of lock before heavy processing to avoid contention.
        """
        if not query or len(query) > 1000:
            return []

        query_lower = query.lower()
        query_terms = query_lower.split()
        if len(query_terms) > 20:
            query_terms = query_terms[:20]  # Limit terms

        # Copy entries outside lock processing
        async with self._lock:
            entries_to_search = []
            for tier in tiers:
                for key, entry in self._store[tier].items():
                    if entry.is_expired():
                        continue
                    # Copy relevant fields to avoid holding lock
                    entries_to_search.append(
                        {
                            "key": key,
                            "entry": entry,
                            "tier": tier,
                        }
                    )

        # Now process without lock
        results: List[tuple[float, MemoryEntry]] = []
        for item in entries_to_search:
            key = item["key"]
            entry = item["entry"]

            content_str = ""
            try:
                if isinstance(entry.content, str):
                    content_str = entry.content.lower()
                elif isinstance(entry.content, dict):
                    content_str = json.dumps(entry.content).lower()
                else:
                    content_str = str(entry.content).lower()
                # Limit content length for search to avoid DoS
                if len(content_str) > 10000:
                    content_str = content_str[:10000]
            except Exception:
                content_str = ""

            try:
                search_corpus = f"{key} {content_str} {json.dumps(entry.metadata).lower()[:2000]}"
            except Exception:
                search_corpus = f"{key} {content_str}"

            score = 0.0
            for term in query_terms:
                if term in search_corpus:
                    score += 1.0
                    if term in key.lower():
                        score += 0.5

            score += min(entry.access_count * 0.1, 1.0)
            score *= max(entry.confidence, 0.01)  # Avoid zeroing out

            if score > 0:
                results.append((score, entry))

        results.sort(key=lambda x: x[0], reverse=True)
        return [entry for _, entry in results[:limit]]

    async def consolidate(self, from_tier: MemoryTier, to_tier: MemoryTier, criteria: Dict[str, Any]) -> int:
        min_access = criteria.get("min_access_count", 0)
        min_age_hours = criteria.get("min_age_hours", 0)
        max_entries = min(criteria.get("max_entries", 100), 1000)  # Cap

        now = datetime.now(timezone.utc)
        to_move: List[tuple[str, MemoryEntry]] = []

        async with self._lock:
            # First pass: collect candidates (hold lock, but fast)
            for key, entry in list(self._store[from_tier].items()):
                if entry.is_expired():
                    del self._store[from_tier][key]
                    continue

                if entry.access_count < min_access:
                    continue

                if min_age_hours > 0:
                    try:
                        created = datetime.fromisoformat(entry.created_at.replace("Z", "+00:00"))
                        age_hours = (now - created).total_seconds() / 3600
                        if age_hours < min_age_hours:
                            continue
                    except Exception:
                        pass

                to_move.append((key, entry))
                if len(to_move) >= max_entries:
                    break

            # Second pass: move (still under lock but necessary for consistency)
            moved = 0
            for key, entry in to_move:
                new_entry = MemoryEntry(
                    entry_id=str(uuid.uuid4()),
                    tier=to_tier,
                    content=entry.content,
                    metadata={**entry.metadata, "consolidated_from": from_tier.value},
                    created_at=now.isoformat(),
                    expires_at=None,
                    access_count=entry.access_count,
                    last_accessed=entry.last_accessed,
                    confidence=entry.confidence * 0.95,
                    source=entry.source,
                )
                self._store[to_tier][key] = new_entry
                if key in self._store[from_tier]:
                    del self._store[from_tier][key]
                moved += 1

        logger.info(f"Consolidated {moved} entries from {from_tier.value} to {to_tier.value}")
        return moved

    async def decay(self, tier: MemoryTier, decay_factor: float = 0.95) -> None:
        if not 0 < decay_factor <= 1:
            raise ValueError(f"decay_factor must be in (0,1], got {decay_factor}")

        async with self._lock:
            to_remove = []
            for key, entry in self._store[tier].items():
                new_confidence = entry.confidence * decay_factor
                entry.__dict__["confidence"] = new_confidence
                if new_confidence < 0.1:
                    to_remove.append(key)

            for k in to_remove:
                self._store[tier].pop(k, None)

        logger.debug(f"Decay applied to {tier.value} factor={decay_factor}, removed {len(to_remove)}")

    async def get_context_window(self, task_id: str, max_tokens: int = 4000) -> Dict[str, Any]:
        if max_tokens <= 0 or max_tokens > 100000:
            raise ValueError(f"max_tokens out of range: {max_tokens}")

        max_chars = max_tokens * 4
        context = {
            "task_id": task_id,
            "memories": [],
            "total_chars": 0,
            "tiers_searched": [],
        }

        ordered_tiers = [
            MemoryTier.L1_CONVERSATION,
            MemoryTier.L2_WORKING,
            MemoryTier.L3_PROJECT,
            MemoryTier.L4_REPOSITORY,
            MemoryTier.L5_SEMANTIC,
            MemoryTier.L6_FAILURE,
            MemoryTier.L7_ANALYTICS,
        ]

        async with self._lock:
            all_entries = []
            for tier in ordered_tiers:
                for key, entry in self._store[tier].items():
                    if not entry.is_expired():
                        all_entries.append((tier, key, entry))
            # Copy out
            entries_copy = list(all_entries)

        # Process without lock
        for tier, key, entry in entries_copy:
            if context["total_chars"] >= max_chars:
                break
            if tier.value not in context["tiers_searched"]:
                context["tiers_searched"].append(tier.value)

            try:
                content_str = str(entry.content)
                if len(content_str) > 5000:
                    content_str = content_str[:5000]
            except Exception:
                content_str = ""

            if context["total_chars"] + len(content_str) > max_chars:
                continue

            context["memories"].append(
                {
                    "tier": tier.value,
                    "key": key,
                    "content": entry.content,
                    "confidence": entry.confidence,
                    "access_count": entry.access_count,
                }
            )
            context["total_chars"] += len(content_str)

        return context

    async def count(self, tier: Optional[MemoryTier] = None) -> Dict[str, int]:
        async with self._lock:
            if tier:
                count = len([e for e in self._store[tier].values() if not e.is_expired()])
                return {tier.value: count}
            result = {}
            for t in MemoryTier:
                result[t.value] = len([e for e in self._store[t].values() if not e.is_expired()])
            return result

    async def clear(self, tier: Optional[MemoryTier] = None):
        async with self._lock:
            if tier:
                self._store[tier].clear()
            else:
                for t in MemoryTier:
                    self._store[t].clear()
