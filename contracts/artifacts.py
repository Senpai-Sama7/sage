"""
contracts/artifacts.py - Immutable artifact registry
Fixed: bounded memory, proper validation, no DoS via large content
"""

from __future__ import annotations

from pydantic import BaseModel, Field, ConfigDict, field_validator
from typing import Optional, Dict, Any
import hashlib
import json
from datetime import datetime, timezone
import asyncio


class ArtifactVersion(BaseModel):
    model_config = ConfigDict(frozen=False)

    artifact_type: str = Field(..., min_length=1, max_length=100, pattern=r"^[a-zA-Z_][a-zA-Z0-9_\-]*$")
    artifact_id: str = Field(..., min_length=1, max_length=256)
    version: str = Field(..., pattern=r"^\d+\.\d+\.\d+$")
    content_hash: str = Field(..., min_length=10, max_length=128)
    content: Dict[str, Any]
    author: str = Field(..., min_length=1, max_length=128)
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    parent_version: Optional[str] = Field(default=None, max_length=20)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("content")
    @classmethod
    def validate_content_size(cls, v):
        # Prevent DoS via huge content
        content_str = json.dumps(v, default=str)
        if len(content_str) > 5 * 1024 * 1024:  # 5MB
            raise ValueError(f"Content too large: {len(content_str)} bytes")
        if len(v) > 1000:
            raise ValueError("Content has too many keys")
        return v

    @field_validator("artifact_id")
    @classmethod
    def validate_artifact_id(cls, v):
        if ".." in v or "/" in v or "\\" in v:
            raise ValueError(f"Invalid artifact_id: {v}")
        return v


class ImmutableArtifactRegistry:
    """
    Immutable artifact registry with bounded memory and validation.
    """

    def __init__(self, max_artifacts: int = 10000):
        self._memory_store: Dict[str, Dict[str, ArtifactVersion]] = {}
        self._lock = asyncio.Lock()
        self._max_artifacts = max_artifacts

    @staticmethod
    def _compute_hash(content: Dict[str, Any]) -> str:
        try:
            content_str = json.dumps(content, sort_keys=True, default=str)
        except (TypeError, ValueError) as e:
            raise ValueError(f"Content not JSON serializable: {e}") from e
        if len(content_str) > 5 * 1024 * 1024:
            raise ValueError("Content too large for hashing")
        return hashlib.sha256(content_str.encode()).hexdigest()

    @staticmethod
    def _increment_version(version: str) -> str:
        parts = version.split(".")
        if len(parts) != 3:
            return "0.1.0"
        try:
            major, minor, patch = int(parts[0]), int(parts[1]), int(parts[2])
            if major < 0 or minor < 0 or patch < 0 or major > 10000 or minor > 10000 or patch > 10000:
                return "0.1.0"
            return f"{major}.{minor + 1}.{patch}"
        except (ValueError, OverflowError):
            return "0.1.0"

    async def publish_artifact(
        self,
        conn,
        artifact_type: str,
        artifact_id: str,
        content: Dict[str, Any],
        author: str,
        parent_version: Optional[str] = None,
    ) -> ArtifactVersion:
        # Validation
        if not artifact_type or len(artifact_type) > 100:
            raise ValueError(f"Invalid artifact_type: {artifact_type}")
        if not artifact_id or len(artifact_id) > 256:
            raise ValueError(f"Invalid artifact_id: {artifact_id}")
        if not author or len(author) > 128:
            raise ValueError(f"Invalid author: {author}")

        content_hash = self._compute_hash(content)

        if conn is None or not hasattr(conn, "fetchrow"):
            return await self._publish_memory(artifact_type, artifact_id, content, content_hash, author, parent_version)

        try:
            latest = await self.get_latest_version(conn, artifact_type, artifact_id)
            new_version = self._increment_version(latest.version if latest else "0.0.0")
            query = """
                INSERT INTO artifact_registry (artifact_type, artifact_id, version, content_hash, content, author, parent_version)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                RETURNING *
            """
            row = await conn.fetchrow(
                query,
                artifact_type,
                artifact_id,
                new_version,
                content_hash,
                json.dumps(content),
                author,
                parent_version,
            )
            if row is None:
                raise RuntimeError("Failed to insert artifact")
            data = dict(row) if not isinstance(row, dict) else row
            if isinstance(data.get("content"), str):
                try:
                    data["content"] = json.loads(data["content"])
                except Exception:
                    pass
            return ArtifactVersion(**data)
        except Exception:
            raise

    async def _publish_memory(
        self,
        artifact_type: str,
        artifact_id: str,
        content: Dict[str, Any],
        content_hash: str,
        author: str,
        parent_version: Optional[str] = None,
    ) -> ArtifactVersion:
        async with self._lock:
            key = f"{artifact_type}:{artifact_id}"
            existing = self._memory_store.get(key, {})

            # Bounded memory check
            total_artifacts = sum(len(v) for v in self._memory_store.values())
            if total_artifacts >= self._max_artifacts:
                # Evict oldest artifact type
                oldest_key = min(
                    self._memory_store.keys(),
                    key=lambda k: min(
                        (v.created_at for v in self._memory_store[k].values()), default=""
                    ),
                )
                del self._memory_store[oldest_key]

            latest_version = "0.0.0"
            if existing:
                latest = max(existing.values(), key=lambda x: x.created_at)
                latest_version = latest.version
            new_version = self._increment_version(latest_version)
            artifact = ArtifactVersion(
                artifact_type=artifact_type,
                artifact_id=artifact_id,
                version=new_version,
                content_hash=content_hash,
                content=content,
                author=author,
                parent_version=parent_version,
            )
            if key not in self._memory_store:
                self._memory_store[key] = {}
            self._memory_store[key][new_version] = artifact
            return artifact

    async def get_version(self, conn, artifact_type: str, artifact_id: str, version: str) -> Optional[ArtifactVersion]:
        if conn is None or not hasattr(conn, "fetchrow"):
            async with self._lock:
                key = f"{artifact_type}:{artifact_id}"
                return self._memory_store.get(key, {}).get(version)

        query = "SELECT * FROM artifact_registry WHERE artifact_type = $1 AND artifact_id = $2 AND version = $3"
        row = await conn.fetchrow(query, artifact_type, artifact_id, version)
        if not row:
            return None
        data = dict(row) if not isinstance(row, dict) else row
        if isinstance(data.get("content"), str):
            try:
                data["content"] = json.loads(data["content"])
            except Exception:
                pass
        return ArtifactVersion(**data)

    async def get_latest_version(self, conn, artifact_type: str, artifact_id: str) -> Optional[ArtifactVersion]:
        if conn is None or not hasattr(conn, "fetchrow"):
            async with self._lock:
                key = f"{artifact_type}:{artifact_id}"
                versions = self._memory_store.get(key, {})
                if not versions:
                    return None
                return max(versions.values(), key=lambda x: x.created_at)

        query = "SELECT * FROM artifact_registry WHERE artifact_type = $1 AND artifact_id = $2 ORDER BY created_at DESC LIMIT 1"
        row = await conn.fetchrow(query, artifact_type, artifact_id)
        if not row:
            return None
        data = dict(row) if not isinstance(row, dict) else row
        if isinstance(data.get("content"), str):
            try:
                data["content"] = json.loads(data["content"])
            except Exception:
                pass
        return ArtifactVersion(**data)

    async def list_versions(self, conn, artifact_type: str, artifact_id: str) -> list[ArtifactVersion]:
        if conn is None or not hasattr(conn, "fetchrow"):
            async with self._lock:
                key = f"{artifact_type}:{artifact_id}"
                return sorted(
                    list(self._memory_store.get(key, {}).values()),
                    key=lambda x: x.created_at,
                )

        query = "SELECT * FROM artifact_registry WHERE artifact_type = $1 AND artifact_id = $2 ORDER BY created_at ASC"
        rows = await conn.fetch(query, artifact_type, artifact_id)
        result = []
        for row in rows:
            data = dict(row) if not isinstance(row, dict) else row
            if isinstance(data.get("content"), str):
                try:
                    data["content"] = json.loads(data["content"])
                except Exception:
                    pass
            result.append(ArtifactVersion(**data))
        return result

    async def clear_memory(self):
        async with self._lock:
            self._memory_store.clear()
