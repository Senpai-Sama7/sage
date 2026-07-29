"""
security/encryption.py - AES-GCM encryption with proper AAD, thread safety, bounded cache
Fixed: thread safety, bounded cache, secure defaults
"""

from __future__ import annotations

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import os
import struct
import asyncio
from datetime import datetime, timezone
import base64
from typing import Optional, Dict
import hashlib
import logging

logger = logging.getLogger(__name__)


class SecureEncryption:
    """
    AES-256-GCM envelope encryption.
    Format: [4-byte key_version][12-byte nonce][ciphertext+tag]
    Associated data: key_version (4 bytes) only - consistent for encrypt/decrypt.
    Thread-safe, constant-time operations where possible.
    """

    def __init__(self, key_manager):
        self.key_manager = key_manager
        self.nonce_size = 12
        self.key_version_size = 4
        # AES-GCM max plaintext size: ~2^36 bytes, but we enforce smaller for DoS protection
        self.max_blob_size = 10 * 1024 * 1024  # 10MB

    async def encrypt_blob(self, ctx, blob: bytes) -> bytes:
        if not isinstance(blob, (bytes, bytearray)):
            raise TypeError("blob must be bytes")
        if len(blob) > self.max_blob_size:
            raise ValueError(f"Blob too large: {len(blob)} > {self.max_blob_size}")
        if len(blob) == 0:
            raise ValueError("Blob cannot be empty")

        key_version = await self.key_manager.get_current_version()
        key = await self.key_manager.get_key(key_version)
        if key is None:
            raise ValueError(f"Key version {key_version} not found")
        if len(key) != 32:
            raise ValueError(f"Invalid key length: expected 32, got {len(key)}")

        nonce = os.urandom(self.nonce_size)
        aesgcm = AESGCM(key)
        associated_data = struct.pack(">I", key_version)
        ciphertext = aesgcm.encrypt(nonce, blob, associated_data)
        return struct.pack(">I", key_version) + nonce + ciphertext

    async def decrypt_blob(self, ctx, encrypted: bytes) -> bytes:
        if not isinstance(encrypted, (bytes, bytearray)):
            raise TypeError("encrypted must be bytes")
        if len(encrypted) < self.key_version_size + self.nonce_size + 1:
            raise ValueError("Invalid encrypted data format: too short")
        if len(encrypted) > self.max_blob_size + 64:  # Account for overhead
            raise ValueError("Encrypted blob too large")

        key_version = struct.unpack(">I", encrypted[:4])[0]
        # Validate key_version reasonable range (prevent DoS with huge version numbers)
        if key_version > 1000000 or key_version < 1:
            raise ValueError(f"Invalid key version: {key_version}")

        nonce = encrypted[4 : 4 + self.nonce_size]
        ciphertext = encrypted[4 + self.nonce_size :]

        key = await self.key_manager.get_key(key_version)
        if not key:
            raise ValueError(f"Key version {key_version} not available")
        if len(key) != 32:
            raise ValueError(f"Invalid key length for version {key_version}")

        associated_data = struct.pack(">I", key_version)
        aesgcm = AESGCM(key)
        try:
            return aesgcm.decrypt(nonce, ciphertext, associated_data)
        except Exception as e:
            # Don't leak details about why decryption failed
            logger.warning(f"Decryption failed for key version {key_version}")
            raise ValueError(f"Decryption failed for key version {key_version}") from e

    async def encrypt_string(self, ctx, plaintext: str) -> str:
        """Encrypt string and return base64 encoded."""
        if not isinstance(plaintext, str):
            raise TypeError("plaintext must be string")
        if len(plaintext) > self.max_blob_size:
            raise ValueError("Plaintext too large")
        encrypted = await self.encrypt_blob(ctx, plaintext.encode("utf-8"))
        return base64.b64encode(encrypted).decode("ascii")

    async def decrypt_string(self, ctx, encrypted_b64: str) -> str:
        """Decrypt base64 encoded string."""
        if not isinstance(encrypted_b64, str):
            raise TypeError("encrypted_b64 must be string")
        try:
            encrypted = base64.b64decode(encrypted_b64.encode("ascii"))
        except Exception as e:
            raise ValueError(f"Invalid base64: {e}") from e
        decrypted = await self.decrypt_blob(ctx, encrypted)
        try:
            return decrypted.decode("utf-8")
        except UnicodeDecodeError as e:
            raise ValueError(f"Decrypted data is not valid UTF-8: {e}") from e


class KeyManager:
    """
    Production KeyManager with thread safety and bounded cache.
    In production, should integrate with KMS (AWS KMS, GCP KMS, etc.)
    """

    def __init__(self, kms_client=None, max_cached_versions: int = 100):
        self.kms = kms_client
        self.key_cache: Dict[int, bytes] = {}
        self.current_version: int = 1
        self.rotation_interval = 86400
        self.last_rotation = datetime.now(timezone.utc)
        self._lock = asyncio.Lock()
        self.max_cached = max_cached_versions

    async def get_current_version(self) -> int:
        async with self._lock:
            return self.current_version

    async def get_key(self, version: int) -> Optional[bytes]:
        if not isinstance(version, int) or version < 1:
            raise ValueError(f"Invalid key version: {version}")

        async with self._lock:
            if version in self.key_cache:
                return self.key_cache[version]

        # Generate or fetch outside lock to avoid blocking, then re-check
        generated_key = None
        if version not in self.key_cache:
            if self.kms:
                try:
                    # Placeholder for KMS integration
                    pass
                except Exception as e:
                    logger.error(f"KMS fetch failed for version {version}: {e}")

            if version == 1:
                env_key = os.getenv("ADOS_ENCRYPTION_KEY")
                if env_key:
                    try:
                        decoded = base64.b64decode(env_key)
                        if len(decoded) == 32:
                            generated_key = decoded
                        else:
                            generated_key = hashlib.sha256(env_key.encode()).digest()
                    except Exception:
                        generated_key = hashlib.sha256(env_key.encode()).digest()
                else:
                    generated_key = os.urandom(32)
            else:
                generated_key = os.urandom(32)

        async with self._lock:
            # Double-check after generating
            if version in self.key_cache:
                return self.key_cache[version]
            if generated_key:
                # Bounded cache: evict oldest if needed
                if len(self.key_cache) >= self.max_cached:
                    oldest = min(self.key_cache.keys())
                    del self.key_cache[oldest]
                self.key_cache[version] = generated_key
            return self.key_cache.get(version)

    async def rotate_key(self) -> int:
        async with self._lock:
            old_version = self.current_version
            new_version = old_version + 1
            if len(self.key_cache) >= self.max_cached:
                oldest = min(self.key_cache.keys())
                del self.key_cache[oldest]
            self.key_cache[new_version] = os.urandom(32)
            self.current_version = new_version
            self.last_rotation = datetime.now(timezone.utc)
            logger.info(f"Key rotated from v{old_version} to v{new_version}")
            return new_version

    async def list_versions(self) -> list[int]:
        async with self._lock:
            return sorted(self.key_cache.keys())

    async def delete_version(self, version: int) -> bool:
        """Delete old key version (use with caution)."""
        async with self._lock:
            if version == self.current_version:
                raise ValueError("Cannot delete current key version")
            return self.key_cache.pop(version, None) is not None


class InMemoryKeyManager:
    """Deterministic in-memory KeyManager for testing - thread safe."""

    def __init__(self, initial_key: Optional[bytes] = None):
        self.key_cache: Dict[int, bytes] = {}
        self.current_version = 1
        self._lock = asyncio.Lock()
        if initial_key:
            assert len(initial_key) == 32, "Key must be 32 bytes"
            self.key_cache[1] = initial_key
        else:
            self.key_cache[1] = hashlib.sha256(b"ados-test-key-v1").digest()
        self.last_rotation = datetime.now(timezone.utc)

    async def get_current_version(self) -> int:
        async with self._lock:
            return self.current_version

    async def get_key(self, version: int) -> Optional[bytes]:
        async with self._lock:
            if version in self.key_cache:
                return self.key_cache[version]
            # Deterministic derivation
            key = hashlib.sha256(f"ados-test-key-v{version}".encode()).digest()
            self.key_cache[version] = key
            return key

    async def rotate_key(self) -> int:
        async with self._lock:
            new_version = self.current_version + 1
            self.key_cache[new_version] = hashlib.sha256(f"ados-test-key-v{new_version}".encode()).digest()
            self.current_version = new_version
            self.last_rotation = datetime.now(timezone.utc)
            return new_version
