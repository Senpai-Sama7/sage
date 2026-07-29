"""
Tests for security layer - encryption, validators, sanitizers
"""

import pytest
import pathlib
import tempfile
import os
import base64
import hashlib

from security.encryption import SecureEncryption, InMemoryKeyManager, KeyManager
from security.validators import SecurePathValidator, SQLSanitizer, SecretRedactor


class TestEncryption:
    @pytest.mark.asyncio
    async def test_encrypt_decrypt_roundtrip(self):
        key_manager = InMemoryKeyManager()
        encryption = SecureEncryption(key_manager=key_manager)

        plaintext = b"Hello, this is secret data!"
        encrypted = await encryption.encrypt_blob(None, plaintext)

        # Encrypted should be different and longer (version + nonce + ciphertext + tag)
        assert encrypted != plaintext
        assert len(encrypted) > len(plaintext) + 16  # At least nonce + version + tag

        decrypted = await encryption.decrypt_blob(None, encrypted)
        assert decrypted == plaintext

    @pytest.mark.asyncio
    async def test_encrypt_string_roundtrip(self):
        key_manager = InMemoryKeyManager()
        encryption = SecureEncryption(key_manager=key_manager)

        plaintext = "Hello secret string with unicode: cafe"
        encrypted_b64 = await encryption.encrypt_string(None, plaintext)

        # Should be base64
        assert isinstance(encrypted_b64, str)
        base64.b64decode(encrypted_b64)  # Should not raise

        decrypted = await encryption.decrypt_string(None, encrypted_b64)
        assert decrypted == plaintext

    @pytest.mark.asyncio
    async def test_encrypt_different_nonces(self):
        """Same plaintext encrypted twice should give different ciphertexts (nonce uniqueness)."""
        key_manager = InMemoryKeyManager()
        encryption = SecureEncryption(key_manager=key_manager)

        plaintext = b"same message"
        enc1 = await encryption.encrypt_blob(None, plaintext)
        enc2 = await encryption.encrypt_blob(None, plaintext)

        assert enc1 != enc2  # Nonces should differ
        # But both should decrypt correctly
        assert await encryption.decrypt_blob(None, enc1) == plaintext
        assert await encryption.decrypt_blob(None, enc2) == plaintext

    @pytest.mark.asyncio
    async def test_key_rotation(self):
        key_manager = InMemoryKeyManager()
        encryption = SecureEncryption(key_manager=key_manager)

        # Encrypt with v1
        v1 = await key_manager.get_current_version()
        assert v1 == 1
        plaintext = b"test data"
        enc_v1 = await encryption.encrypt_blob(None, plaintext)

        # Rotate to v2
        v2 = await key_manager.rotate_key()
        assert v2 == 2
        assert await key_manager.get_current_version() == 2

        # Encrypt with v2
        enc_v2 = await encryption.encrypt_blob(None, plaintext)
        assert enc_v1 != enc_v2

        # Both should decrypt (key manager keeps old keys)
        assert await encryption.decrypt_blob(None, enc_v1) == plaintext
        assert await encryption.decrypt_blob(None, enc_v2) == plaintext

    @pytest.mark.asyncio
    async def test_decrypt_invalid_data(self):
        key_manager = InMemoryKeyManager()
        encryption = SecureEncryption(key_manager=key_manager)

        with pytest.raises(ValueError, match="too short"):
            await encryption.decrypt_blob(None, b"short")

        with pytest.raises(ValueError):
            await encryption.decrypt_blob(None, b"\x00\x00\x00\x01" + b"\x00" * 20)  # Invalid ciphertext

    @pytest.mark.asyncio
    async def test_key_manager_deterministic(self):
        """InMemoryKeyManager should give deterministic keys for same version."""
        km1 = InMemoryKeyManager()
        km2 = InMemoryKeyManager()

        key1_v1 = await km1.get_key(1)
        key2_v1 = await km2.get_key(1)
        assert key1_v1 == key2_v1

        key1_v2 = await km1.get_key(2)
        key2_v2 = await km2.get_key(2)
        assert key1_v2 == key2_v2
        assert key1_v1 != key1_v2

    @pytest.mark.asyncio
    async def test_production_key_manager(self):
        km = KeyManager()
        key = await km.get_key(1)
        assert len(key) == 32

        v2 = await km.rotate_key()
        assert v2 == 2
        key2 = await km.get_key(2)
        assert len(key2) == 32
        assert key != key2


class TestPathValidator:
    def test_valid_path(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            valid = validator.validate_path("subdir/file.txt")
            assert tmpdir in str(valid)

    def test_traversal_blocked(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            with pytest.raises(PermissionError, match="traversal|outside"):
                validator.validate_path("../../etc/passwd")

            with pytest.raises(PermissionError):
                validator.validate_path("../../../etc/passwd")

    def test_absolute_path_normalized(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            # Absolute path input should be treated as relative (strip leading /)
            result = validator.validate_path("/subdir/file.txt")
            assert tmpdir in str(result)
            # Should NOT be /subdir/file.txt but tmpdir/subdir/file.txt
            assert str(result).startswith(tmpdir)

    def test_null_byte_injection_blocked(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            with pytest.raises(PermissionError, match="null byte"):
                validator.validate_path("file.txt\x00.png")

    def test_empty_path_blocked(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            with pytest.raises(PermissionError):
                validator.validate_path("")

    def test_nested_path(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            validator = SecurePathValidator(tmpdir)
            result = validator.validate_path("a/b/c/d/file.txt")
            # Parent chain validation - should succeed
            assert "a" in str(result)


class TestSQLSanitizer:
    def test_valid_identifiers(self):
        assert SQLSanitizer.validate_identifier("my_table") == "my_table"
        assert SQLSanitizer.validate_identifier("_private") == "_private"
        assert SQLSanitizer.validate_identifier("Table123") == "Table123"
        assert SQLSanitizer.validate_identifier("schema.table") == "schema.table"

    def test_invalid_identifiers(self):
        with pytest.raises(ValueError):
            SQLSanitizer.validate_identifier("")

        with pytest.raises(ValueError):
            SQLSanitizer.validate_identifier("123table")  # Starts with number

        with pytest.raises(ValueError):
            SQLSanitizer.validate_identifier("table; DROP TABLE users")

        with pytest.raises(ValueError):
            SQLSanitizer.validate_identifier("my-table")  # Hyphen not allowed

    def test_dangerous_keywords_blocked(self):
        with pytest.raises(ValueError, match="dangerous pattern"):
            SQLSanitizer.validate_identifier("DROP TABLE")

        with pytest.raises(ValueError, match="dangerous pattern"):
            SQLSanitizer.validate_identifier("users; DELETE FROM users")

    def test_sanitize_query(self):
        query = "SELECT * FROM users WHERE id = $1"
        result = SQLSanitizer.sanitize_query(query, {"id": 123})
        assert result == query


class TestSecretRedactor:
    def test_redact_password(self):
        text = "Connecting with password=supersecret123"
        redacted = SecretRedactor.redact(text)
        assert "supersecret123" not in redacted
        assert "***" in redacted

    def test_redact_api_key(self):
        text = "api_key=sk-1234567890abcdef"
        redacted = SecretRedactor.redact(text)
        assert "sk-1234567890abcdef" not in redacted

    def test_redact_dict(self):
        data = {
            "username": "john",
            "password": "secret123",
            "api_key": "key-abc",
            "nested": {"token": "bearer-token-123"},
            "safe": "visible",
        }
        redacted = SecretRedactor.redact_dict(data)
        assert redacted["password"] == "***"
        assert redacted["api_key"] == "***"
        assert redacted["nested"]["token"] == "***"
        assert redacted["username"] == "john"
        assert redacted["safe"] == "visible"

    def test_redact_preserves_non_secrets(self):
        text = "Hello world, this is normal text"
        redacted = SecretRedactor.redact(text)
        # Should not over-redact normal text (our implementation is conservative)
        assert "Hello" in redacted or redacted == text
