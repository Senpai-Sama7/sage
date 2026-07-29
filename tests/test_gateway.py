"""
Tests for gateway - FastAPI app
Fixed: use valid UUIDs for command_id and session_id validation
"""

import pytest
import uuid
from fastapi.testclient import TestClient

from gateway.main import app


@pytest.fixture
def client():
    return TestClient(app)


def test_root(client):
    response = client.get("/")
    assert response.status_code == 200
    data = response.json()
    assert data["service"] == "ADOS Session Gateway"
    assert "version" in data


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert "status" in data
    assert data["status"] in ["healthy", "unhealthy", "degraded"]
    assert "checks" in data
    assert "timestamp" in data


def test_create_session(client):
    payload = {
        "user_id": "test-user",
        "repo_id": "test-repo",
        "tenant_id": "default",
    }
    response = client.post("/sessions", json=payload)
    assert response.status_code == 200
    data = response.json()
    assert "session_id" in data
    assert "expires_at" in data


def test_create_session_missing_fields(client):
    payload = {"user_id": "test-user"}  # Missing repo_id
    response = client.post("/sessions", json=payload)
    assert response.status_code == 400


def test_create_session_idempotency(client):
    # FIXED: must be valid UUID format now
    command_id = str(uuid.uuid4())
    payload = {
        "user_id": "test-user",
        "repo_id": "test-repo",
        "command_id": command_id,
    }

    response1 = client.post("/sessions", json=payload)
    assert response1.status_code == 200
    data1 = response1.json()

    # Same command_id should return same session (idempotent)
    response2 = client.post("/sessions", json=payload)
    assert response2.status_code == 200
    data2 = response2.json()

    assert data1["session_id"] == data2["session_id"]


def test_get_session(client):
    # Create first
    payload = {"user_id": "user-1", "repo_id": "repo-1"}
    create_resp = client.post("/sessions", json=payload)
    assert create_resp.status_code == 200
    session_id = create_resp.json()["session_id"]

    # Get
    get_resp = client.get(f"/sessions/{session_id}")
    assert get_resp.status_code == 200
    data = get_resp.json()
    assert data["session_id"] == session_id


def test_get_nonexistent_session(client):
    # FIXED: use valid UUID that doesn't exist, not invalid format
    fake_uuid = str(uuid.uuid4())
    response = client.get(f"/sessions/{fake_uuid}")
    assert response.status_code == 404


def test_get_invalid_session_format(client):
    # Invalid UUID format should return 400
    response = client.get("/sessions/not-a-uuid")
    assert response.status_code == 400


def test_create_task(client):
    payload = {"description": "Do something", "correlation_id": str(uuid.uuid4())}
    response = client.post("/tasks", json=payload)
    assert response.status_code == 200
    data = response.json()
    assert "task_id" in data
    assert "correlation_id" in data
    assert data["status"] == "queued"


def test_create_session_invalid_command_id_format(client):
    payload = {
        "user_id": "test-user",
        "repo_id": "test-repo",
        "command_id": "not-a-uuid",
    }
    response = client.post("/sessions", json=payload)
    assert response.status_code == 400
