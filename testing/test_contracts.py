"""
testing/test_contracts.py - Contract tests (fixed version)
Original had undefined variables and async issues. This version works with in-memory fakes.
Pact tests are kept as optional if pact-python is installed.
"""

import pytest

# Pact is optional - skip if not installed
try:
    from pact import Consumer, Provider

    PACT_AVAILABLE = True
except ImportError:
    PACT_AVAILABLE = False
    Consumer = None
    Provider = None

from infrastructure.capability_registry import InMemoryCapabilityRegistry, CapabilityProvider
from contracts.core import CapabilityDescriptor


@pytest.fixture
def capability_registry():
    return InMemoryCapabilityRegistry()


@pytest.fixture
def pact():
    if not PACT_AVAILABLE:
        pytest.skip("pact-python not installed")
    return Consumer("ADOS-Supervisor").has_pact_with(Provider("MCP-Filesystem"), port=8001)


def test_read_file_contract_pact(pact):
    if not PACT_AVAILABLE:
        pytest.skip("pact-python not installed")
    """Pact contract test - requires pact-python and running provider."""
    pact.given("a file exists at /repo/test.txt").upon_receiving(
        "a request to read the file"
    ).with_request(
        "POST",
        "/mcp/tools/call",
        body={"tool_name": "read_file", "arguments": {"path": "test.txt"}},
    ).will_respond_with(
        200, body={"content": "hello world", "metadata": {"path": "test.txt"}}
    )

    with pact:
        # In real test, would invoke via capability_client
        # This is a placeholder for actual Pact verification
        pass


@pytest.mark.asyncio
async def test_read_file_contract_in_memory(capability_registry):
    """In-memory contract test for filesystem capability - always runnable."""

    class FileSystemProvider(CapabilityProvider):
        async def execute(self, capability_id, input_data, context):
            # Mock filesystem read
            path = input_data.get("path", "")
            if path == "test.txt":
                return {"content": "hello world", "metadata": {"path": path}}
            return {"content": "", "metadata": {"path": path}}

    desc = CapabilityDescriptor(
        capability_id="fs.read",
        interface_version="1.0.0",
        description="Read file",
        input_schema={
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        },
        output_schema={
            "type": "object",
            "properties": {"content": {"type": "string"}},
        },
        risk_level="low",
        requires_approval=False,
        cost_estimate=0.01,
        provider="filesystem",
    )

    await capability_registry.register(desc, FileSystemProvider())

    # Create minimal execution context
    from contracts.core import ExecutionContext
    import uuid

    ctx = ExecutionContext(
        thread_id="test-thread",
        session_id="test-session",
        user_id="test-user",
        repo_id="test-repo",
        tenant_id="default",
        permissions=["*"],
        cost_budget=100.0,
        deadline=None,
        trace_id=str(uuid.uuid4()),
        span_id="span-123",
        capabilities=["*"],
        correlation_id=str(uuid.uuid4()),
        command_id=str(uuid.uuid4()),
    )

    result = await capability_registry.invoke("fs.read", {"path": "test.txt"}, ctx)
    assert result["content"] == "hello world"
    assert result["metadata"]["path"] == "test.txt"


@pytest.mark.asyncio
async def test_write_file_contract(capability_registry):
    """Test write file contract."""

    class FileSystemProvider(CapabilityProvider):
        def __init__(self):
            self.files = {}

        async def execute(self, capability_id, input_data, context):
            if capability_id == "fs.write":
                self.files[input_data["path"]] = input_data["content"]
                return {"success": True, "path": input_data["path"]}
            elif capability_id == "fs.read":
                return {"content": self.files.get(input_data["path"], ""), "path": input_data["path"]}
            return {}

    provider = FileSystemProvider()

    write_desc = CapabilityDescriptor(
        capability_id="fs.write",
        interface_version="1.0.0",
        description="Write file",
        input_schema={
            "type": "object",
            "properties": {"path": {"type": "string"}, "content": {"type": "string"}},
            "required": ["path", "content"],
        },
        output_schema={"type": "object"},
        risk_level="medium",
        requires_approval=False,
        cost_estimate=0.02,
        provider="filesystem",
        compensation_capability="fs.delete",
    )

    await capability_registry.register(write_desc, provider)

    import uuid
    from contracts.core import ExecutionContext

    ctx = ExecutionContext(
        thread_id="test-thread",
        session_id="test-session",
        user_id="test-user",
        repo_id="test-repo",
        tenant_id="default",
        permissions=["*"],
        cost_budget=100.0,
        deadline=None,
        trace_id=str(uuid.uuid4()),
        span_id="span-123",
        capabilities=["*"],
        correlation_id=str(uuid.uuid4()),
        command_id=str(uuid.uuid4()),
    )

    result = await capability_registry.invoke(
        "fs.write", {"path": "output.txt", "content": "hello"}, ctx
    )
    assert result["success"] is True
